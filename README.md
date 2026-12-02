# ClickStream

Сокращатель ссылок с аналитикой кликов. Приложение готово, инфраструктуру строишь ты.

```
POST /api/links ──► api-service ──► Postgres (links)
                                        ▲
GET /<code> ──► redirect-service ──► Redis (кэш) ─┘ (промах → Postgres)
                     │
                     └──► Kafka topic "clicks" ──► analytics-worker ──► Postgres (click_stats)

GET /api/links/<code>/stats ──► api-service ──► Postgres (click_stats)
```

## Сервисы

| Сервис | Путь | Порт | Запуск | Зависимости |
|---|---|---|---|---|
| api-service | `services/api` | 8000 | `uvicorn app.main:app --host 0.0.0.0 --port 8000` | Postgres |
| redirect-service | `services/redirect` | 8000 | `uvicorn app.main:app --host 0.0.0.0 --port 8000` | Postgres, Redis, Kafka |
| analytics-worker | `services/worker` | 9100 (только метрики) | `python -m app.main` | Postgres, Kafka |

Python 3.12. Зависимости ставятся через `pip install -r requirements.txt`, для тестов нужен `requirements-dev.txt`.
Тесты запускаются из папки сервиса: `python -m pytest`. Линтер: `ruff check .`. Тестам не нужны ни БД, ни Kafka.

## Переменные окружения

| Переменная | Кто читает | По умолчанию | Секрет? |
|---|---|---|---|
| `DATABASE_URL` | все | `postgresql://clickstream:clickstream@localhost:5432/clickstream` | **да** (там пароль) |
| `REDIS_URL` | redirect | `redis://localhost:6379/0` | если Redis с паролем, то да |
| `KAFKA_BOOTSTRAP_SERVERS` | redirect, worker | `localhost:9092` | нет |
| `KAFKA_TOPIC` | redirect, worker | `clicks` | нет |
| `KAFKA_GROUP_ID` | worker | `analytics-worker` | нет |
| `BASE_URL` | api | `http://localhost:8001` | нет (внешний адрес redirect-сервиса) |
| `CACHE_TTL_SECONDS` | redirect | `3600` | нет |
| `BATCH_MAX_RECORDS` | worker | `500` | нет |
| `METRICS_PORT` | worker | `9100` | нет |
| `LOG_LEVEL` | все | `INFO` | нет |
| `CODE_LENGTH` | api | `7` | нет |

## API

```
POST /api/links            {"url": "https://example.com"}  → 201 {"code","short_url","url"}
GET  /api/links/{code}/stats                                → {"total", "by_day": {...}}
GET  /{code}                                                → 302 на исходный URL
```

## Что приложение даёт инфраструктуре

- **Probes.** У HTTP-сервисов `/healthz` отвечает на liveness (процесс жив), `/readyz` на readiness (зависимости доступны, можно слать трафик). У worker HTTP-эндпоинтов нет, liveness проверяется по порту метрик 9100.
- **Метрики.** У HTTP-сервисов на `/metrics` отдаются `http_requests_total`, `http_request_duration_seconds`, плюс свои метрики:
  - api: `links_created_total`
  - redirect: `redirects_total{result=cache_hit|cache_miss|not_found}`, `kafka_publish_errors_total`
  - worker (порт 9100, любой путь): `worker_events_processed_total`, `worker_events_malformed_total`, `worker_batch_duration_seconds`, `worker_last_batch_timestamp_seconds`
  - Consumer lag приложение **не** считает, его снимают снаружи через kafka-exporter или метрики Strimzi.
- **Логи.** JSON в stdout, по одной строке на событие. Файлов приложение не пишет.
- **Схема БД.** Создаётся сама при старте (`CREATE TABLE IF NOT EXISTS`), миграции не нужны.
- **Падение при недоступных зависимостях.** Если на старте нет БД или Kafka, процесс падает. Так задумано: перезапуск остаётся заботой оркестратора (restart policy, CrashLoopBackOff).
- **Graceful shutdown.** Worker по SIGTERM дописывает текущую пачку, коммитит offset и выходит.
- **Состояние.** Все три сервиса stateless, состояние хранится только в Postgres, Redis и Kafka. Значит, их можно масштабировать репликами.
- **Ограничение worker.** Реплик worker'а имеет смысл держать не больше, чем партиций в топике `clicks`: лишние будут простаивать.
- **Семантика доставки.** At-least-once: offset коммитится после записи в БД, поэтому при падении между записью и коммитом часть кликов посчитается дважды. Для аналитики это нормально.
