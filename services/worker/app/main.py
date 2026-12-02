import asyncio
import logging
import signal
import time

import asyncpg
from aiokafka import AIOKafkaConsumer
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from app import config
from app.aggregate import aggregate
from app.log import setup_logging

setup_logging(config.LOG_LEVEL)
log = logging.getLogger("worker")

SCHEMA = """
CREATE TABLE IF NOT EXISTS click_stats (
    code  TEXT NOT NULL,
    day   DATE NOT NULL,
    count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (code, day)
);
"""

UPSERT = """
INSERT INTO click_stats (code, day, count) VALUES ($1, $2, $3)
ON CONFLICT (code, day) DO UPDATE SET count = click_stats.count + EXCLUDED.count
"""

EVENTS = Counter("worker_events_processed_total", "Click events processed")
BAD_EVENTS = Counter("worker_events_malformed_total", "Malformed click events skipped")
BATCH_SECONDS = Histogram("worker_batch_duration_seconds", "Time to write one batch to Postgres")
LAST_BATCH = Gauge("worker_last_batch_timestamp_seconds", "Unix time of last successful batch")


async def run(stop: asyncio.Event) -> None:
    pool = await asyncpg.create_pool(config.DATABASE_URL, min_size=1, max_size=5)
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA)

    consumer = AIOKafkaConsumer(
        config.KAFKA_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=config.KAFKA_GROUP_ID,
        enable_auto_commit=False,  # коммитим offset только после записи в БД (at-least-once)
        auto_offset_reset="earliest",
    )
    await consumer.start()
    log.info("worker started topic=%s group=%s", config.KAFKA_TOPIC, config.KAFKA_GROUP_ID)
    try:
        while not stop.is_set():
            batches = await consumer.getmany(timeout_ms=1000, max_records=config.BATCH_MAX_RECORDS)
            raw = [msg.value for msgs in batches.values() for msg in msgs]
            if not raw:
                continue
            counts, bad = aggregate(raw)
            start = time.perf_counter()
            async with pool.acquire() as conn, conn.transaction():
                await conn.executemany(UPSERT, [(code, day, n) for (code, day), n in counts.items()])
            await consumer.commit()
            BATCH_SECONDS.observe(time.perf_counter() - start)
            EVENTS.inc(len(raw) - bad)
            BAD_EVENTS.inc(bad)
            LAST_BATCH.set_to_current_time()
            log.info("batch written events=%d keys=%d", len(raw), len(counts))
    finally:
        await consumer.stop()
        await pool.close()
        log.info("worker stopped")


def main() -> None:
    # Метрики на отдельном порту: worker не HTTP-сервис, поэтому поднимаем мини-сервер.
    start_http_server(config.METRICS_PORT)
    loop = asyncio.new_event_loop()
    stop = asyncio.Event()
    # SIGTERM шлёт Kubernetes при остановке пода: дописываем текущую пачку и выходим.
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass
    loop.run_until_complete(run(stop))


if __name__ == "__main__":
    main()
