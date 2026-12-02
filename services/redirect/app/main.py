import logging
import time
from contextlib import asynccontextmanager

import asyncpg
import redis.asyncio as redis
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import RedirectResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from app import config
from app.events import build_click_event
from app.log import setup_logging

setup_logging(config.LOG_LEVEL)
log = logging.getLogger("redirect")

REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "route", "status"])
LATENCY = Histogram("http_request_duration_seconds", "HTTP request latency", ["method", "route"])
REDIRECTS = Counter("redirects_total", "Redirect lookups", ["result"])  # cache_hit / cache_miss / not_found
KAFKA_ERRORS = Counter("kafka_publish_errors_total", "Failed click event publishes")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(config.DATABASE_URL, min_size=1, max_size=10)
    app.state.redis = redis.from_url(config.REDIS_URL)
    app.state.producer = AIOKafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        linger_ms=10,  # копим события пачками по ~10 мс, чтобы не дёргать брокер на каждый клик
    )
    await app.state.producer.start()
    log.info("redirect-service started")
    yield
    await app.state.producer.stop()
    await app.state.redis.aclose()
    await app.state.pool.close()
    log.info("redirect-service stopped")


app = FastAPI(title="clickstream-redirect", lifespan=lifespan)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = getattr(request.scope.get("route"), "path", "unmatched")
    if route != "/metrics":
        LATENCY.labels(request.method, route).observe(time.perf_counter() - start)
        REQUESTS.labels(request.method, route, str(response.status_code)).inc()
    return response


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/readyz")
async def readyz():
    try:
        await app.state.redis.ping()
        async with app.state.pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception:
        log.exception("readiness check failed")
        raise HTTPException(503, "dependencies unavailable")
    return {"status": "ready"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


async def resolve(code: str) -> str | None:
    """Сначала ищет в Redis (cache-aside), при промахе идёт в Postgres и кладёт в кэш."""
    key = f"link:{code}"
    cached = await app.state.redis.get(key)
    if cached is not None:
        REDIRECTS.labels("cache_hit").inc()
        return cached.decode()
    async with app.state.pool.acquire() as conn:
        url = await conn.fetchval("SELECT url FROM links WHERE code = $1", code)
    if url is None:
        REDIRECTS.labels("not_found").inc()
        return None
    REDIRECTS.labels("cache_miss").inc()
    await app.state.redis.set(key, url, ex=config.CACHE_TTL_SECONDS)
    return url


@app.get("/{code}")
async def redirect(code: str, request: Request):
    url = await resolve(code)
    if url is None:
        raise HTTPException(404, "not found")
    event = build_click_event(
        code,
        request.headers.get("user-agent"),
        request.headers.get("x-forwarded-for", request.client.host if request.client else None),
    )
    try:
        # send() только кладёт сообщение в буфер продюсера, редирект его не ждёт.
        await app.state.producer.send(config.KAFKA_TOPIC, event, key=code.encode())
    except Exception:
        # Потерять клик лучше, чем не отдать пользователю редирект.
        KAFKA_ERRORS.inc()
        log.exception("failed to publish click event code=%s", code)
    return RedirectResponse(url, status_code=302)
