import logging
import time
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, HttpUrl

from app import config
from app.codes import generate_code, is_valid_code
from app.log import setup_logging

setup_logging(config.LOG_LEVEL)
log = logging.getLogger("api")

SCHEMA = """
CREATE TABLE IF NOT EXISTS links (
    code       TEXT PRIMARY KEY,
    url        TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS click_stats (
    code  TEXT NOT NULL,
    day   DATE NOT NULL,
    count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (code, day)
);
"""

REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "route", "status"])
LATENCY = Histogram("http_request_duration_seconds", "HTTP request latency", ["method", "route"])
LINKS_CREATED = Counter("links_created_total", "Short links created")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Если БД недоступна на старте, процесс падает, и Kubernetes его перезапустит.
    app.state.pool = await asyncpg.create_pool(config.DATABASE_URL, min_size=1, max_size=10)
    async with app.state.pool.acquire() as conn:
        await conn.execute(SCHEMA)
    log.info("api-service started")
    yield
    await app.state.pool.close()
    log.info("api-service stopped")


app = FastAPI(title="clickstream-api", lifespan=lifespan)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = getattr(request.scope.get("route"), "path", "unmatched")
    if route != "/metrics":
        LATENCY.labels(request.method, route).observe(time.perf_counter() - start)
        REQUESTS.labels(request.method, route, str(response.status_code)).inc()
    return response


class LinkIn(BaseModel):
    url: HttpUrl


class LinkOut(BaseModel):
    code: str
    short_url: str
    url: str


@app.get("/healthz")
async def healthz():
    """Liveness: процесс жив и отвечает."""
    return {"status": "ok"}


@app.get("/readyz")
async def readyz():
    """Readiness: готов принимать трафик (БД доступна)."""
    try:
        async with app.state.pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception:
        log.exception("readiness check failed")
        raise HTTPException(503, "database unavailable")
    return {"status": "ready"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/api/links", response_model=LinkOut, status_code=201)
async def create_link(body: LinkIn):
    url = str(body.url)
    async with app.state.pool.acquire() as conn:
        for _ in range(5):
            code = generate_code(config.CODE_LENGTH)
            try:
                await conn.execute("INSERT INTO links (code, url) VALUES ($1, $2)", code, url)
                break
            except asyncpg.UniqueViolationError:
                continue
        else:
            raise HTTPException(500, "could not generate unique code")
    LINKS_CREATED.inc()
    log.info("link created code=%s", code)
    return LinkOut(code=code, short_url=f"{config.BASE_URL.rstrip('/')}/{code}", url=url)


@app.get("/api/links/{code}/stats")
async def link_stats(code: str):
    if not is_valid_code(code):
        raise HTTPException(404, "not found")
    async with app.state.pool.acquire() as conn:
        url = await conn.fetchval("SELECT url FROM links WHERE code = $1", code)
        if url is None:
            raise HTTPException(404, "not found")
        rows = await conn.fetch(
            "SELECT day, count FROM click_stats WHERE code = $1 ORDER BY day", code
        )
    by_day = {str(r["day"]): r["count"] for r in rows}
    return {"code": code, "url": url, "total": sum(by_day.values()), "by_day": by_day}
