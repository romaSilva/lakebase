"""
Async FastAPI service for JMeter load testing against Lakebase.

Endpoints
---------
GET /health            — liveness check (SELECT 1 on every pool)
GET /tasks             — three-table join query, round-robins across all pools
  Query params:
    user_id : UUID  (required)  — the user whose tasks to fetch
    offset  : int   (optional, default 0) — pagination offset

Configuration (env / .env)
--------------------------
DATABASE_URL  — Comma-separated PostgreSQL DSNs (required).
                A single DSN or a list of DSNs is accepted, e.g.:
                  postgresql://user:pass@host1:5432/db,user:pass@host2/db?sslmode=require
                One asyncpg pool is created per DSN and read requests are
                distributed across all pools in round-robin order.
POOL_MIN_SIZE — minimum asyncpg pool connections per DSN (default: 2)
POOL_MAX_SIZE — maximum asyncpg pool connections per DSN (default: 10)

Running
-------
  uvicorn api:app --host 0.0.0.0 --port 8000 --workers 4
"""

import itertools
import os
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

import asyncpg
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

load_dotenv()

# ---------------------------------------------------------------------------
# Pool configuration
# ---------------------------------------------------------------------------
_DATABASE_URL: str | None = os.environ.get("DATABASE_URL")
_POOL_MIN_SIZE: int = int(os.environ.get("POOL_MIN_SIZE", "2"))
_POOL_MAX_SIZE: int = int(os.environ.get("POOL_MAX_SIZE", "20"))


def _parse_dsns(raw: str) -> list[str]:
    """Split a comma-separated DATABASE_URL into individual, fully-formed DSNs.

    The query string (e.g. ``?sslmode=require``) is expected to be present only
    on the last segment when using a comma-separated list; it is appended to any
    preceding segments that lack one.
    """
    segments = [s.strip() for s in raw.split(",") if s.strip()]

    # Extract the query string from the last segment so we can apply it to all.
    last = segments[-1]
    qs = ""
    if "?" in last:
        qs = "?" + last.split("?", 1)[1]

    dsns: list[str] = []
    for seg in segments:
        if not seg.startswith("postgresql://") and not seg.startswith("postgres://"):
            seg = "postgresql://" + seg
        # Append the shared query string if this segment has none.
        if "?" not in seg and qs:
            seg += qs
        dsns.append(seg)

    return dsns

# ---------------------------------------------------------------------------
# Query
# ---------------------------------------------------------------------------
_TASKS_QUERY = """
SELECT
    u.id          AS user_id,
    u.email,
    p.id          AS project_id,
    p.name        AS project_name,
    t.id          AS task_id,
    t.title,
    t.tags,
    t.metadata,
    t.created_at
FROM users u
JOIN projects p
    ON p.owner_id = u.id
JOIN tasks t
    ON t.project_id = p.id
WHERE u.id = $1
  AND (t.metadata @> '{"priority": 3}')
  AND t.created_at >= NOW() - INTERVAL '30 days'
ORDER BY t.created_at DESC
LIMIT 20
OFFSET $2
"""


# ---------------------------------------------------------------------------
# Lifespan — create / destroy one connection pool per DSN
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    if not _DATABASE_URL:
        raise RuntimeError(
            "DATABASE_URL is not set. "
            "Please add DATABASE_URL=<connection_string> to your .env file."
        )

    dsns = _parse_dsns(_DATABASE_URL)
    pools: list[asyncpg.Pool] = [
        await asyncpg.create_pool(dsn=dsn, min_size=_POOL_MIN_SIZE, max_size=_POOL_MAX_SIZE)
        for dsn in dsns
    ]
    app.state.pools = pools
    app.state.pool_iter = itertools.cycle(pools)
    try:
        yield
    finally:
        for pool in pools:
            await pool.close()


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
app = FastAPI(title="Lakebase Load-Test API", lifespan=lifespan)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _pick_pool(app: FastAPI) -> asyncpg.Pool:
    """Return the next pool in round-robin order."""
    return next(app.state.pool_iter)


def _serialize_record(record: asyncpg.Record) -> dict[str, Any]:
    """Convert an asyncpg Record to a JSON-serialisable dict."""
    row: dict[str, Any] = dict(record)
    for key, value in row.items():
        if isinstance(value, UUID):
            row[key] = str(value)
        elif isinstance(value, datetime):
            row[key] = value.isoformat()
    return row


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------
@app.get("/health")
async def health():
    results: dict[str, str] = {}
    overall_ok = True
    for pool in app.state.pools:
        try:
            async with pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
                host = conn._con._transport.get_extra_info("peername")
                label = host[0] if host else "unknown"
        except Exception as exc:
            results[f"pool-{len(results)}"] = f"unreachable: {exc}"
            overall_ok = False
            continue
        results[label] = "ok"

    if not overall_ok:
        raise HTTPException(status_code=503, detail=results)
    return {"status": "ok", "pools": results}


@app.get("/tasks")
async def get_tasks(
    user_id: UUID = Query(..., description="UUID of the user whose tasks to fetch"),
    offset: int  = Query(0, ge=0, description="Pagination offset (default: 0)"),
):
    pool: asyncpg.Pool = _pick_pool(app)

    try:
        rows = await pool.fetch(_TASKS_QUERY, user_id, offset)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Query failed: {exc}") from exc

    return JSONResponse(
        content={
            "user_id": str(user_id),
            "offset": offset,
            "count": len(rows),
            "rows": [_serialize_record(r) for r in rows],
        }
    )
