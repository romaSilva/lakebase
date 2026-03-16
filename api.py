"""
Async FastAPI service for JMeter load testing against Lakebase.

Endpoints
---------
GET /health            — liveness check (SELECT 1)
GET /tasks             — three-table join query
  Query params:
    user_id : UUID  (required)  — the user whose tasks to fetch
    offset  : int   (optional, default 0) — pagination offset

Configuration (env / .env)
--------------------------
DATABASE_URL  — PostgreSQL DSN (required)
POOL_MIN_SIZE — minimum asyncpg pool connections (default: 2)
POOL_MAX_SIZE — maximum asyncpg pool connections (default: 10)

Running
-------
  uvicorn api:app --host 0.0.0.0 --port 8000 --workers 4
"""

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
# Lifespan — create / destroy the connection pool once per process
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    if not _DATABASE_URL:
        raise RuntimeError(
            "DATABASE_URL is not set. "
            "Please add DATABASE_URL=<connection_string> to your .env file."
        )

    pool: asyncpg.Pool = await asyncpg.create_pool(
        dsn=_DATABASE_URL,
        min_size=_POOL_MIN_SIZE,
        max_size=_POOL_MAX_SIZE,
    )
    app.state.pool = pool
    try:
        yield
    finally:
        await pool.close()


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
app = FastAPI(title="Lakebase Load-Test API", lifespan=lifespan)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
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
    pool: asyncpg.Pool = app.state.pool
    try:
        await pool.fetchval("SELECT 1")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"DB unreachable: {exc}") from exc
    return {"status": "ok"}


@app.get("/tasks")
async def get_tasks(
    user_id: UUID = Query(..., description="UUID of the user whose tasks to fetch"),
    offset: int  = Query(0, ge=0, description="Pagination offset (default: 0)"),
):
    pool: asyncpg.Pool = app.state.pool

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
