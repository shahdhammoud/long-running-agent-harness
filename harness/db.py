from __future__ import annotations

import json
from pathlib import Path

import asyncpg

from .config import settings

SCHEMA = Path(__file__).with_name("schema.sql")


async def _init_conn(conn: asyncpg.Connection) -> None:
    for t in ("json", "jsonb"):
        await conn.set_type_codec(t, encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def connect_pool(min_size: int = 2, max_size: int = 10) -> asyncpg.Pool:
    return await asyncpg.create_pool(settings().database_url, min_size=min_size, max_size=max_size,
                                     init=_init_conn, command_timeout=30)


async def connect() -> asyncpg.Connection:
    conn = await asyncpg.connect(settings().database_url)
    await _init_conn(conn)
    return conn


async def init_schema(conn: asyncpg.Connection, force: bool = False) -> None:
    """Apply schema.sql once. Processes that start while others are running must not run DDL:
    DROP/CREATE TRIGGER takes an ACCESS EXCLUSIVE lock on `jobs` and deadlocks with live
    transactions (found when a 2nd worker joined a loaded system)."""
    present = await conn.fetchval("""SELECT to_regclass('pub.requests') IS NOT NULL AND EXISTS
                                     (SELECT 1 FROM pg_trigger WHERE tgname = 'jobs_guard')""")
    if present and not force:
        return
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(7001)")
        await conn.execute(SCHEMA.read_text())


async def reset_all(conn: asyncpg.Connection) -> None:
    """Testing/experiments only: wipe all data (and re-apply the schema; nothing else is running)."""
    await init_schema(conn, force=True)
    await conn.execute("""TRUNCATE jobs, step_runs, step_results, events, event_receipts, transitions,
                          calls, reports, admissions, workers, worker_incarnations, tenants,
                          pub.publications, pub.requests CASCADE""")


async def transition(conn, job_id, from_status, to_status, *, step=None, attempt=None, event_id=None,
                     worker_id=None, reason=None) -> None:
    await conn.execute(
        """INSERT INTO transitions (job_id, from_status, to_status, step_name, attempt, event_id, worker_id, reason)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8)""",
        job_id, from_status, to_status, step, attempt, event_id, worker_id, reason)


async def notify(conn, channel: str, payload: str = "") -> None:
    # NOTIFY is transactional: delivered only if the surrounding transaction commits.
    await conn.execute("SELECT pg_notify($1, $2)", channel, payload)
