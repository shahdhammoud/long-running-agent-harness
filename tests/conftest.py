"""Tests run against a separate database (harness_test) and ports, so they never touch experiment data.
Requires PostgreSQL from docker-compose (`docker compose up -d`)."""
import asyncio
import os

os.environ["DATABASE_URL"] = "postgresql://harness:harness@127.0.0.1:55432/harness_test"
os.environ.setdefault("LEASE_TTL_S", "2")
os.environ.setdefault("HEARTBEAT_S", "0.5")
os.environ.setdefault("BACKOFF_BASE_S", "0.1")

import asyncpg  # noqa: E402
import pytest  # noqa: E402


async def _create_db():
    c = await asyncpg.connect("postgresql://harness:harness@127.0.0.1:55432/harness")
    if not await c.fetchval("SELECT 1 FROM pg_database WHERE datname='harness_test'"):
        await c.execute("CREATE DATABASE harness_test")
    await c.close()


asyncio.run(_create_db())

from harness.devstack import Stack, reset_db  # noqa: E402

API_PORT, PUB_PORT = 18080, 18090


@pytest.fixture
def stack():
    """Fresh DB + pubsvc + api + one worker (w1). Extra workers/APIs can be started by the test."""
    reset_db()
    st = Stack(tag="test", api_port=API_PORT, pub_port=PUB_PORT)
    st.start_pubsvc()
    st.start_api()
    st.start_worker("w1")
    yield st
    st.down()
