import asyncio
import os
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator, Iterator

import asyncpg
import httpx
import pytest
from pydantic import SecretStr
from sqlalchemy import event, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.core.config import Settings
from pastebin.main import create_app

TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+asyncpg://pastebin:pastebin@localhost:5432/pastebin_test"
)
TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/1")
TEST_JWT_SECRET = "test-secret-0123456789abcdef0123456789abcdef"


@pytest.fixture(scope="session")
def migrated_db() -> str:
    """Create the test database if needed and run real Alembic migrations from scratch."""
    url = make_url(TEST_DATABASE_URL)

    async def ensure_database() -> None:
        maintenance = url.set(drivername="postgresql", database="pastebin")
        conn = await asyncpg.connect(maintenance.render_as_string(hide_password=False))
        try:
            await conn.execute(f'CREATE DATABASE "{url.database}"')
        except asyncpg.DuplicateDatabaseError:
            pass
        finally:
            await conn.close()

    asyncio.run(ensure_database())
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        env={**os.environ, "DATABASE_URL": TEST_DATABASE_URL},
        check=True,
        capture_output=True,
    )
    return TEST_DATABASE_URL


@pytest.fixture
def settings(migrated_db: str) -> Settings:
    return Settings(
        database_url=migrated_db,
        redis_url=TEST_REDIS_URL,
        cache_ttl_jitter_seconds=0,
        log_level="WARNING",
        jwt_secret=SecretStr(TEST_JWT_SECRET),
    )


@pytest.fixture
async def app(settings: Settings):
    application = create_app(settings)
    async with application.router.lifespan_context(application):
        from tests.helpers import CapturingProducer

        application.state.event_producer = CapturingProducer()
        yield application


@pytest.fixture(autouse=True)
async def clean_state(app) -> AsyncIterator[None]:
    async with app.state.engine.begin() as conn:
        await conn.execute(
            text(
                "TRUNCATE TABLE pastes, users, outbox_events, processed_events, "
                "analytics_daily RESTART IDENTITY CASCADE"
            )
        )
    await app.state.redis.flushdb()
    yield


@pytest.fixture
async def client(app) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


async def register_and_login(client: httpx.AsyncClient) -> dict[str, str]:
    email = f"user-{uuid.uuid4().hex[:10]}@example.com"
    response = await client.post(
        "/api/v1/auth/register", json={"email": email, "password": "password123"}
    )
    assert response.status_code == 201, response.text
    response = await client.post(
        "/api/v1/auth/login", json={"email": email, "password": "password123"}
    )
    assert response.status_code == 200, response.text
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


@pytest.fixture
async def auth_headers(client) -> dict[str, str]:
    return await register_and_login(client)


@pytest.fixture
async def other_auth_headers(client) -> dict[str, str]:
    return await register_and_login(client)


@pytest.fixture
async def session(app) -> AsyncIterator[AsyncSession]:
    async with app.state.session_factory() as s:
        yield s


@pytest.fixture
def query_counter(app) -> Iterator[dict]:
    counter: dict = {"selects": 0, "statements": []}

    def before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT"):
            counter["selects"] += 1
            counter["statements"].append(statement)

    engine = app.state.engine.sync_engine
    event.listen(engine, "before_cursor_execute", before_cursor_execute)
    yield counter
    event.remove(engine, "before_cursor_execute", before_cursor_execute)
