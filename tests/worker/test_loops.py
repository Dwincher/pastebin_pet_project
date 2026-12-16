import asyncio

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError

from pastebin.analytics.consumer import consume_batch
from pastebin.analytics.maintenance import run_maintenance
from pastebin.outbox.publisher import run_outbox_publisher
from pastebin.pastes.models import Paste
from tests.helpers import record, viewed_event


class FakeConsumer:
    def __init__(self, batch, fail_db=False):
        self.batch = batch
        self.seeked: list = []
        self.committed = 0

    async def getmany(self, timeout_ms=None, max_records=None):
        return self.batch

    def seek(self, tp, offset):
        self.seeked.append((tp, offset))

    async def commit(self):
        self.committed += 1


class BrokenFactory:
    def __call__(self):
        return self

    async def __aenter__(self):
        raise SQLAlchemyError("db down")

    async def __aexit__(self, *args):
        return False


async def test_consume_batch_seeks_back_and_skips_commit_on_db_failure(app) -> None:
    envelope = viewed_event("somepaste")
    tp = ("paste-views", 0)
    consumer = FakeConsumer({tp: [record(envelope, offset=42)]})
    with pytest.raises(SQLAlchemyError):
        await consume_batch(consumer, BrokenFactory(), app.state.event_producer)
    assert consumer.seeked == [(tp, 42)]
    assert consumer.committed == 0


async def test_consume_batch_commits_offsets_after_db(app) -> None:
    from pastebin.users.models import User

    async with app.state.session_factory() as session, session.begin():
        user = User(email="loops@example.com", password_hash="x")
        session.add(user)
        await session.flush()
        session.add(Paste(public_id="loop0001", content="c", owner_id=user.id))
    envelope = viewed_event("loop0001")
    consumer = FakeConsumer({("paste-views", 0): [record(envelope)]})

    processed = await consume_batch(consumer, app.state.session_factory, app.state.event_producer)
    assert processed == 1
    assert consumer.committed == 1
    assert consumer.seeked == []


async def test_publisher_loop_exits_on_stop(app) -> None:
    stop = asyncio.Event()
    stop.set()
    await asyncio.wait_for(
        run_outbox_publisher(app.state.session_factory, app.state.event_producer, stop),
        timeout=5,
    )


async def test_publisher_loop_retries_then_stops(app, monkeypatch) -> None:
    calls = {"n": 0}

    async def failing_batch(*args, **kwargs):
        calls["n"] += 1
        raise RuntimeError("kafka down")

    monkeypatch.setattr("pastebin.outbox.publisher.publish_pending_batch", failing_batch)
    stop = asyncio.Event()

    async def stop_soon():
        await asyncio.sleep(0.2)
        stop.set()

    await asyncio.gather(
        asyncio.wait_for(
            run_outbox_publisher(app.state.session_factory, None, stop, interval=0.01),
            timeout=5,
        ),
        stop_soon(),
    )
    assert calls["n"] >= 1


async def test_maintenance_deletes_expired_and_writes_heartbeat(
    app, auth_headers, tmp_path, session
) -> None:
    created = await create_paste_client(app, auth_headers)
    await session.execute(
        text("UPDATE pastes SET expires_at = now() - interval '1 hour' WHERE public_id = :pid"),
        {"pid": created},
    )
    await session.commit()

    heartbeat = tmp_path / "hb"
    stop = asyncio.Event()

    async def wait_and_stop():
        for _ in range(200):
            if heartbeat.exists():
                break
            await asyncio.sleep(0.05)
        stop.set()

    await asyncio.gather(
        asyncio.wait_for(
            run_maintenance(
                app.state.session_factory, stop, interval=0.05, heartbeat_path=heartbeat
            ),
            timeout=15,
        ),
        wait_and_stop(),
    )
    remaining = (
        await session.execute(select(Paste).where(Paste.public_id == created))
    ).scalar_one_or_none()
    assert remaining is None
    assert heartbeat.exists()


async def create_paste_client(app, auth_headers) -> str:
    import httpx

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
        base_url="http://test",
    ) as client:
        response = await client.post(
            "/api/v1/pastes", json={"content": "expiring"}, headers=auth_headers
        )
        assert response.status_code == 201
        return response.json()["public_id"]
