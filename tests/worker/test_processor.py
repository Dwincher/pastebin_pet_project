from types import SimpleNamespace

import pytest
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from pastebin.analytics.models import AnalyticsDaily
from pastebin.analytics.processor import process_records
from pastebin.events.schemas import PASTE_CREATED, PasteCreatedPayload, build_envelope
from pastebin.pastes.models import Paste
from tests.helpers import create_paste, record, viewed_event


async def get_view_count(session, public_id: str) -> int:
    paste = (await session.execute(select(Paste).where(Paste.public_id == public_id))).scalar_one()
    return paste.view_count


async def test_duplicate_events_counted_once(client, app, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    envelope = viewed_event(pid)
    dlq: list = []

    async def dlq_send(value, reason):
        dlq.append((value, reason))

    await process_records([record(envelope)], app.state.session_factory, dlq_send)
    await process_records([record(envelope)], app.state.session_factory, dlq_send)
    session.expire_all()
    assert await get_view_count(session, pid) == 1
    assert not dlq


async def test_distinct_views_accumulate(client, app, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    records = [record(viewed_event(pid), i) for i in range(3)]

    async def dlq_send(value, reason):
        raise AssertionError("unexpected DLQ")

    await process_records(records, app.state.session_factory, dlq_send)
    session.expire_all()
    assert await get_view_count(session, pid) == 3


async def test_created_event_updates_daily_stats(client, app, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers)
    envelope = build_envelope(
        PASTE_CREATED,
        created["public_id"],
        PasteCreatedPayload(
            public_id=created["public_id"],
            owner_id=1,
            visibility="unlisted",
            language=None,
            expires_at=None,
            created_at=created["created_at"],
            content_bytes=11,
        ),
    )

    async def dlq_send(value, reason):
        raise AssertionError("unexpected DLQ")

    await process_records([record(envelope)], app.state.session_factory, dlq_send)
    await process_records([record(envelope)], app.state.session_factory, dlq_send)
    row = (await session.execute(select(AnalyticsDaily))).scalar_one()
    assert row.created_count == 1


async def test_view_of_deleted_paste_is_noop(client, app, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)

    async def dlq_send(value, reason):
        raise AssertionError("unexpected DLQ")

    count = await process_records([record(viewed_event(pid))], app.state.session_factory, dlq_send)
    assert count == 1
    remaining = (
        await session.execute(select(Paste).where(Paste.public_id == pid))
    ).scalar_one_or_none()
    assert remaining is None


async def test_poison_record_goes_to_dlq_valid_ones_processed(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    poison = SimpleNamespace(topic="paste-views", partition=0, offset=0, key=b"x", value=b"{bad")
    dlq: list = []

    async def dlq_send(value, reason):
        dlq.append((value, reason))

    await process_records(
        [poison, record(viewed_event(pid), 1)], app.state.session_factory, dlq_send
    )
    assert len(dlq) == 1
    assert dlq[0][0] == b"{bad"


async def test_systemic_db_error_propagates(app, auth_headers) -> None:
    class BrokenFactory:
        def __call__(self):
            return self

        async def __aenter__(self):
            raise SQLAlchemyError("db down")

        async def __aexit__(self, *args):
            return False

    envelope = viewed_event("whatever")
    with pytest.raises(SQLAlchemyError):
        await process_records([record(envelope)], BrokenFactory(), lambda v, r: None)
