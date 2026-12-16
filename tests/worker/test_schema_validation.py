"""Unsupported event types / schema versions / malformed payloads must go to the
DLQ and must never be marked as processed (audit section 5).
"""

import pytest
from sqlalchemy import func, select

from pastebin.analytics.consumer import consume_batch
from pastebin.analytics.models import AnalyticsDaily, ProcessedEvent
from pastebin.analytics.processor import process_records
from pastebin.events.producer import KafkaUnavailableError
from pastebin.events.schemas import PASTE_VIEWED, PasteViewedPayload, build_envelope
from tests.helpers import DlqProducer, FakeConsumer, record, viewed_event


async def _counts(session) -> tuple[int, int]:
    processed = (
        await session.execute(select(func.count()).select_from(ProcessedEvent))
    ).scalar_one()
    daily = (await session.execute(select(func.count()).select_from(AnalyticsDaily))).scalar_one()
    return processed, daily


async def test_unknown_event_type_goes_to_dlq_not_processed(app, session) -> None:
    env = build_envelope("paste.exploded", "x", PasteViewedPayload(public_id="x", viewer_id=None))
    dlq: list = []

    async def dlq_send(value, reason):
        dlq.append((value, reason))

    assert await process_records([record(env)], app.state.session_factory, dlq_send) == 0
    assert len(dlq) == 1
    assert "unsupported" in dlq[0][1]
    assert await _counts(session) == (0, 0)


async def test_unsupported_schema_version_goes_to_dlq(app, session) -> None:
    env = viewed_event("x").model_copy(update={"schema_version": 2})
    dlq: list = []

    async def dlq_send(value, reason):
        dlq.append((value, reason))

    assert await process_records([record(env)], app.state.session_factory, dlq_send) == 0
    assert len(dlq) == 1
    assert await _counts(session) == (0, 0)


async def test_malformed_payload_goes_to_dlq(app, session) -> None:
    env = build_envelope(PASTE_VIEWED, "x", PasteViewedPayload(public_id="x", viewer_id=None))
    env.payload = {"public_id": "x"}  # viewer_id missing -> invalid for paste.viewed
    dlq: list = []

    async def dlq_send(value, reason):
        dlq.append((value, reason))

    assert await process_records([record(env)], app.state.session_factory, dlq_send) == 0
    assert len(dlq) == 1
    assert "invalid payload" in dlq[0][1]
    assert await _counts(session) == (0, 0)


async def test_unsupported_event_offset_committed_only_after_dlq(app, session) -> None:
    env = build_envelope("paste.exploded", "x", PasteViewedPayload(public_id="x", viewer_id=None))
    consumer = FakeConsumer({("paste-events", 0): [record(env, offset=3)]})
    producer = DlqProducer()

    await consume_batch(consumer, app.state.session_factory, producer)
    assert len(producer.raw) == 1  # isolated to DLQ -> handled per policy
    assert consumer.committed == 1
    assert consumer.seeked == []
    assert await _counts(session) == (0, 0)


async def test_unsupported_event_dlq_failure_skips_commit(app) -> None:
    env = build_envelope("paste.exploded", "x", PasteViewedPayload(public_id="x", viewer_id=None))
    consumer = FakeConsumer({("paste-events", 0): [record(env, offset=3)]})
    producer = DlqProducer()
    producer.fail = True

    with pytest.raises(KafkaUnavailableError):
        await consume_batch(consumer, app.state.session_factory, producer)
    assert consumer.committed == 0
    assert consumer.seeked == [(("paste-events", 0), 3)]
