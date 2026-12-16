"""Real-broker integration tests. Run with Kafka up (docker compose up -d kafka worker)."""

import socket
import uuid

import pytest
from aiokafka import AIOKafkaConsumer
from sqlalchemy import select

from pastebin.analytics.processor import process_records
from pastebin.events.producer import EventProducer
from pastebin.events.schemas import PASTE_VIEWED, PasteViewedPayload, build_envelope
from pastebin.events.topics import PASTE_EVENTS, PASTE_VIEWS
from pastebin.outbox.models import OutboxEvent
from pastebin.outbox.publisher import publish_pending_batch
from pastebin.pastes.models import Paste
from pastebin.worker import ensure_topics
from tests.helpers import create_paste

pytestmark = pytest.mark.kafka

BOOTSTRAP = "localhost:29092"


@pytest.fixture(autouse=True)
def require_kafka():
    try:
        with socket.create_connection(("localhost", 29092), timeout=1):
            pass
    except OSError:
        pytest.skip("Kafka broker not reachable on localhost:29092")


async def test_outbox_publishes_to_real_broker(client, app, auth_headers, session) -> None:
    await ensure_topics(BOOTSTRAP)
    created = await create_paste(client, auth_headers)
    producer = EventProducer(BOOTSTRAP)
    try:
        assert await publish_pending_batch(app.state.session_factory, producer) == 1

        consumer = AIOKafkaConsumer(
            PASTE_EVENTS,
            bootstrap_servers=BOOTSTRAP,
            group_id=f"test-{uuid.uuid4().hex[:8]}",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        await consumer.start()
        try:
            found = None
            for _ in range(10):
                batch = await consumer.getmany(timeout_ms=1000)
                for records in batch.values():
                    for rec in records:
                        if created["public_id"].encode() in (rec.key or b""):
                            found = rec
                if found:
                    break
            assert found is not None
            assert b"paste.created" in found.value
        finally:
            await consumer.stop()

        row = (await session.execute(select(OutboxEvent))).scalar_one()
        await session.refresh(row)
        assert row.published_at is not None
    finally:
        await producer.stop()


async def test_duplicate_view_delivery_counts_once_on_real_broker(
    client, app, auth_headers, session
) -> None:
    await ensure_topics(BOOTSTRAP)
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    envelope = build_envelope(PASTE_VIEWED, pid, PasteViewedPayload(public_id=pid, viewer_id=None))
    producer = EventProducer(BOOTSTRAP)
    consumer = AIOKafkaConsumer(
        PASTE_VIEWS,
        bootstrap_servers=BOOTSTRAP,
        group_id=f"test-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    try:
        await producer.send_reliable(PASTE_VIEWS, envelope)
        await producer.send_reliable(PASTE_VIEWS, envelope)
        await consumer.start()

        records = []
        for _ in range(10):
            batch = await consumer.getmany(timeout_ms=1000)
            records.extend(r for rs in batch.values() for r in rs)
            if len(records) >= 2:
                break
        assert len(records) >= 2

        async def dlq_send(value, reason):
            raise AssertionError("unexpected DLQ")

        await process_records(records, app.state.session_factory, dlq_send)
        await consumer.commit()

        paste = (await session.execute(select(Paste).where(Paste.public_id == pid))).scalar_one()
        await session.refresh(paste)
        assert paste.view_count == 1
    finally:
        await consumer.stop()
        await producer.stop()
