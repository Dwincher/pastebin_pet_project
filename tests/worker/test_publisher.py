import pytest
from aiokafka.errors import KafkaError
from sqlalchemy import select

from pastebin.events.producer import KafkaUnavailableError
from pastebin.outbox.models import OutboxEvent
from pastebin.outbox.publisher import publish_pending_batch
from tests.helpers import create_paste


class FakeProducer:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.sent: list[tuple[str, object]] = []

    async def send_reliable(self, topic: str, envelope) -> None:
        if self.fail:
            raise KafkaError("broker unavailable")
        self.sent.append((topic, envelope))


async def test_publishes_and_marks_pending_rows(client, app, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers)
    producer = FakeProducer()

    count = await publish_pending_batch(app.state.session_factory, producer)
    assert count == 1
    topic, envelope = producer.sent[0]
    assert topic == "paste-events"
    assert envelope.event_type == "paste.created"
    assert envelope.aggregate_id == created["public_id"]

    row = (await session.execute(select(OutboxEvent))).scalar_one()
    await session.refresh(row)
    assert row.published_at is not None

    assert await publish_pending_batch(app.state.session_factory, producer) == 0


async def test_publish_failure_keeps_rows_pending_then_recovers(
    client, app, auth_headers, session
) -> None:
    await create_paste(client, auth_headers)
    broken = FakeProducer(fail=True)
    with pytest.raises(KafkaError):
        await publish_pending_batch(app.state.session_factory, broken)

    row = (await session.execute(select(OutboxEvent))).scalar_one()
    await session.refresh(row)
    assert row.published_at is None

    healthy = FakeProducer()
    assert await publish_pending_batch(app.state.session_factory, healthy) == 1
    assert len(healthy.sent) == 1


async def test_cooldown_raises_without_broker(app) -> None:
    from pastebin.events.producer import EventProducer

    producer = EventProducer("localhost:1")  # nothing listens here
    producer._cooldown_until = float("inf")
    from pastebin.events.schemas import PASTE_VIEWED, PasteViewedPayload, build_envelope

    envelope = build_envelope(PASTE_VIEWED, "x", PasteViewedPayload(public_id="x", viewer_id=None))
    with pytest.raises(KafkaUnavailableError):
        await producer.send_reliable("paste-views", envelope)
    assert await producer.send_best_effort("paste-views", envelope) is False
