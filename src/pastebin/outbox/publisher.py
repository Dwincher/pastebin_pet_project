import asyncio
import contextlib

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pastebin.core.logging import get_logger
from pastebin.events.producer import EventProducer
from pastebin.events.schemas import EventEnvelope
from pastebin.events.topics import PASTE_EVENTS
from pastebin.outbox.repository import fetch_pending, mark_published

logger = get_logger(__name__)


async def publish_pending_batch(
    session_factory: async_sessionmaker[AsyncSession],
    producer: EventProducer,
    batch_size: int = 100,
) -> int:
    """One transaction: claim rows, publish with acks, mark published.

    A crash between ack and commit leaves rows pending -> republish (at-least-once).
    Any publish failure rolls the whole batch back; nothing is marked published.
    """
    async with session_factory() as session, session.begin():
        rows = await fetch_pending(session, batch_size)
        if not rows:
            return 0
        for row in rows:
            envelope = EventEnvelope(
                event_id=row.event_id,
                event_type=row.event_type,
                occurred_at=row.created_at,
                aggregate_id=row.aggregate_id,
                payload=row.payload,
            )
            await producer.send_reliable(PASTE_EVENTS, envelope)
        await mark_published(session, [row.id for row in rows])
    return len(rows)


async def wait_or_stop(stop: asyncio.Event, delay: float) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=delay)


async def run_outbox_publisher(
    session_factory: async_sessionmaker[AsyncSession],
    producer: EventProducer,
    stop: asyncio.Event,
    interval: float = 0.5,
) -> None:
    backoff = 1.0
    while not stop.is_set():
        try:
            count = await publish_pending_batch(session_factory, producer)
            backoff = 1.0
            if count:
                logger.info("outbox_published", count=count)
            await wait_or_stop(stop, interval)
        except Exception as exc:
            logger.warning("outbox_publish_failed", error=str(exc), retry_in=backoff)
            await wait_or_stop(stop, backoff)
            backoff = min(backoff * 2, 30.0)
