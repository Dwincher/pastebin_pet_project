from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.events.schemas import EventEnvelope
from pastebin.outbox.models import OutboxEvent


def stage_event(session: AsyncSession, envelope: EventEnvelope) -> None:
    """Add the outbox row to the caller's transaction (no commit here)."""
    session.add(
        OutboxEvent(
            event_id=envelope.event_id,
            event_type=envelope.event_type,
            aggregate_id=envelope.aggregate_id,
            payload=envelope.payload,
        )
    )


async def fetch_pending(session: AsyncSession, limit: int) -> Sequence[OutboxEvent]:
    stmt = (
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.id)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    return (await session.execute(stmt)).scalars().all()


async def mark_published(session: AsyncSession, ids: list[int]) -> None:
    await session.execute(
        update(OutboxEvent).where(OutboxEvent.id.in_(ids)).values(published_at=datetime.now(UTC))
    )
