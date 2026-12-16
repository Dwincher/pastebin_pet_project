from collections.abc import Awaitable, Callable
from datetime import date
from typing import Any

from pydantic import ValidationError
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pastebin.analytics.models import AnalyticsDaily, ProcessedEvent
from pastebin.core.logging import get_logger
from pastebin.events.schemas import (
    PASTE_CREATED,
    PASTE_DELETED,
    PASTE_UPDATED,
    PASTE_VIEWED,
    PAYLOAD_MODELS,
    SCHEMA_VERSION,
    SUPPORTED_EVENT_TYPES,
    EventEnvelope,
)
from pastebin.pastes.models import Paste

logger = get_logger(__name__)

DlqSend = Callable[[bytes, str], Awaitable[None]]


async def process_records(
    records: list[Any], session_factory: async_sessionmaker[AsyncSession], dlq_send: DlqSend
) -> int:
    """Apply a batch exactly-once-effect: dedupe insert + effects in one transaction.

    Systemic errors (DB, DLQ publish) propagate: the caller must seek back and must
    not commit offsets. Poison records (malformed JSON, unsupported event type or
    schema version, invalid payload) are deterministic failures: they go straight
    to the DLQ and are never marked as processed.
    """
    envelopes: list[EventEnvelope] = []
    for record in records:
        try:
            env = EventEnvelope.model_validate_json(record.value)
        except ValidationError as exc:
            await dlq_send(record.value, f"malformed envelope: {exc}")
            logger.error("event_sent_to_dlq", reason="malformed envelope")
            continue
        if env.event_type not in SUPPORTED_EVENT_TYPES or env.schema_version != SCHEMA_VERSION:
            await dlq_send(
                record.value,
                f"unsupported event: type={env.event_type!r} schema_version={env.schema_version}",
            )
            logger.error(
                "event_sent_to_dlq",
                reason="unsupported event type or schema version",
                event_type=env.event_type,
                schema_version=env.schema_version,
            )
            continue
        try:
            PAYLOAD_MODELS[env.event_type].model_validate(env.payload)
        except ValidationError as exc:
            await dlq_send(record.value, f"invalid payload for {env.event_type}: {exc}")
            logger.error("event_sent_to_dlq", reason="invalid payload", event_type=env.event_type)
            continue
        envelopes.append(env)

    if not envelopes:
        return 0

    views: dict[str, int] = {}
    daily: dict[date, dict[str, int]] = {}

    def bump(day: date, field: str) -> None:
        counters = daily.setdefault(day, {"created_count": 0, "deleted_count": 0, "view_count": 0})
        counters[field] += 1

    async with session_factory() as session, session.begin():
        for env in envelopes:
            inserted = await session.execute(
                pg_insert(ProcessedEvent)
                .values(event_id=env.event_id)
                .on_conflict_do_nothing(index_elements=["event_id"])
                .returning(ProcessedEvent.event_id)
            )
            if inserted.scalar_one_or_none() is None:
                continue
            day = env.occurred_at.date()
            if env.event_type == PASTE_VIEWED:
                views[env.aggregate_id] = views.get(env.aggregate_id, 0) + 1
                bump(day, "view_count")
            elif env.event_type == PASTE_CREATED:
                bump(day, "created_count")
                logger.info("analytics_paste_created", public_id=env.aggregate_id)
            elif env.event_type == PASTE_DELETED:
                bump(day, "deleted_count")
                logger.info("analytics_paste_deleted", public_id=env.aggregate_id)
            elif env.event_type == PASTE_UPDATED:
                logger.info("analytics_paste_updated", public_id=env.aggregate_id)

        for public_id, delta in views.items():
            await session.execute(
                update(Paste)
                .where(Paste.public_id == public_id)
                .values(view_count=Paste.view_count + delta)
            )
        for day, counters in daily.items():
            stmt = pg_insert(AnalyticsDaily).values(day=day, **counters)
            await session.execute(
                stmt.on_conflict_do_update(
                    index_elements=["day"],
                    set_={
                        "created_count": AnalyticsDaily.created_count + stmt.excluded.created_count,
                        "deleted_count": AnalyticsDaily.deleted_count + stmt.excluded.deleted_count,
                        "view_count": AnalyticsDaily.view_count + stmt.excluded.view_count,
                    },
                )
            )
    return len(envelopes)
