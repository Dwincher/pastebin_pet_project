import asyncio
from pathlib import Path
from typing import Any, cast

from sqlalchemy import CursorResult, delete, func, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pastebin.analytics.models import ProcessedEvent
from pastebin.core.logging import get_logger
from pastebin.outbox.models import OutboxEvent
from pastebin.outbox.publisher import wait_or_stop

logger = get_logger(__name__)

HEARTBEAT_PATH = Path("/tmp/worker-heartbeat")


async def run_maintenance(
    session_factory: async_sessionmaker[AsyncSession],
    stop: asyncio.Event,
    interval: float = 60.0,
    heartbeat_path: Path = HEARTBEAT_PATH,
) -> None:
    while not stop.is_set():
        try:
            expired_deleted = 0
            async with session_factory() as session:
                while True:
                    async with session.begin():
                        result = cast(
                            CursorResult[Any],
                            await session.execute(
                                text(
                                    "DELETE FROM pastes WHERE id IN ("
                                    "SELECT id FROM pastes WHERE expires_at IS NOT NULL "
                                    "AND expires_at < now() LIMIT 1000)"
                                )
                            ),
                        )
                        batch = result.rowcount
                    expired_deleted += batch
                    if batch < 1000:
                        break
                async with session.begin():
                    await session.execute(
                        delete(OutboxEvent).where(
                            OutboxEvent.published_at < func.now() - text("interval '7 days'")
                        )
                    )
                    await session.execute(
                        delete(ProcessedEvent).where(
                            ProcessedEvent.processed_at < func.now() - text("interval '14 days'")
                        )
                    )
                    pending = (
                        await session.execute(
                            select(func.count())
                            .select_from(OutboxEvent)
                            .where(OutboxEvent.published_at.is_(None))
                        )
                    ).scalar_one()
            heartbeat_path.touch()
            logger.info("worker_heartbeat", expired_deleted=expired_deleted, outbox_pending=pending)
        except SQLAlchemyError as exc:
            logger.warning("maintenance_failed", error=str(exc))
        await wait_or_stop(stop, interval)
