from datetime import UTC, date, datetime
from uuid import UUID

from sqlalchemy import BigInteger, Date, DateTime, Integer, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column

from pastebin.db.base import Base


def _utcnow() -> datetime:
    return datetime.now(UTC)


class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    event_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utcnow, server_default=func.now()
    )


class AnalyticsDaily(Base):
    __tablename__ = "analytics_daily"

    day: Mapped[date] = mapped_column(Date, primary_key=True)
    created_count: Mapped[int] = mapped_column(Integer, default=0)
    deleted_count: Mapped[int] = mapped_column(Integer, default=0)
    view_count: Mapped[int] = mapped_column(BigInteger, default=0)
