from datetime import UTC, datetime

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    String,
    Text,
    desc,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from pastebin.db.base import Base


def _utcnow() -> datetime:
    return datetime.now(UTC)


class Paste(Base):
    __tablename__ = "pastes"
    __table_args__ = (
        CheckConstraint("octet_length(content) <= 524288", name="ck_pastes_content_size"),
        CheckConstraint(
            r"language ~ '^[a-z0-9+#.\-]{1,32}$'",
            name="ck_pastes_language_slug",
        ),
        CheckConstraint(
            "visibility IN ('public', 'unlisted', 'private')",
            name="ck_pastes_visibility",
        ),
        CheckConstraint("view_count >= 0", name="ck_pastes_view_count_non_negative"),
        Index("ix_pastes_owner_created", "owner_id", desc("created_at"), desc("id")),
        Index(
            "ix_pastes_public_created",
            desc("created_at"),
            desc("id"),
            postgresql_where="visibility = 'public'",
        ),
        Index("ix_pastes_expires", "expires_at", postgresql_where="expires_at IS NOT NULL"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=False), primary_key=True)
    public_id: Mapped[str] = mapped_column(String(12), unique=True)
    owner_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    title: Mapped[str] = mapped_column(String(200), default="")
    content: Mapped[str] = mapped_column(Text)
    language: Mapped[str | None] = mapped_column(String(32), nullable=True)
    visibility: Mapped[str] = mapped_column(String(10), default="unlisted")
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    view_count: Mapped[int] = mapped_column(BigInteger, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utcnow, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utcnow, server_default=func.now()
    )
