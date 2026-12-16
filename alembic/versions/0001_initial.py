"""Initial schema: users and pastes.

Revision ID: 0001
Revises:
Create Date: 2026-12-16
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "users",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=False), primary_key=True),
        sa.Column("email", sa.String(254), nullable=False),
        sa.Column("password_hash", sa.Text(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.UniqueConstraint("email", name="users_email_key"),
    )
    op.create_table(
        "pastes",
        sa.Column("id", sa.BigInteger(), sa.Identity(always=False), primary_key=True),
        sa.Column("public_id", sa.String(12), nullable=False),
        sa.Column("owner_id", sa.BigInteger(), nullable=True),
        sa.Column("title", sa.String(200), nullable=False),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column("language", sa.String(32), nullable=True),
        sa.Column("visibility", sa.String(10), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("view_count", sa.BigInteger(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pastes_pkey"),
        sa.UniqueConstraint("public_id", name="pastes_public_id_key"),
        sa.ForeignKeyConstraint(
            ["owner_id"], ["users.id"], name="pastes_owner_id_fkey", ondelete="CASCADE"
        ),
        sa.CheckConstraint("octet_length(content) <= 524288", name="ck_pastes_content_size"),
        sa.CheckConstraint(r"language ~ '^[a-z0-9+#.\-]{1,32}$'", name="ck_pastes_language_slug"),
        sa.CheckConstraint(
            "visibility IN ('public', 'unlisted', 'private')", name="ck_pastes_visibility"
        ),
        sa.CheckConstraint("view_count >= 0", name="ck_pastes_view_count_non_negative"),
    )
    op.create_index(
        "ix_pastes_owner_created",
        "pastes",
        ["owner_id", sa.text("created_at DESC"), sa.text("id DESC")],
    )
    op.create_index(
        "ix_pastes_public_created",
        "pastes",
        [sa.text("created_at DESC"), sa.text("id DESC")],
        postgresql_where=sa.text("visibility = 'public'"),
    )
    op.create_index(
        "ix_pastes_expires",
        "pastes",
        ["expires_at"],
        postgresql_where=sa.text("expires_at IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_pastes_expires", table_name="pastes")
    op.drop_index("ix_pastes_public_created", table_name="pastes")
    op.drop_index("ix_pastes_owner_created", table_name="pastes")
    op.drop_table("pastes")
    op.drop_table("users")
