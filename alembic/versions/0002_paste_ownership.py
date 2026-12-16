"""Require paste ownership: drop anonymous pastes, owner_id NOT NULL.

Anonymous pastes were created before authentication existed (iteration 1, D1).
They have no owner to claim them, so they are removed before tightening the column.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-16
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("DELETE FROM pastes WHERE owner_id IS NULL")
    op.alter_column("pastes", "owner_id", existing_type=sa.BigInteger(), nullable=False)


def downgrade() -> None:
    op.alter_column("pastes", "owner_id", existing_type=sa.BigInteger(), nullable=True)
