"""sensor_status

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-14 00:00:00.000000

"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0002"
down_revision: str | Sequence[str] | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    with op.batch_alter_table("telemetry_packet", schema=None) as batch_op:
        batch_op.add_column(sa.Column("sensor_status", sa.Integer(), nullable=True))


def downgrade() -> None:
    """Downgrade schema."""
    with op.batch_alter_table("telemetry_packet", schema=None) as batch_op:
        batch_op.drop_column("sensor_status")
