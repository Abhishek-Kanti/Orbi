"""Add durable trace_id and optional parent_trace_id columns to orbi_app.tasks.

Revision ID: 0006_task_trace_ids
Revises: 0005_channels_and_deliveries
Create Date: 2026-11-21 15:46:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0006_task_trace_ids"
down_revision: Union[str, Sequence[str], None] = "0005_channels_and_deliveries"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add trace_id (backfilled before NOT NULL) and parent_trace_id to orbi_app.tasks."""
    op.execute("ALTER TABLE orbi_app.tasks ADD COLUMN trace_id UUID")
    op.execute("ALTER TABLE orbi_app.tasks ADD COLUMN parent_trace_id UUID")
    op.execute("UPDATE orbi_app.tasks SET trace_id = task_id WHERE trace_id IS NULL")
    op.execute("ALTER TABLE orbi_app.tasks ALTER COLUMN trace_id SET NOT NULL")
    op.execute(
        """
        CREATE INDEX idx_tasks_trace_id
            ON orbi_app.tasks (trace_id)
        """
    )
    op.execute(
        """
        CREATE INDEX idx_tasks_parent_trace_id
            ON orbi_app.tasks (parent_trace_id)
            WHERE parent_trace_id IS NOT NULL
        """
    )


def downgrade() -> None:
    """Remove trace_id and parent_trace_id indexes and columns from orbi_app.tasks."""
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_tasks_parent_trace_id")
    op.execute("DROP INDEX IF EXISTS orbi_app.idx_tasks_trace_id")
    op.execute("ALTER TABLE orbi_app.tasks DROP COLUMN IF EXISTS parent_trace_id")
    op.execute("ALTER TABLE orbi_app.tasks DROP COLUMN IF EXISTS trace_id")
