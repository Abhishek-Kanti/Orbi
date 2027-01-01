"""MOD-19 P3-0D: Allow verified outer Go CLI exit_code=1 for task_not_found absence observations.

Live verification against pinned ``noca 0.0.2`` (commit ``0807956d52a0da2664259973ceb5d1e9122dd00f``)
confirmed that the outer Go CLI ``noca task status`` wraps inner ``noca-agent`` exit code 4 as
``exit_code=1`` with structured stderr ``noca-agent: task_not_found: ...``.

This migration updates ONLY ``ck_noca_observations_state_by_kind`` on ``orbi_app.noca_observations``
to accept ``status_exit_code IN (1, 4)`` for ``DEFENSIVE_ABSENCE`` and ``CORROBORATED_ABSENCE``
while preserving ``status_error_code = 'task_not_found'`` and every corroboration/freshness invariant.

Revision ID: 0025_noca_outer_cli_absence
Revises: 0024_noca_p30b_desktop_locks
Create Date: 2026-12-31
"""

from __future__ import annotations

from alembic import op

revision = "0025_noca_outer_cli_absence"
down_revision = "0024_noca_p30b_desktop_locks"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE orbi_app.noca_observations
            DROP CONSTRAINT ck_noca_observations_state_by_kind,
            ADD CONSTRAINT ck_noca_observations_state_by_kind CHECK (
                (
                    observation_kind = 'TASK_STATUS'
                    AND status_exit_code = 0
                    AND status_error_code IS NULL
                    AND list_corroborated = FALSE
                    AND list_complete = FALSE
                    AND list_task_count IS NULL
                    AND list_response_sha256 IS NULL
                    AND reported_state IN (
                        'starting', 'running', 'awaiting_feedback', 'paused',
                        'interrupted', 'completed', 'failed', 'stopped'
                    )
                )
                OR (
                    observation_kind = 'DEFENSIVE_ABSENCE'
                    AND reported_state IS NULL
                    AND noca_revision IS NULL
                    AND status_exit_code IN (1, 4)
                    AND status_error_code = 'task_not_found'
                    AND list_corroborated = FALSE
                    AND list_complete = FALSE
                    AND list_task_count IS NULL
                    AND list_response_sha256 IS NULL
                )
                OR (
                    observation_kind = 'CORROBORATED_ABSENCE'
                    AND reported_state IS NULL
                    AND noca_revision IS NULL
                    AND status_exit_code IN (1, 4)
                    AND status_error_code = 'task_not_found'
                    AND list_corroborated = TRUE
                    AND list_complete = TRUE
                    AND list_task_count IS NOT NULL
                    AND list_response_sha256 IS NOT NULL
                )
            );
        """
    )


def downgrade() -> None:
    op.execute(
        """
        ALTER TABLE orbi_app.noca_observations
            DROP CONSTRAINT ck_noca_observations_state_by_kind,
            ADD CONSTRAINT ck_noca_observations_state_by_kind CHECK (
                (
                    observation_kind = 'TASK_STATUS'
                    AND status_exit_code = 0
                    AND status_error_code IS NULL
                    AND list_corroborated = FALSE
                    AND list_complete = FALSE
                    AND list_task_count IS NULL
                    AND list_response_sha256 IS NULL
                    AND reported_state IN (
                        'starting', 'running', 'awaiting_feedback', 'paused',
                        'interrupted', 'completed', 'failed', 'stopped'
                    )
                )
                OR (
                    observation_kind = 'DEFENSIVE_ABSENCE'
                    AND reported_state IS NULL
                    AND noca_revision IS NULL
                    AND status_exit_code = 4
                    AND status_error_code = 'task_not_found'
                    AND list_corroborated = FALSE
                    AND list_complete = FALSE
                    AND list_task_count IS NULL
                    AND list_response_sha256 IS NULL
                )
                OR (
                    observation_kind = 'CORROBORATED_ABSENCE'
                    AND reported_state IS NULL
                    AND noca_revision IS NULL
                    AND status_exit_code = 4
                    AND status_error_code = 'task_not_found'
                    AND list_corroborated = TRUE
                    AND list_complete = TRUE
                    AND list_task_count IS NOT NULL
                    AND list_response_sha256 IS NOT NULL
                )
            );
        """
    )
