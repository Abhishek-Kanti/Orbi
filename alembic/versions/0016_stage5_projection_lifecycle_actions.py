"""MOD-10 M6.7 Stage 5: Extend global platform-operator capability actions for projection lifecycle.

Revision ID: 0016_stage5_proj_lifecycle_ops
Revises: 0015_stage4_decomm_and_del_sla
Create Date: 2026-12-13 00:00:00

Strictly additive single-constraint extension:
- Extends ``orbi_memory.memory_global_operator_consumed_capabilities.allowed_action``
  to cover the 6 Stage 5 global platform-operator lifecycle actions in addition to
  the 4 Stage 4 decommissioning actions.
- Zero new tables or columns required (reuses ``memory_projection_targets``,
  ``memory_projection_builds``, ``memory_deletion_target_states``, and
  ``memory_global_operator_consumed_capabilities`` from Migrations 0014 and 0015).
- Reversible downgrade removes Stage-5-only consumed capability rows and restores
  the exact Stage 4 4-action CHECK constraint.
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0016_stage5_proj_lifecycle_ops"
down_revision: Union[str, Sequence[str], None] = "0015_stage4_decomm_and_del_sla"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_STAGE4_ACTIONS = (
    "DECOMMISSION_VERIFIED_EMPTY",
    "RESUME_DECOMMISSION_VERIFIED_EMPTY",
    "DECOMMISSION_BREAK_GLASS_GENERATION",
    "DECOMMISSION_BREAK_GLASS_ENTIRE_PROJECTION",
)
_STAGE5_ACTIONS = (
    "REGISTER_PROJECTION_TARGET",
    "START_PROJECTION_REBUILD",
    "CANCEL_PROJECTION_REBUILD",
    "PROMOTE_PROJECTION_TARGET",
    "DRAIN_PROJECTION_TARGET",
    "ROLLBACK_PROJECTION_TARGET",
)


def upgrade() -> None:
    """Permit Stage 5 global platform-operator lifecycle actions in L8 consumed capabilities."""
    all_actions_sql = ",\n                    ".join(
        f"'{action}'" for action in (*_STAGE4_ACTIONS, *_STAGE5_ACTIONS)
    )
    # Drop the PG auto-generated 63-byte inline CHECK constraint from 0015 (and any prior name).
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_global_operator_consumed_capabilities
            DROP CONSTRAINT IF EXISTS memory_global_operator_consumed_capabiliti_allowed_action_check,
            DROP CONSTRAINT IF EXISTS memory_global_operator_consumed_capabilities_allowed_action_che,
            DROP CONSTRAINT IF EXISTS ck_memory_global_cap_allowed_action
        """
    )
    op.execute(
        f"""
        ALTER TABLE orbi_memory.memory_global_operator_consumed_capabilities
            ADD CONSTRAINT ck_memory_global_cap_allowed_action
            CHECK (
                allowed_action IN (
                    {all_actions_sql}
                )
            )
        """
    )


def downgrade() -> None:
    """Remove Stage-5-only capability records and restore Stage 4 allowed_action CHECK constraint."""
    stage5_actions_sql = ", ".join(f"'{action}'" for action in _STAGE5_ACTIONS)
    stage4_actions_sql = ",\n                    ".join(
        f"'{action}'" for action in _STAGE4_ACTIONS
    )
    op.execute(
        f"""
        DELETE FROM orbi_memory.memory_global_operator_consumed_capabilities
        WHERE allowed_action IN ({stage5_actions_sql})
        """
    )
    op.execute(
        """
        ALTER TABLE orbi_memory.memory_global_operator_consumed_capabilities
            DROP CONSTRAINT IF EXISTS ck_memory_global_cap_allowed_action,
            DROP CONSTRAINT IF EXISTS memory_global_operator_consumed_capabiliti_allowed_action_check
        """
    )
    op.execute(
        f"""
        ALTER TABLE orbi_memory.memory_global_operator_consumed_capabilities
            ADD CONSTRAINT memory_global_operator_consumed_capabiliti_allowed_action_check
            CHECK (
                allowed_action IN (
                    {stage4_actions_sql}
                )
            )
        """
    )
