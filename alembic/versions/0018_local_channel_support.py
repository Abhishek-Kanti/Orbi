"""v0.1-I1: Enable 'local' channel alongside 'telegram' in MOD-01/MOD-18 tables.

Revision ID: 0018_local_channel_support
Revises: 0017_pg_graph_query_indexes
Create Date: 2026-12-20 01:30:00

Strictly additive, reversible CHECK constraint widening on:
- ``orbi_app.channel_bindings.channel``
- ``orbi_app.channel_ingress_events.channel``
- ``orbi_app.delivery_receipts.channel``

Allows local CLI/API chat sessions to reuse the exact MOD-03 / MOD-09 / MOD-18
delivery receipt and conversation attachment pipeline with zero parallel store.
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op

revision: str = "0018_local_channel_support"
down_revision: Union[str, Sequence[str], None] = "0017_pg_graph_query_indexes"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLES: tuple[tuple[str, str], ...] = (
    ("channel_bindings", "chk_channel_bindings_channel"),
    ("channel_ingress_events", "chk_channel_ingress_events_channel"),
    ("delivery_receipts", "chk_delivery_receipts_channel"),
)


def _replace_channel_check(
    table_name: str,
    constraint_name: str,
    allowed_sql: str,
    *,
    not_valid: bool = False,
) -> None:
    op.execute(
        f"""
        DO $$
        DECLARE
            c_rec RECORD;
        BEGIN
            FOR c_rec IN
                SELECT con.conname
                FROM pg_constraint con
                JOIN pg_class rel ON rel.oid = con.conrelid
                JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
                JOIN pg_attribute att
                  ON att.attrelid = rel.oid
                 AND att.attnum = ANY(con.conkey)
                WHERE nsp.nspname = 'orbi_app'
                  AND rel.relname = '{table_name}'
                  AND con.contype = 'c'
                  AND att.attname = 'channel'
            LOOP
                EXECUTE format(
                    'ALTER TABLE orbi_app.%I DROP CONSTRAINT %I',
                    '{table_name}',
                    c_rec.conname
                );
            END LOOP;
        END $$;
        """
    )
    not_valid_sql = " NOT VALID" if not_valid else ""
    op.execute(
        f"""
        ALTER TABLE orbi_app.{table_name}
            ADD CONSTRAINT {constraint_name}
            CHECK (channel IN ({allowed_sql})){not_valid_sql}
        """
    )


def upgrade() -> None:
    """Widen channel CHECK constraints from ('telegram') to ('telegram', 'local')."""
    for table_name, constraint_name in _TABLES:
        _replace_channel_check(table_name, constraint_name, "'telegram', 'local'")


def downgrade() -> None:
    """Restore channel CHECK constraints to ('telegram') without deleting existing local rows."""
    for table_name, constraint_name in _TABLES:
        _replace_channel_check(
            table_name,
            constraint_name,
            "'telegram'",
            not_valid=True,
        )
