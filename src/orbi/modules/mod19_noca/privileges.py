"""MOD-19 Phase 2: Fail-closed PostgreSQL least-privilege & 30-second drift verification (F-02, F-05, B-2).

Verifies at startup and periodically (default every 30.0s) that the active database runtime role
satisfies the complete v7.2 §11.6 Role ACL Matrix & F-05 Trusted-Owner Boundary:
- Non-superuser, ``NOINHERIT``, and non-owner of ``orbi_app``, all 6 NOCA tables, and all 3 functions.
- Zero ``CREATE`` on schema ``orbi_app``; zero table or column ``UPDATE``/``DELETE``/``TRUNCATE``/
  ``REFERENCES``/``TRIGGER`` on ``orbi_app.noca_observations``; zero ``UPDATE``/``TRUNCATE`` on
  ``orbi_app.noca_consumed_grants``; zero ``TRUNCATE`` on ``orbi_app.noca_executions``.
- Zero ``PUBLIC`` grants across ``orbi_app``, all 6 NOCA tables (all 7 table privileges), and all 3 functions.
- Zero ``WITH GRANT OPTION`` (``is_grantable``) for ``current_user``, ``PUBLIC``, or any usable parent role
  across schema, all 6 NOCA tables, and all 3 functions.
- Clean table-linked sequence ACLs across all 6 NOCA tables (``pg_depend`` ``relkind = 'S'``).
- Exact catalog identities for functions (``regprocedure`` OIDs), hardened ``proconfig`` closed
  exact-identifier ``search_path`` validation, and exact trigger OID/function/BEFORE/ROW/event-mask checks.
- **Latched fail-closed drift monitor:** Once a startup or 30-second audit fails or is incomplete,
  ``NocaPrivilegeDriftMonitor`` permanently latches ``drift_latched = True`` and NEVER auto-restores
  readiness (requires operator investigation and clean process restart).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
import re
import threading
from typing import Any
from uuid import UUID, uuid4

from orbi.db.pool import DatabasePools
from orbi.modules.mod19_noca.errors import NocaError

_LOGGER = logging.getLogger("orbi.mod19_noca.privileges")

CONSUME_OBSERVATION_SIGNATURE: str = (
    "orbi_app.consume_noca_observation("
    "uuid,uuid,uuid,uuid,text,text,text[],uuid,text,uuid,bigint,text,double precision,timestamptz"
    ")"
)
OBS_GUARD_FN_SIGNATURE: str = "orbi_app.fn_noca_observations_guard()"
LEGACY_GUARD_FN_SIGNATURE: str = "orbi_app.fn_noca_executions_legacy_marker_guard()"

# Closed exact-identifier allowlist matcher matching ONLY `pg_catalog, orbi_app`
# (optionally double-quoted), with zero newlines, zero extra schemas, zero `$user`,
# and zero quoted-comma/escaped-quote ambiguity. Intentionally NOT a general GUC parser.
_STRICT_SEARCH_PATH_PROCONFIG_RE = re.compile(
    r'\Asearch_path=[ \t]*(?:pg_catalog|"pg_catalog")[ \t]*,[ \t]*(?:orbi_app|"orbi_app")[ \t]*\Z'
)

REQUIRED_PRIVILEGE_AUDIT_KEYS: tuple[str, ...] = (
    # 1. Role & Non-Ownership across schema and all 6 NOCA tables (F-05)
    "is_non_super_noinherit",
    "does_not_own_schema",
    "does_not_own_observations",
    "does_not_own_executions",
    "does_not_own_consumed_grants",
    "does_not_own_desktop_targets",
    "does_not_own_sandboxes",
    "does_not_own_hil_requests",
    # 2. Effective Table & Schema Privileges for current_user (Direct + Inherited)
    "no_schema_create",
    "no_obs_table_update",
    "no_obs_table_delete",
    "no_obs_table_truncate",
    "no_obs_table_references",
    "no_obs_table_trigger",
    "has_obs_select",
    "has_obs_insert",
    "no_grants_table_update_or_truncate",
    "no_exec_table_truncate",
    # 3. Column ACLs (attacl + has_any_column_privilege)
    "no_obs_column_update",
    "no_obs_custom_column_acls",
    # 4. Complete PUBLIC Grant Revocations across schema, all 6 NOCA tables, and all 3 functions
    "public_lacks_schema_privs",
    "public_lacks_obs_privs",
    "public_lacks_grants_privs",
    "public_lacks_exec_privs",
    "public_lacks_other_noca_table_privs",
    "public_lacks_consume_execute",
    "public_lacks_guard_execute",
    # 5. WITH GRANT OPTION checks (current_user, PUBLIC, and any usable parent role)
    "no_schema_grant_options",
    "no_table_grant_options",
    "no_function_grant_options",
    # 6. Table-Linked Sequence ACL checks across all 6 NOCA tables
    "linked_sequences_clean",
    # 7. Exact Function Ownership/Security/proconfig & Trigger OID/tgfoid/tgtype Verification
    "has_consume_execute",
    "consume_fn_hardened",
    "obs_guard_fn_hardened",
    "legacy_guard_fn_hardened",
    "obs_guard_trigger_exact",
    "legacy_guard_trigger_exact",
)

P30B_REQUIRED_PRIVILEGE_AUDIT_KEYS: tuple[str, ...] = (
    "p30b_does_not_own_desktop_control_leases",
    "p30b_does_not_own_noca_force_close_ops",
    "p30b_no_leases_delete_or_truncate",
    "p30b_no_force_close_update_delete_or_truncate",
    "p30b_public_lacks_p30b_table_privs",
    "p30b_no_p30b_table_grant_options",
)

P30B_PRIVILEGE_AUDIT_SQL: str = """
WITH p30b_tables AS (
    SELECT c.oid AS tbl_oid, c.relname, c.relacl, pg_catalog.pg_get_userbyid(c.relowner) AS tbl_owner
    FROM pg_catalog.pg_class AS c
    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname = 'orbi_app'
      AND c.relkind = 'r'
      AND c.relname IN ('desktop_control_leases', 'noca_force_close_ops')
)
SELECT
    COALESCE((SELECT tbl_owner <> current_user FROM p30b_tables WHERE relname = 'desktop_control_leases'), FALSE)
        AS p30b_does_not_own_desktop_control_leases,
    COALESCE((SELECT tbl_owner <> current_user FROM p30b_tables WHERE relname = 'noca_force_close_ops'), FALSE)
        AS p30b_does_not_own_noca_force_close_ops,
    (
        pg_catalog.to_regclass('orbi_app.desktop_control_leases') IS NOT NULL
        AND NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.desktop_control_leases', 'DELETE')
        AND NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.desktop_control_leases', 'TRUNCATE')
    ) AS p30b_no_leases_delete_or_truncate,
    (
        pg_catalog.to_regclass('orbi_app.noca_force_close_ops') IS NOT NULL
        AND NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_force_close_ops', 'UPDATE')
        AND NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_force_close_ops', 'DELETE')
        AND NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_force_close_ops', 'TRUNCATE')
    ) AS p30b_no_force_close_update_delete_or_truncate,
    (
        (SELECT COUNT(*) FROM p30b_tables) = 2
        AND NOT EXISTS (
            SELECT 1
            FROM p30b_tables AS pt
            WHERE pg_catalog.has_table_privilege('public', pt.tbl_oid, 'SELECT')
               OR pg_catalog.has_table_privilege('public', pt.tbl_oid, 'INSERT')
               OR pg_catalog.has_table_privilege('public', pt.tbl_oid, 'UPDATE')
               OR pg_catalog.has_table_privilege('public', pt.tbl_oid, 'DELETE')
               OR pg_catalog.has_table_privilege('public', pt.tbl_oid, 'TRUNCATE')
               OR pg_catalog.has_table_privilege('public', pt.tbl_oid, 'REFERENCES')
               OR pg_catalog.has_table_privilege('public', pt.tbl_oid, 'TRIGGER')
        )
    ) AS p30b_public_lacks_p30b_table_privs,
    (
        (SELECT COUNT(*) FROM p30b_tables) = 2
        AND NOT EXISTS (
            SELECT 1
            FROM p30b_tables AS pt,
                 LATERAL pg_catalog.aclexplode(COALESCE(pt.relacl, ARRAY[]::aclitem[])) AS acl
            WHERE (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
              AND acl.is_grantable
        )
    ) AS p30b_no_p30b_table_grant_options
""".strip()

# Exact PostgreSQL 14–17 catalog & ACL verification query (v7.2 §11.5–§11.6).
# Uses PostgreSQL pg_trigger.tgtype bitmasks (ROW=1, BEFORE=2, INSERT=4, DELETE=8, UPDATE=16):
# - BEFORE INSERT OR UPDATE OR DELETE FOR EACH ROW = 1|2|4|8|16 = 31
# - BEFORE INSERT OR UPDATE FOR EACH ROW           = 1|2|4|16   = 23
PRIVILEGE_AUDIT_SQL: str = f"""
WITH target_fns AS (
    SELECT
        p.oid,
        p.prosecdef,
        pg_catalog.pg_get_userbyid(p.proowner) AS fn_owner,
        p.proacl,
        (
            SELECT
                COUNT(*) FILTER (WHERE cfg.setting LIKE 'search_path=%') = 1
                AND BOOL_AND(
                    cfg.setting !~ '\\Asearch_path='
                    OR (
                        cfg.setting !~ E'[\\r\\n]'
                        AND cfg.setting ~ '\\Asearch_path=[ \\t]*(?:pg_catalog|"pg_catalog")[ \\t]*,[ \\t]*(?:orbi_app|"orbi_app")[ \\t]*\\Z'
                    )
                )
            FROM pg_catalog.unnest(COALESCE(p.proconfig, ARRAY[]::text[])) AS cfg(setting)
        ) AS has_exact_hardened_search_path
    FROM pg_catalog.pg_proc AS p
    WHERE p.oid IN (
        '{CONSUME_OBSERVATION_SIGNATURE}'::regprocedure,
        '{OBS_GUARD_FN_SIGNATURE}'::regprocedure,
        '{LEGACY_GUARD_FN_SIGNATURE}'::regprocedure
    )
),
noca_tables AS (
    SELECT c.oid AS tbl_oid, c.relname, c.relacl, pg_catalog.pg_get_userbyid(c.relowner) AS tbl_owner
    FROM pg_catalog.pg_class AS c
    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname = 'orbi_app'
      AND c.relkind = 'r'
      AND c.relname IN (
          'noca_observations', 'noca_executions', 'noca_consumed_grants',
          'noca_desktop_targets', 'noca_sandboxes', 'noca_hil_requests'
      )
),
linked_sequences AS (
    SELECT
        c.oid AS seq_oid,
        c.relacl AS seq_acl,
        pg_catalog.pg_get_userbyid(c.relowner) AS seq_owner,
        d.refobjid AS parent_tbl_oid
    FROM pg_catalog.pg_depend AS d
    JOIN pg_catalog.pg_class AS c ON c.oid = d.objid AND c.relkind = 'S'
    WHERE d.refobjid IN (SELECT tbl_oid FROM noca_tables)
      AND d.deptype IN ('a', 'i')
)
SELECT
    (SELECT NOT r.rolsuper AND NOT r.rolinherit FROM pg_catalog.pg_roles AS r WHERE r.rolname = current_user) AS is_non_super_noinherit,
    (SELECT pg_catalog.pg_get_userbyid(n.nspowner) <> current_user FROM pg_catalog.pg_namespace AS n WHERE n.nspname = 'orbi_app') AS does_not_own_schema,
    COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_observations'), FALSE) AS does_not_own_observations,
    COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_executions'), FALSE) AS does_not_own_executions,
    COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_consumed_grants'), FALSE) AS does_not_own_consumed_grants,
    COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_desktop_targets'), FALSE) AS does_not_own_desktop_targets,
    COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_sandboxes'), FALSE) AS does_not_own_sandboxes,
    COALESCE((SELECT tbl_owner <> current_user FROM noca_tables WHERE relname = 'noca_hil_requests'), FALSE) AS does_not_own_hil_requests,
    NOT pg_catalog.has_schema_privilege(current_user, 'orbi_app', 'CREATE') AS no_schema_create,
    NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'UPDATE') AS no_obs_table_update,
    NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'DELETE') AS no_obs_table_delete,
    NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'TRUNCATE') AS no_obs_table_truncate,
    NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'REFERENCES') AS no_obs_table_references,
    NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'TRIGGER') AS no_obs_table_trigger,
    pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'SELECT') AS has_obs_select,
    pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_observations', 'INSERT') AS has_obs_insert,
    NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_consumed_grants', 'UPDATE')
        AND NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_consumed_grants', 'TRUNCATE') AS no_grants_table_update_or_truncate,
    NOT pg_catalog.has_table_privilege(current_user, 'orbi_app.noca_executions', 'TRUNCATE') AS no_exec_table_truncate,
    NOT pg_catalog.has_any_column_privilege(current_user, 'orbi_app.noca_observations', 'UPDATE') AS no_obs_column_update,
    NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_attribute AS a
        WHERE a.attrelid = 'orbi_app.noca_observations'::regclass
          AND a.attnum > 0
          AND NOT a.attisdropped
          AND a.attacl IS NOT NULL
    ) AS no_obs_custom_column_acls,
    NOT pg_catalog.has_schema_privilege('public', 'orbi_app', 'CREATE')
        AND NOT pg_catalog.has_schema_privilege('public', 'orbi_app', 'USAGE') AS public_lacks_schema_privs,
    NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'SELECT')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'INSERT')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'UPDATE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'DELETE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'TRUNCATE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'REFERENCES')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_observations', 'TRIGGER') AS public_lacks_obs_privs,
    NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'SELECT')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'INSERT')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'UPDATE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'DELETE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'TRUNCATE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'REFERENCES')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_consumed_grants', 'TRIGGER') AS public_lacks_grants_privs,
    NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'SELECT')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'INSERT')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'UPDATE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'DELETE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'TRUNCATE')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'REFERENCES')
        AND NOT pg_catalog.has_table_privilege('public', 'orbi_app.noca_executions', 'TRIGGER') AS public_lacks_exec_privs,
    NOT EXISTS (
        SELECT 1
        FROM noca_tables AS nt
        WHERE nt.relname IN ('noca_desktop_targets', 'noca_sandboxes', 'noca_hil_requests')
          AND (
              pg_catalog.has_table_privilege('public', nt.tbl_oid, 'SELECT')
              OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'INSERT')
              OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'UPDATE')
              OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'DELETE')
              OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'TRUNCATE')
              OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'REFERENCES')
              OR pg_catalog.has_table_privilege('public', nt.tbl_oid, 'TRIGGER')
          )
    ) AS public_lacks_other_noca_table_privs,
    NOT pg_catalog.has_function_privilege('public', '{CONSUME_OBSERVATION_SIGNATURE}', 'EXECUTE') AS public_lacks_consume_execute,
    NOT pg_catalog.has_function_privilege('public', '{OBS_GUARD_FN_SIGNATURE}', 'EXECUTE')
        AND NOT pg_catalog.has_function_privilege('public', '{LEGACY_GUARD_FN_SIGNATURE}', 'EXECUTE') AS public_lacks_guard_execute,
    NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_namespace AS n,
             LATERAL pg_catalog.aclexplode(COALESCE(n.nspacl, ARRAY[]::aclitem[])) AS acl
        WHERE n.nspname = 'orbi_app'
          AND (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
          AND acl.is_grantable
    ) AS no_schema_grant_options,
    NOT EXISTS (
        SELECT 1
        FROM noca_tables AS nt,
             LATERAL pg_catalog.aclexplode(COALESCE(nt.relacl, ARRAY[]::aclitem[])) AS acl
        WHERE (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
          AND acl.is_grantable
    ) AS no_table_grant_options,
    NOT EXISTS (
        SELECT 1
        FROM target_fns AS tf,
             LATERAL pg_catalog.aclexplode(COALESCE(tf.proacl, ARRAY[]::aclitem[])) AS acl
        WHERE (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
          AND acl.is_grantable
    ) AS no_function_grant_options,
    NOT EXISTS (
        SELECT 1
        FROM linked_sequences AS ls
        WHERE ls.seq_owner = current_user
           OR pg_catalog.has_sequence_privilege('public', ls.seq_oid, 'USAGE')
           OR pg_catalog.has_sequence_privilege('public', ls.seq_oid, 'UPDATE')
           OR pg_catalog.has_sequence_privilege('public', ls.seq_oid, 'SELECT')
           OR (
               ls.parent_tbl_oid = 'orbi_app.noca_observations'::regclass
               AND (
                   pg_catalog.has_sequence_privilege(current_user, ls.seq_oid, 'UPDATE')
                   OR pg_catalog.has_sequence_privilege(current_user, ls.seq_oid, 'USAGE')
               )
           )
           OR EXISTS (
               SELECT 1
               FROM pg_catalog.aclexplode(COALESCE(ls.seq_acl, ARRAY[]::aclitem[])) AS acl
               WHERE (acl.grantee = 0 OR pg_catalog.pg_has_role(current_user, acl.grantee, 'USAGE'))
                 AND acl.is_grantable
           )
    ) AS linked_sequences_clean,
    pg_catalog.has_function_privilege(current_user, '{CONSUME_OBSERVATION_SIGNATURE}', 'EXECUTE') AS has_consume_execute,
    COALESCE((
        SELECT tf.prosecdef
            AND tf.fn_owner <> current_user
            AND tf.has_exact_hardened_search_path
        FROM target_fns AS tf
        WHERE tf.oid = '{CONSUME_OBSERVATION_SIGNATURE}'::regprocedure
    ), FALSE) AS consume_fn_hardened,
    COALESCE((
        SELECT (NOT tf.prosecdef)
            AND tf.fn_owner <> current_user
            AND tf.has_exact_hardened_search_path
        FROM target_fns AS tf
        WHERE tf.oid = '{OBS_GUARD_FN_SIGNATURE}'::regprocedure
    ), FALSE) AS obs_guard_fn_hardened,
    COALESCE((
        SELECT (NOT tf.prosecdef)
            AND tf.fn_owner <> current_user
            AND tf.has_exact_hardened_search_path
        FROM target_fns AS tf
        WHERE tf.oid = '{LEGACY_GUARD_FN_SIGNATURE}'::regprocedure
    ), FALSE) AS legacy_guard_fn_hardened,
    EXISTS (
        SELECT 1
        FROM pg_catalog.pg_trigger AS t
        WHERE t.tgrelid = 'orbi_app.noca_observations'::regclass
          AND t.tgname = 'trg_noca_observations_guard'
          AND t.tgfoid = '{OBS_GUARD_FN_SIGNATURE}'::regprocedure
          AND t.tgenabled = 'O'
          AND NOT t.tgisinternal
          AND (t.tgtype & 31) = 31
    ) AS obs_guard_trigger_exact,
    EXISTS (
        SELECT 1
        FROM pg_catalog.pg_trigger AS t
        WHERE t.tgrelid = 'orbi_app.noca_executions'::regclass
          AND t.tgname = 'trg_noca_executions_legacy_marker_guard'
          AND t.tgfoid = '{LEGACY_GUARD_FN_SIGNATURE}'::regprocedure
          AND t.tgenabled = 'O'
          AND NOT t.tgisinternal
          AND (t.tgtype & 23) = 23
    ) AS legacy_guard_trigger_exact
""".strip()


class NocaPrivilegeContractError(NocaError):
    """Raised when the PostgreSQL least-privilege or ownership contract fails closed."""

    def __init__(
        self,
        message: str,
        *,
        failed_checks: Sequence[str] = (),
    ) -> None:
        super().__init__(
            message,
            code="noca_privilege_contract_violation",
            retryable=False,
        )
        self.failed_checks: tuple[str, ...] = tuple(failed_checks)


@dataclass(frozen=True, slots=True)
class NocaPrivilegeAuditResult:
    """Structured outcome of a PostgreSQL least-privilege & ACL audit pass."""

    passed: bool
    checked_at: datetime
    enforced: bool
    checks: Mapping[str, bool]
    failed_checks: tuple[str, ...]
    error: str | None = None


def validate_search_path_proconfig(proconfig: Sequence[str] | None) -> bool:
    """Validate ``pg_proc.proconfig`` entries using the exact closed search_path allowlist.

    Mirrors the PostgreSQL SQL predicate in ``PRIVILEGE_AUDIT_SQL``:
    - Requires exactly ONE ``search_path=...`` entry in ``proconfig``.
    - Rejects any ``\\r`` or ``\\n`` characters.
    - Accepts ONLY ``pg_catalog, orbi_app`` (each identifier optionally double-quoted).
    - Intentionally does NOT treat comma splitting and whitespace trimming as a general
      PostgreSQL GUC parser; any unexpected quoting or syntax fails closed.
    """
    if not proconfig:
        return False
    search_path_entries: list[str] = []
    for entry in proconfig:
        if not isinstance(entry, str):
            return False
        if entry.startswith("search_path="):
            search_path_entries.append(entry)
    if len(search_path_entries) != 1:
        return False
    candidate = search_path_entries[0]
    if "\n" in candidate or "\r" in candidate:
        return False
    return _STRICT_SEARCH_PATH_PROCONFIG_RE.match(candidate) is not None


def evaluate_privilege_audit_row(
    row: Mapping[str, Any] | None,
    *,
    enforced: bool,
    checked_at: datetime | None = None,
) -> NocaPrivilegeAuditResult:
    """Evaluate a catalog query row fail-closed against ``REQUIRED_PRIVILEGE_AUDIT_KEYS``."""
    ts = checked_at or datetime.now(timezone.utc)
    if row is None:
        return NocaPrivilegeAuditResult(
            passed=False,
            checked_at=ts,
            enforced=enforced,
            checks={key: False for key in REQUIRED_PRIVILEGE_AUDIT_KEYS},
            failed_checks=("catalog_query_empty_row",),
            error="Privilege catalog query returned no row",
        )
    checks: dict[str, bool] = {}
    failed: list[str] = []
    for key in REQUIRED_PRIVILEGE_AUDIT_KEYS:
        ok = row.get(key) is True
        checks[key] = ok
        if not ok:
            failed.append(key)
    return NocaPrivilegeAuditResult(
        passed=(len(failed) == 0),
        checked_at=ts,
        enforced=enforced,
        checks=checks,
        failed_checks=tuple(failed),
        error=None if not failed else f"Failed privilege checks: {', '.join(failed)}",
    )


def _emit_privilege_drift_audit(
    audit_service: Any | None,
    result: NocaPrivilegeAuditResult,
    *,
    correlation_id: UUID | None = None,
    context_label: str = "startup",
) -> None:
    if audit_service is None:
        return
    try:
        audit_service.record_event(
            correlation_id=correlation_id or uuid4(),
            event_type="noca.security.privilege_drift_detected",
            actor="system:noca_privilege_audit",
            outcome="FAILURE",
            details={
                "context": context_label,
                "enforced": result.enforced,
                "failed_checks": list(result.failed_checks),
                "error": result.error,
            },
            conn=None,
        )
    except Exception:
        _LOGGER.exception(
            "Failed to record MOD-15 audit event for noca.security.privilege_drift_detected"
        )


def verify_noca_db_privilege_contract(
    pools: DatabasePools,
    *,
    enforce: bool = True,
    audit_service: Any | None = None,
    correlation_id: UUID | None = None,
    context_label: str = "startup",
) -> NocaPrivilegeAuditResult:
    """Execute the fail-closed PostgreSQL least-privilege audit on ``pools.app_connection()``.

    Uses explicit Psycopg v3 transaction ownership (``with conn.transaction():``) so the
    pooled connection is always returned ``IDLE`` even on catalog or permission errors.
    """
    checked_at = datetime.now(timezone.utc)
    try:
        with pools.app_connection() as conn:
            with conn.transaction():
                row = conn.execute(PRIVILEGE_AUDIT_SQL).fetchone()
                p30b_present_row = conn.execute(
                    """
                    SELECT (
                        pg_catalog.to_regclass('orbi_app.desktop_control_leases') IS NOT NULL
                        OR pg_catalog.to_regclass('orbi_app.noca_force_close_ops') IS NOT NULL
                    ) AS has_p30b
                    """
                ).fetchone()
                has_p30b = (
                    isinstance(p30b_present_row, Mapping)
                    and p30b_present_row.get("has_p30b") is True
                )
                p30b_row = conn.execute(P30B_PRIVILEGE_AUDIT_SQL).fetchone() if has_p30b else None
        result = evaluate_privilege_audit_row(
            row,
            enforced=enforce,
            checked_at=checked_at,
        )
        if has_p30b:
            merged_checks = dict(result.checks)
            merged_failed = list(result.failed_checks)
            if p30b_row is None:
                for key in P30B_REQUIRED_PRIVILEGE_AUDIT_KEYS:
                    merged_checks[key] = False
                merged_failed.append("p30b_catalog_query_empty_row")
            else:
                for key in P30B_REQUIRED_PRIVILEGE_AUDIT_KEYS:
                    ok = p30b_row.get(key) is True
                    merged_checks[key] = ok
                    if not ok:
                        merged_failed.append(key)
            result = NocaPrivilegeAuditResult(
                passed=(len(merged_failed) == 0),
                checked_at=checked_at,
                enforced=enforce,
                checks=merged_checks,
                failed_checks=tuple(merged_failed),
                error=(
                    None
                    if not merged_failed
                    else f"Failed privilege checks: {', '.join(merged_failed)}"
                ),
            )
    except Exception as exc:
        result = NocaPrivilegeAuditResult(
            passed=False,
            checked_at=checked_at,
            enforced=enforce,
            checks={key: False for key in REQUIRED_PRIVILEGE_AUDIT_KEYS},
            failed_checks=("catalog_query_failed",),
            error=f"{type(exc).__name__}: {exc}",
        )

    if not result.passed:
        _emit_privilege_drift_audit(
            audit_service,
            result,
            correlation_id=correlation_id,
            context_label=context_label,
        )
        if enforce:
            _LOGGER.error(
                "NOCA PostgreSQL least-privilege contract FAILED (%s): failed_checks=%s error=%s",
                context_label,
                list(result.failed_checks),
                result.error,
            )
            raise NocaPrivilegeContractError(
                "NOCA PostgreSQL least-privilege contract violation "
                f"({context_label}): {', '.join(result.failed_checks)}",
                failed_checks=result.failed_checks,
            )
        _LOGGER.warning(
            "NOCA PostgreSQL least-privilege override active (enforce=False, %s): "
            "failed_checks=%s; prohibited in production (F-02/F-05)",
            context_label,
            list(result.failed_checks),
        )
    return result


class NocaPrivilegeDriftMonitor:
    """Startup + 30-second periodic PostgreSQL least-privilege drift verifier (F-02).

    Latched fail-closed invariant:
    - ``is_verified`` starts ``False`` and becomes ``True`` ONLY after ``run_startup_check()``
      passes with zero failed checks.
    - If ANY startup or 30-second periodic audit fails or is incomplete, ``drift_latched``
      permanently latches ``True`` and ``is_verified`` stays ``False`` for the remainder of
      the process lifetime. Subsequent passing periodic checks CANNOT restore readiness.
    """

    def __init__(
        self,
        pools: DatabasePools,
        *,
        enforce: bool = True,
        interval_seconds: float = 30.0,
        audit_service: Any | None = None,
        on_drift_detected: Callable[[NocaPrivilegeAuditResult], None] | None = None,
        shutdown_fence: Any | None = None,
    ) -> None:
        if not (10.0 <= interval_seconds <= 60.0):
            raise ValueError("interval_seconds must be between 10.0 and 60.0 seconds")
        self._pools = pools
        self._enforce = enforce
        self._interval_seconds = interval_seconds
        self._audit_service = audit_service
        self._on_drift_detected = on_drift_detected
        self._shutdown_fence = shutdown_fence

        self._lock = threading.Lock()
        self._startup_passed: bool = False
        self._drift_latched: bool = False
        self._verified: bool = False
        self._last_checked_at: datetime | None = None
        self._last_result: NocaPrivilegeAuditResult | None = None
        self._consecutive_failures: int = 0

        self._stop_event: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None
        self._inflight_future: asyncio.Future[Any] | None = None
        self._orphaned_thread_futures: set[asyncio.Future[Any]] = set()
        self._unclean_shutdown: bool = False

    @property
    def unclean_shutdown(self) -> bool:
        return self._unclean_shutdown or len(self._orphaned_thread_futures) > 0

    @property
    def orphaned_thread_count(self) -> int:
        return len(self._orphaned_thread_futures)

    @property
    def is_verified(self) -> bool:
        with self._lock:
            return self._verified and self._startup_passed and not self._drift_latched

    @property
    def drift_latched(self) -> bool:
        with self._lock:
            return self._drift_latched

    @property
    def last_checked_at(self) -> datetime | None:
        with self._lock:
            return self._last_checked_at

    @property
    def last_result(self) -> NocaPrivilegeAuditResult | None:
        with self._lock:
            return self._last_result

    @property
    def consecutive_failures(self) -> int:
        with self._lock:
            return self._consecutive_failures

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def _record_result(self, result: NocaPrivilegeAuditResult, *, is_startup: bool) -> None:
        with self._lock:
            self._last_checked_at = result.checked_at
            self._last_result = result
            if not result.passed:
                self._drift_latched = True
                self._verified = False
                self._consecutive_failures += 1
                return
            if is_startup and not self._drift_latched:
                self._startup_passed = True
                self._verified = True
                self._consecutive_failures = 0
                return
            # Periodic audit passed: NEVER restore readiness if startup never passed or drift ever latched!
            if self._startup_passed and not self._drift_latched:
                self._verified = True
                self._consecutive_failures = 0
            else:
                self._verified = False

    def run_startup_check(self) -> NocaPrivilegeAuditResult:
        """Run startup check; raises ``NocaPrivilegeContractError`` when ``enforce=True``."""
        try:
            result = verify_noca_db_privilege_contract(
                self._pools,
                enforce=self._enforce,
                audit_service=self._audit_service,
                context_label="startup",
            )
        except NocaPrivilegeContractError as exc:
            failed = NocaPrivilegeAuditResult(
                passed=False,
                checked_at=datetime.now(timezone.utc),
                enforced=self._enforce,
                checks={
                    key: (key not in exc.failed_checks)
                    for key in REQUIRED_PRIVILEGE_AUDIT_KEYS
                },
                failed_checks=exc.failed_checks,
                error=str(exc),
            )
            self._record_result(failed, is_startup=True)
            raise
        self._record_result(result, is_startup=True)
        return result

    def run_once(self) -> NocaPrivilegeAuditResult:
        """Run one periodic 30-second drift audit; latches fail-closed on any failure/incompleteness."""
        if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
            # Orphaned-thread safety (P3-0B): never touch invalidated pools/audit after shutdown
            return NocaPrivilegeAuditResult(
                passed=False,
                checked_at=datetime.now(timezone.utc),
                enforced=self._enforce,
                checks={key: False for key in REQUIRED_PRIVILEGE_AUDIT_KEYS},
                failed_checks=("runtime_shutdown_invalidated",),
                error="Runtime shutdown fence invalidated",
            )
        result = verify_noca_db_privilege_contract(
            self._pools,
            enforce=False,
            audit_service=(
                None
                if (self._shutdown_fence is not None and self._shutdown_fence.is_invalidated)
                else self._audit_service
            ),
            context_label="periodic_30s_drift_audit",
        )
        if self._shutdown_fence is not None and self._shutdown_fence.is_invalidated:
            return result
        effective_result = NocaPrivilegeAuditResult(
            passed=result.passed,
            checked_at=result.checked_at,
            enforced=self._enforce,
            checks=result.checks,
            failed_checks=result.failed_checks,
            error=result.error,
        )
        self._record_result(effective_result, is_startup=False)
        if not effective_result.passed and self._on_drift_detected is not None:
            try:
                self._on_drift_detected(effective_result)
            except Exception:
                _LOGGER.exception("NocaPrivilegeDriftMonitor on_drift_detected callback raised")
        return effective_result

    async def start(self) -> None:
        """Start the periodic 30-second drift-verification background task."""
        if self._task is not None and not self._task.done():
            return
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._loop(), name="noca-privilege-drift-monitor")

    async def stop(self, *, join_timeout_seconds: float = 10.0) -> None:
        """Stop the periodic drift-verification task and drain any in-flight DB audit thread."""
        if self._stop_event is not None:
            self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        fut = self._inflight_future
        self._inflight_future = None
        if fut is not None and not fut.done():
            try:
                await asyncio.wait_for(asyncio.shield(fut), timeout=float(join_timeout_seconds))
            except TimeoutError:
                self._unclean_shutdown = True
                self._orphaned_thread_futures.add(fut)

                def _cleanup(done_fut: asyncio.Future[Any]) -> None:
                    self._orphaned_thread_futures.discard(done_fut)
                    if not done_fut.cancelled():
                        try:
                            done_fut.exception()
                        except Exception:
                            pass

                fut.add_done_callback(_cleanup)
                _LOGGER.error(
                    "NocaPrivilegeDriftMonitor periodic audit thread exceeded shutdown join timeout (%.2fs)",
                    float(join_timeout_seconds),
                )
            except Exception:
                pass

    async def _loop(self) -> None:
        assert self._stop_event is not None
        loop = asyncio.get_running_loop()
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._interval_seconds)
                break
            except TimeoutError:
                pass
            try:
                fut = loop.run_in_executor(None, self.run_once)
                self._inflight_future = fut
                try:
                    await asyncio.shield(fut)
                finally:
                    if fut.done():
                        self._inflight_future = None
            except asyncio.CancelledError:
                raise
            except Exception:
                # Any unexpected exception latches drift fail-closed!
                failed = NocaPrivilegeAuditResult(
                    passed=False,
                    checked_at=datetime.now(timezone.utc),
                    enforced=self._enforce,
                    checks={key: False for key in REQUIRED_PRIVILEGE_AUDIT_KEYS},
                    failed_checks=("monitor_loop_exception",),
                    error="Unexpected exception in NocaPrivilegeDriftMonitor loop",
                )
                self._record_result(failed, is_startup=False)
                _LOGGER.exception("Unexpected error in NocaPrivilegeDriftMonitor loop")
