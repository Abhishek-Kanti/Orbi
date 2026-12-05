"""MOD-10: Shared bitemporal SQL predicate builder for FTS, Vector, and Temporal retrieval branches."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from orbi.modules.mod10_memory.models import TemporalConstraint, TemporalQueryMode


def is_active_belief_only(constraint: TemporalConstraint | None = None) -> bool:
    """Return ``True`` when ``constraint`` queries current active beliefs (no historical/system-time replay)."""
    resolved = constraint or TemporalConstraint(mode=TemporalQueryMode.CURRENT)
    return resolved.as_of_recorded_ts is None and resolved.mode == TemporalQueryMode.CURRENT


def build_bitemporal_sql_predicate(
    constraint: TemporalConstraint | None = None,
    *,
    now_utc: datetime | None = None,
    table_alias: str = "u",
) -> tuple[list[str], list[Any], bool]:
    """Build parameterized PostgreSQL bitemporal clauses matching M6.2 and DOC-HLD-001 §3.1 semantics.

    Returns ``(clauses, params, active_belief_only)`` where:
    - ``deletion_state = 'ACTIVE'`` is ALWAYS enforced regardless of temporal mode.
    - ``CURRENT`` returns only Orbi's active non-superseded real-world beliefs at ``now_utc``.
    - ``HISTORICAL`` (with ``as_of_recorded_ts IS NULL``) returns current beliefs AND prior
      real-world eras closed via ``SUPERSEDE_SUCCESSION`` (preserving historical eras while
      excluding retired ``REFINE`` drafts and ``SUPERSEDE_CORRECTION`` errors).
    - ``HISTORICAL`` / ``RANGE`` with ``as_of_recorded_ts`` reconstructs Orbi's exact system-time
      belief snapshot at ``as_of_recorded_ts`` alongside valid-time predicates (``MEM-EVAL-07``).
    """
    resolved = constraint or TemporalConstraint(mode=TemporalQueryMode.CURRENT)
    resolved_now = now_utc or datetime.now(timezone.utc)
    if resolved_now.tzinfo is None or resolved_now.utcoffset() is None:
        raise ValueError("now_utc must be timezone-aware")

    if not table_alias or not table_alias.strip():
        raise ValueError("table_alias must be a non-empty SQL alias (e.g. 'u') for correlated subqueries")
    prefix = f"{table_alias.strip()}."
    clauses: list[str] = [f"{prefix}deletion_state = 'ACTIVE'"]
    params: list[Any] = []

    if resolved.as_of_recorded_ts is not None:
        # System-time reconstruction: beliefs Orbi held at `as_of_recorded_ts`.
        clauses.append(f"{prefix}recorded_from <= %s")
        clauses.append(f"({prefix}recorded_to IS NULL OR {prefix}recorded_to > %s)")
        params.extend([resolved.as_of_recorded_ts, resolved.as_of_recorded_ts])
        active_belief_only = False

        if resolved.mode == TemporalQueryMode.CURRENT:
            point_ts = resolved.target_ts or resolved_now
            clauses.append(f"{prefix}valid_from <= %s")
            clauses.append(f"({prefix}valid_to IS NULL OR {prefix}valid_to > %s)")
            params.extend([point_ts, point_ts])
        elif resolved.mode == TemporalQueryMode.HISTORICAL:
            if resolved.target_ts is not None:
                clauses.append(f"{prefix}valid_from <= %s")
                clauses.append(f"({prefix}valid_to IS NULL OR {prefix}valid_to > %s)")
                params.extend([resolved.target_ts, resolved.target_ts])
        elif resolved.mode == TemporalQueryMode.RANGE:
            if resolved.range_end is not None:
                clauses.append(f"{prefix}valid_from < %s")
                params.append(resolved.range_end)
            if resolved.range_start is not None:
                clauses.append(f"({prefix}valid_to IS NULL OR {prefix}valid_to > %s)")
                params.append(resolved.range_start)
        return clauses, params, active_belief_only

    # Current system-time view (as_of_recorded_ts is None)
    if resolved.mode == TemporalQueryMode.CURRENT:
        point_ts = resolved.target_ts or resolved_now
        clauses.append(f"{prefix}recorded_to IS NULL")
        clauses.append(f"{prefix}superseded_by IS NULL")
        clauses.append(f"{prefix}valid_from <= %s")
        clauses.append(f"({prefix}valid_to IS NULL OR {prefix}valid_to > %s)")
        params.extend([point_ts, point_ts])
        return clauses, params, True

    # HISTORICAL / RANGE under current system-time understanding:
    # Include active beliefs (recorded_to IS NULL) OR real-world historical eras closed via
    # SUPERSEDE_SUCCESSION (never exposing retired REFINE drafts or SUPERSEDE_CORRECTION errors).
    clauses.append(
        f"("
        f"{prefix}recorded_to IS NULL "
        f"OR ("
        f"{prefix}recorded_to IS NOT NULL "
        f"AND {prefix}valid_to IS NOT NULL "
        f"AND {prefix}valid_to > {prefix}valid_from "
        f"AND EXISTS ("
        f"SELECT 1 FROM orbi_memory.memory_units _nxt "
        f"WHERE _nxt.tenant_id = {prefix}tenant_id "
        f"AND _nxt.memory_unit_id = {prefix}superseded_by "
        f"AND _nxt.resolution_origin = 'SUPERSEDE_SUCCESSION'"
        f")"
        f")"
        f")"
    )

    if resolved.mode == TemporalQueryMode.HISTORICAL:
        if resolved.target_ts is not None:
            clauses.append(f"{prefix}valid_from <= %s")
            clauses.append(f"({prefix}valid_to IS NULL OR {prefix}valid_to > %s)")
            params.extend([resolved.target_ts, resolved.target_ts])
    elif resolved.mode == TemporalQueryMode.RANGE:
        if resolved.range_end is not None:
            clauses.append(f"{prefix}valid_from < %s")
            params.append(resolved.range_end)
        if resolved.range_start is not None:
            clauses.append(f"({prefix}valid_to IS NULL OR {prefix}valid_to > %s)")
            params.append(resolved.range_start)

    return clauses, params, False
