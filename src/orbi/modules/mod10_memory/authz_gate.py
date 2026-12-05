"""MOD-10: Stage-3 mandatory pre-fusion PostgreSQL tombstone & fail-closed OpenFGA gate."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from uuid import UUID

from orbi.db.pool import DatabasePools
from orbi.logging_config import log_event
from orbi.modules.mod09_authz import AuthorizationService, format_ref
from orbi.modules.mod10_memory.models import (
    AuthorizedMemoryFilterResult,
    DeletionState,
    MemoryAuthContext,
)

_LOGGER = logging.getLogger("orbi.mod10_memory")


class BranchAuthzFilter:
    """Authoritative Stage-3 pre-fusion gate combining PG tombstones and MOD-09 OpenFGA.

    Every retrieval branch (including relational graph projections) MUST pass candidate
    ``memory_unit_id``s through this gate before results enter fusion, reranking, or
    LLM prompt context. Never relies on DB ``visibility_scope`` or ``sharing_basis``
    for authorization decisions.
    """

    def __init__(
        self,
        pools: DatabasePools,
        *,
        authz_service: AuthorizationService,
    ) -> None:
        self._pools = pools
        self._authz_service = authz_service

    def verify_actor_tenant_access(
        self,
        *,
        auth_ctx: MemoryAuthContext,
    ) -> tuple[bool, bool, str]:
        """Verify actor tenant membership via fail-closed OpenFGA check.

        Returns ``(allowed, failed_closed, reason)``. Ensures OpenFGA outage and membership
        semantics remain consistent even when a queried entity has zero active Gate-A sources.
        """
        check = self._authz_service.check(
            user=format_ref("user", auth_ctx.actor_user_id),
            relation="member",
            obj=format_ref("tenant", auth_ctx.tenant_id),
            correlation_id=auth_ctx.correlation_id,
        )
        return (check.allowed, check.failed_closed, check.reason)

    def filter_authorized_active_ids(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_ids: Sequence[UUID],
        active_belief_only: bool = True,
    ) -> AuthorizedMemoryFilterResult:
        """Filter ``candidate_ids`` through PG tombstone check + fail-closed OpenFGA batch check."""
        unique_ids = tuple(dict.fromkeys(candidate_ids))
        if not unique_ids:
            return AuthorizedMemoryFilterResult(
                authorized_ids=(),
                blocked_tombstone_or_inactive_ids=(),
                denied_authz_ids=(),
                policy_version=None,
                failed_closed=False,
                reason="EMPTY_CANDIDATES",
            )

        # Gate A: Authoritative PostgreSQL tombstone, tenant, and private-scope defense-in-depth gate.
        # Sharing requires BOTH PostgreSQL visibility != 'private_user' AND OpenFGA reader == ALLOW.
        try:
            with self._pools.memory_connection() as conn:
                if active_belief_only:
                    rows = conn.execute(
                        """
                        SELECT memory_unit_id
                        FROM orbi_memory.memory_units
                        WHERE tenant_id = %s
                          AND memory_unit_id = ANY(%s)
                          AND deletion_state = %s
                          AND recorded_to IS NULL
                          AND (visibility_scope <> 'private_user' OR owner_principal = %s)
                        """,
                        (
                            auth_ctx.tenant_id,
                            list(unique_ids),
                            DeletionState.ACTIVE.value,
                            auth_ctx.actor_principal,
                        ),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT memory_unit_id
                        FROM orbi_memory.memory_units
                        WHERE tenant_id = %s
                          AND memory_unit_id = ANY(%s)
                          AND deletion_state = %s
                          AND (visibility_scope <> 'private_user' OR owner_principal = %s)
                        """,
                        (
                            auth_ctx.tenant_id,
                            list(unique_ids),
                            DeletionState.ACTIVE.value,
                            auth_ctx.actor_principal,
                        ),
                    ).fetchall()
        except Exception as exc:
            log_event(
                _LOGGER,
                logging.ERROR,
                "memory.authz_gate.tombstone_check_failed",
                f"Failed closed during PostgreSQL tombstone check ({type(exc).__name__})",
                module="MOD-10",
                correlation_id=auth_ctx.correlation_id,
                metadata={"candidate_count": len(unique_ids)},
                exc_info=True,
            )
            return AuthorizedMemoryFilterResult(
                authorized_ids=(),
                blocked_tombstone_or_inactive_ids=unique_ids,
                denied_authz_ids=(),
                policy_version=None,
                failed_closed=True,
                reason="TOMBSTONE_STORE_UNAVAILABLE",
            )

        active_set = {row["memory_unit_id"] for row in rows}
        active_candidates = tuple(mid for mid in unique_ids if mid in active_set)
        blocked_tombstones = tuple(mid for mid in unique_ids if mid not in active_set)

        if not active_candidates:
            return AuthorizedMemoryFilterResult(
                authorized_ids=(),
                blocked_tombstone_or_inactive_ids=blocked_tombstones,
                denied_authz_ids=(),
                policy_version=None,
                failed_closed=False,
                reason="ALL_BLOCKED_BY_TOMBSTONE_GATE",
            )

        # Gate B: Fail-closed OpenFGA batch authorization (never trust DB sharing_basis).
        authz_result = self._authz_service.filter_authorized_memory_units(
            tenant_id=auth_ctx.tenant_id,
            user_id=auth_ctx.actor_user_id,
            memory_unit_ids=active_candidates,
            correlation_id=auth_ctx.correlation_id,
        )
        if authz_result.failed_closed:
            log_event(
                _LOGGER,
                logging.WARNING,
                "memory.authz_gate.failed_closed",
                f"MOD-09 OpenFGA failed closed during memory authz gate ({authz_result.reason})",
                module="MOD-10",
                correlation_id=auth_ctx.correlation_id,
                metadata={
                    "candidate_count": len(unique_ids),
                    "active_candidate_count": len(active_candidates),
                    "reason": authz_result.reason,
                },
            )
            return AuthorizedMemoryFilterResult(
                authorized_ids=(),
                blocked_tombstone_or_inactive_ids=blocked_tombstones,
                denied_authz_ids=active_candidates,
                policy_version=None,
                failed_closed=True,
                reason=authz_result.reason,
            )

        return AuthorizedMemoryFilterResult(
            authorized_ids=authz_result.authorized_ids,
            blocked_tombstone_or_inactive_ids=blocked_tombstones,
            denied_authz_ids=authz_result.denied_ids,
            policy_version=authz_result.policy_version,
            failed_closed=False,
            reason=authz_result.reason,
        )
