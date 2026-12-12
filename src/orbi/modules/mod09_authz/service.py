"""MOD-09: Fail-closed OpenFGA Authorization Service, bootstrap, and policy tracking."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from orbi.db.pool import DatabasePools
from orbi.modules.mod07_tool_registry import ResourceRelation, ToolDefinition, ToolStatus
from orbi.modules.mod09_authz.client import (
    OpenFGAClient,
    OpenFGAClientError,
    OpenFGAError,
    TupleKey,
)
from orbi.modules.mod09_authz.model import (
    clone_default_model,
    compute_model_schema_hash,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_SAFE_RAW_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def format_ref(entity_type: str, raw_id: str | UUID) -> str:
    """Normalize a typed OpenFGA identifier while blocking injection or cross-type spoofing.

    Accepts either an unqualified safe ID (e.g. ``'alice'`` -> ``'user:alice'``) or a
    correctly typed reference (``'user:alice'`` -> ``'user:alice'``). Rejects empty strings,
    whitespace, ``#`` userset markers, or mismatched type prefixes.
    """
    raw_str = str(raw_id) if isinstance(raw_id, UUID) else raw_id
    if not isinstance(raw_str, str):
        raise ValueError(f"Expected string/UUID for {entity_type} reference")
    if not raw_str or raw_str != raw_str.strip():
        raise ValueError(f"Invalid {entity_type} identifier {raw_str!r}: empty or padded whitespace")
    if "#" in raw_str or any(ch.isspace() for ch in raw_str):
        raise ValueError(f"Invalid {entity_type} identifier {raw_str!r}: forbidden characters")

    if ":" in raw_str:
        prefix, _, remainder = raw_str.partition(":")
        if prefix != entity_type:
            raise ValueError(
                f"Entity type mismatch: expected prefix '{entity_type}:', got {raw_str!r}"
            )
        identifier = remainder
    else:
        identifier = raw_str

    if not _SAFE_RAW_ID_RE.match(identifier):
        raise ValueError(f"Invalid {entity_type} identifier component: {identifier!r}")
    return f"{entity_type}:{identifier}"


@dataclass(frozen=True)
class PolicyState:
    """Snapshot of bootstrapped OpenFGA store, model ID, and monotonic ``policy_version``."""

    store_name: str
    openfga_store_id: str
    openfga_model_id: str
    model_schema_hash: str
    policy_version: int
    updated_by: str
    updated_at: datetime | None = None


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single direct authorization check."""

    allowed: bool
    policy_version: int | None
    reason: str
    failed_closed: bool = False


@dataclass(frozen=True)
class Stage1DiscoveryResult:
    """Result of ADR-002 Stage-1 authorized tool filtering."""

    authorized_tools: tuple[ToolDefinition, ...]
    denied_tool_ids: tuple[str, ...]
    policy_version: int | None
    failed_closed: bool
    reason: str


@dataclass(frozen=True)
class Stage2AuthzResult:
    """Result of ADR-002 Stage-2 pre-execution OpenFGA validation."""

    allowed: bool
    policy_version: int | None
    reason: str
    failed_closed: bool
    failed_checks: tuple[str, ...] = ()


@dataclass(frozen=True)
class MemoryAuthzFilterResult:
    """Result of fail-closed MOD-09 batch authorization filtering for ``memory_unit`` IDs."""

    authorized_ids: tuple[UUID, ...]
    denied_ids: tuple[UUID, ...]
    policy_version: int | None
    failed_closed: bool
    reason: str


def _row_to_policy_state(row: dict[str, Any]) -> PolicyState:
    return PolicyState(
        store_name=row["store_name"],
        openfga_store_id=row["openfga_store_id"],
        openfga_model_id=row["openfga_model_id"],
        model_schema_hash=row["model_schema_hash"],
        policy_version=int(row["policy_version"]),
        updated_by=row["updated_by"],
        updated_at=row["updated_at"],
    )


class AuthorizationService:
    """MOD-09 Authorization Service backed by OpenFGA + PostgreSQL policy version tracking."""

    def __init__(
        self,
        pools: DatabasePools,
        client: OpenFGAClient,
        *,
        store_name: str = "orbi",
        audit_service: AuditService | None = None,
    ) -> None:
        cleaned_store = store_name.strip()
        if not cleaned_store:
            raise ValueError("store_name must not be empty")
        self._pools = pools
        self._client = client
        self._store_name = cleaned_store
        self._audit_service = audit_service

    @property
    def store_name(self) -> str:
        """Return the configured logical store name."""
        return self._store_name

    def get_policy_state(self) -> PolicyState | None:
        """Read current persisted policy state from ``orbi_app.authz_policy_state``."""
        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                SELECT
                    store_name,
                    openfga_store_id,
                    openfga_model_id,
                    model_schema_hash,
                    policy_version,
                    updated_by,
                    updated_at
                FROM orbi_app.authz_policy_state
                WHERE store_name = %s
                """,
                (self._store_name,),
            ).fetchone()
        return _row_to_policy_state(row) if row is not None else None

    def bootstrap(
        self,
        model: dict[str, Any] | None = None,
        *,
        actor: str = "system:bootstrap",
        correlation_id: UUID | None = None,
    ) -> PolicyState:
        """Idempotently ensure OpenFGA store, authorization model, and ``policy_version`` exist.

        - Creates store ``self._store_name`` in OpenFGA if absent.
        - Uploads ``model`` (default household-extensible schema) if missing or hash changed.
        - Increments ``policy_version`` monotonically whenever ``model_schema_hash`` changes.
        """
        target_model = clone_default_model() if model is None else model
        schema_hash = compute_model_schema_hash(target_model)

        stores = self._client.list_stores()
        matching_store = next((s for s in stores if s.get("name") == self._store_name), None)
        if matching_store is None:
            matching_store = self._client.create_store(self._store_name)
        openfga_store_id = str(matching_store["id"])

        existing = self.get_policy_state()
        if (
            existing is not None
            and existing.openfga_store_id == openfga_store_id
            and existing.model_schema_hash == schema_hash
        ):
            existing_models = self._client.list_authorization_models(openfga_store_id)
            if any(m.get("id") == existing.openfga_model_id for m in existing_models):
                return existing

        openfga_model_id = self._client.write_authorization_model(
            openfga_store_id,
            target_model,
        )

        with self._pools.app_connection() as conn:
            if existing is None:
                row = conn.execute(
                    """
                    INSERT INTO orbi_app.authz_policy_state (
                        store_name,
                        openfga_store_id,
                        openfga_model_id,
                        model_schema_hash,
                        policy_version,
                        updated_by
                    )
                    VALUES (%s, %s, %s, %s, 1, %s)
                    RETURNING
                        store_name,
                        openfga_store_id,
                        openfga_model_id,
                        model_schema_hash,
                        policy_version,
                        updated_by,
                        updated_at
                    """,
                    (
                        self._store_name,
                        openfga_store_id,
                        openfga_model_id,
                        schema_hash,
                        actor,
                    ),
                ).fetchone()
                event_type = "authz.bootstrap.initialized"
            else:
                row = conn.execute(
                    """
                    UPDATE orbi_app.authz_policy_state
                    SET openfga_store_id = %s,
                        openfga_model_id = %s,
                        model_schema_hash = %s,
                        policy_version = policy_version + 1,
                        updated_by = %s,
                        updated_at = now()
                    WHERE store_name = %s
                    RETURNING
                        store_name,
                        openfga_store_id,
                        openfga_model_id,
                        model_schema_hash,
                        policy_version,
                        updated_by,
                        updated_at
                    """,
                    (
                        openfga_store_id,
                        openfga_model_id,
                        schema_hash,
                        actor,
                        self._store_name,
                    ),
                ).fetchone()
                event_type = "authz.model.upgraded"

            assert row is not None
            state = _row_to_policy_state(row)

            if self._audit_service is not None:
                self._audit_service.record_event(
                    correlation_id=correlation_id or uuid4(),
                    event_type=event_type,
                    actor=actor,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "store_name": state.store_name,
                        "openfga_store_id": state.openfga_store_id,
                        "openfga_model_id": state.openfga_model_id,
                        "model_schema_hash": state.model_schema_hash,
                        "policy_version": state.policy_version,
                    },
                    conn=conn,
                )

        return state

    def update_policy_tuples(
        self,
        *,
        writes: Sequence[TupleKey] = (),
        deletes: Sequence[TupleKey] = (),
        actor: str = "system:policy_admin",
        correlation_id: UUID | None = None,
    ) -> PolicyState:
        """Apply OpenFGA tuple mutations and atomically advance PostgreSQL ``policy_version``."""
        state = self.get_policy_state()
        if state is None:
            raise RuntimeError(
                f"Authorization store {self._store_name!r} is not bootstrapped"
            )
        if not writes and not deletes:
            return state

        self._client.write_tuples(
            state.openfga_store_id,
            writes=writes,
            deletes=deletes,
            authorization_model_id=state.openfga_model_id,
        )

        with self._pools.app_connection() as conn:
            row = conn.execute(
                """
                UPDATE orbi_app.authz_policy_state
                SET policy_version = policy_version + 1,
                    updated_by = %s,
                    updated_at = now()
                WHERE store_name = %s
                RETURNING
                    store_name,
                    openfga_store_id,
                    openfga_model_id,
                    model_schema_hash,
                    policy_version,
                    updated_by,
                    updated_at
                """,
                (actor, self._store_name),
            ).fetchone()
            assert row is not None
            updated_state = _row_to_policy_state(row)

            if self._audit_service is not None:
                self._audit_service.record_event(
                    correlation_id=correlation_id or uuid4(),
                    event_type="authz.policy.tuples_updated",
                    actor=actor,
                    outcome=AuditOutcome.SUCCESS,
                    details={
                        "store_name": updated_state.store_name,
                        "policy_version": updated_state.policy_version,
                        "write_count": len(writes),
                        "delete_count": len(deletes),
                    },
                    conn=conn,
                )

        return updated_state

    def register_entity_tuples(
        self,
        *,
        writes: Sequence[TupleKey],
        actor: str = "system:task_manager",
        correlation_id: UUID | None = None,
        timeout_seconds: float | None = None,
        timeout_provider: Callable[[str], float | None] | None = None,
    ) -> PolicyState:
        """Register resource-instance relationship tuples without bumping ``policy_version``.

        Intended for creating new runtime entities (such as ``task`` or
        ``interaction_request`` ownership/responder/approver bindings) so unrelated
        active approvals do not incur false ``policy_version`` drift.
        """
        state = self.get_policy_state()
        if state is None:
            raise RuntimeError(
                f"Authorization store {self._store_name!r} is not bootstrapped"
            )
        if not writes:
            return state

        unique_writes = list(dict.fromkeys(writes))

        def _timeout_kwargs(operation: str) -> dict[str, Any]:
            resolved = (
                timeout_provider(operation)
                if timeout_provider is not None
                else timeout_seconds
            )
            return {"timeout_seconds": resolved} if resolved is not None else {}

        def _find_missing(candidates: Sequence[TupleKey]) -> list[TupleKey]:
            result: list[TupleKey] = []
            for tuple_key in candidates:
                existing = self._client.read_tuples(
                    state.openfga_store_id,
                    user=tuple_key.user,
                    relation=tuple_key.relation,
                    object=tuple_key.object,
                    **_timeout_kwargs("read_tuples"),
                )
                if tuple_key not in existing:
                    result.append(tuple_key)
            return result

        missing = _find_missing(unique_writes)
        written_count = 0

        if missing:
            try:
                self._client.write_tuples(
                    state.openfga_store_id,
                    writes=missing,
                    authorization_model_id=state.openfga_model_id,
                    **_timeout_kwargs("write_tuples"),
                )
                written_count = len(missing)
            except OpenFGAClientError:
                # Handle concurrent duplicate-write races idempotently by re-checking OpenFGA state.
                still_missing = _find_missing(unique_writes)
                if still_missing:
                    self._client.write_tuples(
                        state.openfga_store_id,
                        writes=still_missing,
                        authorization_model_id=state.openfga_model_id,
                        **_timeout_kwargs("write_tuples_retry"),
                    )
                    written_count = len(still_missing)

        if self._audit_service is not None:
            self._audit_service.record_event(
                correlation_id=correlation_id or uuid4(),
                event_type="authz.entity.tuples_registered",
                actor=actor,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "store_name": state.store_name,
                    "policy_version": state.policy_version,
                    "requested_count": len(unique_writes),
                    "written_count": written_count,
                },
            )

        return state

    def delete_entity_tuples(
        self,
        *,
        deletes: Sequence[TupleKey],
        actor: str = "system:memory_manager",
        correlation_id: UUID | None = None,
        timeout_seconds: float | None = None,
        timeout_provider: Callable[[str], float | None] | None = None,
    ) -> PolicyState:
        """Idempotently remove resource-instance tuples without bumping ``policy_version``."""
        state = self.get_policy_state()
        if state is None:
            raise RuntimeError(
                f"Authorization store {self._store_name!r} is not bootstrapped"
            )
        if not deletes:
            return state

        unique_deletes = list(dict.fromkeys(deletes))

        def _timeout_kwargs(operation: str) -> dict[str, Any]:
            resolved = (
                timeout_provider(operation)
                if timeout_provider is not None
                else timeout_seconds
            )
            return {"timeout_seconds": resolved} if resolved is not None else {}

        def _find_present(candidates: Sequence[TupleKey]) -> list[TupleKey]:
            result: list[TupleKey] = []
            for tuple_key in candidates:
                existing = self._client.read_tuples(
                    state.openfga_store_id,
                    user=tuple_key.user,
                    relation=tuple_key.relation,
                    object=tuple_key.object,
                    **_timeout_kwargs("read_tuples"),
                )
                if tuple_key in existing:
                    result.append(tuple_key)
            return result

        present = _find_present(unique_deletes)
        deleted_count = 0

        if present:
            try:
                self._client.write_tuples(
                    state.openfga_store_id,
                    deletes=present,
                    authorization_model_id=state.openfga_model_id,
                    **_timeout_kwargs("write_tuples"),
                )
                deleted_count = len(present)
            except OpenFGAClientError:
                # Handle concurrent already-deleted races idempotently by re-checking OpenFGA state.
                still_present = _find_present(unique_deletes)
                if still_present:
                    self._client.write_tuples(
                        state.openfga_store_id,
                        deletes=still_present,
                        authorization_model_id=state.openfga_model_id,
                        **_timeout_kwargs("write_tuples_retry"),
                    )
                    deleted_count = len(still_present)

        if self._audit_service is not None:
            self._audit_service.record_event(
                correlation_id=correlation_id or uuid4(),
                event_type="authz.entity.tuples_deleted",
                actor=actor,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "store_name": state.store_name,
                    "policy_version": state.policy_version,
                    "requested_count": len(unique_deletes),
                    "deleted_count": deleted_count,
                },
            )

        return state

    def read_object_tuples(
        self,
        *,
        obj: str,
        page_size: int | None = None,
        max_pages: int | None = None,
        timeout_seconds: float | None = None,
    ) -> list[TupleKey]:
        """Exhaustively read all OpenFGA tuples currently attached to ``obj``."""
        state = self.get_policy_state()
        if state is None:
            raise RuntimeError(
                f"Authorization store {self._store_name!r} is not bootstrapped"
            )
        kwargs: dict[str, Any] = {}
        if page_size is not None:
            kwargs["page_size"] = page_size
        if max_pages is not None:
            kwargs["max_pages"] = max_pages
        if timeout_seconds is not None:
            kwargs["timeout_seconds"] = timeout_seconds
        return self._client.read_tuples(state.openfga_store_id, object=obj, **kwargs)

    def _audit(
        self,
        *,
        correlation_id: UUID | None,
        event_type: str,
        actor: str,
        outcome: AuditOutcome,
        details: dict[str, Any],
    ) -> None:
        if self._audit_service is None:
            return
        self._audit_service.record_event(
            correlation_id=correlation_id or uuid4(),
            event_type=event_type,
            actor=actor,
            outcome=outcome,
            details=details,
        )

    def check(
        self,
        *,
        user: str,
        relation: str,
        obj: str,
        correlation_id: UUID | None = None,
    ) -> CheckResult:
        """Perform a direct fail-closed OpenFGA check."""
        try:
            if not isinstance(user, str) or "#" in user:
                raise ValueError(
                    f"Direct check subject must be a concrete typed identity without '#': {user!r}"
                )
            tuple_key = TupleKey(user=user, relation=relation, object=obj)
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.check",
                actor=str(user),
                outcome=AuditOutcome.DENIED,
                details={"reason": "INVALID_AUTHZ_INPUT", "error": str(exc)},
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.check",
                actor=tuple_key.user,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "AUTHZ_NOT_BOOTSTRAPPED",
                    "relation": tuple_key.relation,
                    "object": tuple_key.object,
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
                failed_closed=True,
            )

        try:
            allowed = self._client.check(
                state.openfga_store_id,
                tuple_key,
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.check",
                actor=tuple_key.user,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "relation": tuple_key.relation,
                    "object": tuple_key.object,
                    "error": str(exc),
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_UNAVAILABLE",
                failed_closed=True,
            )

        reason = "ALLOW" if allowed else "AUTHZ_DENIED"
        self._audit(
            correlation_id=correlation_id,
            event_type="authz.check",
            actor=tuple_key.user,
            outcome=AuditOutcome.SUCCESS if allowed else AuditOutcome.DENIED,
            details={
                "reason": reason,
                "policy_version": state.policy_version,
                "relation": tuple_key.relation,
                "object": tuple_key.object,
            },
        )
        return CheckResult(
            allowed=allowed,
            policy_version=state.policy_version,
            reason=reason,
            failed_closed=False,
        )

    def filter_authorized_tools(
        self,
        *,
        tenant_id: str | UUID,
        user_id: str | UUID,
        agent_id: str,
        instance_id: str,
        candidate_tools: Sequence[ToolDefinition],
        correlation_id: UUID | None = None,
    ) -> Stage1DiscoveryResult:
        """Filter candidate tools via OpenFGA across ``(tenant, user, agent, instance)`` (ADR-002)."""
        try:
            tenant_ref = format_ref("tenant", tenant_id)
            user_ref = format_ref("user", user_id)
            agent_ref = format_ref("agent", agent_id)
            instance_ref = format_ref("instance", instance_id)
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.stage1_discovery",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={"reason": "INVALID_AUTHZ_INPUT", "error": str(exc)},
            )
            return Stage1DiscoveryResult(
                authorized_tools=(),
                denied_tool_ids=tuple(t.tool_id for t in candidate_tools),
                policy_version=None,
                failed_closed=True,
                reason="INVALID_AUTHZ_INPUT",
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.stage1_discovery",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={"reason": "AUTHZ_NOT_BOOTSTRAPPED", "agent_id": agent_ref},
            )
            return Stage1DiscoveryResult(
                authorized_tools=(),
                denied_tool_ids=tuple(t.tool_id for t in candidate_tools),
                policy_version=None,
                failed_closed=True,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
            )

        context_checks = [
            TupleKey(user=user_ref, relation="member", object=tenant_ref),
            TupleKey(user=tenant_ref, relation="tenant", object=instance_ref),
            TupleKey(user=user_ref, relation="member_user", object=instance_ref),
            TupleKey(user=user_ref, relation="allowed_user", object=agent_ref),
        ]

        active_candidates: list[ToolDefinition] = []
        denied_ids: list[str] = []
        tool_checks: list[TupleKey] = []

        for tool in candidate_tools:
            if tool.status != ToolStatus.ACTIVE:
                denied_ids.append(tool.tool_id)
                continue
            tool_ref = format_ref("tool", tool.tool_id)
            active_candidates.append(tool)
            tool_checks.extend(
                [
                    TupleKey(user=agent_ref, relation="allowed_agent", object=tool_ref),
                    TupleKey(user=user_ref, relation="allowed_user", object=tool_ref),
                    TupleKey(user=instance_ref, relation="allowed_instance", object=tool_ref),
                ]
            )

        try:
            verdicts = self._client.batch_check(
                state.openfga_store_id,
                [*context_checks, *tool_checks],
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.stage1_discovery",
                actor=user_ref,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "tenant": tenant_ref,
                    "agent": agent_ref,
                    "instance": instance_ref,
                    "error": str(exc),
                },
            )
            return Stage1DiscoveryResult(
                authorized_tools=(),
                denied_tool_ids=tuple(t.tool_id for t in candidate_tools),
                policy_version=None,
                failed_closed=True,
                reason="AUTHZ_UNAVAILABLE",
            )

        context_ok = all(verdicts[: len(context_checks)])
        if not context_ok:
            denied_all = tuple(t.tool_id for t in candidate_tools)
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.stage1_discovery",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "CONTEXT_DENIED",
                    "policy_version": state.policy_version,
                    "tenant": tenant_ref,
                    "agent": agent_ref,
                    "instance": instance_ref,
                    "authorized_tool_ids": [],
                    "denied_tool_ids": list(denied_all),
                },
            )
            return Stage1DiscoveryResult(
                authorized_tools=(),
                denied_tool_ids=denied_all,
                policy_version=state.policy_version,
                failed_closed=False,
                reason="CONTEXT_DENIED",
            )

        authorized: list[ToolDefinition] = []
        offset = len(context_checks)
        for idx, tool in enumerate(active_candidates):
            triplet = verdicts[offset + idx * 3 : offset + (idx + 1) * 3]
            if all(triplet):
                authorized.append(tool)
            else:
                denied_ids.append(tool.tool_id)

        self._audit(
            correlation_id=correlation_id,
            event_type="authz.stage1_discovery",
            actor=user_ref,
            outcome=AuditOutcome.SUCCESS if authorized else AuditOutcome.DENIED,
            details={
                "reason": "FILTERED" if authorized else "NO_AUTHORIZED_TOOLS",
                "policy_version": state.policy_version,
                "tenant": tenant_ref,
                "agent": agent_ref,
                "instance": instance_ref,
                "authorized_tool_ids": [t.tool_id for t in authorized],
                "denied_tool_ids": denied_ids,
            },
        )
        return Stage1DiscoveryResult(
            authorized_tools=tuple(authorized),
            denied_tool_ids=tuple(denied_ids),
            policy_version=state.policy_version,
            failed_closed=False,
            reason="FILTERED" if authorized else "NO_AUTHORIZED_TOOLS",
        )

    def authorize_tool_execution(
        self,
        *,
        tenant_id: str | UUID,
        user_id: str | UUID,
        agent_id: str,
        instance_id: str,
        tool: ToolDefinition,
        target_resource_id: str,
        required_resource_relation: ResourceRelation | str | None = None,
        correlation_id: UUID | None = None,
    ) -> Stage2AuthzResult:
        """Perform ADR-002 Stage-2 OpenFGA validation over the concrete target resource."""
        if tool.status != ToolStatus.ACTIVE:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.stage2_execution",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "TOOL_NOT_ACTIVE",
                    "tool_id": tool.tool_id,
                    "tool_status": tool.status.value,
                },
            )
            return Stage2AuthzResult(
                allowed=False,
                policy_version=None,
                reason="TOOL_NOT_ACTIVE",
                failed_closed=True,
                failed_checks=("tool_active",),
            )

        try:
            tenant_ref = format_ref("tenant", tenant_id)
            user_ref = format_ref("user", user_id)
            agent_ref = format_ref("agent", agent_id)
            instance_ref = format_ref("instance", instance_id)
            tool_ref = format_ref("tool", tool.tool_id)
            resource_ref = format_ref("resource", target_resource_id)
            resource_rel = (
                ResourceRelation(required_resource_relation)
                if required_resource_relation is not None
                else tool.required_resource_relation
            )
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.stage2_execution",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "INVALID_AUTHZ_INPUT",
                    "tool_id": tool.tool_id,
                    "error": str(exc),
                },
            )
            return Stage2AuthzResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
                failed_checks=("valid_input",),
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.stage2_execution",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "AUTHZ_NOT_BOOTSTRAPPED",
                    "tool": tool_ref,
                    "resource": resource_ref,
                },
            )
            return Stage2AuthzResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
                failed_closed=True,
                failed_checks=("authz_bootstrapped",),
            )

        named_checks: list[tuple[str, TupleKey]] = [
            ("user_in_tenant", TupleKey(user=user_ref, relation="member", object=tenant_ref)),
            ("instance_in_tenant", TupleKey(user=tenant_ref, relation="tenant", object=instance_ref)),
            ("user_on_instance", TupleKey(user=user_ref, relation="member_user", object=instance_ref)),
            ("user_allowed_agent", TupleKey(user=user_ref, relation="allowed_user", object=agent_ref)),
            ("agent_allowed_tool", TupleKey(user=agent_ref, relation="allowed_agent", object=tool_ref)),
            ("user_allowed_tool", TupleKey(user=user_ref, relation="allowed_user", object=tool_ref)),
            (
                "instance_allowed_tool",
                TupleKey(user=instance_ref, relation="allowed_instance", object=tool_ref),
            ),
            ("resource_in_tenant", TupleKey(user=tenant_ref, relation="tenant", object=resource_ref)),
            (
                "user_on_resource",
                TupleKey(user=user_ref, relation=resource_rel.value, object=resource_ref),
            ),
        ]

        try:
            verdicts = self._client.batch_check(
                state.openfga_store_id,
                [tuple_key for _, tuple_key in named_checks],
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.stage2_execution",
                actor=user_ref,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "tenant": tenant_ref,
                    "agent": agent_ref,
                    "instance": instance_ref,
                    "tool": tool_ref,
                    "resource": resource_ref,
                    "error": str(exc),
                },
            )
            return Stage2AuthzResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_UNAVAILABLE",
                failed_closed=True,
                failed_checks=tuple(name for name, _ in named_checks),
            )

        failed = tuple(
            name for (name, _), ok in zip(named_checks, verdicts, strict=True) if not ok
        )
        allowed = len(failed) == 0
        reason = "ALLOW" if allowed else "AUTHZ_DENIED"

        self._audit(
            correlation_id=correlation_id,
            event_type="authz.stage2_execution",
            actor=user_ref,
            outcome=AuditOutcome.SUCCESS if allowed else AuditOutcome.DENIED,
            details={
                "reason": reason,
                "policy_version": state.policy_version,
                "tenant": tenant_ref,
                "agent": agent_ref,
                "instance": instance_ref,
                "tool": tool_ref,
                "resource": resource_ref,
                "required_resource_relation": resource_rel.value,
                "failed_checks": list(failed),
            },
        )
        return Stage2AuthzResult(
            allowed=allowed,
            policy_version=state.policy_version,
            reason=reason,
            failed_closed=False,
            failed_checks=failed,
        )

    def authorize_agent_ingress(
        self,
        *,
        tenant_id: str | UUID,
        user_id: str | UUID,
        agent_id: str,
        instance_id: str,
        correlation_id: UUID | None = None,
    ) -> CheckResult:
        """Verify OpenFGA tenant, instance, and agent authorization before task ingress."""
        try:
            tenant_ref = format_ref("tenant", tenant_id)
            user_ref = format_ref("user", user_id)
            agent_ref = format_ref("agent", agent_id)
            instance_ref = format_ref("instance", instance_id)
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.agent_ingress",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={"reason": "INVALID_AUTHZ_INPUT", "error": str(exc)},
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.agent_ingress",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={"reason": "AUTHZ_NOT_BOOTSTRAPPED", "agent": agent_ref},
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
                failed_closed=True,
            )

        named_checks = [
            ("user_in_tenant", TupleKey(user=user_ref, relation="member", object=tenant_ref)),
            ("instance_in_tenant", TupleKey(user=tenant_ref, relation="tenant", object=instance_ref)),
            ("user_on_instance", TupleKey(user=user_ref, relation="member_user", object=instance_ref)),
            ("user_allowed_agent", TupleKey(user=user_ref, relation="allowed_user", object=agent_ref)),
        ]
        try:
            verdicts = self._client.batch_check(
                state.openfga_store_id,
                [tk for _, tk in named_checks],
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.agent_ingress",
                actor=user_ref,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "tenant": tenant_ref,
                    "agent": agent_ref,
                    "instance": instance_ref,
                    "error": str(exc),
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_UNAVAILABLE",
                failed_closed=True,
            )

        failed = [
            name for (name, _), ok in zip(named_checks, verdicts, strict=True) if not ok
        ]
        allowed = len(failed) == 0
        reason = "ALLOW" if allowed else "AUTHZ_DENIED"
        self._audit(
            correlation_id=correlation_id,
            event_type="authz.agent_ingress",
            actor=user_ref,
            outcome=AuditOutcome.SUCCESS if allowed else AuditOutcome.DENIED,
            details={
                "reason": reason,
                "policy_version": state.policy_version,
                "tenant": tenant_ref,
                "agent": agent_ref,
                "instance": instance_ref,
                "failed_checks": failed,
            },
        )
        return CheckResult(
            allowed=allowed,
            policy_version=state.policy_version,
            reason=reason,
            failed_closed=False,
        )

    def authorize_memory_share(
        self,
        *,
        tenant_id: str | UUID,
        user_id: str | UUID,
        correlation_id: UUID | None = None,
    ) -> CheckResult:
        """Verify contributor is authorized as a member of ``tenant_id`` to share a memory."""
        try:
            tenant_ref = format_ref("tenant", tenant_id)
            user_ref = format_ref("user", user_id)
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_share",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={"reason": "INVALID_AUTHZ_INPUT", "error": str(exc)},
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_share",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={"reason": "AUTHZ_NOT_BOOTSTRAPPED", "tenant": tenant_ref},
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
                failed_closed=True,
            )

        tuple_key = TupleKey(user=user_ref, relation="member", object=tenant_ref)
        try:
            allowed = self._client.check(
                state.openfga_store_id,
                tuple_key,
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_share",
                actor=user_ref,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "tenant": tenant_ref,
                    "error": str(exc),
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_UNAVAILABLE",
                failed_closed=True,
            )

        reason = "ALLOW" if allowed else "AUTHZ_DENIED"
        self._audit(
            correlation_id=correlation_id,
            event_type="authz.memory_share",
            actor=user_ref,
            outcome=AuditOutcome.SUCCESS if allowed else AuditOutcome.DENIED,
            details={
                "reason": reason,
                "policy_version": state.policy_version,
                "tenant": tenant_ref,
            },
        )
        return CheckResult(
            allowed=allowed,
            policy_version=state.policy_version,
            reason=reason,
            failed_closed=False,
        )

    def filter_authorized_memory_units(
        self,
        *,
        tenant_id: str | UUID,
        user_id: str | UUID,
        memory_unit_ids: Sequence[UUID],
        correlation_id: UUID | None = None,
    ) -> MemoryAuthzFilterResult:
        """Fail-closed OpenFGA batch read check for candidate ``memory_unit`` IDs."""
        unique_ids = tuple(dict.fromkeys(memory_unit_ids))
        try:
            tenant_ref = format_ref("tenant", tenant_id)
            user_ref = format_ref("user", user_id)
            mem_refs = [format_ref("memory_unit", mid) for mid in unique_ids]
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_read_batch",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={"reason": "INVALID_AUTHZ_INPUT", "error": str(exc)},
            )
            return MemoryAuthzFilterResult(
                authorized_ids=(),
                denied_ids=unique_ids,
                policy_version=None,
                failed_closed=True,
                reason="INVALID_AUTHZ_INPUT",
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_read_batch",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "AUTHZ_NOT_BOOTSTRAPPED",
                    "tenant": tenant_ref,
                    "candidate_count": len(unique_ids),
                },
            )
            return MemoryAuthzFilterResult(
                authorized_ids=(),
                denied_ids=unique_ids,
                policy_version=None,
                failed_closed=True,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
            )

        if not unique_ids:
            return MemoryAuthzFilterResult(
                authorized_ids=(),
                denied_ids=(),
                policy_version=state.policy_version,
                failed_closed=False,
                reason="EMPTY_CANDIDATES",
            )

        checks: list[TupleKey] = [
            TupleKey(user=user_ref, relation="member", object=tenant_ref),
        ]
        for mem_ref in mem_refs:
            checks.append(TupleKey(user=tenant_ref, relation="tenant", object=mem_ref))
            checks.append(TupleKey(user=user_ref, relation="reader", object=mem_ref))

        try:
            verdicts = self._client.batch_check(
                state.openfga_store_id,
                checks,
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_read_batch",
                actor=user_ref,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "tenant": tenant_ref,
                    "candidate_count": len(unique_ids),
                    "error": str(exc),
                },
            )
            return MemoryAuthzFilterResult(
                authorized_ids=(),
                denied_ids=unique_ids,
                policy_version=None,
                failed_closed=True,
                reason="AUTHZ_UNAVAILABLE",
            )

        if not verdicts[0]:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_read_batch",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "TENANT_CONTEXT_DENIED",
                    "policy_version": state.policy_version,
                    "tenant": tenant_ref,
                    "candidate_count": len(unique_ids),
                },
            )
            return MemoryAuthzFilterResult(
                authorized_ids=(),
                denied_ids=unique_ids,
                policy_version=state.policy_version,
                failed_closed=False,
                reason="TENANT_CONTEXT_DENIED",
            )

        authorized: list[UUID] = []
        denied: list[UUID] = []
        for idx, mid in enumerate(unique_ids):
            tenant_ok = verdicts[1 + idx * 2]
            reader_ok = verdicts[1 + idx * 2 + 1]
            if tenant_ok and reader_ok:
                authorized.append(mid)
            else:
                denied.append(mid)

        reason = "FILTERED" if authorized else "AUTHZ_DENIED"
        self._audit(
            correlation_id=correlation_id,
            event_type="authz.memory_read_batch",
            actor=user_ref,
            outcome=AuditOutcome.SUCCESS if authorized else AuditOutcome.DENIED,
            details={
                "reason": reason,
                "policy_version": state.policy_version,
                "tenant": tenant_ref,
                "candidate_count": len(unique_ids),
                "authorized_count": len(authorized),
                "denied_count": len(denied),
            },
        )
        return MemoryAuthzFilterResult(
            authorized_ids=tuple(authorized),
            denied_ids=tuple(denied),
            policy_version=state.policy_version,
            failed_closed=False,
            reason=reason,
        )

    def authorize_memory_mutation(
        self,
        *,
        tenant_id: str | UUID,
        user_id: str | UUID,
        memory_unit_id: UUID,
        relation: str = "deleter",
        correlation_id: UUID | None = None,
    ) -> CheckResult:
        """Verify OpenFGA ``curator`` or ``deleter`` permission on ``memory_unit_id``."""
        if relation not in ("curator", "deleter"):
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_MEMORY_RELATION",
                failed_closed=True,
            )
        try:
            tenant_ref = format_ref("tenant", tenant_id)
            user_ref = format_ref("user", user_id)
            mem_ref = format_ref("memory_unit", memory_unit_id)
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_mutation",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={"reason": "INVALID_AUTHZ_INPUT", "relation": relation, "error": str(exc)},
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_mutation",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "AUTHZ_NOT_BOOTSTRAPPED",
                    "relation": relation,
                    "object": mem_ref,
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
                failed_closed=True,
            )

        named_checks = [
            ("user_in_tenant", TupleKey(user=user_ref, relation="member", object=tenant_ref)),
            ("memory_in_tenant", TupleKey(user=tenant_ref, relation="tenant", object=mem_ref)),
            (f"user_{relation}", TupleKey(user=user_ref, relation=relation, object=mem_ref)),
        ]
        try:
            verdicts = self._client.batch_check(
                state.openfga_store_id,
                [tk for _, tk in named_checks],
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.memory_mutation",
                actor=user_ref,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "relation": relation,
                    "object": mem_ref,
                    "error": str(exc),
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_UNAVAILABLE",
                failed_closed=True,
            )

        failed = [name for (name, _), ok in zip(named_checks, verdicts, strict=True) if not ok]
        allowed = len(failed) == 0
        reason = "ALLOW" if allowed else "AUTHZ_DENIED"
        self._audit(
            correlation_id=correlation_id,
            event_type="authz.memory_mutation",
            actor=user_ref,
            outcome=AuditOutcome.SUCCESS if allowed else AuditOutcome.DENIED,
            details={
                "reason": reason,
                "policy_version": state.policy_version,
                "tenant": tenant_ref,
                "relation": relation,
                "object": mem_ref,
                "failed_checks": failed,
            },
        )
        return CheckResult(
            allowed=allowed,
            policy_version=state.policy_version,
            reason=reason,
            failed_closed=False,
        )

    def authorize_tenant_admin(
        self,
        *,
        tenant_id: str | UUID,
        user_id: str | UUID,
        action: str,
        projection_name: str | None = None,
        correlation_id: UUID | None = None,
    ) -> CheckResult:
        """Verify OpenFGA ``tenant#admin`` permission fail-closed for privileged tenant operations."""
        cleaned_action = action.strip() if isinstance(action, str) else ""
        cleaned_proj = (
            projection_name.strip()
            if isinstance(projection_name, str) and projection_name.strip()
            else None
        )
        if not cleaned_action:
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
            )
        try:
            tenant_ref = format_ref("tenant", tenant_id)
            user_ref = format_ref("user", user_id)
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.projection_operator",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "INVALID_AUTHZ_INPUT",
                    "action": cleaned_action,
                    "projection_name": cleaned_proj,
                    "error": str(exc),
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.projection_operator",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "AUTHZ_NOT_BOOTSTRAPPED",
                    "tenant": tenant_ref,
                    "action": cleaned_action,
                    "projection_name": cleaned_proj,
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
                failed_closed=True,
            )

        tuple_key = TupleKey(user=user_ref, relation="admin", object=tenant_ref)
        try:
            allowed = self._client.check(
                state.openfga_store_id,
                tuple_key,
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.projection_operator",
                actor=user_ref,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "tenant": tenant_ref,
                    "action": cleaned_action,
                    "projection_name": cleaned_proj,
                    "error": str(exc),
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_UNAVAILABLE",
                failed_closed=True,
            )

        reason = "ALLOW" if allowed else "AUTHZ_DENIED"
        self._audit(
            correlation_id=correlation_id,
            event_type="authz.projection_operator",
            actor=user_ref,
            outcome=AuditOutcome.SUCCESS if allowed else AuditOutcome.DENIED,
            details={
                "reason": reason,
                "policy_version": state.policy_version,
                "tenant": tenant_ref,
                "action": cleaned_action,
                "projection_name": cleaned_proj,
            },
        )
        return CheckResult(
            allowed=allowed,
            policy_version=state.policy_version,
            reason=reason,
            failed_closed=False,
        )

    def authorize_platform_projection_operator(
        self,
        *,
        user_id: str | UUID,
        action: str,
        projection_name: str | None = None,
        correlation_id: UUID | None = None,
    ) -> CheckResult:
        """Verify direct OpenFGA ``platform:global#projection_operator`` permission fail-closed.

        Strictly isolated from tenant ``OWNER`` / ``tenant#admin`` relations: only direct
        ``user:<uid>#projection_operator@platform:global`` tuples can grant this permission.
        """
        cleaned_action = action.strip() if isinstance(action, str) else ""
        cleaned_proj = (
            projection_name.strip()
            if isinstance(projection_name, str) and projection_name.strip()
            else None
        )
        if not cleaned_action:
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
            )
        try:
            user_ref = format_ref("user", user_id)
        except ValueError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.platform_projection_operator",
                actor=str(user_id),
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "INVALID_AUTHZ_INPUT",
                    "action": cleaned_action,
                    "projection_name": cleaned_proj,
                    "error": str(exc),
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="INVALID_AUTHZ_INPUT",
                failed_closed=True,
            )

        state = self.get_policy_state()
        if state is None:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.platform_projection_operator",
                actor=user_ref,
                outcome=AuditOutcome.DENIED,
                details={
                    "reason": "AUTHZ_NOT_BOOTSTRAPPED",
                    "action": cleaned_action,
                    "projection_name": cleaned_proj,
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_NOT_BOOTSTRAPPED",
                failed_closed=True,
            )

        tuple_key = TupleKey(
            user=user_ref,
            relation="projection_operator",
            object="platform:global",
        )
        try:
            allowed = self._client.check(
                state.openfga_store_id,
                tuple_key,
                authorization_model_id=state.openfga_model_id,
            )
        except OpenFGAError as exc:
            self._audit(
                correlation_id=correlation_id,
                event_type="authz.platform_projection_operator",
                actor=user_ref,
                outcome=AuditOutcome.FAILURE,
                details={
                    "reason": "AUTHZ_UNAVAILABLE",
                    "policy_version": state.policy_version,
                    "action": cleaned_action,
                    "projection_name": cleaned_proj,
                    "error": str(exc),
                },
            )
            return CheckResult(
                allowed=False,
                policy_version=None,
                reason="AUTHZ_UNAVAILABLE",
                failed_closed=True,
            )

        reason = "ALLOW" if allowed else "AUTHZ_DENIED"
        self._audit(
            correlation_id=correlation_id,
            event_type="authz.platform_projection_operator",
            actor=user_ref,
            outcome=AuditOutcome.SUCCESS if allowed else AuditOutcome.DENIED,
            details={
                "reason": reason,
                "policy_version": state.policy_version,
                "action": cleaned_action,
                "projection_name": cleaned_proj,
                "object": "platform:global",
            },
        )
        return CheckResult(
            allowed=allowed,
            policy_version=state.policy_version,
            reason=reason,
            failed_closed=False,
        )

    def healthcheck(self) -> bool:
        """Return ``True`` iff OpenFGA ``/healthz`` reports ``SERVING``."""
        try:
            payload = self._client.healthz()
        except OpenFGAError:
            return False
        return payload.get("status") == "SERVING"
