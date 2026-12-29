"""Pure unit tests for NOCA Phase 2 M3: HKDF grant authz, MOD-09 mapping, 5-event audit, and §12 store SQL.

Strictly in-memory: ZERO PostgreSQL connections, ZERO Alembic execution, ZERO live NOCA subprocesses.
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import re
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest

from orbi.config import OrbiSettings
from orbi.modules.mod09_authz.service import CheckResult
from orbi.modules.mod15_audit import AuditOutcome
from orbi.modules.mod19_noca import (
    CONSUMED_GRANTS_PK_CONSTRAINT,
    SANDBOX_ACTIVE_CONSTRAINT,
    KillSwitchTier,
    LaunchProvenance,
    NocaAuthorizationGrant,
    NocaAuthorizer,
    NocaCallerContext,
    NocaEvidenceValidationError,
    NocaExecutionStatus,
    NocaGrantAction,
    NocaGrantKeyring,
    NocaGrantValidationError,
    NocaIdempotencyConflictError,
    NocaNotFoundError,
    NocaPrincipalMembership,
    NocaStaleLeaseError,
    NocaTaskState,
    ObservationKind,
    PostgresNocaStore,
    TransportSource,
    VerifiedNocaObservation,
    WorkerMode,
    compute_noca_request_fingerprint,
    derive_grant_signing_key,
)
from orbi.modules.mod19_noca import store as noca_store_module

# ---------------------------------------------------------------------------
# In-Memory Doubles (Zero DB, Zero OpenFGA Network, Zero Subprocess)
# ---------------------------------------------------------------------------


class _FakeIdentityLookup:
    def __init__(self, memberships: dict[tuple[UUID, UUID], NocaPrincipalMembership]) -> None:
        self._memberships = memberships

    def get_membership(self, *, tenant_id: UUID, user_id: UUID) -> NocaPrincipalMembership:
        return self._memberships.get(
            (tenant_id, user_id),
            NocaPrincipalMembership(
                user_id=user_id,
                tenant_id=tenant_id,
                user_active=False,
                membership_role=None,
            ),
        )


class _FakeOpenFGACheck:
    def __init__(
        self,
        allowed_tuples: set[tuple[str, str, str]] | None = None,
        *,
        raise_exc: Exception | None = None,
        force_failed_closed: bool = False,
    ) -> None:
        self.allowed_tuples = allowed_tuples or set()
        self.raise_exc = raise_exc
        self.force_failed_closed = force_failed_closed
        self.calls: list[tuple[str, str, str]] = []

    def check(
        self,
        *,
        user: str,
        relation: str,
        obj: str,
        correlation_id: UUID | None = None,
    ) -> CheckResult:
        self.calls.append((user, relation, obj))
        if self.raise_exc is not None:
            raise self.raise_exc
        allowed = (user, relation, obj) in self.allowed_tuples
        return CheckResult(
            allowed=allowed,
            policy_version=1,
            reason="ALLOWED" if allowed else "DENIED",
            failed_closed=self.force_failed_closed,
        )


@dataclass
class _RecordedAudit:
    event_type: str
    actor: str
    outcome: str
    tenant_id: UUID | None
    details: dict[str, Any]
    conn: Any | None


class _FakeAuditService:
    def __init__(self, *, fail_on_event: str | None = None) -> None:
        self.fail_on_event = fail_on_event
        self.events: list[_RecordedAudit] = []

    def record_event(
        self,
        *,
        correlation_id: UUID,
        event_type: str,
        actor: str,
        outcome: AuditOutcome | str = AuditOutcome.INFO,
        tenant_id: UUID | None = None,
        task_id: UUID | None = None,
        interaction_id: UUID | None = None,
        details: Mapping[str, Any] | None = None,
        conn: Any | None = None,
        created_at: datetime | None = None,
    ) -> UUID:
        if self.fail_on_event == event_type:
            raise RuntimeError(f"Simulated audit failure on {event_type}")
        self.events.append(
            _RecordedAudit(
                event_type=event_type,
                actor=actor,
                outcome=str(outcome),
                tenant_id=tenant_id,
                details=dict(details or {}),
                conn=conn,
            )
        )
        return uuid4()


class _FakeUniqueViolation(psycopg.errors.UniqueViolation):
    def __init__(self, constraint_name: str) -> None:
        super().__init__(f"duplicate key violates unique constraint {constraint_name}")
        self._constraint_name = constraint_name

    @property
    def diag(self) -> Any:
        name = self._constraint_name

        class _Diag:
            constraint_name = name

        return _Diag()


class _FakeCursor:
    def __init__(
        self,
        *,
        one: dict[str, Any] | None = None,
        many: list[dict[str, Any]] | None = None,
        rowcount: int = 0,
    ) -> None:
        self._one = one
        self._many = many if many is not None else ([] if one is None else [one])
        self.rowcount = rowcount

    def fetchone(self) -> dict[str, Any] | None:
        return self._one

    def fetchall(self) -> list[dict[str, Any]]:
        return list(self._many)


class _RecordingConn:
    """Fake psycopg v3 connection tracking explicit ``with conn.transaction():`` ownership."""

    def __init__(self, responses: list[Any]) -> None:
        self._responses = list(responses)
        self.executed: list[tuple[str, Any]] = []
        self.tx_started = 0
        self.tx_committed = 0
        self.tx_rolled_back = 0
        self.in_tx = False
        self.manual_commit_called = False
        self.manual_rollback_called = False

    @contextmanager
    def transaction(self) -> Any:
        self.tx_started += 1
        prev = self.in_tx
        self.in_tx = True
        try:
            yield self
        except BaseException:
            self.tx_rolled_back += 1
            self.in_tx = prev
            raise
        else:
            self.tx_committed += 1
            self.in_tx = prev

    def commit(self) -> None:
        self.manual_commit_called = True

    def rollback(self) -> None:
        self.manual_rollback_called = True

    def execute(self, sql: str, params: Any = None) -> _FakeCursor:
        assert self.in_tx, "Phase 2 store SQL must execute inside explicit `with conn.transaction():`"
        self.executed.append((sql, params))
        if not self._responses:
            return _FakeCursor()
        nxt = self._responses.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        if isinstance(nxt, _FakeCursor):
            return nxt
        if isinstance(nxt, list):
            return _FakeCursor(many=nxt, rowcount=len(nxt))
        if isinstance(nxt, dict):
            return _FakeCursor(one=nxt, rowcount=1)
        if nxt is None:
            return _FakeCursor(one=None, rowcount=0)
        raise AssertionError(f"Unexpected fake response: {nxt!r}")


class _FakePools:
    def __init__(self, conn: _RecordingConn) -> None:
        self._conn = conn

    @contextmanager
    def app_connection(self) -> Any:
        yield self._conn


def _sample_exec_row(
    *,
    execution_id: UUID | None = None,
    tenant_id: UUID | None = None,
    status: str = "STARTING",
    kill_switch_state: str = "NONE",
    launch_provenance: str = "CLAIMED_NOT_LAUNCHED",
    version: int = 2,
    request_fingerprint: str | None = None,
    idempotency_key: str | None = None,
    active_stop_operation_id: UUID | None = None,
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    return {
        "execution_id": execution_id or uuid4(),
        "tenant_id": tenant_id or uuid4(),
        "owner_user_id": uuid4(),
        "orbi_task_id": None,
        "sandbox_id": uuid4(),
        "desktop_target_id": uuid4(),
        "noca_task_id": "noca-t-1",
        "authorization_ref": "grant:123",
        "status": status,
        "noca_reported_state": None,
        "noca_revision": 0,
        "last_event_seq": 0,
        "last_event_at": None,
        "last_polled_at": None,
        "stale_runner_suspected": False,
        "kill_switch_state": kill_switch_state,
        "kill_switch_evidence": {},
        "claimed_by_worker_id": "worker-1",
        "lease_token": uuid4(),
        "lease_expires_at": now + timedelta(seconds=60),
        "version": version,
        "final_payload": None,
        "error_code": None,
        "error_message": None,
        "created_at": now,
        "updated_at": now,
        "completed_at": None,
        "idempotency_key": idempotency_key,
        "request_fingerprint": request_fingerprint,
        "queued_query": "hello",
        "launch_provenance": launch_provenance,
        "launch_attempted_at": None,
        "visibility_grace_anchor_at": None,
        "active_stop_operation_id": active_stop_operation_id,
        "terminal_observation_id": None,
        "lookup_failure_count": 0,
        "next_reconcile_after": None,
        "is_legacy_0022_backfill": False,
    }


def _make_obs(kind: ObservationKind, *, reported_state: NocaTaskState | None = None) -> VerifiedNocaObservation:
    now = datetime.now(timezone.utc)
    sha = "b" * 64
    if kind == ObservationKind.TASK_STATUS:
        return VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name="sbx-1",
            noca_task_id="noca-t-1",
            observation_kind=ObservationKind.TASK_STATUS,
            reported_state=reported_state or NocaTaskState.RUNNING,
            noca_revision=4,
            status_exit_code=0,
            status_error_code=None,
            status_response_sha256=sha,
            list_corroborated=False,
            list_complete=False,
            list_task_count=None,
            list_response_sha256=None,
            transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            captured_at=now,
            expires_at=now + timedelta(seconds=60),
        )
    if kind == ObservationKind.DEFENSIVE_ABSENCE:
        return VerifiedNocaObservation(
            observation_id=uuid4(),
            sandbox_name="sbx-1",
            noca_task_id="noca-t-1",
            observation_kind=ObservationKind.DEFENSIVE_ABSENCE,
            reported_state=None,
            noca_revision=None,
            status_exit_code=4,
            status_error_code="task_not_found",
            status_response_sha256=sha,
            list_corroborated=False,
            list_complete=False,
            list_task_count=None,
            list_response_sha256=None,
            transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
            captured_at=now,
            expires_at=now + timedelta(seconds=60),
        )
    return VerifiedNocaObservation(
        observation_id=uuid4(),
        sandbox_name="sbx-1",
        noca_task_id="noca-t-1",
        observation_kind=ObservationKind.CORROBORATED_ABSENCE,
        reported_state=None,
        noca_revision=None,
        status_exit_code=4,
        status_error_code="task_not_found",
        status_response_sha256=sha,
        list_corroborated=True,
        list_complete=True,
        list_task_count=0,
        list_response_sha256=sha,
        transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
        captured_at=now,
        expires_at=now + timedelta(seconds=60),
    )


# ---------------------------------------------------------------------------
# 1. HKDF-SHA256 Derivation, Fingerprinting & Dual-Key Rotation
# ---------------------------------------------------------------------------


def test_hkdf_derivation_and_request_fingerprinting_isolation() -> None:
    secret = "super-strong-master-secret-0123456789"
    k_stop = derive_grant_signing_key(secret, key_id="k1", action=NocaGrantAction.EXECUTION_STOP)
    k_req = derive_grant_signing_key(secret, key_id="k1", action=NocaGrantAction.EXECUTION_REQUEST)
    k_rot = derive_grant_signing_key(secret, key_id="k2", action=NocaGrantAction.EXECUTION_STOP)

    assert len(k_stop) == 32
    assert k_stop == derive_grant_signing_key(secret, key_id="k1", action=NocaGrantAction.EXECUTION_STOP)
    assert k_stop != k_req
    assert k_stop != k_rot

    fp1 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"b": 2, "a": 1})
    fp2 = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"a": 1, "b": 2})
    fp_other_action = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"a": 1, "b": 2})
    assert fp1 == fp2
    assert fp1 != fp_other_action
    assert len(fp1) == 64


def test_keyring_sign_verify_rotation_and_tamper_rejection() -> None:
    tid, uid, rid = uuid4(), uuid4(), uuid4()
    fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"execution_id": str(rid)})
    base_time = datetime(2026, 12, 30, 0, 0, 0, tzinfo=timezone.utc)

    # Unconfigured settings fail closed
    with pytest.raises(NocaGrantValidationError) as exc_unconf:
        NocaGrantKeyring.from_settings(OrbiSettings(_env_file=None))
    assert exc_unconf.value.code == "grant_keyring_unconfigured"

    # Sign with k1
    kr_v1 = NocaGrantKeyring(
        active_key_id="k1",
        active_master_secret="master-secret-k1-0123456789",
    )
    grant = kr_v1.sign_grant(
        grant_id=uuid4(),
        tenant_id=tid,
        user_id=uid,
        action=NocaGrantAction.EXECUTION_STOP,
        resource_id=rid,
        request_fingerprint=fp,
        idempotency_key="idemp-1",
        issued_at=base_time,
        ttl_seconds=60,
    )
    # signature_hmac NEVER leaks in repr or audit metadata
    assert grant.signature_hmac not in repr(grant)
    assert "signature_hmac" not in grant.to_audit_metadata()

    # Rotate active to k2 with previous k1 -> grant signed with k1 STILL verifies!
    kr_v2 = NocaGrantKeyring.from_settings(
        OrbiSettings(
            _env_file=None,
            noca_grant_active_key_id="k2",
            noca_grant_hmac_master_secret="master-secret-k2-9876543210",
            noca_grant_previous_key_id="k1",
            noca_grant_previous_hmac_master_secret="master-secret-k1-0123456789",
        )
    )
    kr_v2.verify_grant(
        grant,
        expected_tenant_id=tid,
        expected_user_id=uid,
        expected_action=NocaGrantAction.EXECUTION_STOP,
        expected_resource_id=rid,
        expected_request_fingerprint=fp,
        expected_idempotency_key="idemp-1",
        now=base_time + timedelta(seconds=30),
    )

    # Retire k1 -> fails with unknown_key_id
    kr_v3 = NocaGrantKeyring(
        active_key_id="k2",
        active_master_secret="master-secret-k2-9876543210",
    )
    with pytest.raises(NocaGrantValidationError) as exc_unk:
        kr_v3.verify_grant(
            grant,
            expected_tenant_id=tid,
            expected_user_id=uid,
            expected_action=NocaGrantAction.EXECUTION_STOP,
            expected_resource_id=rid,
            expected_request_fingerprint=fp,
            expected_idempotency_key="idemp-1",
            now=base_time + timedelta(seconds=30),
        )
    assert exc_unk.value.code == "grant_unknown_key_id"

    # Expired grant rejected
    with pytest.raises(NocaGrantValidationError) as exc_exp:
        kr_v2.verify_grant(
            grant,
            expected_tenant_id=tid,
            expected_user_id=uid,
            expected_action=NocaGrantAction.EXECUTION_STOP,
            expected_resource_id=rid,
            expected_request_fingerprint=fp,
            expected_idempotency_key="idemp-1",
            now=base_time + timedelta(seconds=60),
        )
    assert exc_exp.value.code == "grant_expired"

    # Future skew > 5s rejected
    with pytest.raises(NocaGrantValidationError) as exc_fut:
        kr_v2.verify_grant(
            grant,
            expected_tenant_id=tid,
            expected_user_id=uid,
            expected_action=NocaGrantAction.EXECUTION_STOP,
            expected_resource_id=rid,
            expected_request_fingerprint=fp,
            expected_idempotency_key="idemp-1",
            now=base_time - timedelta(seconds=6),
        )
    assert exc_fut.value.code == "grant_future_issued"

    # Tampered signature rejected
    tampered = replace(grant, signature_hmac="0" * 64)
    with pytest.raises(NocaGrantValidationError) as exc_sig:
        kr_v2.verify_grant(
            tampered,
            expected_tenant_id=tid,
            expected_user_id=uid,
            expected_action=NocaGrantAction.EXECUTION_STOP,
            expected_resource_id=rid,
            expected_request_fingerprint=fp,
            expected_idempotency_key="idemp-1",
            now=base_time + timedelta(seconds=10),
        )
    assert exc_sig.value.code == "grant_signature_invalid"

    # Scope / fingerprint / idempotency mismatches rejected
    with pytest.raises(NocaGrantValidationError):
        kr_v2.verify_grant(
            grant,
            expected_tenant_id=tid,
            expected_user_id=uid,
            expected_action=NocaGrantAction.EXECUTION_PAUSE,
            expected_resource_id=rid,
            expected_request_fingerprint=fp,
            expected_idempotency_key="idemp-1",
            now=base_time + timedelta(seconds=10),
        )
    with pytest.raises(NocaGrantValidationError):
        kr_v2.verify_grant(
            grant,
            expected_tenant_id=tid,
            expected_user_id=uid,
            expected_action=NocaGrantAction.EXECUTION_STOP,
            expected_resource_id=rid,
            expected_request_fingerprint="f" * 64,
            expected_idempotency_key="idemp-1",
            now=base_time + timedelta(seconds=10),
        )


# ---------------------------------------------------------------------------
# 2. Unmodified MOD-09 OpenFGA Mapping & Crash-Honest 5-Event Audit Lifecycle
# ---------------------------------------------------------------------------


def test_authorizer_existing_model_fga_matrix_and_fail_closed() -> None:
    tid, owner_id, member_id, other_id = uuid4(), uuid4(), uuid4(), uuid4()
    inst = "inst-1"
    lookup = _FakeIdentityLookup(
        {
            (tid, owner_id): NocaPrincipalMembership(owner_id, tid, True, "OWNER"),
            (tid, member_id): NocaPrincipalMembership(member_id, tid, True, "MEMBER"),
            (tid, other_id): NocaPrincipalMembership(other_id, tid, False, "MEMBER"),
        }
    )
    allowed = {
        (f"user:{owner_id}", "admin", f"tenant:{tid}"),
        (f"user:{owner_id}", "member", f"tenant:{tid}"),
        (f"user:{owner_id}", "operator", f"instance:{inst}"),
        (f"user:{owner_id}", "member_user", f"instance:{inst}"),
        (f"user:{member_id}", "member", f"tenant:{tid}"),
        (f"user:{member_id}", "member_user", f"instance:{inst}"),
    }
    fga = _FakeOpenFGACheck(allowed)
    kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="master-secret-0123456789")
    authz = NocaAuthorizer(identity_lookup=lookup, authz_service=fga, keyring=kr)

    owner_ctx = NocaCallerContext(tenant_id=tid, user_id=owner_id, instance_id=inst)
    member_ctx = NocaCallerContext(tenant_id=tid, user_id=member_id, instance_id=inst)
    inactive_ctx = NocaCallerContext(tenant_id=tid, user_id=other_id, instance_id=inst)

    # Admin action: OWNER + tenant#admin + instance#operator succeeds; MEMBER rejected
    authz.authorize_action(owner_ctx, action=NocaGrantAction.TARGET_REGISTER)
    with pytest.raises(NocaGrantValidationError, match="OWNER"):
        authz.authorize_action(member_ctx, action=NocaGrantAction.TARGET_REGISTER)

    # Member action: member on own resource succeeds; member on someone else's resource denied
    authz.authorize_action(member_ctx, action=NocaGrantAction.EXECUTION_PAUSE, resource_owner_user_id=member_id)
    with pytest.raises(NocaGrantValidationError):
        authz.authorize_action(member_ctx, action=NocaGrantAction.EXECUTION_PAUSE, resource_owner_user_id=owner_id)

    # Stop action: resource owner succeeds; tenant OWNER/admin succeeds on member's resource; inactive fails
    authz.authorize_action(member_ctx, action=NocaGrantAction.EXECUTION_STOP, resource_owner_user_id=member_id)
    authz.authorize_action(owner_ctx, action=NocaGrantAction.EXECUTION_STOP, resource_owner_user_id=member_id)
    with pytest.raises(NocaGrantValidationError):
        authz.authorize_action(inactive_ctx, action=NocaGrantAction.EXECUTION_STOP, resource_owner_user_id=other_id)

    # Plane 1 read: member reads own, OWNER reads any in tenant, cross-tenant rejected
    authz.authorize_plane1_read(member_ctx, resource_tenant_id=tid, resource_owner_user_id=member_id)
    authz.authorize_plane1_read(owner_ctx, resource_tenant_id=tid, resource_owner_user_id=member_id)
    with pytest.raises(NocaGrantValidationError):
        authz.authorize_plane1_read(member_ctx, resource_tenant_id=uuid4(), resource_owner_user_id=member_id)

    # OpenFGA error -> fail closed
    broken_authz = NocaAuthorizer(
        identity_lookup=lookup,
        authz_service=_FakeOpenFGACheck(allowed, raise_exc=RuntimeError("openfga down")),
        keyring=kr,
    )
    with pytest.raises(NocaGrantValidationError) as exc_fc:
        broken_authz.authorize_action(owner_ctx, action=NocaGrantAction.TARGET_REGISTER)
    assert exc_fc.value.code == "authz_openfga_denied"


def test_crash_honest_5_event_grant_lifecycle_and_failure_injection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tid, uid, rid = uuid4(), uuid4(), uuid4()
    lookup = _FakeIdentityLookup({(tid, uid): NocaPrincipalMembership(uid, tid, True, "OWNER")})
    fga = _FakeOpenFGACheck(
        {
            (f"user:{uid}", "member", f"tenant:{tid}"),
            (f"user:{uid}", "admin", f"tenant:{tid}"),
            (f"user:{uid}", "operator", "instance:default"),
        }
    )
    kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="master-secret-0123456789")
    ctx = NocaCallerContext(tenant_id=tid, user_id=uid)
    fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"id": str(rid)})

    # 1. Happy path: grant_authorized -> sign -> grant_signed (conn=None, no signature_hmac)
    audit_ok = _FakeAuditService()
    authz_ok = NocaAuthorizer(identity_lookup=lookup, authz_service=fga, keyring=kr, audit_service=audit_ok)
    grant = authz_ok.issue_grant(
        ctx,
        action=NocaGrantAction.EXECUTION_STOP,
        resource_id=rid,
        request_fingerprint=fp,
        resource_owner_user_id=uid,
    )
    assert [e.event_type for e in audit_ok.events] == [
        "noca.authz.grant_authorized",
        "noca.authz.grant_signed",
    ]
    assert all(e.conn is None for e in audit_ok.events)
    assert audit_ok.events[1].details["delivery_confirmed"] is False
    for ev in audit_ok.events:
        assert grant.signature_hmac not in str(ev.details)

    # 2. Failure on Event 1 (grant_authorized) -> aborts BEFORE sign_grant is called!
    sign_calls = 0
    orig_sign = kr.sign_grant

    def _spy_sign(*args: Any, **kwargs: Any) -> NocaAuthorizationGrant:
        nonlocal sign_calls
        sign_calls += 1
        return orig_sign(*args, **kwargs)

    monkeypatch.setattr(kr, "sign_grant", _spy_sign)
    audit_fail1 = _FakeAuditService(fail_on_event="noca.authz.grant_authorized")
    authz_fail1 = NocaAuthorizer(identity_lookup=lookup, authz_service=fga, keyring=kr, audit_service=audit_fail1)
    with pytest.raises(RuntimeError, match="grant_authorized"):
        authz_fail1.issue_grant(
            ctx,
            action=NocaGrantAction.EXECUTION_STOP,
            resource_id=rid,
            request_fingerprint=fp,
            resource_owner_user_id=uid,
        )
    assert sign_calls == 0

    # 3. Failure on Event 2 (grant_signed) -> discards grant & emits Event 3 (grant_signing_failed)
    audit_fail2 = _FakeAuditService(fail_on_event="noca.authz.grant_signed")
    authz_fail2 = NocaAuthorizer(identity_lookup=lookup, authz_service=fga, keyring=kr, audit_service=audit_fail2)
    with pytest.raises(RuntimeError, match="grant_signed"):
        authz_fail2.issue_grant(
            ctx,
            action=NocaGrantAction.EXECUTION_STOP,
            resource_id=rid,
            request_fingerprint=fp,
            resource_owner_user_id=uid,
        )
    assert sign_calls == 1
    assert [e.event_type for e in audit_fail2.events] == [
        "noca.authz.grant_authorized",
        "noca.authz.grant_signing_failed",
    ]
    assert "signature_hmac" not in str(audit_fail2.events[1].details)

    # 4. Rejected verification -> emits Event 5 (noca.authz.grant_rejected, conn=None)
    audit_rej = _FakeAuditService()
    authz_rej = NocaAuthorizer(identity_lookup=lookup, authz_service=fga, keyring=kr, audit_service=audit_rej)
    with pytest.raises(NocaGrantValidationError):
        authz_rej.verify_grant_for_consumption(
            ctx,
            grant,
            expected_action=NocaGrantAction.EXECUTION_STOP,
            expected_resource_id=rid,
            expected_request_fingerprint="0" * 64,
            resource_owner_user_id=uid,
        )
    assert [e.event_type for e in audit_rej.events] == ["noca.authz.grant_rejected"]
    assert audit_rej.events[0].conn is None
    assert grant.signature_hmac not in str(audit_rej.events[0].details)


# ---------------------------------------------------------------------------
# 3. Static SQL Invariants Across v7.2 §12.1–§12.10 (F-01, F-03, F-05)
# ---------------------------------------------------------------------------


def test_phase2_sql_contracts_enforce_clock_timestamp_f01_f03_f05() -> None:
    phase2_sqls = {
        "12.1a": noca_store_module.SQL_CLAIM_NEXT_STOPPING_FOR_RECOVERY,
        "12.1b": noca_store_module.SQL_CLAIM_NEXT_FOR_RECONCILIATION,
        "12.2": noca_store_module.SQL_STARTUP_DRAIN_GATE,
        "12.3": noca_store_module.SQL_RENEW_RECONCILIATION_LEASE,
        "12.4": noca_store_module.SQL_MARK_LAUNCH_ATTEMPTED,
        "12.5": noca_store_module.SQL_UPDATE_EXECUTION_STATE_FENCED,
        "12.6": noca_store_module.SQL_RELEASE_RECONCILIATION_LEASE,
        "12.7": noca_store_module.SQL_CLAIM_NEXT_QUEUED_FOR_DISPATCH,
        "12.9a": noca_store_module.SQL_TX_STOP_2_POSITIVE_STOP,
        "12.9b": noca_store_module.SQL_TX_STOP_2_NEVER_LAUNCHED,
        "12.9c": noca_store_module.SQL_TX_STOP_2_ABSENT_AFTER_GRACE,
        "12.9d": noca_store_module.SQL_TX_STOP_2_TERMINAL_OBSERVED,
        "12.9e": noca_store_module.SQL_TX_RECONCILE_TERMINAL_OBSERVED,
        "12.9f-i": noca_store_module.SQL_TX_RECONCILE_ABSENT_FAILED_NEVER_LAUNCHED,
        "12.9f-ii": noca_store_module.SQL_TX_RECONCILE_ABSENT_FAILED_AFTER_GRACE,
        "12.9g": noca_store_module.SQL_TX_OBSERVE_ACTIVE_STATE,
        "12.10": noca_store_module.SQL_SCRUB_QUEUED_QUERY,
        "prune": noca_store_module.SQL_PRUNE_EXPIRED_CONSUMED_GRANTS,
    }
    # Zero now() anywhere in Phase 2 SQL contracts
    for label, sql in phase2_sqls.items():
        assert re.search(r"\bnow\s*\(", sql, re.IGNORECASE) is None, f"{label} must use clock_timestamp(), not now()"

    # F-01: §12.3 heartbeat MUST NOT bump version
    assert "version = version + 1" not in noca_store_module.SQL_RENEW_RECONCILIATION_LEASE

    # §12.5 generic update MUST NOT assign launch_provenance or noca_reported_state in SET clause
    set_clause_12_5 = noca_store_module.SQL_UPDATE_EXECUTION_STATE_FENCED.split("WHERE")[0]
    assigned_cols = set(re.findall(r"(?m)^\s*(?:SET\s+)?([a-z_]+)\s*=", set_clause_12_5))
    assert "launch_provenance" not in assigned_cols
    assert "noca_reported_state" not in assigned_cols
    assert "launch_provenance = 'CLAIMED_NOT_LAUNCHED'" in noca_store_module.SQL_UPDATE_EXECUTION_STATE_FENCED
    assert "launch_attempted_at IS NULL" in noca_store_module.SQL_UPDATE_EXECUTION_STATE_FENCED
    assert "kill_switch_state <> 'NONE'" in noca_store_module.SQL_UPDATE_EXECUTION_STATE_FENCED

    # F-03: Stricter locked-transition predicate kill_switch_state = 'STOP_REQUESTED' in §12.9b, c, d, g
    for label in ("12.9b", "12.9c", "12.9d", "12.9g"):
        assert "e.kill_switch_state = 'STOP_REQUESTED'" in phase2_sqls[label], f"{label} missing F-03 STOP_REQUESTED guard"

    # F-05: UNKNOWN only allowed for legacy backfilled rows in §12.9c and §12.9f-ii
    for label in ("12.9c", "12.9f-ii"):
        assert "e.is_legacy_0022_backfill = TRUE" in phase2_sqls[label]
        assert "'CORROBORATED_ABSENCE'" in phase2_sqls[label]

    # §12.9b and §12.9f-i strictly require DEFENSIVE_ABSENCE ONLY
    for label in ("12.9b", "12.9f-i"):
        assert "'DEFENSIVE_ABSENCE'" in phase2_sqls[label]
        assert "'CORROBORATED_ABSENCE'" not in phase2_sqls[label]

    # §12.9g strictly requires non-terminal TASK_STATUS states
    assert "ARRAY['starting', 'running', 'awaiting_feedback', 'paused', 'interrupted']::text[]" in phase2_sqls["12.9g"]


# ---------------------------------------------------------------------------
# 4. Psycopg v3 Transaction Ownership, Rollback & Store Contract Behavior
# ---------------------------------------------------------------------------


def test_store_evidence_backed_tx_atomic_commit_and_full_rollback_on_zero_rows() -> None:
    eid, tid, sid, tok, stop_op = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    row = _sample_exec_row(execution_id=eid, tenant_id=tid, status="STOPPED", kill_switch_state="NOCA_TASK_STOP_CONFIRMED", version=3)

    # Success: Statement 1 (INSERT) + Statement 2 (UPDATE) in ONE with conn.transaction()
    conn_ok = _RecordingConn([None, row])
    store_ok = PostgresNocaStore(_FakePools(conn_ok))  # type: ignore[arg-type]
    obs_stopped = _make_obs(ObservationKind.TASK_STATUS, reported_state=NocaTaskState.STOPPED)
    result = store_ok.complete_stop_positive_confirmed(
        observation=obs_stopped,
        execution_id=eid,
        tenant_id=tid,
        sandbox_id=sid,
        expected_version=2,
        worker_id="w-stop-1",
        lease_token=tok,
        stop_operation_id=stop_op,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    )
    assert result.status == NocaExecutionStatus.STOPPED
    assert conn_ok.tx_started == 1
    assert conn_ok.tx_committed == 1
    assert conn_ok.tx_rolled_back == 0
    assert not conn_ok.manual_commit_called
    assert len(conn_ok.executed) == 2
    assert conn_ok.executed[0][0] == noca_store_module.SQL_INSERT_OBSERVATION
    assert conn_ok.executed[1][0] == noca_store_module.SQL_TX_STOP_2_POSITIVE_STOP

    # 0 rows from Statement 2 -> NocaStaleLeaseError + automatic FULL rollback of Statement 1 & 2
    conn_rb = _RecordingConn([None, None])
    store_rb = PostgresNocaStore(_FakePools(conn_rb))  # type: ignore[arg-type]
    with pytest.raises(NocaStaleLeaseError):
        store_rb.observe_active_state_atomic(
            observation=_make_obs(ObservationKind.TASK_STATUS, reported_state=NocaTaskState.RUNNING),
            execution_id=eid,
            tenant_id=tid,
            sandbox_id=sid,
            expected_version=2,
            worker_id="w-rec-1",
            lease_token=tok,
            required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
        )
    assert conn_rb.tx_started == 1
    assert conn_rb.tx_committed == 0
    assert conn_rb.tx_rolled_back == 1

    # Wrong observation_kind rejected BEFORE opening any DB transaction!
    conn_unused = _RecordingConn([])
    store_unused = PostgresNocaStore(_FakePools(conn_unused))  # type: ignore[arg-type]
    with pytest.raises(NocaEvidenceValidationError):
        store_unused.complete_stop_never_launched(
            observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE),
            execution_id=eid,
            tenant_id=tid,
            sandbox_id=sid,
            expected_version=2,
            worker_id="w-stop-1",
            lease_token=tok,
            stop_operation_id=stop_op,
        )
    assert conn_unused.tx_started == 0


def test_store_claim_next_queued_for_dispatch_recovers_from_unique_violation() -> None:
    row2 = _sample_exec_row(status="STARTING", version=2)
    conn = _RecordingConn([_FakeUniqueViolation(SANDBOX_ACTIVE_CONSTRAINT), row2])
    store = PostgresNocaStore(_FakePools(conn))  # type: ignore[arg-type]

    claimed = store.claim_next_queued_for_dispatch(
        worker_id="disp-1",
        lease_token=uuid4(),
        lease_ttl_seconds=60.0,
        max_attempts=3,
    )
    assert claimed is not None
    assert claimed.execution_id == row2["execution_id"]
    assert conn.tx_started == 2
    assert conn.tx_rolled_back == 1
    assert conn.tx_committed == 1


def test_store_request_stop_atomic_queued_terminal_active_and_replay_denial() -> None:
    tid, uid, eid = uuid4(), uuid4(), uuid4()
    kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="master-secret-0123456789")
    fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_STOP, {"execution_id": str(eid)})
    grant = kr.sign_grant(
        grant_id=uuid4(),
        tenant_id=tid,
        user_id=uid,
        action=NocaGrantAction.EXECUTION_STOP,
        resource_id=eid,
        request_fingerprint=fp,
    )

    # 1. QUEUED -> STOPPED (NOT_LAUNCHED_CANCELLED_IN_QUEUE) + same-conn audit
    queued_locked = _sample_exec_row(execution_id=eid, tenant_id=tid, status="QUEUED")
    queued_stopped = _sample_exec_row(execution_id=eid, tenant_id=tid, status="STOPPED", kill_switch_state="NONE")
    conn_q = _RecordingConn([queued_locked, None, queued_stopped])
    audit_q = _FakeAuditService()
    rec_q, disp_q = PostgresNocaStore(_FakePools(conn_q)).request_stop_atomic(  # type: ignore[arg-type]
        execution_id=eid,
        tenant_id=tid,
        grant=grant,
        stop_worker_id="stop-w",
        stop_lease_token=uuid4(),
        lease_ttl_seconds=60.0,
        audit_service=audit_q,
    )
    assert disp_q == "NOT_LAUNCHED_CANCELLED_IN_QUEUE"
    assert rec_q.status == NocaExecutionStatus.STOPPED
    assert len(audit_q.events) == 1
    assert audit_q.events[0].event_type == "noca.authz.grant_consumed"
    assert audit_q.events[0].conn is conn_q

    # 2. Terminal COMPLETED -> zero UPDATE executed, idempotent disposition
    comp_locked = _sample_exec_row(execution_id=eid, tenant_id=tid, status="COMPLETED")
    conn_c = _RecordingConn([comp_locked, None])
    audit_c = _FakeAuditService()
    rec_c, disp_c = PostgresNocaStore(_FakePools(conn_c)).request_stop_atomic(  # type: ignore[arg-type]
        execution_id=eid,
        tenant_id=tid,
        grant=grant,
        stop_worker_id="stop-w",
        stop_lease_token=uuid4(),
        lease_ttl_seconds=60.0,
        audit_service=audit_c,
    )
    assert disp_c == "ALREADY_COMPLETED_NO_STOP_PERFORMED"
    assert rec_c.status == NocaExecutionStatus.COMPLETED
    assert len(conn_c.executed) == 2  # SELECT FOR UPDATE + INSERT consumed grant only

    # 3. Active RUNNING -> STOPPING + STOP_REQUESTED
    run_locked = _sample_exec_row(execution_id=eid, tenant_id=tid, status="RUNNING")
    run_stopping = _sample_exec_row(
        execution_id=eid,
        tenant_id=tid,
        status="STOPPING",
        kill_switch_state="STOP_REQUESTED",
        active_stop_operation_id=uuid4(),
    )
    conn_r = _RecordingConn([run_locked, None, run_stopping])
    rec_r, disp_r = PostgresNocaStore(_FakePools(conn_r)).request_stop_atomic(  # type: ignore[arg-type]
        execution_id=eid,
        tenant_id=tid,
        grant=grant,
        stop_worker_id="stop-w",
        stop_lease_token=uuid4(),
        lease_ttl_seconds=60.0,
    )
    assert disp_r == "STOP_REQUESTED"
    assert rec_r.status == NocaExecutionStatus.STOPPING
    assert rec_r.kill_switch_state == KillSwitchTier.STOP_REQUESTED

    # 4. Replayed grant -> TX rolls back + independent-connection grant_rejected audit (conn is None)!
    conn_rep = _RecordingConn([run_locked, _FakeUniqueViolation(CONSUMED_GRANTS_PK_CONSTRAINT)])
    audit_rep = _FakeAuditService()
    with pytest.raises(NocaGrantValidationError) as exc_rep:
        PostgresNocaStore(_FakePools(conn_rep)).request_stop_atomic(  # type: ignore[arg-type]
            execution_id=eid,
            tenant_id=tid,
            grant=grant,
            stop_worker_id="stop-w",
            stop_lease_token=uuid4(),
            lease_ttl_seconds=60.0,
            audit_service=audit_rep,
        )
    assert exc_rep.value.code == "grant_replayed"
    assert conn_rep.tx_rolled_back == 1
    assert len(audit_rep.events) == 1
    assert audit_rep.events[0].event_type == "noca.authz.grant_rejected"
    assert audit_rep.events[0].conn is None

    # 5. Missing execution -> NocaNotFoundError before consuming grant
    conn_miss = _RecordingConn([None])
    with pytest.raises(NocaNotFoundError):
        PostgresNocaStore(_FakePools(conn_miss)).request_stop_atomic(  # type: ignore[arg-type]
            execution_id=eid,
            tenant_id=tid,
            grant=grant,
            stop_worker_id="stop-w",
            stop_lease_token=uuid4(),
            lease_ttl_seconds=60.0,
        )
    assert len(conn_miss.executed) == 1


def test_store_create_execution_with_grant_idempotency_and_misc_fenced_ops() -> None:
    tid, uid, sid, dtid = uuid4(), uuid4(), uuid4(), uuid4()
    kr = NocaGrantKeyring(active_key_id="k1", active_master_secret="master-secret-0123456789")
    fp = compute_noca_request_fingerprint(NocaGrantAction.EXECUTION_REQUEST, {"q": "open calc"})
    grant = kr.sign_grant(
        grant_id=uuid4(),
        tenant_id=tid,
        user_id=uid,
        action=NocaGrantAction.EXECUTION_REQUEST,
        resource_id=sid,
        request_fingerprint=fp,
        idempotency_key="req-1",
    )

    # 1. Existing idempotency key with DIFFERENT fingerprint -> NocaIdempotencyConflictError & rollback
    existing_diff = _sample_exec_row(tenant_id=tid, idempotency_key="req-1", request_fingerprint="other-fp")
    conn_diff = _RecordingConn([None, existing_diff])
    with pytest.raises(NocaIdempotencyConflictError):
        PostgresNocaStore(_FakePools(conn_diff)).create_execution_with_grant(  # type: ignore[arg-type]
            tenant_id=tid,
            owner_user_id=uid,
            sandbox_id=sid,
            desktop_target_id=dtid,
            noca_task_id="noca-t-1",
            grant=grant,
            queued_query="open calc",
            idempotency_key="req-1",
            request_fingerprint=fp,
        )
    assert conn_diff.tx_rolled_back == 1
    assert "pg_advisory_xact_lock" in conn_diff.executed[0][0]

    # 2. Matching idempotent replay -> returns (existing, False) with same-conn audit
    existing_same = _sample_exec_row(tenant_id=tid, idempotency_key="req-1", request_fingerprint=fp)
    conn_same = _RecordingConn([None, existing_same, None])
    audit_same = _FakeAuditService()
    rec_replay, created = PostgresNocaStore(_FakePools(conn_same)).create_execution_with_grant(  # type: ignore[arg-type]
        tenant_id=tid,
        owner_user_id=uid,
        sandbox_id=sid,
        desktop_target_id=dtid,
        noca_task_id="noca-t-1",
        grant=grant,
        queued_query="open calc",
        idempotency_key="req-1",
        request_fingerprint=fp,
        audit_service=audit_same,
    )
    assert created is False
    assert rec_replay.execution_id == existing_same["execution_id"]
    assert audit_same.events[0].details["idempotent_replay"] is True
    assert audit_same.events[0].conn is conn_same

    # 3. Lease renew, release, scrub, drain gate, prune all use explicit with conn.transaction()
    now = datetime.now(timezone.utc)
    conn_ops = _RecordingConn(
        [
            {"execution_id": existing_same["execution_id"], "lease_expires_at": now, "version": 2},
            {"execution_id": existing_same["execution_id"]},
            {"execution_id": existing_same["execution_id"], "version": 3},
            {"active_or_stopping_count": 4},
            _FakeCursor(rowcount=7),
        ]
    )
    store_ops = PostgresNocaStore(_FakePools(conn_ops))  # type: ignore[arg-type]
    renewed = store_ops.renew_reconciliation_lease(
        execution_id=existing_same["execution_id"],
        worker_id="w-1",
        lease_token=uuid4(),
        lease_ttl_seconds=60.0,
    )
    assert renewed == (now, 2)
    assert store_ops.release_reconciliation_lease(
        execution_id=existing_same["execution_id"],
        worker_id="w-1",
        lease_token=uuid4(),
    ) is True
    assert store_ops.scrub_queued_query(execution_id=existing_same["execution_id"], tenant_id=tid) is True
    assert store_ops.startup_drain_gate() == 4
    assert store_ops.prune_expired_consumed_grants() == 7
    assert conn_ops.tx_started == 5
    assert conn_ops.tx_committed == 5
    assert not conn_ops.manual_commit_called


def test_store_remaining_12_9_branches_and_claim_fenced_methods() -> None:
    eid, tid, sid, tok, stop_op = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    row_stopped = _sample_exec_row(execution_id=eid, tenant_id=tid, status="STOPPED", version=3)
    row_failed = _sample_exec_row(execution_id=eid, tenant_id=tid, status="FAILED", version=3)
    row_comp = _sample_exec_row(execution_id=eid, tenant_id=tid, status="COMPLETED", version=3)
    row_active = _sample_exec_row(execution_id=eid, tenant_id=tid, status="RUNNING", version=3)

    # §12.9b, c, d, e, f-i, f-ii, g all execute Statement 1 + Statement 2 atomically
    conn = _RecordingConn(
        [
            None, row_stopped,  # 12.9b
            None, row_stopped,  # 12.9c
            None, row_comp,     # 12.9d
            None, row_comp,     # 12.9e
            None, row_failed,   # 12.9f-i
            None, row_failed,   # 12.9f-ii
            None, row_active,   # 12.9g
            row_active,         # 12.1a claim stopping
            row_active,         # 12.1b claim reconcile
            row_active,         # 12.4 mark_launch_attempted
            row_active,         # 12.5 update_execution_state_fenced
        ]
    )
    store = PostgresNocaStore(_FakePools(conn))  # type: ignore[arg-type]

    assert store.complete_stop_never_launched(
        observation=_make_obs(ObservationKind.DEFENSIVE_ABSENCE),
        execution_id=eid, tenant_id=tid, sandbox_id=sid, expected_version=2,
        worker_id="w-stop", lease_token=tok, stop_operation_id=stop_op,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    ).status == NocaExecutionStatus.STOPPED

    assert store.complete_stop_absent_after_grace(
        observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE),
        execution_id=eid, tenant_id=tid, sandbox_id=sid, expected_version=2,
        worker_id="w-stop", lease_token=tok, stop_operation_id=stop_op,
        grace_seconds=45.0, required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    ).status == NocaExecutionStatus.STOPPED

    assert store.complete_stop_terminal_observed(
        observation=_make_obs(ObservationKind.TASK_STATUS, reported_state=NocaTaskState.COMPLETED),
        execution_id=eid, tenant_id=tid, sandbox_id=sid, expected_version=2,
        worker_id="w-stop", lease_token=tok, stop_operation_id=stop_op,
        expected_terminal_status=NocaExecutionStatus.COMPLETED,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    ).status == NocaExecutionStatus.COMPLETED

    assert store.complete_reconcile_terminal_observed(
        observation=_make_obs(ObservationKind.TASK_STATUS, reported_state=NocaTaskState.COMPLETED),
        execution_id=eid, tenant_id=tid, sandbox_id=sid, expected_version=2,
        worker_id="w-rec", lease_token=tok,
        expected_terminal_status=NocaExecutionStatus.COMPLETED,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    ).status == NocaExecutionStatus.COMPLETED

    assert store.complete_reconcile_absent_never_launched(
        observation=_make_obs(ObservationKind.DEFENSIVE_ABSENCE),
        execution_id=eid, tenant_id=tid, sandbox_id=sid, expected_version=2,
        worker_id="w-rec", lease_token=tok,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    ).status == NocaExecutionStatus.FAILED

    assert store.complete_reconcile_absent_after_grace(
        observation=_make_obs(ObservationKind.CORROBORATED_ABSENCE),
        execution_id=eid, tenant_id=tid, sandbox_id=sid, expected_version=2,
        worker_id="w-rec", lease_token=tok, grace_seconds=45.0,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    ).status == NocaExecutionStatus.FAILED

    assert store.observe_active_state_atomic(
        observation=_make_obs(ObservationKind.TASK_STATUS, reported_state=NocaTaskState.RUNNING),
        execution_id=eid, tenant_id=tid, sandbox_id=sid, expected_version=2,
        worker_id="w-rec", lease_token=tok,
        required_transport_source=TransportSource.INJECTED_TEST_TRANSPORT,
    ).status == NocaExecutionStatus.RUNNING

    assert store.claim_next_stopping_for_recovery(worker_id="w-stop", lease_token=tok, lease_ttl_seconds=60.0) is not None
    assert store.claim_next_for_reconciliation(worker_id="w-rec", lease_token=tok, lease_ttl_seconds=60.0) is not None
    assert store.mark_launch_attempted(execution_id=eid, expected_version=2, worker_id="w-disp", lease_token=tok) is not None
    assert store.update_execution_state_fenced(
        execution_id=eid, expected_version=2, worker_id="w-disp", lease_token=tok,
        worker_mode=WorkerMode.DISPATCHER_START, new_status=NocaExecutionStatus.INTERRUPTED,
    ) is not None

    assert conn.tx_started == 11
    assert conn.tx_committed == 11
    assert conn.tx_rolled_back == 0
    assert not conn.manual_commit_called
