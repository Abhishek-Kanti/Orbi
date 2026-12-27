"""MOD-11 Milestone 8: Authenticated, crash-safe ProposalReviewService."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from enum import StrEnum
import hashlib
import json
import threading
from typing import Any
from uuid import UUID

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.errors import (
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryResolutionError,
)
from orbi.modules.mod10_memory.models import MemoryAuthContext
from orbi.modules.mod10_memory.sensitivity import scrub_tier_a_secrets
from orbi.modules.mod11_dreaming.contracts import (
    CandidateOperation,
    ConsolidationOutcomeStatus,
    CycleState,
    MemoryCandidate,
    ProvenanceRecord,
)
from orbi.modules.mod11_dreaming.mod10_adapter import Mod10MemoryGatewayAdapter
from orbi.modules.mod11_dreaming.ports import CycleStorePort
from orbi.modules.mod15_audit.service import AuditOutcome, AuditService


class ReviewDecisionState(StrEnum):
    PENDING_REVIEW = "PENDING_REVIEW"
    PENDING_SUBMISSION = "PENDING_SUBMISSION"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    FAILED_PERMANENT = "FAILED_PERMANENT"


class SubmissionState(StrEnum):
    NOT_SUBMITTED = "NOT_SUBMITTED"
    IN_FLIGHT = "IN_FLIGHT"
    UNCERTAIN_RETRYABLE = "UNCERTAIN_RETRYABLE"
    FAILED_RETRYABLE = "FAILED_RETRYABLE"
    FAILED_PERMANENT = "FAILED_PERMANENT"
    SUBMITTED = "SUBMITTED"


class ProposalReviewError(RuntimeError):
    """Base error for proposal review operations."""


class ProposalNotFoundError(ProposalReviewError):
    """Raised when a proposal does not exist or is not accessible to the caller."""


class ProposalConflictError(ProposalReviewError):
    """Raised on duplicate or conflicting approve/reject decisions."""


class ProposalStaleError(ProposalReviewError):
    """Raised when a proposal's source cycle is invalid or snapshot hash drifted."""


@dataclass(frozen=True)
class ProposalReviewRecord:
    """Persistent, audit-retained proposal review & MOD-10 submission state."""

    candidate_id: UUID
    tenant_id: UUID
    cycle_id: UUID
    actor_user_id: UUID
    review_state: ReviewDecisionState
    submission_state: SubmissionState
    approval_idempotency_key: str
    candidate_snapshot_hash: str
    audit_snapshot: dict[str, Any]
    decided_by_user_id: UUID | None = None
    decided_by_principal: str | None = None
    decision_reason: str = ""
    decided_at: datetime | None = None
    mod10_resolution_outcome: str | None = None
    resulting_memory_unit_id: UUID | None = None
    quarantined_candidate_id: UUID | None = None
    last_error_code: str | None = None
    created_at: datetime = datetime(2026, 1, 1, tzinfo=timezone.utc)
    updated_at: datetime = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def to_dict(self) -> dict[str, Any]:
        return {
            "candidate_id": str(self.candidate_id),
            "tenant_id": str(self.tenant_id),
            "cycle_id": str(self.cycle_id),
            "actor_user_id": str(self.actor_user_id),
            "review_state": self.review_state.value,
            "submission_state": self.submission_state.value,
            "approval_idempotency_key": self.approval_idempotency_key,
            "candidate_snapshot_hash": self.candidate_snapshot_hash,
            "audit_snapshot": dict(self.audit_snapshot),
            "decided_by_user_id": str(self.decided_by_user_id) if self.decided_by_user_id else None,
            "decided_by_principal": self.decided_by_principal,
            "decision_reason": self.decision_reason,
            "decided_at": self.decided_at.isoformat() if self.decided_at else None,
            "mod10_resolution_outcome": self.mod10_resolution_outcome,
            "resulting_memory_unit_id": (
                str(self.resulting_memory_unit_id) if self.resulting_memory_unit_id else None
            ),
            "quarantined_candidate_id": (
                str(self.quarantined_candidate_id) if self.quarantined_candidate_id else None
            ),
            "last_error_code": self.last_error_code,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


def compute_candidate_snapshot_hash(candidate: MemoryCandidate) -> str:
    payload = {
        "candidate_id": str(candidate.candidate_id),
        "operation": candidate.operation.value,
        "content": candidate.content,
        "category": candidate.category.value,
        "target_memory_unit_id": str(candidate.target_memory_unit_id) if candidate.target_memory_unit_id else None,
        "trust_tier": candidate.trust_tier.value,
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def build_redacted_audit_snapshot(candidate: MemoryCandidate) -> dict[str, Any]:
    """Build minimized, redacted audit snapshot safe to retain independently of cycle/candidate."""
    if candidate.is_sensitive:
        content_preview = "[REDACTED_SENSITIVE]"
        reason_text = "[REDACTED_SENSITIVE]"
        scope_text = None
    else:
        scrubbed_c, _ = scrub_tier_a_secrets(candidate.content)
        scrubbed_r, _ = scrub_tier_a_secrets(candidate.reason)
        content_preview = scrubbed_c[:240]
        reason_text = scrubbed_r[:240]
        scope_text = candidate.contextual_scope

    return {
        "operation": candidate.operation.value,
        "category": candidate.category.value,
        "content_preview": content_preview,
        "target_memory_unit_id": (
            str(candidate.target_memory_unit_id) if candidate.target_memory_unit_id else None
        ),
        "merged_memory_unit_ids": [str(x) for x in candidate.merged_memory_unit_ids],
        "trust_tier": candidate.trust_tier.value,
        "explicit_user_confirmation": candidate.explicit_user_confirmation,
        "is_sensitive": candidate.is_sensitive,
        "confidence_dimensions": {
            "pattern_existence_confidence": candidate.pattern_existence_confidence,
            "interpretation_confidence": candidate.interpretation_confidence,
            "current_preference_confidence": candidate.current_preference_confidence,
            "recency": candidate.recency,
        },
        "interpretation_status": (
            candidate.interpretation_status.value if candidate.interpretation_status else None
        ),
        "reason": reason_text,
        "contextual_scope": scope_text,
        "evidence_summary": {
            "pattern_id": str(candidate.provenance.pattern_id) if candidate.provenance.pattern_id else None,
            "source_experience_ids": [str(x) for x in candidate.provenance.source_experience_ids],
            "source_episode_ids": [str(x) for x in candidate.provenance.source_episode_ids],
            "evidence_count": len(candidate.provenance.evidence_references),
            "earliest_observed_at": candidate.provenance.earliest_observed_at.isoformat(),
            "latest_observed_at": candidate.provenance.latest_observed_at.isoformat(),
        },
    }


def _row_to_review(row: Mapping[str, Any]) -> ProposalReviewRecord:
    snap = row["audit_snapshot_json"]
    if isinstance(snap, str):
        snap = json.loads(snap)
    return ProposalReviewRecord(
        candidate_id=row["candidate_id"],
        tenant_id=row["tenant_id"],
        cycle_id=row["cycle_id"],
        actor_user_id=row["actor_user_id"],
        review_state=ReviewDecisionState(str(row["review_state"])),
        submission_state=SubmissionState(str(row["submission_state"])),
        approval_idempotency_key=str(row["approval_idempotency_key"]),
        candidate_snapshot_hash=str(row["candidate_snapshot_hash"]),
        audit_snapshot=dict(snap or {}),
        decided_by_user_id=row["decided_by_user_id"],
        decided_by_principal=row["decided_by_principal"],
        decision_reason=str(row["decision_reason"] or ""),
        decided_at=row["decided_at"],
        mod10_resolution_outcome=row["mod10_resolution_outcome"],
        resulting_memory_unit_id=row["resulting_memory_unit_id"],
        quarantined_candidate_id=row["quarantined_candidate_id"],
        last_error_code=row["last_error_code"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class ProposalReviewService:
    """Authenticated, crash-safe proposal review & MOD-10 approval boundary."""

    def __init__(
        self,
        *,
        cycle_store: CycleStorePort,
        mod10_gateway: Mod10MemoryGatewayAdapter | None = None,
        pools: DatabasePools | None = None,
        audit_service: AuditService | None = None,
    ) -> None:
        self._cycle_store = cycle_store
        self._mod10 = mod10_gateway
        self._pools = pools
        self._audit = audit_service
        self._lock = threading.RLock()
        self._reviews: dict[UUID, ProposalReviewRecord] = {}

    def sync_cycle_proposals(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        cycle_id: UUID,
        candidates: Sequence[MemoryCandidate],
        now_utc: datetime | None = None,
    ) -> int:
        """Deterministically create ``PENDING_REVIEW`` records for actionable proposals."""
        ts = now_utc or datetime.now(timezone.utc)
        actionable = [c for c in candidates if c.operation != CandidateOperation.REJECT]
        if not actionable:
            return 0

        created = 0
        if self._pools is None:
            with self._lock:
                for cand in actionable:
                    if cand.tenant_id != auth_ctx.tenant_id or cand.actor_user_id != auth_ctx.actor_user_id:
                        continue
                    if cand.candidate_id in self._reviews:
                        continue
                    self._reviews[cand.candidate_id] = ProposalReviewRecord(
                        candidate_id=cand.candidate_id,
                        tenant_id=cand.tenant_id,
                        cycle_id=cycle_id,
                        actor_user_id=cand.actor_user_id,
                        review_state=ReviewDecisionState.PENDING_REVIEW,
                        submission_state=SubmissionState.NOT_SUBMITTED,
                        approval_idempotency_key=f"dreaming:approve:{cand.tenant_id}:{cand.candidate_id}",
                        candidate_snapshot_hash=compute_candidate_snapshot_hash(cand),
                        audit_snapshot=build_redacted_audit_snapshot(cand),
                        created_at=ts,
                        updated_at=ts,
                    )
                    created += 1
            return created

        with self._pools.memory_connection() as conn:
            for cand in actionable:
                if cand.tenant_id != auth_ctx.tenant_id or cand.actor_user_id != auth_ctx.actor_user_id:
                    continue
                res = conn.execute(
                    """
                    INSERT INTO orbi_memory.dreaming_proposal_reviews (
                        candidate_id, tenant_id, cycle_id, actor_user_id,
                        review_state, submission_state, approval_idempotency_key,
                        candidate_snapshot_hash, audit_snapshot_json, created_at, updated_at
                    )
                    VALUES (%s, %s, %s, %s, 'PENDING_REVIEW', 'NOT_SUBMITTED', %s, %s, %s::jsonb, %s, %s)
                    ON CONFLICT (candidate_id) DO NOTHING
                    """,
                    (
                        cand.candidate_id,
                        cand.tenant_id,
                        cycle_id,
                        cand.actor_user_id,
                        f"dreaming:approve:{cand.tenant_id}:{cand.candidate_id}",
                        compute_candidate_snapshot_hash(cand),
                        json.dumps(build_redacted_audit_snapshot(cand)),
                        ts,
                        ts,
                    ),
                )
                if getattr(res, "rowcount", 0) == 1:
                    created += 1
        return created

    def list_pending_reviews(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        limit: int = 50,
    ) -> Sequence[ProposalReviewRecord]:
        return self.list_reviews(
            auth_ctx=auth_ctx,
            states=(ReviewDecisionState.PENDING_REVIEW, ReviewDecisionState.PENDING_SUBMISSION),
            limit=limit,
        )

    def list_reviews(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        states: Sequence[ReviewDecisionState] | None = None,
        limit: int = 50,
    ) -> Sequence[ProposalReviewRecord]:
        bounded = max(1, min(200, int(limit)))
        if self._pools is None:
            with self._lock:
                items = [
                    r
                    for r in self._reviews.values()
                    if r.tenant_id == auth_ctx.tenant_id
                    and r.actor_user_id == auth_ctx.actor_user_id
                    and (states is None or r.review_state in states)
                ]
            items.sort(key=lambda r: r.created_at, reverse=True)
            return tuple(items[:bounded])

        with self._pools.memory_connection() as conn:
            if states:
                rows = conn.execute(
                    """
                    SELECT * FROM orbi_memory.dreaming_proposal_reviews
                    WHERE tenant_id = %s AND actor_user_id = %s AND review_state = ANY(%s)
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (auth_ctx.tenant_id, auth_ctx.actor_user_id, [s.value for s in states], bounded),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM orbi_memory.dreaming_proposal_reviews
                    WHERE tenant_id = %s AND actor_user_id = %s
                    ORDER BY created_at DESC
                    LIMIT %s
                    """,
                    (auth_ctx.tenant_id, auth_ctx.actor_user_id, bounded),
                ).fetchall()
            return tuple(_row_to_review(r) for r in rows)

    def get_review_detail(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_id: UUID,
    ) -> tuple[ProposalReviewRecord, MemoryCandidate | None, ProvenanceRecord | None]:
        rev = self._get_review(auth_ctx=auth_ctx, candidate_id=candidate_id)
        if rev is None:
            raise ProposalNotFoundError(f"Proposal {candidate_id} not found")
        cands = self._cycle_store.get_candidates(tenant_id=auth_ctx.tenant_id, cycle_id=rev.cycle_id)
        cand = next((c for c in cands if c.candidate_id == candidate_id), None)
        prov = self._cycle_store.resolve_provenance(
            tenant_id=auth_ctx.tenant_id,
            reference_key=f"dreaming:cycle:{rev.cycle_id}:cand:{candidate_id}",
        )
        return rev, cand, prov

    def reject_proposal(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_id: UUID,
        reason: str = "User rejected proposal",
        now_utc: datetime | None = None,
    ) -> ProposalReviewRecord:
        ts = now_utc or datetime.now(timezone.utc)
        if self._pools is None:
            with self._lock:
                rev = self._reviews.get(candidate_id)
                if rev is None or rev.tenant_id != auth_ctx.tenant_id or rev.actor_user_id != auth_ctx.actor_user_id:
                    raise ProposalNotFoundError(f"Proposal {candidate_id} not found")
                if rev.review_state in (ReviewDecisionState.APPROVED, ReviewDecisionState.REJECTED, ReviewDecisionState.FAILED_PERMANENT):
                    raise ProposalConflictError(f"Proposal already in terminal state {rev.review_state.value}")
                if rev.review_state == ReviewDecisionState.PENDING_SUBMISSION and rev.submission_state == SubmissionState.UNCERTAIN_RETRYABLE:
                    raise ProposalConflictError("Cannot reject a proposal with an uncertain in-flight MOD-10 submission")
                updated = replace(
                    rev,
                    review_state=ReviewDecisionState.REJECTED,
                    decided_by_user_id=auth_ctx.actor_user_id,
                    decided_by_principal=auth_ctx.actor_principal,
                    decision_reason=reason,
                    decided_at=ts,
                    updated_at=ts,
                )
                self._reviews[candidate_id] = updated
        else:
            with self._pools.memory_connection() as conn:
                row = conn.execute(
                    """
                    SELECT * FROM orbi_memory.dreaming_proposal_reviews
                    WHERE tenant_id = %s AND actor_user_id = %s AND candidate_id = %s
                    FOR UPDATE
                    """,
                    (auth_ctx.tenant_id, auth_ctx.actor_user_id, candidate_id),
                ).fetchone()
                if row is None:
                    raise ProposalNotFoundError(f"Proposal {candidate_id} not found")
                rev = _row_to_review(row)
                if rev.review_state in (ReviewDecisionState.APPROVED, ReviewDecisionState.REJECTED, ReviewDecisionState.FAILED_PERMANENT):
                    raise ProposalConflictError(f"Proposal already in terminal state {rev.review_state.value}")
                if rev.review_state == ReviewDecisionState.PENDING_SUBMISSION and rev.submission_state == SubmissionState.UNCERTAIN_RETRYABLE:
                    raise ProposalConflictError("Cannot reject a proposal with an uncertain in-flight MOD-10 submission")
                upd = conn.execute(
                    """
                    UPDATE orbi_memory.dreaming_proposal_reviews
                    SET review_state = 'REJECTED',
                        decided_by_user_id = %s,
                        decided_by_principal = %s,
                        decision_reason = %s,
                        decided_at = %s,
                        updated_at = %s
                    WHERE tenant_id = %s AND candidate_id = %s
                    RETURNING *
                    """,
                    (auth_ctx.actor_user_id, auth_ctx.actor_principal, reason, ts, ts, auth_ctx.tenant_id, candidate_id),
                ).fetchone()
                assert upd is not None
                updated = _row_to_review(upd)

        if self._audit is not None:
            self._audit.record_event(
                correlation_id=auth_ctx.correlation_id,
                tenant_id=auth_ctx.tenant_id,
                event_type="dreaming.proposal.rejected",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.SUCCESS,
                details={"candidate_id": str(candidate_id), "cycle_id": str(updated.cycle_id)},
            )
        return updated

    def approve_proposal(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_id: UUID,
        reason: str = "User approved proposal",
        now_utc: datetime | None = None,
    ) -> ProposalReviewRecord:
        """Crash-safe two-phase approval submitting through MOD-10 ``submit_approved_proposal``."""
        if self._mod10 is None:
            raise ProposalReviewError("MOD-10 gateway is not configured for proposal approval")
        ts = now_utc or datetime.now(timezone.utc)

        # Phase 1: Lock & reserve PENDING_SUBMISSION, verifying freshness
        rev = self._reserve_for_approval(auth_ctx=auth_ctx, candidate_id=candidate_id, reason=reason, now_utc=ts)
        if rev.review_state == ReviewDecisionState.APPROVED:
            return rev

        cands = self._cycle_store.get_candidates(tenant_id=auth_ctx.tenant_id, cycle_id=rev.cycle_id)
        cand = next((c for c in cands if c.candidate_id == candidate_id), None)
        cycle = self._cycle_store.get_cycle(tenant_id=auth_ctx.tenant_id, cycle_id=rev.cycle_id)
        if cycle is None or cycle.state != CycleState.COMPLETED or cand is None:
            return self._mark_failed_permanent(
                auth_ctx=auth_ctx, candidate_id=candidate_id, error_code="STALE_OR_MISSING_CANDIDATE", now_utc=ts
            )
        if compute_candidate_snapshot_hash(cand) != rev.candidate_snapshot_hash:
            return self._mark_failed_permanent(
                auth_ctx=auth_ctx, candidate_id=candidate_id, error_code="CANDIDATE_HASH_MISMATCH", now_utc=ts
            )

        # Phase 2: Submit to MOD-10 with original durable approval_idempotency_key
        try:
            res = self._mod10.submit_approved_proposal(
                auth_ctx=auth_ctx,
                candidate=cand,
                idempotency_key=rev.approval_idempotency_key,
            )
        except (MemoryAuthorizationUnavailableError, TimeoutError, ConnectionError) as exc:
            return self._mark_uncertain_retryable(
                auth_ctx=auth_ctx, candidate_id=candidate_id, error_code=type(exc).__name__, now_utc=ts
            )
        except (MemoryAuthorizationError, MemoryResolutionError, ValueError) as exc:
            return self._mark_failed_permanent(
                auth_ctx=auth_ctx, candidate_id=candidate_id, error_code=type(exc).__name__, now_utc=ts
            )

        if res.status == ConsolidationOutcomeStatus.SUPPRESSED_TOMBSTONED:
            return self._mark_failed_permanent(
                auth_ctx=auth_ctx,
                candidate_id=candidate_id,
                error_code="MOD10_SUPPRESSED_TOMBSTONED",
                now_utc=ts,
            )

        # Phase 3: Persist APPROVED with exact MOD-10 outcome (including NEEDS_CLARIFICATION!)
        final = self._mark_approved(
            auth_ctx=auth_ctx,
            candidate_id=candidate_id,
            mod10_outcome=res.mod10_resolution_outcome.value if res.mod10_resolution_outcome else res.status.value,
            resulting_memory_unit_id=res.resulting_memory_unit_id,
            quarantined_candidate_id=res.quarantined_candidate_id,
            reason=reason,
            now_utc=ts,
        )
        if self._audit is not None:
            self._audit.record_event(
                correlation_id=auth_ctx.correlation_id,
                tenant_id=auth_ctx.tenant_id,
                event_type="dreaming.proposal.approved",
                actor=auth_ctx.actor_principal,
                outcome=AuditOutcome.SUCCESS,
                details={
                    "candidate_id": str(candidate_id),
                    "mod10_outcome": final.mod10_resolution_outcome,
                    "resulting_memory_unit_id": str(final.resulting_memory_unit_id) if final.resulting_memory_unit_id else None,
                },
            )
        return final

    def _get_review(self, *, auth_ctx: MemoryAuthContext, candidate_id: UUID) -> ProposalReviewRecord | None:
        if self._pools is None:
            with self._lock:
                rev = self._reviews.get(candidate_id)
                if rev and rev.tenant_id == auth_ctx.tenant_id and rev.actor_user_id == auth_ctx.actor_user_id:
                    return rev
                return None
        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_proposal_reviews
                WHERE tenant_id = %s AND actor_user_id = %s AND candidate_id = %s
                """,
                (auth_ctx.tenant_id, auth_ctx.actor_user_id, candidate_id),
            ).fetchone()
            return _row_to_review(row) if row is not None else None

    def _reserve_for_approval(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_id: UUID,
        reason: str,
        now_utc: datetime,
    ) -> ProposalReviewRecord:
        if self._pools is None:
            with self._lock:
                rev = self._reviews.get(candidate_id)
                if rev is None or rev.tenant_id != auth_ctx.tenant_id or rev.actor_user_id != auth_ctx.actor_user_id:
                    raise ProposalNotFoundError(f"Proposal {candidate_id} not found")
                if rev.review_state == ReviewDecisionState.APPROVED:
                    return rev
                if rev.review_state in (ReviewDecisionState.REJECTED, ReviewDecisionState.FAILED_PERMANENT):
                    raise ProposalConflictError(f"Proposal is terminal ({rev.review_state.value})")
                updated = replace(
                    rev,
                    review_state=ReviewDecisionState.PENDING_SUBMISSION,
                    submission_state=SubmissionState.IN_FLIGHT,
                    decided_by_user_id=auth_ctx.actor_user_id,
                    decided_by_principal=auth_ctx.actor_principal,
                    decision_reason=reason,
                    updated_at=now_utc,
                )
                self._reviews[candidate_id] = updated
                return updated

        with self._pools.memory_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM orbi_memory.dreaming_proposal_reviews
                WHERE tenant_id = %s AND actor_user_id = %s AND candidate_id = %s
                FOR UPDATE
                """,
                (auth_ctx.tenant_id, auth_ctx.actor_user_id, candidate_id),
            ).fetchone()
            if row is None:
                raise ProposalNotFoundError(f"Proposal {candidate_id} not found")
            rev = _row_to_review(row)
            if rev.review_state == ReviewDecisionState.APPROVED:
                return rev
            if rev.review_state in (ReviewDecisionState.REJECTED, ReviewDecisionState.FAILED_PERMANENT):
                raise ProposalConflictError(f"Proposal is terminal ({rev.review_state.value})")
            upd = conn.execute(
                """
                UPDATE orbi_memory.dreaming_proposal_reviews
                SET review_state = 'PENDING_SUBMISSION',
                    submission_state = 'IN_FLIGHT',
                    decided_by_user_id = %s,
                    decided_by_principal = %s,
                    decision_reason = %s,
                    updated_at = %s
                WHERE tenant_id = %s AND candidate_id = %s
                RETURNING *
                """,
                (auth_ctx.actor_user_id, auth_ctx.actor_principal, reason, now_utc, auth_ctx.tenant_id, candidate_id),
            ).fetchone()
            assert upd is not None
            return _row_to_review(upd)

    def _mark_uncertain_retryable(
        self, *, auth_ctx: MemoryAuthContext, candidate_id: UUID, error_code: str, now_utc: datetime
    ) -> ProposalReviewRecord:
        if self._pools is None:
            with self._lock:
                rev = self._reviews[candidate_id]
                updated = replace(
                    rev,
                    review_state=ReviewDecisionState.PENDING_SUBMISSION,
                    submission_state=SubmissionState.UNCERTAIN_RETRYABLE,
                    last_error_code=error_code,
                    updated_at=now_utc,
                )
                self._reviews[candidate_id] = updated
                return updated
        with self._pools.memory_connection() as conn:
            upd = conn.execute(
                """
                UPDATE orbi_memory.dreaming_proposal_reviews
                SET review_state = 'PENDING_SUBMISSION',
                    submission_state = 'UNCERTAIN_RETRYABLE',
                    last_error_code = %s,
                    updated_at = %s
                WHERE tenant_id = %s AND candidate_id = %s
                RETURNING *
                """,
                (error_code, now_utc, auth_ctx.tenant_id, candidate_id),
            ).fetchone()
            assert upd is not None
            return _row_to_review(upd)

    def _mark_failed_permanent(
        self, *, auth_ctx: MemoryAuthContext, candidate_id: UUID, error_code: str, now_utc: datetime
    ) -> ProposalReviewRecord:
        if self._pools is None:
            with self._lock:
                rev = self._reviews[candidate_id]
                updated = replace(
                    rev,
                    review_state=ReviewDecisionState.FAILED_PERMANENT,
                    submission_state=SubmissionState.FAILED_PERMANENT,
                    last_error_code=error_code,
                    decided_at=now_utc,
                    updated_at=now_utc,
                )
                self._reviews[candidate_id] = updated
                return updated
        with self._pools.memory_connection() as conn:
            upd = conn.execute(
                """
                UPDATE orbi_memory.dreaming_proposal_reviews
                SET review_state = 'FAILED_PERMANENT',
                    submission_state = 'FAILED_PERMANENT',
                    last_error_code = %s,
                    decided_at = %s,
                    updated_at = %s
                WHERE tenant_id = %s AND candidate_id = %s
                RETURNING *
                """,
                (error_code, now_utc, now_utc, auth_ctx.tenant_id, candidate_id),
            ).fetchone()
            assert upd is not None
            return _row_to_review(upd)

    def _mark_approved(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        candidate_id: UUID,
        mod10_outcome: str,
        resulting_memory_unit_id: UUID | None,
        quarantined_candidate_id: UUID | None,
        reason: str,
        now_utc: datetime,
    ) -> ProposalReviewRecord:
        if self._pools is None:
            with self._lock:
                rev = self._reviews[candidate_id]
                updated = replace(
                    rev,
                    review_state=ReviewDecisionState.APPROVED,
                    submission_state=SubmissionState.SUBMITTED,
                    mod10_resolution_outcome=mod10_outcome,
                    resulting_memory_unit_id=resulting_memory_unit_id,
                    quarantined_candidate_id=quarantined_candidate_id,
                    decision_reason=reason,
                    last_error_code=None,
                    decided_at=now_utc,
                    updated_at=now_utc,
                )
                self._reviews[candidate_id] = updated
                return updated
        with self._pools.memory_connection() as conn:
            upd = conn.execute(
                """
                UPDATE orbi_memory.dreaming_proposal_reviews
                SET review_state = 'APPROVED',
                    submission_state = 'SUBMITTED',
                    mod10_resolution_outcome = %s,
                    resulting_memory_unit_id = %s,
                    quarantined_candidate_id = %s,
                    decision_reason = %s,
                    last_error_code = NULL,
                    decided_at = %s,
                    updated_at = %s
                WHERE tenant_id = %s AND candidate_id = %s
                RETURNING *
                """,
                (
                    mod10_outcome,
                    resulting_memory_unit_id,
                    quarantined_candidate_id,
                    reason,
                    now_utc,
                    now_utc,
                    auth_ctx.tenant_id,
                    candidate_id,
                ),
            ).fetchone()
            assert upd is not None
            return _row_to_review(upd)
