"""Focused tests for supersession-lineage deletion, calibrated vector relevance threshold,
token-budget handling, deletion observability & verification-gated Telegram feedback,
extraction output budget, and lightweight redacted LLM token-usage instrumentation.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

import pytest
from langchain_core.messages import AIMessage

from orbi.app.container import OrbiRuntimeContainer
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.logging_config import HumanReadableConsoleFormatter
from orbi.modules.mod04_runtime import (
    LangChainChatModelAdapter,
    ModelGenerateRequest,
    ModelGenerateResponse,
    ModelMessage,
    ModelRole,
    ModelToolCall,
    StubModelAdapter,
    TaskBudget,
    TokenUsage,
    ToolSchemaSpec,
)
from orbi.modules.mod06_agent_registry import AgentDefinition
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    ClarificationDecisionAction,
    DeletionState,
    EmbeddingSpaceIdentity,
    ExtractionLimits,
    ExtractionStatus,
    ExtractionTurnInput,
    HybridMemoryRetriever,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryCandidateInput,
    MemoryDeletionError,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    ModelMemoryExtractor,
    PgVectorBranch,
    ResolutionOrigin,
    ResolutionOutcome,
    StubEmbeddingAdapter,
    TemporalConstraint,
    TemporalQueryMode,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.embeddings import DEFAULT_EMBEDDING_DIMENSIONS
from orbi.modules.mod10_memory.store import (
    compute_canonical_memory_content_hash,
    compute_memory_content_hash,
)
from orbi.modules.mod10_memory.branches import (
    DEFAULT_NEURAL_VECTOR_MIN_COSINE_SIMILARITY,
    DEFAULT_STUB_VECTOR_MIN_COSINE_SIMILARITY,
    default_min_cosine_similarity_for_provider,
)
from orbi.modules.mod15_audit import AuditService


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _settings(**overrides: Any) -> OrbiSettings:
    defaults: dict[str, Any] = {
        "model_provider": "stub",
        "model_name": "stub-v1",
        "openfga_store_name": f"orbi-hardening-{uuid4().hex[:8]}",
        "owner_tenant_slug": f"hardening-owner-{uuid4().hex[:8]}",
        "telegram_enabled": False,
        "enable_background_workers": False,
        "telegram_owner_user_id": None,
        "memory_tools_enabled": True,
        "memory_curation_enabled": True,
        "memory_extraction_enabled": True,
        "memory_extraction_mode": "deterministic",
        "conversation_memory_enabled": True,
        "embedding_provider": "stub",
        "allow_sensitive_tool_approvals": False,
    }
    defaults.update(overrides)
    return OrbiSettings(_env_file=None, **defaults)


def _seed_household(
    db_pools: DatabasePools,
    *,
    slug_prefix: str,
    users: list[tuple[UUID, str, str]],
) -> UUID:
    tenant_id = uuid4()
    slug = f"{slug_prefix}-{uuid4().hex[:8]}"
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, slug, f"Household {slug}"),
        )
        for uid, handle, role in users:
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name)
                VALUES (%s, %s, %s)
                """,
                (uid, f"{handle}-{uid.hex[:6]}", handle.title()),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                VALUES (%s, %s, %s)
                """,
                (tenant_id, uid, role),
            )
    return tenant_id


def _cleanup_tenant(db_pools: DatabasePools, tenant_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        for table in (
            "memory_extraction_jobs",
            "memory_resolution_candidates",
            "memory_deletion_requests",
            "memory_sync_outbox",
            "memory_sync_processed_events",
            "memory_embeddings",
            "memory_edge_sources",
            "memory_edges",
            "memory_entity_assertions",
            "memory_entities",
            "memory_units",
        ):
            conn.execute(f"DELETE FROM orbi_memory.{table} WHERE tenant_id = %s", (tenant_id,))


def _clean_stale_pending_queues(container: OrbiRuntimeContainer) -> None:
    assert container.pools is not None
    with container.pools.app_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_app.task_lifecycle_outbox
            SET status = 'PROCESSED', processed_at = now(), updated_at = now()
            WHERE status IN ('PENDING', 'PROCESSING')
            """
        )
        conn.execute(
            """
            UPDATE orbi_app.tasks
            SET status = 'CANCELLED', updated_at = now()
            WHERE status IN ('QUEUED', 'RUNNING')
            """
        )
    with container.pools.memory_connection() as conn:
        conn.execute(
            """
            UPDATE orbi_memory.memory_resolution_candidates
            SET status = 'EXPIRED', resolution_reason = 'TEST_CLEANUP', updated_at = now()
            WHERE status = 'PENDING_CLARIFICATION'
            """
        )


def _drain_deliveries(container: OrbiRuntimeContainer, *, max_count: int = 20) -> int:
    assert container.delivery_service is not None
    delivered = 0
    for _ in range(max_count):
        rec = container.delivery_service.deliver_next_pending(worker_id="hardening-deliv")
        if rec is None:
            break
        delivered += 1
    return delivered


def _unit_vec_with_cosine(target_cos: float, *, ortho_slot: int) -> list[float]:
    """Build a 1024-d unit vector whose cosine similarity with basis e_0 equals ``target_cos``."""
    v = [0.0] * DEFAULT_EMBEDDING_DIMENSIONS
    v[0] = float(target_cos)
    rem = max(0.0, 1.0 - float(target_cos) ** 2)
    v[ortho_slot] = math.sqrt(rem)
    return v


class _ControlledNeuralEmbeddingAdapter:
    """Deterministic neural-provider EmbeddingPort mirroring empirical Cohere cosine scores."""

    def __init__(self, doc_vectors: dict[str, list[float]], query_vectors: dict[str, list[float]]) -> None:
        self._doc_vectors = doc_vectors
        self._query_vectors = query_vectors
        self._identity = EmbeddingSpaceIdentity(
            provider="cohere",
            model="embed-english-v3.0",
            dimensions=DEFAULT_EMBEDDING_DIMENSIONS,
            config_hash="cohere-v1-calibrated-test",
        )

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._identity

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for t in texts:
            matched: list[float] | None = None
            for key, vec in self._doc_vectors.items():
                if key in t:
                    matched = vec
                    break
            out.append(matched or _unit_vec_with_cosine(0.05, ortho_slot=99))
        return out

    def embed_query(self, text: str) -> list[float]:
        for key, vec in self._query_vectors.items():
            if key in text.lower():
                return vec
        return _unit_vec_with_cosine(1.0, ortho_slot=1)


class _RecordingTelegramSender:
    """Minimal TelegramSender recording delivered messages."""

    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self._next_id = 9100

    @property
    def channel_name(self) -> str:
        return "telegram"

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: Any = None,
        content_format: Any = None,
    ) -> str:
        self._next_id += 1
        msg_id = str(self._next_id)
        self.sent.append(
            {
                "message_id": msg_id,
                "chat_id": chat_id,
                "text": text,
                "presentation": presentation,
            }
        )
        return msg_id


class _LogCaptureHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


# ---------------------------------------------------------------------------
# 1. Supersession-lineage deletion tests
# ---------------------------------------------------------------------------


def test_supersession_lineage_deletion_correction_multihop_unrelated_and_historical(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Deleting a superseded head scrubs all verified same-owner predecessors (correction & multi-hop),
    preserves unrelated memories, cancels stale outbox rows, blocks anti-resurrection of all versions,
    and verifies zero retrievability across CURRENT, HISTORICAL, RANGE, and as_of_recorded_ts.
    """
    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="del-lin", users=[(uid_a, "alice", "OWNER")])
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(m0_settings.openfga_api_url)
    cap = _LogCaptureHandler()
    mod10_logger = logging.getLogger("orbi.mod10_memory")
    mod10_logger.disabled = False
    mod10_logger.addHandler(cap)
    mod10_logger.setLevel(logging.INFO)
    try:
        authz = AuthorizationService(
            db_pools,
            fga_client,
            store_name=f"orbi-dellin-{uuid4().hex[:8]}",
            audit_service=audit,
        )
        authz.bootstrap(actor="test:dellin")
        authz.register_entity_tuples(
            writes=[
                TupleKey(
                    user=format_ref("user", uid_a),
                    relation="admin",
                    object=format_ref("tenant", tenant_id),
                )
            ]
        )
        emb = StubEmbeddingAdapter()
        store = MemoryFoundationStore(
            db_pools,
            authz_service=authz,
            audit_service=audit,
            embedding_adapter=emb,
        )
        engine = MemoryResolutionEngine(
            db_pools,
            store=store,
            authz_service=authz,
            audit_service=audit,
        )
        ctx_a = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_a,
            actor_principal=format_ref("user", uid_a),
        )

        t0 = datetime.now(timezone.utc) - timedelta(days=30)
        t1 = datetime.now(timezone.utc) - timedelta(days=10)
        t2 = datetime.now(timezone.utc) - timedelta(days=1)

        # Build a 3-version coffee lineage:
        # v1 (cappuccino) --SUPERSEDE_SUCCESSION--> v2 (iced oat latte) --SUPERSEDE_CORRECTION--> v3 (cold brew)
        v1 = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Favorite coffee order is a hot cappuccino",
            summary="Favorite coffee order",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
            valid_from=t0,
        )
        r_v2 = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Favorite coffee order is an iced oat latte",
                summary="Favorite coffee order",
                proposed_visibility=VisibilityScope.PRIVATE_USER,
                trust_tier=TrustTier.USER_EXPLICIT,
                valid_from=t1,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=v1.memory_unit_id,
            ),
        )
        assert r_v2.memory_unit is not None
        v2 = r_v2.memory_unit

        r_v3 = engine.resolve_candidate(
            auth_ctx=ctx_a,
            candidate=MemoryCandidateInput(
                content="Favorite coffee order is a cold brew",
                summary="Favorite coffee order",
                proposed_visibility=VisibilityScope.PRIVATE_USER,
                trust_tier=TrustTier.USER_EXPLICIT,
                valid_from=t2,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
                target_memory_unit_id=v2.memory_unit_id,
            ),
        )
        assert r_v3.memory_unit is not None
        v3 = r_v3.memory_unit

        # Unrelated memory that MUST remain untouched
        unrelated = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Prefers working on backend and AI systems rather than frontend",
            summary="Development work preference",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
            valid_from=t0,
        )

        # Index embeddings for all 4 units so embeddings exist on v1, v2, v3, and unrelated
        store.reconcile_pending_embeddings(tenant_id=tenant_id, ignore_backoff=True)
        for uid in (v1.memory_unit_id, v2.memory_unit_id, v3.memory_unit_id, unrelated.memory_unit_id):
            assert len(store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=uid)) == 1

        # Enqueue synthetic pending UPSERT, ACL_UPDATE, and RETIRE_BELIEF outbox rows on v2 & v3
        # to verify deletion cancels all pending non-DELETE outbox rows and stale replay cannot restore them.
        with db_pools.memory_connection() as conn:
            for op in ("UPSERT", "ACL_UPDATE", "RETIRE_BELIEF"):
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_sync_outbox (
                        event_id, tenant_id, memory_unit_id, op_type, payload, status
                    )
                    VALUES (%s, %s, %s, %s, %s::jsonb, 'PENDING')
                    """,
                    (uuid4(), tenant_id, v2.memory_unit_id, op, "{}"),
                )

        # Delete ONLY the head memory (v3) — must automatically discover and scrub v2 and v1!
        idem_key = f"del-coffee-lineage-{uuid4().hex[:8]}"
        del_req = store.initiate_durable_deletion(
            auth_ctx=ctx_a,
            target_memory_unit_ids=[v3.memory_unit_id],
            idempotency_key=idem_key,
            execute_inline=True,
        )
        assert del_req.status == DeletionState.COMPLETED
        assert set(del_req.target_memory_unit_ids) == {
            v3.memory_unit_id,
            v2.memory_unit_id,
            v1.memory_unit_id,
        }
        assert unrelated.memory_unit_id not in del_req.target_memory_unit_ids

        # Idempotent replay with same idempotency_key returns the identical completed request
        replayed = store.initiate_durable_deletion(
            auth_ctx=ctx_a,
            target_memory_unit_ids=[v3.memory_unit_id],
            idempotency_key=idem_key,
            execute_inline=True,
        )
        assert replayed.deletion_request_id == del_req.deletion_request_id
        assert replayed.status == DeletionState.COMPLETED

        # Verify ALL 3 lineage units are scrubbed (plaintext, summary, search_tsv, embeddings, OpenFGA tuples, outbox)
        with db_pools.memory_connection() as conn:
            for mid in (v1.memory_unit_id, v2.memory_unit_id, v3.memory_unit_id):
                row = conn.execute(
                    """
                    SELECT deletion_state, content, summary, source_provenance,
                           cardinality(subject_entity_ids) AS scnt,
                           search_tsv::text AS tsv_text
                    FROM orbi_memory.memory_units
                    WHERE memory_unit_id = %s
                    """,
                    (mid,),
                ).fetchone()
                assert row is not None
                assert row["deletion_state"] == "COMPLETED"
                assert row["content"] is None
                assert row["summary"] is None
                assert row["source_provenance"] is None
                assert int(row["scnt"]) == 0
                assert (row["tsv_text"] or "").strip() == ""
                assert store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=mid) == []
                assert authz.read_object_tuples(obj=format_ref("memory_unit", mid)) == []

            rem_outbox = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s
                  AND memory_unit_id = ANY(%s)
                  AND op_type <> 'DELETE'
                  AND status IN ('PENDING', 'PROCESSING')
                """,
                (tenant_id, [v1.memory_unit_id, v2.memory_unit_id, v3.memory_unit_id]),
            ).fetchone()
            assert rem_outbox is not None and int(rem_outbox["cnt"]) == 0

        # Stale outbox replay simulation: inject a stale UPSERT and ACL_UPDATE after deletion
        # and run workers — neither embeddings nor OpenFGA tuples may be restored!
        with db_pools.memory_connection() as conn:
            stale_emb_id = uuid4()
            stale_acl_id = uuid4()
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_sync_outbox (event_id, tenant_id, memory_unit_id, op_type, payload, status)
                VALUES (%s, %s, %s, 'UPSERT', '{}'::jsonb, 'PENDING'),
                       (%s, %s, %s, 'ACL_UPDATE', '{}'::jsonb, 'PENDING')
                """,
                (stale_emb_id, tenant_id, v2.memory_unit_id, stale_acl_id, tenant_id, v2.memory_unit_id),
            )
        store.reconcile_pending_embeddings(tenant_id=tenant_id, ignore_backoff=True)
        store.reconcile_pending_acl_sync(ignore_backoff=True)
        assert store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=v2.memory_unit_id) == []
        assert authz.read_object_tuples(obj=format_ref("memory_unit", v2.memory_unit_id)) == []

        # Anti-resurrection hashes cover ALL 3 deleted versions (exact + canonical)
        for deleted_text in (
            "Favorite coffee order is a hot cappuccino",
            "Favorite coffee order is an iced oat latte",
            "Favorite coffee order is a cold brew",
        ):
            assert (
                store.has_tombstoned_content_hash(
                    tenant_id=tenant_id,
                    user_id=uid_a,
                    content_hash=compute_memory_content_hash(deleted_text),
                    canonical_content_hash=compute_canonical_memory_content_hash(deleted_text),
                )
                is not None
            )

        # Zero retrievability across CURRENT, HISTORICAL, RANGE, and system-time as_of_recorded_ts
        retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=store,
            embedding_adapter=emb,
        )
        for constraint in (
            TemporalConstraint(mode=TemporalQueryMode.CURRENT),
            TemporalConstraint(mode=TemporalQueryMode.HISTORICAL),
            TemporalConstraint(mode=TemporalQueryMode.RANGE, range_start=t0 - timedelta(days=5), range_end=datetime.now(timezone.utc) + timedelta(days=1)),
            TemporalConstraint(mode=TemporalQueryMode.HISTORICAL, as_of_recorded_ts=v1.recorded_from),
            TemporalConstraint(mode=TemporalQueryMode.HISTORICAL, as_of_recorded_ts=v2.recorded_from),
        ):
            res = retriever.retrieve(
                query="coffee cappuccino oat latte cold brew",
                auth_ctx=ctx_a,
                temporal_constraint=constraint,
            )
            found_ids = {item.memory_unit_id for item in res.items}
            assert not (found_ids & {v1.memory_unit_id, v2.memory_unit_id, v3.memory_unit_id})

        # Unrelated memory remains completely intact and retrievable
        unrel_live = store.get_memory_unit(unrelated.memory_unit_id)
        assert unrel_live is not None
        assert unrel_live.deletion_state == DeletionState.ACTIVE
        assert unrel_live.content == unrelated.content
        assert len(store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=unrelated.memory_unit_id)) == 1
        assert len(authz.read_object_tuples(obj=format_ref("memory_unit", unrelated.memory_unit_id))) >= 2

        # Verify redacted INFO log memory.deletion.completed was emitted with zero plaintext
        del_logs = [
            r for r in cap.records if getattr(r, "orbi_event", None) == "memory.deletion.completed"
        ]
        assert len(del_logs) == 1
        rec = del_logs[0]
        assert rec.levelno == logging.INFO
        meta = getattr(rec, "metadata", {})
        assert meta["deletion_request_id"] == str(del_req.deletion_request_id)
        assert meta["outcome"] == "COMPLETED"
        assert meta["target_count"] == 3
        assert meta["lineage_predecessor_count"] == 2
        rendered_line = HumanReadableConsoleFormatter(use_color=False).format(rec)
        assert "Memory deleted & verified" in rendered_line
        for forbidden in ("cold brew", "oat latte", "cappuccino"):
            assert forbidden not in json.dumps(meta).lower()
            assert forbidden not in rendered_line.lower()
    finally:
        mod10_logger.removeHandler(cap)
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_supersession_lineage_deletion_boundaries_authz_and_partial_failure(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify:
    1) Different-owner predecessor is NEVER cascaded into deletion.
    2) Same-owner predecessor with revoked OpenFGA deleter fails closed BEFORE any DB write.
    3) Verification failure never marks COMPLETED and leaves honest failure/pending state.
    """
    uid_a = uuid4()
    uid_b = uuid4()
    tenant_id = _seed_household(
        db_pools,
        slug_prefix="del-bnd",
        users=[(uid_a, "alice", "OWNER"), (uid_b, "bob", "MEMBER")],
    )
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(m0_settings.openfga_api_url)
    try:
        authz = AuthorizationService(
            db_pools,
            fga_client,
            store_name=f"orbi-delbnd-{uuid4().hex[:8]}",
            audit_service=audit,
        )
        authz.bootstrap(actor="test:delbnd")
        authz.register_entity_tuples(
            writes=[
                TupleKey(
                    user=format_ref("user", uid_a),
                    relation="admin",
                    object=format_ref("tenant", tenant_id),
                ),
                TupleKey(
                    user=format_ref("user", uid_b),
                    relation="member",
                    object=format_ref("tenant", tenant_id),
                ),
            ]
        )
        store = MemoryFoundationStore(
            db_pools,
            authz_service=authz,
            audit_service=audit,
            embedding_adapter=StubEmbeddingAdapter(),
        )
        ctx_a = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_a,
            actor_principal=format_ref("user", uid_a),
        )

        # (1) Ownership boundary: Bob's memory artificially linked via superseded_by -> Alice's memory
        bobs_mem = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_b,
            content="Bob private note on espresso beans",
            summary="Bob espresso",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        alices_mem = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Alice coffee order is espresso",
            summary="Alice espresso",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET superseded_by = %s,
                    recorded_to = now()
                WHERE memory_unit_id = %s
                """,
                (alices_mem.memory_unit_id, bobs_mem.memory_unit_id),
            )
        del_alice = store.initiate_durable_deletion(
            auth_ctx=ctx_a,
            target_memory_unit_ids=[alices_mem.memory_unit_id],
            execute_inline=True,
        )
        assert del_alice.status == DeletionState.COMPLETED
        assert del_alice.target_memory_unit_ids == (alices_mem.memory_unit_id,)
        # Bob's memory MUST NOT be touched!
        bobs_after = store.get_memory_unit(bobs_mem.memory_unit_id)
        assert bobs_after is not None
        assert bobs_after.deletion_state == DeletionState.ACTIVE
        assert bobs_after.content == "Bob private note on espresso beans"

        # (2) Same-owner predecessor with revoked OpenFGA deleter fails closed BEFORE any DB write
        pred_mem = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Old preferred tea is green tea",
            summary="Preferred tea",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        head_mem = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Current preferred tea is oolong",
            summary="Preferred tea",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET superseded_by = %s,
                    recorded_to = now()
                WHERE memory_unit_id = %s
                """,
                (head_mem.memory_unit_id, pred_mem.memory_unit_id),
            )
        # Revoke OpenFGA tuples on pred_mem so actor lacks deleter on predecessor
        pred_tuples = authz.read_object_tuples(obj=format_ref("memory_unit", pred_mem.memory_unit_id))
        authz.delete_entity_tuples(deletes=pred_tuples)
        with pytest.raises(MemoryAuthorizationError):
            store.create_deletion_request(
                auth_ctx=ctx_a,
                target_memory_unit_ids=[head_mem.memory_unit_id],
            )
        # Both head_mem and pred_mem remain untouched (ACTIVE with intact content)
        assert store.get_memory_unit(head_mem.memory_unit_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]
        assert store.get_memory_unit(pred_mem.memory_unit_id).deletion_state == DeletionState.ACTIVE  # type: ignore[union-attr]

        # (3) Verification failure fails closed: never marks COMPLETED
        verif_fail_mem = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Temporary snack preference is almonds",
            summary="Snack preference",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        orig_verify = store._verify_zero_retrievability

        def _failing_verify(**_kwargs: Any) -> None:
            raise MemoryDeletionError("Simulated verification failure")

        store._verify_zero_retrievability = _failing_verify  # type: ignore[method-assign]
        try:
            failed_req = store.initiate_durable_deletion(
                auth_ctx=ctx_a,
                target_memory_unit_ids=[verif_fail_mem.memory_unit_id],
                execute_inline=True,
                max_attempts=1,
            )
            assert failed_req.status == DeletionState.FAILED_REQUIRES_RECONCILIATION
            assert failed_req.completed_at is None
        finally:
            store._verify_zero_retrievability = orig_verify  # type: ignore[method-assign]
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# 2. Calibrated PgVectorBranch relevance threshold tests
# ---------------------------------------------------------------------------


def test_vector_relevance_threshold_calibration_and_hybrid_behavior(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Validate calibrated neural (0.32) & stub (0.12) cosine similarity floors across:
    relevant matches, paraphrases, weak matches, unrelated private info, empty/deleted topics,
    and hybrid FTS+vector behavior.
    """
    assert default_min_cosine_similarity_for_provider("cohere") == DEFAULT_NEURAL_VECTOR_MIN_COSINE_SIMILARITY == 0.32
    assert default_min_cosine_similarity_for_provider("ollama") == 0.32
    assert default_min_cosine_similarity_for_provider("stub") == DEFAULT_STUB_VECTOR_MIN_COSINE_SIMILARITY == 0.12

    uid_a = uuid4()
    tenant_id = _seed_household(db_pools, slug_prefix="vec-thr", users=[(uid_a, "alice", "OWNER")])
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(m0_settings.openfga_api_url)
    try:
        authz = AuthorizationService(
            db_pools,
            fga_client,
            store_name=f"orbi-vecthr-{uuid4().hex[:8]}",
            audit_service=audit,
        )
        authz.bootstrap(actor="test:vecthr")
        authz.register_entity_tuples(
            writes=[
                TupleKey(
                    user=format_ref("user", uid_a),
                    relation="admin",
                    object=format_ref("tenant", tenant_id),
                )
            ]
        )

        # Mirror exact empirical Cohere embed-english-v3.0 scores measured in calibration:
        # - cold brew (0.483) & cafe beverage paraphrase (0.430) -> PASS (>= 0.32)
        # - weak cross-topic backend match (0.252) -> REJECT (< 0.32)
        # - asthma inhaler unrelated private medical memory (0.180) -> REJECT (< 0.32)
        # - flight reminder unrelated (0.050) -> REJECT (< 0.32)
        neural_adapter = _ControlledNeuralEmbeddingAdapter(
            doc_vectors={
                "cold brew": _unit_vec_with_cosine(0.483, ortho_slot=1),
                "cafe beverage": _unit_vec_with_cosine(0.430, ortho_slot=2),
                "backend and AI": _unit_vec_with_cosine(0.252, ortho_slot=3),
                "asthma inhaler": _unit_vec_with_cosine(0.180, ortho_slot=4),
                "flight departure": _unit_vec_with_cosine(0.050, ortho_slot=5),
            },
            query_vectors={
                "coffee": _unit_vec_with_cosine(1.0, ortho_slot=10),
                "beverage": _unit_vec_with_cosine(1.0, ortho_slot=10),
            },
        )
        store = MemoryFoundationStore(
            db_pools,
            authz_service=authz,
            audit_service=audit,
            embedding_adapter=neural_adapter,
        )
        ctx_a = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=uid_a,
            actor_principal=format_ref("user", uid_a),
        )

        u_coffee = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Favorite morning drink is an iced cold brew",
            summary="Coffee order",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        u_paraphrase = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Usual cafe beverage is dark roast pour-over",
            summary="Cafe habit",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        u_weak = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Prefers working on backend and AI architecture",
            summary="Work preference",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        u_asthma = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Needs to carry an asthma inhaler for hiking trips",
            summary="Asthma inhaler",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
            is_sensitive=True,
        )
        u_flight = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=uid_a,
            content="Upcoming flight departure is Friday morning",
            summary="Travel plan",
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            trust_tier=TrustTier.USER_EXPLICIT,
        )
        store.reconcile_pending_embeddings(tenant_id=tenant_id, ignore_backoff=True)

        vec_branch = PgVectorBranch(
            db_pools,
            authz_gate=store.authz_gate,
            embedding_adapter=neural_adapter,
        )
        assert vec_branch.default_min_cosine_similarity == 0.32

        # 1. Semantic + paraphrase query returns ONLY strong/paraphrase matches; excludes 0.252/0.180/0.050
        vec_res = vec_branch.retrieve_authorized(
            query="what beverage do I usually drink for coffee",
            auth_ctx=ctx_a,
            top_k=10,
        )
        returned_ids = [c.memory_unit_id for c in vec_res.candidates]
        assert returned_ids == [u_coffee.memory_unit_id, u_paraphrase.memory_unit_id]
        assert u_weak.memory_unit_id not in returned_ids
        assert u_asthma.memory_unit_id not in returned_ids
        assert u_flight.memory_unit_id not in returned_ids

        # 2. Hybrid FTS + vector fusion behavior: semantic query finds both coffee memories, zero weak leaks
        retriever = HybridMemoryRetriever.from_store(
            db_pools,
            store=store,
            embedding_adapter=neural_adapter,
        )
        hybrid_before = retriever.retrieve(query="coffee beverage", auth_ctx=ctx_a)
        hybrid_ids = {item.memory_unit_id for item in hybrid_before.items}
        assert hybrid_ids == {u_coffee.memory_unit_id, u_paraphrase.memory_unit_id}

        # 3. Delete both coffee memories -> empty/deleted topic MUST return ZERO unrelated private memories!
        store.initiate_durable_deletion(
            auth_ctx=ctx_a,
            target_memory_unit_ids=[u_coffee.memory_unit_id, u_paraphrase.memory_unit_id],
            execute_inline=True,
        )
        hybrid_after = retriever.retrieve(query="coffee", auth_ctx=ctx_a)
        assert hybrid_after.items == ()
        assert not hybrid_after.failed_closed

        # 4. Exact FTS match on an unrelated topic still works cleanly in hybrid retrieval
        fts_only = retriever.retrieve(query="inhaler", auth_ctx=ctx_a)
        assert [item.memory_unit_id for item in fts_only.items] == [u_asthma.memory_unit_id]
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# 3. Calibrated token-budget handling tests
# ---------------------------------------------------------------------------


def test_calibrated_token_budget_defaults_per_call_ceiling_and_exhaustion() -> None:
    """Verify calibrated 28k task budget, 12k per-call ceiling, safety defaults, and honest exhaustion."""
    settings = OrbiSettings(_env_file=None, model_provider="stub", model_name="stub-v1")
    assert settings.default_max_tokens_per_task == 28000
    assert settings.default_max_tokens_per_call == 12000
    assert settings.default_max_steps_per_task == 8
    assert settings.allow_sensitive_tool_approvals is False

    agent = AgentDefinition(
        agent_id="budget_test_agent",
        display_name="Budget Test Agent",
        role_description="Tests calibrated defaults",
    )
    assert agent.max_tokens_per_turn == 28000
    assert agent.max_steps_per_turn == 8

    # TaskBudget serialization round-trip preserves max_tokens_per_call and handles legacy payloads
    b = TaskBudget(max_steps=8, max_tokens=28000, max_tokens_per_call=12000)
    assert TaskBudget.from_dict(b.to_dict()) == b
    legacy = b.to_dict()
    legacy.pop("max_tokens_per_call")
    assert TaskBudget.from_dict(legacy).max_tokens_per_call is None


def test_runtime_enforces_calibrated_cumulative_and_per_call_token_budgets(
    m0_settings: OrbiSettings,
) -> None:
    """End-to-end MOD-04 runtime verification:
    - Normal 3-step turn (~20k cumulative, ~6.7k/call) completes under calibrated 28k/12k budget.
    - Single oversized call (>12k) fails honestly with BUDGET_EXCEEDED_CALL_TOKENS.
    - Cumulative exhaustion (>28k) fails honestly with BUDGET_EXCEEDED_TOKENS.
    """
    async def _run() -> None:
        settings = _settings(memory_tools_enabled=False, memory_curation_enabled=False, memory_extraction_enabled=False)
        stub = StubModelAdapter(
            responses=[
                # Task 1: 2 calls totaling 20,000 tokens (each 10,000 <= 12,000 per-call, total <= 28,000)
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(call_id="c1", tool_id="notes.list_notes", arguments={}),
                    ),
                    usage=TokenUsage(prompt_tokens=9000, completion_tokens=1000, total_tokens=10000),
                ),
                ModelGenerateResponse(
                    content="Listed your notes successfully.",
                    usage=TokenUsage(prompt_tokens=9200, completion_tokens=800, total_tokens=10000),
                ),
                # Task 2: single call exceeding 12,000 per-call ceiling -> BUDGET_EXCEEDED_CALL_TOKENS
                ModelGenerateResponse(
                    content="Oversized single response",
                    usage=TokenUsage(prompt_tokens=11500, completion_tokens=1000, total_tokens=12500),
                ),
                # Task 3: 3 calls of 10,000 each -> 30,000 > 28,000 -> BUDGET_EXCEEDED_TOKENS
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(call_id="c3a", tool_id="notes.list_notes", arguments={}),
                    ),
                    usage=TokenUsage(prompt_tokens=9000, completion_tokens=1000, total_tokens=10000),
                ),
                ModelGenerateResponse(
                    content="",
                    tool_calls=(
                        ModelToolCall(call_id="c3b", tool_id="notes.list_notes", arguments={}),
                    ),
                    usage=TokenUsage(prompt_tokens=9000, completion_tokens=1000, total_tokens=10000),
                ),
                ModelGenerateResponse(
                    content="Third step pushes over cumulative budget",
                    usage=TokenUsage(prompt_tokens=9000, completion_tokens=1000, total_tokens=10000),
                ),
            ]
        )
        container = OrbiRuntimeContainer(settings, model_adapter=stub)
        await container.start()
        try:
            _clean_stale_pending_queues(container)
            assert container.owner_bootstrap is not None
            assert container.task_manager is not None
            assert container.agent_runtime is not None
            tenant_id = container.owner_bootstrap.tenant_id
            owner_id = container.owner_bootstrap.owner_user_id
            agent_id = container.owner_bootstrap.agent_id

            def _exec(goal: str) -> Any:
                t = container.task_manager.create_task(  # type: ignore[union-attr]
                    tenant_id=tenant_id,
                    owner_user_id=owner_id,
                    agent_id=agent_id,
                    title=goal,
                    input_payload={"goal": goal},
                )
                claimed = container.task_manager.claim_next_task(  # type: ignore[union-attr]
                    worker_id="w-budget",
                )
                assert claimed is not None and claimed.task.task_id == t.task_id
                return container.agent_runtime.run_claimed_task(claimed)  # type: ignore[union-attr]

            out1 = _exec("Check my notes")
            assert out1.status.value == "COMPLETED"
            assert out1.usage.total_tokens == 20000

            out2 = _exec("Trigger per-call ceiling")
            assert out2.status.value == "FAILED"
            assert out2.error_code == "BUDGET_EXCEEDED_CALL_TOKENS"

            out3 = _exec("Trigger cumulative task ceiling")
            assert out3.status.value == "FAILED"
            assert out3.error_code == "BUDGET_EXCEEDED_TOKENS"
        finally:
            await container.stop()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 4. Verification-gated Telegram deletion completion notice tests
# ---------------------------------------------------------------------------


def test_telegram_deletion_completion_notice_strictly_gated_on_verification() -> None:
    """Confirm Telegram async notice is delivered ONLY when deletion verification reaches COMPLETED,
    and NEVER sent on PENDING_PROPAGATION or verification failure.
    """
    async def _run() -> None:
        settings = _settings()
        sender = _RecordingTelegramSender()
        container = OrbiRuntimeContainer(
            settings,
            model_adapter=StubModelAdapter(),
            channel_sender=sender,
        )
        await container.start()
        try:
            _clean_stale_pending_queues(container)
            assert container.owner_bootstrap is not None
            assert container.task_manager is not None
            assert container.memory_store is not None
            assert container.memory_resolution_engine is not None
            assert container.delivery_service is not None

            tenant_id = container.owner_bootstrap.tenant_id
            owner_id = container.owner_bootstrap.owner_user_id
            agent_id = container.owner_bootstrap.agent_id
            ctx = MemoryAuthContext(
                tenant_id=tenant_id,
                actor_user_id=owner_id,
                actor_principal=format_ref("user", owner_id),
            )

            # Seed two memories (predecessor + corrected current) so deletion triggers full lineage scrub
            v1 = container.memory_store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=owner_id,
                content="Favorite coffee order is iced oat latte",
                summary="Coffee order",
                proposed_visibility=VisibilityScope.PRIVATE_USER,
                trust_tier=TrustTier.USER_EXPLICIT,
            )
            res_v2 = container.memory_resolution_engine.resolve_candidate(
                auth_ctx=ctx,
                candidate=MemoryCandidateInput(
                    content="Favorite coffee order is cold brew",
                    summary="Coffee order",
                    proposed_visibility=VisibilityScope.PRIVATE_USER,
                    trust_tier=TrustTier.USER_EXPLICIT,
                    proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
                    target_memory_unit_id=v1.memory_unit_id,
                ),
            )
            assert res_v2.memory_unit is not None
            v2 = res_v2.memory_unit

            # Create a Telegram-bound completed task & standalone deletion confirmation via initiate_forget_confirmation
            task = container.task_manager.create_task(
                tenant_id=tenant_id,
                owner_user_id=owner_id,
                agent_id=agent_id,
                title="Forget my coffee order",
                input_payload={
                    "goal": "Forget my coffee order",
                    "reply_channel": "telegram",
                    "reply_chat_id": "999001",
                    "reply_to_message_id": 101,
                },
            )
            claimed_t = container.task_manager.claim_next_task(worker_id="hardening-w")
            assert claimed_t is not None and claimed_t.task.task_id == task.task_id
            container.task_manager.complete_task_turn(
                task_id=task.task_id,
                worker_id="hardening-w",
                claim_epoch=claimed_t.claim_epoch,
                result_payload={"final_answer": "Sent confirmation prompt."},
            )
            _drain_deliveries(container)
            sender.sent.clear()
            forget1 = container.memory_resolution_engine.initiate_forget_confirmation(
                auth_ctx=ctx,
                memory_unit_id=v2.memory_unit_id,
                source_task_id=task.task_id,
            )
            assert forget1.status == "CONFIRMATION_REQUIRED" and forget1.candidate is not None
            container.reconcile_memory_once()
            _drain_deliveries(container)
            cand = container.memory_resolution_engine.get_candidate(
                tenant_id=tenant_id,
                candidate_id=forget1.candidate.candidate_id,
            )
            assert cand is not None and cand.interaction_id is not None
            sender.sent.clear()

            # Simulate user tapping "Confirm permanent deletion"
            container.task_manager.submit_interaction_response(
                interaction_id=cand.interaction_id,
                responder_user_id=owner_id,
                selected_option_id="confirm_del",
            )

            # Reconcile clarification decision -> triggers verified lineage deletion + completion notice!
            rec = container.memory_resolution_engine.reconcile_pending_clarification_decisions(
                task_manager=container.task_manager,
                batch_size=10,
            )
            assert rec["applied"] == 1
            assert rec["notices_sent"] == 1

            # Deliver the verification-gated completion notice via DeliveryService
            _drain_deliveries(container)
            assert len(sender.sent) == 1
            notice_text = sender.sent[0]["text"]
            assert "permanently deleted" in notice_text.lower()
            assert "verified" in notice_text.lower()
            # Never echo plaintext memory content in completion notice
            assert "cold brew" not in notice_text.lower()
            assert "oat latte" not in notice_text.lower()

            # Confirm BOTH v2 and predecessor v1 were scrubbed
            assert container.memory_store.get_memory_unit(v2.memory_unit_id).deletion_state == DeletionState.COMPLETED  # type: ignore[union-attr]
            assert container.memory_store.get_memory_unit(v1.memory_unit_id).deletion_state == DeletionState.COMPLETED  # type: ignore[union-attr]

            # Now test verification failure -> NEVER sends "permanently deleted and verified" notice!
            v3 = container.memory_store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=owner_id,
                content="Favorite music genre is synthwave",
                summary="Music genre",
                proposed_visibility=VisibilityScope.PRIVATE_USER,
                trust_tier=TrustTier.USER_EXPLICIT,
            )
            forget2 = container.memory_resolution_engine.initiate_forget_confirmation(
                auth_ctx=ctx,
                memory_unit_id=v3.memory_unit_id,
                source_task_id=task.task_id,
            )
            assert forget2.status == "CONFIRMATION_REQUIRED" and forget2.candidate is not None
            container.reconcile_memory_once()
            _drain_deliveries(container)
            cand2 = container.memory_resolution_engine.get_candidate(
                tenant_id=tenant_id,
                candidate_id=forget2.candidate.candidate_id,
            )
            assert cand2 is not None and cand2.interaction_id is not None
            sender.sent.clear()
            container.task_manager.submit_interaction_response(
                interaction_id=cand2.interaction_id,
                responder_user_id=owner_id,
                selected_option_id="confirm_del",
            )

            orig_init_del = container.memory_store.initiate_durable_deletion

            def _init_del_fail_once(*args: Any, **kwargs: Any) -> Any:
                kwargs["max_attempts"] = 1
                return orig_init_del(*args, **kwargs)

            orig_verify = container.memory_store._verify_zero_retrievability

            def _fail_verif(**_kwargs: Any) -> None:
                raise MemoryDeletionError("Forced verification failure")

            container.memory_store.initiate_durable_deletion = _init_del_fail_once  # type: ignore[method-assign]
            container.memory_store._verify_zero_retrievability = _fail_verif  # type: ignore[method-assign]
            try:
                rec2 = container.memory_resolution_engine.reconcile_pending_clarification_decisions(
                    task_manager=container.task_manager,
                    batch_size=10,
                )
                assert rec2["failed"] == 1
                assert rec2["notices_sent"] == 1
            finally:
                container.memory_store.initiate_durable_deletion = orig_init_del  # type: ignore[method-assign]
                container.memory_store._verify_zero_retrievability = orig_verify  # type: ignore[method-assign]

            _drain_deliveries(container)
            assert len(sender.sent) == 1
            fail_notice = sender.sent[0]["text"].lower()
            assert "could not be verified complete" in fail_notice
            assert "verified removed" not in fail_notice
        finally:
            await container.stop()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 5. Extraction output budget & Cohere thinking-disabled binding tests
# ---------------------------------------------------------------------------


def test_extraction_output_budget_and_cohere_thinking_disabled_binding() -> None:
    """Verify:
    - Calibrated 1,600 default extraction output token limit (up to 4,096).
    - Cohere adapter disables native thinking and passes max_tokens for model_profile='memory_extraction',
      while leaving default profile untouched.
    - ModelMemoryExtractor accepts realistic ~1,100-token JSON outputs and still rejects > max_output_tokens.
    """
    assert ExtractionLimits().max_output_tokens == 1600
    assert ExtractionLimits(max_output_tokens=4096).max_output_tokens == 4096
    with pytest.raises(ValueError, match="max_output_tokens"):
        ExtractionLimits(max_output_tokens=5000)

    # Verify Cohere binding behavior on fake langchain_cohere.ChatCohere class
    bind_calls: list[dict[str, Any]] = []

    class _FakeRunnable:
        def invoke(self, _msgs: Any) -> AIMessage:
            return AIMessage(
                content='{"candidates": []}',
                usage_metadata={
                    "input_tokens": 420,
                    "output_tokens": 120,
                    "total_tokens": 540,
                    "input_token_details": {"cache_read": 200},
                    "output_token_details": {"reasoning": 0},
                },
                response_metadata={"finish_reason": "COMPLETE"},
            )

    class _FakeChatCohere:
        def bind(self, **kwargs: Any) -> _FakeRunnable:
            bind_calls.append(kwargs)
            return _FakeRunnable()

        def invoke(self, _msgs: Any) -> AIMessage:
            return _FakeRunnable().invoke(_msgs)

    # Make type match _is_cohere_chat_model check
    _FakeChatCohere.__name__ = "ChatCohere"
    _FakeChatCohere.__module__ = "langchain_cohere.chat_models"

    adapter = LangChainChatModelAdapter(
        _FakeChatCohere(),  # type: ignore[arg-type]
        provider_name="cohere",
        model_name="command-a-plus-05-2026",
    )

    # Extraction profile binds thinking(type='disabled') + max_tokens=1600
    ext_req = ModelGenerateRequest(
        messages=(ModelMessage(role=ModelRole.USER, content="extract"),),
        model_profile="memory_extraction",
        metadata={"max_output_tokens": 1600},
    )
    ext_resp = adapter.generate(ext_req)
    assert len(bind_calls) == 1
    assert bind_calls[0]["max_tokens"] == 1600
    assert getattr(bind_calls[0]["thinking"], "type", None) == "disabled"
    assert ext_resp.usage.cached_input_tokens == 200
    assert ext_resp.usage.reasoning_tokens == 0

    # Normal default profile (without tools) does NOT bind thinking=disabled
    bind_calls.clear()
    normal_req = ModelGenerateRequest(
        messages=(ModelMessage(role=ModelRole.USER, content="hello"),),
        model_profile="default",
    )
    adapter.generate(normal_req)
    assert bind_calls == []

    # Mandatory-thinking Cohere model (e.g. command-a-plus-05-2026) rejects thinking=disabled
    # with HTTP 400 -> adapter automatically retries with bounded Thinking(type='enabled', token_budget=256),
    # caches the capability so subsequent extraction calls do not hit 400, and strips reasoning blocks.
    mandatory_binds: list[dict[str, Any]] = []

    class _MandatoryThinkingError(Exception):
        status_code = 400
        body = {"message": "invalid request: thinking must be enabled for this model."}

    class _MandatoryThinkingRunnable:
        def __init__(self, kwargs: dict[str, Any]) -> None:
            self._kwargs = kwargs

        def invoke(self, _msgs: Any) -> AIMessage:
            if getattr(self._kwargs.get("thinking"), "type", None) == "disabled":
                raise _MandatoryThinkingError(
                    "invalid request: thinking must be enabled for this model."
                )
            return AIMessage(
                content=[
                    {"type": "reasoning", "text": "hidden chain of thought"},
                    {"type": "text", "text": '{"candidates": []}'},
                ],
                usage_metadata={"input_tokens": 50, "output_tokens": 80, "total_tokens": 130},
                response_metadata={"finish_reason": "COMPLETE"},
            )

    class _MandatoryChatCohere:
        def bind(self, **kwargs: Any) -> _MandatoryThinkingRunnable:
            mandatory_binds.append(kwargs)
            return _MandatoryThinkingRunnable(kwargs)

    _MandatoryChatCohere.__name__ = "ChatCohere"
    _MandatoryChatCohere.__module__ = "langchain_cohere.chat_models"

    mandatory_adapter = LangChainChatModelAdapter(
        _MandatoryChatCohere(),  # type: ignore[arg-type]
        provider_name="cohere",
        model_name="command-a-plus-05-2026",
    )
    resp1 = mandatory_adapter.generate(ext_req)
    assert resp1.content == '{"candidates": []}'
    assert len(mandatory_binds) == 2
    assert getattr(mandatory_binds[0]["thinking"], "type", None) == "disabled"
    assert getattr(mandatory_binds[1]["thinking"], "type", None) == "enabled"
    assert getattr(mandatory_binds[1]["thinking"], "token_budget", None) == 256

    # Second call uses cached thinking-required flag directly (1 bind, zero 400 errors).
    mandatory_binds.clear()
    resp2 = mandatory_adapter.generate(ext_req)
    assert resp2.content == '{"candidates": []}'
    assert len(mandatory_binds) == 1
    assert getattr(mandatory_binds[0]["thinking"], "type", None) == "enabled"
    assert getattr(mandatory_binds[0]["thinking"], "token_budget", None) == 256

    # ModelMemoryExtractor succeeds at 1,100 completion tokens under default 1,600 limit,
    # and still rejects 1,700 completion tokens with EXTRACTION_TOKEN_LIMIT_EXCEEDED
    utterance = "I prefer working on backend and AI systems rather than frontend."
    valid_json = json.dumps(
        {
            "candidates": [
                {
                    "content": "User prefers working on backend and AI systems rather than frontend.",
                    "summary": "Development work preference",
                    "evidence_quote": "prefer working on backend and AI systems rather than frontend",
                    "confidence": 0.92,
                    "category": "preference",
                    "mentions": [],
                    "edges": [],
                }
            ]
        }
    )
    ok_adapter = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content=valid_json,
                usage=TokenUsage(prompt_tokens=600, completion_tokens=1100, total_tokens=1700),
            )
        ]
    )
    extractor_ok = ModelMemoryExtractor(ok_adapter, limits=ExtractionLimits())
    res_ok = extractor_ok.extract(ExtractionTurnInput(user_utterance=utterance))
    assert res_ok.status == ExtractionStatus.EXTRACTED
    assert len(res_ok.candidates) == 1
    assert res_ok.candidates[0].grounding_verified is True

    over_adapter = StubModelAdapter(
        responses=[
            ModelGenerateResponse(
                content=valid_json,
                usage=TokenUsage(prompt_tokens=600, completion_tokens=1700, total_tokens=2300),
            )
        ]
    )
    extractor_over = ModelMemoryExtractor(over_adapter, limits=ExtractionLimits())
    res_over = extractor_over.extract(ExtractionTurnInput(user_utterance=utterance))
    assert res_over.status == ExtractionStatus.FAILED_TERMINAL
    assert res_over.error_code == "EXTRACTION_TOKEN_LIMIT_EXCEEDED"


# ---------------------------------------------------------------------------
# 6. Lightweight redacted LLM token-usage breakdown instrumentation tests
# ---------------------------------------------------------------------------


def test_redacted_llm_token_usage_breakdown_instrumentation() -> None:
    """Verify per-call breakdown estimates, provider cached/reasoning tokens, llm_call_index,
    and cumulative_task_tokens are logged cleanly with ZERO prompt, memory, or secret leakage.
    """
    cap = _LogCaptureHandler()
    mod04_logger = logging.getLogger("orbi.mod04_runtime")
    mod04_logger.disabled = False
    mod04_logger.addHandler(cap)
    mod04_logger.setLevel(logging.INFO)
    try:
        secret_sentinel = "sk-ant-supersecret-987654321"
        memory_sentinel = "Private asthma inhaler dosage 2 puffs"
        prompt_sentinel = "UNIQUE_SYSTEM_PROMPT_MARKER_XYZ"

        class _FakeChat:
            def bind_tools(self, _tools: Any) -> Any:
                return self

            def invoke(self, _msgs: Any) -> AIMessage:
                return AIMessage(
                    content="Done.",
                    usage_metadata={
                        "input_tokens": 3200,
                        "output_tokens": 180,
                        "total_tokens": 3380,
                        "input_token_details": {"cache_read": 1500},
                        "output_token_details": {"reasoning": 60},
                    },
                    response_metadata={"finish_reason": "stop"},
                )

        adapter = LangChainChatModelAdapter(
            _FakeChat(),  # type: ignore[arg-type]
            provider_name="gemini",
            model_name="gemini-2.5-flash",
        )
        tool_spec = ToolSchemaSpec(
            tool_id="memory.search",
            tool_version="1.0.0",
            display_name="Search Memory",
            description="Search authorized long-term memories",
            sensitivity_tier="READ_ONLY",
            input_schema={
                "type": "object",
                "properties": {"query": {"type": "string"}},
            },
        )
        req = ModelGenerateRequest(
            messages=(
                ModelMessage(role=ModelRole.SYSTEM, content=f"System instructions {prompt_sentinel} " + "a" * 400),
                # Prior conversation context (indices 1..2 because turn_history_start_index=3)
                ModelMessage(role=ModelRole.USER, content="Earlier question about " + "b" * 200),
                ModelMessage(role=ModelRole.ASSISTANT, content="Earlier reply " + "c" * 200),
                # Current turn (index 3+)
                ModelMessage(role=ModelRole.USER, content=f"New turn with {secret_sentinel}"),
                ModelMessage(
                    role=ModelRole.TOOL,
                    content=f"Retrieved memory: {memory_sentinel}",
                    tool_call_id="tc1",
                    tool_name="memory.search",
                ),
            ),
            authorized_tools=(tool_spec,),
            metadata={
                "task_id": str(uuid4()),
                "llm_call_index": 2,
                "prior_cumulative_task_tokens": 4100,
                "turn_history_start_index": 3,
            },
        )
        resp = adapter.generate(req)
        assert resp.usage.prompt_tokens == 3200
        assert resp.usage.completion_tokens == 180
        assert resp.usage.total_tokens == 3380
        assert resp.usage.cached_input_tokens == 1500
        assert resp.usage.reasoning_tokens == 60

        completed_logs = [
            r for r in cap.records if getattr(r, "orbi_event", None) == "model.request.completed"
        ]
        assert len(completed_logs) == 1
        meta = getattr(completed_logs[0], "metadata", {})
        assert meta["prompt_tokens"] == 3200
        assert meta["completion_tokens"] == 180
        assert meta["total_tokens"] == 3380
        assert meta["cached_input_tokens"] == 1500
        assert meta["reasoning_tokens"] == 60
        assert meta["llm_call_index"] == 2
        assert meta["cumulative_task_tokens"] == 4100 + 3380
        assert meta["estimated_system_prompt_tokens"] > 100
        assert meta["estimated_tool_schema_tokens"] > 20
        assert meta["estimated_conversation_context_tokens"] > 80
        assert meta["estimated_tool_result_tokens"] > 5

        serialized = json.dumps(meta)
        pretty = HumanReadableConsoleFormatter(use_color=False).format(completed_logs[0])
        assert "call=#2" in pretty
        assert "cached=1500" in pretty
        assert "reasoning=60" in pretty
        assert "cum=7480" in pretty
        for forbidden in (secret_sentinel, memory_sentinel, prompt_sentinel):
            assert forbidden not in serialized
            assert forbidden not in pretty
    finally:
        mod04_logger.removeHandler(cap)
