"""M6.3 Stage 2 tests: EmbeddingPort, adapters, factory, PG-first UPSERT outbox, stale-worker fencing, and deletion cleanup."""

from __future__ import annotations

import json
import math
import os
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from uuid import UUID, uuid4

import httpx
import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    CohereEmbeddingAdapter,
    DeletionState,
    EmbeddingSpaceIdentity,
    EmbeddingSyncState,
    EmbeddingUnavailableError,
    EmbeddingValidationError,
    MemoryAuthContext,
    MemoryCandidateInput,
    MemoryDeletionError,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    OllamaEmbeddingAdapter,
    ResolutionOutcome,
    StubEmbeddingAdapter,
    SyncState,
    build_embedding_adapter,
    compute_embedding_config_hash,
    format_pgvector_literal,
    validate_embedding_vector,
)
from orbi.modules.mod15_audit import AuditService


def _seed_tenant_user(db_pools: DatabasePools, *, slug_prefix: str) -> tuple[UUID, UUID]:
    tenant_id = uuid4()
    user_id = uuid4()
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Tenant {slug_prefix}"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name)
            VALUES (%s, %s, %s)
            """,
            (user_id, f"user-{user_id.hex[:8]}", "Stage2 User"),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tenant_id, user_id),
        )
    return tenant_id, user_id


def _cleanup_tenant(db_pools: DatabasePools, tenant_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))


def _cosine(a: Sequence[float], b: Sequence[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    return dot / (na * nb)


class _HookedEmbeddingAdapter:
    """Test adapter wrapping StubEmbeddingAdapter with injectable failure or mid-call hook."""

    def __init__(
        self,
        *,
        base: StubEmbeddingAdapter | None = None,
        fail_with: Exception | None = None,
        on_embed_documents: Callable[[Sequence[str]], None] | None = None,
    ) -> None:
        self._base = base or StubEmbeddingAdapter()
        self.fail_with = fail_with
        self.on_embed_documents = on_embed_documents
        self.doc_calls = 0

    @property
    def identity(self) -> EmbeddingSpaceIdentity:
        return self._base.identity

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        self.doc_calls += 1
        if self.on_embed_documents is not None:
            self.on_embed_documents(texts)
        if self.fail_with is not None:
            raise self.fail_with
        return self._base.embed_documents(texts)

    def embed_query(self, text: str) -> list[float]:
        if self.fail_with is not None:
            raise self.fail_with
        return self._base.embed_query(text)


def test_m6_3_stage2_embedding_validation_identity_and_stub_determinism() -> None:
    """Verify strict 1024-d validation, distinct embedding space identities, and StubEmbeddingAdapter determinism."""
    # Strict 1024-d validation rejects wrong dim, NaN, Inf, bool, zero-norm
    with pytest.raises(EmbeddingValidationError):
        validate_embedding_vector([0.1] * 768)
    with pytest.raises(EmbeddingValidationError):
        validate_embedding_vector([float("nan")] + [0.1] * 1023)
    with pytest.raises(EmbeddingValidationError):
        validate_embedding_vector([float("inf")] + [0.1] * 1023)
    with pytest.raises(EmbeddingValidationError):
        validate_embedding_vector([True] + [0.1] * 1023)
    with pytest.raises(EmbeddingValidationError):
        validate_embedding_vector([0.0] * 1024)

    valid = [1.0] + [0.0] * 1023
    assert len(validate_embedding_vector(valid)) == 1024
    lit = format_pgvector_literal(valid)
    assert lit.startswith("[1,0,") and lit.endswith("]")

    # Distinct space identities even when dimensions match (1024)
    stub_v1 = StubEmbeddingAdapter(model="stub-hash-v1", config_version="v1")
    stub_v2 = StubEmbeddingAdapter(model="stub-hash-v1", config_version="v2")
    stub_other = StubEmbeddingAdapter(model="stub-hash-alt", config_version="v1")
    assert stub_v1.identity.dimensions == 1024
    assert stub_v1.identity.config_hash != stub_v2.identity.config_hash
    assert stub_v1.identity.config_hash != stub_other.identity.config_hash
    assert (
        compute_embedding_config_hash(provider="cohere", model="m1", dimensions=1024)
        != compute_embedding_config_hash(provider="ollama", model="m1", dimensions=1024)
    )

    # Deterministic and semantically responsive
    v_coffee_1 = stub_v1.embed_documents(["Alice loves morning espresso coffee"])[0]
    v_coffee_2 = stub_v1.embed_query("morning espresso coffee")
    v_plumbing = stub_v1.embed_query("kitchen sink wrench pipe")
    assert v_coffee_1 == stub_v1.embed_documents(["Alice loves morning espresso coffee"])[0]
    assert _cosine(v_coffee_1, v_coffee_2) > _cosine(v_coffee_1, v_plumbing)


def test_m6_3_stage2_cohere_ollama_adapters_and_config_factory() -> None:
    """Verify Cohere (search_document vs search_query), Ollama (/api/embed), retry/error handling, and factory validation."""
    unit_vec = [1.0] + [0.0] * 1023
    cohere_calls: list[dict[str, object]] = []
    cohere_attempts = {"n": 0}

    def _cohere_handler(request: httpx.Request) -> httpx.Response:
        cohere_attempts["n"] += 1
        body = json.loads(request.content.decode("utf-8"))
        cohere_calls.append({"path": request.url.path, "body": body})
        if cohere_attempts["n"] == 1:
            return httpx.Response(429, json={"message": "rate limited"})
        return httpx.Response(
            200,
            json={"embeddings": {"float": [unit_vec for _ in body["texts"]]}},
        )

    cohere_client = httpx.Client(transport=httpx.MockTransport(_cohere_handler))
    cohere = CohereEmbeddingAdapter(
        api_key="cohere-secret-key-xyz",
        model="embed-english-v3.0",
        max_retries=2,
        http_client=cohere_client,
    )
    docs = cohere.embed_documents(["doc one", "doc two"])
    q = cohere.embed_query("query text")
    assert len(docs) == 2 and len(q) == 1024
    # First two calls were search_document (1 retry), third was search_query
    assert cohere_calls[0]["path"] == "/v2/embed"
    assert cohere_calls[0]["body"]["input_type"] == "search_document"  # type: ignore[index]
    assert cohere_calls[-1]["body"]["input_type"] == "search_query"  # type: ignore[index]

    # Ollama adapter validates 1024-d strictly (rejects 768-d models like nomic-embed-text)
    ollama_calls: list[dict[str, object]] = []

    def _ollama_ok(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        ollama_calls.append({"path": request.url.path, "body": body})
        return httpx.Response(200, json={"embeddings": [unit_vec for _ in body["input"]]})

    ollama = OllamaEmbeddingAdapter(
        model="mxbai-embed-large",
        http_client=httpx.Client(transport=httpx.MockTransport(_ollama_ok)),
    )
    assert len(ollama.embed_documents(["hello"])[0]) == 1024
    assert len(ollama.embed_query("hello")) == 1024
    assert ollama_calls[0]["path"] == "/api/embed"

    def _ollama_bad_dim(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(200, json={"embeddings": [[0.5] * 768]})

    ollama_bad = OllamaEmbeddingAdapter(
        model="nomic-embed-text",
        http_client=httpx.Client(transport=httpx.MockTransport(_ollama_bad_dim)),
    )
    with pytest.raises(EmbeddingValidationError):
        ollama_bad.embed_query("hello")

    # Config validation & factory
    with pytest.raises(ValueError, match="1024"):
        OrbiSettings(embedding_dimensions=768)
    with pytest.raises(ValueError, match="Cohere API key"):
        OrbiSettings(
            _env_file=None,
            embedding_provider="cohere",
            embedding_model="embed-english-v3.0",
            cohere_api_key=None,
            model_api_key=None,
        )

    assert isinstance(build_embedding_adapter(OrbiSettings(_env_file=None, embedding_provider="stub")), StubEmbeddingAdapter)
    built_cohere = build_embedding_adapter(
        OrbiSettings(
            _env_file=None,
            embedding_provider="cohere",
            embedding_model="embed-english-v3.0",
            cohere_api_key="test-key",
        )
    )
    assert isinstance(built_cohere, CohereEmbeddingAdapter)
    built_cohere.close()

    built_ollama = build_embedding_adapter(
        OrbiSettings(
            _env_file=None,
            embedding_provider="ollama",
            embedding_model="mxbai-embed-large",
        )
    )
    assert isinstance(built_ollama, OllamaEmbeddingAdapter)
    built_ollama.close()


def test_m6_3_stage2_pg_first_outbox_provider_outage_dlq_and_recovery(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify CREATE/REFINE/SUPERSEDE enqueue distinct ACL_UPDATE & UPSERT, provider outage never blocks writes, and recovery indexes cleanly."""
    tenant_id, user_id = _seed_tenant_user(db_pools, slug_prefix="m63s2out")
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s2-out-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s2")
    authz.register_entity_tuples(
        writes=[TupleKey(user=f"user:{user_id}", relation="admin", object=f"tenant:{tenant_id}")],
        actor="test:m6_3_s2",
    )

    flaky = _HookedEmbeddingAdapter(fail_with=EmbeddingUnavailableError("provider outage"))
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=flaky,
    )
    engine = MemoryResolutionEngine(
        db_pools,
        store=store,
        authz_service=authz,
        audit_service=audit,
    )
    ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal=format_ref("user", user_id),
    )

    try:
        # 1. CREATE during provider outage STILL SUCCEEDS (PG-first!), ACL synced, embedding stays PENDING!
        u1 = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=user_id,
            content="Alice prefers pour-over Ethiopian coffee",
            subject_entity_ids=("entity:alice:coffee",),
        )
        assert u1.sync_state == SyncState.SYNCED  # ACL_UPDATE succeeded independently!
        assert u1.embedding_sync_state == EmbeddingSyncState.PENDING  # Partially indexed!
        assert store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=u1.memory_unit_id) == []

        # Verify distinct ACL_UPDATE (PROCESSED) and UPSERT (PENDING) rows exist
        with db_pools.memory_connection() as conn:
            ob_rows = conn.execute(
                """
                SELECT op_type, status, attempt_count
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND memory_unit_id = %s
                ORDER BY op_type ASC
                """,
                (tenant_id, u1.memory_unit_id),
            ).fetchall()
        by_op = {r["op_type"]: r for r in ob_rows}
        assert by_op["ACL_UPDATE"]["status"] == "PROCESSED"
        assert by_op["UPSERT"]["status"] == "PENDING"
        assert by_op["UPSERT"]["attempt_count"] == 1

        # Running ACL reconciler NEVER claims UPSERT rows
        acl_rec = store.reconcile_pending_acl_sync(worker_id="acl-w", ignore_backoff=True)
        assert acl_rec["claimed"] == 0

        # Exhaust embedding retries -> DEAD_LETTERED + embedding_sync_state = FAILED_DLQ (never INDEXED!)
        s_fail = store.reconcile_pending_embeddings(
            worker_id="emb-fail", max_attempts=2, ignore_backoff=True, tenant_id=tenant_id
        )
        assert s_fail.dead_lettered == 1
        assert s_fail.indexed == 0
        u1_dlq = store.get_memory_unit(u1.memory_unit_id)
        assert u1_dlq is not None
        assert u1_dlq.embedding_sync_state == EmbeddingSyncState.FAILED_DLQ
        assert store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=u1.memory_unit_id) == []

        # 2. Provider recovers -> reconcile_pending_embeddings(include_dead_lettered=True) indexes u1 -> INDEXED!
        flaky.fail_with = None
        s_rec = store.reconcile_pending_embeddings(
            worker_id="emb-recover",
            max_attempts=3,
            ignore_backoff=True,
            include_dead_lettered=True,
            tenant_id=tenant_id,
        )
        assert s_rec.indexed == 1
        u1_ok = store.get_memory_unit(u1.memory_unit_id)
        assert u1_ok is not None
        assert u1_ok.embedding_sync_state == EmbeddingSyncState.INDEXED
        emb_u1 = store.get_memory_embedding(
            tenant_id=tenant_id,
            memory_unit_id=u1.memory_unit_id,
            identity=flaky.identity,
        )
        assert emb_u1 is not None
        assert emb_u1.content_hash == u1.content_hash
        assert emb_u1.embedding_dim == 1024

        # 3. REFINE and SUPERSEDE_SUCCESSION both enqueue UPSERT and index new versions while preserving old version's embedding!
        t1 = datetime(2025, 6, 1, tzinfo=timezone.utc)
        r_ref = engine.resolve_candidate(
            auth_ctx=ctx,
            candidate=MemoryCandidateInput(
                content="Alice prefers light-roast pour-over Ethiopian coffee",
                subject_entity_ids=("entity:alice:coffee",),
                proposed_outcome=ResolutionOutcome.REFINE,
                target_memory_unit_id=u1.memory_unit_id,
            ),
        )
        assert r_ref.memory_unit is not None
        u2 = r_ref.memory_unit
        assert u2.embedding_sync_state == EmbeddingSyncState.INDEXED
        emb_u2 = store.get_memory_embedding(
            tenant_id=tenant_id, memory_unit_id=u2.memory_unit_id, identity=flaky.identity
        )
        assert emb_u2 is not None and emb_u2.content_hash == u2.content_hash

        r_sup = engine.resolve_candidate(
            auth_ctx=ctx,
            candidate=MemoryCandidateInput(
                content="Alice switched to Japanese matcha tea",
                subject_entity_ids=("entity:alice:coffee",),
                valid_from=t1,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                target_memory_unit_id=u2.memory_unit_id,
            ),
        )
        assert r_sup.memory_unit is not None
        u3 = r_sup.memory_unit
        assert u3.embedding_sync_state == EmbeddingSyncState.INDEXED
        emb_u3 = store.get_memory_embedding(
            tenant_id=tenant_id, memory_unit_id=u3.memory_unit_id, identity=flaky.identity
        )
        assert emb_u3 is not None and emb_u3.content_hash == u3.content_hash
        # Historical versions u1 & u2 still retain their exact matching content_hash embeddings!
        assert store.get_memory_embedding(
            tenant_id=tenant_id, memory_unit_id=u1.memory_unit_id, identity=flaky.identity
        ) is not None
        assert store.get_memory_embedding(
            tenant_id=tenant_id, memory_unit_id=u2.memory_unit_id, identity=flaky.identity
        ) is not None
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage2_stale_worker_content_hash_revalidation_and_deletion_cleanup(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify stale workers cannot overwrite newer content or tombstones, and deletion prunes & verifies embeddings."""
    tenant_id, user_id = _seed_tenant_user(db_pools, slug_prefix="m63s2race")
    audit = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m63s2-race-{uuid4().hex[:8]}",
        audit_service=audit,
    )
    authz.bootstrap(actor="test:m6_3_s2_race")
    authz.register_entity_tuples(
        writes=[TupleKey(user=f"user:{user_id}", relation="admin", object=f"tenant:{tenant_id}")],
        actor="test:m6_3_s2_race",
    )

    # Create store WITHOUT inline embedding adapter so we can drive exact race conditions deterministically.
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        embedding_adapter=None,
    )
    ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=user_id,
        actor_principal=format_ref("user", user_id),
    )

    try:
        # 1. Content-hash change race: while worker is computing embedding, memory content_hash changes.
        u_race = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=user_id,
            content="Original version before concurrent mutation",
        )
        assert u_race.embedding_sync_state == EmbeddingSyncState.PENDING

        def _mutate_hash_mid_embed(_texts: Sequence[str]) -> None:
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_units
                    SET content = 'Newer concurrent content',
                        content_hash = 'newer-hash-9999',
                        embedding_sync_state = 'PENDING'
                    WHERE tenant_id = %s AND memory_unit_id = %s
                    """,
                    (tenant_id, u_race.memory_unit_id),
                )

        racing_adapter = _HookedEmbeddingAdapter(on_embed_documents=_mutate_hash_mid_embed)
        sum_hash_race = store.reconcile_pending_embeddings(
            embedding_adapter=racing_adapter,
            worker_id="stale-hash-worker",
            ignore_backoff=True,
            tenant_id=tenant_id,
        )
        assert sum_hash_race.skipped_stale_or_deleted == 1
        assert sum_hash_race.indexed == 0
        # Stale embedding MUST NOT be persisted and unit MUST NOT be marked INDEXED!
        assert store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=u_race.memory_unit_id) == []
        u_race_after = store.get_memory_unit(u_race.memory_unit_id)
        assert u_race_after is not None
        assert u_race_after.embedding_sync_state == EmbeddingSyncState.PENDING

        # 2. Tombstone race: while worker is computing embedding, deletion tombstones the memory.
        u_tomb = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=user_id,
            content="Secret medical note being deleted mid-embed",
        )

        def _tombstone_mid_embed(_texts: Sequence[str]) -> None:
            store.create_deletion_request(
                auth_ctx=ctx,
                target_memory_unit_ids=[u_tomb.memory_unit_id],
            )

        tomb_adapter = _HookedEmbeddingAdapter(on_embed_documents=_tombstone_mid_embed)
        sum_tomb = store.reconcile_pending_embeddings(
            embedding_adapter=tomb_adapter,
            worker_id="stale-tomb-worker",
            ignore_backoff=True,
            tenant_id=tenant_id,
        )
        assert sum_tomb.skipped_stale_or_deleted == 1
        assert sum_tomb.indexed == 0
        assert store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=u_tomb.memory_unit_id) == []
        u_tomb_after = store.get_memory_unit(u_tomb.memory_unit_id)
        assert u_tomb_after is not None
        assert u_tomb_after.deletion_state == DeletionState.REQUESTED
        assert u_tomb_after.embedding_sync_state == EmbeddingSyncState.PENDING

        # 3. Deletion cleanup + manifest capture + Step-7 zero-retrievability verification on an INDEXED memory.
        stub = StubEmbeddingAdapter()
        store_with_emb = MemoryFoundationStore(
            db_pools,
            authz_service=authz,
            audit_service=audit,
            embedding_adapter=stub,
        )
        secret_text = "PRIVATE_BANK_PIN_918273"
        u_del = store_with_emb.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=user_id,
            content=f"Remember {secret_text}",
            is_sensitive=True,
        )
        assert u_del.embedding_sync_state == EmbeddingSyncState.INDEXED
        emb_before = store_with_emb.get_memory_embedding(
            tenant_id=tenant_id, memory_unit_id=u_del.memory_unit_id, identity=stub.identity
        )
        assert emb_before is not None

        # Phase 1 captures embedding_id in deletion_dependency_manifest (zero plaintext)
        req1 = store_with_emb.create_deletion_request(
            auth_ctx=ctx,
            target_memory_unit_ids=[u_del.memory_unit_id],
        )
        assert str(emb_before.embedding_id) in req1.deletion_dependency_manifest["embedding_ids"]
        assert secret_text not in str(req1.deletion_dependency_manifest)

        # Even while embedding row still exists during REQUESTED, Gate A tombstone blocks retrieval!
        gate = store_with_emb.authz_gate.filter_authorized_active_ids(
            auth_ctx=ctx,
            candidate_ids=[u_del.memory_unit_id],
            active_belief_only=False,
        )
        assert gate.authorized_ids == ()

        # Step-7 verification MUST fail if a residual memory_embeddings row still exists even after scrubbing!
        store_with_emb.advance_deletion_to_pending_propagation(
            tenant_id=tenant_id,
            deletion_request_id=req1.deletion_request_id,
        )
        with pytest.raises(MemoryDeletionError, match="memory_embeddings"):
            store_with_emb._verify_zero_retrievability(
                tenant_id=tenant_id,
                target_ids=[u_del.memory_unit_id],
                requested_by_user_id=user_id,
                requested_by_principal=format_ref("user", user_id),
                correlation_id=uuid4(),
            )

        # Reconciler prunes residual embeddings + ACLs -> COMPLETED!
        del_sum = store_with_emb.reconcile_pending_deletions(
            worker_id="del-stage2",
            ignore_backoff=True,
            tenant_id=tenant_id,
        )
        assert del_sum.completed >= 1
        req_done = store_with_emb.get_deletion_request(
            tenant_id=tenant_id,
            deletion_request_id=req1.deletion_request_id,
        )
        assert req_done is not None
        assert req_done.status == DeletionState.COMPLETED
        assert req_done.vector_done is True
        assert store_with_emb.list_memory_embeddings(
            tenant_id=tenant_id, memory_unit_id=u_del.memory_unit_id
        ) == []

        # 4. Stale-worker lease fence: if another worker steals an expired lease mid-embed,
        #    the fenced worker MUST abort without overwriting DB state.
        u_fence = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=user_id,
            content="Memory for lease fence verification",
        )

        def _steal_lease_mid_embed(_texts: Sequence[str]) -> None:
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_sync_outbox
                    SET claimed_by_worker_id = 'newer-worker-2',
                        locked_until = now() + interval '60 seconds'
                    WHERE tenant_id = %s
                      AND memory_unit_id = %s
                      AND op_type = 'UPSERT'
                    """,
                    (tenant_id, u_fence.memory_unit_id),
                )

        fenced_adapter = _HookedEmbeddingAdapter(on_embed_documents=_steal_lease_mid_embed)
        sum_fence = store.reconcile_pending_embeddings(
            embedding_adapter=fenced_adapter,
            worker_id="stale-worker-1",
            ignore_backoff=True,
            tenant_id=tenant_id,
        )
        assert sum_fence.skipped_stale_or_deleted == 1
        assert sum_fence.indexed == 0
        assert store.list_memory_embeddings(tenant_id=tenant_id, memory_unit_id=u_fence.memory_unit_id) == []
        u_fence_after = store.get_memory_unit(u_fence.memory_unit_id)
        assert u_fence_after is not None
        assert u_fence_after.embedding_sync_state == EmbeddingSyncState.PENDING
    finally:
        fga_client.close()
        _cleanup_tenant(db_pools, tenant_id)


def test_m6_3_stage2_optional_live_cohere_embedding_smoke() -> None:
    """Optional live smoke test for CohereEmbeddingAdapter (skipped unless COHERE_API_KEY is set)."""
    api_key = (os.getenv("ORBI_COHERE_API_KEY") or os.getenv("COHERE_API_KEY") or "").strip()
    if not api_key or os.getenv("ORBI_RUN_LIVE_EMBEDDING_TESTS", "").strip() != "1":
        pytest.skip("Live Cohere embedding smoke skipped (set COHERE_API_KEY and ORBI_RUN_LIVE_EMBEDDING_TESTS=1)")

    adapter = CohereEmbeddingAdapter(api_key=api_key, model="embed-english-v3.0")
    try:
        doc_vecs = adapter.embed_documents(["Orbi personal AI memory test document"])
        query_vec = adapter.embed_query("Orbi memory test")
        assert len(doc_vecs) == 1 and len(doc_vecs[0]) == 1024
        assert len(query_vec) == 1024
        assert _cosine(doc_vecs[0], query_vec) > 0.3
    finally:
        adapter.close()
