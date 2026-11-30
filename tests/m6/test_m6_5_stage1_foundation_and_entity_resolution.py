"""M6.5 Stage 1 tests: migration 0010, settings, sensitivity, trust-tier hierarchy/reinforcement, and EntityResolver."""

from __future__ import annotations

import socket
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod04_runtime.memory_context import MemoryContextAssembler, MemoryContextBudget, MemoryContextStatus
from orbi.modules.mod09_authz import AuthorizationService, OpenFGAClient, TupleKey, format_ref
from orbi.modules.mod10_memory import (
    BranchAuthzFilter,
    ClarificationCandidateStatus,
    ClarificationDecisionAction,
    ClarificationOperation,
    DeterministicQueryUnderstanding,
    EntityAttributeCategory,
    EntityResolutionOutcome,
    EntityResolver,
    GraphEntityAssertionInput,
    HybridMemoryRetriever,
    MemoryAuthContext,
    MemoryAuthorizationUnavailableError,
    MemoryCandidateInput,
    MemoryClarificationBindingError,
    MemoryFoundationStore,
    MemoryResolutionEngine,
    NoOpReranker,
    PgVectorBranch,
    PostgresFtsBranch,
    PostgresGraphBranch,
    ProvisionalEdgeMention,
    ProvisionalEntityMention,
    REDACTED_SECRET_PLACEHOLDER,
    ReciprocalRankFusion,
    ResolutionOutcome,
    SensitivityTier,
    StubEmbeddingAdapter,
    TemporalBranch,
    TrustTier,
    VisibilityScope,
    assess_memory_sensitivity,
    classify_attribute_category,
    prepare_bounded_extraction_snapshot,
    scrub_tier_a_secrets,
)
from orbi.modules.mod15_audit import AuditService

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def _alembic_config(settings: OrbiSettings) -> Config:
    cfg = Config(str(_REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("sqlalchemy.url", settings.sqlalchemy_database_url)
    return cfg


def _seed_tenant_users(
    db_pools: DatabasePools,
    *,
    slug_prefix: str,
    user_count: int = 2,
) -> tuple[UUID, list[UUID]]:
    tenant_id = uuid4()
    user_ids: list[UUID] = []
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Tenant {slug_prefix}"),
        )
        for idx in range(user_count):
            uid = uuid4()
            user_ids.append(uid)
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name)
                VALUES (%s, %s, %s)
                """,
                (uid, f"{slug_prefix}-u{idx}-{uid.hex[:8]}", f"User {idx}"),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                VALUES (%s, %s, %s)
                """,
                (tenant_id, uid, "OWNER" if idx == 0 else "MEMBER"),
            )
    return tenant_id, user_ids


def _seed_task_row(
    db_pools: DatabasePools,
    *,
    tenant_id: UUID,
    owner_user_id: UUID,
) -> tuple[UUID, UUID]:
    task_id = uuid4()
    execution_id = uuid4()
    trace_id = uuid4()
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tasks (
                task_id,
                tenant_id,
                owner_user_id,
                owner_principal,
                agent_id,
                thread_id,
                execution_id,
                trace_id,
                status,
                input_payload
            )
            VALUES (%s, %s, %s, %s, 'orbi_assistant', %s, %s, %s, 'COMPLETED', '{"goal": "test"}'::jsonb)
            """,
            (
                task_id,
                tenant_id,
                owner_user_id,
                f"user:{owner_user_id}",
                f"thread-{task_id}",
                execution_id,
                trace_id,
            ),
        )
    return task_id, execution_id


def _bootstrap_openfga_memory_stack(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
    *,
    tenant_id: UUID,
    user_ids: list[UUID],
) -> tuple[AuthorizationService, AuditService, MemoryFoundationStore, MemoryResolutionEngine, EntityResolver]:
    audit_service = AuditService(db_pools)
    fga_client = OpenFGAClient(
        m0_settings.openfga_api_url,
        timeout_seconds=m0_settings.openfga_timeout_seconds,
    )
    authz_service = AuthorizationService(
        db_pools,
        fga_client,
        store_name=f"orbi-m65s1-{tenant_id.hex[:10]}",
        audit_service=audit_service,
    )
    authz_service.bootstrap(actor="system:m65_stage1_test")

    tuples = [
        TupleKey(
            user=format_ref("user", uid),
            relation="admin" if idx == 0 else "member",
            object=format_ref("tenant", tenant_id),
        )
        for idx, uid in enumerate(user_ids)
    ]
    authz_service.register_entity_tuples(writes=tuples, actor="system:m65_stage1_test")

    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz_service,
        audit_service=audit_service,
        embedding_adapter=StubEmbeddingAdapter(),
    )
    engine = MemoryResolutionEngine(
        db_pools,
        store=store,
        authz_service=authz_service,
        audit_service=audit_service,
    )
    authz_filter = BranchAuthzFilter(db_pools, authz_service=authz_service)
    resolver = EntityResolver(db_pools, authz_filter=authz_filter)
    return authz_service, audit_service, store, engine, resolver


def _cleanup_memory_tenant(db_pools: DatabasePools, tenant_id: UUID) -> None:
    with db_pools.memory_connection() as conn:
        conn.execute("DELETE FROM orbi_memory.memory_extraction_jobs WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_embeddings WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tenant_id,))
        conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tenant_id,))


# ---------------------------------------------------------------------------
# 1. Migration 0010 upgrade / downgrade / re-upgrade & DB constraint checks
# ---------------------------------------------------------------------------


def test_m6_5_stage1_migration_0010_upgrade_downgrade_reupgrade_and_db_constraints(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Verify Alembic 0010 upgrade -> downgrade -> re-upgrade and DB-enforced privacy/TTL constraints."""
    cfg = _alembic_config(m0_settings)
    command.upgrade(cfg, "0010_memory_extraction")

    tenant_id, users = _seed_tenant_users(db_pools, slug_prefix="m65mig", user_count=1)
    user_id = users[0]
    task_id, execution_id = _seed_task_row(db_pools, tenant_id=tenant_id, owner_user_id=user_id)

    try:
        # 1. Verify memory_extraction_jobs constraints, terminal scrub CHECK, size CHECK, & immutable TTL trigger.
        job_id = uuid4()
        now_utc = datetime.now(timezone.utc)
        initial_expiry = now_utc + timedelta(hours=1)
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_extraction_jobs (
                    job_id, tenant_id, task_id, execution_id, owner_user_id, owner_principal,
                    status, turn_snapshot, snapshot_expires_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'PENDING', %s, %s)
                """,
                (
                    job_id,
                    tenant_id,
                    task_id,
                    execution_id,
                    user_id,
                    f"user:{user_id}",
                    "I prefer pour-over coffee.",
                    initial_expiry,
                ),
            )

        # Snapshot expiry beyond 24 hours from created_at MUST be rejected at DB layer.
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_extraction_jobs (
                        job_id, tenant_id, task_id, execution_id, owner_user_id, owner_principal,
                        status, turn_snapshot, snapshot_expires_at, created_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, 'PENDING', %s, %s, %s)
                    """,
                    (
                        uuid4(),
                        tenant_id,
                        task_id,
                        uuid4(),
                        user_id,
                        f"user:{user_id}",
                        "Snapshot with excessive TTL.",
                        now_utc + timedelta(hours=25),
                        now_utc,
                    ),
                )

        # Terminal-state CHECK: non-NULL turn_snapshot MUST fail on ALL terminal states incl. DEAD_LETTERED.
        for terminal_status in ("COMPLETED", "SKIPPED", "EXPIRED", "DEAD_LETTERED"):
            with pytest.raises(psycopg.errors.CheckViolation):
                with db_pools.memory_connection() as conn:
                    conn.execute(
                        """
                        UPDATE orbi_memory.memory_extraction_jobs
                        SET status = %s
                        WHERE job_id = %s
                        """,
                        (terminal_status, job_id),
                    )

        # Immutable TTL trigger: retries CANNOT extend snapshot_expires_at past original job creation TTL.
        with pytest.raises(psycopg.errors.RaiseException, match="snapshot_expires_at cannot be extended"):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_extraction_jobs
                    SET attempt_count = attempt_count + 1,
                        snapshot_expires_at = %s
                    WHERE job_id = %s
                    """,
                    (initial_expiry + timedelta(hours=2), job_id),
                )

        # Keeping snapshot_expires_at unchanged on retry MUST succeed.
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET attempt_count = attempt_count + 1,
                    snapshot_expires_at = %s
                WHERE job_id = %s
                """,
                (initial_expiry, job_id),
            )

        # Snapshot > 4000 chars MUST be rejected at DB layer.
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_memory.memory_extraction_jobs
                    SET turn_snapshot = %s
                    WHERE job_id = %s
                    """,
                    ("x" * 4001, job_id),
                )

        # Atomic DEAD_LETTERED transition WITH turn_snapshot = NULL MUST succeed.
        with db_pools.memory_connection() as conn:
            row = conn.execute(
                """
                UPDATE orbi_memory.memory_extraction_jobs
                SET status = 'DEAD_LETTERED',
                    turn_snapshot = NULL,
                    snapshot_scrubbed_at = now(),
                    last_error_code = 'MODEL_TIMEOUT',
                    completed_at = now()
                WHERE job_id = %s
                RETURNING status, turn_snapshot, snapshot_scrubbed_at
                """,
                (job_id,),
            ).fetchone()
            assert row is not None
            assert row["status"] == "DEAD_LETTERED"
            assert row["turn_snapshot"] is None
            assert row["snapshot_scrubbed_at"] is not None

        # 2. Verify MEMORY_EXTRACTION_REQUESTED outbox event type + unique partial index.
        with db_pools.app_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_app.task_lifecycle_outbox (
                    event_id, tenant_id, task_id, execution_id, event_type, status, payload
                )
                VALUES (%s, %s, %s, %s, 'MEMORY_EXTRACTION_REQUESTED', 'PENDING', '{"task_version": 1}'::jsonb)
                """,
                (uuid4(), tenant_id, task_id, execution_id),
            )
        with pytest.raises(psycopg.errors.UniqueViolation):
            with db_pools.app_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_app.task_lifecycle_outbox (
                        event_id, tenant_id, task_id, execution_id, event_type, status, payload
                    )
                    VALUES (%s, %s, %s, %s, 'MEMORY_EXTRACTION_REQUESTED', 'PENDING', '{"task_version": 1}'::jsonb)
                    """,
                    (uuid4(), tenant_id, task_id, execution_id),
                )

        # 3. Verify user_inferred accepted on both memory_units & memory_resolution_candidates.
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                    content, summary, content_hash, trust_tier
                )
                VALUES (%s, %s, %s, %s, 'Inferred fact', 'Inferred', 'h-inf', 'user_inferred')
                """,
                (uuid4(), tenant_id, user_id, f"user:{user_id}"),
            )
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_resolution_candidates (
                    candidate_id, tenant_id, created_by_user_id, owner_principal,
                    proposed_content, proposed_summary, original_source_provenance, original_trust_tier
                )
                VALUES (%s, %s, %s, %s, 'Candidate', 'Cand', 'post_turn', 'user_inferred')
                """,
                (uuid4(), tenant_id, user_id, f"user:{user_id}"),
            )

        # 4. Downgrade to 0009_hybrid_retrieval -> verify clean removal, then re-upgrade to 0010.
        command.downgrade(cfg, "0009_hybrid_retrieval")
        with db_pools.memory_connection() as conn:
            tbl = conn.execute(
                "SELECT to_regclass('orbi_memory.memory_extraction_jobs') AS reg"
            ).fetchone()
            assert tbl is not None and tbl["reg"] is None
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_units (
                        memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                        content, summary, content_hash, trust_tier
                    )
                    VALUES (%s, %s, %s, %s, 'Blocked after downgrade', 'Blocked', 'h-blk', 'user_inferred')
                    """,
                    (uuid4(), tenant_id, user_id, f"user:{user_id}"),
                )

        command.upgrade(cfg, "0010_memory_extraction")
        with db_pools.memory_connection() as conn:
            tbl_back = conn.execute(
                "SELECT to_regclass('orbi_memory.memory_extraction_jobs') AS reg"
            ).fetchone()
            assert tbl_back is not None and tbl_back["reg"] in (
                "memory_extraction_jobs",
                "orbi_memory.memory_extraction_jobs",
            )
    finally:
        command.upgrade(cfg, "head")
        _cleanup_memory_tenant(db_pools, tenant_id)
        with db_pools.app_connection() as conn:
            conn.execute(
                "DELETE FROM orbi_app.task_lifecycle_outbox WHERE tenant_id = %s",
                (tenant_id,),
            )


# ---------------------------------------------------------------------------
# 2. OrbiSettings M6.5 defaults & validation
# ---------------------------------------------------------------------------


def test_m6_5_stage1_settings_defaults_and_invariants() -> None:
    """Verify M6.5 settings defaults and strict safety rejections."""
    settings = OrbiSettings(_env_file=None, model_provider="stub", model_name="stub-v1")
    assert settings.memory_extraction_enabled is False
    assert settings.memory_extraction_mode == "model"
    assert settings.memory_extraction_sensitive_policy == "skip"
    assert settings.memory_extraction_auto_supersede is False
    assert settings.memory_extraction_max_input_chars == 4000
    assert settings.memory_extraction_max_snapshot_chars == 4000
    assert settings.memory_extraction_max_output_tokens == 1600
    assert settings.memory_extraction_timeout_seconds == 15.0
    assert settings.memory_extraction_max_candidates_per_turn == 5
    assert settings.memory_extraction_max_attempts == 3
    assert settings.memory_extraction_snapshot_ttl_seconds == 3600
    assert settings.memory_extraction_terminal_retention_days == 30

    with pytest.raises(ValidationError, match="memory_extraction_auto_supersede"):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            memory_tools_enabled=True,
            memory_extraction_auto_supersede=True,
        )

    with pytest.raises(ValidationError, match="requires memory_tools_enabled=True"):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            memory_tools_enabled=False,
            memory_extraction_enabled=True,
        )

    with pytest.raises(ValidationError):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            memory_extraction_sensitive_policy="quarantine",  # type: ignore[arg-type]
        )

    with pytest.raises(ValidationError):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            memory_extraction_max_snapshot_chars=5000,
        )

    with pytest.raises(ValidationError):
        OrbiSettings(
            _env_file=None,
            model_provider="stub",
            memory_extraction_snapshot_ttl_seconds=100000,
        )


# ---------------------------------------------------------------------------
# 3. Deterministic sensitivity classifier & Tier-A secret scrubber
# ---------------------------------------------------------------------------


def test_m6_5_stage1_sensitivity_tier_a_scrub_and_tier_b_skip_and_one_way_latch() -> None:
    """Verify Tier-A secrets, Tier-B sensitive data, one-way LLM latch, and bounded snapshots."""
    # Tier-A secrets blocked & redacted
    secret_msg = "My OpenAI key is sk-proj-abcdefghijklmnopqrstuvwxyz123456 and password is SuperSecret99!"
    scrubbed, matched = scrub_tier_a_secrets(secret_msg)
    assert "sk-proj-" not in scrubbed
    assert "SuperSecret99!" not in scrubbed
    assert REDACTED_SECRET_PLACEHOLDER in scrubbed
    assert len(matched) >= 2

    a_assess = assess_memory_sensitivity(secret_msg, llm_flagged_sensitive=False)
    assert a_assess.tier == SensitivityTier.TIER_A_SECRET
    assert a_assess.has_tier_a_secret is True
    assert a_assess.allow_auto_persist is False

    # Pure secret turn produces snapshot_text=None
    pure_prep = prepare_bounded_extraction_snapshot("api_key=sk-1234567890abcdefghijklmnop")
    assert pure_prep.snapshot_text is None
    assert pure_prep.skip_reason == "PURE_TIER_A_SECRET_TURN"

    # Tier-B sensitive info skipped even when LLM claims llm_flagged_sensitive=False
    for sensitive_text in (
        "I was diagnosed with type 2 diabetes and prescribed metformin 500 mg daily.",
        "My bank account number is 123456789012 and annual salary is 250000.",
        "Our home alarm code is 4829 and gate code is 1199.",
        "My passport number is Z9988776 and Aadhaar number is 1234-5678-9012.",
    ):
        b_assess = assess_memory_sensitivity(sensitive_text, llm_flagged_sensitive=False)
        assert b_assess.tier == SensitivityTier.TIER_B_SENSITIVE
        assert b_assess.is_tier_b_sensitive is True
        assert b_assess.allow_auto_persist is False

    # Normal fact allowed; one-way LLM escalation upgrades NORMAL -> TIER_B_SENSITIVE
    normal_text = "I prefer pour-over coffee in the morning and enjoy cycling."
    n_assess = assess_memory_sensitivity(normal_text, llm_flagged_sensitive=False)
    assert n_assess.tier == SensitivityTier.NORMAL
    assert n_assess.allow_auto_persist is True

    escalated = assess_memory_sensitivity(normal_text, llm_flagged_sensitive=True)
    assert escalated.tier == SensitivityTier.TIER_B_SENSITIVE
    assert escalated.allow_auto_persist is False
    assert escalated.llm_escalated is True

    # Bounded snapshot enforces max_chars <= 4000
    long_text = "word " * 1200
    prep = prepare_bounded_extraction_snapshot(long_text, max_chars=4000)
    assert prep.snapshot_text is not None
    assert len(prep.snapshot_text) <= 4000
    assert prep.truncated is True


# ---------------------------------------------------------------------------
# 4. Trust-tier hierarchy, compatibility, & non-mutating inferred reinforcement
# ---------------------------------------------------------------------------


def test_m6_5_stage1_trust_tier_hierarchy_compatibility_and_inferred_reinforcement(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Verify SYSTEM_VERIFIED > USER_EXPLICIT > USER_INFERRED > UNTRUSTED_EXTERNAL and safe reinforcement."""
    tenant_id, users = _seed_tenant_users(db_pools, slug_prefix="m65trust", user_count=1)
    alice_id = users[0]
    alice_ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=alice_id,
        actor_principal=format_ref("user", alice_id),
    )

    try:
        authz_service, _, store, engine, _ = _bootstrap_openfga_memory_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
        )

        # 1. USER_INFERRED creation works end-to-end and flows through HybridMemoryRetriever & MemoryContextAssembler.
        r_inferred_new = engine.resolve_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Alice prefers dark roast pour-over coffee.",
                summary="Prefers dark roast pour-over coffee",
                subject_entity_ids=("topic:coffee_preference",),
                source_provenance="post_turn_extraction:task:t1",
                trust_tier=TrustTier.USER_INFERRED,
                confidence=0.88,
                allow_auto_supersede=False,
            ),
        )
        assert r_inferred_new.outcome == ResolutionOutcome.CREATE
        assert r_inferred_new.memory_unit is not None
        assert r_inferred_new.memory_unit.trust_tier == TrustTier.USER_INFERRED

        # Sync embeddings and verify retrieval + MemoryContextAssembler compatibility with user_inferred.
        store.reconcile_pending_embeddings(tenant_id=tenant_id)
        authz_filter = BranchAuthzFilter(db_pools, authz_service=authz_service)
        retriever = HybridMemoryRetriever(
            query_understanding=DeterministicQueryUnderstanding(),
            fts_branch=PostgresFtsBranch(db_pools, authz_gate=authz_filter),
            vector_branch=PgVectorBranch(
                db_pools,
                authz_gate=authz_filter,
                embedding_adapter=StubEmbeddingAdapter(),
            ),
            graph_branch=PostgresGraphBranch(db_pools, store=store, authz_gate=authz_filter),
            temporal_branch=TemporalBranch(db_pools, authz_gate=authz_filter),
            fusion=ReciprocalRankFusion(),
            reranker=NoOpReranker(),
        )
        ret = retriever.retrieve(auth_ctx=alice_ctx, query="dark roast coffee", limit=5)
        assert any(
            item.memory_unit_id == r_inferred_new.memory_unit.memory_unit_id
            and item.trust_tier == TrustTier.USER_INFERRED
            for item in ret.items
        )

        assembler = MemoryContextAssembler(MemoryContextBudget())
        assembled = assembler.assemble_from_search_output(
            {
                "status": "OK",
                "degraded": False,
                "degraded_branches": [],
                "memories": [
                    {
                        "memory_unit_id": str(r_inferred_new.memory_unit.memory_unit_id),
                        "summary": r_inferred_new.memory_unit.summary,
                        "content": r_inferred_new.memory_unit.content,
                        "trust_tier": r_inferred_new.memory_unit.trust_tier.value,
                        "visibility_scope": r_inferred_new.memory_unit.visibility_scope.value,
                        "source_provenance": r_inferred_new.memory_unit.source_provenance,
                        "valid_from": r_inferred_new.memory_unit.valid_from.isoformat(),
                    }
                ],
            }
        )
        assert assembled.status == MemoryContextStatus.OK
        assert assembled.payload["memories"][0]["trust_tier"] == "user_inferred"

        # 2. USER_INFERRED trying to supersede/refine another USER_INFERRED MUST quarantine (auto_supersede=False).
        r_inf_conflict = engine.resolve_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Alice prefers light roast espresso.",
                summary="Prefers light roast espresso",
                subject_entity_ids=("topic:coffee_preference",),
                source_provenance="post_turn_extraction:task:t2",
                trust_tier=TrustTier.USER_INFERRED,
                confidence=0.92,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                allow_auto_supersede=False,
            ),
        )
        assert r_inf_conflict.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        assert r_inf_conflict.candidate is not None
        assert r_inf_conflict.candidate.original_trust_tier == TrustTier.USER_INFERRED
        assert "AUTO_SUPERSEDE_DISABLED" in r_inf_conflict.reason

        # 3. Create an explicit USER_EXPLICIT memory with specific confidence & metadata.
        t_start = datetime(2025, 1, 1, tzinfo=timezone.utc)
        r_explicit = engine.resolve_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Alice lives in Bengaluru.",
                summary="Lives in Bengaluru",
                subject_entity_ids=("person:alice_city",),
                source_provenance="user:explicit_remember",
                trust_tier=TrustTier.USER_EXPLICIT,
                confidence=0.9,
                valid_from=t_start,
                valid_to=None,
            ),
        )
        assert r_explicit.outcome == ResolutionOutcome.CREATE
        explicit_unit = r_explicit.memory_unit
        assert explicit_unit is not None

        # 3a. Semantically equivalent + temporally compatible USER_INFERRED -> REINFORCE without mutating
        #     content, summary, trust_tier, confidence, valid_from, valid_to, source_provenance, or graph!
        r_corroborate = engine.resolve_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="alice lives in bengaluru",
                summary="Inferred Bengaluru city",
                subject_entity_ids=("person:alice_city",),
                source_provenance="post_turn_extraction:task:t3",
                trust_tier=TrustTier.USER_INFERRED,
                confidence=0.75,
                valid_from=datetime(2026, 2, 1, tzinfo=timezone.utc),
                valid_to=None,
                allow_auto_supersede=False,
                graph_entities=(
                    GraphEntityAssertionInput(
                        entity_id="person:alice_city",
                        entity_type="person",
                        canonical_key="alice_city",
                        label="Should Not Overwrite Graph",
                    ),
                ),
            ),
        )
        assert r_corroborate.outcome == ResolutionOutcome.REINFORCE
        reinf = r_corroborate.memory_unit
        assert reinf is not None
        assert reinf.memory_unit_id == explicit_unit.memory_unit_id
        assert reinf.content == explicit_unit.content
        assert reinf.summary == explicit_unit.summary
        assert reinf.trust_tier == TrustTier.USER_EXPLICIT
        assert reinf.confidence == pytest.approx(explicit_unit.confidence)
        assert reinf.valid_from == explicit_unit.valid_from
        assert reinf.valid_to is None
        assert reinf.source_provenance == "user:explicit_remember"
        assert reinf.confirmation_count == explicit_unit.confirmation_count + 1
        assert "post_turn_extraction:task:t3" in reinf.corroborating_provenance

        # Verify lower-trust reinforcement did NOT mutate graph assertions on the higher-trust unit.
        with db_pools.memory_connection() as conn:
            graph_cnt = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s AND memory_unit_id = %s
                """,
                (tenant_id, explicit_unit.memory_unit_id),
            ).fetchone()
            assert graph_cnt is not None and graph_cnt["cnt"] == 0

        # 3b. Semantically equivalent BUT temporally INCOMPATIBLE (bounded end date vs open-ended) -> quarantine!
        r_temporal_mismatch = engine.resolve_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Alice lives in Bengaluru.",
                summary="Bounded Bengaluru stay",
                subject_entity_ids=("person:alice_city",),
                source_provenance="post_turn_extraction:task:t4",
                trust_tier=TrustTier.USER_INFERRED,
                confidence=0.85,
                valid_from=datetime(2022, 1, 1, tzinfo=timezone.utc),
                valid_to=datetime(2023, 12, 31, tzinfo=timezone.utc),
                allow_auto_supersede=False,
            ),
        )
        assert r_temporal_mismatch.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        assert r_temporal_mismatch.reason == "TEMPORAL_SCOPE_MISMATCH_QUARANTINE"

        # 3c. Non-equivalent USER_INFERRED trying to update USER_EXPLICIT -> TRUST_TIER_DOMINANCE_QUARANTINE!
        r_override_explicit = engine.resolve_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Alice lives in Hyderabad.",
                summary="Lives in Hyderabad",
                subject_entity_ids=("person:alice_city",),
                source_provenance="post_turn_extraction:task:t5",
                trust_tier=TrustTier.USER_INFERRED,
                confidence=0.95,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_SUCCESSION,
                allow_auto_supersede=False,
            ),
        )
        assert r_override_explicit.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        assert r_override_explicit.reason == "TRUST_TIER_DOMINANCE_QUARANTINE"

        # 4. Verify SYSTEM_VERIFIED > USER_EXPLICIT dominance.
        r_sys = engine.resolve_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Primary tenant timezone is Asia/Kolkata.",
                summary="Tenant timezone Asia/Kolkata",
                subject_entity_ids=("system:timezone",),
                source_provenance="system:verified_config",
                trust_tier=TrustTier.SYSTEM_VERIFIED,
                confidence=1.0,
            ),
        )
        assert r_sys.outcome == ResolutionOutcome.CREATE
        r_user_vs_sys = engine.resolve_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Primary tenant timezone is UTC.",
                summary="Tenant timezone UTC",
                subject_entity_ids=("system:timezone",),
                source_provenance="user:direct",
                trust_tier=TrustTier.USER_EXPLICIT,
                confidence=1.0,
                proposed_outcome=ResolutionOutcome.SUPERSEDE_CORRECTION,
            ),
        )
        assert r_user_vs_sys.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        assert r_user_vs_sys.reason == "TRUST_TIER_DOMINANCE_QUARANTINE"
    finally:
        _cleanup_memory_tenant(db_pools, tenant_id)


# ---------------------------------------------------------------------------
# 5. EntityResolver: all 4 required identity scenarios + privacy + disambiguation
# ---------------------------------------------------------------------------


def test_m6_5_stage1_entity_resolver_attribute_taxonomy_and_llm_boundary() -> None:
    """Verify 3-tier attribute taxonomy and strict rejection of LLM-supplied canonical entity_ids."""
    assert classify_attribute_category("surname") == EntityAttributeCategory.STABLE_IDENTITY
    assert classify_attribute_category("email") == EntityAttributeCategory.STABLE_IDENTITY
    assert classify_attribute_category("employer") == EntityAttributeCategory.TIME_VARYING
    assert classify_attribute_category("organization") == EntityAttributeCategory.TIME_VARYING
    assert classify_attribute_category("role") == EntityAttributeCategory.TIME_VARYING
    assert classify_attribute_category("location") == EntityAttributeCategory.TIME_VARYING
    assert classify_attribute_category("relationship") == EntityAttributeCategory.CONTEXTUAL
    assert classify_attribute_category("project") == EntityAttributeCategory.CONTEXTUAL

    with pytest.raises(ValueError, match="must not contain canonical"):
        ProvisionalEntityMention(
            mention_ref="m1",
            entity_type="person",
            surface_name="Priya Sharma",
            attributes={"entity_id": "person:priya_sharma"},
        )


def test_m6_5_stage1_entity_resolver_priya_scenarios_privacy_and_disambiguation(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Test all 4 required EntityResolver scenarios, cross-user privacy, fail-closed authz, and disambiguation."""
    tenant_id, users = _seed_tenant_users(db_pools, slug_prefix="m65ent", user_count=2)
    alice_id, bob_id = users[0], users[1]
    alice_ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=alice_id,
        actor_principal=format_ref("user", alice_id),
    )
    bob_ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=bob_id,
        actor_principal=format_ref("user", bob_id),
    )

    try:
        authz_service, audit_service, store, engine, resolver = _bootstrap_openfga_memory_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
        )

        # Seed Alice's two distinct Priyas + Bob's private Priya (must stay invisible to Alice!).
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=alice_id,
            content="Priya Sharma is my colleague at ABC Technologies.",
            summary="Priya Sharma works at ABC Technologies",
            subject_entity_ids=("person:priya_sharma",),
            source_provenance="user:seed",
            trust_tier=TrustTier.USER_EXPLICIT,
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:priya_sharma",
                    entity_type="person",
                    canonical_key="priya_sharma",
                    label="Priya Sharma",
                    attributes={
                        "surname": "Sharma",
                        "organization": "ABC Technologies",
                        "relationship": "colleague",
                        "dob": "1991-04-15",
                    },
                ),
            ),
        )
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=alice_id,
            content="My college friend Priya works at XYZ Solutions.",
            summary="College friend Priya at XYZ Solutions",
            subject_entity_ids=("person:priya_college",),
            source_provenance="user:seed",
            trust_tier=TrustTier.USER_EXPLICIT,
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:priya_college",
                    entity_type="person",
                    canonical_key="priya_college",
                    label="Priya",
                    attributes={
                        "organization": "XYZ Solutions",
                        "relationship": "college_friend",
                    },
                ),
            ),
        )
        # Bob's private Priya — MUST NEVER appear in Alice's entity resolution or clarification options!
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=bob_id,
            content="Priya is Bob's private dentist at Care Dental.",
            summary="Bob's private dentist Priya",
            subject_entity_ids=("person:priya_bob_private",),
            source_provenance="user:seed_bob",
            trust_tier=TrustTier.USER_EXPLICIT,
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:priya_bob_private",
                    entity_type="person",
                    canonical_key="priya_bob_private",
                    label="Priya",
                    attributes={
                        "organization": "Care Dental",
                        "relationship": "dentist",
                    },
                ),
            ),
        )

        # ------------------------------------------------------------------
        # Scenario 1: Same Priya changing from ABC Technologies to XYZ Solutions
        # ------------------------------------------------------------------
        res_job_change = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya Sharma",
                    attributes={"organization": "XYZ Solutions"},
                    previous_attributes={"organization": "ABC Technologies"},
                    context_snippet="Priya Sharma left ABC Technologies and joined XYZ Solutions last week.",
                    temporal_transition_cue=True,
                ),
            ),
        )
        assert not res_job_change.has_ambiguous
        m_change = res_job_change.mentions[0]
        assert m_change.outcome == EntityResolutionOutcome.REUSE_EXISTING
        assert m_change.resolved_entity_id == "person:priya_sharma"
        assert m_change.temporal_transition_detected is True

        # Employer mismatch WITHOUT transition cue on Priya Sharma -> AMBIGUOUS_NEEDS_CLARIFICATION!
        res_no_cue = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya Sharma",
                    attributes={"organization": "XYZ Solutions"},
                    context_snippet="Priya Sharma from XYZ Solutions sent an invite.",
                ),
            ),
        )
        assert res_no_cue.has_ambiguous
        assert res_no_cue.mentions[0].outcome == EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION
        assert res_no_cue.mentions[0].resolved_entity_id is None
        assert [o.entity_id for o in res_no_cue.mentions[0].candidate_options] == ["person:priya_sharma"]

        # ------------------------------------------------------------------
        # Scenario 2: Two different Priyas working at different organizations
        # ------------------------------------------------------------------
        res_work_priya = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya Sharma",
                    attributes={"organization": "ABC Technologies"},
                    context_snippet="Priya Sharma from ABC Technologies reviewed the architecture doc.",
                ),
            ),
        )
        assert res_work_priya.mentions[0].outcome == EntityResolutionOutcome.REUSE_EXISTING
        assert res_work_priya.mentions[0].resolved_entity_id == "person:priya_sharma"

        res_college_priya = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya",
                    attributes={"organization": "XYZ Solutions", "relationship": "college_friend"},
                    context_snippet="My college friend Priya at XYZ Solutions loves badminton.",
                ),
            ),
        )
        assert res_college_priya.mentions[0].outcome == EntityResolutionOutcome.REUSE_EXISTING
        assert res_college_priya.mentions[0].resolved_entity_id == "person:priya_college"

        # Employer mismatch alone on bare first name ("Priya from Delta Labs") MUST NOT silently split or merge!
        res_emp_mismatch_only = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya",
                    attributes={"organization": "Delta Labs"},
                    context_snippet="Priya from Delta Labs joined the call.",
                ),
            ),
        )
        assert res_emp_mismatch_only.has_ambiguous
        assert res_emp_mismatch_only.mentions[0].outcome == EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION
        opt_ids_emp = {o.entity_id for o in res_emp_mismatch_only.mentions[0].candidate_options}
        assert opt_ids_emp == {"person:priya_sharma", "person:priya_college"}
        assert "person:priya_bob_private" not in opt_ids_emp

        # ------------------------------------------------------------------
        # Scenario 3: Same full name but conflicting identity evidence
        # ------------------------------------------------------------------
        res_same_name_conflict_dob = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya Sharma",
                    attributes={"dob": "1996-09-20", "organization": "ABC Technologies"},
                    context_snippet="Priya Sharma was born on 1996-09-20.",
                ),
            ),
        )
        assert res_same_name_conflict_dob.has_ambiguous
        assert res_same_name_conflict_dob.mentions[0].outcome == EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION
        assert res_same_name_conflict_dob.mentions[0].reason == "FULL_NAME_CONFLICTING_STABLE_IDENTITY"

        res_same_name_conflict_ctx = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya Sharma",
                    attributes={"relationship": "college_friend"},
                    context_snippet="My college friend Priya Sharma visited Bengaluru.",
                ),
            ),
        )
        assert res_same_name_conflict_ctx.has_ambiguous
        assert res_same_name_conflict_ctx.mentions[0].outcome == EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION
        assert res_same_name_conflict_ctx.mentions[0].reason == "FULL_NAME_CONFLICTING_CONTEXTUAL_IDENTITY"

        # ------------------------------------------------------------------
        # Scenario 4: Ambiguous first-name-only references (and cross-user privacy)
        # ------------------------------------------------------------------
        ambiguous_mention = ProvisionalEntityMention(
            mention_ref="m1",
            entity_type="person",
            surface_name="Priya",
            context_snippet="Priya recommended a great physiotherapist in Indiranagar.",
        )
        res_bare = resolver.resolve_mentions(auth_ctx=alice_ctx, mentions=(ambiguous_mention,))
        assert res_bare.has_ambiguous
        m_bare = res_bare.mentions[0]
        assert m_bare.outcome == EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION
        assert m_bare.resolved_entity_id is None
        bare_option_ids = {o.entity_id for o in m_bare.candidate_options}
        assert bare_option_ids == {"person:priya_sharma", "person:priya_college"}
        assert "person:priya_bob_private" not in bare_option_ids

        # Generic relationship ("friend") on bare first name MUST NOT merge either.
        res_generic_rel = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya",
                    attributes={"relationship": "friend"},
                    context_snippet="My friend Priya called me.",
                ),
            ),
        )
        assert res_generic_rel.has_ambiguous
        assert res_generic_rel.mentions[0].outcome == EntityResolutionOutcome.AMBIGUOUS_NEEDS_CLARIFICATION

        # Even when ONLY ONE existing Priya exists (Bob only sees his own single Priya),
        # bare first name alone MUST NOT silently merge!
        res_bob_single_bare = resolver.resolve_mentions(
            auth_ctx=bob_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya",
                    context_snippet="Priya called about dinner.",
                ),
            ),
        )
        assert res_bob_single_bare.has_ambiguous
        assert [o.entity_id for o in res_bob_single_bare.mentions[0].candidate_options] == [
            "person:priya_bob_private"
        ]

        # Completely distinct novel person ("Arjun Menon") -> CREATE_NEW cleanly.
        res_novel = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Arjun Menon",
                    attributes={"organization": "Orbit Labs"},
                    context_snippet="Arjun Menon from Orbit Labs is leading the security review.",
                ),
            ),
        )
        assert not res_novel.has_ambiguous
        assert res_novel.mentions[0].outcome == EntityResolutionOutcome.CREATE_NEW
        assert res_novel.mentions[0].resolved_entity_id == "person:arjun_menon"

        # ------------------------------------------------------------------
        # Fail-closed OpenFGA verification
        # ------------------------------------------------------------------
        dead_fga = OpenFGAClient(_unused_localhost_url(), timeout_seconds=0.5)
        dead_authz = AuthorizationService(
            db_pools,
            dead_fga,
            store_name=f"orbi-dead-{tenant_id.hex[:8]}",
            audit_service=audit_service,
        )
        dead_resolver = EntityResolver(
            db_pools,
            authz_filter=BranchAuthzFilter(db_pools, authz_service=dead_authz),
        )
        with pytest.raises(MemoryAuthorizationUnavailableError):
            dead_resolver.resolve_mentions(auth_ctx=alice_ctx, mentions=(ambiguous_mention,))

        # ------------------------------------------------------------------
        # End-to-end DISAMBIGUATE_ENTITY quarantine & bound clarification commit
        # ------------------------------------------------------------------
        quarantine_res = engine.quarantine_ambiguous_entity_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Priya recommended a great physiotherapist in Indiranagar.",
                summary="Priya recommended a physiotherapist",
                source_provenance="post_turn_extraction:task:t_ambig",
                trust_tier=TrustTier.USER_INFERRED,
                confidence=0.85,
                allow_auto_supersede=False,
            ),
            provisional_mentions=(ambiguous_mention,),
            ambiguous_mentions=res_bare.ambiguous_mentions,
            resolved_entity_map=res_bare.resolved_entity_map,
            provisional_edges=(
                ProvisionalEdgeMention(
                    from_mention_ref="m1",
                    predicate="recommended",
                    to_mention_ref="m1",
                ),
            ),
        )
        assert quarantine_res.outcome == ResolutionOutcome.NEEDS_CLARIFICATION
        assert quarantine_res.candidate is not None
        cand_id = quarantine_res.candidate.candidate_id
        assert quarantine_res.candidate.status == ClarificationCandidateStatus.PENDING_CLARIFICATION
        assert quarantine_res.candidate.proposed_metadata["operation"] == ClarificationOperation.DISAMBIGUATE_ENTITY.value

        # Bob (wrong user) cannot resolve Alice's clarification candidate.
        with pytest.raises(MemoryClarificationBindingError):
            engine.submit_clarification_decision(
                auth_ctx=bob_ctx,
                candidate_id=cand_id,
                action=ClarificationDecisionAction.RESOLVE_ENTITY_EXISTING,
                entity_bindings={"m1": "person:priya_college"},
            )

        # Out-of-bounds entity_id (e.g. Bob's private entity) MUST be rejected!
        with pytest.raises(MemoryClarificationBindingError):
            engine.submit_clarification_decision(
                auth_ctx=alice_ctx,
                candidate_id=cand_id,
                action=ClarificationDecisionAction.RESOLVE_ENTITY_EXISTING,
                entity_bindings={"m1": "person:priya_bob_private"},
            )

        # Alice explicitly binds m1 -> person:priya_college -> commits cleanly!
        decided = engine.submit_clarification_decision(
            auth_ctx=alice_ctx,
            candidate_id=cand_id,
            action=ClarificationDecisionAction.RESOLVE_ENTITY_EXISTING,
            entity_bindings={"m1": "person:priya_college"},
        )
        assert decided.candidate.status == ClarificationCandidateStatus.RESOLVED_COMMITTED
        assert decided.memory_unit is not None
        assert "person:priya_college" in decided.memory_unit.subject_entity_ids
        assert decided.memory_unit.trust_tier == TrustTier.USER_EXPLICIT

        # Also verify RESOLVE_ENTITY_NEW creates a fresh separate entity without touching existing Priyas.
        quarantine_new = engine.quarantine_ambiguous_entity_candidate(
            auth_ctx=alice_ctx,
            candidate=MemoryCandidateInput(
                content="Priya is our new neighbor in apartment 4B.",
                summary="Priya is a new neighbor",
                source_provenance="post_turn_extraction:task:t_ambig_new",
                trust_tier=TrustTier.USER_INFERRED,
                confidence=0.85,
                allow_auto_supersede=False,
            ),
            provisional_mentions=(ambiguous_mention,),
            ambiguous_mentions=res_bare.ambiguous_mentions,
            resolved_entity_map=res_bare.resolved_entity_map,
        )
        assert quarantine_new.candidate is not None
        decided_new = engine.submit_clarification_decision(
            auth_ctx=alice_ctx,
            candidate_id=quarantine_new.candidate.candidate_id,
            action=ClarificationDecisionAction.RESOLVE_ENTITY_NEW,
        )
        assert decided_new.memory_unit is not None
        new_eids = set(decided_new.memory_unit.subject_entity_ids)
        assert len(new_eids) == 1
        assert "person:priya_sharma" not in new_eids
        assert "person:priya_college" not in new_eids
    finally:
        _cleanup_memory_tenant(db_pools, tenant_id)


def test_m6_5_stage1_entity_resolver_distinct_stable_surname_creates_new(
    m0_settings: OrbiSettings,
    db_pools: DatabasePools,
) -> None:
    """Verify distinct stable surname against all existing Priyas cleanly allocates a new entity."""
    tenant_id, users = _seed_tenant_users(db_pools, slug_prefix="m65sur", user_count=1)
    alice_id = users[0]
    alice_ctx = MemoryAuthContext(
        tenant_id=tenant_id,
        actor_user_id=alice_id,
        actor_principal=format_ref("user", alice_id),
    )

    try:
        _, _, store, _, resolver = _bootstrap_openfga_memory_stack(
            m0_settings,
            db_pools,
            tenant_id=tenant_id,
            user_ids=users,
        )
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=alice_id,
            content="Priya Sharma works at ABC Technologies.",
            summary="Priya Sharma at ABC",
            subject_entity_ids=("person:priya_sharma",),
            source_provenance="user:seed",
            trust_tier=TrustTier.USER_EXPLICIT,
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:priya_sharma",
                    entity_type="person",
                    canonical_key="priya_sharma",
                    label="Priya Sharma",
                    attributes={"surname": "Sharma", "organization": "ABC Technologies"},
                ),
            ),
        )
        store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=alice_id,
            content="Priya Verma works at XYZ Solutions.",
            summary="Priya Verma at XYZ",
            subject_entity_ids=("person:priya_verma",),
            source_provenance="user:seed",
            trust_tier=TrustTier.USER_EXPLICIT,
            graph_entities=(
                GraphEntityAssertionInput(
                    entity_id="person:priya_verma",
                    entity_type="person",
                    canonical_key="priya_verma",
                    label="Priya Verma",
                    attributes={"surname": "Verma", "organization": "XYZ Solutions"},
                ),
            ),
        )

        res = resolver.resolve_mentions(
            auth_ctx=alice_ctx,
            mentions=(
                ProvisionalEntityMention(
                    mention_ref="m1",
                    entity_type="person",
                    surface_name="Priya Nair",
                    attributes={"organization": "Delta Labs"},
                    context_snippet="Priya Nair from Delta Labs presented the demo.",
                ),
            ),
        )
        assert not res.has_ambiguous
        assert res.mentions[0].outcome == EntityResolutionOutcome.CREATE_NEW
        assert res.mentions[0].resolved_entity_id == "person:priya_nair"
        assert res.mentions[0].reason == "STABLE_IDENTITY_DISTINCT_FROM_ALL_CANDIDATES"
    finally:
        _cleanup_memory_tenant(db_pools, tenant_id)
