"""M6.1 tests: orbi_memory schema, tenant consistency, OpenFGA memory authz, graph provenance, and tombstones."""

from __future__ import annotations

import socket
import threading
from uuid import UUID, uuid4

import psycopg
import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    OpenFGAClientError,
    OpenFGAUnavailableError,
    TupleKey,
    format_ref,
)
from orbi.modules.mod10_memory import (
    ApprovedSharingRule,
    DeletionState,
    GraphEdgeInput,
    GraphEntityAssertionInput,
    MemoryAuthContext,
    MemoryAuthorizationError,
    MemoryAuthorizationUnavailableError,
    MemoryFoundationStore,
    MemorySharingConfirmationRequiredError,
    MemoryTenantMismatchError,
    MemoryVisibilityPolicy,
    SyncState,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod15_audit import AuditService


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def _seed_tenant_and_users(
    db_pools: DatabasePools,
    *,
    slug_prefix: str,
    users: list[tuple[UUID, str, str]],
) -> UUID:
    """Create a tenant, users, and tenant_memberships rows in orbi_app."""
    tenant_id = uuid4()
    with db_pools.app_connection() as conn:
        conn.execute(
            """
            INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
            VALUES (%s, %s, %s, 'HOUSEHOLD')
            """,
            (tenant_id, f"{slug_prefix}-{tenant_id.hex[:8]}", f"Household {slug_prefix}"),
        )
        for uid, handle, role in users:
            conn.execute(
                """
                INSERT INTO orbi_app.users (user_id, handle, display_name)
                VALUES (%s, %s, %s)
                """,
                (uid, f"{handle}-{uid.hex[:8]}", handle),
            )
            conn.execute(
                """
                INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
                VALUES (%s, %s, %s)
                """,
                (tenant_id, uid, role),
            )
    return tenant_id


def _cleanup_tenants(db_pools: DatabasePools, tenant_ids: list[UUID], user_ids: list[UUID]) -> None:
    """Clean up orbi_memory test rows without violating append-only MOD-15 audit FKs."""
    del user_ids
    with db_pools.memory_connection() as conn:
        for tid in tenant_ids:
            conn.execute("DELETE FROM orbi_memory.memory_edge_sources WHERE tenant_id = %s", (tid,))
            conn.execute("DELETE FROM orbi_memory.memory_edges WHERE tenant_id = %s", (tid,))
            conn.execute("DELETE FROM orbi_memory.memory_entity_assertions WHERE tenant_id = %s", (tid,))
            conn.execute("DELETE FROM orbi_memory.memory_entities WHERE tenant_id = %s", (tid,))
            conn.execute("DELETE FROM orbi_memory.memory_sync_outbox WHERE tenant_id = %s", (tid,))
            conn.execute("DELETE FROM orbi_memory.memory_sync_processed_events WHERE tenant_id = %s", (tid,))
            conn.execute("DELETE FROM orbi_memory.memory_deletion_requests WHERE tenant_id = %s", (tid,))
            conn.execute("DELETE FROM orbi_memory.memory_resolution_candidates WHERE tenant_id = %s", (tid,))
            conn.execute("DELETE FROM orbi_memory.memory_units WHERE tenant_id = %s", (tid,))


def _make_store(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    *,
    store_name: str,
    policy: MemoryVisibilityPolicy | None = None,
    base_url: str | None = None,
    timeout_seconds: float | None = None,
) -> tuple[OpenFGAClient, AuthorizationService, AuditService, MemoryFoundationStore]:
    audit = AuditService(db_pools)
    client = OpenFGAClient(
        base_url or m0_settings.openfga_api_url,
        timeout_seconds=timeout_seconds or m0_settings.openfga_timeout_seconds,
    )
    authz = AuthorizationService(
        db_pools,
        client,
        store_name=store_name,
        audit_service=audit,
    )
    store = MemoryFoundationStore(
        db_pools,
        authz_service=authz,
        audit_service=audit,
        visibility_policy=policy,
    )
    return client, authz, audit, store


def test_m6_1_schema_pool_and_tenant_consistency_constraints(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify orbi_memory schema, memory_pool isolation, and DB-layer tenant & sharing constraints."""
    with db_pools.memory_connection() as conn:
        row = conn.execute(
            "SELECT current_schema() AS schema_name, current_setting('search_path') AS search_path"
        ).fetchone()
        assert row is not None
        assert row["schema_name"] == "orbi_memory"
        assert "orbi_memory" in row["search_path"]

        tables = conn.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'orbi_memory' AND table_type = 'BASE TABLE'
            ORDER BY table_name
            """
        ).fetchall()
        assert {
            "memory_deletion_requests",
            "memory_edge_sources",
            "memory_edges",
            "memory_entities",
            "memory_entity_assertions",
            "memory_resolution_candidates",
            "memory_sync_outbox",
            "memory_sync_processed_events",
            "memory_units",
        }.issubset({t["table_name"] for t in tables})

    user_a = uuid4()
    user_b = uuid4()
    tenant_1 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-t1",
        users=[(user_a, "alice", "OWNER")],
    )
    tenant_2 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-t2",
        users=[(user_b, "bob", "OWNER")],
    )
    store_name = f"m6-tenant-{uuid4().hex[:8]}"
    client, authz, _, store = _make_store(db_pools, m0_settings, store_name=store_name)

    try:
        authz.bootstrap(actor="pytest:m6")
        authz.update_policy_tuples(
            writes=[
                TupleKey(user=format_ref("user", user_a), relation="admin", object=format_ref("tenant", tenant_1)),
                TupleKey(user=format_ref("user", user_b), relation="admin", object=format_ref("tenant", tenant_2)),
            ]
        )

        # 1. Service rejects contributor from a different tenant before write
        with pytest.raises(MemoryTenantMismatchError):
            store.create_memory_unit(
                tenant_id=tenant_1,
                created_by_user_id=user_b,
                content="Cross-tenant write must fail",
            )

        # 2. DB composite FK rejects created_by_user_id outside tenant_memberships
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_units (
                        memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                        content, content_hash, trust_tier
                    )
                    VALUES (%s, %s, %s, %s, 'bad', 'hash', 'user_explicit')
                    """,
                    (uuid4(), tenant_1, user_b, format_ref("user", user_b)),
                )

        # 3. DB CHECK rejects SHARED_TENANT without sharing_basis
        with pytest.raises(psycopg.errors.CheckViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_units (
                        memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                        visibility_scope, sharing_basis, content, content_hash, trust_tier
                    )
                    VALUES (%s, %s, %s, %s, 'shared_tenant', NULL, 'bad', 'hash', 'user_explicit')
                    """,
                    (uuid4(), tenant_1, user_a, format_ref("user", user_a)),
                )

        # 4. DB composite FKs forbid cross-tenant graph assertions and edge sources
        mem_t1 = store.create_memory_unit(
            tenant_id=tenant_1,
            created_by_user_id=user_a,
            content="Tenant 1 entity anchor",
            graph_entities=[
                GraphEntityAssertionInput(
                    entity_id=format_ref("user", user_a),
                    entity_type="user",
                    canonical_key="alice",
                    label="Alice",
                )
            ],
        )
        mem_t2 = store.create_memory_unit(
            tenant_id=tenant_2,
            created_by_user_id=user_b,
            content="Tenant 2 entity anchor",
            graph_entities=[
                GraphEntityAssertionInput(
                    entity_id=format_ref("user", user_b),
                    entity_type="user",
                    canonical_key="bob",
                    label="Bob",
                )
            ],
        )

        # Cannot reference tenant_1's entity with tenant_2's memory_unit_id
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_entity_assertions (
                        assertion_id, tenant_id, entity_id, memory_unit_id, label
                    )
                    VALUES (%s, %s, %s, %s, 'Cross-tenant leak')
                    """,
                    (uuid4(), tenant_1, format_ref("user", user_a), mem_t2.memory_unit_id),
                )

        # Cannot create an edge in tenant_1 pointing to tenant_2's entity
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            with db_pools.memory_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_edges (
                        edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                    )
                    VALUES (%s, %s, %s, 'knows', %s)
                    """,
                    (uuid4(), tenant_1, format_ref("user", user_a), format_ref("user", user_b)),
                )

        # Cannot attach tenant_2's memory_unit_id as edge_source on a tenant_1 edge
        with db_pools.memory_connection() as conn:
            edge_id = uuid4()
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_edges (
                    edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                )
                VALUES (%s, %s, %s, 'self_ref', %s)
                """,
                (edge_id, tenant_1, format_ref("user", user_a), format_ref("user", user_a)),
            )
            with pytest.raises(psycopg.errors.ForeignKeyViolation):
                conn.execute(
                    """
                    INSERT INTO orbi_memory.memory_edge_sources (
                        tenant_id, edge_id, memory_unit_id
                    )
                    VALUES (%s, %s, %s)
                    """,
                    (tenant_1, edge_id, mem_t2.memory_unit_id),
                )

        assert store.get_memory_unit(mem_t1.memory_unit_id) is not None
    finally:
        client.close()
        _cleanup_tenants(db_pools, [tenant_1, tenant_2], [user_a, user_b])


def test_deterministic_visibility_policy_and_sharing_authorization(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify PRIVATE_USER default, sensitive non-auto-share, MOD-09 share authz, and sharing_basis non-authority."""
    user_a = uuid4()
    user_b = uuid4()
    tenant_id = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-policy",
        users=[(user_a, "alice", "OWNER"), (user_b, "bob", "MEMBER")],
    )

    policy = MemoryVisibilityPolicy(
        approved_rules=[
            ApprovedSharingRule(
                rule_id="hh_groceries",
                tenant_id=tenant_id,
                allowed_categories=frozenset({"household_groceries", "household_schedule"}),
                description="Share routine household grocery items",
            )
        ]
    )

    store_name = f"m6-policy-{uuid4().hex[:8]}"
    client, authz, _, store = _make_store(
        db_pools, m0_settings, store_name=store_name, policy=policy
    )

    try:
        authz.bootstrap(actor="pytest:m6")
        authz.update_policy_tuples(
            writes=[
                TupleKey(user=format_ref("user", user_a), relation="admin", object=format_ref("tenant", tenant_id)),
                TupleKey(user=format_ref("user", user_b), relation="member", object=format_ref("tenant", tenant_id)),
            ]
        )

        # 1. Default visibility is PRIVATE_USER
        priv = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=user_a,
            content="Alice prefers dark roast coffee",
        )
        assert priv.visibility_scope == VisibilityScope.PRIVATE_USER
        assert priv.sharing_basis is None

        # 2. Proposing SHARED_TENANT without confirmation or approved rule is rejected (needs MOD-03 confirmation)
        with pytest.raises(MemorySharingConfirmationRequiredError):
            store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=user_a,
                content="We need milk and eggs",
                proposed_visibility=VisibilityScope.SHARED_TENANT,
            )

        # 3. Approved narrow rule authorizes SHARED_TENANT for non-sensitive matching category
        shared_by_rule = store.create_memory_unit(
            tenant_id=tenant_id,
            created_by_user_id=user_a,
            content="We need oat milk on Saturday",
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            approved_sharing_rule_id="hh_groceries",
            category="household_groceries",
            is_sensitive=False,
        )
        assert shared_by_rule.visibility_scope == VisibilityScope.SHARED_TENANT
        assert shared_by_rule.sharing_basis == "GOVERNED_RULE:hh_groceries"

        # 4. Sensitive memory is NEVER automatically shared even with matching approved rule
        with pytest.raises(MemorySharingConfirmationRequiredError):
            store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=user_a,
                content="Prescription refill reminder for Alice",
                proposed_visibility=VisibilityScope.SHARED_TENANT,
                approved_sharing_rule_id="hh_groceries",
                category="household_groceries",
                is_sensitive=True,
            )

        # 5. DB row with sharing_basis='EXPLICIT_USER_ACTION' WITHOUT OpenFGA shared_tenant tuple
        #    MUST NOT grant read access to User B (sharing_basis is metadata, NOT authorization).
        spoofed_id = uuid4()
        with db_pools.memory_connection() as conn:
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_units (
                    memory_unit_id, tenant_id, created_by_user_id, owner_principal,
                    visibility_scope, sharing_basis, content, summary, content_hash, trust_tier
                )
                VALUES (%s, %s, %s, %s, 'shared_tenant', 'EXPLICIT_USER_ACTION',
                        'Spoofed DB-only shared row', 'Spoofed', 'spoofhash', 'user_explicit')
                """,
                (spoofed_id, tenant_id, user_a, format_ref("user", user_a)),
            )
        # Register ONLY owner + tenant tuples (intentionally NO shared_tenant tuple)
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=format_ref("user", user_a), relation="owner_principal", object=format_ref("memory_unit", spoofed_id)),
                TupleKey(user=format_ref("tenant", tenant_id), relation="tenant", object=format_ref("memory_unit", spoofed_id)),
            ]
        )

        bob_ctx = MemoryAuthContext(
            tenant_id=tenant_id,
            actor_user_id=user_b,
            actor_principal=format_ref("user", user_b),
        )
        gate_res = store.authz_gate.filter_authorized_active_ids(
            auth_ctx=bob_ctx,
            candidate_ids=[shared_by_rule.memory_unit_id, spoofed_id],
        )
        assert gate_res.failed_closed is False
        assert gate_res.authorized_ids == (shared_by_rule.memory_unit_id,)
        assert gate_res.denied_authz_ids == (spoofed_id,)

        # 6. Contributor lacking OpenFGA tenant membership is denied SHARED_TENANT creation
        authz.update_policy_tuples(
            deletes=[
                TupleKey(user=format_ref("user", user_b), relation="member", object=format_ref("tenant", tenant_id)),
            ]
        )
        with pytest.raises(MemoryAuthorizationError):
            store.create_memory_unit(
                tenant_id=tenant_id,
                created_by_user_id=user_b,
                content="Unauthorized share attempt",
                proposed_visibility=VisibilityScope.SHARED_TENANT,
                explicit_user_confirmation=True,
            )
    finally:
        client.close()
        _cleanup_tenants(db_pools, [tenant_id], [user_a, user_b])


def test_household_private_vs_shared_admin_isolation_and_fail_closed_authz(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify cross-user isolation (even vs household admin), shared access, and OpenFGA fail-closed."""
    user_a = uuid4()  # regular household member who owns private & shared memories
    user_b = uuid4()  # household admin
    user_d = uuid4()  # another non-admin household member
    outsider_c = uuid4()  # different tenant

    hh_1 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-hh1",
        users=[
            (user_a, "user_a", "MEMBER"),
            (user_b, "user_b_admin", "OWNER"),
            (user_d, "user_d_member", "MEMBER"),
        ],
    )
    hh_2 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-hh2",
        users=[(outsider_c, "outsider_c", "OWNER")],
    )

    store_name = f"m6-hh-{uuid4().hex[:8]}"
    client, authz, _, store = _make_store(db_pools, m0_settings, store_name=store_name)

    try:
        authz.bootstrap(actor="pytest:m6")
        authz.update_policy_tuples(
            writes=[
                TupleKey(user=format_ref("user", user_a), relation="member", object=format_ref("tenant", hh_1)),
                TupleKey(user=format_ref("user", user_b), relation="admin", object=format_ref("tenant", hh_1)),
                TupleKey(user=format_ref("user", user_d), relation="member", object=format_ref("tenant", hh_1)),
                TupleKey(user=format_ref("user", outsider_c), relation="admin", object=format_ref("tenant", hh_2)),
            ]
        )

        # User A creates a PRIVATE_USER memory whose subject_entity_ids include User B!
        priv_about_b = store.create_memory_unit(
            tenant_id=hh_1,
            created_by_user_id=user_a,
            content="User B's surprise anniversary gift idea is a vintage watch",
            subject_entity_ids=[format_ref("user", user_a), format_ref("user", user_b)],
            is_sensitive=True,
        )
        assert priv_about_b.created_by_user_id == user_a
        assert priv_about_b.visibility_scope == VisibilityScope.PRIVATE_USER
        assert set(priv_about_b.subject_entity_ids) == {
            format_ref("user", user_a),
            format_ref("user", user_b),
        }

        # User A creates an explicitly confirmed SHARED_TENANT household memory
        shared_rel = store.create_memory_unit(
            tenant_id=hh_1,
            created_by_user_id=user_a,
            content="User A is the son of User B",
            subject_entity_ids=[format_ref("user", user_a), format_ref("user", user_b)],
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
        )

        # User A reads both private and shared; User B (even as admin!) reads ONLY shared
        ctx_a = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_a, actor_principal=format_ref("user", user_a))
        ctx_b = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_b, actor_principal=format_ref("user", user_b))
        ctx_d = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_d, actor_principal=format_ref("user", user_d))
        ctx_c = MemoryAuthContext(tenant_id=hh_1, actor_user_id=outsider_c, actor_principal=format_ref("user", outsider_c))

        both_ids = [priv_about_b.memory_unit_id, shared_rel.memory_unit_id]

        units_a, fc_a, _ = store.get_authorized_memory_units(auth_ctx=ctx_a, candidate_ids=both_ids)
        assert not fc_a
        assert {u.memory_unit_id for u in units_a} == set(both_ids)

        units_b, fc_b, _ = store.get_authorized_memory_units(auth_ctx=ctx_b, candidate_ids=both_ids)
        assert not fc_b
        assert [u.memory_unit_id for u in units_b] == [shared_rel.memory_unit_id]

        units_d, fc_d, _ = store.get_authorized_memory_units(auth_ctx=ctx_d, candidate_ids=both_ids)
        assert not fc_d
        assert [u.memory_unit_id for u in units_d] == [shared_rel.memory_unit_id]

        units_c, fc_c, _ = store.get_authorized_memory_units(auth_ctx=ctx_c, candidate_ids=both_ids)
        assert not fc_c
        assert units_c == []

        # Curator / deleter permissions:
        # - On PRIVATE_USER: ONLY User A (owner_principal); household admin User B is DENIED.
        assert authz.authorize_memory_mutation(
            tenant_id=hh_1, user_id=user_a, memory_unit_id=priv_about_b.memory_unit_id, relation="deleter"
        ).allowed is True
        assert authz.authorize_memory_mutation(
            tenant_id=hh_1, user_id=user_b, memory_unit_id=priv_about_b.memory_unit_id, relation="deleter"
        ).allowed is False
        assert authz.authorize_memory_mutation(
            tenant_id=hh_1, user_id=user_b, memory_unit_id=priv_about_b.memory_unit_id, relation="curator"
        ).allowed is False

        # - On SHARED_TENANT: User A (owner) and User B (admin from shared_tenant) allowed;
        #   non-admin member User D is DENIED deleter/curator.
        assert authz.authorize_memory_mutation(
            tenant_id=hh_1, user_id=user_a, memory_unit_id=shared_rel.memory_unit_id, relation="deleter"
        ).allowed is True
        assert authz.authorize_memory_mutation(
            tenant_id=hh_1, user_id=user_b, memory_unit_id=shared_rel.memory_unit_id, relation="deleter"
        ).allowed is True
        assert authz.authorize_memory_mutation(
            tenant_id=hh_1, user_id=user_d, memory_unit_id=shared_rel.memory_unit_id, relation="deleter"
        ).allowed is False
        assert authz.authorize_memory_mutation(
            tenant_id=hh_1, user_id=user_d, memory_unit_id=shared_rel.memory_unit_id, relation="curator"
        ).allowed is False

        # Fail-closed when OpenFGA is unreachable
        down_client, _, _, down_store = _make_store(
            db_pools,
            m0_settings,
            store_name=store_name,
            base_url=_unused_localhost_url(),
            timeout_seconds=0.5,
        )
        try:
            units_down, failed_closed, reason = down_store.get_authorized_memory_units(
                auth_ctx=ctx_a,
                candidate_ids=both_ids,
            )
            assert failed_closed is True
            assert reason == "AUTHZ_UNAVAILABLE"
            assert units_down == []
        finally:
            down_client.close()
    finally:
        client.close()
        _cleanup_tenants(db_pools, [hh_1, hh_2], [user_a, user_b, user_d, outsider_c])


def test_household_graph_source_level_authz_duplicate_facts_and_tombstone_pruning(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify relational graph source-level authz, duplicate private/shared isolation, and explicit pruning."""
    user_a = uuid4()
    user_b = uuid4()
    hh_1 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-graph",
        users=[(user_a, "user_a", "MEMBER"), (user_b, "user_b", "OWNER")],
    )
    store_name = f"m6-graph-{uuid4().hex[:8]}"
    client, authz, audit, store = _make_store(db_pools, m0_settings, store_name=store_name)

    ent_a = format_ref("user", user_a)
    ent_b = format_ref("user", user_b)
    ent_hh = format_ref("tenant", hh_1)
    ent_secret = f"entity:secret_gift_{uuid4().hex[:6]}"

    try:
        authz.bootstrap(actor="pytest:m6")
        authz.update_policy_tuples(
            writes=[
                TupleKey(user=ent_a, relation="member", object=ent_hh),
                TupleKey(user=ent_b, relation="admin", object=ent_hh),
            ]
        )

        # 1. Shared household relational graph facts:
        #    User A -> son_of -> User B
        #    User A -> lives_in -> Household 1
        #    User B -> lives_in -> Household 1
        shared_fact_text = "User A is the son of User B and both live in Household 1"
        mem_shared = store.create_memory_unit(
            tenant_id=hh_1,
            created_by_user_id=user_a,
            content=shared_fact_text,
            subject_entity_ids=[ent_a, ent_b, ent_hh],
            proposed_visibility=VisibilityScope.SHARED_TENANT,
            explicit_user_confirmation=True,
            graph_entities=[
                GraphEntityAssertionInput(ent_a, "user", "user_a", label="User A", attributes={"role": "son"}),
                GraphEntityAssertionInput(ent_b, "user", "user_b", label="User B", attributes={"role": "parent"}),
                GraphEntityAssertionInput(ent_hh, "tenant", "household_1", label="Household 1"),
            ],
            graph_edges=[
                GraphEdgeInput(ent_a, "son_of", ent_b, attributes={"visibility": "shared"}),
                GraphEdgeInput(ent_a, "lives_in", ent_hh),
                GraphEdgeInput(ent_b, "lives_in", ent_hh),
            ],
        )

        # 2. Duplicate fact in User A's PRIVATE_USER memory (identical text & content_hash!)
        #    Must NOT merge into mem_shared; attaches private attributes to the same logical edge.
        mem_private_dup = store.create_memory_unit(
            tenant_id=hh_1,
            created_by_user_id=user_a,
            content=shared_fact_text,
            subject_entity_ids=[ent_a, ent_b],
            proposed_visibility=VisibilityScope.PRIVATE_USER,
            graph_edges=[
                GraphEdgeInput(ent_a, "son_of", ent_b, attributes={"private_note": "argued yesterday"}),
            ],
        )
        assert mem_private_dup.memory_unit_id != mem_shared.memory_unit_id
        assert mem_private_dup.content_hash == mem_shared.content_hash
        assert mem_private_dup.visibility_scope == VisibilityScope.PRIVATE_USER

        # 3. Private-only memory adding a convergent private facet on User B AND a 2-hop private edge
        #    User B <-son_of- User A -planning_surprise_for-> SecretGiftEntity
        mem_private_gift = store.create_memory_unit(
            tenant_id=hh_1,
            created_by_user_id=user_a,
            content="Planning a $500 surprise watch gift for User B",
            subject_entity_ids=[ent_a, ent_b, ent_secret],
            is_sensitive=True,
            graph_entities=[
                GraphEntityAssertionInput(
                    ent_b, "user", "user_b", label="Birthday Target", attributes={"gift_budget": "$500"}
                ),
                GraphEntityAssertionInput(
                    ent_secret, "concept", "secret_watch", label="Vintage Watch Gift"
                ),
            ],
            graph_edges=[
                GraphEdgeInput(ent_a, "planning_surprise_for", ent_secret, attributes={"budget": "$500"}),
            ],
        )

        ctx_a = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_a, actor_principal=ent_a)
        ctx_b = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_b, actor_principal=ent_b)

        # 4. User B traverses from User B (2 hops): sees shared relations ONLY, zero private leakage!
        trav_b = store.traverse_authorized_graph(auth_ctx=ctx_b, seed_entity_ids=[ent_b], max_hops=2)
        assert trav_b.failed_closed is False

        b_predicates = {(e.from_entity_id, e.predicate, e.to_entity_id) for e in trav_b.edges}
        assert b_predicates == {
            (ent_a, "son_of", ent_b),
            (ent_a, "lives_in", ent_hh),
            (ent_b, "lives_in", ent_hh),
        }
        # Zero private sources or private attributes on convergent son_of edge
        son_edge_b = next(e for e in trav_b.edges if e.predicate == "son_of")
        assert son_edge_b.source_memory_unit_ids == (mem_shared.memory_unit_id,)
        assert all("private_note" not in attr for _, attr in son_edge_b.attributes_by_source)

        # Zero private facets on convergent entity User B and zero paths to SecretGiftEntity
        ent_b_proj = next(e for e in trav_b.entities if e.entity_id == ent_b)
        assert ent_b_proj.labels == ("User B",)
        assert all("gift_budget" not in attr for _, attr in ent_b_proj.attributes_by_source)
        assert ent_secret not in {e.entity_id for e in trav_b.entities}
        assert all(ent_secret not in p.entity_ids for p in trav_b.paths)

        # 5. User A traverses from User B (2 hops): sees both shared and own private projections + 2-hop path
        trav_a = store.traverse_authorized_graph(auth_ctx=ctx_a, seed_entity_ids=[ent_b], max_hops=2)
        assert trav_a.failed_closed is False
        assert ent_secret in {e.entity_id for e in trav_a.entities}
        assert any(ent_secret in p.entity_ids for p in trav_a.paths)
        son_edge_a = next(e for e in trav_a.edges if e.predicate == "son_of")
        assert set(son_edge_a.source_memory_unit_ids) == {
            mem_shared.memory_unit_id,
            mem_private_dup.memory_unit_id,
        }

        # 6. Deletion authz: household admin User B CANNOT delete User A's private memory
        with pytest.raises(MemoryAuthorizationError):
            store.mark_memory_pending_deletion(
                auth_ctx=ctx_b,
                memory_unit_id=mem_private_dup.memory_unit_id,
            )

        # 7. User A initiates deletion on mem_private_dup -> PENDING_PROPAGATION tombstone
        del_req_dup = store.mark_memory_pending_deletion(
            auth_ctx=ctx_a,
            memory_unit_id=mem_private_dup.memory_unit_id,
        )
        assert del_req_dup.status == DeletionState.PENDING_PROPAGATION
        assert str(mem_private_dup.memory_unit_id) in del_req_dup.deletion_dependency_manifest["target_memory_unit_ids"]
        assert "argued yesterday" not in str(del_req_dup.deletion_dependency_manifest)

        # Plaintext & subjects scrubbed immediately while tombstone row remains in memory_units
        tomb_dup = store.get_memory_unit(mem_private_dup.memory_unit_id)
        assert tomb_dup is not None
        assert tomb_dup.deletion_state == DeletionState.PENDING_PROPAGATION
        assert tomb_dup.content is None
        assert tomb_dup.summary is None
        assert tomb_dup.source_provenance is None
        assert tomb_dup.subject_entity_ids == ()

        # BEFORE explicit graph cleanup finishes, Stage-3 PG tombstone gate ALREADY blocks
        # mem_private_dup from both direct reads and User A's graph traversal!
        trav_a_pending = store.traverse_authorized_graph(auth_ctx=ctx_a, seed_entity_ids=[ent_b], max_hops=2)
        son_edge_pending = next(e for e in trav_a_pending.edges if e.predicate == "son_of")
        assert son_edge_pending.source_memory_unit_ids == (mem_shared.memory_unit_id,)
        assert all("private_note" not in attr for _, attr in son_edge_pending.attributes_by_source)

        # Confirm memory_edge_sources row for mem_private_dup STILL exists before explicit cleanup
        with db_pools.memory_connection() as conn:
            pre_prune = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_edge_sources WHERE memory_unit_id = %s",
                (mem_private_dup.memory_unit_id,),
            ).fetchone()
            assert pre_prune is not None and pre_prune["cnt"] == 1

        # 8. Explicit graph pruning & tombstone completion for mem_private_dup
        done_dup = store.prune_graph_projections_and_complete_deletion(
            tenant_id=hh_1,
            deletion_request_id=del_req_dup.deletion_request_id,
        )
        assert done_dup.status == DeletionState.COMPLETED
        assert done_dup.graph_recomputed_done is True
        assert done_dup.openfga_done is True

        # Tombstone row remains COMPLETED; mem_private_dup edge_source explicitly pruned;
        # shared son_of edge & mem_shared remain intact (cross-scope deletion isolation).
        tomb_dup_done = store.get_memory_unit(mem_private_dup.memory_unit_id)
        assert tomb_dup_done is not None and tomb_dup_done.deletion_state == DeletionState.COMPLETED
        assert authz.read_object_tuples(obj=format_ref("memory_unit", mem_private_dup.memory_unit_id)) == []

        with db_pools.memory_connection() as conn:
            post_dup = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_edge_sources WHERE memory_unit_id = %s",
                (mem_private_dup.memory_unit_id,),
            ).fetchone()
            shared_survives = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_edge_sources WHERE memory_unit_id = %s",
                (mem_shared.memory_unit_id,),
            ).fetchone()
            assert post_dup is not None and post_dup["cnt"] == 0
            assert shared_survives is not None and shared_survives["cnt"] == 3

        # 9. Delete mem_private_gift (sole source of planning_surprise_for edge & SecretGiftEntity):
        #    explicit pruning removes edge_source, assertions, orphaned edge, AND orphaned entity.
        del_corr = uuid4()
        del_req_gift = store.mark_memory_pending_deletion(
            auth_ctx=MemoryAuthContext(
                tenant_id=hh_1,
                actor_user_id=user_a,
                actor_principal=ent_a,
                correlation_id=del_corr,
            ),
            memory_unit_id=mem_private_gift.memory_unit_id,
        )
        store.prune_graph_projections_and_complete_deletion(
            tenant_id=hh_1,
            deletion_request_id=del_req_gift.deletion_request_id,
            correlation_id=del_corr,
        )

        with db_pools.memory_connection() as conn:
            orphan_edge = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_edges WHERE tenant_id = %s AND predicate = 'planning_surprise_for'",
                (hh_1,),
            ).fetchone()
            orphan_ent = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_entities WHERE tenant_id = %s AND entity_id = %s",
                (hh_1, ent_secret),
            ).fetchone()
            surviving_b = conn.execute(
                "SELECT count(*) AS cnt FROM orbi_memory.memory_entities WHERE tenant_id = %s AND entity_id = %s",
                (hh_1, ent_b),
            ).fetchone()
            assert orphan_edge is not None and orphan_edge["cnt"] == 0
            assert orphan_ent is not None and orphan_ent["cnt"] == 0
            assert surviving_b is not None and surviving_b["cnt"] == 1

        # Redacted MOD-15 audit event contains zero forgotten plaintext
        audit_events = audit.list_by_correlation(del_corr)
        forgotten = [e for e in audit_events if e["event_type"] == "memory.forgotten"]
        assert len(forgotten) == 1
        assert "$500" not in str(forgotten[0]["details"])
        assert "Vintage Watch" not in str(forgotten[0]["details"])
    finally:
        client.close()
        _cleanup_tenants(db_pools, [hh_1], [user_a, user_b])


def test_pg_first_outbox_sync_failure_recovery_and_pg_commit_failure_isolation(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify Scenario 1 (PG commits, OpenFGA fails -> fail-closed + outbox reconcile)
    and Scenario 2 (PG commit fails -> OpenFGA never called, zero misleading audit events)."""
    user_a = uuid4()
    user_b = uuid4()
    hh_1 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-outbox",
        users=[(user_a, "alice", "OWNER"), (user_b, "bob", "MEMBER")],
    )
    store_name = f"m6-outbox-{uuid4().hex[:8]}"
    client, authz, audit, store = _make_store(db_pools, m0_settings, store_name=store_name)

    try:
        authz.bootstrap(actor="pytest:m6")
        authz.update_policy_tuples(
            writes=[
                TupleKey(user=format_ref("user", user_a), relation="admin", object=format_ref("tenant", hh_1)),
                TupleKey(user=format_ref("user", user_b), relation="member", object=format_ref("tenant", hh_1)),
            ]
        )

        # --- SCENARIO 1: PG commits successfully, inline OpenFGA tuple registration times out ---
        corr_s1 = uuid4()
        orig_register = authz.register_entity_tuples

        def _timeout_register(*args: object, **kwargs: object) -> None:
            raise OpenFGAUnavailableError("simulated OpenFGA timeout during inline sync")

        authz.register_entity_tuples = _timeout_register  # type: ignore[method-assign]
        try:
            with pytest.raises(MemoryAuthorizationUnavailableError):
                store.create_memory_unit(
                    tenant_id=hh_1,
                    created_by_user_id=user_a,
                    content="Household plumber number is 555-0199",
                    proposed_visibility=VisibilityScope.SHARED_TENANT,
                    explicit_user_confirmation=True,
                    correlation_id=corr_s1,
                )
        finally:
            authz.register_entity_tuples = orig_register  # type: ignore[method-assign]

        # PG committed memory_unit (PENDING_OUTBOX) + outbox row (PENDING, attempt_count=1)
        with db_pools.memory_connection() as conn:
            unit_row = conn.execute(
                """
                SELECT memory_unit_id, sync_state
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                """,
                (hh_1,),
            ).fetchone()
            assert unit_row is not None
            mid: UUID = unit_row["memory_unit_id"]
            assert unit_row["sync_state"] == SyncState.PENDING_OUTBOX.value

            ob_row = conn.execute(
                """
                SELECT event_id, op_type, status, attempt_count, last_error
                FROM orbi_memory.memory_sync_outbox
                WHERE tenant_id = %s AND memory_unit_id = %s AND op_type = 'ACL_UPDATE'
                """,
                (hh_1, mid),
            ).fetchone()
            assert ob_row is not None
            assert ob_row["op_type"] == "ACL_UPDATE"
            assert ob_row["status"] == "PENDING"
            assert int(ob_row["attempt_count"]) == 1
            assert "simulated OpenFGA timeout" in str(ob_row["last_error"])

        # OpenFGA has ZERO tuples, and NO misleading authz.entity.tuples_registered audit exists
        assert authz.read_object_tuples(obj=format_ref("memory_unit", mid)) == []
        s1_audits = [e["event_type"] for e in audit.list_by_correlation(corr_s1)]
        assert "memory.unit.created" in s1_audits
        assert "authz.entity.tuples_registered" not in s1_audits

        # Fail-closed retrieval before reconciliation: neither Bob nor Alice can read until OpenFGA converges
        ctx_a = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_a, actor_principal=format_ref("user", user_a))
        ctx_b = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_b, actor_principal=format_ref("user", user_b))
        assert store.authz_gate.filter_authorized_active_ids(auth_ctx=ctx_b, candidate_ids=[mid]).authorized_ids == ()
        assert store.authz_gate.filter_authorized_active_ids(auth_ctx=ctx_a, candidate_ids=[mid]).authorized_ids == ()

        # Reconcile once OpenFGA is healthy -> converges cleanly & marks PROCESSED / SYNCED
        rec_summary = store.reconcile_pending_acl_sync(ignore_backoff=True)
        assert rec_summary["processed"] >= 1
        assert rec_summary["failed"] == 0

        reloaded = store.get_memory_unit(mid)
        assert reloaded is not None and reloaded.sync_state == SyncState.SYNCED
        assert store.authz_gate.filter_authorized_active_ids(auth_ctx=ctx_a, candidate_ids=[mid]).authorized_ids == (mid,)
        assert store.authz_gate.filter_authorized_active_ids(auth_ctx=ctx_b, candidate_ids=[mid]).authorized_ids == (mid,)

        # Repeat reconciliation is an idempotent no-op
        repeat_summary = store.reconcile_pending_acl_sync(ignore_backoff=True)
        assert repeat_summary["claimed"] == 0

        # --- SCENARIO 2: PostgreSQL commit fails -> OpenFGA is NEVER called, zero misleading audits ---
        corr_s2 = uuid4()
        register_calls: list[int] = []

        def _spy_register(*args: object, **kwargs: object) -> object:
            register_calls.append(1)
            return orig_register(*args, **kwargs)  # type: ignore[arg-type]

        orig_record_event = audit.record_event

        def _fail_pg_before_commit(*args: object, **kwargs: object) -> UUID:
            if kwargs.get("event_type") == "memory.unit.created":
                raise RuntimeError("simulated PostgreSQL failure before commit")
            return orig_record_event(*args, **kwargs)  # type: ignore[arg-type]

        authz.register_entity_tuples = _spy_register  # type: ignore[method-assign]
        audit.record_event = _fail_pg_before_commit  # type: ignore[method-assign]
        try:
            with pytest.raises(RuntimeError, match="simulated PostgreSQL failure before commit"):
                store.create_memory_unit(
                    tenant_id=hh_1,
                    created_by_user_id=user_a,
                    content="Uncommitted shared secret must never reach OpenFGA",
                    proposed_visibility=VisibilityScope.SHARED_TENANT,
                    explicit_user_confirmation=True,
                    correlation_id=corr_s2,
                )
        finally:
            authz.register_entity_tuples = orig_register  # type: ignore[method-assign]
            audit.record_event = orig_record_event  # type: ignore[method-assign]

        assert register_calls == []
        s2_audits = [e["event_type"] for e in audit.list_by_correlation(corr_s2)]
        assert "memory.unit.created" not in s2_audits
        assert "authz.entity.tuples_registered" not in s2_audits
        with db_pools.memory_connection() as conn:
            uncommitted = conn.execute(
                """
                SELECT count(*) AS cnt
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s AND content = 'Uncommitted shared secret must never reach OpenFGA'
                """,
                (hh_1,),
            ).fetchone()
            assert uncommitted is not None and uncommitted["cnt"] == 0
    finally:
        client.close()
        _cleanup_tenants(db_pools, [hh_1], [user_a, user_b])


def test_defense_in_depth_stale_openfga_tuple_cannot_expose_private_memory(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify Gate A + Gate B agreement: a stale OpenFGA shared_tenant tuple on a PRIVATE_USER row still blocks Bob."""
    user_a = uuid4()
    user_b = uuid4()
    hh_1 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-did",
        users=[(user_a, "alice", "OWNER"), (user_b, "bob", "MEMBER")],
    )
    store_name = f"m6-did-{uuid4().hex[:8]}"
    client, authz, _, store = _make_store(db_pools, m0_settings, store_name=store_name)

    try:
        authz.bootstrap(actor="pytest:m6")
        authz.update_policy_tuples(
            writes=[
                TupleKey(user=format_ref("user", user_a), relation="admin", object=format_ref("tenant", hh_1)),
                TupleKey(user=format_ref("user", user_b), relation="member", object=format_ref("tenant", hh_1)),
            ]
        )

        priv = store.create_memory_unit(
            tenant_id=hh_1,
            created_by_user_id=user_a,
            content="Alice private journal entry",
            is_sensitive=True,
        )

        # Simulate a stale/orphaned shared_tenant tuple lingering in OpenFGA for this PRIVATE_USER row
        authz.register_entity_tuples(
            writes=[
                TupleKey(
                    user=format_ref("tenant", hh_1),
                    relation="shared_tenant",
                    object=format_ref("memory_unit", priv.memory_unit_id),
                )
            ]
        )
        # Raw OpenFGA check alone now returns True for Bob...
        assert authz.check(
            user=format_ref("user", user_b),
            relation="reader",
            obj=format_ref("memory_unit", priv.memory_unit_id),
        ).allowed is True

        # ...but BranchAuthzFilter Gate A requires PG visibility_scope != 'private_user' for non-owners!
        ctx_a = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_a, actor_principal=format_ref("user", user_a))
        ctx_b = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_b, actor_principal=format_ref("user", user_b))

        gate_b = store.authz_gate.filter_authorized_active_ids(
            auth_ctx=ctx_b,
            candidate_ids=[priv.memory_unit_id],
        )
        assert gate_b.authorized_ids == ()
        assert gate_b.blocked_tombstone_or_inactive_ids == (priv.memory_unit_id,)

        gate_a = store.authz_gate.filter_authorized_active_ids(
            auth_ctx=ctx_a,
            candidate_ids=[priv.memory_unit_id],
        )
        assert gate_a.authorized_ids == (priv.memory_unit_id,)
    finally:
        client.close()
        _cleanup_tenants(db_pools, [hh_1], [user_a, user_b])


def test_stale_outbox_events_converge_to_latest_pg_state_on_visibility_downgrade_and_tombstone(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify state-driven reconciliation never restores obsolete sharing after visibility change or deletion."""
    user_a = uuid4()
    user_b = uuid4()
    hh_1 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-stale",
        users=[(user_a, "alice", "OWNER"), (user_b, "bob", "MEMBER")],
    )
    store_name = f"m6-stale-{uuid4().hex[:8]}"
    client, authz, _, store = _make_store(db_pools, m0_settings, store_name=store_name)

    try:
        authz.bootstrap(actor="pytest:m6")
        authz.update_policy_tuples(
            writes=[
                TupleKey(user=format_ref("user", user_a), relation="admin", object=format_ref("tenant", hh_1)),
                TupleKey(user=format_ref("user", user_b), relation="member", object=format_ref("tenant", hh_1)),
            ]
        )

        # Create two SHARED_TENANT memories while inline OpenFGA sync is unavailable -> PENDING outbox
        orig_register = authz.register_entity_tuples

        def _down_register(*args: object, **kwargs: object) -> None:
            raise OpenFGAUnavailableError("OpenFGA down during create")

        authz.register_entity_tuples = _down_register  # type: ignore[method-assign]
        try:
            with pytest.raises(MemoryAuthorizationUnavailableError):
                store.create_memory_unit(
                    tenant_id=hh_1,
                    created_by_user_id=user_a,
                    content="Memory A later downgraded to private",
                    proposed_visibility=VisibilityScope.SHARED_TENANT,
                    explicit_user_confirmation=True,
                )
            with pytest.raises(MemoryAuthorizationUnavailableError):
                store.create_memory_unit(
                    tenant_id=hh_1,
                    created_by_user_id=user_a,
                    content="Memory B later tombstoned before reconcile",
                    proposed_visibility=VisibilityScope.SHARED_TENANT,
                    explicit_user_confirmation=True,
                )
        finally:
            authz.register_entity_tuples = orig_register  # type: ignore[method-assign]

        with db_pools.memory_connection() as conn:
            rows = conn.execute(
                """
                SELECT memory_unit_id, content
                FROM orbi_memory.memory_units
                WHERE tenant_id = %s
                ORDER BY created_at ASC
                """,
                (hh_1,),
            ).fetchall()
            assert len(rows) == 2
            mem_downgraded_id: UUID = rows[0]["memory_unit_id"]
            mem_tombstoned_id: UUID = rows[1]["memory_unit_id"]

            # Sub-case A: Memory A is downgraded from SHARED_TENANT -> PRIVATE_USER in PG
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET visibility_scope = 'private_user',
                    sharing_basis = NULL,
                    updated_at = now()
                WHERE memory_unit_id = %s
                """,
                (mem_downgraded_id,),
            )

            # Sub-case B: Memory B is tombstoned (PENDING_PROPAGATION) in PG
            conn.execute(
                """
                UPDATE orbi_memory.memory_units
                SET deletion_state = 'PENDING_PROPAGATION',
                    content = NULL,
                    summary = NULL,
                    source_provenance = NULL,
                    subject_entity_ids = '{}'::text[],
                    updated_at = now()
                WHERE memory_unit_id = %s
                """,
                (mem_tombstoned_id,),
            )

        # Also plant obsolete shared_tenant tuples in OpenFGA for BOTH to prove revoke-first convergence!
        authz.register_entity_tuples(
            writes=[
                TupleKey(user=format_ref("tenant", hh_1), relation="shared_tenant", object=format_ref("memory_unit", mem_downgraded_id)),
                TupleKey(user=format_ref("tenant", hh_1), relation="shared_tenant", object=format_ref("memory_unit", mem_tombstoned_id)),
            ]
        )

        # Run reconciler on the stale PENDING ACL_UPDATE outbox rows:
        # Memory A (downgraded ACTIVE) converges -> PROCESSED;
        # Memory B (tombstoned PENDING_PROPAGATION) revokes obsolete tuples -> CANCELLED.
        summary = store.reconcile_pending_acl_sync(ignore_backoff=True)
        assert summary["processed"] == 1
        assert summary["cancelled"] == 1
        assert summary["failed"] == 0
        with db_pools.memory_connection() as conn:
            statuses = {
                row["memory_unit_id"]: row["status"]
                for row in conn.execute(
                    """
                    SELECT memory_unit_id, status
                    FROM orbi_memory.memory_sync_outbox
                    WHERE memory_unit_id = ANY(%s)
                      AND op_type = 'ACL_UPDATE'
                    """,
                    ([mem_downgraded_id, mem_tombstoned_id],),
                ).fetchall()
            }
        assert statuses[mem_downgraded_id] == "PROCESSED"
        assert statuses[mem_tombstoned_id] == "CANCELLED"

        # Memory A (downgraded to PRIVATE_USER): ONLY {owner_principal, tenant}, NO shared_tenant!
        tuples_a = set(authz.read_object_tuples(obj=format_ref("memory_unit", mem_downgraded_id)))
        assert tuples_a == {
            TupleKey(user=format_ref("user", user_a), relation="owner_principal", object=format_ref("memory_unit", mem_downgraded_id)),
            TupleKey(user=format_ref("tenant", hh_1), relation="tenant", object=format_ref("memory_unit", mem_downgraded_id)),
        }
        ctx_a = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_a, actor_principal=format_ref("user", user_a))
        ctx_b = MemoryAuthContext(tenant_id=hh_1, actor_user_id=user_b, actor_principal=format_ref("user", user_b))
        assert store.authz_gate.filter_authorized_active_ids(auth_ctx=ctx_a, candidate_ids=[mem_downgraded_id]).authorized_ids == (mem_downgraded_id,)
        assert store.authz_gate.filter_authorized_active_ids(auth_ctx=ctx_b, candidate_ids=[mem_downgraded_id]).authorized_ids == ()

        # Memory B (tombstoned): ZERO tuples in OpenFGA (obsolete shared_tenant was revoked, never restored!)
        assert authz.read_object_tuples(obj=format_ref("memory_unit", mem_tombstoned_id)) == []
        assert store.authz_gate.filter_authorized_active_ids(auth_ctx=ctx_a, candidate_ids=[mem_tombstoned_id]).authorized_ids == ()
        assert store.authz_gate.filter_authorized_active_ids(auth_ctx=ctx_b, candidate_ids=[mem_tombstoned_id]).authorized_ids == ()
    finally:
        client.close()
        _cleanup_tenants(db_pools, [hh_1], [user_a, user_b])


def test_concurrent_openfga_tuple_write_and_delete_races_are_idempotent(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    """Verify MOD-09 register_entity_tuples & delete_entity_tuples stay idempotent under concurrent races."""
    user_a = uuid4()
    hh_1 = _seed_tenant_and_users(
        db_pools,
        slug_prefix="m6-race",
        users=[(user_a, "alice", "OWNER")],
    )
    store_name = f"m6-race-{uuid4().hex[:8]}"
    client, authz, _, _ = _make_store(db_pools, m0_settings, store_name=store_name)

    try:
        authz.bootstrap(actor="pytest:m6")
        mem_id = uuid4()
        mem_ref = format_ref("memory_unit", mem_id)
        tuples = [
            TupleKey(user=format_ref("user", user_a), relation="owner_principal", object=mem_ref),
            TupleKey(user=format_ref("tenant", hh_1), relation="tenant", object=mem_ref),
        ]

        # 1. Deterministic simulation of a concurrent duplicate-write 400 race:
        #    Another worker writes tuple[0] right after read_tuples and before write_tuples.
        orig_write = client.write_tuples
        race_injected = {"write": False, "delete": False}

        def _racy_write(
            store_id: str,
            *,
            writes: tuple[TupleKey, ...] | list[TupleKey] = (),
            deletes: tuple[TupleKey, ...] | list[TupleKey] = (),
            authorization_model_id: str | None = None,
        ) -> None:
            if writes and not race_injected["write"]:
                race_injected["write"] = True
                # Simulate competing worker committing tuple[0] first so our batch hits OpenFGA 400
                orig_write(
                    store_id,
                    writes=[writes[0]],
                    authorization_model_id=authorization_model_id,
                )
            if deletes and not race_injected["delete"]:
                race_injected["delete"] = True
                # Simulate competing worker deleting tuple[0] first so our batch hits OpenFGA 400
                orig_write(
                    store_id,
                    deletes=[deletes[0]],
                    authorization_model_id=authorization_model_id,
                )
            return orig_write(
                store_id,
                writes=writes,
                deletes=deletes,
                authorization_model_id=authorization_model_id,
            )

        client.write_tuples = _racy_write  # type: ignore[method-assign]
        try:
            authz.register_entity_tuples(writes=tuples, actor="worker-1")
            assert set(authz.read_object_tuples(obj=mem_ref)) == set(tuples)

            authz.delete_entity_tuples(deletes=tuples, actor="worker-1")
            assert authz.read_object_tuples(obj=mem_ref) == []
        finally:
            client.write_tuples = orig_write  # type: ignore[method-assign]

        # 2. Real multi-threaded concurrent write & delete storm across 4 worker threads
        errors: list[BaseException] = []
        barrier = threading.Barrier(4)

        def _worker_write(idx: int) -> None:
            try:
                barrier.wait(timeout=5.0)
                authz.register_entity_tuples(writes=tuples, actor=f"concurrent-writer-{idx}")
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=_worker_write, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10.0)
        assert not errors
        assert set(authz.read_object_tuples(obj=mem_ref)) == set(tuples)

        barrier_del = threading.Barrier(4)

        def _worker_delete(idx: int) -> None:
            try:
                barrier_del.wait(timeout=5.0)
                authz.delete_entity_tuples(deletes=tuples, actor=f"concurrent-deleter-{idx}")
            except BaseException as exc:
                errors.append(exc)

        threads_del = [threading.Thread(target=_worker_delete, args=(i,)) for i in range(4)]
        for t in threads_del:
            t.start()
        for t in threads_del:
            t.join(timeout=10.0)
        assert not errors
        assert authz.read_object_tuples(obj=mem_ref) == []
    finally:
        client.close()
        _cleanup_tenants(db_pools, [hh_1], [user_a])
