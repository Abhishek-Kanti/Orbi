"""Integration and fail-closed tests for MOD-09 OpenFGA authorization."""

from __future__ import annotations

import copy
import socket
from uuid import uuid4

import httpx
import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod06_agent_registry import AgentDefinition, AgentRegistry
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    IsolationZone,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
    ToolStatus,
)
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    ToolDiscoveryService,
    TupleKey,
    clone_default_model,
)
from orbi.modules.mod15_audit import AuditOutcome, AuditService

_EMPTY_OBJ_SCHEMA = {"type": "object", "properties": {}, "additionalProperties": True}


def _unused_localhost_url() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}"


def _build_services(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
    *,
    store_name: str,
    base_url: str | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout_seconds: float | None = None,
) -> tuple[
    OpenFGAClient,
    AuthorizationService,
    AgentRegistry,
    ToolRegistry,
    ToolDiscoveryService,
    AuditService,
]:
    audit = AuditService(db_pools)
    client = OpenFGAClient(
        base_url or m0_settings.openfga_api_url,
        timeout_seconds=(
            m0_settings.openfga_timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        ),
        transport=transport,
    )
    authz = AuthorizationService(
        db_pools,
        client,
        store_name=store_name,
        audit_service=audit,
    )
    agent_registry = AgentRegistry(db_pools, audit_service=audit)
    tool_registry = ToolRegistry(db_pools, audit_service=audit)
    discovery = ToolDiscoveryService(agent_registry, tool_registry, authz)
    return client, authz, agent_registry, tool_registry, discovery, audit


def test_openfga_bootstrap_idempotency_and_policy_version_tracking(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    store_name = f"m1-bootstrap-{uuid4().hex[:10]}"
    suffix = uuid4().hex[:8]
    correlation_id = uuid4()

    client, authz, _, _, _, audit = _build_services(
        db_pools,
        m0_settings,
        store_name=store_name,
    )
    try:
        assert authz.get_policy_state() is None

        state_1 = authz.bootstrap(actor="pytest:bootstrap", correlation_id=correlation_id)
        assert state_1.store_name == store_name
        assert state_1.policy_version == 1
        assert state_1.openfga_store_id
        assert state_1.openfga_model_id

        # Second bootstrap with unchanged model must remain idempotent
        state_repeat = authz.bootstrap(actor="pytest:bootstrap", correlation_id=correlation_id)
        assert state_repeat.openfga_store_id == state_1.openfga_store_id
        assert state_repeat.openfga_model_id == state_1.openfga_model_id
        assert state_repeat.policy_version == 1

        tuple_member = TupleKey(
            user=f"user:alice_{suffix}",
            relation="admin",
            object=f"tenant:hh_{suffix}",
        )
        state_2 = authz.update_policy_tuples(
            writes=[tuple_member],
            actor="pytest:policy",
            correlation_id=correlation_id,
        )
        assert state_2.policy_version == 2

        state_3 = authz.update_policy_tuples(
            deletes=[tuple_member],
            actor="pytest:policy",
            correlation_id=correlation_id,
        )
        assert state_3.policy_version == 3

        # Upgrading model schema adds a new model version and bumps policy_version monotonically
        upgraded_model = clone_default_model()
        upgraded_model["type_definitions"].append(
            {
                "type": "iot_device_preview",
                "relations": {"owner": {"this": {}}},
                "metadata": {
                    "relations": {
                        "owner": {"directly_related_user_types": [{"type": "user"}]}
                    }
                },
            }
        )
        state_4 = authz.bootstrap(
            copy.deepcopy(upgraded_model),
            actor="pytest:upgrade",
            correlation_id=correlation_id,
        )
        assert state_4.policy_version == 4
        assert state_4.openfga_model_id != state_1.openfga_model_id

        events = audit.list_by_correlation(correlation_id)
        assert [e["event_type"] for e in events] == [
            "authz.bootstrap.initialized",
            "authz.policy.tuples_updated",
            "authz.policy.tuples_updated",
            "authz.model.upgraded",
        ]
    finally:
        client.close()


def test_household_stage1_discovery_stage2_execution_and_isolation(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    suffix = uuid4().hex[:8]
    store_name = f"m1-hh-{suffix}"
    ns = f"m1_{suffix}"

    tenant_id = f"hh_{suffix}"
    other_tenant_id = f"other_{suffix}"
    alice = f"alice_{suffix}"
    bob = f"bob_{suffix}"
    eve = f"eve_{suffix}"
    oci_core = f"oci_core_{suffix}"
    windows_pc = f"windows_pc_{suffix}"
    agent_id = f"notes_agent_{suffix}"

    list_tool_id = f"{ns}.list_notes"
    add_tool_id = f"{ns}.add_note"
    click_tool_id = f"{ns}.desktop_click"

    res_alice = f"notes_alice_{suffix}"
    res_shared = f"notes_shared_{suffix}"
    res_other = f"notes_other_{suffix}"

    client, authz, agent_registry, tool_registry, discovery, audit = _build_services(
        db_pools,
        m0_settings,
        store_name=store_name,
    )
    try:
        state_1 = authz.bootstrap(actor="pytest:setup")
        assert state_1.policy_version == 1

        list_tool = tool_registry.register_tool(
            ToolDefinition(
                tool_id=list_tool_id,
                tool_version="1.0.0",
                display_name="List Notes",
                description="Read household or personal notes",
                adapter_type=AdapterType.NATIVE_PYTHON,
                isolation_zone=IsolationZone.ZONE_1_API,
                sensitivity_tier=SensitivityTier.READ_ONLY,
                input_schema=_EMPTY_OBJ_SCHEMA,
                output_schema=_EMPTY_OBJ_SCHEMA,
                idempotent=True,
            )
        )
        add_tool = tool_registry.register_tool(
            ToolDefinition(
                tool_id=add_tool_id,
                tool_version="1.0.0",
                display_name="Add Note",
                description="Write a personal note",
                adapter_type=AdapterType.NATIVE_PYTHON,
                isolation_zone=IsolationZone.ZONE_1_API,
                sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
                input_schema=_EMPTY_OBJ_SCHEMA,
                output_schema=_EMPTY_OBJ_SCHEMA,
            )
        )
        tool_registry.register_tool(
            ToolDefinition(
                tool_id=click_tool_id,
                tool_version="1.0.0",
                display_name="Desktop Click",
                description="Restricted strictly to windows companion instance",
                adapter_type=AdapterType.WINDOWS_COMPANION,
                isolation_zone=IsolationZone.ZONE_3_WINDOWS,
                sensitivity_tier=SensitivityTier.SENSITIVE_WRITE,
                input_schema=_EMPTY_OBJ_SCHEMA,
                output_schema=_EMPTY_OBJ_SCHEMA,
            )
        )

        agent_registry.register_agent(
            AgentDefinition(
                agent_id=agent_id,
                display_name="Household Notes Agent",
                role_description="Manages household and personal notes",
                configured_tool_ids=(list_tool_id, add_tool_id, click_tool_id),
            )
        )

        bob_membership = TupleKey(
            user=f"user:{bob}", relation="member", object=f"tenant:{tenant_id}"
        )

        tuples = [
            # Tenant roles: Alice = admin (implies member), Bob = member, Eve = outsider
            TupleKey(user=f"user:{alice}", relation="admin", object=f"tenant:{tenant_id}"),
            bob_membership,
            # Instances scoped to tenant
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"instance:{oci_core}"),
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"instance:{windows_pc}"),
            # Agent allowed for household members
            TupleKey(
                user=f"tenant:{tenant_id}#member",
                relation="allowed_user",
                object=f"agent:{agent_id}",
            ),
            # Tool permissions
            TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{list_tool_id}"),
            TupleKey(
                user=f"tenant:{tenant_id}#member",
                relation="allowed_user",
                object=f"tool:{list_tool_id}",
            ),
            TupleKey(
                user=f"instance:{oci_core}",
                relation="allowed_instance",
                object=f"tool:{list_tool_id}",
            ),
            TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{add_tool_id}"),
            TupleKey(user=f"user:{alice}", relation="allowed_user", object=f"tool:{add_tool_id}"),
            TupleKey(
                user=f"instance:{oci_core}",
                relation="allowed_instance",
                object=f"tool:{add_tool_id}",
            ),
            TupleKey(user=f"agent:{agent_id}", relation="allowed_agent", object=f"tool:{click_tool_id}"),
            TupleKey(
                user=f"tenant:{tenant_id}#member",
                relation="allowed_user",
                object=f"tool:{click_tool_id}",
            ),
            TupleKey(
                user=f"instance:{windows_pc}",
                relation="allowed_instance",
                object=f"tool:{click_tool_id}",
            ),
            # Resources
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{res_alice}"),
            TupleKey(user=f"user:{alice}", relation="owner", object=f"resource:{res_alice}"),
            TupleKey(user=f"tenant:{tenant_id}", relation="tenant", object=f"resource:{res_shared}"),
            TupleKey(user=f"user:{alice}", relation="owner", object=f"resource:{res_shared}"),
            TupleKey(
                user=f"tenant:{tenant_id}#member",
                relation="reader",
                object=f"resource:{res_shared}",
            ),
            TupleKey(user=f"tenant:{other_tenant_id}", relation="tenant", object=f"resource:{res_other}"),
            TupleKey(user=f"user:{bob}", relation="owner", object=f"resource:{res_other}"),
            # Household memory, private interaction & non-inherited automation tuples
            TupleKey(
                user=f"user:{alice}",
                relation="owner_principal",
                object=f"memory_unit:priv_{suffix}",
            ),
            TupleKey(
                user=f"user:{alice}",
                relation="owner_principal",
                object=f"memory_unit:shared_{suffix}",
            ),
            TupleKey(
                user=f"tenant:{tenant_id}",
                relation="shared_tenant",
                object=f"memory_unit:shared_{suffix}",
            ),
            TupleKey(
                user=f"user:{alice}",
                relation="owner_principal",
                object=f"interaction_request:ir_{suffix}",
            ),
            TupleKey(
                user=f"user:{alice}",
                relation="creator_principal",
                object=f"automation:auto_{suffix}",
            ),
            TupleKey(
                user=f"user:{bob}",
                relation="owner_principal",
                object=f"automation:auto_{suffix}",
            ),
        ]
        state_2 = authz.update_policy_tuples(writes=tuples, actor="pytest:household")
        assert state_2.policy_version == 2

        # Stage-1: Alice sees list + add on oci_core, NOT windows-only click tool
        alice_disc = discovery.discover_tools_for_agent(
            tenant_id=tenant_id,
            user_id=alice,
            agent_id=agent_id,
            instance_id=oci_core,
        )
        assert not alice_disc.failed_closed
        assert alice_disc.policy_version == 2
        assert [t.tool_id for t in alice_disc.authorized_tools] == [list_tool_id, add_tool_id]
        assert alice_disc.denied_tool_ids == (click_tool_id,)

        # Stage-1: Bob sees ONLY list_tool
        bob_disc = discovery.discover_tools_for_agent(
            tenant_id=tenant_id,
            user_id=bob,
            agent_id=agent_id,
            instance_id=oci_core,
        )
        assert [t.tool_id for t in bob_disc.authorized_tools] == [list_tool_id]
        assert bob_disc.denied_tool_ids == (add_tool_id, click_tool_id)

        # Stage-1: Outsider Eve sees nothing
        eve_disc = discovery.discover_tools_for_agent(
            tenant_id=tenant_id,
            user_id=eve,
            agent_id=agent_id,
            instance_id=oci_core,
        )
        assert eve_disc.authorized_tools == ()
        assert eve_disc.reason == "CONTEXT_DENIED"

        # Stage-1: Nonexistent agent fails closed cleanly
        missing_agent_disc = discovery.discover_tools_for_agent(
            tenant_id=tenant_id,
            user_id=alice,
            agent_id=f"missing_agent_{suffix}",
            instance_id=oci_core,
        )
        assert missing_agent_disc.authorized_tools == ()
        assert missing_agent_disc.failed_closed is True

        # Stage-2 execution checks (CON-11 concrete resource checks)
        alice_exec = authz.authorize_tool_execution(
            tenant_id=tenant_id,
            user_id=alice,
            agent_id=agent_id,
            instance_id=oci_core,
            tool=add_tool,
            target_resource_id=res_alice,
        )
        assert alice_exec.allowed is True
        assert alice_exec.policy_version == 2

        bob_shared_read = authz.authorize_tool_execution(
            tenant_id=tenant_id,
            user_id=bob,
            agent_id=agent_id,
            instance_id=oci_core,
            tool=list_tool,
            target_resource_id=res_shared,
        )
        assert bob_shared_read.allowed is True

        # Bob passed Stage-1 for list_tool, yet Stage-2 denies access to Alice's private resource
        bob_private_read = authz.authorize_tool_execution(
            tenant_id=tenant_id,
            user_id=bob,
            agent_id=agent_id,
            instance_id=oci_core,
            tool=list_tool,
            target_resource_id=res_alice,
        )
        assert bob_private_read.allowed is False
        assert bob_private_read.failed_checks == ("user_on_resource",)

        # Escalating resource relation to writer on read-only shared resource fails closed
        bob_shared_write = authz.authorize_tool_execution(
            tenant_id=tenant_id,
            user_id=bob,
            agent_id=agent_id,
            instance_id=oci_core,
            tool=list_tool,
            target_resource_id=res_shared,
            required_resource_relation="writer",
        )
        assert bob_shared_write.allowed is False
        assert bob_shared_write.failed_checks == ("user_on_resource",)

        # Cross-tenant resource spoofing fails resource_in_tenant
        bob_cross_tenant = authz.authorize_tool_execution(
            tenant_id=tenant_id,
            user_id=bob,
            agent_id=agent_id,
            instance_id=oci_core,
            tool=list_tool,
            target_resource_id=res_other,
        )
        assert bob_cross_tenant.allowed is False
        assert "resource_in_tenant" in bob_cross_tenant.failed_checks

        # Disabled tool cannot execute
        disabled_tool = list_tool.model_copy(update={"status": ToolStatus.DISABLED})
        disabled_exec = authz.authorize_tool_execution(
            tenant_id=tenant_id,
            user_id=alice,
            agent_id=agent_id,
            instance_id=oci_core,
            tool=disabled_tool,
            target_resource_id=res_alice,
        )
        assert disabled_exec.allowed is False
        assert disabled_exec.reason == "TOOL_NOT_ACTIVE"
        assert disabled_exec.failed_closed is True

        # Household privacy: private vs shared memory_unit, interaction_request, and automation creator non-inheritance
        assert authz.check(user=f"user:{alice}", relation="reader", obj=f"memory_unit:priv_{suffix}").allowed is True
        assert authz.check(user=f"user:{bob}", relation="reader", obj=f"memory_unit:priv_{suffix}").allowed is False
        assert authz.check(user=f"user:{bob}", relation="reader", obj=f"memory_unit:shared_{suffix}").allowed is True

        assert authz.check(user=f"user:{bob}", relation="responder", obj=f"interaction_request:ir_{suffix}").allowed is False
        assert authz.check(user=f"user:{bob}", relation="session_controller", obj=f"interaction_request:ir_{suffix}").allowed is False
        assert authz.check(user=f"user:{alice}", relation="session_controller", obj=f"interaction_request:ir_{suffix}").allowed is True

        assert authz.check(user=f"user:{alice}", relation="executor", obj=f"automation:auto_{suffix}").allowed is False
        assert authz.check(user=f"user:{alice}", relation="modifier", obj=f"automation:auto_{suffix}").allowed is False
        assert authz.check(user=f"user:{bob}", relation="executor", obj=f"automation:auto_{suffix}").allowed is True

        # Revoking Bob's tenant membership bumps policy_version and removes Stage-1 + Stage-2 access
        state_3 = authz.update_policy_tuples(deletes=[bob_membership], actor="pytest:revoke")
        assert state_3.policy_version == 3

        bob_after_revoke = discovery.discover_tools_for_agent(
            tenant_id=tenant_id,
            user_id=bob,
            agent_id=agent_id,
            instance_id=oci_core,
        )
        assert bob_after_revoke.authorized_tools == ()
        assert bob_after_revoke.policy_version == 3

        bob_exec_after_revoke = authz.authorize_tool_execution(
            tenant_id=tenant_id,
            user_id=bob,
            agent_id=agent_id,
            instance_id=oci_core,
            tool=list_tool,
            target_resource_id=res_shared,
        )
        assert bob_exec_after_revoke.allowed is False
        assert bob_exec_after_revoke.policy_version == 3
    finally:
        client.close()


def test_openfga_fails_closed_when_unbootstrapped_unreachable_timeout_or_malformed(
    db_pools: DatabasePools,
    m0_settings: OrbiSettings,
) -> None:
    suffix = uuid4().hex[:8]
    sample_tool = ToolDefinition(
        tool_id=f"m1_{suffix}.probe",
        tool_version="1.0.0",
        display_name="Probe",
        description="Read-only probe",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema=_EMPTY_OBJ_SCHEMA,
        output_schema=_EMPTY_OBJ_SCHEMA,
    )

    # 1. Unbootstrapped store fails closed on check, Stage-1, and Stage-2
    c_unboot, a_unboot, _, _, _, audit_unboot = _build_services(
        db_pools,
        m0_settings,
        store_name=f"m1-unboot-{suffix}",
    )
    try:
        cid_unboot = uuid4()
        chk = a_unboot.check(
            user="user:alice",
            relation="member",
            obj="tenant:hh",
            correlation_id=cid_unboot,
        )
        assert chk.allowed is False
        assert chk.failed_closed is True
        assert chk.reason == "AUTHZ_NOT_BOOTSTRAPPED"

        s1 = a_unboot.filter_authorized_tools(
            tenant_id="hh",
            user_id="alice",
            agent_id="notes_agent",
            instance_id="oci_core",
            candidate_tools=[sample_tool],
            correlation_id=cid_unboot,
        )
        assert s1.authorized_tools == ()
        assert s1.failed_closed is True
        assert s1.reason == "AUTHZ_NOT_BOOTSTRAPPED"

        s2 = a_unboot.authorize_tool_execution(
            tenant_id="hh",
            user_id="alice",
            agent_id="notes_agent",
            instance_id="oci_core",
            tool=sample_tool,
            target_resource_id="res_1",
            correlation_id=cid_unboot,
        )
        assert s2.allowed is False
        assert s2.failed_closed is True
        assert s2.reason == "AUTHZ_NOT_BOOTSTRAPPED"
    finally:
        c_unboot.close()

    # Bootstrap once against live OpenFGA so authz_policy_state row exists, then point at broken/unreachable transports
    shared_store = f"m1-failclosed-{suffix}"
    c_live, a_live, _, _, _, _ = _build_services(
        db_pools,
        m0_settings,
        store_name=shared_store,
    )
    try:
        state = a_live.bootstrap(actor="pytest:failclosed")
        assert state.policy_version == 1
    finally:
        c_live.close()

    # 2. Malformed / userset-injection inputs fail closed BEFORE issuing OpenFGA checks
    c_mal, a_mal, _, _, _, _ = _build_services(
        db_pools,
        m0_settings,
        store_name=shared_store,
    )
    try:
        bad_chk = a_mal.check(user="user:alice#admin", relation="member", obj="tenant:hh")
        assert bad_chk.allowed is False
        assert bad_chk.failed_closed is True
        assert bad_chk.reason == "INVALID_AUTHZ_INPUT"
        bad_s1 = a_mal.filter_authorized_tools(
            tenant_id="hh",
            user_id="alice#admin",
            agent_id="notes_agent",
            instance_id="oci_core",
            candidate_tools=[sample_tool],
        )
        assert bad_s1.authorized_tools == ()
        assert bad_s1.reason == "INVALID_AUTHZ_INPUT"

        bad_s2 = a_mal.authorize_tool_execution(
            tenant_id="hh",
            user_id="alice",
            agent_id="notes_agent",
            instance_id="oci_core",
            tool=sample_tool,
            target_resource_id="  ",
        )
        assert bad_s2.allowed is False
        assert bad_s2.reason == "INVALID_AUTHZ_INPUT"
    finally:
        c_mal.close()

    # 3. Unreachable closed loopback port -> ConnectError -> fail closed + audit
    closed_url = _unused_localhost_url()
    c_down, a_down, _, _, _, audit_down = _build_services(
        db_pools,
        m0_settings,
        store_name=shared_store,
        base_url=closed_url,
        timeout_seconds=0.5,
    )
    try:
        cid_down = uuid4()
        res_chk = a_down.check(
            user="user:alice",
            relation="member",
            obj="tenant:hh",
            correlation_id=cid_down,
        )
        assert res_chk.allowed is False
        assert res_chk.failed_closed is True
        assert res_chk.reason == "AUTHZ_UNAVAILABLE"

        res_s1 = a_down.filter_authorized_tools(
            tenant_id="hh",
            user_id="alice",
            agent_id="notes_agent",
            instance_id="oci_core",
            candidate_tools=[sample_tool],
            correlation_id=cid_down,
        )
        assert res_s1.authorized_tools == ()
        assert res_s1.failed_closed is True
        assert res_s1.reason == "AUTHZ_UNAVAILABLE"

        res_s2 = a_down.authorize_tool_execution(
            tenant_id="hh",
            user_id="alice",
            agent_id="notes_agent",
            instance_id="oci_core",
            tool=sample_tool,
            target_resource_id="res_1",
            correlation_id=cid_down,
        )
        assert res_s2.allowed is False
        assert res_s2.failed_closed is True
        assert res_s2.reason == "AUTHZ_UNAVAILABLE"

        events = audit_down.list_by_correlation(cid_down)
        assert len(events) == 3
        assert all(ev["outcome"] == AuditOutcome.FAILURE.value for ev in events)
        assert all(ev["details"]["reason"] == "AUTHZ_UNAVAILABLE" for ev in events)
    finally:
        c_down.close()

    # 4. Simulated ReadTimeout, HTTP 500, and partial batch-check error all fail closed
    def _timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("simulated openfga timeout", request=request)

    def _http_500_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"code": "internal_error", "message": "boom"})

    def _partial_batch_error_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "result": {
                    "c0": {"allowed": True},
                    "c1": {"error": {"message": "partial evaluation failure"}},
                }
            },
        )

    for transport in (
        httpx.MockTransport(_timeout_handler),
        httpx.MockTransport(_http_500_handler),
        httpx.MockTransport(_partial_batch_error_handler),
    ):
        c_mock, a_mock, _, _, _, _ = _build_services(
            db_pools,
            m0_settings,
            store_name=shared_store,
            transport=transport,
        )
        try:
            stage2 = a_mock.authorize_tool_execution(
                tenant_id="hh",
                user_id="alice",
                agent_id="notes_agent",
                instance_id="oci_core",
                tool=sample_tool,
                target_resource_id="res_1",
            )
            assert stage2.allowed is False
            assert stage2.failed_closed is True
            assert stage2.reason == "AUTHZ_UNAVAILABLE"
        finally:
            c_mock.close()
