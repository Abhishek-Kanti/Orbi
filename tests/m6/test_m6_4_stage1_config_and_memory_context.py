"""M6.4 Stage 1 tests: Memory integration settings and bounded MemoryContextAssembler."""

from __future__ import annotations

import json
from uuid import uuid4

import pytest
from pydantic import ValidationError

from orbi.config import OrbiSettings
from orbi.modules.mod04_runtime import (
    MemoryContextAssembler,
    MemoryContextBudget,
    MemoryContextStatus,
)


def _sample_memory(
    *,
    mid: str | None = None,
    summary: str = "Employer history",
    content: str = "Alice worked at AlphaCorp as a senior platform engineer.",
    visibility_scope: str = "private_user",
    trust_tier: str = "user_explicit",
    source_provenance: str | None = "telegram:msg-101",
    corroborating_provenance: list[str] | None = None,
    valid_from: str = "2022-01-01T00:00:00+00:00",
    valid_to: str | None = "2024-12-01T00:00:00+00:00",
    recorded_from: str = "2022-01-02T00:00:00+00:00",
    recorded_to: str | None = None,
    score: float = 0.0325,
    rank: int = 1,
    contributing_branches: list[str] | None = None,
    extra: dict | None = None,
) -> dict:
    item = {
        "memory_unit_id": mid or str(uuid4()),
        "summary": summary,
        "content": content,
        "visibility_scope": visibility_scope,
        "subject_entity_ids": ["person:alice"],
        "trust_tier": trust_tier,
        "confidence": 0.95,
        "confirmation_count": 2,
        "resolution_origin": "CREATE",
        "valid_from": valid_from,
        "valid_to": valid_to,
        "recorded_from": recorded_from,
        "recorded_to": recorded_to,
        "score": score,
        "rank": rank,
        "contributing_branches": contributing_branches or ["fts", "vector"],
        "branch_ranks": {"fts": 1, "vector": 2},
        "source_provenance": source_provenance,
        "corroborating_provenance": corroborating_provenance if corroborating_provenance is not None else ["chat:turn-5"],
    }
    if extra:
        item.update(extra)
    return item


def test_m6_4_stage1_config_defaults_and_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify `memory_tools_enabled` defaults to False and memory context budget settings validate bounds."""
    monkeypatch.delenv("ORBI_MEMORY_TOOLS_ENABLED", raising=False)
    monkeypatch.delenv("ORBI_MEMORY_CONTEXT_MAX_RESULTS", raising=False)
    monkeypatch.delenv("ORBI_MEMORY_CONTEXT_MAX_CHARS", raising=False)
    monkeypatch.delenv("ORBI_MEMORY_CONTEXT_MAX_APPROX_TOKENS", raising=False)
    monkeypatch.delenv("ORBI_MEMORY_CONTEXT_MAX_ITEM_CHARS", raising=False)

    settings = OrbiSettings(_env_file=None)
    assert settings.memory_tools_enabled is False
    assert settings.memory_context_max_results == 5
    assert settings.memory_context_max_chars == 3000
    assert settings.memory_context_max_approx_tokens == 750
    assert settings.memory_context_max_item_chars == 600

    budget = MemoryContextBudget.from_settings(settings)
    assert budget.max_results == 5
    assert budget.effective_max_chars == 3000

    # Explicit opt-in via ORBI_MEMORY_TOOLS_ENABLED
    monkeypatch.setenv("ORBI_MEMORY_TOOLS_ENABLED", "true")
    monkeypatch.setenv("ORBI_MEMORY_CONTEXT_MAX_RESULTS", "3")
    monkeypatch.setenv("ORBI_MEMORY_CONTEXT_MAX_CHARS", "1200")
    monkeypatch.setenv("ORBI_MEMORY_CONTEXT_MAX_APPROX_TOKENS", "200")
    opt_in = OrbiSettings(_env_file=None)
    assert opt_in.memory_tools_enabled is True
    opt_budget = MemoryContextBudget.from_settings(opt_in)
    assert opt_budget.max_results == 3
    # Stricter of max_chars (1200) and max_approx_tokens * 4 (800) wins!
    assert opt_budget.effective_max_chars == 800

    # Out-of-range bounds rejected cleanly.
    with pytest.raises(ValidationError):
        OrbiSettings(_env_file=None, memory_context_max_results=0)
    with pytest.raises(ValidationError):
        OrbiSettings(_env_file=None, memory_context_max_chars=100)
    with pytest.raises(ValidationError):
        OrbiSettings(_env_file=None, memory_context_max_approx_tokens=10)
    with pytest.raises(ValidationError):
        OrbiSettings(_env_file=None, memory_context_max_item_chars=20)


def test_m6_4_stage1_assembler_preserves_provenance_metadata_and_graph_context() -> None:
    """Verify OK assembly preserves provenance, trust tier, visibility, bitemporal metadata, and graph_context."""
    m1 = _sample_memory(
        visibility_scope="shared_tenant",
        trust_tier="system_verified",
        source_provenance="telegram:msg-42",
        corroborating_provenance=["telegram:msg-99", "tool:memory.remember"],
        contributing_branches=["fts", "vector", "graph", "temporal"],
    )
    raw = {
        "temporal_mode": "HISTORICAL",
        "count": 1,
        "failed_closed": False,
        "degraded": False,
        "degraded_branches": [],
        "activated_branches": ["fts", "vector", "graph", "temporal"],
        "reranker": "noop",
        "reason": "OK",
        "graph_context": {
            "entities": [
                {
                    "entity_id": "person:priya",
                    "entity_type": "person",
                    "labels": ["Priya"],
                    "source_memory_unit_ids": [m1["memory_unit_id"]],
                }
            ],
            "paths": [
                {
                    "entity_ids": ["person:priya", "person:ramesh", "item:kitchen_sink"],
                    "predicates": ["recommended", "fixed"],
                    "source_memory_unit_ids": [m1["memory_unit_id"]],
                }
            ],
        },
        "memories": [m1],
    }

    assembler = MemoryContextAssembler(MemoryContextBudget())
    assembled = assembler.assemble_from_search_output(raw)
    assert assembled.status == MemoryContextStatus.OK
    assert assembled.included_count == 1
    assert assembled.omitted_count == 0
    assert assembled.dropped_unsafe_count == 0
    assert assembled.truncated is False
    assert assembled.degraded is False
    assert assembled.char_count <= assembler.budget.effective_max_chars
    assert assembled.approx_tokens <= assembler.budget.max_approx_tokens

    parsed = json.loads(assembled.serialized_text)
    assert parsed["status"] == "OK"
    assert parsed["temporal_mode"] == "HISTORICAL"
    mem = parsed["memories"][0]
    assert mem["memory_unit_id"] == m1["memory_unit_id"]
    assert mem["visibility_scope"] == "shared_tenant"
    assert mem["trust_tier"] == "system_verified"
    assert mem["source_provenance"] == "telegram:msg-42"
    assert mem["corroborating_provenance"] == ["telegram:msg-99", "tool:memory.remember"]
    assert mem["valid_from"] == "2022-01-01T00:00:00+00:00"
    assert mem["valid_to"] == "2024-12-01T00:00:00+00:00"
    assert mem["recorded_from"] == "2022-01-02T00:00:00+00:00"
    assert mem["recorded_to"] is None
    assert mem["contributing_branches"] == ["fts", "vector", "graph", "temporal"]
    assert parsed["graph_context"]["paths"][0]["predicates"] == ["recommended", "fixed"]


def test_m6_4_stage1_assembler_enforces_count_item_and_total_char_token_budgets() -> None:
    """Verify strict in-code caps on max_results, max_item_chars, max_total_chars, and max_approx_tokens."""
    long_text = "Detailed engineering architecture note about distributed PostgreSQL indexing. " * 25
    items = [
        _sample_memory(
            summary=f"Note {i}",
            content=f"Item-{i}: {long_text}",
            rank=i + 1,
            score=0.05 - i * 0.005,
        )
        for i in range(8)
    ]
    raw = {
        "temporal_mode": "CURRENT",
        "count": len(items),
        "failed_closed": False,
        "degraded": False,
        "degraded_branches": [],
        "activated_branches": ["fts", "vector"],
        "reason": "OK",
        "memories": items,
    }

    # 1. max_results cap (3) + per-item cap (160)
    budget_count = MemoryContextBudget(
        max_results=3,
        max_total_chars=4000,
        max_approx_tokens=1000,
        max_item_chars=160,
    )
    res_count = MemoryContextAssembler(budget_count).assemble_from_search_output(raw)
    assert res_count.included_count == 3
    assert res_count.omitted_count == 5
    assert res_count.truncated is True
    assert res_count.char_count <= budget_count.effective_max_chars
    for mem in res_count.payload["memories"]:
        combined = (mem["summary"] or "") + (mem["content"] or "")
        assert len(combined) <= 160
        assert mem["content"].endswith("...")

    # 2. Tight approx-token cap (220 tokens -> 880 chars) caps serialized length strictly <= 880 chars!
    budget_tight = MemoryContextBudget(
        max_results=5,
        max_total_chars=3000,
        max_approx_tokens=220,
        max_item_chars=300,
    )
    res_tight = MemoryContextAssembler(budget_tight).assemble_from_search_output(raw)
    assert budget_tight.effective_max_chars == 880
    assert res_tight.char_count <= 880
    assert res_tight.approx_tokens <= 220
    assert 1 <= res_tight.included_count < 5
    assert res_tight.omitted_count == len(items) - res_tight.included_count
    assert res_tight.truncated is True


def test_m6_4_stage1_assembler_distinguishes_empty_degraded_authz_and_drops_unsafe_items() -> None:
    """Verify distinct EMPTY, DEGRADED, AUTHZ_UNAVAILABLE, AUTHZ_DENIED states and unsafe item filtering."""
    assembler = MemoryContextAssembler(MemoryContextBudget())

    # 1. Clean EMPTY
    res_empty = assembler.assemble_from_search_output(
        {
            "temporal_mode": "CURRENT",
            "count": 0,
            "failed_closed": False,
            "degraded": False,
            "degraded_branches": [],
            "activated_branches": ["fts", "vector"],
            "reason": "OK",
            "memories": [],
        }
    )
    assert res_empty.status == MemoryContextStatus.EMPTY
    assert res_empty.included_count == 0
    assert res_empty.degraded is False

    # 2. DEGRADED (even with 0 results -> MUST be DEGRADED, never clean EMPTY!)
    res_deg_zero = assembler.assemble_from_search_output(
        {
            "temporal_mode": "CURRENT",
            "count": 0,
            "failed_closed": False,
            "degraded": True,
            "degraded_branches": ["vector"],
            "activated_branches": ["fts", "vector"],
            "reason": "DEGRADED_BRANCHES:vector",
            "memories": [],
        }
    )
    assert res_deg_zero.status == MemoryContextStatus.DEGRADED
    assert res_deg_zero.degraded is True
    assert res_deg_zero.degraded_branches == ("vector",)

    # 3. DEGRADED with surviving authorized memory
    good = _sample_memory(content="Surviving FTS match")
    res_deg_partial = assembler.assemble_from_search_output(
        {
            "temporal_mode": "CURRENT",
            "count": 1,
            "failed_closed": False,
            "degraded": True,
            "degraded_branches": ["vector"],
            "activated_branches": ["fts", "vector"],
            "reason": "DEGRADED_BRANCHES:vector",
            "memories": [good],
        }
    )
    assert res_deg_partial.status == MemoryContextStatus.DEGRADED
    assert res_deg_partial.included_count == 1
    assert res_deg_partial.payload["memories"][0]["memory_unit_id"] == good["memory_unit_id"]

    # 4. failed_closed=True MUST NEVER become EMPTY — produces AUTHZ_UNAVAILABLE / AUTHZ_DENIED!
    res_fc = assembler.assemble_from_search_output(
        {
            "temporal_mode": "CURRENT",
            "count": 0,
            "failed_closed": True,
            "reason": "OPENFGA_UNAVAILABLE",
            "memories": [good],
        }
    )
    assert res_fc.status == MemoryContextStatus.AUTHZ_UNAVAILABLE
    assert res_fc.included_count == 0
    assert res_fc.payload["memories_checked"] is False
    assert "memories" not in res_fc.payload

    res_denied = assembler.assemble_authz_error(
        error_code="MEMORY_AUTHZ_DENIED",
        detail="Actor lacks reader permission",
        retry_exhausted=False,
    )
    assert res_denied.status == MemoryContextStatus.AUTHZ_DENIED
    assert res_denied.payload["memories_checked"] is False

    res_unavail = assembler.assemble_authz_error(
        error_code="MEMORY_AUTHZ_UNAVAILABLE",
        detail="OpenFGA unreachable",
        retry_exhausted=True,
    )
    assert res_unavail.status == MemoryContextStatus.AUTHZ_UNAVAILABLE
    assert res_unavail.payload["retry_exhausted"] is True

    # 5. Defense-in-depth drops tombstoned, quarantined, ambiguous, scrubbed, and malformed entries;
    # preserves identical content in distinct private vs shared memory_unit_ids!
    same_text = "Shared vs private identical content check."
    m_priv = _sample_memory(content=same_text, visibility_scope="private_user")
    m_shared = _sample_memory(content=same_text, visibility_scope="shared_tenant")
    unsafe_items = [
        _sample_memory(extra={"deletion_state": "PENDING_PROPAGATION"}),
        _sample_memory(extra={"status": "PENDING_CLARIFICATION"}),
        _sample_memory(extra={"quarantined": True}),
        _sample_memory(extra={"is_ambiguous": True}),
        _sample_memory(content="", summary=""),
        {"memory_unit_id": "not-a-uuid", "content": "bad id"},
    ]
    res_filtered = assembler.assemble_from_search_output(
        {
            "temporal_mode": "CURRENT",
            "count": len(unsafe_items) + 2,
            "failed_closed": False,
            "degraded": False,
            "memories": [m_priv, *unsafe_items, m_shared],
        }
    )
    assert res_filtered.status == MemoryContextStatus.OK
    assert res_filtered.included_count == 2
    assert res_filtered.dropped_unsafe_count == len(unsafe_items)
    assert [m["memory_unit_id"] for m in res_filtered.payload["memories"]] == [
        m_priv["memory_unit_id"],
        m_shared["memory_unit_id"],
    ]
