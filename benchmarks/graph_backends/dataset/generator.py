"""Deterministic, zero-plaintext synthetic graph dataset generator for Orbi M6.8.

Produces canonical, byte-identical JSONL/JSON artifacts for three scale tiers
(``S10K``, ``S100K``, ``S500K``) using ``ORBI_BENCH_SEED = 20261214`` and strictly
local seeded RNG instances (never mutating Python's global ``random`` state).

Every generated artifact adheres to:
- Orbi's multi-source provenance model (per-unit entity assertions with Option 1A
  structural provenance and per-unit bitemporal edge sources).
- Orbi's canonical ontology (``ontology.py`` v1.0.0: 11 entity types, 17 predicates)
  and production enums (``VisibilityScope``, ``DeletionState``).
- Zero plaintext memory content, summaries, or raw provenance strings.
- Atomic staged directory publication validated from disk before completion.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import time
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID

from orbi.modules.mod10_memory.models import DeletionState, VisibilityScope
from orbi.modules.mod10_memory.ontology import (
    CANONICAL_ENTITY_TYPES,
    CANONICAL_PREDICATES,
    ONTOLOGY_VERSION,
)

ORBI_BENCH_SEED: int = 20261214
DATASET_SCHEMA_VERSION: str = "1.0.0"
WORKLOAD_TAXONOMY_VERSION: str = "m6.8-v2"

FORBIDDEN_PLAINTEXT_KEYS: frozenset[str] = frozenset(
    {
        "content",
        "summary",
        "source_provenance",
        "corroborating_provenance",
        "unit_content",
        "unit_summary",
        "raw_text",
        "plaintext",
        "prompt",
        "prompts",
        "messages",
        "document_content",
        "memory_content",
    }
)

ARTIFACT_FILENAMES: tuple[str, ...] = (
    "tenants_users.jsonl",
    "units_meta.jsonl",
    "snapshots.jsonl",
    "workload_queries.json",
)

# Canonical entity types & realistic Brain weights (validated against ontology.py).
_WEIGHTED_ENTITY_TYPES: tuple[tuple[str, float], ...] = (
    ("artifact", 0.25),
    ("event", 0.18),
    ("person", 0.14),
    ("topic", 0.12),
    ("project", 0.10),
    ("commitment", 0.06),
    ("decision", 0.05),
    ("organization", 0.04),
    ("place", 0.03),
    ("preference", 0.02),
    ("asset", 0.01),
)

# Canonical predicates & Zipfian weights (validated against ontology.py).
_WEIGHTED_PREDICATES: tuple[tuple[str, float], ...] = (
    ("references", 0.22),
    ("attended", 0.14),
    ("authored", 0.12),
    ("related_to", 0.11),
    ("decided_in", 0.08),
    ("affects", 0.07),
    ("assigned_to", 0.06),
    ("depends_on", 0.05),
    ("member_of", 0.04),
    ("works_at", 0.03),
    ("owns", 0.02),
    ("supersedes_decision", 0.02),
    ("located_in", 0.012),
    ("lives_in", 0.010),
    ("prefers", 0.008),
    ("parent_of", 0.005),
    ("spouse_of", 0.005),
)

assert frozenset(t for t, _ in _WEIGHTED_ENTITY_TYPES) == CANONICAL_ENTITY_TYPES
assert frozenset(p for p, _ in _WEIGHTED_PREDICATES) == CANONICAL_PREDICATES

_ENTITY_TYPE_LIST: tuple[str, ...] = tuple(t for t, _ in _WEIGHTED_ENTITY_TYPES)
_ENTITY_TYPE_CUM_WEIGHTS: tuple[float, ...] = tuple(
    sum(w for _, w in _WEIGHTED_ENTITY_TYPES[: i + 1]) for i in range(len(_WEIGHTED_ENTITY_TYPES))
)
_PREDICATE_LIST: tuple[str, ...] = tuple(p for p, _ in _WEIGHTED_PREDICATES)
_PREDICATE_CUM_WEIGHTS: tuple[float, ...] = tuple(
    sum(w for _, w in _WEIGHTED_PREDICATES[: i + 1]) for i in range(len(_WEIGHTED_PREDICATES))
)
_PREDICATE_TO_IDX: dict[str, int] = {p: i for i, p in enumerate(_PREDICATE_LIST)}

# Static synthetic non-PII vocabularies for structured labels & typed attributes.
_DOMAINS: tuple[str, ...] = (
    "engineering",
    "finance",
    "operations",
    "household",
    "research",
    "travel",
    "health",
    "product",
)
_PRIORITIES: tuple[str, ...] = ("low", "medium", "high", "critical")
_STATUSES: tuple[str, ...] = ("active", "planned", "review", "archived")
_ROLES: tuple[str, ...] = ("lead", "contributor", "stakeholder", "observer")
_SOURCE_KINDS: tuple[str, ...] = ("explicit", "calendar_sync", "doc_index", "chat_extract")
_CODEWORDS: tuple[str, ...] = (
    "apollo",
    "beacon",
    "cedar",
    "delta",
    "ember",
    "falcon",
    "granite",
    "harbor",
    "ivory",
    "jasper",
    "kestrel",
    "lumen",
    "meridian",
    "nimbus",
    "obsidian",
    "polaris",
    "quartz",
    "ridge",
    "solstice",
    "timber",
    "umbra",
    "vertex",
    "willow",
    "zenith",
)
_BASE_EPOCH_UTC = datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


class DatasetTier(StrEnum):
    """Canonical M6.8 scale tiers."""

    S10K = "S10K"
    S100K = "S100K"
    S500K = "S500K"


@dataclass(frozen=True)
class TierSpec:
    """Exact target cardinalities for one M6.8 dataset tier."""

    tier: DatasetTier
    tier_code: int
    target_edges: int
    target_entities: int
    target_tenants: int
    active_units: int
    retired_units: int
    tombstoned_units: int
    hub_degree_min: int
    hub_degree_max: int

    @property
    def total_units(self) -> int:
        return self.active_units + self.retired_units + self.tombstoned_units


TIER_SPECS: dict[DatasetTier, TierSpec] = {
    DatasetTier.S10K: TierSpec(
        tier=DatasetTier.S10K,
        tier_code=1,
        target_edges=10_000,
        target_entities=2_500,
        target_tenants=5,
        active_units=4_000,
        retired_units=400,
        tombstoned_units=200,
        hub_degree_min=150,
        hub_degree_max=400,
    ),
    DatasetTier.S100K: TierSpec(
        tier=DatasetTier.S100K,
        tier_code=2,
        target_edges=100_000,
        target_entities=22_000,
        target_tenants=15,
        active_units=35_000,
        retired_units=3_500,
        tombstoned_units=1_750,
        hub_degree_min=500,
        hub_degree_max=2_000,
    ),
    DatasetTier.S500K: TierSpec(
        tier=DatasetTier.S500K,
        tier_code=3,
        target_edges=500_000,
        target_entities=100_000,
        target_tenants=30,
        active_units=160_000,
        retired_units=16_000,
        tombstoned_units=8_000,
        hub_degree_min=1_500,
        hub_degree_max=5_000,
    ),
}


def get_tier_spec(tier: DatasetTier | str) -> TierSpec:
    """Resolve ``TierSpec`` from enum or case-insensitive string."""
    if isinstance(tier, DatasetTier):
        return TIER_SPECS[tier]
    normalized = str(tier).strip().upper()
    try:
        return TIER_SPECS[DatasetTier(normalized)]
    except ValueError as exc:
        raise ValueError(
            f"Unknown dataset tier {tier!r}; expected one of {[t.value for t in DatasetTier]}"
        ) from exc


@dataclass(frozen=True)
class ArtifactMeta:
    """Metadata and SHA-256 digest for one serialized dataset file."""

    filename: str
    sha256: str
    size_bytes: int
    record_count: int


@dataclass(frozen=True)
class GenerationResult:
    """Summary returned by ``generate_dataset`` after atomic publication."""

    output_dir: Path
    tier: DatasetTier
    seed: int
    schema_version: str
    counts: dict[str, int]
    artifacts: dict[str, ArtifactMeta]
    manifest_sha256: str
    generation_seconds: float
    validation_seconds: float
    validated: bool


# Deterministic kind codes packed into structured RFC-4122 UUIDs.
_KIND_TENANT = 1
_KIND_USER = 2
_KIND_UNIT = 3
_KIND_EDGE = 4
_KIND_FIXTURE_UNIT = 6
_KIND_FIXTURE_EDGE = 7


def _deterministic_uuid(
    *,
    seed: int,
    tier_code: int,
    kind_code: int,
    tenant_idx: int,
    item_idx: int,
) -> UUID:
    """Construct a mathematically collision-free, monotonically sortable RFC-4122 UUID.

    Bit layout (big-endian 128-bit integer):
    - bits 127..96: magic ``0x0B160800`` | ``(tier_code << 4)`` | ``kind_code``
    - bits  95..64: ``seed & 0xFFFFFFFF``
    - bits  63..48: version-5 nibble ``0x5000`` | ``(tenant_idx & 0x0FFF)``
    - bits  47..0 : RFC-4122 variant ``0x800000000000`` | ``(item_idx & 0x3FFFFFFFFFFF)``
    """
    if not (0 <= tenant_idx < 4096):
        raise ValueError(f"tenant_idx out of range: {tenant_idx}")
    if not (0 <= item_idx < (1 << 46)):
        raise ValueError(f"item_idx out of range: {item_idx}")
    word0 = 0x0B160800 | ((tier_code & 0x0F) << 4) | (kind_code & 0x0F)
    word1 = seed & 0xFFFFFFFF
    word2 = 0x5000 | (tenant_idx & 0x0FFF)
    word3 = 0x800000000000 | (item_idx & 0x3FFFFFFFFFFF)
    value = (word0 << 96) | (word1 << 64) | (word2 << 48) | word3
    return UUID(int=value)


def _scoped_rng(seed: int, tier_name: str, scope: str, tenant_idx: int = 0) -> random.Random:
    """Create an isolated local ``random.Random`` derived deterministically via SHA-256."""
    digest = hashlib.sha256(f"{seed}:{tier_name}:{scope}:{tenant_idx}".encode("utf-8")).digest()
    return random.Random(int.from_bytes(digest[:8], "big"))


def _canonical_json(obj: Any) -> str:
    """Serialize ``obj`` to deterministic compact UTF-8 JSON with sorted keys."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _allocate_skewed_counts(total: int, num_tenants: int, minimum_per_tenant: int) -> list[int]:
    """Allocate ``total`` across ``num_tenants`` with M6.8 Zipfian skew (~35% whale, ~25% #2-#3).

    Guarantees ``sum(result) == total`` and every entry ``>= minimum_per_tenant``.
    """
    if num_tenants < 1:
        raise ValueError("num_tenants must be >= 1")
    if total < num_tenants * minimum_per_tenant:
        raise ValueError(f"total={total} too small for {num_tenants} * {minimum_per_tenant}")

    if num_tenants == 1:
        return [total]

    # Monotonically decreasing Zipfian skew with ~35% whale tenant.
    # For N >= 11 (S100K=15, S500K=30), tenants 1..2 hold ~25% combined (14% + 11%)
    # and the remaining 40% decays strictly monotonically below 11%.
    # For 4 <= N <= 10 (S10K=5), distribute the remaining 65% via strict Zipf decay
    # so tenant sizes stay strictly monotonically decreasing (whale > medium > small).
    weights: list[float] = []
    if num_tenants == 2:
        weights = [0.65, 0.35]
    elif num_tenants == 3:
        weights = [0.45, 0.32, 0.23]
    elif num_tenants <= 10:
        weights = [0.35]
        rem_raw = [1.0 / ((i + 1) ** 0.75) for i in range(num_tenants - 1)]
        rem_sum = sum(rem_raw)
        weights.extend(0.65 * (w / rem_sum) for w in rem_raw)
    else:
        weights = [0.35, 0.14, 0.11]
        rem_count = num_tenants - 3
        rem_raw = [1.0 / ((i + 1) ** 0.65) for i in range(rem_count)]
        rem_sum = sum(rem_raw)
        weights.extend(0.40 * (w / rem_sum) for w in rem_raw)

    base = [minimum_per_tenant] * num_tenants
    distributable = total - sum(base)
    raw_alloc = [distributable * w for w in weights]
    floors = [int(x) for x in raw_alloc]
    remainder = distributable - sum(floors)
    # Deterministic largest-remainder rounding broken by lowest tenant index.
    order = sorted(range(num_tenants), key=lambda idx: (-(raw_alloc[idx] - floors[idx]), idx))
    for idx in order[:remainder]:
        floors[idx] += 1
    return [b + f for b, f in zip(base, floors, strict=True)]


def _pick_weighted_index(rng: random.Random, cum_weights: tuple[float, ...]) -> int:
    r = rng.random() * cum_weights[-1]
    for idx, cw in enumerate(cum_weights):
        if r <= cw:
            return idx
    return len(cum_weights) - 1


def _sample_power_law_index(rng: random.Random, n: int, exponent: float = 2.3) -> int:
    if n <= 1:
        return 0
    return min(n - 1, int(n * (rng.random() ** exponent)))


class _HashingJsonlWriter:
    """Streaming UTF-8 JSONL writer tracking SHA-256, byte count, and record count."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._fp = path.open("wb")
        self._hasher = hashlib.sha256()
        self._size = 0
        self._count = 0

    def write_record(self, obj: Mapping[str, Any]) -> None:
        raw = (_canonical_json(obj) + "\n").encode("utf-8")
        self._fp.write(raw)
        self._hasher.update(raw)
        self._size += len(raw)
        self._count += 1

    def close(self) -> ArtifactMeta:
        self._fp.flush()
        self._fp.close()
        return ArtifactMeta(
            filename=self._path.name,
            sha256=self._hasher.hexdigest(),
            size_bytes=self._size,
            record_count=self._count,
        )


def _write_json_artifact(path: Path, obj: Any, *, record_count: int) -> ArtifactMeta:
    raw = (_canonical_json(obj) + "\n").encode("utf-8")
    path.write_bytes(raw)
    return ArtifactMeta(
        filename=path.name,
        sha256=hashlib.sha256(raw).hexdigest(),
        size_bytes=len(raw),
        record_count=record_count,
    )


def _build_tenant_topology(
    *,
    tenant_idx: int,
    spec: TierSpec,
    num_entities: int,
    num_edges: int,
    rng: random.Random,
) -> tuple[
    list[tuple[str, str, str, str, str]],  # (entity_id, entity_type, canonical_key, domain, label_base)
    list[tuple[int, int, int]],  # edges: (u_idx, pred_idx, v_idx)
    dict[str, Any],  # topology landmarks for query fixtures
]:
    """Generate entities and exact ``num_edges`` unique directed edges for one tenant."""
    entities: list[tuple[str, str, str, str, str]] = []
    # Guarantee all 11 canonical entity types appear at least once in every tenant,
    # placing hub-realistic entity types (person, organization, project) in the lowest slots.
    _seeded_type_order: tuple[str, ...] = (
        "person",
        "organization",
        "project",
        "event",
        "artifact",
        "topic",
        "decision",
        "commitment",
        "place",
        "preference",
        "asset",
    )
    for local_idx in range(num_entities):
        if local_idx < len(_seeded_type_order):
            etype = _seeded_type_order[local_idx]
        else:
            etype = _ENTITY_TYPE_LIST[_pick_weighted_index(rng, _ENTITY_TYPE_CUM_WEIGHTS)]
        domain = _DOMAINS[(local_idx + tenant_idx) % len(_DOMAINS)]
        codeword = _CODEWORDS[(local_idx * 3 + tenant_idx * 5) % len(_CODEWORDS)]
        eid = f"{etype}:t{tenant_idx:02d}_{local_idx:06d}"
        ckey = f"{etype}_{domain}_{codeword}_t{tenant_idx:02d}_{local_idx:06d}"
        label_base = f"{etype.capitalize()} {codeword.capitalize()} {domain.capitalize()} {local_idx:05d}"
        entities.append((eid, etype, ckey, domain, label_base))

    # Partition entities: giant component (~85%), disconnected clusters (~10%), isolated (~5%).
    n_isolated = max(2, round(0.05 * num_entities))
    n_disconn = max(8, round(0.10 * num_entities))
    if n_isolated + n_disconn >= num_entities - 20:
        n_isolated = max(1, num_entities // 20)
        n_disconn = max(4, num_entities // 10)
    n_giant = num_entities - n_isolated - n_disconn

    n_hubs = max(2, round(0.002 * num_entities))
    n_hubs = min(n_hubs, max(2, n_giant // 10))
    n_connectors = max(4, round(0.10 * n_giant))
    n_connectors = min(n_connectors, max(4, n_giant - n_hubs - 4))
    leaf_start = n_hubs + n_connectors

    edges: list[tuple[int, int, int]] = []
    seen_triples: set[tuple[int, int, int]] = set()
    out_adj: dict[int, list[int]] = defaultdict(list)
    degree_count: list[int] = [0] * num_entities

    def _add_edge(u: int, pred_idx: int, v: int) -> bool:
        if u == v:
            return False
        triple = (u, pred_idx, v)
        if triple in seen_triples:
            return False
        seen_triples.add(triple)
        edges.append(triple)
        out_adj[u].append(v)
        degree_count[u] += 1
        degree_count[v] += 1
        return True

    # Phase 1: Explicit 2-, 3-, 4-, and 5-hop cycles in the giant component (for W-B3 & W-C3).
    p_related = _PREDICATE_TO_IDX["related_to"]
    p_depends = _PREDICATE_TO_IDX["depends_on"]
    p_refs = _PREDICATE_TO_IDX["references"]
    p_decided = _PREDICATE_TO_IDX["decided_in"]
    p_affects = _PREDICATE_TO_IDX["affects"]

    cycle_seeds: list[int] = []
    path_pairs: list[tuple[int, int]] = []
    c_base = min(n_hubs, max(0, n_giant - 16))
    if c_base + 14 < n_giant:
        # 2-cycle
        _add_edge(c_base, p_related, c_base + 1)
        _add_edge(c_base + 1, p_related, c_base)
        # 3-cycle
        _add_edge(c_base + 2, p_depends, c_base + 3)
        _add_edge(c_base + 3, p_depends, c_base + 4)
        _add_edge(c_base + 4, p_depends, c_base + 2)
        # 4-cycle
        _add_edge(c_base + 5, p_refs, c_base + 6)
        _add_edge(c_base + 6, p_decided, c_base + 7)
        _add_edge(c_base + 7, p_affects, c_base + 8)
        _add_edge(c_base + 8, p_refs, c_base + 5)
        # 5-cycle
        _add_edge(c_base + 9, p_depends, c_base + 10)
        _add_edge(c_base + 10, p_affects, c_base + 11)
        _add_edge(c_base + 11, p_decided, c_base + 12)
        _add_edge(c_base + 12, p_refs, c_base + 13)
        _add_edge(c_base + 13, p_depends, c_base + 9)

        cycle_seeds = [c_base, c_base + 2, c_base + 5, c_base + 9]
        path_pairs = [
            (c_base + 5, c_base + 8),
            (c_base + 9, c_base + 12),
            (c_base + 9, c_base + 13),
        ]

    # Phase 2: Ensure all 17 canonical predicates appear at least once per tenant.
    for p_idx in range(len(_PREDICATE_LIST)):
        if len(edges) >= num_edges:
            break
        u = p_idx % n_giant
        v = (p_idx + 1) % n_giant
        _add_edge(u, p_idx, v)

    # Phase 3: Giant-component spanning backbone (connects every node in [0, n_giant)).
    for node in range(1, n_giant):
        if len(edges) >= num_edges:
            break
        if node < n_hubs:
            parent = node - 1
        elif node < leaf_start:
            parent = rng.randrange(0, node)
        else:
            r = rng.random()
            if r < 0.30:
                parent = rng.randrange(0, n_hubs)
            elif r < 0.75:
                parent = rng.randrange(n_hubs, leaf_start)
            else:
                parent = rng.randrange(0, node)
        pred_idx = _pick_weighted_index(rng, _PREDICATE_CUM_WEIGHTS)
        if rng.random() < 0.5:
            _add_edge(parent, pred_idx, node)
        else:
            _add_edge(node, pred_idx, parent)

    # Phase 4: Disconnected small clusters in [n_giant, n_giant + n_disconn).
    disconn_start = n_giant
    disconn_end = n_giant + n_disconn
    cluster_cursor = disconn_start
    cluster_anchors: list[int] = []
    while cluster_cursor + 3 <= disconn_end and len(edges) < num_edges:
        c_size = min(rng.randint(4, 8), disconn_end - cluster_cursor)
        if c_size < 3:
            break
        cluster_anchors.append(cluster_cursor)
        for offset in range(c_size - 1):
            if len(edges) >= num_edges:
                break
            p_idx = _pick_weighted_index(rng, _PREDICATE_CUM_WEIGHTS)
            _add_edge(cluster_cursor + offset, p_idx, cluster_cursor + offset + 1)
        # Close one chord inside the cluster for local density.
        if len(edges) < num_edges and c_size >= 4:
            p_idx = _pick_weighted_index(rng, _PREDICATE_CUM_WEIGHTS)
            _add_edge(cluster_cursor + c_size - 1, p_idx, cluster_cursor)
        cluster_cursor += c_size

    # Phase 5: Explicit supernode hub attachment inside giant component.
    # Combined incident degree (in + out) is strictly bounded by spec.hub_degree_max.
    max_possible_hub_deg = min(
        spec.hub_degree_max,
        max(32, int(num_edges * 0.20)),
        (n_giant - 1) * 2,
    )
    if tenant_idx == 0:
        # Whale tenant primary hub lands firmly inside [spec.hub_degree_min, spec.hub_degree_max].
        desired_primary = int(
            spec.hub_degree_min + 0.65 * (spec.hub_degree_max - spec.hub_degree_min)
        )
        target_primary_hub_deg = min(
            max_possible_hub_deg,
            max(spec.hub_degree_min, desired_primary),
        )
    else:
        target_primary_hub_deg = min(
            max_possible_hub_deg,
            max(min(spec.hub_degree_min, max_possible_hub_deg), int(num_edges * 0.08)),
        )

    hub_targets: list[int] = [
        target_primary_hub_deg if h_idx == 0 else max(24, target_primary_hub_deg // (h_idx + 1))
        for h_idx in range(n_hubs)
    ]
    for h_idx in range(n_hubs):
        if len(edges) >= num_edges:
            break
        h_target = min(spec.hub_degree_max, hub_targets[h_idx])
        attempts = 0
        max_attempts = h_target * 4 + 64
        while degree_count[h_idx] < h_target and len(edges) < num_edges and attempts < max_attempts:
            attempts += 1
            other = rng.randrange(0, n_giant)
            if other == h_idx:
                continue
            if degree_count[other] >= spec.hub_degree_max:
                continue
            p_idx = _pick_weighted_index(rng, _PREDICATE_CUM_WEIGHTS)
            if rng.random() < 0.55:
                _add_edge(h_idx, p_idx, other)
            else:
                _add_edge(other, p_idx, h_idx)

    # Phase 6: Power-law / Zipf fill inside giant component until exact num_edges is reached.
    # Strictly enforces spec.hub_degree_max so Phase 6 never inflates hubs above tier bounds.
    connector_cap = max(60, min(spec.hub_degree_max - 1, target_primary_hub_deg - 1))

    def _node_cap(idx: int) -> int:
        if idx < n_hubs:
            return min(spec.hub_degree_max, max(hub_targets[idx], degree_count[idx]))
        return connector_cap

    def _sample_giant_node() -> int:
        r = rng.random()
        if r < 0.04:
            return rng.randrange(0, n_hubs)
        if r < 0.58 and n_connectors > 0:
            return n_hubs + _sample_power_law_index(rng, n_connectors, exponent=1.8)
        if leaf_start < n_giant:
            return leaf_start + _sample_power_law_index(rng, n_giant - leaf_start, exponent=2.1)
        return rng.randrange(0, n_giant)

    fill_attempts = 0
    max_fill_attempts = max(20_000, (num_edges - len(edges)) * 20)
    while len(edges) < num_edges and fill_attempts < max_fill_attempts:
        fill_attempts += 1
        u = _sample_giant_node()
        v = _sample_giant_node()
        if u == v:
            continue
        if degree_count[u] >= _node_cap(u) or degree_count[v] >= _node_cap(v):
            continue
        p_idx = _pick_weighted_index(rng, _PREDICATE_CUM_WEIGHTS)
        _add_edge(u, p_idx, v)

    # Deterministic fallback sweep if random fill hit dense collisions (respects hub_degree_max).
    if len(edges) < num_edges:
        for u in range(n_hubs, n_giant):
            if len(edges) >= num_edges:
                break
            if degree_count[u] >= spec.hub_degree_max:
                continue
            for v in range(n_hubs, n_giant):
                if u == v or degree_count[v] >= spec.hub_degree_max:
                    continue
                for p_idx in range(len(_PREDICATE_LIST)):
                    if degree_count[u] >= spec.hub_degree_max or degree_count[v] >= spec.hub_degree_max:
                        break
                    if _add_edge(u, p_idx, v) and len(edges) >= num_edges:
                        break
                if len(edges) >= num_edges:
                    break

    if len(edges) != num_edges:
        raise RuntimeError(
            f"Tenant {tenant_idx}: unable to generate exact target edges ({len(edges)} != {num_edges})"
        )

    hub_indices = sorted(range(n_giant), key=lambda idx: (-degree_count[idx], idx))[: max(3, n_hubs)]
    landmarks = {
        "hub_indices": hub_indices,
        "hub_degrees": {entities[i][0]: degree_count[i] for i in hub_indices[:5]},
        "cycle_seeds": cycle_seeds,
        "path_pairs": path_pairs,
        "cluster_anchors": cluster_anchors[:5],
        "isolated_indices": list(range(disconn_end, num_entities))[:5],
        "connector_indices": list(range(n_hubs, min(leaf_start, n_hubs + 10))),
        "max_degree": degree_count[hub_indices[0]] if hub_indices else 0,
    }
    return entities, edges, landmarks


def _generate_into_staging(
    *,
    staging_dir: Path,
    spec: TierSpec,
    seed: int,
) -> tuple[dict[str, int], dict[str, ArtifactMeta]]:
    """Stream canonical artifacts for all tenants into ``staging_dir``."""
    staging_dir.mkdir(parents=True, exist_ok=True)

    num_tenants = spec.target_tenants
    edges_per_tenant = _allocate_skewed_counts(spec.target_edges, num_tenants, minimum_per_tenant=60)
    entities_per_tenant = _allocate_skewed_counts(spec.target_entities, num_tenants, minimum_per_tenant=32)
    active_per_tenant = _allocate_skewed_counts(spec.active_units, num_tenants, minimum_per_tenant=20)
    retired_per_tenant = _allocate_skewed_counts(spec.retired_units, num_tenants, minimum_per_tenant=2)
    tombstoned_per_tenant = _allocate_skewed_counts(spec.tombstoned_units, num_tenants, minimum_per_tenant=1)

    tenants_writer = _HashingJsonlWriter(staging_dir / "tenants_users.jsonl")
    units_writer = _HashingJsonlWriter(staging_dir / "units_meta.jsonl")
    snapshots_writer = _HashingJsonlWriter(staging_dir / "snapshots.jsonl")

    total_users = 0
    total_assertions = 0
    total_edge_sources = 0
    total_multi_source_edges = 0
    total_multi_assertion_entities = 0
    max_hub_degree = 0

    # Collect bounded deterministic query fixture seeds across tenants (small memory footprint).
    query_A_exact: list[dict[str, Any]] = []
    query_A_substring: list[dict[str, Any]] = []
    query_A_property: list[dict[str, Any]] = []
    query_A_skew_whale: list[dict[str, Any]] = []
    query_A_skew_small: list[dict[str, Any]] = []

    query_B_1hop: list[dict[str, Any]] = []
    query_B_2hop: list[dict[str, Any]] = []
    query_B_3hop: list[dict[str, Any]] = []
    query_B_4hop: list[dict[str, Any]] = []
    query_B_hub: list[dict[str, Any]] = []
    query_B_directional: list[dict[str, Any]] = []
    query_B_predicate: list[dict[str, Any]] = []

    query_C_mixed_vis: list[dict[str, Any]] = []
    query_C_temporal: list[dict[str, Any]] = []
    query_C_paths: list[dict[str, Any]] = []

    query_D_upserts: list[dict[str, Any]] = []
    query_D_replace_stale: list[dict[str, Any]] = []
    query_D_retires: list[dict[str, Any]] = []
    query_D_deletions: list[dict[str, Any]] = []

    e_tenant_ids: list[str] = []
    e_seeds_by_tenant: dict[str, list[str]] = {}
    e_units_by_tenant: dict[str, list[str]] = {}
    whale_tenant_id_str = ""
    small_tenant_id_str = ""
    whale_hub_eids: list[str] = []
    small_tenant_ids: list[str] = []
    small_tenant_seed_ids: dict[str, list[str]] = {}
    concurrent_del_profile: dict[str, Any] = {}

    try:
        for t_idx in range(num_tenants):
            rng = _scoped_rng(seed, spec.tier.value, "tenant", t_idx)
            tenant_uuid = _deterministic_uuid(
                seed=seed,
                tier_code=spec.tier_code,
                kind_code=_KIND_TENANT,
                tenant_idx=t_idx,
                item_idx=0,
            )
            tenant_id_str = str(tenant_uuid)
            if t_idx == 0:
                whale_tenant_id_str = tenant_id_str
            if t_idx == num_tenants - 1:
                small_tenant_id_str = tenant_id_str

            # 3 deterministic users per tenant: 1 OWNER + 2 MEMBERs.
            users_payload: list[dict[str, Any]] = []
            user_uuids: list[UUID] = []
            user_roles = ("OWNER", "MEMBER", "MEMBER")
            for u_i, role in enumerate(user_roles):
                u_uuid = _deterministic_uuid(
                    seed=seed,
                    tier_code=spec.tier_code,
                    kind_code=_KIND_USER,
                    tenant_idx=t_idx,
                    item_idx=u_i,
                )
                user_uuids.append(u_uuid)
                users_payload.append(
                    {
                        "principal": f"user:{u_uuid}",
                        "role": role,
                        "user_id": str(u_uuid),
                    }
                )
            total_users += len(user_uuids)

            tenants_writer.write_record(
                {
                    "schema_version": DATASET_SCHEMA_VERSION,
                    "tenant_id": tenant_id_str,
                    "tenant_index": t_idx,
                    "tenant_profile": "whale" if t_idx == 0 else ("medium" if t_idx <= 2 else "small"),
                    "users": users_payload,
                }
            )

            # Build entities and exact unique directed edges for this tenant.
            entities, edges, landmarks = _build_tenant_topology(
                tenant_idx=t_idx,
                spec=spec,
                num_entities=entities_per_tenant[t_idx],
                num_edges=edges_per_tenant[t_idx],
                rng=rng,
            )
            max_hub_degree = max(max_hub_degree, int(landmarks["max_degree"]))

            n_act = active_per_tenant[t_idx]
            n_ret = retired_per_tenant[t_idx]
            n_tomb = tombstoned_per_tenant[t_idx]
            n_units_total = n_act + n_ret + n_tomb

            # Deterministic per-unit metadata arrays.
            unit_uuids: list[UUID] = [
                _deterministic_uuid(
                    seed=seed,
                    tier_code=spec.tier_code,
                    kind_code=_KIND_UNIT,
                    tenant_idx=t_idx,
                    item_idx=u_idx,
                )
                for u_idx in range(n_units_total)
            ]
            unit_owners: list[int] = []
            unit_vis: list[str] = []
            unit_versions: list[int] = []
            unit_rec_from: list[str] = []
            unit_rec_to: list[str | None] = []
            unit_del_state: list[str] = []
            unit_deleted_at: list[str | None] = []
            unit_is_retired: list[bool] = []

            shared_unit_indices: list[int] = []
            private_owner_unit_indices: list[int] = []
            private_member_unit_indices: list[int] = []

            for u_idx in range(n_units_total):
                owner_slot = u_idx % 3
                unit_owners.append(owner_slot)

                vis_mod = u_idx % 20
                if vis_mod < 9:
                    vis = VisibilityScope.SHARED_TENANT.value
                elif vis_mod < 18:
                    vis = VisibilityScope.PRIVATE_USER.value
                else:
                    vis = VisibilityScope.CUSTOM_ACL.value
                unit_vis.append(vis)

                rec_dt = _BASE_EPOCH_UTC + timedelta(hours=(t_idx * 17 + u_idx * 3) % 18_000)
                unit_rec_from.append(_format_utc(rec_dt))

                if u_idx < n_act:
                    ver = 1 + (u_idx % 3)
                    unit_versions.append(ver)
                    unit_rec_to.append(None)
                    unit_del_state.append(DeletionState.ACTIVE.value)
                    unit_deleted_at.append(None)
                    unit_is_retired.append(False)
                    if vis == VisibilityScope.SHARED_TENANT.value:
                        shared_unit_indices.append(u_idx)
                    elif vis == VisibilityScope.PRIVATE_USER.value:
                        if owner_slot == 0:
                            private_owner_unit_indices.append(u_idx)
                        else:
                            private_member_unit_indices.append(u_idx)
                elif u_idx < n_act + n_ret:
                    ver = 2 + (u_idx % 3)
                    unit_versions.append(ver)
                    unit_rec_to.append(_format_utc(rec_dt + timedelta(days=15 + (u_idx % 90))))
                    unit_del_state.append(DeletionState.ACTIVE.value)
                    unit_deleted_at.append(None)
                    unit_is_retired.append(True)
                else:
                    ver = 2 + (u_idx % 4)
                    unit_versions.append(ver)
                    unit_rec_to.append(None)
                    unit_del_state.append(DeletionState.COMPLETED.value)
                    unit_deleted_at.append(_format_utc(rec_dt + timedelta(days=7 + (u_idx % 60))))
                    unit_is_retired.append(False)

            # Fallback guards if a tiny tenant happened to miss a bucket.
            if not shared_unit_indices:
                shared_unit_indices = [0]
            if not private_owner_unit_indices:
                private_owner_unit_indices = [min(1, n_act - 1)]
            if not private_member_unit_indices:
                private_member_unit_indices = [min(2, n_act - 1)]

            # Group assertions and edge sources by active unit index for streaming serialization.
            assertions_by_unit: list[list[dict[str, Any]]] = [[] for _ in range(n_act)]
            edges_by_unit: list[list[dict[str, Any]]] = [[] for _ in range(n_act)]

            # 1) Entity assertions (~2.0x entities) with guaranteed mixed-visibility convergent entities.
            convergent_mixed_eids: list[tuple[str, str]] = []
            for e_idx, (eid, etype, ckey, domain, label_base) in enumerate(entities):
                u0 = (e_idx * 7 + t_idx) % n_act
                chosen_units: list[int] = [u0]

                # Ensure ~50% of entities get 2..4 assertions (averaging ~2.0x overall).
                # First 12 entities in each tenant are explicitly convergent mixed-visibility.
                if e_idx < 12 and n_act >= 4:
                    for candidate in (
                        shared_unit_indices[e_idx % len(shared_unit_indices)],
                        private_owner_unit_indices[e_idx % len(private_owner_unit_indices)],
                        private_member_unit_indices[e_idx % len(private_member_unit_indices)],
                    ):
                        if candidate not in chosen_units:
                            chosen_units.append(candidate)
                    convergent_mixed_eids.append((eid, label_base))
                else:
                    r_mult = rng.random()
                    extra_count = 0
                    if r_mult < 0.12:
                        extra_count = 3
                    elif r_mult < 0.30:
                        extra_count = 2
                    elif r_mult < 0.62:
                        extra_count = 1
                    for step in range(extra_count):
                        cand = rng.randrange(0, n_act)
                        if cand not in chosen_units:
                            chosen_units.append(cand)
                        else:
                            alt = (cand + step + 1) % n_act
                            if alt not in chosen_units:
                                chosen_units.append(alt)

                if len(chosen_units) > 1:
                    total_multi_assertion_entities += 1

                priority = _PRIORITIES[(e_idx + t_idx) % len(_PRIORITIES)]
                status = _STATUSES[(e_idx * 3 + t_idx) % len(_STATUSES)]
                role_attr = _ROLES[(e_idx + t_idx) % len(_ROLES)]
                year_attr = 2024 + ((e_idx + t_idx) % 3)

                for a_pos, u_idx in enumerate(chosen_units):
                    u_str = str(unit_uuids[u_idx])
                    label = label_base if a_pos == 0 else f"{label_base} Alias-{a_pos}"
                    assertions_by_unit[u_idx].append(
                        {
                            "asserted_canonical_key": ckey,
                            "asserted_entity_type": etype,
                            "attributes": {
                                "domain": domain,
                                "priority": priority,
                                "role": role_attr,
                                "status": status,
                                "year": year_attr,
                            },
                            "canonical_key": ckey,
                            "entity_id": eid,
                            "entity_type": etype,
                            "label": label,
                            "memory_unit_id": u_str,
                        }
                    )
                    total_assertions += 1

            # 2) Edge sources (~1.45x edges) with bitemporal valid_from / valid_to intervals.
            # Sort edges canonically so edge_id allocation is deterministic and stable.
            edges.sort(key=lambda item: (entities[item[0]][0], _PREDICATE_LIST[item[1]], entities[item[2]][0]))

            multi_source_edge_samples: list[dict[str, Any]] = []
            temporal_edge_samples: list[dict[str, Any]] = []

            for e_seq, (u_node, p_idx, v_node) in enumerate(edges):
                edge_uuid = _deterministic_uuid(
                    seed=seed,
                    tier_code=spec.tier_code,
                    kind_code=_KIND_EDGE,
                    tenant_idx=t_idx,
                    item_idx=e_seq,
                )
                edge_id_str = str(edge_uuid)
                from_eid = entities[u_node][0]
                to_eid = entities[v_node][0]
                predicate = _PREDICATE_LIST[p_idx]

                # Primary source unit + ~30% multi-source edges (2..4 sources -> ~1.45x).
                u0 = rng.randrange(0, n_act)
                source_units: list[int] = [u0]
                r_es = rng.random()
                extra_es = 0
                if r_es < 0.05:
                    extra_es = 3
                elif r_es < 0.15:
                    extra_es = 2
                elif r_es < 0.30:
                    extra_es = 1
                for step in range(extra_es):
                    cand = rng.randrange(0, n_act)
                    if cand not in source_units:
                        source_units.append(cand)
                    else:
                        alt = (cand + step + 1) % n_act
                        if alt not in source_units:
                            source_units.append(alt)

                if len(source_units) > 1:
                    total_multi_source_edges += 1
                    if len(multi_source_edge_samples) < 4:
                        multi_source_edge_samples.append(
                            {
                                "edge_id": edge_id_str,
                                "from_entity_id": from_eid,
                                "predicate": predicate,
                                "tenant_id": tenant_id_str,
                                "to_entity_id": to_eid,
                                "unit_ids": [str(unit_uuids[idx]) for idx in sorted(source_units)],
                                "unit_versions": {
                                    str(unit_uuids[idx]): unit_versions[idx]
                                    for idx in sorted(source_units)
                                },
                            }
                        )

                for s_pos, u_idx in enumerate(source_units):
                    vf_dt = _BASE_EPOCH_UTC + timedelta(days=((e_seq + s_pos * 13 + t_idx * 7) % 600))
                    # ~35% bounded bitemporal intervals (valid_to > valid_from); ~65% open-ended.
                    if (e_seq + s_pos) % 3 == 0:
                        vt_dt: datetime | None = vf_dt + timedelta(days=30 + ((e_seq * 5 + s_pos * 11) % 300))
                    else:
                        vt_dt = None

                    vf_str = _format_utc(vf_dt)
                    vt_str = _format_utc(vt_dt) if vt_dt is not None else None
                    conf = round(0.65 + ((e_seq + s_pos * 7) % 35) * 0.01, 2)
                    skind = _SOURCE_KINDS[(e_seq + s_pos) % len(_SOURCE_KINDS)]

                    edges_by_unit[u_idx].append(
                        {
                            "attributes": {
                                "confidence": conf,
                                "source_kind": skind,
                            },
                            "edge_id": edge_id_str,
                            "from_entity_id": from_eid,
                            "memory_unit_id": str(unit_uuids[u_idx]),
                            "predicate": predicate,
                            "to_entity_id": to_eid,
                            "valid_from": vf_str,
                            "valid_to": vt_str,
                        }
                    )
                    total_edge_sources += 1

                    if vt_dt is not None and len(temporal_edge_samples) < 3:
                        mid_dt = vf_dt + (vt_dt - vf_dt) // 2
                        temporal_edge_samples.append(
                            {
                                "edge_id": edge_id_str,
                                "predicate": predicate,
                                "seed_entity_id": from_eid,
                                "valid_at": _format_utc(mid_dt),
                            }
                        )

            # 3) Stream units_meta.jsonl and snapshots.jsonl in strict (tenant_id, memory_unit_id) order.
            for u_idx in range(n_units_total):
                uid_str = str(unit_uuids[u_idx])
                owner_uuid = user_uuids[unit_owners[u_idx]]
                u_meta = {
                    "deleted_at": unit_deleted_at[u_idx],
                    "deletion_state": unit_del_state[u_idx],
                    "is_retired": unit_is_retired[u_idx],
                    "memory_unit_id": uid_str,
                    "owner_principal": f"user:{owner_uuid}",
                    "owner_user_id": str(owner_uuid),
                    "recorded_from": unit_rec_from[u_idx],
                    "recorded_to": unit_rec_to[u_idx],
                    "schema_version": DATASET_SCHEMA_VERSION,
                    "source_version": unit_versions[u_idx],
                    "tenant_id": tenant_id_str,
                    "visibility_scope": unit_vis[u_idx],
                }
                units_writer.write_record(u_meta)

                if u_idx < n_act:
                    u_assertions = sorted(assertions_by_unit[u_idx], key=lambda a: a["entity_id"])
                    u_edges = sorted(
                        edges_by_unit[u_idx],
                        key=lambda e: (e["from_entity_id"], e["predicate"], e["to_entity_id"], e["edge_id"]),
                    )
                else:
                    u_assertions = []
                    u_edges = []

                snap = {
                    "deletion_state": unit_del_state[u_idx],
                    "edges": u_edges,
                    "entities": u_assertions,
                    "is_retired": unit_is_retired[u_idx],
                    "memory_unit_id": uid_str,
                    "recorded_from": unit_rec_from[u_idx],
                    "recorded_to": unit_rec_to[u_idx],
                    "schema_version": DATASET_SCHEMA_VERSION,
                    "source_version": unit_versions[u_idx],
                    "tenant_id": tenant_id_str,
                    "valid_from": unit_rec_from[u_idx],
                    "valid_to": None,
                }
                snapshots_writer.write_record(snap)

            # 4) Populate deterministic workload query fixtures from this tenant.
            hub_eids = [entities[idx][0] for idx in landmarks["hub_indices"][:3]]
            conn_eids = [entities[idx][0] for idx in landmarks["connector_indices"][:4]]
            cycle_eids = [entities[idx][0] for idx in landmarks["cycle_seeds"][:3]]
            iso_eids = [entities[idx][0] for idx in landmarks["isolated_indices"][:2]]

            # Track E profiles
            if len(e_tenant_ids) < 6:
                e_tenant_ids.append(tenant_id_str)
                e_seeds_by_tenant[tenant_id_str] = (hub_eids[:1] + conn_eids[:3])[:4]
                e_units_by_tenant[tenant_id_str] = [str(unit_uuids[i]) for i in range(min(5, n_act))]

            if t_idx == 0:
                whale_hub_eids = hub_eids[:3]
                concurrent_del_profile = {
                    "delete_workers": 2,
                    "neighborhood_seed_ids": (hub_eids[:1] + conn_eids[:2])[:3],
                    "target_delete_unit_ids": [str(unit_uuids[i]) for i in range(min(8, n_act))],
                    "target_tenant_id": tenant_id_str,
                    "traversal_workers": 8,
                }
            elif t_idx >= max(1, num_tenants - 3):
                small_tenant_ids.append(tenant_id_str)
                small_tenant_seed_ids[tenant_id_str] = (conn_eids[:2] + iso_eids[:1])[:3]

            # Category A fixtures (bounded across tenants)
            if len(query_A_exact) < 25:
                for eid in (hub_eids[:1] + conn_eids[:1] + iso_eids[:1]):
                    query_A_exact.append(
                        {
                            "explicit_entity_ids": [eid],
                            "limit": 25,
                            "query_id": f"A_exact_{len(query_A_exact):03d}",
                            "scope": "production_port",
                            "tenant_id": tenant_id_str,
                        }
                    )
            if len(query_A_substring) < 25:
                for sample_idx in (landmarks["connector_indices"][:2] + landmarks["hub_indices"][:1]):
                    term = entities[sample_idx][4].split()[1]  # codeword token
                    query_A_substring.append(
                        {
                            "limit": 25,
                            "query_id": f"A_sub_{len(query_A_substring):03d}",
                            "scope": "production_port",
                            "tenant_id": tenant_id_str,
                            "terms": [term],
                        }
                    )
            if len(query_A_property) < 15:
                sample_e = entities[landmarks["connector_indices"][0]]
                query_A_property.append(
                    {
                        "attribute_filters": {
                            "domain": sample_e[3],
                            "status": _STATUSES[(landmarks["connector_indices"][0] * 3 + t_idx) % len(_STATUSES)],
                        },
                        "entity_type": sample_e[1],
                        "limit": 25,
                        "query_id": f"A_prop_{len(query_A_property):03d}",
                        "scope": "benchmark_extended",
                        "tenant_id": tenant_id_str,
                    }
                )
            if t_idx == 0:
                for idx_i, c_idx in enumerate(landmarks["connector_indices"][:5]):
                    query_A_skew_whale.append(
                        {
                            "limit": 25,
                            "query_id": f"A_skew_whale_{idx_i:02d}",
                            "scope": "production_port",
                            "tenant_id": tenant_id_str,
                            "terms": [entities[c_idx][4].split()[1]],
                        }
                    )
            if t_idx == num_tenants - 1:
                for idx_i, c_idx in enumerate(landmarks["connector_indices"][:5]):
                    query_A_skew_small.append(
                        {
                            "limit": 25,
                            "query_id": f"A_skew_small_{idx_i:02d}",
                            "scope": "production_port",
                            "tenant_id": tenant_id_str,
                            "terms": [entities[c_idx][4].split()[1]],
                        }
                    )

            # Category B fixtures
            if len(query_B_1hop) < 20 and conn_eids:
                query_B_1hop.append(
                    {
                        "max_degree_per_node": 64,
                        "max_edges": 256,
                        "max_hops": 1,
                        "max_paths": 64,
                        "query_id": f"B_1hop_{len(query_B_1hop):03d}",
                        "scope": "production_port",
                        "seed_entity_ids": conn_eids[:2],
                        "tenant_id": tenant_id_str,
                    }
                )
            if len(query_B_2hop) < 20 and conn_eids:
                query_B_2hop.append(
                    {
                        "max_degree_per_node": 64,
                        "max_edges": 256,
                        "max_hops": 2,
                        "max_paths": 64,
                        "query_id": f"B_2hop_{len(query_B_2hop):03d}",
                        "scope": "production_port",
                        "seed_entity_ids": conn_eids[:2],
                        "tenant_id": tenant_id_str,
                    }
                )
            if len(query_B_3hop) < 20 and conn_eids:
                query_B_3hop.append(
                    {
                        "max_degree_per_node": 64,
                        "max_edges": 512,
                        "max_hops": 3,
                        "max_paths": 64,
                        "query_id": f"B_3hop_{len(query_B_3hop):03d}",
                        "scope": "production_port",
                        "seed_entity_ids": conn_eids[:2],
                        "tenant_id": tenant_id_str,
                    }
                )
            if len(query_B_4hop) < 15 and cycle_eids:
                query_B_4hop.append(
                    {
                        "max_degree_per_node": 32,
                        "max_edges": 512,
                        "max_hops": 4,
                        "max_paths": 64,
                        "query_id": f"B_4hop_{len(query_B_4hop):03d}",
                        "scope": "production_port",
                        "seed_entity_ids": cycle_eids[:2],
                        "tenant_id": tenant_id_str,
                    }
                )
            if len(query_B_hub) < 15 and hub_eids:
                query_B_hub.append(
                    {
                        "max_degree_per_node": 64,
                        "max_edges": 256,
                        "max_hops": 2,
                        "max_paths": 64,
                        "query_id": f"B_hub_{len(query_B_hub):03d}",
                        "scope": "production_port",
                        "seed_entity_ids": [hub_eids[0]],
                        "tenant_id": tenant_id_str,
                    }
                )
            if len(query_B_directional) < 12 and conn_eids:
                for direction in ("outbound", "inbound"):
                    query_B_directional.append(
                        {
                            "direction": direction,
                            "max_degree_per_node": 64,
                            "max_edges": 256,
                            "max_hops": 3,
                            "max_paths": 64,
                            "query_id": f"B_dir_{len(query_B_directional):03d}",
                            "scope": "benchmark_extended",
                            "seed_entity_ids": [conn_eids[0]],
                            "tenant_id": tenant_id_str,
                        }
                    )
            if len(query_B_predicate) < 12 and cycle_eids:
                query_B_predicate.append(
                    {
                        "allowed_predicates": ["affects", "decided_in", "depends_on", "references"],
                        "direction": "both",
                        "max_degree_per_node": 64,
                        "max_edges": 256,
                        "max_hops": 4,
                        "max_paths": 64,
                        "query_id": f"B_pred_{len(query_B_predicate):03d}",
                        "scope": "benchmark_extended",
                        "seed_entity_ids": [cycle_eids[0]],
                        "tenant_id": tenant_id_str,
                    }
                )

            # Category C fixtures
            if len(query_C_mixed_vis) < 15 and convergent_mixed_eids:
                conv_eid, conv_label = convergent_mixed_eids[0]
                for actor_slot in (0, 1):
                    actor_uuid = user_uuids[actor_slot]
                    query_C_mixed_vis.append(
                        {
                            "actor_principal": f"user:{actor_uuid}",
                            "actor_role": user_roles[actor_slot],
                            "actor_user_id": str(actor_uuid),
                            "max_hops": 2,
                            "query_id": f"C_vis_{len(query_C_mixed_vis):03d}",
                            "scope": "production_port",
                            "seed_entity_ids": [conv_eid],
                            "tenant_id": tenant_id_str,
                            "terms": [conv_label.split()[1]],
                        }
                    )
            if len(query_C_temporal) < 12 and temporal_edge_samples:
                t_sample = temporal_edge_samples[0]
                query_C_temporal.append(
                    {
                        "allowed_predicates": [t_sample["predicate"]],
                        "max_degree_per_node": 64,
                        "max_edges": 256,
                        "max_hops": 3,
                        "query_id": f"C_temp_{len(query_C_temporal):03d}",
                        "scope": "benchmark_extended",
                        "seed_entity_ids": [t_sample["seed_entity_id"]],
                        "tenant_id": tenant_id_str,
                        "valid_at": t_sample["valid_at"],
                    }
                )
            if len(query_C_paths) < 12 and landmarks["path_pairs"]:
                src_i, dst_i = landmarks["path_pairs"][0]
                query_C_paths.append(
                    {
                        "allowed_predicates": [],
                        "max_hops": 4,
                        "max_paths": 32,
                        "query_id": f"C_path_{len(query_C_paths):03d}",
                        "scope": "benchmark_extended",
                        "source_entity_id": entities[src_i][0],
                        "target_entity_id": entities[dst_i][0],
                        "tenant_id": tenant_id_str,
                    }
                )

            # Category D mutation & deletion fixtures
            if len(query_D_upserts) < 5:
                fresh_uid = str(
                    _deterministic_uuid(
                        seed=seed,
                        tier_code=spec.tier_code,
                        kind_code=_KIND_FIXTURE_UNIT,
                        tenant_idx=t_idx,
                        item_idx=len(query_D_upserts),
                    )
                )
                fresh_edge_id = str(
                    _deterministic_uuid(
                        seed=seed,
                        tier_code=spec.tier_code,
                        kind_code=_KIND_FIXTURE_EDGE,
                        tenant_idx=t_idx,
                        item_idx=len(query_D_upserts),
                    )
                )
                e0 = entities[0]
                e1 = entities[1]
                query_D_upserts.append(
                    {
                        "scenario_id": f"D_upsert_{len(query_D_upserts):03d}",
                        "scope": "production_port",
                        "snapshot": {
                            "deletion_state": DeletionState.ACTIVE.value,
                            "edges": [
                                {
                                    "attributes": {"confidence": 0.92, "source_kind": "explicit"},
                                    "edge_id": fresh_edge_id,
                                    "from_entity_id": e0[0],
                                    "memory_unit_id": fresh_uid,
                                    "predicate": "references",
                                    "to_entity_id": e1[0],
                                    "valid_from": "2026-01-01T00:00:00Z",
                                    "valid_to": None,
                                }
                            ],
                            "entities": [
                                {
                                    "asserted_canonical_key": e0[2],
                                    "asserted_entity_type": e0[1],
                                    "attributes": {
                                        "domain": e0[3],
                                        "priority": "high",
                                        "role": "lead",
                                        "status": "active",
                                        "year": 2026,
                                    },
                                    "canonical_key": e0[2],
                                    "entity_id": e0[0],
                                    "entity_type": e0[1],
                                    "label": f"{e0[4]} SyntheticUpsert",
                                    "memory_unit_id": fresh_uid,
                                }
                            ],
                            "is_retired": False,
                            "memory_unit_id": fresh_uid,
                            "recorded_from": "2026-01-01T00:00:00Z",
                            "recorded_to": None,
                            "source_version": 1,
                            "tenant_id": tenant_id_str,
                            "valid_from": "2026-01-01T00:00:00Z",
                            "valid_to": None,
                        },
                    }
                )

            if len(query_D_replace_stale) < 5 and n_act >= 2:
                target_u_idx = 0
                cur_ver = unit_versions[target_u_idx]
                query_D_replace_stale.append(
                    {
                        "current_source_version": cur_ver,
                        "memory_unit_id": str(unit_uuids[target_u_idx]),
                        "next_source_version": cur_ver + 1,
                        "scenario_id": f"D_replace_{len(query_D_replace_stale):03d}",
                        "scope": "production_port",
                        "stale_source_version": cur_ver,
                        "tenant_id": tenant_id_str,
                    }
                )

            if len(query_D_retires) < 5 and multi_source_edge_samples:
                ms = multi_source_edge_samples[0]
                retire_uid = ms["unit_ids"][0]
                query_D_retires.append(
                    {
                        "edge_id": ms["edge_id"],
                        "memory_unit_id": retire_uid,
                        "retire_source_version": ms["unit_versions"][retire_uid] + 1,
                        "scenario_id": f"D_retire_{len(query_D_retires):03d}",
                        "scope": "production_port",
                        "surviving_unit_ids": ms["unit_ids"][1:],
                        "tenant_id": tenant_id_str,
                    }
                )

            if len(query_D_deletions) < 5 and len(multi_source_edge_samples) >= 2:
                ms = multi_source_edge_samples[1]
                del_uid = ms["unit_ids"][0]
                query_D_deletions.append(
                    {
                        "edge_id": ms["edge_id"],
                        "full_lineage_unit_ids": ms["unit_ids"],
                        "partial_delete_unit_id": del_uid,
                        "required_tombstone_versions": {
                            uid: ver + 2 for uid, ver in ms["unit_versions"].items()
                        },
                        "scenario_id": f"D_delete_{len(query_D_deletions):03d}",
                        "scope": "production_port",
                        "surviving_after_partial_unit_ids": ms["unit_ids"][1:],
                        "tenant_id": tenant_id_str,
                    }
                )

        tenants_meta = tenants_writer.close()
        units_meta = units_writer.close()
        snapshots_meta = snapshots_writer.close()
    except Exception:
        for writer in (tenants_writer, units_writer, snapshots_writer):
            try:
                writer._fp.close()
            except Exception:
                pass
        raise

    workload_queries = {
        "ontology_version": ONTOLOGY_VERSION,
        "schema_version": DATASET_SCHEMA_VERSION,
        "seed": seed,
        "taxonomy_version": WORKLOAD_TAXONOMY_VERSION,
        "tier": spec.tier.value,
        "workloads": {
            "A_seed_entity_lookup": {
                "exact_entity_lookup": query_A_exact,
                "property_filtered_lookup": query_A_property,
                "substring_label_lookup": query_A_substring,
                "tenant_skewed_lookup": {
                    "scope": "production_port",
                    "small_queries": query_A_skew_small,
                    "small_tenant_id": small_tenant_id_str,
                    "whale_queries": query_A_skew_whale,
                    "whale_tenant_id": whale_tenant_id_str,
                },
            },
            "B_graph_traversal": {
                "directional_traversal": query_B_directional,
                "four_hop_traversal": query_B_4hop,
                "high_degree_hub_traversal": query_B_hub,
                "one_hop_traversal": query_B_1hop,
                "predicate_filtered_traversal": query_B_predicate,
                "three_hop_traversal": query_B_3hop,
                "two_hop_traversal": query_B_2hop,
            },
            "C_realistic_authorized_retrieval": {
                "mixed_visibility_retrieval": query_C_mixed_vis,
                "path_exploration_retrieval": query_C_paths,
                "temporal_filtered_retrieval": query_C_temporal,
            },
            "D_mutation_and_projection_lifecycle": {
                "partial_and_full_deletion_scenarios": query_D_deletions,
                "unit_replace_and_stale_scenarios": query_D_replace_stale,
                "unit_retire_scenarios": query_D_retires,
                "unit_upsert_scenarios": query_D_upserts,
            },
            "E_concurrent_and_mixed_workloads": {
                "concurrent_delete_traversal_profiles": concurrent_del_profile,
                "mixed_read_write_profiles": {
                    "concurrency_levels": [8, 32],
                    "read_ratio": 0.8,
                    "seed_entity_ids_by_tenant": e_seeds_by_tenant,
                    "target_unit_ids_by_tenant": e_units_by_tenant,
                    "tenant_ids": e_tenant_ids,
                    "write_ratio": 0.2,
                },
                "noisy_neighbor_profiles": {
                    "small_tenant_ids": small_tenant_ids,
                    "small_tenant_seed_ids": small_tenant_seed_ids,
                    "whale_hub_entity_ids": whale_hub_eids,
                    "whale_tenant_id": whale_tenant_id_str,
                },
            },
        },
    }

    query_record_count = (
        len(query_A_exact)
        + len(query_A_substring)
        + len(query_A_property)
        + len(query_A_skew_whale)
        + len(query_A_skew_small)
        + len(query_B_1hop)
        + len(query_B_2hop)
        + len(query_B_3hop)
        + len(query_B_4hop)
        + len(query_B_hub)
        + len(query_B_directional)
        + len(query_B_predicate)
        + len(query_C_mixed_vis)
        + len(query_C_temporal)
        + len(query_C_paths)
        + len(query_D_upserts)
        + len(query_D_replace_stale)
        + len(query_D_retires)
        + len(query_D_deletions)
    )
    queries_meta = _write_json_artifact(
        staging_dir / "workload_queries.json",
        workload_queries,
        record_count=query_record_count,
    )

    counts = {
        "active_units": spec.active_units,
        "assertions": total_assertions,
        "edge_sources": total_edge_sources,
        "entities": spec.target_entities,
        "max_hub_degree": max_hub_degree,
        "multi_assertion_entities": total_multi_assertion_entities,
        "multi_source_edges": total_multi_source_edges,
        "retired_units": spec.retired_units,
        "tenants": spec.target_tenants,
        "tombstoned_units": spec.tombstoned_units,
        "total_units": spec.total_units,
        "unique_edges": spec.target_edges,
        "users": total_users,
        "workload_query_fixtures": query_record_count,
    }
    artifacts = {
        tenants_meta.filename: tenants_meta,
        units_meta.filename: units_meta,
        snapshots_meta.filename: snapshots_meta,
        queries_meta.filename: queries_meta,
    }
    return counts, artifacts


def _publish_staging_dir(staging_dir: Path, output_dir: Path, *, overwrite: bool) -> None:
    """Atomically publish ``staging_dir`` to ``output_dir`` with clean rollback on error."""
    backup_dir: Path | None = None
    if output_dir.exists():
        if not overwrite:
            raise FileExistsError(
                f"Dataset output directory already exists: {output_dir} (pass overwrite=True to replace)"
            )
        backup_dir = output_dir.parent / f".{output_dir.name}.old-{os.getpid()}-{time.monotonic_ns()}"
        output_dir.rename(backup_dir)
    try:
        staging_dir.rename(output_dir)
    except Exception:
        if backup_dir is not None and backup_dir.exists() and not output_dir.exists():
            backup_dir.rename(output_dir)
        raise
    else:
        if backup_dir is not None and backup_dir.exists():
            shutil.rmtree(backup_dir, ignore_errors=True)


def generate_dataset(
    tier: DatasetTier | str,
    output_dir: Path | str,
    *,
    seed: int = ORBI_BENCH_SEED,
    overwrite: bool = False,
    validate: bool = True,
) -> GenerationResult:
    """Deterministically generate, independently validate, and atomically publish one dataset tier.

    Args:
        tier: Scale tier (``S10K``, ``S100K``, ``S500K``).
        output_dir: Destination directory for the published dataset artifacts and ``manifest.json``.
        seed: Deterministic seed (defaults to ``ORBI_BENCH_SEED = 20261214``).
        overwrite: Replace an existing ``output_dir`` atomically if ``True``.
        validate: Run independent disk-based integrity validation before publishing (default ``True``).
    """
    from benchmarks.graph_backends.dataset.validation import validate_dataset_dir

    spec = get_tier_spec(tier)
    out_path = Path(output_dir).resolve()
    if out_path.exists() and not overwrite:
        raise FileExistsError(
            f"Dataset output directory already exists: {out_path} (pass overwrite=True to replace)"
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)

    staging_dir = out_path.parent / f".{out_path.name}.staging-{os.getpid()}-{time.monotonic_ns()}"
    t0 = time.perf_counter()
    try:
        counts, artifacts = _generate_into_staging(
            staging_dir=staging_dir,
            spec=spec,
            seed=seed,
        )
        manifest_payload = {
            "artifacts": {
                name: {
                    "filename": meta.filename,
                    "record_count": meta.record_count,
                    "sha256": meta.sha256,
                    "size_bytes": meta.size_bytes,
                }
                for name, meta in sorted(artifacts.items())
            },
            "counts": counts,
            "ontology_version": ONTOLOGY_VERSION,
            "schema_version": DATASET_SCHEMA_VERSION,
            "seed": seed,
            "taxonomy_version": WORKLOAD_TAXONOMY_VERSION,
            "tier": spec.tier.value,
        }
        manifest_meta = _write_json_artifact(
            staging_dir / "manifest.json",
            manifest_payload,
            record_count=1,
        )
        gen_seconds = time.perf_counter() - t0

        val_seconds = 0.0
        if validate:
            tv0 = time.perf_counter()
            validate_dataset_dir(staging_dir)
            val_seconds = time.perf_counter() - tv0

        _publish_staging_dir(staging_dir, out_path, overwrite=overwrite)
    except Exception:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise

    return GenerationResult(
        output_dir=out_path,
        tier=spec.tier,
        seed=seed,
        schema_version=DATASET_SCHEMA_VERSION,
        counts=counts,
        artifacts=artifacts,
        manifest_sha256=manifest_meta.sha256,
        generation_seconds=gen_seconds,
        validation_seconds=val_seconds,
        validated=validate,
    )
