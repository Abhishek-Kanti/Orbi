"""Independent disk-based integrity validator for M6.8 synthetic datasets.

Reads strictly from serialized artifacts on disk (``manifest.json``, ``tenants_users.jsonl``,
``units_meta.jsonl``, ``snapshots.jsonl``, ``workload_queries.json``) — never trusting
in-memory generator state. Streams JSONL artifacts per tenant so ``S500K`` validation stays
fast and memory-bounded.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from benchmarks.graph_backends.dataset.generator import (
    ARTIFACT_FILENAMES,
    DATASET_SCHEMA_VERSION,
    FORBIDDEN_PLAINTEXT_KEYS,
    DatasetTier,
    get_tier_spec,
)
from orbi.modules.mod10_memory.models import DeletionState, VisibilityScope
from orbi.modules.mod10_memory.ontology import (
    CANONICAL_ENTITY_TYPES,
    CANONICAL_PREDICATES,
    ONTOLOGY_VERSION,
)

_VALID_VISIBILITY_SCOPES: frozenset[str] = frozenset(v.value for v in VisibilityScope)
_VALID_DELETION_STATES: frozenset[str] = frozenset(d.value for d in DeletionState)
_VALID_ROLES: frozenset[str] = frozenset({"OWNER", "MEMBER"})


class DatasetValidationError(ValueError):
    """Raised when serialized dataset artifacts fail integrity validation."""

    def __init__(self, errors: list[str]) -> None:
        self.errors = tuple(errors)
        preview = "; ".join(errors[:5])
        suffix = f" (+{len(errors) - 5} more)" if len(errors) > 5 else ""
        super().__init__(f"Dataset validation failed with {len(errors)} error(s): {preview}{suffix}")


@dataclass(frozen=True)
class ValidationReport:
    """Structured result emitted by ``validate_dataset_dir``."""

    dataset_dir: Path
    tier: DatasetTier
    seed: int
    schema_version: str
    valid: bool
    counts: dict[str, int]
    artifact_checksums: dict[str, str]
    validation_seconds: float
    errors: tuple[str, ...] = ()


def _sha256_file(path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    total = 0
    with path.open("rb") as fp:
        while True:
            chunk = fp.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
            total += len(chunk)
    return h.hexdigest(), total


def _parse_uuid(value: Any, *, field_name: str, errors: list[str]) -> UUID | None:
    if not isinstance(value, str) or not value:
        errors.append(f"{field_name}: expected non-empty UUID string, got {value!r}")
        return None
    try:
        parsed = UUID(value)
    except ValueError:
        errors.append(f"{field_name}: invalid UUID {value!r}")
        return None
    if str(parsed) != value:
        errors.append(f"{field_name}: non-canonical UUID representation {value!r}")
        return None
    return parsed


def _parse_utc_timestamp(value: Any, *, field_name: str, errors: list[str]) -> datetime | None:
    if not isinstance(value, str) or not value:
        errors.append(f"{field_name}: expected ISO-8601 UTC string, got {value!r}")
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        errors.append(f"{field_name}: invalid ISO-8601 timestamp {value!r}")
        return None
    if dt.tzinfo is None or dt.utcoffset() is None:
        errors.append(f"{field_name}: naive timestamp rejected ({value!r})")
        return None
    return dt


def _scan_forbidden_keys_and_key_order(
    obj: Any,
    *,
    path: str,
    errors: list[str],
    max_errors: int = 50,
) -> None:
    """Recursively reject forbidden plaintext keys and unsorted JSON object keys."""
    if len(errors) >= max_errors:
        return
    if isinstance(obj, dict):
        keys = list(obj.keys())
        if keys != sorted(keys):
            errors.append(f"{path}: object keys are not canonically sorted")
        for k, v in obj.items():
            if not isinstance(k, str):
                errors.append(f"{path}: non-string key {k!r}")
                continue
            if k.lower() in FORBIDDEN_PLAINTEXT_KEYS:
                errors.append(f"{path}.{k}: forbidden plaintext field detected")
            if isinstance(v, (dict, list)):
                _scan_forbidden_keys_and_key_order(
                    v, path=f"{path}.{k}", errors=errors, max_errors=max_errors
                )
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            if isinstance(item, (dict, list)):
                _scan_forbidden_keys_and_key_order(
                    item, path=f"{path}[{idx}]", errors=errors, max_errors=max_errors
                )


def _collect_workload_query_references(
    wq_obj: Mapping[str, Any],
    *,
    errors: list[str],
) -> tuple[
    set[str],  # referenced tenant_ids
    set[tuple[str, str]],  # (tenant_id, entity_id)
    set[tuple[str, str]],  # (tenant_id, memory_unit_id) — existing units
    set[tuple[str, str]],  # (tenant_id, user_id)
    int,  # total counted fixtures
]:
    ref_tenants: set[str] = set()
    ref_entities: set[tuple[str, str]] = set()
    ref_units: set[tuple[str, str]] = set()
    ref_users: set[tuple[str, str]] = set()
    fixture_count = 0

    workloads = wq_obj.get("workloads")
    if not isinstance(workloads, dict):
        errors.append("workload_queries.json: missing or invalid 'workloads' object")
        return ref_tenants, ref_entities, ref_units, ref_users, 0

    required_categories = (
        "A_seed_entity_lookup",
        "B_graph_traversal",
        "C_realistic_authorized_retrieval",
        "D_mutation_and_projection_lifecycle",
        "E_concurrent_and_mixed_workloads",
    )
    for cat in required_categories:
        if cat not in workloads or not isinstance(workloads[cat], dict):
            errors.append(f"workload_queries.json: missing category {cat!r}")
    if errors:
        return ref_tenants, ref_entities, ref_units, ref_users, 0

    cat_a = workloads["A_seed_entity_lookup"]
    for item in cat_a.get("exact_entity_lookup", []):
        fixture_count += 1
        tid = item.get("tenant_id", "")
        ref_tenants.add(tid)
        for eid in item.get("explicit_entity_ids", []):
            ref_entities.add((tid, eid))
    for item in cat_a.get("substring_label_lookup", []):
        fixture_count += 1
        ref_tenants.add(item.get("tenant_id", ""))
    for item in cat_a.get("property_filtered_lookup", []):
        fixture_count += 1
        ref_tenants.add(item.get("tenant_id", ""))
        et = item.get("entity_type")
        if et is not None and et not in CANONICAL_ENTITY_TYPES:
            errors.append(f"workload_queries.json: invalid entity_type {et!r}")
    skew = cat_a.get("tenant_skewed_lookup", {})
    if skew:
        ref_tenants.add(skew.get("whale_tenant_id", ""))
        ref_tenants.add(skew.get("small_tenant_id", ""))
        for q in skew.get("whale_queries", []):
            fixture_count += 1
            ref_tenants.add(q.get("tenant_id", ""))
        for q in skew.get("small_queries", []):
            fixture_count += 1
            ref_tenants.add(q.get("tenant_id", ""))

    cat_b = workloads["B_graph_traversal"]
    for sub in (
        "one_hop_traversal",
        "two_hop_traversal",
        "three_hop_traversal",
        "four_hop_traversal",
        "high_degree_hub_traversal",
        "directional_traversal",
        "predicate_filtered_traversal",
    ):
        for item in cat_b.get(sub, []):
            fixture_count += 1
            tid = item.get("tenant_id", "")
            ref_tenants.add(tid)
            for eid in item.get("seed_entity_ids", []):
                ref_entities.add((tid, eid))
            for pred in item.get("allowed_predicates", []):
                if pred not in CANONICAL_PREDICATES:
                    errors.append(f"workload_queries.json: invalid predicate {pred!r} in {sub}")

    cat_c = workloads["C_realistic_authorized_retrieval"]
    for item in cat_c.get("mixed_visibility_retrieval", []):
        fixture_count += 1
        tid = item.get("tenant_id", "")
        ref_tenants.add(tid)
        ref_users.add((tid, item.get("actor_user_id", "")))
        for eid in item.get("seed_entity_ids", []):
            ref_entities.add((tid, eid))
    for item in cat_c.get("temporal_filtered_retrieval", []):
        fixture_count += 1
        tid = item.get("tenant_id", "")
        ref_tenants.add(tid)
        _parse_utc_timestamp(item.get("valid_at"), field_name="C_temporal.valid_at", errors=errors)
        for eid in item.get("seed_entity_ids", []):
            ref_entities.add((tid, eid))
        for pred in item.get("allowed_predicates", []):
            if pred not in CANONICAL_PREDICATES:
                errors.append(f"workload_queries.json: invalid temporal predicate {pred!r}")
    for item in cat_c.get("path_exploration_retrieval", []):
        fixture_count += 1
        tid = item.get("tenant_id", "")
        ref_tenants.add(tid)
        ref_entities.add((tid, item.get("source_entity_id", "")))
        ref_entities.add((tid, item.get("target_entity_id", "")))

    cat_d = workloads["D_mutation_and_projection_lifecycle"]
    for item in cat_d.get("unit_upsert_scenarios", []):
        fixture_count += 1
        snap = item.get("snapshot", {})
        tid = snap.get("tenant_id", "")
        ref_tenants.add(tid)
        for ent in snap.get("entities", []):
            ref_entities.add((tid, ent.get("entity_id", "")))
        for edge in snap.get("edges", []):
            ref_entities.add((tid, edge.get("from_entity_id", "")))
            ref_entities.add((tid, edge.get("to_entity_id", "")))
            if edge.get("predicate") not in CANONICAL_PREDICATES:
                errors.append(f"workload_queries.json: invalid upsert predicate {edge.get('predicate')!r}")
    for item in cat_d.get("unit_replace_and_stale_scenarios", []):
        fixture_count += 1
        tid = item.get("tenant_id", "")
        ref_tenants.add(tid)
        ref_units.add((tid, item.get("memory_unit_id", "")))
    for item in cat_d.get("unit_retire_scenarios", []):
        fixture_count += 1
        tid = item.get("tenant_id", "")
        ref_tenants.add(tid)
        ref_units.add((tid, item.get("memory_unit_id", "")))
        for uid in item.get("surviving_unit_ids", []):
            ref_units.add((tid, uid))
    for item in cat_d.get("partial_and_full_deletion_scenarios", []):
        fixture_count += 1
        tid = item.get("tenant_id", "")
        ref_tenants.add(tid)
        ref_units.add((tid, item.get("partial_delete_unit_id", "")))
        for uid in item.get("full_lineage_unit_ids", []):
            ref_units.add((tid, uid))
        for uid in item.get("surviving_after_partial_unit_ids", []):
            ref_units.add((tid, uid))

    cat_e = workloads["E_concurrent_and_mixed_workloads"]
    mrw = cat_e.get("mixed_read_write_profiles", {})
    for tid in mrw.get("tenant_ids", []):
        ref_tenants.add(tid)
    for tid, eids in mrw.get("seed_entity_ids_by_tenant", {}).items():
        ref_tenants.add(tid)
        for eid in eids:
            ref_entities.add((tid, eid))
    for tid, uids in mrw.get("target_unit_ids_by_tenant", {}).items():
        ref_tenants.add(tid)
        for uid in uids:
            ref_units.add((tid, uid))
    cdel = cat_e.get("concurrent_delete_traversal_profiles", {})
    if cdel:
        tid = cdel.get("target_tenant_id", "")
        ref_tenants.add(tid)
        for eid in cdel.get("neighborhood_seed_ids", []):
            ref_entities.add((tid, eid))
        for uid in cdel.get("target_delete_unit_ids", []):
            ref_units.add((tid, uid))
    nn = cat_e.get("noisy_neighbor_profiles", {})
    if nn:
        wtid = nn.get("whale_tenant_id", "")
        ref_tenants.add(wtid)
        for eid in nn.get("whale_hub_entity_ids", []):
            ref_entities.add((wtid, eid))
        for stid, eids in nn.get("small_tenant_seed_ids", {}).items():
            ref_tenants.add(stid)
            for eid in eids:
                ref_entities.add((stid, eid))

    return ref_tenants, ref_entities, ref_units, ref_users, fixture_count


def validate_dataset_dir(
    dataset_dir: Path | str,
    *,
    raise_on_error: bool = True,
) -> ValidationReport:
    """Validate all serialized M6.8 dataset artifacts strictly from disk.

    Raises ``DatasetValidationError`` on any violation when ``raise_on_error=True``.
    """
    t0 = time.perf_counter()
    root = Path(dataset_dir).resolve()
    errors: list[str] = []

    manifest_path = root / "manifest.json"
    if not manifest_path.is_file():
        errors.append(f"Missing required manifest file: {manifest_path}")
        if raise_on_error:
            raise DatasetValidationError(errors)
        return ValidationReport(
            dataset_dir=root,
            tier=DatasetTier.S10K,
            seed=0,
            schema_version="",
            valid=False,
            counts={},
            artifact_checksums={},
            validation_seconds=time.perf_counter() - t0,
            errors=tuple(errors),
        )

    try:
        manifest_text = manifest_path.read_text(encoding="utf-8")
        if not manifest_text.strip():
            raise ValueError("manifest.json is empty")
        manifest = json.loads(manifest_text)
    except Exception as exc:
        errors.append(f"Failed to parse manifest.json: {exc}")
        if raise_on_error:
            raise DatasetValidationError(errors)
        return ValidationReport(
            dataset_dir=root,
            tier=DatasetTier.S10K,
            seed=0,
            schema_version="",
            valid=False,
            counts={},
            artifact_checksums={},
            validation_seconds=time.perf_counter() - t0,
            errors=tuple(errors),
        )

    _scan_forbidden_keys_and_key_order(manifest, path="manifest", errors=errors)

    schema_version = manifest.get("schema_version")
    if schema_version != DATASET_SCHEMA_VERSION:
        errors.append(
            f"manifest.schema_version={schema_version!r} != expected {DATASET_SCHEMA_VERSION!r}"
        )
    if manifest.get("ontology_version") != ONTOLOGY_VERSION:
        errors.append(
            f"manifest.ontology_version={manifest.get('ontology_version')!r} != {ONTOLOGY_VERSION!r}"
        )

    raw_tier = manifest.get("tier")
    try:
        spec = get_tier_spec(raw_tier)
    except ValueError as exc:
        errors.append(str(exc))
        if raise_on_error:
            raise DatasetValidationError(errors)
        return ValidationReport(
            dataset_dir=root,
            tier=DatasetTier.S10K,
            seed=int(manifest.get("seed") or 0),
            schema_version=str(schema_version or ""),
            valid=False,
            counts={},
            artifact_checksums={},
            validation_seconds=time.perf_counter() - t0,
            errors=tuple(errors),
        )

    seed = manifest.get("seed")
    if not isinstance(seed, int) or isinstance(seed, bool):
        errors.append(f"manifest.seed must be an integer, got {seed!r}")
        seed = 0

    # 1. Verify artifact presence, non-emptiness, size, and SHA-256 checksums.
    manifest_artifacts = manifest.get("artifacts")
    actual_checksums: dict[str, str] = {}
    if not isinstance(manifest_artifacts, dict):
        errors.append("manifest.artifacts missing or not an object")
    else:
        for fname in ARTIFACT_FILENAMES:
            apath = root / fname
            if not apath.is_file():
                errors.append(f"Missing required artifact: {fname}")
                continue
            digest, size_bytes = _sha256_file(apath)
            actual_checksums[fname] = digest
            if size_bytes == 0:
                errors.append(f"Artifact {fname} is empty (0 bytes)")
                continue
            expected_entry = manifest_artifacts.get(fname)
            if not isinstance(expected_entry, dict):
                errors.append(f"manifest.artifacts missing entry for {fname}")
                continue
            if expected_entry.get("sha256") != digest:
                errors.append(
                    f"{fname}: SHA-256 mismatch (actual={digest}, manifest={expected_entry.get('sha256')})"
                )
            if expected_entry.get("size_bytes") != size_bytes:
                errors.append(
                    f"{fname}: size_bytes mismatch (actual={size_bytes}, manifest={expected_entry.get('size_bytes')})"
                )

    if errors and any("Missing required artifact" in e or "is empty" in e for e in errors):
        if raise_on_error:
            raise DatasetValidationError(errors)
        return ValidationReport(
            dataset_dir=root,
            tier=spec.tier,
            seed=seed,
            schema_version=str(schema_version or ""),
            valid=False,
            counts={},
            artifact_checksums=actual_checksums,
            validation_seconds=time.perf_counter() - t0,
            errors=tuple(errors),
        )

    # 2. Parse workload_queries.json first so we know which referenced IDs to verify during streaming.
    wq_path = root / "workload_queries.json"
    try:
        wq_obj = json.loads(wq_path.read_text(encoding="utf-8"))
    except Exception as exc:
        errors.append(f"workload_queries.json: invalid JSON ({exc})")
        wq_obj = {}
    _scan_forbidden_keys_and_key_order(wq_obj, path="workload_queries", errors=errors)
    if wq_obj.get("tier") != spec.tier.value:
        errors.append(f"workload_queries.json: tier {wq_obj.get('tier')!r} != {spec.tier.value!r}")
    if wq_obj.get("seed") != seed:
        errors.append(f"workload_queries.json: seed {wq_obj.get('seed')!r} != {seed!r}")
    ref_tenants, ref_entities, ref_units, ref_users, wq_fixture_count = _collect_workload_query_references(
        wq_obj, errors=errors
    )

    # 3. Validate tenants_users.jsonl
    tenant_users: dict[str, set[str]] = {}
    all_users_owner_tenant: dict[str, str] = {}
    prev_tenant_id: str | None = None
    tenant_record_count = 0
    total_users = 0

    with (root / "tenants_users.jsonl").open("r", encoding="utf-8") as fp:
        for lineno, raw_line in enumerate(fp, start=1):
            if not raw_line.strip():
                errors.append(f"tenants_users.jsonl:{lineno}: blank line")
                continue
            try:
                rec = json.loads(raw_line)
            except Exception as exc:
                errors.append(f"tenants_users.jsonl:{lineno}: malformed JSON ({exc})")
                continue
            tenant_record_count += 1
            _scan_forbidden_keys_and_key_order(
                rec, path=f"tenants_users[{lineno}]", errors=errors
            )
            tid = rec.get("tenant_id")
            if _parse_uuid(tid, field_name=f"tenants_users[{lineno}].tenant_id", errors=errors) is None:
                continue
            if prev_tenant_id is not None and tid <= prev_tenant_id:
                if tid == prev_tenant_id:
                    errors.append(f"tenants_users.jsonl:{lineno}: duplicate tenant_id {tid}")
                else:
                    errors.append(f"tenants_users.jsonl:{lineno}: non-monotonic tenant_id order ({tid} <= {prev_tenant_id})")
            prev_tenant_id = tid
            if tid in tenant_users:
                errors.append(f"tenants_users.jsonl:{lineno}: duplicate tenant_id {tid}")
                continue
            u_set: set[str] = set()
            users = rec.get("users")
            if not isinstance(users, list) or not users:
                errors.append(f"tenants_users.jsonl:{lineno}: missing or empty users list")
            else:
                for u_idx, u in enumerate(users):
                    uid = u.get("user_id")
                    if _parse_uuid(uid, field_name=f"tenants_users[{lineno}].users[{u_idx}].user_id", errors=errors) is None:
                        continue
                    if uid in all_users_owner_tenant:
                        errors.append(f"tenants_users.jsonl:{lineno}: duplicate user_id {uid}")
                        continue
                    role = u.get("role")
                    if role not in _VALID_ROLES:
                        errors.append(f"tenants_users.jsonl:{lineno}: invalid user role {role!r}")
                    if u.get("principal") != f"user:{uid}":
                        errors.append(f"tenants_users.jsonl:{lineno}: principal mismatch for {uid}")
                    all_users_owner_tenant[uid] = tid
                    u_set.add(uid)
                    total_users += 1
            tenant_users[tid] = u_set

    if tenant_record_count != spec.target_tenants:
        errors.append(
            f"tenants_users.jsonl: tenant count {tenant_record_count} != target {spec.target_tenants}"
        )

    # 4. Validate units_meta.jsonl (streamed; retain compact per-unit tuple for snapshot cross-check).
    # unit_index[uid] = (tenant_id, source_version, deletion_state, is_retired)
    unit_index: dict[str, tuple[str, int, str, bool]] = {}
    prev_unit_key: tuple[str, str] | None = None
    unit_record_count = 0
    active_units_count = 0
    retired_units_count = 0
    tombstoned_units_count = 0

    with (root / "units_meta.jsonl").open("r", encoding="utf-8") as fp:
        for lineno, raw_line in enumerate(fp, start=1):
            if not raw_line.strip():
                errors.append(f"units_meta.jsonl:{lineno}: blank line")
                continue
            try:
                rec = json.loads(raw_line)
            except Exception as exc:
                errors.append(f"units_meta.jsonl:{lineno}: malformed JSON ({exc})")
                continue
            unit_record_count += 1
            _scan_forbidden_keys_and_key_order(rec, path=f"units_meta[{lineno}]", errors=errors)

            tid = rec.get("tenant_id")
            uid = rec.get("memory_unit_id")
            owner_uid = rec.get("owner_user_id")
            if (
                _parse_uuid(tid, field_name=f"units_meta[{lineno}].tenant_id", errors=errors) is None
                or _parse_uuid(uid, field_name=f"units_meta[{lineno}].memory_unit_id", errors=errors) is None
                or _parse_uuid(owner_uid, field_name=f"units_meta[{lineno}].owner_user_id", errors=errors) is None
            ):
                continue

            if tid not in tenant_users:
                errors.append(f"units_meta.jsonl:{lineno}: unresolved tenant_id {tid}")
            elif owner_uid not in tenant_users[tid]:
                errors.append(
                    f"units_meta.jsonl:{lineno}: owner_user_id {owner_uid} does not belong to tenant {tid}"
                )
            if rec.get("owner_principal") != f"user:{owner_uid}":
                errors.append(f"units_meta.jsonl:{lineno}: owner_principal mismatch for {uid}")

            ukey = (tid, uid)
            if prev_unit_key is not None and ukey <= prev_unit_key:
                if ukey == prev_unit_key:
                    errors.append(f"units_meta.jsonl:{lineno}: duplicate (tenant_id, memory_unit_id) {ukey}")
                else:
                    errors.append(f"units_meta.jsonl:{lineno}: non-monotonic ordering at {ukey}")
            prev_unit_key = ukey

            if uid in unit_index:
                errors.append(f"units_meta.jsonl:{lineno}: duplicate memory_unit_id {uid}")
                continue

            vis = rec.get("visibility_scope")
            if vis not in _VALID_VISIBILITY_SCOPES:
                errors.append(f"units_meta.jsonl:{lineno}: invalid visibility_scope {vis!r}")
            dstate = rec.get("deletion_state")
            if dstate not in _VALID_DELETION_STATES:
                errors.append(f"units_meta.jsonl:{lineno}: invalid deletion_state {dstate!r}")
            is_ret = rec.get("is_retired")
            if not isinstance(is_ret, bool):
                errors.append(f"units_meta.jsonl:{lineno}: is_retired must be bool")
                is_ret = False
            sver = rec.get("source_version")
            if not isinstance(sver, int) or isinstance(sver, bool) or sver < 1:
                errors.append(f"units_meta.jsonl:{lineno}: source_version must be int >= 1, got {sver!r}")
                sver = 1

            rec_from = _parse_utc_timestamp(
                rec.get("recorded_from"), field_name=f"units_meta[{lineno}].recorded_from", errors=errors
            )
            rec_to_raw = rec.get("recorded_to")
            rec_to = (
                _parse_utc_timestamp(rec_to_raw, field_name=f"units_meta[{lineno}].recorded_to", errors=errors)
                if rec_to_raw is not None
                else None
            )
            del_at_raw = rec.get("deleted_at")
            del_at = (
                _parse_utc_timestamp(del_at_raw, field_name=f"units_meta[{lineno}].deleted_at", errors=errors)
                if del_at_raw is not None
                else None
            )

            if rec_from is not None and rec_to is not None and rec_to <= rec_from:
                errors.append(f"units_meta.jsonl:{lineno}: recorded_to <= recorded_from")
            if rec_from is not None and del_at is not None and del_at < rec_from:
                errors.append(f"units_meta.jsonl:{lineno}: deleted_at < recorded_from")

            # Lifecycle consistency checks
            if dstate == DeletionState.ACTIVE.value and not is_ret:
                active_units_count += 1
                if rec_to is not None or del_at is not None:
                    errors.append(f"units_meta.jsonl:{lineno}: active non-retired unit has recorded_to or deleted_at")
            elif dstate == DeletionState.ACTIVE.value and is_ret:
                retired_units_count += 1
                if rec_to is None or del_at is not None:
                    errors.append(f"units_meta.jsonl:{lineno}: retired unit must have recorded_to and no deleted_at")
            elif dstate == DeletionState.COMPLETED.value:
                tombstoned_units_count += 1
                if del_at is None or is_ret:
                    errors.append(f"units_meta.jsonl:{lineno}: tombstoned unit must have deleted_at and is_retired=False")

            unit_index[uid] = (tid, sver, str(dstate), is_ret)

    if active_units_count != spec.active_units:
        errors.append(f"units_meta.jsonl: active_units {active_units_count} != target {spec.active_units}")
    if retired_units_count != spec.retired_units:
        errors.append(f"units_meta.jsonl: retired_units {retired_units_count} != target {spec.retired_units}")
    if tombstoned_units_count != spec.tombstoned_units:
        errors.append(f"units_meta.jsonl: tombstoned_units {tombstoned_units_count} != target {spec.tombstoned_units}")

    # 5. Stream and validate snapshots.jsonl per tenant for bounded RAM at S500K.
    prev_snap_key: tuple[str, str] | None = None
    seen_snapshot_uids: set[str] = set()
    seen_global_edge_ids: set[bytes] = set()
    seen_ref_entities: set[tuple[str, str]] = set()
    seen_ref_units: set[tuple[str, str]] = set()

    snapshot_record_count = 0
    total_entities = 0
    total_assertions = 0
    total_multi_assertion_entities = 0
    total_unique_edges = 0
    total_edge_sources = 0
    total_multi_source_edges = 0
    measured_max_hub_degree = 0
    tenant_edge_counts: list[tuple[str, int]] = []

    current_tenant: str | None = None
    tenant_entity_meta: dict[str, tuple[str, str]] = {}  # eid -> (entity_type, canonical_key)
    tenant_entity_assert_counts: dict[str, int] = {}
    tenant_edge_triples_by_id: dict[str, tuple[str, str, str]] = {}  # edge_id -> (from, pred, to)
    tenant_edge_id_by_triple: dict[tuple[str, str, str], str] = {}
    tenant_edge_source_counts: dict[str, int] = {}
    tenant_node_degree: dict[str, int] = {}
    tenant_referenced_endpoints: set[str] = set()

    def _flush_tenant_state() -> None:
        nonlocal total_entities, total_multi_assertion_entities
        nonlocal total_unique_edges, total_multi_source_edges, measured_max_hub_degree
        if current_tenant is None:
            return
        # Check every edge endpoint exists in this SAME tenant's asserted entities.
        missing_endpoints = tenant_referenced_endpoints - tenant_entity_meta.keys()
        if missing_endpoints:
            sample = sorted(missing_endpoints)[:5]
            errors.append(
                f"snapshots.jsonl: tenant {current_tenant} has {len(missing_endpoints)} unresolved or cross-tenant "
                f"edge endpoint(s), sample={sample}"
            )
        total_entities += len(tenant_entity_meta)
        total_multi_assertion_entities += sum(
            1 for cnt in tenant_entity_assert_counts.values() if cnt > 1
        )
        t_unique_edges = len(tenant_edge_triples_by_id)
        total_unique_edges += t_unique_edges
        tenant_edge_counts.append((current_tenant, t_unique_edges))
        total_multi_source_edges += sum(
            1 for cnt in tenant_edge_source_counts.values() if cnt > 1
        )
        if tenant_node_degree:
            t_max_deg = max(tenant_node_degree.values())
            if t_max_deg > measured_max_hub_degree:
                measured_max_hub_degree = t_max_deg
        for eid in tenant_entity_meta:
            if (current_tenant, eid) in ref_entities:
                seen_ref_entities.add((current_tenant, eid))

        tenant_entity_meta.clear()
        tenant_entity_assert_counts.clear()
        tenant_edge_triples_by_id.clear()
        tenant_edge_id_by_triple.clear()
        tenant_edge_source_counts.clear()
        tenant_node_degree.clear()
        tenant_referenced_endpoints.clear()

    with (root / "snapshots.jsonl").open("r", encoding="utf-8") as fp:
        for lineno, raw_line in enumerate(fp, start=1):
            if not raw_line.strip():
                errors.append(f"snapshots.jsonl:{lineno}: blank line")
                continue
            try:
                snap = json.loads(raw_line)
            except Exception as exc:
                errors.append(f"snapshots.jsonl:{lineno}: malformed JSON ({exc})")
                continue
            snapshot_record_count += 1
            _scan_forbidden_keys_and_key_order(snap, path=f"snapshots[{lineno}]", errors=errors)

            tid = snap.get("tenant_id")
            uid = snap.get("memory_unit_id")
            if (
                _parse_uuid(tid, field_name=f"snapshots[{lineno}].tenant_id", errors=errors) is None
                or _parse_uuid(uid, field_name=f"snapshots[{lineno}].memory_unit_id", errors=errors) is None
            ):
                continue

            skey = (tid, uid)
            if prev_snap_key is not None and skey <= prev_snap_key:
                if skey == prev_snap_key:
                    errors.append(f"snapshots.jsonl:{lineno}: duplicate snapshot key {skey}")
                else:
                    errors.append(f"snapshots.jsonl:{lineno}: non-monotonic snapshot order at {skey}")
            prev_snap_key = skey

            if tid != current_tenant:
                _flush_tenant_state()
                current_tenant = tid

            if uid in seen_snapshot_uids:
                errors.append(f"snapshots.jsonl:{lineno}: duplicate memory_unit_id {uid}")
                continue
            seen_snapshot_uids.add(uid)

            meta = unit_index.get(uid)
            if meta is None:
                errors.append(f"snapshots.jsonl:{lineno}: snapshot references unknown memory_unit_id {uid}")
                continue
            meta_tid, meta_ver, meta_dstate, meta_ret = meta
            if meta_tid != tid:
                errors.append(
                    f"snapshots.jsonl:{lineno}: cross-tenant snapshot mismatch (snap={tid}, meta={meta_tid})"
                )
            if snap.get("source_version") != meta_ver:
                errors.append(f"snapshots.jsonl:{lineno}: source_version mismatch for {uid}")
            if snap.get("deletion_state") != meta_dstate:
                errors.append(f"snapshots.jsonl:{lineno}: deletion_state mismatch for {uid}")
            if snap.get("is_retired") != meta_ret:
                errors.append(f"snapshots.jsonl:{lineno}: is_retired mismatch for {uid}")

            if (tid, uid) in ref_units:
                seen_ref_units.add((tid, uid))

            s_vf = snap.get("valid_from")
            s_vt = snap.get("valid_to")
            s_rf = snap.get("recorded_from")
            s_rt = snap.get("recorded_to")
            dt_vf = _parse_utc_timestamp(s_vf, field_name=f"snapshots[{lineno}].valid_from", errors=errors) if s_vf is not None else None
            dt_vt = _parse_utc_timestamp(s_vt, field_name=f"snapshots[{lineno}].valid_to", errors=errors) if s_vt is not None else None
            dt_rf = _parse_utc_timestamp(s_rf, field_name=f"snapshots[{lineno}].recorded_from", errors=errors) if s_rf is not None else None
            dt_rt = _parse_utc_timestamp(s_rt, field_name=f"snapshots[{lineno}].recorded_to", errors=errors) if s_rt is not None else None
            if dt_vf is not None and dt_vt is not None and dt_vt <= dt_vf:
                errors.append(f"snapshots.jsonl:{lineno}: snapshot valid_to <= valid_from")
            if dt_rf is not None and dt_rt is not None and dt_rt <= dt_rf:
                errors.append(f"snapshots.jsonl:{lineno}: snapshot recorded_to <= recorded_from")

            s_entities = snap.get("entities")
            s_edges = snap.get("edges")
            if not isinstance(s_entities, list) or not isinstance(s_edges, list):
                errors.append(f"snapshots.jsonl:{lineno}: entities and edges must be lists")
                continue

            if (meta_ret or meta_dstate != DeletionState.ACTIVE.value) and (s_entities or s_edges):
                errors.append(
                    f"snapshots.jsonl:{lineno}: retired/deleted unit {uid} must not carry active entities/edges"
                )

            # Validate assertions inside snapshot
            seen_unit_eids: set[str] = set()
            prev_eid: str | None = None
            for a_idx, ent in enumerate(s_entities):
                eid = ent.get("entity_id")
                etype = ent.get("entity_type")
                ckey = ent.get("canonical_key")
                a_uid = ent.get("memory_unit_id")
                a_etype = ent.get("asserted_entity_type")
                a_ckey = ent.get("asserted_canonical_key")

                if not isinstance(eid, str) or not eid:
                    errors.append(f"snapshots.jsonl:{lineno}.entities[{a_idx}]: invalid entity_id")
                    continue
                if prev_eid is not None and eid <= prev_eid:
                    errors.append(f"snapshots.jsonl:{lineno}.entities[{a_idx}]: entities not strictly sorted by entity_id")
                prev_eid = eid
                if eid in seen_unit_eids:
                    errors.append(f"snapshots.jsonl:{lineno}: duplicate assertion (entity_id={eid}, unit={uid})")
                    continue
                seen_unit_eids.add(eid)

                if a_uid != uid:
                    errors.append(f"snapshots.jsonl:{lineno}: assertion memory_unit_id {a_uid} != {uid}")
                if etype not in CANONICAL_ENTITY_TYPES:
                    errors.append(f"snapshots.jsonl:{lineno}: non-canonical entity_type {etype!r}")
                if a_etype is not None and a_etype not in CANONICAL_ENTITY_TYPES:
                    errors.append(f"snapshots.jsonl:{lineno}: non-canonical asserted_entity_type {a_etype!r}")
                if not isinstance(ckey, str) or not ckey:
                    errors.append(f"snapshots.jsonl:{lineno}: invalid canonical_key for {eid}")
                if a_ckey is not None and (not isinstance(a_ckey, str) or not a_ckey):
                    errors.append(f"snapshots.jsonl:{lineno}: invalid asserted_canonical_key for {eid}")

                existing_em = tenant_entity_meta.get(eid)
                if existing_em is None:
                    tenant_entity_meta[eid] = (str(etype), str(ckey))
                    tenant_entity_assert_counts[eid] = 1
                else:
                    if existing_em != (str(etype), str(ckey)):
                        errors.append(
                            f"snapshots.jsonl:{lineno}: inconsistent entity metadata for {eid}"
                        )
                    tenant_entity_assert_counts[eid] += 1
                total_assertions += 1

            # Validate edge sources inside snapshot
            seen_unit_edge_ids: set[str] = set()
            prev_edge_sort_key: tuple[str, str, str, str] | None = None
            for e_idx, edge in enumerate(s_edges):
                edge_id = edge.get("edge_id")
                edge_uuid = _parse_uuid(
                    edge_id, field_name=f"snapshots[{lineno}].edges[{e_idx}].edge_id", errors=errors
                )
                if edge_uuid is None:
                    continue
                from_eid = edge.get("from_entity_id")
                pred = edge.get("predicate")
                to_eid = edge.get("to_entity_id")
                e_uid = edge.get("memory_unit_id")

                if not isinstance(from_eid, str) or not isinstance(to_eid, str) or not from_eid or not to_eid:
                    errors.append(f"snapshots.jsonl:{lineno}.edges[{e_idx}]: invalid endpoints")
                    continue
                if from_eid == to_eid:
                    errors.append(f"snapshots.jsonl:{lineno}.edges[{e_idx}]: self-loop edge on {from_eid}")
                if pred not in CANONICAL_PREDICATES:
                    errors.append(f"snapshots.jsonl:{lineno}.edges[{e_idx}]: invalid predicate {pred!r}")
                if e_uid != uid:
                    errors.append(f"snapshots.jsonl:{lineno}.edges[{e_idx}]: edge memory_unit_id {e_uid} != {uid}")

                sort_key = (from_eid, str(pred), to_eid, edge_id)
                if prev_edge_sort_key is not None and sort_key <= prev_edge_sort_key:
                    errors.append(f"snapshots.jsonl:{lineno}.edges[{e_idx}]: edges not canonically sorted")
                prev_edge_sort_key = sort_key

                if edge_id in seen_unit_edge_ids:
                    errors.append(f"snapshots.jsonl:{lineno}: duplicate (edge_id={edge_id}, unit={uid})")
                    continue
                seen_unit_edge_ids.add(edge_id)

                e_vf_raw = edge.get("valid_from")
                e_vt_raw = edge.get("valid_to")
                e_vf = _parse_utc_timestamp(e_vf_raw, field_name=f"snapshots[{lineno}].edges[{e_idx}].valid_from", errors=errors) if e_vf_raw is not None else None
                e_vt = _parse_utc_timestamp(e_vt_raw, field_name=f"snapshots[{lineno}].edges[{e_idx}].valid_to", errors=errors) if e_vt_raw is not None else None
                if e_vf is not None and e_vt is not None and e_vt <= e_vf:
                    errors.append(f"snapshots.jsonl:{lineno}.edges[{e_idx}]: valid_to <= valid_from")

                triple = (from_eid, str(pred), to_eid)
                existing_triple = tenant_edge_triples_by_id.get(edge_id)
                if existing_triple is None:
                    # First time seeing this edge_id in this tenant: ensure not used in a prior tenant!
                    edge_bytes = edge_uuid.bytes
                    if edge_bytes in seen_global_edge_ids:
                        errors.append(f"snapshots.jsonl:{lineno}: edge_id {edge_id} reused across tenants")
                    else:
                        seen_global_edge_ids.add(edge_bytes)
                    prior_eid_for_triple = tenant_edge_id_by_triple.get(triple)
                    if prior_eid_for_triple is not None and prior_eid_for_triple != edge_id:
                        errors.append(
                            f"snapshots.jsonl:{lineno}: duplicate triple {triple} with distinct edge_ids "
                            f"{prior_eid_for_triple} and {edge_id}"
                        )
                    tenant_edge_triples_by_id[edge_id] = triple
                    tenant_edge_id_by_triple[triple] = edge_id
                    tenant_edge_source_counts[edge_id] = 1
                    tenant_node_degree[from_eid] = tenant_node_degree.get(from_eid, 0) + 1
                    tenant_node_degree[to_eid] = tenant_node_degree.get(to_eid, 0) + 1
                else:
                    if existing_triple != triple:
                        errors.append(
                            f"snapshots.jsonl:{lineno}: edge_id {edge_id} triple mismatch "
                            f"({triple} != {existing_triple})"
                        )
                    tenant_edge_source_counts[edge_id] += 1

                tenant_referenced_endpoints.add(from_eid)
                tenant_referenced_endpoints.add(to_eid)
                total_edge_sources += 1

    _flush_tenant_state()

    # 6. Cross-check 1:1 coverage between units_meta and snapshots, plus exact tier targets.
    if len(seen_snapshot_uids) != len(unit_index):
        errors.append(
            f"snapshots.jsonl count ({len(seen_snapshot_uids)}) != units_meta.jsonl count ({len(unit_index)})"
        )
    if total_unique_edges != spec.target_edges:
        errors.append(f"Unique directed edge count {total_unique_edges} != target {spec.target_edges}")
    if total_entities != spec.target_entities:
        errors.append(f"Entity count {total_entities} != target {spec.target_entities}")
    if total_edge_sources <= total_unique_edges:
        errors.append("Dataset lacks multi-source edge provenance (edge_sources <= unique_edges)")
    if total_assertions <= total_entities:
        errors.append("Dataset lacks multi-assertion entity provenance (assertions <= entities)")
    if not (spec.hub_degree_min <= measured_max_hub_degree <= spec.hub_degree_max):
        errors.append(
            f"Measured max_hub_degree={measured_max_hub_degree} outside tier range "
            f"[{spec.hub_degree_min}, {spec.hub_degree_max}]"
        )
    for idx in range(len(tenant_edge_counts) - 1):
        tid_a, cnt_a = tenant_edge_counts[idx]
        tid_b, cnt_b = tenant_edge_counts[idx + 1]
        if cnt_a < cnt_b:
            errors.append(
                f"Tenant edge skew is not monotonically non-increasing: "
                f"{tid_a} ({cnt_a}) < {tid_b} ({cnt_b})"
            )

    # 7. Cross-check workload_queries.json references resolved strictly within their declared tenant.
    missing_q_tenants = {t for t in ref_tenants if t and t not in tenant_users}
    if missing_q_tenants:
        errors.append(f"workload_queries.json references unknown tenant_id(s): {sorted(missing_q_tenants)[:5]}")
    missing_q_entities = {pair for pair in ref_entities if pair[0] and pair[1] and pair not in seen_ref_entities}
    if missing_q_entities:
        errors.append(
            f"workload_queries.json references {len(missing_q_entities)} unresolved or cross-tenant entity_id(s): "
            f"{sorted(missing_q_entities)[:3]}"
        )
    missing_q_units = {pair for pair in ref_units if pair[0] and pair[1] and pair not in seen_ref_units}
    if missing_q_units:
        errors.append(
            f"workload_queries.json references {len(missing_q_units)} unresolved or cross-tenant memory_unit_id(s): "
            f"{sorted(missing_q_units)[:3]}"
        )
    for tid, uid in ref_users:
        if not tid or not uid:
            continue
        if tid not in tenant_users or uid not in tenant_users[tid]:
            errors.append(f"workload_queries.json references invalid/cross-tenant user ({tid}, {uid})")

    # 8. Cross-check manifest record counts & summary counts against independently measured values.
    measured_counts = {
        "active_units": active_units_count,
        "assertions": total_assertions,
        "edge_sources": total_edge_sources,
        "entities": total_entities,
        "max_hub_degree": measured_max_hub_degree,
        "multi_assertion_entities": total_multi_assertion_entities,
        "multi_source_edges": total_multi_source_edges,
        "retired_units": retired_units_count,
        "tenants": tenant_record_count,
        "tombstoned_units": tombstoned_units_count,
        "total_units": unit_record_count,
        "unique_edges": total_unique_edges,
        "users": total_users,
        "workload_query_fixtures": wq_fixture_count,
    }
    manifest_counts = manifest.get("counts", {})
    if isinstance(manifest_counts, dict):
        for k, actual_v in measured_counts.items():
            if manifest_counts.get(k) != actual_v:
                errors.append(f"manifest.counts.{k}={manifest_counts.get(k)} != actual {actual_v}")

    if isinstance(manifest_artifacts, dict):
        expected_rec_counts = {
            "tenants_users.jsonl": tenant_record_count,
            "units_meta.jsonl": unit_record_count,
            "snapshots.jsonl": snapshot_record_count,
            "workload_queries.json": wq_fixture_count,
        }
        for fname, actual_rc in expected_rec_counts.items():
            entry = manifest_artifacts.get(fname)
            if isinstance(entry, dict) and entry.get("record_count") != actual_rc:
                errors.append(
                    f"manifest.artifacts.{fname}.record_count={entry.get('record_count')} != actual {actual_rc}"
                )

    elapsed = time.perf_counter() - t0
    if errors and raise_on_error:
        raise DatasetValidationError(errors)

    return ValidationReport(
        dataset_dir=root,
        tier=spec.tier,
        seed=seed,
        schema_version=str(schema_version or ""),
        valid=(len(errors) == 0),
        counts=measured_counts,
        artifact_checksums=actual_checksums,
        validation_seconds=elapsed,
        errors=tuple(errors),
    )
