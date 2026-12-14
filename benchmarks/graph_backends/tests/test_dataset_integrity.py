"""Disk-based dataset integrity validation and negative mutation tests for M6.8."""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

import pytest

from benchmarks.graph_backends.dataset.generator import (
    ARTIFACT_FILENAMES,
    ORBI_BENCH_SEED,
    DatasetTier,
    generate_dataset,
)
from benchmarks.graph_backends.dataset.validation import (
    DatasetValidationError,
    validate_dataset_dir,
)


def _refresh_manifest_checksums(ds_dir: Path) -> None:
    """Recompute artifact checksums/sizes in manifest.json so semantic checks are tested directly."""
    manifest_path = ds_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    for fname in ARTIFACT_FILENAMES:
        raw = (ds_dir / fname).read_bytes()
        manifest["artifacts"][fname]["sha256"] = hashlib.sha256(raw).hexdigest()
        manifest["artifacts"][fname]["size_bytes"] = len(raw)
    manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )


@pytest.fixture(scope="module")
def s10k_dataset_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("s10k_integrity") / "S10K"
    generate_dataset(DatasetTier.S10K, out, seed=ORBI_BENCH_SEED)
    return out


def test_s10k_serialized_artifacts_pass_independent_validation(s10k_dataset_dir: Path) -> None:
    report = validate_dataset_dir(s10k_dataset_dir)
    assert report.valid is True
    assert report.errors == ()
    assert report.tier == DatasetTier.S10K
    assert report.seed == ORBI_BENCH_SEED
    assert report.counts["unique_edges"] == 10_000
    assert report.counts["entities"] == 2_500
    assert report.counts["tenants"] == 5
    assert report.counts["active_units"] == 4_000
    assert report.counts["retired_units"] == 400
    assert report.counts["tombstoned_units"] == 200
    assert report.counts["edge_sources"] > 10_000
    assert report.counts["assertions"] > 2_500
    assert report.counts["multi_source_edges"] > 0
    assert report.counts["multi_assertion_entities"] > 0
    assert 150 <= report.counts["max_hub_degree"] <= 400

    wq = json.loads((s10k_dataset_dir / "workload_queries.json").read_text(encoding="utf-8"))
    assert set(wq["workloads"].keys()) == {
        "A_seed_entity_lookup",
        "B_graph_traversal",
        "C_realistic_authorized_retrieval",
        "D_mutation_and_projection_lifecycle",
        "E_concurrent_and_mixed_workloads",
    }


def test_rejects_checksum_tampering(s10k_dataset_dir: Path, tmp_path: Path) -> None:
    corrupt = tmp_path / "corrupt_sha"
    shutil.copytree(s10k_dataset_dir, corrupt)
    with (corrupt / "tenants_users.jsonl").open("ab") as fp:
        fp.write(b" ")
    with pytest.raises(DatasetValidationError, match="SHA-256 mismatch"):
        validate_dataset_dir(corrupt)


def test_rejects_duplicate_memory_unit_id(s10k_dataset_dir: Path, tmp_path: Path) -> None:
    corrupt = tmp_path / "dup_uid"
    shutil.copytree(s10k_dataset_dir, corrupt)
    lines = (corrupt / "units_meta.jsonl").read_text(encoding="utf-8").splitlines()
    # Replace second line with exact duplicate of first line
    lines[1] = lines[0]
    (corrupt / "units_meta.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    _refresh_manifest_checksums(corrupt)

    with pytest.raises(DatasetValidationError, match="duplicate"):
        validate_dataset_dir(corrupt)


def test_rejects_unresolved_edge_endpoint(s10k_dataset_dir: Path, tmp_path: Path) -> None:
    corrupt = tmp_path / "missing_endpoint"
    shutil.copytree(s10k_dataset_dir, corrupt)
    lines = (corrupt / "snapshots.jsonl").read_text(encoding="utf-8").splitlines()
    mutated = False
    for i, line in enumerate(lines):
        obj = json.loads(line)
        if obj["edges"]:
            obj["edges"][0]["to_entity_id"] = "artifact:does_not_exist_999999"
            obj["edges"].sort(
                key=lambda e: (e["from_entity_id"], e["predicate"], e["to_entity_id"], e["edge_id"])
            )
            lines[i] = json.dumps(obj, sort_keys=True, separators=(",", ":"))
            mutated = True
            break
    assert mutated
    (corrupt / "snapshots.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    _refresh_manifest_checksums(corrupt)

    with pytest.raises(DatasetValidationError, match="unresolved or cross-tenant edge endpoint"):
        validate_dataset_dir(corrupt)


def test_rejects_cross_tenant_owner_reference(s10k_dataset_dir: Path, tmp_path: Path) -> None:
    corrupt = tmp_path / "cross_tenant"
    shutil.copytree(s10k_dataset_dir, corrupt)
    tenant_rows = [
        json.loads(line)
        for line in (corrupt / "tenants_users.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    other_tenant_user_id = tenant_rows[1]["users"][0]["user_id"]

    u_lines = (corrupt / "units_meta.jsonl").read_text(encoding="utf-8").splitlines()
    first_u = json.loads(u_lines[0])
    first_u["owner_user_id"] = other_tenant_user_id
    first_u["owner_principal"] = f"user:{other_tenant_user_id}"
    u_lines[0] = json.dumps(first_u, sort_keys=True, separators=(",", ":"))
    (corrupt / "units_meta.jsonl").write_text("\n".join(u_lines) + "\n", encoding="utf-8")
    _refresh_manifest_checksums(corrupt)

    with pytest.raises(DatasetValidationError, match="does not belong to tenant"):
        validate_dataset_dir(corrupt)


def test_rejects_invalid_bitemporal_interval(s10k_dataset_dir: Path, tmp_path: Path) -> None:
    corrupt = tmp_path / "bad_time"
    shutil.copytree(s10k_dataset_dir, corrupt)
    lines = (corrupt / "snapshots.jsonl").read_text(encoding="utf-8").splitlines()
    mutated = False
    for i, line in enumerate(lines):
        obj = json.loads(line)
        if obj["edges"]:
            obj["edges"][0]["valid_from"] = "2026-06-01T00:00:00Z"
            obj["edges"][0]["valid_to"] = "2025-06-01T00:00:00Z"
            lines[i] = json.dumps(obj, sort_keys=True, separators=(",", ":"))
            mutated = True
            break
    assert mutated
    (corrupt / "snapshots.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    _refresh_manifest_checksums(corrupt)

    with pytest.raises(DatasetValidationError, match="valid_to <= valid_from"):
        validate_dataset_dir(corrupt)


@pytest.mark.parametrize("forbidden_key", ["content", "summary", "source_provenance"])
def test_rejects_forbidden_plaintext_fields(
    s10k_dataset_dir: Path, tmp_path: Path, forbidden_key: str
) -> None:
    corrupt = tmp_path / f"plaintext_{forbidden_key}"
    shutil.copytree(s10k_dataset_dir, corrupt)
    lines = (corrupt / "snapshots.jsonl").read_text(encoding="utf-8").splitlines()
    first = json.loads(lines[0])
    first[forbidden_key] = "secret personal memory text"
    lines[0] = json.dumps(first, sort_keys=True, separators=(",", ":"))
    (corrupt / "snapshots.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    _refresh_manifest_checksums(corrupt)

    with pytest.raises(DatasetValidationError, match="forbidden plaintext field"):
        validate_dataset_dir(corrupt)


def test_rejects_retired_unit_with_active_facts(s10k_dataset_dir: Path, tmp_path: Path) -> None:
    corrupt = tmp_path / "retired_with_facts"
    shutil.copytree(s10k_dataset_dir, corrupt)
    lines = (corrupt / "snapshots.jsonl").read_text(encoding="utf-8").splitlines()
    mutated = False
    for i, line in enumerate(lines):
        obj = json.loads(line)
        if obj["is_retired"] is True:
            obj["entities"] = [
                {
                    "asserted_canonical_key": "person_bad",
                    "asserted_entity_type": "person",
                    "attributes": {"domain": "engineering"},
                    "canonical_key": "person_bad",
                    "entity_id": "person:bad_retired",
                    "entity_type": "person",
                    "label": "Bad Retired",
                    "memory_unit_id": obj["memory_unit_id"],
                }
            ]
            lines[i] = json.dumps(obj, sort_keys=True, separators=(",", ":"))
            mutated = True
            break
    assert mutated
    (corrupt / "snapshots.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    _refresh_manifest_checksums(corrupt)

    with pytest.raises(DatasetValidationError, match="retired/deleted unit"):
        validate_dataset_dir(corrupt)


def test_failed_validation_prevents_atomic_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from benchmarks.graph_backends.dataset import validation as val_mod

    def _always_fail(path: Path | str, *, raise_on_error: bool = True):
        raise DatasetValidationError(["injected validation failure"])

    monkeypatch.setattr(val_mod, "validate_dataset_dir", _always_fail)
    out_dir = tmp_path / "unpublished_S10K"
    with pytest.raises(DatasetValidationError, match="injected validation failure"):
        generate_dataset(DatasetTier.S10K, out_dir, seed=ORBI_BENCH_SEED, validate=True)

    assert not out_dir.exists(), "Dataset directory was published despite validation failure"
    assert list(tmp_path.iterdir()) == [], "Staging directory was not cleaned up on failure"


def test_rejects_invalid_ontology_predicate(s10k_dataset_dir: Path, tmp_path: Path) -> None:
    corrupt = tmp_path / "bad_pred"
    shutil.copytree(s10k_dataset_dir, corrupt)
    lines = (corrupt / "snapshots.jsonl").read_text(encoding="utf-8").splitlines()
    mutated = False
    for i, line in enumerate(lines):
        obj = json.loads(line)
        if obj["edges"]:
            obj["edges"][0]["predicate"] = "non_canonical_bogus_predicate"
            obj["edges"].sort(
                key=lambda e: (e["from_entity_id"], e["predicate"], e["to_entity_id"], e["edge_id"])
            )
            lines[i] = json.dumps(obj, sort_keys=True, separators=(",", ":"))
            mutated = True
            break
    assert mutated
    (corrupt / "snapshots.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    _refresh_manifest_checksums(corrupt)

    with pytest.raises(DatasetValidationError, match="invalid predicate"):
        validate_dataset_dir(corrupt)


def test_rejects_non_monotonic_unit_ordering(s10k_dataset_dir: Path, tmp_path: Path) -> None:
    corrupt = tmp_path / "bad_order"
    shutil.copytree(s10k_dataset_dir, corrupt)
    lines = (corrupt / "units_meta.jsonl").read_text(encoding="utf-8").splitlines()
    lines[0], lines[1] = lines[1], lines[0]
    (corrupt / "units_meta.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    _refresh_manifest_checksums(corrupt)

    with pytest.raises(DatasetValidationError, match="non-monotonic ordering"):
        validate_dataset_dir(corrupt)
