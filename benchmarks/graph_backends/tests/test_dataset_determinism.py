"""Determinism tests for the M6.8 canonical synthetic dataset generator."""

from __future__ import annotations

import random
from pathlib import Path

import pytest

from benchmarks.graph_backends.dataset.generator import (
    ARTIFACT_FILENAMES,
    ORBI_BENCH_SEED,
    DatasetTier,
    generate_dataset,
)


def test_s10k_generation_is_byte_identical_across_independent_runs(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a" / "S10K"
    dir_b = tmp_path / "run_b" / "S10K"

    # Perturb global random state differently before each run; generator must remain unaffected.
    random.seed(11111)
    _ = [random.random() for _ in range(17)]
    state_before_a = random.getstate()
    res_a = generate_dataset(DatasetTier.S10K, dir_a, seed=ORBI_BENCH_SEED)
    assert random.getstate() == state_before_a, "generate_dataset mutated global random state"

    random.seed(999999)
    _ = [random.randint(0, 1_000_000) for _ in range(53)]
    state_before_b = random.getstate()
    res_b = generate_dataset(DatasetTier.S10K, dir_b, seed=ORBI_BENCH_SEED)
    assert random.getstate() == state_before_b, "generate_dataset mutated global random state"

    assert res_a.validated is True
    assert res_b.validated is True
    assert res_a.counts == res_b.counts
    assert res_a.manifest_sha256 == res_b.manifest_sha256

    for filename in (*ARTIFACT_FILENAMES, "manifest.json"):
        bytes_a = (dir_a / filename).read_bytes()
        bytes_b = (dir_b / filename).read_bytes()
        assert bytes_a == bytes_b, f"Artifact {filename} differed between independent runs"
        if filename in ARTIFACT_FILENAMES:
            assert res_a.artifacts[filename].sha256 == res_b.artifacts[filename].sha256


def test_overwrite_guard_and_atomic_replace(tmp_path: Path) -> None:
    out_dir = tmp_path / "S10K"
    res1 = generate_dataset(DatasetTier.S10K, out_dir, seed=ORBI_BENCH_SEED)

    with pytest.raises(FileExistsError):
        generate_dataset(DatasetTier.S10K, out_dir, seed=ORBI_BENCH_SEED, overwrite=False)

    res2 = generate_dataset(DatasetTier.S10K, out_dir, seed=ORBI_BENCH_SEED, overwrite=True)
    assert res1.manifest_sha256 == res2.manifest_sha256
    # Ensure no leftover staging/backup sibling directories remain.
    siblings = [p.name for p in tmp_path.iterdir()]
    assert siblings == ["S10K"]
