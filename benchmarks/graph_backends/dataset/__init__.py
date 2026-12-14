"""Canonical synthetic dataset generation and disk-based validation for M6.8."""

from __future__ import annotations

from benchmarks.graph_backends.dataset.generator import (
    DATASET_SCHEMA_VERSION,
    FORBIDDEN_PLAINTEXT_KEYS,
    ORBI_BENCH_SEED,
    DatasetTier,
    GenerationResult,
    TierSpec,
    generate_dataset,
    get_tier_spec,
)
from benchmarks.graph_backends.dataset.validation import (
    DatasetValidationError,
    ValidationReport,
    validate_dataset_dir,
)

__all__ = [
    "DATASET_SCHEMA_VERSION",
    "FORBIDDEN_PLAINTEXT_KEYS",
    "ORBI_BENCH_SEED",
    "DatasetTier",
    "DatasetValidationError",
    "GenerationResult",
    "TierSpec",
    "ValidationReport",
    "generate_dataset",
    "get_tier_spec",
    "validate_dataset_dir",
]
