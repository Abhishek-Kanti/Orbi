"""Pytest fixtures for Orbi M0 unit and integration tests."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools


@pytest.fixture(scope="session")
def m0_settings() -> OrbiSettings:
    """Return test settings defaulting to local compose PG/OpenFGA, stub model, and default feature flags."""
    return OrbiSettings(
        model_provider="stub",
        model_name="stub-deterministic-v1",
        memory_tools_enabled=False,
        memory_curation_enabled=False,
        memory_extraction_enabled=False,
        conversation_memory_enabled=False,
    )


@pytest.fixture(scope="session")
def db_pools(m0_settings: OrbiSettings) -> Iterator[DatabasePools]:
    """Open and tear down shared DatabasePools for M0 integration tests."""
    pools = DatabasePools(m0_settings)
    pools.open(wait=True, timeout=15.0)
    try:
        yield pools
    finally:
        pools.close(timeout=5.0)
