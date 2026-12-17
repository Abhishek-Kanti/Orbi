"""Canonical streaming PostgreSQL bulk loader for M6.8 datasets (S10K, S100K, S500K).

Loads committed Increment 1 dataset artifacts into an isolated benchmark PostgreSQL instance:
1. Verifies manifest SHA-256 checksums before loading.
2. Applies existing Alembic migrations (0001..0016) unchanged against the target database.
3. Streams canonical rows via PostgreSQL ``COPY ... FROM STDIN`` in FK-safe order while
   embedding Option 1A ``_orbi_meta`` structural provenance inside ``memory_entity_assertions``.
4. Runs ``ANALYZE`` and optionally applies benchmark-only ``pg_tuned_indexes.sql`` with
   strictly separate timing measurements.
5. Verifies exact row counts against ``manifest.json`` and computes canonical
   ``ProjectionDigest`` parity via production ``PostgresAuthoritativeGraphFactStore``.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg
from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from psycopg.rows import dict_row

from benchmarks.graph_backends.dataset.generator import (
    ARTIFACT_FILENAMES,
    DatasetTier,
    get_tier_spec,
)
from benchmarks.graph_backends.dataset.validation import _sha256_file
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod09_authz import AuthorizationService, format_ref
from orbi.modules.mod09_authz.client import TupleKey
from orbi.modules.mod10_memory.graph_pg import (
    PostgresAuthoritativeGraphFactStore,
    compute_canonical_projection_digest,
)
from orbi.modules.mod10_memory.models import DeletionState
from orbi.modules.mod10_memory.ports import (
    ORBI_ASSERTION_META_KEY,
    ProjectedEdgeSource,
    ProjectedEntityAssertion,
    ProjectionDigest,
)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_DEFAULT_TUNED_INDEXES_SQL = (
    Path(__file__).resolve().parents[1] / "configs" / "pg_tuned_indexes.sql"
)


@dataclass(frozen=True)
class LoadResult:
    """Structured timing, row-count, and digest-parity record for one dataset load."""

    profile: str
    tier: DatasetTier
    dataset_dir: Path
    manifest_sha256: str
    migration_seconds: float
    data_load_seconds: float
    analyze_seconds: float
    index_build_seconds: float
    total_seconds: float
    row_counts: dict[str, int]
    row_counts_matched: bool
    digest_sha256: str | None
    expected_digest_sha256: str | None
    digest_matched: bool | None
    digest_seconds: float
    throughput_edges_per_sec: float
    throughput_units_per_sec: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "analyze_seconds": round(self.analyze_seconds, 4),
            "data_load_seconds": round(self.data_load_seconds, 4),
            "dataset_dir": str(self.dataset_dir),
            "digest_matched": self.digest_matched,
            "digest_seconds": round(self.digest_seconds, 4),
            "digest_sha256": self.digest_sha256,
            "expected_digest_sha256": self.expected_digest_sha256,
            "index_build_seconds": round(self.index_build_seconds, 4),
            "manifest_sha256": self.manifest_sha256,
            "migration_seconds": round(self.migration_seconds, 4),
            "profile": self.profile,
            "row_counts": dict(self.row_counts),
            "row_counts_matched": self.row_counts_matched,
            "throughput_edges_per_sec": round(self.throughput_edges_per_sec, 2),
            "throughput_units_per_sec": round(self.throughput_units_per_sec, 2),
            "tier": self.tier.value,
            "total_seconds": round(self.total_seconds, 4),
        }


def verify_manifest_checksums(dataset_dir: Path | str) -> tuple[dict[str, Any], str]:
    """Verify every artifact SHA-256 and byte size against ``manifest.json`` before loading."""
    root = Path(dataset_dir).resolve()
    manifest_path = root / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Missing dataset manifest: {manifest_path}")
    manifest_sha, _ = _sha256_file(manifest_path)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    artifacts = manifest.get("artifacts", {})
    for fname in ARTIFACT_FILENAMES:
        apath = root / fname
        if not apath.is_file():
            raise FileNotFoundError(f"Missing dataset artifact: {apath}")
        actual_sha, actual_size = _sha256_file(apath)
        expected = artifacts.get(fname, {})
        if expected.get("sha256") != actual_sha:
            raise ValueError(
                f"Manifest checksum mismatch for {fname}: actual={actual_sha}, expected={expected.get('sha256')}"
            )
        if expected.get("size_bytes") != actual_size:
            raise ValueError(
                f"Manifest size mismatch for {fname}: actual={actual_size}, expected={expected.get('size_bytes')}"
            )
    return manifest, manifest_sha


def run_alembic_upgrade(database_url: str) -> float:
    """Run existing production Alembic migrations (0001..0016) unchanged on ``database_url``."""
    t0 = time.perf_counter()
    alembic_ini = _REPO_ROOT / "alembic.ini"
    cfg = AlembicConfig(str(alembic_ini))
    sa_url = database_url
    if sa_url.startswith("postgresql://"):
        sa_url = sa_url.replace("postgresql://", "postgresql+psycopg://", 1)
    cfg.set_main_option("sqlalchemy.url", sa_url)
    # alembic/env.py reads OrbiSettings().sqlalchemy_database_url (ORBI_DATABASE_URL).
    prev_env = os.environ.get("ORBI_DATABASE_URL")
    os.environ["ORBI_DATABASE_URL"] = database_url
    try:
        alembic_command.upgrade(cfg, "head")
    finally:
        if prev_env is None:
            os.environ.pop("ORBI_DATABASE_URL", None)
        else:
            os.environ["ORBI_DATABASE_URL"] = prev_env
    return time.perf_counter() - t0


def _deterministic_assertion_uuid(tenant_id: str, entity_id: str, memory_unit_id: str) -> str:
    digest = hashlib.blake2b(
        f"m68-assert:{tenant_id}:{entity_id}:{memory_unit_id}".encode("utf-8"),
        digest_size=16,
    ).digest()
    raw = bytearray(digest)
    raw[6] = (raw[6] & 0x0F) | 0x50
    raw[8] = (raw[8] & 0x3F) | 0x80
    return str(UUID(bytes=bytes(raw)))


def _deterministic_content_hash(tenant_id: str, memory_unit_id: str, source_version: int) -> str:
    return hashlib.sha256(
        f"m68-zero-plaintext:{tenant_id}:{memory_unit_id}:{source_version}".encode("utf-8")
    ).hexdigest()


def _parse_iso_opt(raw: str | None) -> datetime | None:
    if raw is None:
        return None
    return datetime.fromisoformat(raw.replace("Z", "+00:00"))


def compute_disk_projection_digest(
    dataset_dir: Path | str,
    *,
    tenant_id: UUID | None = None,
) -> ProjectionDigest:
    """Compute canonical ``ProjectionDigest`` independently from serialized ``snapshots.jsonl``."""
    snaps_path = Path(dataset_dir).resolve() / "snapshots.jsonl"
    unit_versions: dict[tuple[UUID, UUID], int] = {}
    assertions: list[tuple[UUID, ProjectedEntityAssertion]] = []
    edge_sources: list[tuple[UUID, ProjectedEdgeSource]] = []
    target_tid_str = str(tenant_id) if tenant_id is not None else None

    with snaps_path.open("r", encoding="utf-8") as fp:
        for line in fp:
            if not line.strip():
                continue
            row = json.loads(line)
            if row["deletion_state"] != DeletionState.ACTIVE.value or row["is_retired"]:
                continue
            if target_tid_str is not None and row["tenant_id"] != target_tid_str:
                continue
            tid = UUID(row["tenant_id"])
            uid = UUID(row["memory_unit_id"])
            sver = int(row["source_version"])
            if row["entities"] or row["edges"]:
                unit_versions[(tid, uid)] = sver
            for ent in row["entities"]:
                assertions.append(
                    (
                        tid,
                        ProjectedEntityAssertion(
                            entity_id=ent["entity_id"],
                            entity_type=ent["entity_type"],
                            canonical_key=ent["canonical_key"],
                            memory_unit_id=uid,
                            label=ent.get("label", ""),
                            attributes=dict(ent.get("attributes", {})),
                            asserted_entity_type=ent.get("asserted_entity_type"),
                            asserted_canonical_key=ent.get("asserted_canonical_key"),
                        ),
                    )
                )
            for ed in row["edges"]:
                edge_sources.append(
                    (
                        tid,
                        ProjectedEdgeSource(
                            edge_id=UUID(ed["edge_id"]),
                            from_entity_id=ed["from_entity_id"],
                            predicate=ed["predicate"],
                            to_entity_id=ed["to_entity_id"],
                            memory_unit_id=uid,
                            attributes=dict(ed.get("attributes", {})),
                            valid_from=_parse_iso_opt(ed.get("valid_from")),
                            valid_to=_parse_iso_opt(ed.get("valid_to")),
                        ),
                    )
                )

    return compute_canonical_projection_digest(
        tenant_id=tenant_id,
        unit_versions=unit_versions,
        assertions=assertions,
        edge_sources=edge_sources,
    )


def apply_tuned_indexes(
    database_url: str,
    *,
    sql_path: Path | str = _DEFAULT_TUNED_INDEXES_SQL,
) -> float:
    """Apply benchmark-only ``pg_tuned_indexes.sql`` and return exact build duration (seconds)."""
    sql_text = Path(sql_path).read_text(encoding="utf-8")
    t0 = time.perf_counter()
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("SET statement_timeout = 0")
        for stmt in _split_sql_statements(sql_text):
            conn.execute(stmt)
    return time.perf_counter() - t0


def _split_sql_statements(sql_text: str) -> list[str]:
    cleaned_lines = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        cleaned_lines.append(line)
    joined = "\n".join(cleaned_lines)
    return [part.strip() for part in joined.split(";") if part.strip()]


def load_dataset_into_postgres(
    *,
    database_url: str,
    dataset_dir: Path | str,
    profile: str,
    apply_tuned_indexes_sql: bool = False,
    tuned_indexes_path: Path | str = _DEFAULT_TUNED_INDEXES_SQL,
    verify_digest: bool = True,
    digest_tenant_id: UUID | None = None,
    statement_timeout_ms: int = 5000,
) -> LoadResult:
    """Validate manifest, migrate, bulk COPY canonical data, verify counts & digest parity.

    Args:
        database_url: Direct PostgreSQL connection string (``postgresql://...``).
        dataset_dir: Directory containing Increment 1 artifacts and ``manifest.json``.
        profile: Logical profile name (``"pg_current"`` or ``"pg_tuned"``).
        apply_tuned_indexes_sql: When ``True``, applies ``pg_tuned_indexes.sql`` AFTER data load
            and measures index creation time separately.
        verify_digest: Verify canonical ``ProjectionDigest`` parity between PostgreSQL and disk.
        digest_tenant_id: Optional tenant filter for digest verification (``None`` = global).
        statement_timeout_ms: Post-load default ``statement_timeout`` set on the benchmark DB
            (defaults to ``5000`` ms per M6.8 §7.1).
    """
    t_total_0 = time.perf_counter()
    ds_root = Path(dataset_dir).resolve()
    manifest, manifest_sha = verify_manifest_checksums(ds_root)
    spec = get_tier_spec(manifest["tier"])
    expected_counts: dict[str, int] = manifest["counts"]

    # 1. Ensure production Alembic schema (0001..0016) is at head (disable timeout during DDL).
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("ALTER DATABASE orbi RESET statement_timeout")
    migration_seconds = run_alembic_upgrade(database_url)

    # 2. Bulk load canonical data using streaming psycopg COPY in FK-safe order.
    t_load_0 = time.perf_counter()
    with psycopg.connect(database_url, autocommit=False, row_factory=dict_row) as conn:
        conn.execute("SET LOCAL statement_timeout = 0")
        conn.execute("SET LOCAL synchronous_commit = off")

        # Clean existing benchmark rows cleanly via CASCADE on tenants/users.
        conn.execute(
            "TRUNCATE TABLE orbi_app.tenants, orbi_app.users RESTART IDENTITY CASCADE"
        )

        # 2a. Tenants, users, and tenant_memberships
        tenants_rows: list[tuple[Any, ...]] = []
        users_rows: list[tuple[Any, ...]] = []
        membership_rows: list[tuple[Any, ...]] = []
        with (ds_root / "tenants_users.jsonl").open("r", encoding="utf-8") as fp:
            for line in fp:
                if not line.strip():
                    continue
                rec = json.loads(line)
                tid = rec["tenant_id"]
                t_idx = int(rec["tenant_index"])
                tenants_rows.append(
                    (tid, f"bench-tenant-{t_idx:03d}", f"Bench Tenant {t_idx:03d}", "HOUSEHOLD")
                )
                for u_i, u in enumerate(rec["users"]):
                    uid = u["user_id"]
                    users_rows.append(
                        (uid, f"bench_u_{t_idx:03d}_{u_i}", f"Bench User {t_idx:03d}-{u_i}", "ACTIVE")
                    )
                    membership_rows.append((tid, uid, u["role"]))

        with conn.cursor().copy(
            "COPY orbi_app.tenants (tenant_id, slug, display_name, tenant_kind) FROM STDIN"
        ) as copy:
            for row in tenants_rows:
                copy.write_row(row)

        with conn.cursor().copy(
            "COPY orbi_app.users (user_id, handle, display_name, status) FROM STDIN"
        ) as copy:
            for row in users_rows:
                copy.write_row(row)

        with conn.cursor().copy(
            "COPY orbi_app.tenant_memberships (tenant_id, user_id, role) FROM STDIN"
        ) as copy:
            for row in membership_rows:
                copy.write_row(row)

        # 2b. Memory units (zero plaintext: content=NULL, summary=NULL, source_provenance=NULL)
        with conn.cursor().copy(
            """
            COPY orbi_memory.memory_units (
                memory_unit_id,
                tenant_id,
                created_by_user_id,
                owner_principal,
                visibility_scope,
                sharing_basis,
                is_sensitive,
                content,
                summary,
                content_hash,
                source_provenance,
                trust_tier,
                confidence,
                resolution_origin,
                valid_from,
                valid_to,
                recorded_from,
                recorded_to,
                deletion_state,
                deleted_at,
                deletion_completed_at,
                source_version,
                sync_state,
                embedding_sync_state
            ) FROM STDIN
            """
        ) as copy:
            with (ds_root / "units_meta.jsonl").open("r", encoding="utf-8") as fp:
                for line in fp:
                    if not line.strip():
                        continue
                    rec = json.loads(line)
                    vis = rec["visibility_scope"]
                    sharing_basis = None if vis == "private_user" else f"benchmark_{vis}"
                    del_state = rec["deletion_state"]
                    del_at = rec["deleted_at"]
                    del_completed_at = del_at if del_state == DeletionState.COMPLETED.value else None
                    rec_from = rec["recorded_from"]
                    sver = int(rec["source_version"])
                    copy.write_row(
                        (
                            rec["memory_unit_id"],
                            rec["tenant_id"],
                            rec["owner_user_id"],
                            rec["owner_principal"],
                            vis,
                            sharing_basis,
                            False,
                            None,
                            None,
                            _deterministic_content_hash(rec["tenant_id"], rec["memory_unit_id"], sver),
                            None,
                            "user_explicit",
                            1.0,
                            "CREATE",
                            rec_from,
                            None,
                            rec_from,
                            rec["recorded_to"],
                            del_state,
                            del_at,
                            del_completed_at,
                            sver,
                            "SYNCED",
                            "INDEXED",
                        )
                    )

        # 2c. Stream snapshots.jsonl per tenant -> COPY entities, assertions, edges, edge_sources.
        cur_tenant: str | None = None
        t_entities: dict[str, tuple[str, str]] = {}
        t_assertions: list[tuple[Any, ...]] = []
        t_edges: dict[str, tuple[str, str, str]] = {}
        t_edge_sources: list[tuple[Any, ...]] = []

        def _flush_tenant_copy() -> None:
            if cur_tenant is None:
                return
            with conn.cursor().copy(
                "COPY orbi_memory.memory_entities (tenant_id, entity_id, entity_type, canonical_key) FROM STDIN"
            ) as copy:
                for eid in sorted(t_entities):
                    etype, ckey = t_entities[eid]
                    copy.write_row((cur_tenant, eid, etype, ckey))

            with conn.cursor().copy(
                """
                COPY orbi_memory.memory_entity_assertions (
                    assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes
                ) FROM STDIN
                """
            ) as copy:
                for row in t_assertions:
                    copy.write_row(row)

            with conn.cursor().copy(
                """
                COPY orbi_memory.memory_edges (
                    edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                ) FROM STDIN
                """
            ) as copy:
                for edge_id in sorted(t_edges):
                    f_eid, pred, to_eid = t_edges[edge_id]
                    copy.write_row((edge_id, cur_tenant, f_eid, pred, to_eid))

            with conn.cursor().copy(
                """
                COPY orbi_memory.memory_edge_sources (
                    tenant_id, edge_id, memory_unit_id, attributes, valid_from, valid_to
                ) FROM STDIN
                """
            ) as copy:
                for row in t_edge_sources:
                    copy.write_row(row)

            t_entities.clear()
            t_assertions.clear()
            t_edges.clear()
            t_edge_sources.clear()

        with (ds_root / "snapshots.jsonl").open("r", encoding="utf-8") as fp:
            for line in fp:
                if not line.strip():
                    continue
                snap = json.loads(line)
                if snap["deletion_state"] != DeletionState.ACTIVE.value or snap["is_retired"]:
                    continue
                tid = snap["tenant_id"]
                uid = snap["memory_unit_id"]
                if tid != cur_tenant:
                    _flush_tenant_copy()
                    cur_tenant = tid

                for ent in snap["entities"]:
                    eid = ent["entity_id"]
                    etype = ent["entity_type"]
                    ckey = ent["canonical_key"]
                    t_entities.setdefault(eid, (etype, ckey))
                    attrs_with_meta = dict(ent.get("attributes", {}))
                    attrs_with_meta[ORBI_ASSERTION_META_KEY] = {
                        "entity_type": ent.get("asserted_entity_type") or etype,
                        "canonical_key": ent.get("asserted_canonical_key") or ckey,
                    }
                    t_assertions.append(
                        (
                            _deterministic_assertion_uuid(tid, eid, uid),
                            tid,
                            eid,
                            uid,
                            ent.get("label", ""),
                            json.dumps(attrs_with_meta, sort_keys=True, separators=(",", ":")),
                        )
                    )

                for ed in snap["edges"]:
                    edge_id = ed["edge_id"]
                    t_edges.setdefault(
                        edge_id, (ed["from_entity_id"], ed["predicate"], ed["to_entity_id"])
                    )
                    t_edge_sources.append(
                        (
                            tid,
                            edge_id,
                            uid,
                            json.dumps(ed.get("attributes", {}), sort_keys=True, separators=(",", ":")),
                            ed.get("valid_from"),
                            ed.get("valid_to"),
                        )
                    )

        _flush_tenant_copy()
        conn.commit()
    data_load_seconds = time.perf_counter() - t_load_0

    # 3. VACUUM ANALYZE all loaded tables (symmetric across profiles; populates PG visibility map
    #    for true 0-heap-fetch Index-Only Scans and updates planner statistics).
    t_analyze_0 = time.perf_counter()
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("SET statement_timeout = 0")
        for tbl in (
            "orbi_app.tenants",
            "orbi_app.users",
            "orbi_app.tenant_memberships",
            "orbi_memory.memory_units",
            "orbi_memory.memory_entities",
            "orbi_memory.memory_entity_assertions",
            "orbi_memory.memory_edges",
            "orbi_memory.memory_edge_sources",
        ):
            conn.execute(f"VACUUM ANALYZE {tbl}")
    analyze_seconds = time.perf_counter() - t_analyze_0

    # 4. Benchmark-only index build for pg_tuned (strictly timed separately).
    index_build_seconds = 0.0
    if apply_tuned_indexes_sql:
        index_build_seconds = apply_tuned_indexes(database_url, sql_path=tuned_indexes_path)

    # 5. Verify exact row counts against manifest.json.
    with psycopg.connect(database_url, autocommit=True, row_factory=dict_row) as conn:
        conn.execute("SET statement_timeout = 0")
        row_counts = {
            "tenants": int(conn.execute("SELECT count(*) AS c FROM orbi_app.tenants").fetchone()["c"]),
            "users": int(conn.execute("SELECT count(*) AS c FROM orbi_app.users").fetchone()["c"]),
            "total_units": int(
                conn.execute("SELECT count(*) AS c FROM orbi_memory.memory_units").fetchone()["c"]
            ),
            "active_units": int(
                conn.execute(
                    "SELECT count(*) AS c FROM orbi_memory.memory_units "
                    "WHERE deletion_state = 'ACTIVE' AND recorded_to IS NULL"
                ).fetchone()["c"]
            ),
            "retired_units": int(
                conn.execute(
                    "SELECT count(*) AS c FROM orbi_memory.memory_units "
                    "WHERE deletion_state = 'ACTIVE' AND recorded_to IS NOT NULL"
                ).fetchone()["c"]
            ),
            "tombstoned_units": int(
                conn.execute(
                    "SELECT count(*) AS c FROM orbi_memory.memory_units "
                    "WHERE deletion_state = 'COMPLETED'"
                ).fetchone()["c"]
            ),
            "entities": int(
                conn.execute("SELECT count(*) AS c FROM orbi_memory.memory_entities").fetchone()["c"]
            ),
            "assertions": int(
                conn.execute(
                    "SELECT count(*) AS c FROM orbi_memory.memory_entity_assertions"
                ).fetchone()["c"]
            ),
            "unique_edges": int(
                conn.execute("SELECT count(*) AS c FROM orbi_memory.memory_edges").fetchone()["c"]
            ),
            "edge_sources": int(
                conn.execute(
                    "SELECT count(*) AS c FROM orbi_memory.memory_edge_sources"
                ).fetchone()["c"]
            ),
        }

    row_counts_matched = all(
        row_counts[k] == int(expected_counts[k]) for k in row_counts if k in expected_counts
    )
    if not row_counts_matched:
        mismatches = {
            k: (row_counts[k], expected_counts.get(k))
            for k in row_counts
            if k in expected_counts and row_counts[k] != int(expected_counts[k])
        }
        raise ValueError(f"Loaded PostgreSQL row counts do not match manifest: {mismatches}")

    # 6. Verify canonical ProjectionDigest parity against independent disk oracle.
    digest_sha256: str | None = None
    expected_digest_sha256: str | None = None
    digest_matched: bool | None = None
    digest_seconds = 0.0
    if verify_digest:
        td0 = time.perf_counter()
        settings = OrbiSettings(
            database_url=database_url,
            db_pool_min_size=1,
            db_pool_max_size=2,
            memory_pool_min_size=1,
            memory_pool_max_size=2,
            checkpoint_pool_min_size=1,
            checkpoint_pool_max_size=2,
        )
        with DatabasePools(settings) as pools:
            fact_store = PostgresAuthoritativeGraphFactStore(pools)
            pg_digest = fact_store.compute_authoritative_projection_digest(
                tenant_id=digest_tenant_id
            )
        disk_digest = compute_disk_projection_digest(ds_root, tenant_id=digest_tenant_id)
        digest_sha256 = pg_digest.digest_sha256
        expected_digest_sha256 = disk_digest.digest_sha256
        digest_matched = pg_digest == disk_digest
        digest_seconds = time.perf_counter() - td0
        if not digest_matched:
            raise ValueError(
                f"PostgreSQL ProjectionDigest mismatch: pg={pg_digest}, disk={disk_digest}"
            )

    # 7. Enforce hard query timeout (5,000 ms default) on the benchmark DB for all subsequent runs.
    if statement_timeout_ms > 0:
        with psycopg.connect(database_url, autocommit=True) as conn:
            conn.execute(f"ALTER DATABASE orbi SET statement_timeout = '{int(statement_timeout_ms)}ms'")

    total_seconds = time.perf_counter() - t_total_0
    return LoadResult(
        profile=profile,
        tier=spec.tier,
        dataset_dir=ds_root,
        manifest_sha256=manifest_sha,
        migration_seconds=migration_seconds,
        data_load_seconds=data_load_seconds,
        analyze_seconds=analyze_seconds,
        index_build_seconds=index_build_seconds,
        total_seconds=total_seconds,
        row_counts=row_counts,
        row_counts_matched=row_counts_matched,
        digest_sha256=digest_sha256,
        expected_digest_sha256=expected_digest_sha256,
        digest_matched=digest_matched,
        digest_seconds=digest_seconds,
        throughput_edges_per_sec=row_counts["unique_edges"] / max(data_load_seconds, 1e-6),
        throughput_units_per_sec=row_counts["total_units"] / max(data_load_seconds, 1e-6),
    )


def seed_openfga_for_dataset(
    *,
    authz_service: AuthorizationService,
    dataset_dir: Path | str,
    tenant_ids: Sequence[str] | None = None,
    batch_size: int = 80,
) -> dict[str, int]:
    """Bootstrap OpenFGA and seed tenant memberships + active memory_unit ACL tuples for Mode B runs."""
    from orbi.modules.mod09_authz.client import OpenFGAClientError

    ds_root = Path(dataset_dir).resolve()
    policy = authz_service.bootstrap()
    target_tenants = set(tenant_ids) if tenant_ids is not None else None

    tuples_to_write: list[TupleKey] = []
    tenant_count = 0
    unit_count = 0

    with (ds_root / "tenants_users.jsonl").open("r", encoding="utf-8") as fp:
        for line in fp:
            if not line.strip():
                continue
            rec = json.loads(line)
            tid = rec["tenant_id"]
            if target_tenants is not None and tid not in target_tenants:
                continue
            tenant_count += 1
            t_ref = format_ref("tenant", tid)
            for u in rec["users"]:
                u_ref = format_ref("user", u["user_id"])
                tuples_to_write.append(TupleKey(user=u_ref, relation="member", object=t_ref))
                if u["role"] == "OWNER":
                    tuples_to_write.append(TupleKey(user=u_ref, relation="admin", object=t_ref))

    with (ds_root / "units_meta.jsonl").open("r", encoding="utf-8") as fp:
        for line in fp:
            if not line.strip():
                continue
            rec = json.loads(line)
            tid = rec["tenant_id"]
            if target_tenants is not None and tid not in target_tenants:
                continue
            if rec["deletion_state"] != DeletionState.ACTIVE.value or rec["is_retired"]:
                continue
            unit_count += 1
            t_ref = format_ref("tenant", tid)
            u_ref = format_ref("user", rec["owner_user_id"])
            m_ref = format_ref("memory_unit", rec["memory_unit_id"])
            tuples_to_write.append(TupleKey(user=t_ref, relation="tenant", object=m_ref))
            tuples_to_write.append(TupleKey(user=u_ref, relation="owner_principal", object=m_ref))
            if rec["visibility_scope"] == "shared_tenant":
                tuples_to_write.append(TupleKey(user=t_ref, relation="shared_tenant", object=m_ref))

    written = 0
    for start in range(0, len(tuples_to_write), batch_size):
        chunk = tuples_to_write[start : start + batch_size]
        try:
            authz_service._client.write_tuples(
                policy.openfga_store_id,
                writes=chunk,
                authorization_model_id=policy.openfga_model_id,
            )
        except OpenFGAClientError:
            # Store already holds some tuples; fall back to idempotent convergence.
            authz_service.register_entity_tuples(writes=chunk)
        written += len(chunk)

    return {
        "seeded_tenants": tenant_count,
        "seeded_active_units": unit_count,
        "tuples_written": written,
    }
