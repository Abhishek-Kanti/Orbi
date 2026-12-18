"""MOD-10: Concrete PostgreSQL implementations of ``AuthoritativeGraphFactStore`` and ``KnowledgeGraphQueryPort``.

Sole runtime home of PostgreSQL SQL touching:
- ``orbi_memory.memory_entities``
- ``orbi_memory.memory_entity_assertions``
- ``orbi_memory.memory_edges``
- ``orbi_memory.memory_edge_sources``

Decision 1 (Option 1A):
- New assertions written via ``write_unit_facts`` record per-assertion structural provenance
  inside ``attributes["_orbi_meta"] = {"entity_type": ..., "canonical_key": ...}``, stripped
  transparently on all reads so caller-visible attributes remain clean.
- Legacy rows lacking ``_orbi_meta`` are loaded with complete, unfiltered per-entity assertion
  sets so ``graph_authz`` can verify whether ALL assertions on the entity are authorized before
  exposing table-level structural metadata (failing closed otherwise).

Decision 2 (Option 2A):
- ``write_unit_facts`` preserves caller-supplied ``entity_id``, ``entity_type``, ``canonical_key``,
  and ``predicate`` verbatim with zero automatic ontology mutation.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.errors import MemoryTenantMismatchError
from orbi.modules.mod10_memory.models import GraphEdgeInput, GraphEntityAssertionInput
from orbi.modules.mod10_memory.ports import (
    ORBI_ASSERTION_META_KEY,
    GraphDependencySummary,
    GraphPruneResult,
    GraphSeedCandidate,
    GraphTraversalQuery,
    ProjectedEdgeSource,
    ProjectedEntityAssertion,
    ProjectedUnitSnapshot,
    ProjectionDigest,
    ProjectionUnitKeysetPage,
    RawEdgeRecord,
    RawEdgeSource,
    RawEntityAssertion,
    RawEntityProfileRecord,
    RawGraphSubgraph,
)
from orbi.security.canonical import sha256_canonical_json


def _iso_or_none(dt: datetime | None) -> str | None:
    return dt.isoformat() if isinstance(dt, datetime) else None


def compute_canonical_projection_digest(
    *,
    tenant_id: UUID | None,
    unit_versions: Mapping[tuple[UUID, UUID], int],
    assertions: Sequence[tuple[UUID, ProjectedEntityAssertion]],
    edge_sources: Sequence[tuple[UUID, ProjectedEdgeSource]],
) -> ProjectionDigest:
    """Compute a deterministic zero-plaintext SHA-256 digest over projected assertions & edge sources."""
    norm_assertions: list[list[Any]] = []
    units_with_facts: set[tuple[UUID, UUID]] = set()
    for tid, a in assertions:
        key = (tid, a.memory_unit_id)
        units_with_facts.add(key)
        ver = int(unit_versions.get(key, 1))
        norm_assertions.append(
            [
                str(tid),
                str(a.memory_unit_id),
                ver,
                a.entity_id,
                a.entity_type,
                a.canonical_key,
                a.label,
                dict(a.attributes),
                a.asserted_entity_type,
                a.asserted_canonical_key,
            ]
        )
    norm_assertions.sort(key=lambda item: (item[0], item[1], item[3], item[4], item[5], item[6]))

    norm_edges: list[list[Any]] = []
    for tid, e in edge_sources:
        key = (tid, e.memory_unit_id)
        units_with_facts.add(key)
        ver = int(unit_versions.get(key, 1))
        norm_edges.append(
            [
                str(tid),
                str(e.memory_unit_id),
                ver,
                str(e.edge_id),
                e.from_entity_id,
                e.predicate,
                e.to_entity_id,
                dict(e.attributes),
                _iso_or_none(e.valid_from),
                _iso_or_none(e.valid_to),
            ]
        )
    norm_edges.sort(key=lambda item: (item[0], item[1], item[4], item[5], item[6], item[3]))

    digest = sha256_canonical_json(
        {
            "tenant_id": str(tenant_id) if tenant_id is not None else None,
            "assertions": norm_assertions,
            "edge_sources": norm_edges,
        },
        allow_floats=True,
    )
    return ProjectionDigest(
        tenant_id=tenant_id,
        unit_count=len(units_with_facts),
        assertion_count=len(norm_assertions),
        edge_source_count=len(norm_edges),
        digest_sha256=digest,
    )


def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _extract_assertion_meta_and_clean_attrs(
    raw_attributes: Any,
) -> tuple[dict[str, Any], str | None, str | None]:
    """Strip internal ``_orbi_meta`` and return ``(clean_attrs, asserted_entity_type, asserted_canonical_key)``."""
    if not isinstance(raw_attributes, Mapping):
        return {}, None, None
    clean: dict[str, Any] = {}
    asserted_type: str | None = None
    asserted_key: str | None = None
    for k, v in raw_attributes.items():
        if k == ORBI_ASSERTION_META_KEY:
            if isinstance(v, Mapping):
                raw_t = v.get("entity_type")
                raw_k = v.get("canonical_key")
                if isinstance(raw_t, str) and raw_t.strip():
                    asserted_type = raw_t.strip()
                if isinstance(raw_k, str) and raw_k.strip():
                    asserted_key = raw_k.strip()
            continue
        clean[k] = v
    return clean, asserted_type, asserted_key


def _term_matches_structural_value(term: str, value: str) -> bool:
    if not value:
        return False
    t_low = term.lower()
    v_low = value.lower()
    norm_term = t_low.replace(" ", "_")
    return (
        v_low == t_low
        or v_low == norm_term
        or t_low in v_low
        or norm_term in v_low
    )


class PostgresAuthoritativeGraphFactStore:
    """PostgreSQL-transactional authoritative graph-fact store (ADR-010, ADR-011)."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def write_unit_facts(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        graph_entities: Sequence[GraphEntityAssertionInput],
        graph_edges: Sequence[GraphEdgeInput],
    ) -> None:
        """Persist entity assertions and directed edges atomically inside caller transaction ``conn``."""
        for ent in graph_entities:
            eid = ent.entity_id.strip()
            etype = ent.entity_type.strip()
            ckey = ent.canonical_key.strip()
            if not eid or not etype or not ckey:
                raise ValueError("Graph entity_id, entity_type, and canonical_key must be non-empty")

            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entities (
                    tenant_id, entity_id, entity_type, canonical_key
                )
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (tenant_id, entity_id) DO UPDATE
                    SET updated_at = now()
                """,
                (tenant_id, eid, etype, ckey),
            )

            # Option 1A: preserve caller attributes cleanly and record per-assertion structural provenance.
            raw_ent_attrs = ent.attributes if isinstance(ent.attributes, Mapping) else {}
            stored_attrs = {
                k: v for k, v in dict(raw_ent_attrs).items() if k != ORBI_ASSERTION_META_KEY
            }
            stored_attrs[ORBI_ASSERTION_META_KEY] = {
                "entity_type": etype,
                "canonical_key": ckey,
            }

            conn.execute(
                """
                INSERT INTO orbi_memory.memory_entity_assertions (
                    assertion_id, tenant_id, entity_id, memory_unit_id, label, attributes
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, entity_id, memory_unit_id) DO UPDATE
                    SET label = EXCLUDED.label,
                        attributes = EXCLUDED.attributes,
                        updated_at = now()
                """,
                (
                    uuid4(),
                    tenant_id,
                    eid,
                    memory_unit_id,
                    ent.label.strip(),
                    Jsonb(stored_attrs),
                ),
            )

        for edge in graph_edges:
            from_id = edge.from_entity_id.strip()
            pred = edge.predicate.strip()
            to_id = edge.to_entity_id.strip()
            if not from_id or not pred or not to_id:
                raise ValueError("Graph edge endpoints and predicate must be non-empty")

            # Verify both endpoints exist inside this exact tenant (in addition to composite FK).
            found = conn.execute(
                """
                SELECT entity_id
                FROM orbi_memory.memory_entities
                WHERE tenant_id = %s AND entity_id = ANY(%s)
                """,
                (tenant_id, [from_id, to_id]),
            ).fetchall()
            found_ids = {r["entity_id"] for r in found}
            if from_id not in found_ids or to_id not in found_ids:
                raise MemoryTenantMismatchError(
                    f"Graph edge endpoints ({from_id!r}, {to_id!r}) must exist in tenant {tenant_id}"
                )

            edge_row = conn.execute(
                """
                INSERT INTO orbi_memory.memory_edges (
                    edge_id, tenant_id, from_entity_id, predicate, to_entity_id
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (tenant_id, from_entity_id, predicate, to_entity_id) DO UPDATE
                    SET updated_at = now()
                RETURNING edge_id
                """,
                (uuid4(), tenant_id, from_id, pred, to_id),
            ).fetchone()
            assert edge_row is not None
            conn.execute(
                """
                INSERT INTO orbi_memory.memory_edge_sources (
                    tenant_id, edge_id, memory_unit_id, attributes, valid_from, valid_to
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (edge_id, memory_unit_id) DO UPDATE
                    SET attributes = EXCLUDED.attributes,
                        valid_from = EXCLUDED.valid_from,
                        valid_to = EXCLUDED.valid_to
                """,
                (
                    tenant_id,
                    edge_row["edge_id"],
                    memory_unit_id,
                    Jsonb(dict(edge.attributes)),
                    edge.valid_from,
                    edge.valid_to,
                ),
            )

    def list_entity_ids(
        self,
        *,
        tenant_id: UUID,
        entity_type: str | None = None,
    ) -> set[str]:
        """Return canonical ``entity_id`` values within ``tenant_id`` (optionally filtered by type)."""
        with self._pools.memory_connection() as conn:
            if entity_type is not None:
                rows = conn.execute(
                    """
                    SELECT entity_id
                    FROM orbi_memory.memory_entities
                    WHERE tenant_id = %s AND lower(entity_type) = lower(%s)
                    """,
                    (tenant_id, entity_type.strip()),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT entity_id
                    FROM orbi_memory.memory_entities
                    WHERE tenant_id = %s
                    """,
                    (tenant_id,),
                ).fetchall()
        return {str(r["entity_id"]) for r in rows}

    def load_active_entity_profiles(
        self,
        *,
        tenant_id: UUID,
        entity_types: Sequence[str] | None = None,
    ) -> tuple[RawEntityProfileRecord, ...]:
        """Load active entity assertions with total per-entity assertion counts for ``EntityResolver``."""
        normalized_types = (
            [et.strip().lower() for et in entity_types if et and et.strip()]
            if entity_types is not None
            else None
        )
        if normalized_types is not None and not normalized_types:
            return ()

        with self._pools.memory_connection() as conn:
            if normalized_types is not None:
                rows = conn.execute(
                    """
                    SELECT
                        e.entity_id,
                        e.entity_type,
                        e.canonical_key,
                        a.memory_unit_id,
                        a.label,
                        a.attributes,
                        u.summary,
                        u.content
                    FROM orbi_memory.memory_entities e
                    JOIN orbi_memory.memory_entity_assertions a
                      ON a.tenant_id = e.tenant_id AND a.entity_id = e.entity_id
                    JOIN orbi_memory.memory_units u
                      ON u.tenant_id = a.tenant_id AND u.memory_unit_id = a.memory_unit_id
                    WHERE e.tenant_id = %s
                      AND (
                          lower(e.entity_type) = ANY(%s)
                          OR lower(COALESCE(a.attributes -> '_orbi_meta' ->> 'entity_type', '')) = ANY(%s)
                      )
                      AND u.deletion_state = 'ACTIVE'
                      AND u.recorded_to IS NULL
                    ORDER BY e.entity_id ASC, a.created_at ASC
                    """,
                    (tenant_id, normalized_types, normalized_types),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT
                        e.entity_id,
                        e.entity_type,
                        e.canonical_key,
                        a.memory_unit_id,
                        a.label,
                        a.attributes,
                        u.summary,
                        u.content
                    FROM orbi_memory.memory_entities e
                    JOIN orbi_memory.memory_entity_assertions a
                      ON a.tenant_id = e.tenant_id AND a.entity_id = e.entity_id
                    JOIN orbi_memory.memory_units u
                      ON u.tenant_id = a.tenant_id AND u.memory_unit_id = a.memory_unit_id
                    WHERE e.tenant_id = %s
                      AND u.deletion_state = 'ACTIVE'
                      AND u.recorded_to IS NULL
                    ORDER BY e.entity_id ASC, a.created_at ASC
                    """,
                    (tenant_id,),
                ).fetchall()

            if not rows:
                return ()

            entity_ids = list(dict.fromkeys(str(r["entity_id"]) for r in rows))
            # Unfiltered total assertion counts per entity to enforce Option 1A legacy fail-closed checks.
            total_rows = conn.execute(
                """
                SELECT entity_id, count(*) AS cnt
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s AND entity_id = ANY(%s)
                GROUP BY entity_id
                """,
                (tenant_id, entity_ids),
            ).fetchall()
            totals_by_entity = {str(r["entity_id"]): int(r["cnt"]) for r in total_rows}

        grouped_meta: dict[str, tuple[str, str]] = {}
        grouped_assertions: dict[str, list[RawEntityAssertion]] = {}
        for r in rows:
            eid = str(r["entity_id"])
            grouped_meta.setdefault(eid, (str(r["entity_type"]).strip(), str(r["canonical_key"]).strip()))
            clean_attrs, asserted_type, asserted_key = _extract_assertion_meta_and_clean_attrs(
                r["attributes"]
            )
            grouped_assertions.setdefault(eid, []).append(
                RawEntityAssertion(
                    entity_id=eid,
                    memory_unit_id=r["memory_unit_id"],
                    label=str(r["label"] or "").strip(),
                    attributes=clean_attrs,
                    asserted_entity_type=asserted_type,
                    asserted_canonical_key=asserted_key,
                    unit_summary=r["summary"],
                    unit_content=r["content"],
                )
            )

        profiles: list[RawEntityProfileRecord] = []
        for eid, assertions in grouped_assertions.items():
            etype, ckey = grouped_meta[eid]
            total_cnt = totals_by_entity.get(eid, 0)
            profiles.append(
                RawEntityProfileRecord(
                    tenant_id=tenant_id,
                    entity_id=eid,
                    entity_type=etype,
                    canonical_key=ckey,
                    assertions=tuple(assertions),
                    total_assertion_count=total_cnt,
                    assertions_complete=(total_cnt == len(assertions)),
                )
            )
        return tuple(profiles)

    def collect_deletion_dependencies(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_ids: Sequence[UUID],
    ) -> GraphDependencySummary:
        """Collect non-plaintext assertion, entity, and edge IDs linked to ``memory_unit_ids``."""
        targets = list(dict.fromkeys(memory_unit_ids))
        if not targets:
            return GraphDependencySummary(assertion_ids=(), entity_ids=(), edge_ids=())

        assertion_rows = conn.execute(
            """
            SELECT assertion_id, entity_id
            FROM orbi_memory.memory_entity_assertions
            WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
            """,
            (tenant_id, targets),
        ).fetchall()
        edge_source_rows = conn.execute(
            """
            SELECT edge_id
            FROM orbi_memory.memory_edge_sources
            WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
            """,
            (tenant_id, targets),
        ).fetchall()

        assertion_ids = tuple(sorted({r["assertion_id"] for r in assertion_rows}, key=str))
        entity_id_set: set[str] = {str(r["entity_id"]) for r in assertion_rows}
        edge_ids = tuple(sorted({r["edge_id"] for r in edge_source_rows}, key=str))
        if edge_ids:
            endpoint_rows = conn.execute(
                """
                SELECT from_entity_id, to_entity_id
                FROM orbi_memory.memory_edges
                WHERE tenant_id = %s AND edge_id = ANY(%s)
                """,
                (tenant_id, list(edge_ids)),
            ).fetchall()
            for er in endpoint_rows:
                if er["from_entity_id"]:
                    entity_id_set.add(str(er["from_entity_id"]))
                if er["to_entity_id"]:
                    entity_id_set.add(str(er["to_entity_id"]))
        entity_ids = tuple(sorted(entity_id_set))
        return GraphDependencySummary(
            assertion_ids=assertion_ids,
            entity_ids=entity_ids,
            edge_ids=edge_ids,
        )

    def prune_unit_facts(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_ids: Sequence[UUID],
        manifest_entity_ids: Sequence[str] = (),
        manifest_edge_ids: Sequence[UUID] = (),
    ) -> GraphPruneResult:
        """Prune assertions, edge sources, and orphaned edges/entities inside caller transaction ``conn``."""
        targets = list(dict.fromkeys(memory_unit_ids))
        if not targets and not manifest_entity_ids and not manifest_edge_ids:
            return GraphPruneResult(
                deleted_assertions=0,
                deleted_edge_sources=0,
                deleted_orphan_edges=0,
                deleted_orphan_entities=0,
            )

        affected_edge_ids: list[UUID] = []
        affected_entity_ids: set[str] = set()

        if targets:
            affected_edge_rows = conn.execute(
                """
                SELECT DISTINCT edge_id
                FROM orbi_memory.memory_edge_sources
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, targets),
            ).fetchall()
            affected_edge_ids = [r["edge_id"] for r in affected_edge_rows]

            affected_entity_rows = conn.execute(
                """
                SELECT DISTINCT entity_id
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, targets),
            ).fetchall()
            affected_entity_ids = {str(r["entity_id"]) for r in affected_entity_rows}

        for eid in manifest_entity_ids:
            if eid:
                affected_entity_ids.add(str(eid))
        for edge_id in manifest_edge_ids:
            if edge_id not in affected_edge_ids:
                affected_edge_ids.append(edge_id)

        if affected_edge_ids:
            endpoint_rows = conn.execute(
                """
                SELECT from_entity_id, to_entity_id
                FROM orbi_memory.memory_edges
                WHERE tenant_id = %s AND edge_id = ANY(%s)
                """,
                (tenant_id, affected_edge_ids),
            ).fetchall()
            for er in endpoint_rows:
                affected_entity_ids.add(str(er["from_entity_id"]))
                affected_entity_ids.add(str(er["to_entity_id"]))

        pruned_edge_sources = 0
        pruned_assertions = 0
        if targets:
            pruned_edge_sources = conn.execute(
                """
                DELETE FROM orbi_memory.memory_edge_sources
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, targets),
            ).rowcount

            pruned_assertions = conn.execute(
                """
                DELETE FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
                """,
                (tenant_id, targets),
            ).rowcount

        pruned_orphan_edges = 0
        if affected_edge_ids:
            pruned_orphan_edges = conn.execute(
                """
                DELETE FROM orbi_memory.memory_edges e
                WHERE e.tenant_id = %s
                  AND e.edge_id = ANY(%s)
                  AND NOT EXISTS (
                      SELECT 1
                      FROM orbi_memory.memory_edge_sources s
                      WHERE s.tenant_id = e.tenant_id AND s.edge_id = e.edge_id
                  )
                """,
                (tenant_id, affected_edge_ids),
            ).rowcount

        pruned_orphan_entities = 0
        if affected_entity_ids:
            pruned_orphan_entities = conn.execute(
                """
                DELETE FROM orbi_memory.memory_entities ent
                WHERE ent.tenant_id = %s
                  AND ent.entity_id = ANY(%s)
                  AND NOT EXISTS (
                      SELECT 1
                      FROM orbi_memory.memory_entity_assertions a
                      WHERE a.tenant_id = ent.tenant_id AND a.entity_id = ent.entity_id
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM orbi_memory.memory_edges e
                      WHERE e.tenant_id = ent.tenant_id
                        AND (e.from_entity_id = ent.entity_id OR e.to_entity_id = ent.entity_id)
                  )
                """,
                (tenant_id, list(affected_entity_ids)),
            ).rowcount

        return GraphPruneResult(
            deleted_assertions=int(pruned_assertions),
            deleted_edge_sources=int(pruned_edge_sources),
            deleted_orphan_edges=int(pruned_orphan_edges),
            deleted_orphan_entities=int(pruned_orphan_entities),
        )

    def verify_unit_facts_absent(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_ids: Sequence[UUID],
    ) -> tuple[int, int]:
        """Return ``(remaining_assertions, remaining_edge_sources)`` inside caller transaction ``conn``."""
        targets = list(dict.fromkeys(memory_unit_ids))
        if not targets:
            return (0, 0)

        rem_assertions = conn.execute(
            """
            SELECT count(*) AS cnt
            FROM orbi_memory.memory_entity_assertions
            WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
            """,
            (tenant_id, targets),
        ).fetchone()
        rem_edge_sources = conn.execute(
            """
            SELECT count(*) AS cnt
            FROM orbi_memory.memory_edge_sources
            WHERE tenant_id = %s AND memory_unit_id = ANY(%s)
            """,
            (tenant_id, targets),
        ).fetchone()
        return (
            int(rem_assertions["cnt"]) if rem_assertions is not None else 0,
            int(rem_edge_sources["cnt"]) if rem_edge_sources is not None else 0,
        )

    def load_unit_projection_snapshot(
        self,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
        conn: Any | None = None,
    ) -> ProjectedUnitSnapshot | None:
        """Load zero-plaintext authoritative graph facts & version state for one ``MemoryUnit``.

        Deliberately excludes ``content``, ``summary``, and ``source_provenance``.
        Retired (``recorded_to IS NOT NULL``) or non-``ACTIVE`` units return empty ``entities`` and
        ``edges`` so derived projections never resurrect retired or deleted facts.
        """
        if conn is not None:
            return self._load_unit_projection_snapshot_in_conn(
                conn, tenant_id=tenant_id, memory_unit_id=memory_unit_id
            )
        with self._pools.memory_connection() as own_conn:
            return self._load_unit_projection_snapshot_in_conn(
                own_conn, tenant_id=tenant_id, memory_unit_id=memory_unit_id
            )

    def _load_unit_projection_snapshot_in_conn(
        self,
        conn: Any,
        *,
        tenant_id: UUID,
        memory_unit_id: UUID,
    ) -> ProjectedUnitSnapshot | None:
        unit_row = conn.execute(
            """
            SELECT tenant_id,
                   memory_unit_id,
                   source_version,
                   deletion_state,
                   valid_from,
                   valid_to,
                   recorded_from,
                   recorded_to
            FROM orbi_memory.memory_units
            WHERE tenant_id = %s AND memory_unit_id = %s
            """,
            (tenant_id, memory_unit_id),
        ).fetchone()
        if unit_row is None:
            return None

        deletion_state = str(unit_row["deletion_state"])
        recorded_to = unit_row["recorded_to"]
        is_retired = recorded_to is not None
        source_version = int(unit_row["source_version"])

        if deletion_state != "ACTIVE" or is_retired:
            return ProjectedUnitSnapshot(
                tenant_id=unit_row["tenant_id"],
                memory_unit_id=unit_row["memory_unit_id"],
                source_version=source_version,
                deletion_state=deletion_state,
                is_retired=is_retired,
                valid_from=unit_row["valid_from"],
                valid_to=unit_row["valid_to"],
                recorded_from=unit_row["recorded_from"],
                recorded_to=recorded_to,
                entities=(),
                edges=(),
            )

        assertion_rows = conn.execute(
            """
            SELECT e.entity_id,
                   e.entity_type,
                   e.canonical_key,
                   a.memory_unit_id,
                   a.label,
                   a.attributes
            FROM orbi_memory.memory_entity_assertions a
            JOIN orbi_memory.memory_entities e
              ON e.tenant_id = a.tenant_id AND e.entity_id = a.entity_id
            WHERE a.tenant_id = %s AND a.memory_unit_id = %s
            ORDER BY e.entity_id ASC
            """,
            (tenant_id, memory_unit_id),
        ).fetchall()

        entities: list[ProjectedEntityAssertion] = []
        for arow in assertion_rows:
            clean_attrs, asserted_type, asserted_key = _extract_assertion_meta_and_clean_attrs(
                arow["attributes"]
            )
            entities.append(
                ProjectedEntityAssertion(
                    entity_id=str(arow["entity_id"]).strip(),
                    entity_type=str(arow["entity_type"]).strip(),
                    canonical_key=str(arow["canonical_key"]).strip(),
                    memory_unit_id=arow["memory_unit_id"],
                    label=str(arow["label"] or "").strip(),
                    attributes=clean_attrs,
                    asserted_entity_type=asserted_type,
                    asserted_canonical_key=asserted_key,
                )
            )

        edge_rows = conn.execute(
            """
            SELECT e.edge_id,
                   e.from_entity_id,
                   e.predicate,
                   e.to_entity_id,
                   s.memory_unit_id,
                   s.attributes,
                   s.valid_from,
                   s.valid_to
            FROM orbi_memory.memory_edge_sources s
            JOIN orbi_memory.memory_edges e
              ON e.tenant_id = s.tenant_id AND e.edge_id = s.edge_id
            WHERE s.tenant_id = %s AND s.memory_unit_id = %s
            ORDER BY e.from_entity_id ASC, e.predicate ASC, e.to_entity_id ASC, e.edge_id ASC
            """,
            (tenant_id, memory_unit_id),
        ).fetchall()

        edges: list[ProjectedEdgeSource] = []
        for erow in edge_rows:
            raw_attrs = erow["attributes"]
            edges.append(
                ProjectedEdgeSource(
                    edge_id=erow["edge_id"],
                    from_entity_id=str(erow["from_entity_id"]).strip(),
                    predicate=str(erow["predicate"]).strip(),
                    to_entity_id=str(erow["to_entity_id"]).strip(),
                    memory_unit_id=erow["memory_unit_id"],
                    attributes=dict(raw_attrs) if isinstance(raw_attrs, Mapping) else {},
                    valid_from=erow["valid_from"],
                    valid_to=erow["valid_to"],
                )
            )

        return ProjectedUnitSnapshot(
            tenant_id=unit_row["tenant_id"],
            memory_unit_id=unit_row["memory_unit_id"],
            source_version=source_version,
            deletion_state=deletion_state,
            is_retired=is_retired,
            valid_from=unit_row["valid_from"],
            valid_to=unit_row["valid_to"],
            recorded_from=unit_row["recorded_from"],
            recorded_to=recorded_to,
            entities=tuple(entities),
            edges=tuple(edges),
        )

    def load_projection_unit_keyset_page(
        self,
        *,
        limit: int = 100,
        tenant_id: UUID | None = None,
        after_tenant_id: UUID | None = None,
        after_memory_unit_id: UUID | None = None,
        active_only: bool = True,
    ) -> ProjectionUnitKeysetPage:
        """Load one deterministic ``(tenant_id, memory_unit_id)`` keyset page of zero-plaintext snapshots."""
        if limit < 1:
            raise ValueError("limit must be >= 1")
        if (after_tenant_id is None) != (after_memory_unit_id is None):
            raise ValueError("after_tenant_id and after_memory_unit_id must be provided together")

        clauses: list[str] = []
        params: list[Any] = []
        if active_only:
            clauses.append("deletion_state = 'ACTIVE'")
            clauses.append("recorded_to IS NULL")
        if tenant_id is not None:
            clauses.append("tenant_id = %s")
            params.append(tenant_id)
        if after_tenant_id is not None and after_memory_unit_id is not None:
            clauses.append("(tenant_id, memory_unit_id) > (%s, %s)")
            params.extend([after_tenant_id, after_memory_unit_id])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        fetch_limit = int(limit) + 1
        params.append(fetch_limit)

        with self._pools.memory_connection() as conn:
            unit_rows = conn.execute(
                f"""
                SELECT tenant_id, memory_unit_id
                FROM orbi_memory.memory_units
                {where_sql}
                ORDER BY tenant_id ASC, memory_unit_id ASC
                LIMIT %s
                """,
                tuple(params),
            ).fetchall()

            has_more = len(unit_rows) > limit
            page_keys = unit_rows[:limit]
            snapshots: list[ProjectedUnitSnapshot] = []
            for row in page_keys:
                snap = self._load_unit_projection_snapshot_in_conn(
                    conn,
                    tenant_id=row["tenant_id"],
                    memory_unit_id=row["memory_unit_id"],
                )
                if snap is not None:
                    snapshots.append(snap)

        if snapshots:
            last = snapshots[-1]
            next_tid: UUID | None = last.tenant_id
            next_uid: UUID | None = last.memory_unit_id
        else:
            next_tid = None
            next_uid = None

        return ProjectionUnitKeysetPage(
            units=tuple(snapshots),
            next_cursor_tenant_id=next_tid,
            next_cursor_memory_unit_id=next_uid,
            has_more=has_more,
        )

    def compute_authoritative_projection_digest(
        self,
        *,
        tenant_id: UUID | None = None,
    ) -> ProjectionDigest:
        """Compute deterministic zero-plaintext digest over active unretired PostgreSQL graph facts."""
        tenant_clause = "AND u.tenant_id = %s" if tenant_id is not None else ""
        params: tuple[Any, ...] = (tenant_id,) if tenant_id is not None else ()

        with self._pools.memory_connection() as conn:
            assertion_rows = conn.execute(
                f"""
                SELECT u.tenant_id,
                       u.memory_unit_id,
                       u.source_version,
                       e.entity_id,
                       e.entity_type,
                       e.canonical_key,
                       a.label,
                       a.attributes
                FROM orbi_memory.memory_entity_assertions a
                JOIN orbi_memory.memory_entities e
                  ON e.tenant_id = a.tenant_id AND e.entity_id = a.entity_id
                JOIN orbi_memory.memory_units u
                  ON u.tenant_id = a.tenant_id AND u.memory_unit_id = a.memory_unit_id
                WHERE u.deletion_state = 'ACTIVE'
                  AND u.recorded_to IS NULL
                  {tenant_clause}
                ORDER BY u.tenant_id ASC, u.memory_unit_id ASC, e.entity_id ASC
                """,
                params,
            ).fetchall()

            edge_rows = conn.execute(
                f"""
                SELECT u.tenant_id,
                       u.memory_unit_id,
                       u.source_version,
                       e.edge_id,
                       e.from_entity_id,
                       e.predicate,
                       e.to_entity_id,
                       s.attributes,
                       s.valid_from,
                       s.valid_to
                FROM orbi_memory.memory_edge_sources s
                JOIN orbi_memory.memory_edges e
                  ON e.tenant_id = s.tenant_id AND e.edge_id = s.edge_id
                JOIN orbi_memory.memory_units u
                  ON u.tenant_id = s.tenant_id AND u.memory_unit_id = s.memory_unit_id
                WHERE u.deletion_state = 'ACTIVE'
                  AND u.recorded_to IS NULL
                  {tenant_clause}
                ORDER BY u.tenant_id ASC, u.memory_unit_id ASC, e.from_entity_id ASC, e.predicate ASC, e.to_entity_id ASC, e.edge_id ASC
                """,
                params,
            ).fetchall()

        unit_versions: dict[tuple[UUID, UUID], int] = {}
        assertions: list[tuple[UUID, ProjectedEntityAssertion]] = []
        for arow in assertion_rows:
            tid: UUID = arow["tenant_id"]
            uid: UUID = arow["memory_unit_id"]
            unit_versions[(tid, uid)] = int(arow["source_version"])
            clean_attrs, asserted_type, asserted_key = _extract_assertion_meta_and_clean_attrs(
                arow["attributes"]
            )
            assertions.append(
                (
                    tid,
                    ProjectedEntityAssertion(
                        entity_id=str(arow["entity_id"]).strip(),
                        entity_type=str(arow["entity_type"]).strip(),
                        canonical_key=str(arow["canonical_key"]).strip(),
                        memory_unit_id=uid,
                        label=str(arow["label"] or "").strip(),
                        attributes=clean_attrs,
                        asserted_entity_type=asserted_type,
                        asserted_canonical_key=asserted_key,
                    ),
                )
            )

        edge_sources: list[tuple[UUID, ProjectedEdgeSource]] = []
        for erow in edge_rows:
            tid = erow["tenant_id"]
            uid = erow["memory_unit_id"]
            unit_versions[(tid, uid)] = int(erow["source_version"])
            raw_attrs = erow["attributes"]
            edge_sources.append(
                (
                    tid,
                    ProjectedEdgeSource(
                        edge_id=erow["edge_id"],
                        from_entity_id=str(erow["from_entity_id"]).strip(),
                        predicate=str(erow["predicate"]).strip(),
                        to_entity_id=str(erow["to_entity_id"]).strip(),
                        memory_unit_id=uid,
                        attributes=dict(raw_attrs) if isinstance(raw_attrs, Mapping) else {},
                        valid_from=erow["valid_from"],
                        valid_to=erow["valid_to"],
                    ),
                )
            )

        return compute_canonical_projection_digest(
            tenant_id=tenant_id,
            unit_versions=unit_versions,
            assertions=assertions,
            edge_sources=edge_sources,
        )


_RECURSIVE_HOP2_PARALLEL_EDGE_THRESHOLD = 18


def _build_seed_entities_sql(
    tenant_id: UUID,
    clean_terms: Sequence[str],
    limit: int,
) -> tuple[str, list[Any]]:
    """Build ``pg_trgm`` + ``btree_gin`` indexable SQL for ``memory_entities`` seed discovery."""
    predicates: list[str] = []
    params: list[Any] = [tenant_id]
    for term in clean_terms:
        norm_key = term.lower().replace(" ", "_")
        pat = f"%{_escape_like(term)}%"
        pat_key = f"%{_escape_like(norm_key)}%"
        predicates.append(
            "(entity_id ILIKE %s ESCAPE '\\' OR canonical_key ILIKE %s ESCAPE '\\')"
        )
        params.extend([pat, pat_key])
    params.append(max(limit * 2, 50))
    sql = f"""
        SELECT entity_id, canonical_key
        FROM orbi_memory.memory_entities
        WHERE tenant_id = %s
          AND ({" OR ".join(predicates)})
        ORDER BY entity_id ASC
        LIMIT %s
    """
    return sql, params


def _build_seed_meta_sql(
    tenant_id: UUID,
    clean_terms: Sequence[str],
    limit: int,
) -> tuple[str, list[Any]]:
    """Build ``pg_trgm`` + ``btree_gin`` indexable SQL for ``_orbi_meta.canonical_key`` matching."""
    predicates: list[str] = []
    params: list[Any] = [tenant_id]
    expr = "COALESCE(attributes -> '_orbi_meta' ->> 'canonical_key', '')"
    for term in clean_terms:
        norm_key = term.lower().replace(" ", "_")
        pat = f"%{_escape_like(term)}%"
        pat_key = f"%{_escape_like(norm_key)}%"
        if pat_key.lower() == pat.lower():
            predicates.append(f"({expr} ILIKE %s ESCAPE '\\')")
            params.append(pat)
        else:
            predicates.append(f"({expr} ILIKE %s ESCAPE '\\' OR {expr} ILIKE %s ESCAPE '\\')")
            params.extend([pat_key, pat])
    params.append(max(limit * 2, 50))
    sql = f"""
        SELECT DISTINCT entity_id
        FROM orbi_memory.memory_entity_assertions
        WHERE tenant_id = %s
          AND ({" OR ".join(predicates)})
        ORDER BY entity_id ASC
        LIMIT %s
    """
    return sql, params


def _build_seed_label_sql(
    tenant_id: UUID,
    clean_terms: Sequence[str],
    limit: int,
) -> tuple[str, list[Any]]:
    """Build ``pg_trgm`` + ``btree_gin`` indexable SQL for ``memory_entity_assertions.label``."""
    predicates: list[str] = []
    params: list[Any] = [tenant_id]
    for term in clean_terms:
        pat = f"%{_escape_like(term)}%"
        predicates.append("a.label ILIKE %s ESCAPE '\\'")
        params.append(pat)
    params.append(max(limit * 4, 100))
    sql = f"""
        SELECT a.entity_id, a.memory_unit_id
        FROM orbi_memory.memory_entity_assertions a
        WHERE a.tenant_id = %s
          AND ({" OR ".join(predicates)})
        ORDER BY a.entity_id ASC, a.memory_unit_id ASC
        LIMIT %s
    """
    return sql, params


def _build_recursive_lateral_traversal_sql(
    *,
    tenant_id: UUID,
    seeds: Sequence[str],
    max_hops: int,
    max_degree_per_node: int,
    max_edges: int,
) -> tuple[str, list[Any]]:
    """Single-query SQL ``WITH RECURSIVE`` + ``LATERAL`` Index-Only Scan traversal (1..2 hops).

    Each frontier node expands at most ``per_node_cap`` incident edges via covering Index-Only
    Scans on ``idx_memory_edges_from_eid_cover`` and ``idx_memory_edges_to_eid_cover`` in exact
    ``edge_id ASC`` order, with self-loop deduplication and SQL-side degree capping.
    """
    hop1_cap = max_degree_per_node + 1
    hop1_expand_limit = min(max_degree_per_node, max_edges)
    # Extra buffer in hop 2 (17 canonical predicates + 1) prevents parallel-edge aliasing
    # when a hop-1 neighbor has multiple parallel edges back to the hop-1 seed.
    hop2_cap = max_degree_per_node + _RECURSIVE_HOP2_PARALLEL_EDGE_THRESHOLD

    sql = """
        WITH RECURSIVE bfs(
            hop,
            src_node,
            edge_id,
            tenant_id,
            from_entity_id,
            predicate,
            to_entity_id,
            next_node,
            path_nodes,
            is_overflow
        ) AS (
            SELECT
                1 AS hop,
                s.seed_id AS src_node,
                lat.edge_id,
                lat.tenant_id,
                lat.from_entity_id,
                lat.predicate,
                lat.to_entity_id,
                lat.other_node AS next_node,
                ARRAY[s.seed_id, lat.other_node] AS path_nodes,
                (lat.rn > %s) AS is_overflow
            FROM unnest(%s::text[]) AS s(seed_id)
            CROSS JOIN LATERAL (
                SELECT
                    u.edge_id,
                    u.tenant_id,
                    u.from_entity_id,
                    u.predicate,
                    u.to_entity_id,
                    u.other_node,
                    row_number() OVER (ORDER BY u.edge_id ASC) AS rn
                FROM (
                    (
                        SELECT
                            e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id,
                            e.to_entity_id AS other_node
                        FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.from_entity_id = s.seed_id
                        ORDER BY e.edge_id ASC
                        LIMIT %s
                    )
                    UNION ALL
                    (
                        SELECT
                            e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id,
                            e.from_entity_id AS other_node
                        FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.to_entity_id = s.seed_id
                          AND e.from_entity_id <> s.seed_id
                        ORDER BY e.edge_id ASC
                        LIMIT %s
                    )
                ) u
                ORDER BY u.edge_id ASC
                LIMIT %s
            ) lat
            UNION ALL
            SELECT
                b.hop + 1,
                b.next_node,
                lat.edge_id,
                lat.tenant_id,
                lat.from_entity_id,
                lat.predicate,
                lat.to_entity_id,
                lat.other_node,
                b.path_nodes || lat.other_node,
                (lat.rn > %s) AS is_overflow
            FROM bfs b
            CROSS JOIN LATERAL (
                SELECT
                    u.edge_id,
                    u.tenant_id,
                    u.from_entity_id,
                    u.predicate,
                    u.to_entity_id,
                    u.other_node,
                    row_number() OVER (ORDER BY u.edge_id ASC) AS rn
                FROM (
                    (
                        SELECT
                            e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id,
                            e.to_entity_id AS other_node
                        FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.from_entity_id = b.next_node
                          AND e.edge_id <> b.edge_id
                        ORDER BY e.edge_id ASC
                        LIMIT %s
                    )
                    UNION ALL
                    (
                        SELECT
                            e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id,
                            e.from_entity_id AS other_node
                        FROM orbi_memory.memory_edges e
                        WHERE e.tenant_id = %s
                          AND e.to_entity_id = b.next_node
                          AND e.from_entity_id <> b.next_node
                          AND e.edge_id <> b.edge_id
                        ORDER BY e.edge_id ASC
                        LIMIT %s
                    )
                ) u
                ORDER BY u.edge_id ASC
                LIMIT %s
            ) lat
            WHERE b.hop < %s
              AND NOT b.is_overflow
              AND NOT (b.next_node = b.src_node)
        )
        SELECT DISTINCT ON (hop, edge_id)
            hop,
            edge_id,
            tenant_id,
            from_entity_id,
            predicate,
            to_entity_id
        FROM bfs
        ORDER BY hop ASC, edge_id ASC
    """
    params: list[Any] = [
        hop1_expand_limit,
        list(seeds),
        tenant_id,
        hop1_cap,
        tenant_id,
        hop1_cap,
        hop1_cap,
        max_degree_per_node,
        tenant_id,
        hop2_cap,
        tenant_id,
        hop2_cap,
        hop2_cap,
        max_hops,
    ]
    return sql, params


def _build_lateral_hop_sql(
    *,
    tenant_id: UUID,
    frontier: Sequence[str],
    seen_edge_ids: Sequence[UUID],
    max_degree_per_node: int,
) -> tuple[str, list[Any]]:
    """Build SQL ``LATERAL`` Index-Only Scan for one BFS frontier hop with SQL-side degree cap."""
    per_node_cap = max_degree_per_node + 1
    if seen_edge_ids:
        seen_clause = "AND NOT (e.edge_id = ANY(%s::uuid[]))"
        params: list[Any] = [
            list(frontier),
            tenant_id,
            list(seen_edge_ids),
            per_node_cap,
            tenant_id,
            list(seen_edge_ids),
            per_node_cap,
            per_node_cap,
        ]
    else:
        seen_clause = ""
        params = [
            list(frontier),
            tenant_id,
            per_node_cap,
            tenant_id,
            per_node_cap,
            per_node_cap,
        ]

    sql = f"""
        WITH frontier(node_id) AS (
            SELECT DISTINCT unnest(%s::text[])
        )
        SELECT DISTINCT
            lat.edge_id,
            lat.tenant_id,
            lat.from_entity_id,
            lat.predicate,
            lat.to_entity_id
        FROM frontier f
        CROSS JOIN LATERAL (
            SELECT
                u.edge_id,
                u.tenant_id,
                u.from_entity_id,
                u.predicate,
                u.to_entity_id
            FROM (
                (
                    SELECT e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id
                    FROM orbi_memory.memory_edges e
                    WHERE e.tenant_id = %s
                      AND e.from_entity_id = f.node_id
                      {seen_clause}
                    ORDER BY e.edge_id ASC
                    LIMIT %s
                )
                UNION ALL
                (
                    SELECT e.edge_id, e.tenant_id, e.from_entity_id, e.predicate, e.to_entity_id
                    FROM orbi_memory.memory_edges e
                    WHERE e.tenant_id = %s
                      AND e.to_entity_id = f.node_id
                      AND e.from_entity_id <> f.node_id
                      {seen_clause}
                    ORDER BY e.edge_id ASC
                    LIMIT %s
                )
            ) u
            ORDER BY u.edge_id ASC
            LIMIT %s
        ) lat
        ORDER BY lat.edge_id ASC
    """
    return sql, params


class PostgresKnowledgeGraphQueryAdapter:
    """Query-only PostgreSQL adapter implementing ``KnowledgeGraphQueryPort`` (ADR-011, ADR-013).

    Makes ZERO authorization decisions and exposes ZERO no-op mutation methods. Every candidate
    carries strictly match-specific or complete unfiltered per-record provenance for Phase B.
    """

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def find_seed_entities(
        self,
        *,
        tenant_id: UUID,
        terms: Sequence[str],
        explicit_entity_ids: Sequence[str] = (),
        limit: int = 25,
    ) -> tuple[GraphSeedCandidate, ...]:
        """Discover raw seed candidates with strictly match-specific provenance (Refinement #1 & Option 1A)."""
        if limit < 1:
            raise ValueError("limit must be >= 1")

        candidates: list[GraphSeedCandidate] = []
        seen_explicit: set[str] = set()
        for sid in explicit_entity_ids:
            cleaned = sid.strip()
            if cleaned and cleaned not in seen_explicit:
                seen_explicit.add(cleaned)
                candidates.append(
                    GraphSeedCandidate(
                        entity_id=cleaned,
                        source_memory_unit_ids=(),
                        match_basis="explicit_subject_id",
                        requires_all_sources_authorized=False,
                    )
                )

        clean_terms: list[str] = []
        seen_terms: set[str] = set()
        for raw in terms:
            t = raw.strip()
            tl = t.lower()
            if len(t) >= 2 and tl not in seen_terms:
                seen_terms.add(tl)
                clean_terms.append(t)
        clean_terms = clean_terms[:16]

        if not clean_terms:
            return tuple(candidates[:limit])

        ent_sql, ent_params = _build_seed_entities_sql(tenant_id, clean_terms, limit)
        meta_sql, meta_params = _build_seed_meta_sql(tenant_id, clean_terms, limit)
        lbl_sql, lbl_params = _build_seed_label_sql(tenant_id, clean_terms, limit)

        with self._pools.memory_connection() as conn:
            # 1. Structural matches on memory_entities (entity_id / canonical_key) AND per-assertion
            #    _orbi_meta.canonical_key. Every structural match is verified against UNFILTERED
            #    memory_entity_assertions so we never rely on incident edges or partial subsets.
            ent_rows = conn.execute(ent_sql, ent_params).fetchall()
            meta_rows = conn.execute(meta_sql, meta_params).fetchall()

            structural_entity_map: dict[str, str] = {
                str(r["entity_id"]): str(r["canonical_key"]) for r in ent_rows
            }
            for mr in meta_rows:
                structural_entity_map.setdefault(str(mr["entity_id"]), "")

            if structural_entity_map:
                # Fetch ALL assertions (unfiltered by user/visibility/deletion) for matched entities
                # to enforce Option 1A match-specific and all-assertions legacy provenance rules.
                all_struct_assertions = conn.execute(
                    """
                    SELECT entity_id, memory_unit_id, attributes
                    FROM orbi_memory.memory_entity_assertions
                    WHERE tenant_id = %s
                      AND entity_id = ANY(%s)
                    ORDER BY entity_id ASC, created_at ASC, memory_unit_id ASC
                    """,
                    (tenant_id, sorted(structural_entity_map.keys())),
                ).fetchall()

                assertions_by_eid: dict[str, list[tuple[UUID, str | None]]] = {}
                for ar in all_struct_assertions:
                    _, _, asserted_key = _extract_assertion_meta_and_clean_attrs(ar["attributes"])
                    assertions_by_eid.setdefault(str(ar["entity_id"]), []).append(
                        (ar["memory_unit_id"], asserted_key)
                    )

                for eid in sorted(structural_entity_map.keys()):
                    all_rows = assertions_by_eid.get(eid, [])
                    if not all_rows:
                        # Fail closed: edge-only entity with zero assertions has no structural provenance.
                        continue

                    table_ckey = structural_entity_map[eid]
                    eid_matched = any(_term_matches_structural_value(t, eid) for t in clean_terms)
                    table_ckey_matched = bool(table_ckey) and any(
                        _term_matches_structural_value(t, table_ckey) for t in clean_terms
                    )

                    # Collect assertions whose OWN _orbi_meta explicitly matches the query term.
                    meta_matching_mids: list[UUID] = []
                    has_legacy_assertion = False
                    for mid, asserted_key in all_rows:
                        if asserted_key is None:
                            has_legacy_assertion = True
                            continue
                        key_matches = any(
                            _term_matches_structural_value(t, asserted_key) for t in clean_terms
                        )
                        if eid_matched or key_matches:
                            meta_matching_mids.append(mid)

                    if meta_matching_mids:
                        candidates.append(
                            GraphSeedCandidate(
                                entity_id=eid,
                                source_memory_unit_ids=tuple(dict.fromkeys(meta_matching_mids)),
                                match_basis="structural_key",
                                requires_all_sources_authorized=False,
                            )
                        )
                    elif has_legacy_assertion and (eid_matched or table_ckey_matched):
                        # Option 1A legacy structural rule: MUST authorize ALL assertions on this entity
                        # before trusting table-level entity_id/canonical_key provenance.
                        all_mids = tuple(dict.fromkeys(mid for mid, _ in all_rows))
                        candidates.append(
                            GraphSeedCandidate(
                                entity_id=eid,
                                source_memory_unit_ids=all_mids,
                                match_basis="structural_key",
                                requires_all_sources_authorized=True,
                            )
                        )

            # 2. Assertion-label matches: strictly match-specific memory_unit_ids from ONLY the
            #    exact assertion rows whose label matched a query term (never unioned across entity).
            lbl_rows = conn.execute(lbl_sql, lbl_params).fetchall()

            lbl_mids_by_eid: dict[str, list[UUID]] = {}
            for r in lbl_rows:
                lbl_mids_by_eid.setdefault(str(r["entity_id"]), []).append(r["memory_unit_id"])
            for eid, mids in lbl_mids_by_eid.items():
                candidates.append(
                    GraphSeedCandidate(
                        entity_id=eid,
                        source_memory_unit_ids=tuple(dict.fromkeys(mids)),
                        match_basis="assertion_label",
                        requires_all_sources_authorized=False,
                    )
                )

        return tuple(candidates)

    def traverse_subgraph(
        self,
        *,
        tenant_id: UUID,
        query: GraphTraversalQuery,
    ) -> RawGraphSubgraph:
        """Expand bounded ``1..max_hops`` raw subgraph within ``tenant_id`` (zero authz decisions)."""
        seeds = tuple(dict.fromkeys(s.strip() for s in query.seed_entity_ids if s and s.strip()))
        if not seeds:
            return RawGraphSubgraph(seed_entity_ids=(), entities=(), edges=(), truncated=False)

        truncated = False
        with self._pools.memory_connection() as conn:
            frontier: set[str] = set(seeds)
            visited_entities: set[str] = set(seeds)
            candidate_edge_rows: dict[UUID, Mapping[str, Any]] = {}

            # Single-query WITH RECURSIVE + LATERAL Index-Only Scan for 1..2 hop single-seed
            # traversals; hop-by-hop LATERAL Index-Only Scan for deeper (3+ hop) or multi-seed
            # traversals so max_edges cutoff immediately halts deeper hops without excess work.
            if query.max_hops <= 2 and len(seeds) == 1:
                sql, params = _build_recursive_lateral_traversal_sql(
                    tenant_id=tenant_id,
                    seeds=seeds,
                    max_hops=query.max_hops,
                    max_degree_per_node=query.max_degree_per_node,
                    max_edges=query.max_edges,
                )
                all_rows = conn.execute(sql, params).fetchall()
                rows_by_hop: dict[int, list[Mapping[str, Any]]] = {}
                for row in all_rows:
                    rows_by_hop.setdefault(int(row["hop"]), []).append(row)

                for hop_num in range(1, query.max_hops + 1):
                    if not frontier or len(candidate_edge_rows) >= query.max_edges:
                        if frontier and len(candidate_edge_rows) >= query.max_edges:
                            truncated = True
                        break

                    # Safety guard: if any hop-1 neighbor shares >= 18 parallel edges with the seed,
                    # fall back to hop-by-hop LATERAL with explicit seen_edge_ids exclusion so
                    # hop2_cap can never be saturated by previously seen parallel edges.
                    if hop_num == 2:
                        hop1_parallel_counts: dict[str, int] = {}
                        for er in candidate_edge_rows.values():
                            f_ep = str(er["from_entity_id"])
                            t_ep = str(er["to_entity_id"])
                            other = t_ep if f_ep == seeds[0] else f_ep
                            hop1_parallel_counts[other] = hop1_parallel_counts.get(other, 0) + 1
                        if any(
                            cnt >= _RECURSIVE_HOP2_PARALLEL_EDGE_THRESHOLD
                            for cnt in hop1_parallel_counts.values()
                        ):
                            h2_sql, h2_params = _build_lateral_hop_sql(
                                tenant_id=tenant_id,
                                frontier=sorted(frontier),
                                seen_edge_ids=list(candidate_edge_rows.keys()),
                                max_degree_per_node=query.max_degree_per_node,
                            )
                            hop_rows: Sequence[Mapping[str, Any]] = conn.execute(
                                h2_sql, h2_params
                            ).fetchall()
                        else:
                            hop_rows = rows_by_hop.get(hop_num, ())
                    else:
                        hop_rows = rows_by_hop.get(hop_num, ())

                    degree_used: dict[str, int] = {}
                    next_frontier: set[str] = set()
                    for row in hop_rows:
                        edge_id = row["edge_id"]
                        if edge_id in candidate_edge_rows:
                            continue
                        from_id = str(row["from_entity_id"])
                        to_id = str(row["to_entity_id"])
                        frontier_endpoints = [ep for ep in (from_id, to_id) if ep in frontier]
                        if not frontier_endpoints:
                            continue
                        if len(candidate_edge_rows) >= query.max_edges:
                            truncated = True
                            break
                        if all(
                            degree_used.get(ep, 0) >= query.max_degree_per_node
                            for ep in frontier_endpoints
                        ):
                            truncated = True
                            continue

                        for ep in frontier_endpoints:
                            degree_used[ep] = degree_used.get(ep, 0) + 1

                        candidate_edge_rows[edge_id] = row
                        for endpoint in (from_id, to_id):
                            if endpoint not in visited_entities:
                                visited_entities.add(endpoint)
                                next_frontier.add(endpoint)

                    frontier = next_frontier
            else:
                for _hop in range(query.max_hops):
                    if not frontier or len(candidate_edge_rows) >= query.max_edges:
                        if frontier and len(candidate_edge_rows) >= query.max_edges:
                            truncated = True
                        break

                    sql, params = _build_lateral_hop_sql(
                        tenant_id=tenant_id,
                        frontier=sorted(frontier),
                        seen_edge_ids=list(candidate_edge_rows.keys()),
                        max_degree_per_node=query.max_degree_per_node,
                    )
                    rows = conn.execute(sql, params).fetchall()

                    degree_used = {}
                    next_frontier = set()
                    for row in rows:
                        edge_id = row["edge_id"]
                        if edge_id in candidate_edge_rows:
                            continue
                        from_id = str(row["from_entity_id"])
                        to_id = str(row["to_entity_id"])
                        frontier_endpoints = [ep for ep in (from_id, to_id) if ep in frontier]
                        if not frontier_endpoints:
                            continue
                        if len(candidate_edge_rows) >= query.max_edges:
                            truncated = True
                            break
                        # Enforce deterministic per-node degree cap across frontier nodes.
                        if all(
                            degree_used.get(ep, 0) >= query.max_degree_per_node
                            for ep in frontier_endpoints
                        ):
                            truncated = True
                            continue

                        for ep in frontier_endpoints:
                            degree_used[ep] = degree_used.get(ep, 0) + 1

                        candidate_edge_rows[edge_id] = row
                        for endpoint in (from_id, to_id):
                            if endpoint not in visited_entities:
                                visited_entities.add(endpoint)
                                next_frontier.add(endpoint)

                    frontier = next_frontier

            # Fetch complete unfiltered edge sources for discovered edges.
            edge_sources_by_id: dict[UUID, list[RawEdgeSource]] = {}
            if candidate_edge_rows:
                edge_source_rows = conn.execute(
                    """
                    SELECT edge_id, memory_unit_id, attributes, valid_from, valid_to
                    FROM orbi_memory.memory_edge_sources
                    WHERE tenant_id = %s
                      AND edge_id = ANY(%s)
                    ORDER BY edge_id ASC, created_at ASC, memory_unit_id ASC
                    """,
                    (tenant_id, list(candidate_edge_rows.keys())),
                ).fetchall()
                for sr in edge_source_rows:
                    edge_sources_by_id.setdefault(sr["edge_id"], []).append(
                        RawEdgeSource(
                            edge_id=sr["edge_id"],
                            memory_unit_id=sr["memory_unit_id"],
                            attributes=dict(sr["attributes"] or {}),
                            valid_from=sr["valid_from"],
                            valid_to=sr["valid_to"],
                        )
                    )

            # Fetch complete unfiltered entity rows and ALL assertions for visited entities
            # (establishing completeness for Option 1A legacy structural metadata checks).
            sorted_visited = sorted(visited_entities)
            entity_rows = conn.execute(
                """
                SELECT tenant_id, entity_id, entity_type, canonical_key
                FROM orbi_memory.memory_entities
                WHERE tenant_id = %s
                  AND entity_id = ANY(%s)
                ORDER BY entity_id ASC
                """,
                (tenant_id, sorted_visited),
            ).fetchall()

            assertion_rows = conn.execute(
                """
                SELECT entity_id, memory_unit_id, label, attributes
                FROM orbi_memory.memory_entity_assertions
                WHERE tenant_id = %s
                  AND entity_id = ANY(%s)
                ORDER BY entity_id ASC, created_at ASC, memory_unit_id ASC
                """,
                (tenant_id, sorted_visited),
            ).fetchall()

        assertions_by_entity: dict[str, list[RawEntityAssertion]] = {}
        for ar in assertion_rows:
            clean_attrs, asserted_type, asserted_key = _extract_assertion_meta_and_clean_attrs(
                ar["attributes"]
            )
            assertions_by_entity.setdefault(str(ar["entity_id"]), []).append(
                RawEntityAssertion(
                    entity_id=str(ar["entity_id"]),
                    memory_unit_id=ar["memory_unit_id"],
                    label=str(ar["label"] or ""),
                    attributes=clean_attrs,
                    asserted_entity_type=asserted_type,
                    asserted_canonical_key=asserted_key,
                )
            )

        raw_entities = tuple(
            RawEntityProfileRecord(
                tenant_id=er["tenant_id"],
                entity_id=str(er["entity_id"]),
                entity_type=str(er["entity_type"]),
                canonical_key=str(er["canonical_key"]),
                assertions=tuple(assertions_by_entity.get(str(er["entity_id"]), ())),
                total_assertion_count=len(assertions_by_entity.get(str(er["entity_id"]), ())),
                assertions_complete=True,
            )
            for er in entity_rows
        )

        raw_edges = tuple(
            RawEdgeRecord(
                edge_id=eid,
                tenant_id=er["tenant_id"],
                from_entity_id=str(er["from_entity_id"]),
                predicate=str(er["predicate"]),
                to_entity_id=str(er["to_entity_id"]),
                sources=tuple(edge_sources_by_id.get(eid, ())),
            )
            for eid, er in candidate_edge_rows.items()
        )

        return RawGraphSubgraph(
            seed_entity_ids=seeds,
            entities=raw_entities,
            edges=raw_edges,
            truncated=truncated,
        )
