"""M2 Starter Tools registered in MOD-07 and dispatched solely through MOD-08 Gateway."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from psycopg.types.json import Jsonb

from orbi.db.pool import DatabasePools
from orbi.modules.mod07_tool_registry import (
    AdapterType,
    ExternalIdempotencyMode,
    IsolationZone,
    PostconditionAssertion,
    ResourceRelation,
    SensitivityTier,
    ToolDefinition,
    ToolRegistry,
    ToolVerificationSpec,
    VerificationMethod,
    VerificationPolicy,
)
from orbi.modules.mod08_gateway import (
    TerminalToolError,
    ToolExecutionContext,
    ToolExecutionGateway,
)
from orbi.security import normalize_utc_timestamp

UTILITY_GET_CURRENT_TIME_ID = "utility.get_current_time"
NOTES_LIST_NOTES_ID = "notes.list_notes"
NOTES_ADD_NOTE_ID = "notes.add_note"


def build_get_current_time_definition() -> ToolDefinition:
    """Return MOD-07 metadata contract for ``utility.get_current_time`` (READ_ONLY)."""
    return ToolDefinition(
        tool_id=UTILITY_GET_CURRENT_TIME_ID,
        tool_version="1.0.0",
        display_name="Get Current Time",
        description="Return current UTC and optional IANA timezone timestamps.",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema={
            "type": "object",
            "properties": {
                "timezone": {"type": "string", "minLength": 1, "maxLength": 100},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "utc_iso": {"type": "string"},
                "local_iso": {"type": "string"},
                "timezone": {"type": "string"},
                "unix_epoch_ms": {"type": "integer"},
            },
            "required": ["utc_iso", "local_iso", "timezone", "unix_epoch_ms"],
            "additionalProperties": False,
        },
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        required_resource_relation=ResourceRelation.READER,
    )


def build_list_notes_definition() -> ToolDefinition:
    """Return MOD-07 metadata contract for ``notes.list_notes`` (READ_ONLY)."""
    return ToolDefinition(
        tool_id=NOTES_LIST_NOTES_ID,
        tool_version="1.0.0",
        display_name="List Personal Notes",
        description="Query notes stored within an authorized personal/household notes resource.",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.READ_ONLY,
        input_schema={
            "type": "object",
            "properties": {
                "query": {"type": "string", "maxLength": 200},
                "tag": {"type": "string", "minLength": 1, "maxLength": 64},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            },
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "notes": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "note_id": {"type": "string"},
                            "resource_id": {"type": "string"},
                            "owner_user_id": {"type": "string"},
                            "title": {"type": "string"},
                            "body": {"type": "string"},
                            "tags": {"type": "array", "items": {"type": "string"}},
                            "created_at": {"type": "string"},
                        },
                        "required": [
                            "note_id",
                            "resource_id",
                            "owner_user_id",
                            "title",
                            "body",
                            "tags",
                            "created_at",
                        ],
                        "additionalProperties": False,
                    },
                },
                "count": {"type": "integer", "minimum": 0},
                "resource_id": {"type": "string"},
            },
            "required": ["notes", "count", "resource_id"],
            "additionalProperties": False,
        },
        idempotent=True,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        required_resource_relation=ResourceRelation.READER,
    )


def build_add_note_definition() -> ToolDefinition:
    """Return MOD-07 metadata contract for ``notes.add_note`` (LOW_RISK_WRITE, verified via ``notes.list_notes@1.0.0``)."""
    return ToolDefinition(
        tool_id=NOTES_ADD_NOTE_ID,
        tool_version="1.1.0",
        display_name="Add Personal Note",
        description="Persist a personal note under the Gateway-authorized notes resource.",
        adapter_type=AdapterType.NATIVE_PYTHON,
        isolation_zone=IsolationZone.ZONE_1_API,
        sensitivity_tier=SensitivityTier.LOW_RISK_WRITE,
        input_schema={
            "type": "object",
            "properties": {
                "title": {"type": "string", "minLength": 1, "maxLength": 200},
                "body": {"type": "string", "minLength": 1, "maxLength": 10000},
                "tags": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1, "maxLength": 64},
                    "maxItems": 20,
                },
                "request_nonce": {"type": "string", "maxLength": 128},
            },
            "required": ["title", "body"],
            "additionalProperties": False,
        },
        output_schema={
            "type": "object",
            "properties": {
                "note_id": {"type": "string"},
                "resource_id": {"type": "string"},
                "title": {"type": "string"},
                "tags": {"type": "array", "items": {"type": "string"}},
                "deduplicated": {"type": "boolean"},
                "created_at": {"type": "string"},
            },
            "required": [
                "note_id",
                "resource_id",
                "title",
                "tags",
                "deduplicated",
                "created_at",
            ],
            "additionalProperties": False,
        },
        semantic_argument_fields=("title", "body", "tags"),
        volatile_argument_fields=("request_nonce",),
        idempotent=False,
        external_idempotency_mode=ExternalIdempotencyMode.PROVIDER_IDEMPOTENCY_KEY,
        required_resource_relation=ResourceRelation.WRITER,
        verification_spec=ToolVerificationSpec(
            policy=VerificationPolicy.REQUIRED,
            method=VerificationMethod.READ_BACK_PROBE,
            probe_tool_id=NOTES_LIST_NOTES_ID,
            probe_tool_version="1.0.0",
            probe_arg_mapping={"query": "action_output.title"},
            assertions=(
                PostconditionAssertion(
                    kind="contains",
                    probe_field="notes[*].note_id",
                    expected_from="action_output",
                    expected_path_or_value="note_id",
                ),
                PostconditionAssertion(
                    kind="contains",
                    probe_field="notes[*].title",
                    expected_from="action_output",
                    expected_path_or_value="title",
                ),
            ),
            retry_delays_ms=(0, 50),
        ),
    )


def _make_get_current_time_adapter(
    clock: Callable[[], datetime],
) -> Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]]:
    def _handle_get_current_time(
        ctx: ToolExecutionContext,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        tz_name = str(arguments.get("timezone", "UTC")).strip()
        try:
            tz = ZoneInfo(tz_name)
        except (ZoneInfoNotFoundError, KeyError) as exc:
            raise TerminalToolError(
                f"Unknown or unsupported IANA timezone: {tz_name!r}",
                error_code="INVALID_TIMEZONE",
            ) from exc

        now_utc = clock().astimezone(timezone.utc)
        now_local = now_utc.astimezone(tz)
        return {
            "utc_iso": normalize_utc_timestamp(now_utc),
            "local_iso": now_local.isoformat(),
            "timezone": tz_name,
            "unix_epoch_ms": int(now_utc.timestamp() * 1000),
        }

    return _handle_get_current_time


def _make_list_notes_adapter(
    pools: DatabasePools,
) -> Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]]:
    def _handle_list_notes(
        ctx: ToolExecutionContext,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        clauses = ["tenant_id = %(tenant_id)s", "resource_id = %(resource_id)s"]
        params: dict[str, Any] = {
            "tenant_id": ctx.tenant_id,
            "resource_id": ctx.target_resource,
            "limit": int(arguments.get("limit", 20)),
        }

        query_text = arguments.get("query")
        if isinstance(query_text, str) and query_text.strip():
            clauses.append("(title ILIKE %(pattern)s OR body ILIKE %(pattern)s)")
            params["pattern"] = f"%{query_text.strip()}%"

        tag_filter = arguments.get("tag")
        if isinstance(tag_filter, str) and tag_filter.strip():
            clauses.append("tags @> %(tag_json)s")
            params["tag_json"] = Jsonb([tag_filter.strip()])

        where_sql = " AND ".join(clauses)
        with pools.app_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT note_id, resource_id, owner_user_id, title, body, tags, created_at
                FROM orbi_app.personal_notes
                WHERE {where_sql}
                ORDER BY created_at DESC, note_id ASC
                LIMIT %(limit)s
                """,
                params,
            ).fetchall()

        notes = [
            {
                "note_id": str(row["note_id"]),
                "resource_id": row["resource_id"],
                "owner_user_id": str(row["owner_user_id"]),
                "title": row["title"],
                "body": row["body"],
                "tags": list(row["tags"] or []),
                "created_at": normalize_utc_timestamp(row["created_at"]),
            }
            for row in rows
        ]
        return {
            "notes": notes,
            "count": len(notes),
            "resource_id": ctx.target_resource,
        }

    return _handle_list_notes


def _make_add_note_adapter(
    pools: DatabasePools,
) -> Callable[[ToolExecutionContext, Mapping[str, Any]], dict[str, Any]]:
    def _handle_add_note(
        ctx: ToolExecutionContext,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        title = str(arguments["title"]).strip()
        body = str(arguments["body"])
        tags = [str(t).strip() for t in arguments.get("tags", ())]

        with pools.app_connection() as conn:
            inserted = conn.execute(
                """
                INSERT INTO orbi_app.personal_notes (
                    note_id,
                    tenant_id,
                    owner_user_id,
                    resource_id,
                    title,
                    body,
                    tags,
                    source_action_idempotency_key
                )
                VALUES (
                    %(note_id)s,
                    %(tenant_id)s,
                    %(owner_user_id)s,
                    %(resource_id)s,
                    %(title)s,
                    %(body)s,
                    %(tags)s,
                    %(idempotency_key)s
                )
                ON CONFLICT (source_action_idempotency_key) DO NOTHING
                RETURNING note_id, resource_id, title, tags, created_at
                """,
                {
                    "note_id": uuid4(),
                    "tenant_id": ctx.tenant_id,
                    "owner_user_id": ctx.actor_user_id,
                    "resource_id": ctx.target_resource,
                    "title": title,
                    "body": body,
                    "tags": Jsonb(tags),
                    "idempotency_key": ctx.action_idempotency_key,
                },
            ).fetchone()

            deduplicated = inserted is None
            if inserted is None:
                inserted = conn.execute(
                    """
                    SELECT note_id, resource_id, title, tags, created_at
                    FROM orbi_app.personal_notes
                    WHERE source_action_idempotency_key = %s
                    """,
                    (ctx.action_idempotency_key,),
                ).fetchone()
                assert inserted is not None

        return {
            "note_id": str(inserted["note_id"]),
            "resource_id": inserted["resource_id"],
            "title": inserted["title"],
            "tags": list(inserted["tags"] or []),
            "deduplicated": deduplicated,
            "created_at": normalize_utc_timestamp(inserted["created_at"]),
        }

    return _handle_add_note


def register_starter_tools(
    tool_registry: ToolRegistry,
    gateway: ToolExecutionGateway,
    pools: DatabasePools,
    *,
    clock: Callable[[], datetime] | None = None,
    actor: str = "system:starter_tools",
    correlation_id: UUID | None = None,
) -> dict[str, ToolDefinition]:
    """Register starter tool contracts in MOD-07 and bind their adapters into MOD-08."""
    effective_clock = clock or (lambda: datetime.now(timezone.utc))

    definitions = (
        build_get_current_time_definition(),
        build_list_notes_definition(),
        build_add_note_definition(),
    )
    registered: dict[str, ToolDefinition] = {}
    for definition in definitions:
        registered[definition.tool_id] = tool_registry.register_tool(
            definition,
            actor=actor,
            correlation_id=correlation_id,
        )

    gateway.register_adapter(
        UTILITY_GET_CURRENT_TIME_ID,
        _make_get_current_time_adapter(effective_clock),
    )
    gateway.register_adapter(
        NOTES_LIST_NOTES_ID,
        _make_list_notes_adapter(pools),
    )
    gateway.register_adapter(
        NOTES_ADD_NOTE_ID,
        _make_add_note_adapter(pools),
    )
    return registered
