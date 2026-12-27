"""MOD-11 Milestone 7: Read-only ExperienceSourcePort adapter over MOD-03 PostgreSQL tables."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
import hashlib
from uuid import NAMESPACE_URL, UUID, uuid5

from orbi.db.pool import DatabasePools
from orbi.modules.mod10_memory.models import (
    MemoryAuthContext,
    SensitivityTier,
    TrustTier,
    VisibilityScope,
)
from orbi.modules.mod10_memory.sensitivity import (
    assess_memory_sensitivity,
    scrub_tier_a_secrets,
)
from orbi.modules.mod11_dreaming.contracts import Experience, ExperienceSourceType


def _normalize_summary(raw: str, *, max_len: int = 400) -> str:
    scrubbed, _ = scrub_tier_a_secrets(" ".join((raw or "").split()))
    if len(scrubbed) <= max_len:
        return scrubbed
    return scrubbed[: max_len - 3].rstrip() + "..."


class Mod03ExperienceSourceAdapter:
    """Authorized read-only ``ExperienceSourcePort`` reading MOD-03 conversations & tasks."""

    def __init__(self, pools: DatabasePools) -> None:
        self._pools = pools

    def fetch_experiences(
        self,
        *,
        auth_ctx: MemoryAuthContext,
        window_start: datetime,
        window_end: datetime,
        include_sensitive: bool = False,
        limit: int = 500,
    ) -> Sequence[Experience]:
        """Fetch tenant- and owner-scoped experiences from MOD-03 ``conversation_messages`` and ``tasks``."""
        if window_end < window_start:
            raise ValueError("window_end must be >= window_start")
        bounded_limit = max(1, min(2000, int(limit)))

        experiences: list[Experience] = []
        seen_ids: set[UUID] = set()

        with self._pools.app_connection() as conn:
            msg_rows = conn.execute(
                """
                SELECT m.message_id, m.conversation_id, m.task_id, m.turn_seq, m.msg_seq,
                       m.role, m.content, m.created_at
                FROM orbi_app.conversation_messages m
                JOIN orbi_app.conversations c
                  ON c.conversation_id = m.conversation_id
                WHERE m.tenant_id = %s
                  AND m.owner_user_id = %s
                  AND c.tenant_id = %s
                  AND c.owner_user_id = %s
                  AND c.status = 'ACTIVE'
                  AND m.role IN ('user', 'assistant')
                  AND m.created_at >= %s
                  AND m.created_at <= %s
                ORDER BY m.created_at ASC, m.msg_seq ASC
                LIMIT %s
                """,
                (
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    window_start,
                    window_end,
                    bounded_limit,
                ),
            ).fetchall()

            for row in msg_rows:
                raw_content = str(row["content"] or "").strip()
                if not raw_content:
                    continue
                sens = assess_memory_sensitivity(raw_content)
                is_sens = sens.tier != SensitivityTier.NORMAL
                if is_sens and not include_sensitive:
                    continue
                summary = (
                    "[REDACTED_SENSITIVE_EXPERIENCE]"
                    if is_sens
                    else _normalize_summary(raw_content)
                )
                if not summary:
                    continue

                rec_id = f"conv:{row['conversation_id']}:msg:{row['message_id']}"
                exp_id = uuid5(
                    NAMESPACE_URL,
                    f"orbi:exp:{ExperienceSourceType.CONVERSATION_TURN.value}:{rec_id}",
                )
                if exp_id in seen_ids:
                    continue
                seen_ids.add(exp_id)
                content_hash = hashlib.sha256(summary.lower().encode("utf-8")).hexdigest()
                trust = (
                    TrustTier.USER_EXPLICIT
                    if row["role"] == "user"
                    else TrustTier.USER_INFERRED
                )
                experiences.append(
                    Experience(
                        experience_id=exp_id,
                        tenant_id=auth_ctx.tenant_id,
                        actor_user_id=auth_ctx.actor_user_id,
                        actor_principal=auth_ctx.actor_principal,
                        source_type=ExperienceSourceType.CONVERSATION_TURN,
                        source_record_id=rec_id,
                        occurred_at=row["created_at"],
                        summary=summary,
                        content_hash=content_hash,
                        visibility_scope=VisibilityScope.PRIVATE_USER,
                        is_sensitive=is_sens,
                        trust_tier=trust,
                        conversation_id=row["conversation_id"],
                        task_id=row["task_id"],
                    )
                )

            task_rows = conn.execute(
                """
                SELECT task_id, conversation_id, title, status, updated_at
                FROM orbi_app.tasks
                WHERE tenant_id = %s
                  AND owner_user_id = %s
                  AND status IN ('SUCCEEDED', 'FAILED', 'CANCELLED')
                  AND updated_at >= %s
                  AND updated_at <= %s
                ORDER BY updated_at ASC, task_id ASC
                LIMIT %s
                """,
                (
                    auth_ctx.tenant_id,
                    auth_ctx.actor_user_id,
                    window_start,
                    window_end,
                    bounded_limit,
                ),
            ).fetchall()

            for row in task_rows:
                title = str(row["title"] or "").strip()
                if not title:
                    continue
                sens = assess_memory_sensitivity(title)
                is_sens = sens.tier != SensitivityTier.NORMAL
                if is_sens and not include_sensitive:
                    continue
                summary = (
                    "[REDACTED_SENSITIVE_TASK]"
                    if is_sens
                    else _normalize_summary(title)
                )
                rec_id = f"task:{row['task_id']}"
                exp_id = uuid5(
                    NAMESPACE_URL,
                    f"orbi:exp:{ExperienceSourceType.TASK_EXECUTION.value}:{rec_id}",
                )
                if exp_id in seen_ids:
                    continue
                seen_ids.add(exp_id)
                content_hash = hashlib.sha256(
                    f"{summary.lower()}:{row['status']}".encode("utf-8")
                ).hexdigest()
                experiences.append(
                    Experience(
                        experience_id=exp_id,
                        tenant_id=auth_ctx.tenant_id,
                        actor_user_id=auth_ctx.actor_user_id,
                        actor_principal=auth_ctx.actor_principal,
                        source_type=ExperienceSourceType.TASK_EXECUTION,
                        source_record_id=rec_id,
                        occurred_at=row["updated_at"],
                        summary=summary,
                        content_hash=content_hash,
                        visibility_scope=VisibilityScope.PRIVATE_USER,
                        is_sensitive=is_sens,
                        trust_tier=TrustTier.SYSTEM_VERIFIED,
                        conversation_id=row["conversation_id"],
                        task_id=row["task_id"],
                        outcome_status=str(row["status"]),
                    )
                )

        experiences.sort(key=lambda e: (e.occurred_at, str(e.experience_id)))
        return tuple(experiences[:bounded_limit])
