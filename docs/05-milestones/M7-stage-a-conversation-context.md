# Stage A — Channel-Independent Conversational Context

- **Status**: **`Implemented — Automated Verified (Pending Review)`** (`2026-11-30`)
- **Feature Flag**: `ORBI_CONVERSATION_MEMORY_ENABLED=false` (default off; **not** enabled in live `.env`)
- **Database Migration**: [0013_conversation_context.py](file:///f:/Projects/Orbi/alembic/versions/0013_conversation_context.py) (head `0013_conversation_context`, revising `0012_verification_foundation`)
- **Stage B Status**: **`Deferred`** — rolling conversation summarization, background summarizer worker, summary outbox, summary CAS, and `/new` reset are intentionally not implemented in Stage A.

---

## 1. Architectural Decisions

1. **Task-Scoped LangGraph Checkpoints Unchanged (`AP-03` / `EVAL-04`)**
   - `langgraph_checkpoints` remains strictly 1:1 with `task_id` (`thread_id == str(task_id)`).
   - Checkpoint threads are never shared across separate conversational turns, so concurrent messages arriving while a prior task is `WAITING_FOR_USER` (e.g., an open choice button) never corrupt that task's `__interrupt__` checkpoint or resume state.
2. **Channel-Independent Logical Conversation Identity (`MOD-03`)**
   - Conversations are scoped strictly to `(tenant_id, owner_user_id, agent_id, conversation_id)` in `orbi_app.conversations` — completely independent of transport/channel identifiers.
   - Channel sessions (`telegram`, `voice`, `web`, `desktop`, etc.) map to logical conversations via `orbi_app.conversation_channel_attachments` (`UNIQUE (tenant_id, owner_user_id, agent_id, channel, external_session_id)`).
   - **Resolution policy** (`ConversationStore.resolve_conversation_for_channel()`):
     1. Explicit `conversation_id` -> validated fail-closed for `(tenant_id, owner_user_id, agent_id)` ownership & `ACTIVE` status, then attached to the channel session.
     2. Existing channel attachment -> resolves to its attached `ACTIVE` conversation.
     3. Default personal-assistant conversation (`conversation_key = 'default'`) -> attaches unattached channel sessions to the user's shared default logical conversation so switching channels (e.g., Telegram -> Voice -> Telegram) preserves continuity seamlessly without copying history between channels.
   - Explicit separate conversations created via `ConversationStore.create_conversation()` (`conversation_key = NULL` or custom key) are never accidentally merged with the default conversation or with each other.
3. **Completed-Turn-Only Persistence (`orbi_app.conversation_messages`)**
   - Only `TaskStatus.COMPLETED` turns are persisted atomically inside `TaskManager.complete_task_turn()` (with idempotent `(conversation_id, task_id)` replay protection).
   - Unfinished, `WAITING_FOR_USER`, `FAILED`, `CANCELLED`, or `EXPIRED` task scratchpad states are never mixed into completed conversational history.
   - Completed tool outputs are compacted and redacted into concise structured digests (`ORBI_CONVERSATION_TOOL_DIGEST_MAX_CHARS`, default `800`) while enforcing strict 1-to-1 `ASSISTANT(tool_calls)` <-> `TOOL(tool_call_id)` pairing (`sanitize_tool_pairings`).
4. **Token-Budgeted Recent Context Packing (`MOD-04`)**
   - `ConversationContextAssembler` ([conversation_context.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/conversation_context.py)) packs recent completed turns newest-first strictly by token budget (`ORBI_CONVERSATION_RECENT_BUDGET_TOKENS`, default `2400`) — never by fixed message count.
   - Oversized individual messages/turns are safely bounded (`ORBI_CONVERSATION_MAX_SINGLE_MESSAGE_TOKENS`, default `800`) without exceeding the token budget or emptying recent context.
   - Reuses native `langchain_core.messages.trim_messages` via `trim_langchain_messages_to_budget()` alongside Orbi's deterministic provider-independent token estimator (`estimate_model_message_tokens` / `estimate_langchain_message_tokens`). No third-party memory framework (`langmem`, `Mem0`, etc.) was added.
   - Exposes a clean Stage B seam (`ConversationSummaryProviderPort` + `ConversationContextSnapshot.summary_text` + `ConversationContextBudget.summary_budget_tokens`) without implementing summaries yet.
5. **Notes vs. MOD-10 Memory vs. Conversation Context Disambiguation (`MOD-04` Prompts)**
   - Updated [prompts.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/prompts.py) (`build_memory_guidance_section` + `build_conversation_context_guidance_section`):
     - `notes.*` = user-authored notes, lists, and scratchpad content (never described as MOD-10 long-term memory).
     - `memory.*` = durable MOD-10 personal facts, preferences, relationships, experiences, and profile.
     - Recent conversation context = current shared multi-channel discussion.
     - Preserves byte-for-byte flag-off invariance when `ORBI_CONVERSATION_MEMORY_ENABLED=false` and preserves M6.4 invariance when only `memory.search` is active.

---

## 2. Module Ownership Summary

| Module | Files | Responsibility |
| :--- | :--- | :--- |
| **Migration** | [0013_conversation_context.py](file:///f:/Projects/Orbi/alembic/versions/0013_conversation_context.py) | Creates `orbi_app.conversations`, `orbi_app.conversation_channel_attachments`, `orbi_app.conversation_messages`, and nullable `orbi_app.tasks.conversation_id`. |
| **Config** | [config.py](file:///f:/Projects/Orbi/src/orbi/config.py) | Adds `ORBI_CONVERSATION_MEMORY_ENABLED=false`, `ORBI_CONVERSATION_RECENT_BUDGET_TOKENS=2400`, `ORBI_CONVERSATION_MAX_SINGLE_MESSAGE_TOKENS=800`, `ORBI_CONVERSATION_TOOL_DIGEST_MAX_CHARS=800`. |
| **`MOD-03`** | [conversations.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/conversations.py), [contracts.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/contracts.py), [errors.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/errors.py), [manager.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/manager.py) | Authoritative `ConversationStore`, fail-closed ownership checks (`ConversationAccessError`), `tasks.conversation_id` binding, atomic completed-turn persistence. |
| **`MOD-04`** | [conversation_context.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/conversation_context.py), [prompts.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/prompts.py), [graph.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/graph.py), [runtime.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/runtime.py) | Token-budgeted recent context packing, tool-digest compaction & 1-to-1 pairing guard, Notes-vs-Memory disambiguation prompts, turn persistence handoff to `MOD-03`. |
| **`MOD-01` & App** | [ingress.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/ingress.py), [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py), [logging_config.py](file:///f:/Projects/Orbi/src/orbi/logging_config.py) | Resolves logical conversation for Telegram chat sessions when enabled, wires flag in `OrbiRuntimeContainer`, adds concise console formatting for `conversation.context.assembled`. |

---

## 3. Automated Verification, Known Limitations & Deferred Scope

- **Focused Stage A suite** ([test_stage_a_conversation_context.py](file:///f:/Projects/Orbi/tests/m7/test_stage_a_conversation_context.py)): **`7 passed, 0 failed`**.
- **Full `M0`–`M7` + Verification regression**: **`213 passed, 4 skipped, 0 failed`** (single complete suite run against final working tree; the 4 skips are pre-existing opt-in live external credential smoke tests).
- **Known Stage A Limitations**:
  - **Default conversation sharing across unattached sessions**: By intentional personal-assistant policy (`auto_attach_default=True`), unattached channel sessions for the same `(tenant_id, owner_user_id, agent_id)` attach to that user's single active `conversation_key = 'default'` conversation (strictly isolated across tenants, users, and agents). Consequently, unrelated topics initiated sequentially or from a newly connected channel session will share recent conversational context unless explicitly separated via `ConversationStore.create_conversation()` + `attach_channel_session()` / `explicit_conversation_id` (or until the Stage B `/new` reset command is implemented).
  - **No rolling summary yet**: Turns older than `ORBI_CONVERSATION_RECENT_BUDGET_TOKENS` are omitted from the active prompt window while remaining durably persisted in `orbi_app.conversation_messages`.
- **Deferred to Stage B (not implemented)**:
  - Rolling conversation summaries (`rolling_summary` / `summarized_through_seq`)
  - Background summarization worker & summary outbox / CAS
  - `/new` conversation reset command
  - Live voice/web/desktop transport adapters (Stage A establishes the channel-independent attachment & storage contract validated with simulated voice/web channels)
  - Live `.env` activation of `ORBI_CONVERSATION_MEMORY_ENABLED` and `ORBI_MEMORY_CURATION_ENABLED`
