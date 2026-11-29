# M7 — Interactive Telegram HITL, Memory Curation & Action-Bound Approvals (`v0.2` Option A)

- **Milestone**: `M7` (`v0.2` Option A)
- **Overall Status**: `In Progress — Stage 1, MOD-04 Conversational Choice & Stage 2A Closed; Stage 2B Automated Verified (Pending Review) (Stages 3–4 Pending)`
- **Stage 1 Status**: `Closed` *(Approved after automated + live manual Telegram verification)*
- **MOD-04 Structured Conversational Choice Integration Status**: `Closed` *(Approved after automated + live manual Telegram verification on `2026-11-27`)*
- **Stage 2A Status**: `Closed` *(Approved — clarification reconciliation, standalone async delivery, payload fixes, expiry, anti-resurrection & honest failure notices)*
- **Stage 2B Status**: `Implemented — Automated Verified (Pending Review)` *(Hardened `memory.remember@1.1.0` & `memory.forget@1.0.0` behind `ORBI_MEMORY_CURATION_ENABLED=false` — automated E2E + full regression verified `2026-11-29`; live opt-in Telegram validation pending approval)*
- **Last Updated**: `2026-11-29`
- **Migration Head**: `0012_verification_foundation` *(No new database migration required for Stage 2A or Stage 2B)*
- **Depends On**: `M0`–`M5` (`v0.1` Core Spine), `M6.1`–`M6.5` (`MOD-10` Memory Foundation, Resolution, Hybrid Retrieval, Runtime & Post-Turn Extraction)

---

## 1. Stage Status Overview

| Stage | Scope | Status |
| :--- | :--- | :---: |
| **Stage 1** | Reusable Interactive Telegram UI Foundation (`MOD-03`, `MOD-18`, `MOD-01`) + Markdown-to-Telegram-HTML Formatting & Safe Chunking | **`Closed`** |
| **Pre-Stage 2 Integration** | `MOD-04` Agent Runtime Integration for Conversationally Initiated Structured Interactions | **`Closed`** |
| **Stage 2A** | Clarification Reconciliation, Standalone Async Delivery, All-5 Payload Contracts, Rate Limiting, Crash Recovery, Anti-Resurrection & Honest Failure Notices | **`Closed`** |
| **Stage 2B** | Hardened Controlled Activation of `memory.remember@1.1.0` / `memory.forget@1.0.0` behind `ORBI_MEMORY_CURATION_ENABLED` & User-Facing Memory Inspection/Correction/Forget UX | **`Automated Verified (Pending Review)`** |
| **Stage 3** | Lock `OQ-08` Approval TTL Policy, Interactive Approve/Reject over `ADR-004` / `MOD-03` / `MOD-08` & Opt-In `v0.2` Sensitive-Write Unlock | **`Planned (Not Started)`** |
| **Stage 4** | Full E2E Security, Crash Recovery & Regression Verification | **`Planned (Not Started)`** |

---

## 2. Stage 1 — Delivered Architecture & Components (`Closed`)

### 2.1 Architectural Boundaries Locked in Stage 1
1. **Channel-independent HITL ownership**:
   - `MOD-03` (`TaskManager` / `HumanInteractionManager`) remains the sole authoritative owner of interaction state, option schemas, expiration, authorization checks, `interaction_version` CAS transitions, replay idempotency, and audit emission.
   - `MOD-18` (`DeliveryService`) owns channel-independent `InteractionPresentation` construction (`CHOICE`, `CONFIRMATION`, `APPROVAL`, `CLARIFICATION`, `PAGINATION`), pagination slices, terminal text rendering, and reliable outbox delivery (`DELIVER_INTERACTION_PROMPT`).
   - `MOD-01` (`TelegramAdapter` / `TelegramIngressService`) renders Telegram `InlineKeyboardMarkup`, encodes/decodes untrusted compact opaque callback payloads (`<= 64` UTF-8 bytes, `i:` / `p:` prefixes, zero separate callback-token table), handles `callback_query` via both polling (`aiogram` dispatcher) and FastAPI `/webhooks/telegram`, answers callbacks, and performs resilient best-effort message edits (an edit failure never rolls back a committed `MOD-03` response).
2. **Markdown-to-Telegram-HTML formatting & chunking (`MOD-01` + `MOD-15`)**:
   - Zero third-party formatter dependencies (stdlib `html`, `html.parser`, `re`, `urllib.parse`).
   - Preserves headings, nested bullet/numbered lists, paragraph spacing, blockquotes, bold/italic/underline (`<u>`, `<ins>`, intraword-safe `__...__`)/strikethrough, safe hyperlinks (`http`, `https`, `tg`, `mailto`), inline code, fenced code blocks (`` ``` `` / `~~~`, language classes, verbatim indentation & internal blank lines), literal identifiers (`snake_case_var`, `my__dunder__name`), literal `++...++`, bare URLs containing underscores, and strict HTML tag-balance validation with plain-text fallback (`parse_mode=None`) on validation or Telegram parse error.
   - Splits long messages within Telegram's 4096 UTF-16 code unit limit without breaking HTML tags, entities, or fenced code blocks across chunks.
   - `MOD-15` `sanitize_user_message()` redacts secrets while preserving newlines, indentation, paragraph breaks, and fenced code blocks (24,000-char cap for `TASK_COMPLETED` responses so `MOD-01` handles multi-chunk splitting cleanly).
3. **`v0.1` Safety Locks Preserved Intact**:
   - `ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false` remains enforced across config, `MOD-08` Gateway, and `MOD-04` Runtime.
   - `ORBI_MEMORY_TOOLS_ENABLED=false` and `ORBI_MEMORY_EXTRACTION_ENABLED=false` remain unchanged in live configuration; `memory.remember` and `memory.forget` remain disabled.

### 2.2 Schema & Code Artifacts Delivered in Stage 1

| Component | File(s) | Summary |
| :--- | :--- | :--- |
| **Database Migration** | [0011_interactive_hitl_foundation.py](file:///f:/Projects/Orbi/alembic/versions/0011_interactive_hitl_foundation.py) | Extends `orbi_app.task_lifecycle_outbox` with `DELIVER_INTERACTION_PROMPT` and adds `presentation_kind` / interactive prompt support on `orbi_app.interaction_requests` (verified upgrade → downgrade → re-upgrade). |
| **MOD-03 Task / Interaction Manager** | [contracts.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/contracts.py), [manager.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/manager.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/__init__.py) | `PresentationKind` enum, `create_standalone_interaction()`, `get_interaction_page()`, hardened `submit_interaction_response()` (`expected_tenant_id`, `expected_interaction_version`, `selected_option_id`, idempotent replay vs. conflict rejection, non-resuming standalone commit). |
| **MOD-15 Redaction** | [redaction.py](file:///f:/Projects/Orbi/src/orbi/modules/mod15_audit/redaction.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod15_audit/__init__.py) | Added `sanitize_user_message()` to redact secrets without collapsing multiline Markdown structure. |
| **MOD-18 Delivery** | [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod18_delivery/models.py), [service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod18_delivery/service.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod18_delivery/__init__.py) | `ContentFormat`, `InteractionButton`, `PaginationControls`, `InteractionPresentation`, `DELIVER_INTERACTION_PROMPT` handling, `build_interaction_presentation()`, `render_terminal_interaction_text()` with `\n\n` paragraph separation. |
| **MOD-01 Telegram Callbacks & Formatting** | [callbacks.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/callbacks.py), [formatting.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/formatting.py), [adapter.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/adapter.py), [ingress.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/ingress.py), [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/models.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/__init__.py) | 64-byte UTF-8 opaque callback codec, Markdown-to-Telegram-HTML formatter + chunker, `InlineKeyboardMarkup` builder, polling + webhook `callback_query` routing, `answer_callback`, and safe `edit_message`. |
| **Runtime Wiring** | [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py) | Wired `DeliveryService` and `ChannelSenderPort` into `TelegramIngressService` for interactive callbacks and terminal message edits. |
| **Tests** | [test_m7_stage1_interactive_telegram_and_formatting.py](file:///f:/Projects/Orbi/tests/m7/test_m7_stage1_interactive_telegram_and_formatting.py), [test_telegram_and_app.py](file:///f:/Projects/Orbi/tests/m5/test_telegram_and_app.py) | Deterministic formatter unit tests, callback codec 64-byte UTF-8 boundary tests, full `MOD-03`/`MOD-18`/`MOD-01` interactive E2E + security tests, webhook callback tests, `MOD-15` → `MOD-18` → `MOD-01` pipeline formatting tests, and M5 polling update-type parity. |

---

## 3. Stage 1 Verification & Test Status

### 3.1 Automated Test Results
1. **Post-fix M7 Stage 1 + Core Regression Suite** (`pytest tests/m7/test_m7_stage1_interactive_telegram_and_formatting.py tests/m0/test_db_and_audit.py tests/m5/test_telegram_and_app.py tests/m5/test_operational_logging.py -v`):
   - **Result**: **`31 passed, 0 failed, 0 skipped`** (`51.09s`)
   - `tests/m7/test_m7_stage1_interactive_telegram_and_formatting.py`: `8 passed`
   - `tests/m0/test_db_and_audit.py`: `6 passed`
   - `tests/m5/test_telegram_and_app.py`: `8 passed`
   - `tests/m5/test_operational_logging.py`: `9 passed`
2. **Backend Memory (`M6.1`–`M6.5`) + Stage 1 Regression Verification** (accepted prior to formatting-only refinements; no memory code, flags, or safety locks were modified afterward):
   - **Result**: **`77 passed, 1 skipped, 0 failed`** *(the 1 skip is the opt-in live Cohere embedding smoke test in `test_m6_3_stage2_embeddings_and_outbox.py`)*.
   - Verified `memory.search` regression parity, private-user/tenant OpenFGA isolation, deletion/tombstone protections, and confirmed `memory.remember`/`memory.forget` remain disabled in live Telegram.

### 3.2 Manual Live Telegram UI Verification Results
All Stage 1 manual Telegram test cases passed against the running bot:

| Case | Scope Verified | Status |
| :--- | :--- | :---: |
| **`KB-01` (Choice)** | Inline option rendering, selection acknowledgement, terminal keyboard removal, and crisp paragraph separation between title, prompt, and recorded result. | **`Passed`** |
| **`KB-02` (Pagination)** | Multi-page option navigation (`Next`/`Prev`), selection on subsequent pages, and terminal state edit. | **`Passed`** |
| **Stale / Replay / Expiry** | Stale-option and expired interaction rejection without corrupting recorded state. | **`Passed`** |
| **`FMT-01` (Inline Emphasis & Identifiers)** | Bold, italic, underline, strikethrough, nested formatting; literal preservation of `snake_case_var`, `my__dunder__name`, `++plus_underline++`, arithmetic expressions, and special characters. | **`Passed`** |
| **`FMT-02` (Headings & Lists)** | Headings, nested bullet lists, numbered lists, and paragraph spacing preserved. | **`Passed`** |
| **`FMT-03` (Inline & Fenced Code)** | Inline code monospace, fenced Python code block with syntax highlighting, literal Markdown characters inside code, `<`/`>`/`&` escaping, indentation, and line structure preserved. | **`Passed`** |
| **`FMT-04` (Links)** | HTTPS URLs clickable and intact; unsafe `javascript:` link not clickable; Markdown `[label](URL)` conversion verified deterministically via unit tests. | **`Passed`** |
| **`FMT-05` (Special Chars, Unicode & Fallback)** | Special characters, Unicode, emojis, and malformed Markdown delivered cleanly without corruption. | **`Passed`** |
| **`FMT-06` (Long Code Chunking)** | Long fenced Python output (`item_001` through `item_160`) split cleanly across multiple Telegram HTML messages. | **`Passed`** |

---

## 4. `MOD-04` Conversational Structured Interactions — Architecture & Verification (`Closed`)

> **Status**: **`Closed`** (`2026-11-27`). Verified via automated unit, mixed-tool safety, E2E, expiry/concurrency, and `M0`–`M7` regression suites (`153 passed, 4 skipped, 0 failed`) **and** live manual Telegram validation across interactive choice, normal list, comparison, and 7-option pagination flows. M7 Stage 2 Memory Curation remains **not started**.

> **Scope Boundary — Conversational Choice vs. Sensitive-Action Approvals**:
> - **Validated & Closed (`CHOICE` / `CLARIFICATION`)**: Conversationally initiated task-bound structured choices via `interaction.request_choice` (using `MOD-03` `InteractionType.CLARIFICATION`, `PresentationKind.CHOICE`, `standalone=False`, `approval_spec=None`).
> - **Locked & NOT Manually Validated (`APPROVAL` for `SENSITIVE_WRITE` / `IRREVERSIBLE`)**: Action-bound sensitive/irreversible tool approvals (`ADR-004`, `MOD-08` Gate 4) remain **hard-locked** (`ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false`, `allow_sensitive_tool_execution=False`, `allow_approval_interrupts=False`) and have **not** been manually validated in live Telegram. They remain gated for **M7 Stage 3**.

### 4.1 Goals & Non-Negotiable Constraints
- Reuse existing `MOD-03` task-bound suspension (`prepare_suspension` / `commit_suspension_waiting`), `MOD-04` LangGraph PostgreSQL checkpoint/resume (`interrupt()` / `Command(resume=...)`), `MOD-18` channel-independent presentation & outbox delivery, and `MOD-01` inline keyboard + `callback_query` routing.
- **No new interaction service** and **no database schema migration required**.
- **Active conversational choices MUST be task-bound (`standalone=False`)**, distinct from asynchronous standalone interactions (`create_standalone_interaction`, used for post-turn workflows such as Stage 2 memory curation).
- **LLM never controls state, authorization, expiry, or approvals**: `MOD-04` validates/sanitizes proposed options and hardcodes `CLARIFICATION`/`CHOICE`/`standalone=False`/`approval_spec=None`; `MOD-03` + `MOD-09` own identity, tenant isolation, OpenFGA tuples, CAS, TTL expiry, and `MOD-15` audit events.
- **All `v0.1` safety and memory locks remain unchanged** (`ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false`, `ORBI_MEMORY_TOOLS_ENABLED=false`, `ORBI_MEMORY_EXTRACTION_ENABLED=false`).

### 4.2 Channel Capability Abstraction (`supports_interactive_choices`)
- Avoid hardcoding channel names (e.g., `reply_channel == "telegram"`) inside `MOD-04`.
- **Channel ingress advertisement**:
  - `MOD-01` `TelegramIngressService` derives `supports_interactive_choices` from the bound `channel_sender` (`getattr(sender, "supports_interactive_choices", False)`, overridable via `supports_interactive_choices: bool | None = None`) and writes `"channel_capabilities": {"supports_interactive_choices": ...}` into `task.input_payload` when creating a task.
  - `MOD-01` `AiogramTelegramSender` declares read-only property `supports_interactive_choices = True` (optional attribute; minimal/legacy senders without inline-keyboard support default to `False`).
  - Future channel adapters (e.g., `MOD-02` Web Dashboard) can advertise `"channel_capabilities": {"supports_interactive_choices": True}` on task creation with **zero `MOD-04` changes**.
- **`MOD-04` consumption (fail-closed by default)**:
  - `AgentRuntime._build_initial_state()` reads `supports_interactive_choices = bool(isinstance(raw_caps, Mapping) and raw_caps.get("supports_interactive_choices") is True)` into `AgentRuntimeState`.
  - Headless, background, automation, or legacy tasks without this capability get `False`, preserving 100% prompt invariance and existing test compatibility.

### 4.3 Intent Recognition & Control Action Contract (`interaction.request_choice`)
- **Conditional exposure**: `_reason_node` exposes the reserved runtime control action `interaction.request_choice` in `ModelGenerateRequest.authorized_tools` and appends a conditional `PromptSection` (`build_interactive_choice_guidance_section()`) **only** when `supports_interactive_choices is True` and `interactions_used < max_user_interactions_per_task`.
- **Intent rules (choice vs. informational list)**:
  - Call `interaction.request_choice` **only** when (a) the user explicitly requests to choose/pick/select from options interactively, or (b) completing the user's request genuinely requires choosing one option from 2–20 concrete choices before proceeding.
  - **Never** call it for informational lists, recommendations, comparisons, summaries, open-ended free-form questions, or sensitive/irreversible tool approvals (always governed by `MOD-03`/`MOD-08` `APPROVAL`).
- **Provider-independent JSON Schema**:
  - `ToolSchemaSpec` adds `include_target_resource: bool = True` (set to `False` for `interaction.request_choice` so `_build_normalized_tool_function_spec()` does not inject `target_resource`).
  - Schema fields: required `prompt` (`1..1000` chars), optional `title` (`<= 120` chars), required `options` (`2..20` items, each `{label: 1..64 chars, optional value: <= 256 chars}`).
- **Strict `MOD-04` validation & sanitization**:
  - `_reason_node` intercepts `interaction.request_choice` before `_execute_tool_node` (never dispatched to `MOD-08`; `interaction.*` namespace reserved against `MOD-07` collisions).
  - Generates safe canonical `option_id`s (`o0`, `o1`, …) matching `^[A-Za-z0-9_-]{1,16}$`, deduplicates options, sets `page_size=5` (`>5` options auto-paginate via `MOD-18`), strips unexpected/control keys, and hardcodes `presentation_kind="CHOICE"`, `interaction_type=CLARIFICATION`, `waiting_reason=USER_CLARIFICATION`, `standalone=False`, `approval_spec=None`.
  - Invalid arguments do **not** suspend or fail the task; `_reason_node` appends a paired `ModelRole.TOOL` validation error so the model can correct itself or respond in plain text.

### 4.4 Mixed Tool Calls & Execution Safety
When a single model response contains `interaction.request_choice` alongside other tool calls, `MOD-04` classifies every non-choice tool call **fail-closed** against `MOD-07` (`tool_registry.get_tool_definition(tool_id, include_disabled=False)`):
- A tool is read-only **only** when `tool_def is not None` **and** `tool_def.sensitivity_tier == SensitivityTier.READ_ONLY`.
- Any `LOW_RISK_WRITE`, `SENSITIVE_WRITE`, `IRREVERSIBLE`, or unknown/disabled tool (`tool_def is None`) is classified as **non-read-only**.

Handling rules:
1. **Only `READ_ONLY` tools + `interaction.request_choice`**:
   - Execute the `READ_ONLY` tool(s) first through `_execute_tool_node` → `MOD-08` (subject to all Stage-2 OpenFGA, lease, cancellation, and receipt controls).
   - Pair `interaction.request_choice` with a `ModelRole.TOOL` observation (`{"status": "DEFERRED", "reason": "Read-only tool calls are executing first; call interaction.request_choice on the next step after reviewing tool outputs."}`) without suspending yet.
2. **Any non-`READ_ONLY` tool (`LOW_RISK_WRITE`, `SENSITIVE_WRITE`, `IRREVERSIBLE`, or unknown/disabled) + `interaction.request_choice`**:
   - **Execute zero tools and perform zero suspension.**
   - Reject the entire mixed batch in `_reason_node`, appending paired `ModelRole.TOOL` messages for every `call_id` (`REJECTED_MIXED_BATCH` for `interaction.request_choice`; `NOT_EXECUTED` for each other tool call), instructing the model to sequence user interaction and side-effecting tool calls in separate steps.
   - `MOD-08` remains the sole authority for execution and approvals.
3. **Multiple `interaction.request_choice` calls in one response**:
   - Reject cleanly with paired `ModelRole.TOOL` error messages (`"Only one interaction.request_choice call is allowed per step."`) and re-enter `reason`.

### 4.5 Task Suspension, LangGraph Checkpoint & Resume Flow
1. **Phase 1 suspension (`_clarification_node` → `MOD-03`)**:
   - Calls `task_manager.prepare_suspension(..., interaction_type=InteractionType.CLARIFICATION, waiting_reason=WaitingReason.USER_CLARIFICATION, logical_interaction_key=f"choice:{execution_id}:step-{steps_used}", prompt_payload=normalized_payload, expires_at=datetime.now(timezone.utc) + timedelta(seconds=default_clarification_ttl_seconds))`.
   - `MOD-03` transitions `RUNNING` → `SUSPENDING_FOR_USER`, creates `PENDING` `interaction_requests` row, and registers OpenFGA owner/tenant tuples.
2. **Interrupt & Phase 2 commit (`MOD-04` → `MOD-03`)**:
   - `_clarification_node` calls `resume_payload = interrupt(prompt_payload)`.
   - `AgentRuntime._finalize_turn()` verifies the Postgres `__interrupt__` checkpoint and calls `commit_suspension_waiting()` (`SUSPENDING_FOR_USER` → `WAITING_FOR_USER`, worker lease released, `SUSPENDED_WAITING_FOR_USER` outbox inserted).
3. **Delivery (`MOD-18` → `MOD-01`)**:
   - `MOD-18` consumes `SUSPENDED_WAITING_FOR_USER`, constructs `InteractionPresentation`, and `MOD-01` renders Telegram inline keyboard buttons (`i:<b64url_uuid>:<ver>:o<idx>`).
4. **Callback & Persistence (`MOD-01` → `MOD-03`)**:
   - User taps a button → `MOD-01` validates private 1:1 scope, dedups `update_id`, resolves binding, decodes opaque callback, and calls `MOD-03.submit_interaction_response(..., selected_option_id=...)`.
   - `MOD-03` runs fail-closed OpenFGA `responder` + tenant checks, verifies CAS + expiry + `WAITING_FOR_USER` + option allowlist, persists `RESPONDED` with `response_payload` preserving **`selected_option_id`**, **`selected_label`**, and **`value`**, mints `resume_token_id`, and atomically inserts `RESUME_TASK`.
   - `MOD-01` answers callback (`"Recorded."`) and edits the prompt message to clear the keyboard and show `Recorded: <Label>`.
5. **Resume & Continuation (`MOD-03` → `MOD-04` → `MOD-18` → `MOD-01`)**:
   - Worker claims `RESUME_TASK` (`WAITING_FOR_USER` → `RUNNING`, `claim_epoch + 1`) and invokes `Command(resume=response_payload)` on the verified checkpoint.
   - `_clarification_node` appends a **paired `ModelRole.TOOL` message** matching `tool_call_id` (required by Cohere V2 / Gemini / OpenAI / Anthropic whenever an assistant message contains `tool_calls`) carrying `{"status": "SELECTED", "selected_option_id": ..., "selected_label": ..., "value": ...}`, increments `interactions_used`, and routes to `reason` (legacy direct `clarification_request` without `tool_call_id` retains the existing `ModelRole.USER` path).
   - Model produces final response → `conclude` → `complete_task_turn()` (`TASK_COMPLETED`) → `MOD-18` + `MOD-01` delivers follow-up reply.

### 4.6 Interaction Expiry Semantics, Idempotency & Concurrency Safety
When an active in-turn (non-standalone) interaction reaches `expires_at <= now()`:

1. **Canonical Lock Order (Deadlock-Free)**:
   - All `MOD-03` mutation paths (`submit_interaction_response`, `reconcile_stale_state`, `prepare_suspension`, `commit_suspension_waiting`, `request_cancellation`) acquire PostgreSQL row locks in the strict order: **`orbi_app.tasks` (`FOR UPDATE`) → `orbi_app.interaction_requests` (`FOR UPDATE`) → `orbi_app.approval_requests` (`FOR UPDATE`)**.
   - Concurrent callback submission and background reconciliation serialize cleanly on the `tasks` row lock with zero deadlock risk.
2. **Single Atomic PostgreSQL Transaction (Idempotent)**:
   - After locking `tasks` and `interaction_requests`, re-verify `interaction.status == 'PENDING'` and `expires_at <= pg_now`.
   - If already `EXPIRED` or `RESPONDED` (or parent task is already terminal), perform an idempotent no-op—emitting **zero duplicate `TASK_EXPIRED` outbox events**.
   - Otherwise, atomically in one transaction:
     1. Update `interaction_requests`: `status = 'EXPIRED'`, `interaction_version = interaction_version + 1`.
     2. If `not is_standalone` and `task.status == 'WAITING_FOR_USER'` and `task.active_interaction_id == interaction_id`:
        - Transition parent task to terminal **`TaskStatus.EXPIRED`**, clearing `claimed_by_worker_id`, `lease_expires_at`, `active_interaction_id`, `resume_token_id`, and incrementing `task_version`.
        - Supersede any `PENDING`/`PROCESSING` outbox rows for `('RESUME_TASK', 'SUSPENDED_WAITING_FOR_USER', 'DELIVER_INTERACTION_PROMPT')` (`status = 'SUPERSEDED'`).
        - Insert exactly one **`OutboxEventType.TASK_EXPIRED`** outbox event with `payload={"task_version": ..., "reason": "INTERACTION_EXPIRED", "expired_interaction_id": str(interaction_id)}`.
        - Record `MOD-15` audit events (`interaction.expired` and `task.expired`).
     3. *(Standalone isolation preserved)*: If `is_standalone=True`, only the interaction row becomes `EXPIRED`; parent completed task is untouched and no `TASK_EXPIRED` event is emitted.
3. **Zero Automatic Agent Resume**:
   - Expiry never emits `RESUME_TASK` and supersedes any in-flight `RESUME_TASK`. Because `claim_next_task()` requires `t.status = 'WAITING_FOR_USER'` and `o.interaction_id = t.active_interaction_id`, the checkpoint can never be resumed after expiry.
4. **Pending Delivery & UI Reconciliation**:
   - **Undelivered prompt**: `SUSPENDED_WAITING_FOR_USER` is marked `SUPERSEDED`; even if already claimed in-flight, `MOD-18` checks `interaction.status != InteractionStatus.PENDING` and acks without sending stale buttons.
   - **Delivered prompt + reconciler expiry**: When `MOD-18` processes `TASK_EXPIRED` with `expired_interaction_id`, it looks up `get_latest_receipt_for_interaction(expired_interaction_id, channel=reply_channel)` and performs a best-effort idempotent `edit_message(..., text=render_terminal_interaction_text(interaction), presentation=None)` to remove inline buttons and mark the prompt `Expired.` (ignoring benign `"message is not modified"`), then completes standard at-most-once `TASK_EXPIRED` receipt delivery.
   - **Delivered prompt + late button tap**: `MOD-01` calls `MOD-03.submit_interaction_response()`, which either executes the atomic expiry cascade (if first) or observes already-`EXPIRED` state (if reconciler won), raises `InvalidTaskStateTransitionError`, and `MOD-01` answers `"This prompt has expired or was already handled."` and clears the inline keyboard (`Expired.`).

### 4.7 Final Implementation Plan — Affected Files & Required Tests

#### Affected Files
| Module | File(s) | Planned Changes |
| :--- | :--- | :--- |
| **Config** | [config.py](file:///f:/Projects/Orbi/src/orbi/config.py) | Add `default_clarification_ttl_seconds: int = 900` (`ge=60, le=86400`) and `max_user_interactions_per_task: int = 3` (`ge=1, le=10`). |
| **MOD-01** | [ingress.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/ingress.py), [adapter.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/adapter.py) | Advertise `"channel_capabilities": {"supports_interactive_choices": self._supports_interactive_choices}` on created Telegram tasks (`True` default); expose `supports_interactive_choices = True` on `AiogramTelegramSender`. |
| **MOD-03** | [manager.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/manager.py) | (1) Preserve `selected_label` alongside `selected_option_id`/`value` in `response_payload`. (2) Standardize lock order (`tasks` → `interaction_requests` → `approval_requests`) in `submit_interaction_response()` and `reconcile_stale_state()`. (3) Add idempotent atomic task-bound interaction expiry cascade (`interaction=EXPIRED`, parent `WAITING_FOR_USER` task=`EXPIRED`, supersede pending interaction/resume outbox rows, emit single `TASK_EXPIRED` with `expired_interaction_id`, audit events) while keeping standalone interaction expiry isolated. |
| **MOD-04** | [models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/models.py), [model_adapter.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/model_adapter.py), [prompts.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/prompts.py), [graph.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/graph.py), [runtime.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/runtime.py) | (1) Add `include_target_resource: bool = True` to `ToolSchemaSpec` (honored in `_build_normalized_tool_function_spec()`). (2) Add `build_interactive_choice_guidance_section()` in `prompts.py`. (3) Add `interaction.request_choice` schema + strict validator/sanitizer + fail-closed mixed-batch classifier (read-only executes first with choice `DEFERRED`; any non-read-only/unknown tool rejects entire mixed batch with zero execution/suspension; multiple choice calls rejected). (4) Read `supports_interactive_choices` from `task.input_payload["channel_capabilities"]` (no hardcoded channel names) and enforce `max_user_interactions_per_task`. (5) Pass `expires_at` (`default_clarification_ttl_seconds`) in `_clarification_node`, emit paired `ModelRole.TOOL` message on resume for control-action calls (retaining `ModelRole.USER` for legacy direct `clarification_request`), and fix `prior_elapsed_seconds` propagation across resumed turns. |
| **MOD-18** | [service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod18_delivery/service.py) | On `TASK_EXPIRED` carrying `expired_interaction_id`, perform best-effort idempotent `edit_message` on the prior delivered prompt receipt (clearing stale buttons to `Expired.`) before completing standard at-most-once `TASK_EXPIRED` delivery; render user-friendly expiry copy when `reason == "INTERACTION_EXPIRED"`. |

#### Planned Test Suite
1. **Unit — Schema, Capability Gate & Validation (`MOD-04`)**:
   - Valid `interaction.request_choice` normalization (`CHOICE`, safe `o0`..`oN` IDs, stripped control/security fields).
   - Invalid payloads (<2 options, >20 options, empty prompt, blank labels) return paired `ModelRole.TOOL` errors without suspending or touching `MOD-03`.
   - `ToolSchemaSpec(include_target_resource=False)` omits `target_resource` for both OpenAI/Gemini and Cohere `ToolV2` schemas.
   - Generic channel capability gate: `supports_interactive_choices=True` (for any channel name, e.g., `"telegram"` or `"dashboard"`) exposes the control action + prompt section; missing/`False` omits both (prompt invariance preserved).
   - Per-task interaction cap stops offering `interaction.request_choice` once reached.
2. **Unit & Integration — Mixed Tool Calls & Execution Safety**:
   - `READ_ONLY` tool + `interaction.request_choice` executes the `READ_ONLY` tool via `MOD-08`, returns `DEFERRED` to `interaction.request_choice`, and allows clean choice invocation on the next step.
   - `LOW_RISK_WRITE` + `interaction.request_choice` executes **zero** tools (zero `MOD-08` receipts), does not suspend, returns paired `REJECTED_MIXED_BATCH` / `NOT_EXECUTED` observations, and re-enters `reason`.
   - `SENSITIVE_WRITE` / `IRREVERSIBLE` / unknown tool + `interaction.request_choice` executes **zero** tools, does not suspend, and leaves `MOD-08`/approval controls completely intact.
   - Multiple `interaction.request_choice` calls in one response are rejected cleanly with paired `ModelRole.TOOL` errors.
3. **E2E — Normal Textual List Non-Trigger**:
   - Informational list request without `interaction.request_choice` completes in 1 turn as normal formatted text (`TASK_COMPLETED`) with zero `interaction_requests` rows created.
4. **E2E — Full Conversational Choice Lifecycle (Pizza / Burger / Fried Chicken on Real Postgres + OpenFGA)**:
   - Telegram ingress (`supports_interactive_choices=True`) → Worker 1 `interaction.request_choice` → `SUSPENDING_FOR_USER` → verified Postgres `__interrupt__` checkpoint → `WAITING_FOR_USER` (`standalone=False`, non-null `expires_at`) → `MOD-18`/`MOD-01` delivers 3 inline buttons (`Pizza`, `Burger`, `Fried Chicken`).
   - Unauthorized user callback denied fail-closed by OpenFGA without mutating task/interaction or editing the keyboard.
   - Owner taps `Fried Chicken` → `MOD-01` answers `"Recorded."` and edits prompt to clear buttons + `Recorded: Fried Chicken` → `MOD-03` records `RESPONDED` (`selected_option_id="o2"`, `selected_label="Fried Chicken"`) + `RESUME_TASK`.
   - Worker 2 resumes from verified checkpoint (`claim_epoch=2`), passes valid paired `AIMessage(tool_calls)` → `ToolMessage(tool_call_id)` history to the model, completes task (`TASK_COMPLETED`), and `MOD-18`/`MOD-01` delivers follow-up reply referencing `Fried Chicken`.
   - Pagination variant (>5 options) navigates pages and resumes cleanly on Page 2 selection.
   - Double-tap replay after `RESPONDED` never creates a duplicate `RESUME_TASK` or re-runs the resumed turn.
5. **E2E — Interaction Expiry Semantics, UI Cleanup & Concurrency**:
   - Background `reconcile_stale_state()` expires overdue in-turn choice → atomically transitions interaction to `EXPIRED`, parent `WAITING_FOR_USER` task to `EXPIRED`, supersedes pending `SUSPENDED_WAITING_FOR_USER`/`RESUME_TASK` outbox rows, emits exactly 1 `TASK_EXPIRED` event, clears prior Telegram keyboard to `Expired.` via `MOD-18`, and verifies `claim_next_task()` returns `None` (zero automatic resume).
   - Late button tap after `expires_at` (before reconciler runs) triggers the same atomic cascade, clears buttons to `Expired.`, emits exactly 1 `TASK_EXPIRED` event, and subsequent `reconcile_stale_state()` is a clean idempotent no-op (still 1 `TASK_EXPIRED` event).
   - Concurrent `submit_interaction_response()` + `reconcile_stale_state()` race (multi-threaded test against real Postgres) completes with zero deadlocks, exactly 1 `TASK_EXPIRED` event, and consistent terminal `EXPIRED` state.
   - Undelivered prompt that expires before `MOD-18` runs never sends stale buttons.
   - Standalone interaction expiry remains isolated (never expires its already-completed anchor task or emits `TASK_EXPIRED`).
6. **Regression Verification**:
   - Full `M0`, `M4` (including legacy direct `clarification_request`), `M5`, `M6.1`–`M6.5`, and `M7 Stage 1` suites remain green with all `v0.1` safety/memory locks intact.

### 4.8 Automated & Manual Verification Results

#### Automated Verification
- **New `MOD-04` conversational interaction suite** ([test_m7_mod04_conversational_interactions.py](file:///f:/Projects/Orbi/tests/m7/test_m7_mod04_conversational_interactions.py)): **`5 passed, 0 failed`** (`19.98s`) — covering schema validation/sanitization, generic channel capability gating & interaction caps, fail-closed mixed-tool safety, full E2E pizza/burger/fried-chicken lifecycle + unauthorized denial + double-tap replay + >5-option pagination, and atomic/concurrent expiry reconciliation + UI cleanup + standalone isolation.
- **Full `M0`, `M3`, `M4`, `M5`, `M6`, `M7` regression**: **`153 passed, 4 skipped, 0 failed`** (initial full sweep `152 passed, 4 skipped, 1 failed` on M6.4 byte-for-byte prompt invariance → resolved cleanly by deriving Telegram capability from `channel_sender.supports_interactive_choices` → targeted re-verification of `M6.4` + `M5` + `M7`: **`24 passed, 0 failed`** in `75.91s`).
  - The `4` skips are pre-existing opt-in live external credential smoke tests (`test_gemini_live_smoke.py`, `test_live_smoke.py` ×2, `test_m6_3_stage2_embeddings_and_outbox.py` live Cohere embedding smoke).

#### Live Manual Telegram Validation (`2026-11-27` — All Passed)

| Case | Prompt / Flow Tested | Observed Result | Status |
| :--- | :--- | :--- | :---: |
| **Explicit Interactive Choice** | User requested 3 selectable options (`pizza`, `burger`, `fried chicken`) to choose from. | Telegram rendered 3 inline buttons; selection was recorded, buttons cleared, and agent resumed from checkpoint with a contextual follow-up reply. | **`Passed`** |
| **Normal List Request** | User requested an ordinary textual list. | Agent replied with normal formatted text and **no** inline buttons. | **`Passed`** |
| **Comparison Request** | User requested a comparison of choices. | Agent replied with normal formatted text and **no** inline buttons. | **`Passed`** |
| **Multi-Page Pagination (`>5` Options)** | User requested 7 selectable options. | Displayed 5 options on Page 1 with `Next ▶`, navigated cleanly to Page 2, and handled selection + resume. | **`Passed`** |

#### Security Locks & Unvalidated Boundaries
- **Preserved `v0.1` Safety Locks & Feature Flags**: `ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false`, `ORBI_MEMORY_TOOLS_ENABLED=false`, `ORBI_MEMORY_EXTRACTION_ENABLED=false`, `allow_sensitive_tool_execution=False`, and `allow_approval_interrupts=False` remain unchanged.
- **Sensitive-Action Approval Workflow (`APPROVAL`)**: Distinct from the closed conversational `CHOICE`/`CLARIFICATION` flow; remains locked and **not manually validated** (scheduled for M7 Stage 3).

---

## 5. Stage 2A — Memory Clarification Reconciliation, Async Delivery & Anti-Resurrection (`Closed`)

> **Status**: **`Closed`** (`2026-11-29`). Verified via focused Stage 2A integration tests (`6 passed, 0 failed`) and full `M0`–`M7` + verification regression (`201 passed, 4 skipped, 0 failed`). **Zero database migrations added.** Memory write tools (`memory.remember`, `memory.forget`) and sensitive/irreversible tool approvals remain locked.

### 5.1 Delivered Capabilities & Guardrails
1. **Configuration & Feature Flag Discipline** ([config.py](file:///f:/Projects/Orbi/src/orbi/config.py)):
   - Added dedicated `ORBI_MEMORY_CURATION_ENABLED=false` (requires `ORBI_MEMORY_TOOLS_ENABLED=true`; read-only `memory.search` remains independently configurable; write tools remain disabled throughout Stage 2A).
   - Added bounded async clarification controls: `ORBI_MEMORY_CLARIFICATION_TTL_SECONDS=86400` (`60..604800`) and `ORBI_MEMORY_CLARIFICATION_MAX_OPEN_PER_USER=1` (`1..5`).
2. **All Five Clarification Payload Contracts & Presentation Metadata** ([resolution.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/resolution.py)):
   - Normalized `_build_clarification_prompt_payload()` across `MEMORY_RESOLUTION`, `CONFIRM_SHARE`, `CONFIRM_DELETION`, `DISAMBIGUATE_DELETION`, and `DISAMBIGUATE_ENTITY` with valid `<=16`-char `option_id`s (`callbacks.py` 64-byte UTF-8 compliant), explicit `presentation_kind` (`CONFIRMATION`/`CHOICE`/`CLARIFICATION`), `title`, `style`, and `<=64`-char clamped button labels.
   - Fixed `DISAMBIGUATE_DELETION` (`target_memory_unit_ids` + legacy singular `memory_unit_id`) and `DISAMBIGUATE_ENTITY` (`entity_bindings` + legacy `mention_ref`/`entity_id`) reconciliation parsing.
3. **Standalone Interactions, Crash Recovery & Bounded Async Dispatch** ([manager.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/manager.py), [resolution.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/resolution.py), [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py)):
   - Added `open_standalone_clarification_interaction()` using `TaskManager.create_standalone_interaction()` (never suspends tasks) with non-clobbering `link_candidate_interaction()` and deterministic `memory-clarification:<candidate_id>` keys.
   - Added `dispatch_pending_clarification_prompts()` enforcing `max_open_per_user` (FIFO per user), recovering crash-unlinked interactions via `get_interaction_by_logical_key()` without duplicate prompts, and backfilling `interaction_id` on crash-window button taps.
   - Wired `reconcile_pending_clarification_decisions()` and `dispatch_pending_clarification_prompts()` as independent failure boundaries inside `OrbiRuntimeContainer.reconcile_memory_once()`.
4. **Tombstone Anti-Resurrection & Stale Candidate Cleanup** ([models.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/models.py), [store.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/store.py), [resolution.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/resolution.py), [extraction_worker.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/extraction_worker.py)):
   - Added non-plaintext case/punctuation-insensitive `canonical_content_hashes` in `deletion_dependency_manifest` alongside preserved tombstone `content_hash` on `orbi_memory.memory_units`.
   - Automatic `USER_INFERRED` extraction (both in `MemoryExtractionWorker` and `MemoryResolutionEngine.resolve_candidate`) deterministically returns `ResolutionOutcome.SUPPRESSED_TOMBSTONED` with redacted audit `memory.extraction.suppressed_tombstoned` (zero plaintext).
   - Completing deletion atomically discards stale `PENDING_CLARIFICATION` candidates referencing deleted `memory_unit_id`s or matching deleted hashes (`TARGET_MEMORY_DELETED`) and cancels linked still-`PENDING` standalone `MOD-03` interactions.
   - Explicit `USER_EXPLICIT` re-remember creates a fresh `MemoryUnit` with new provenance without reactivating or mutating the tombstone.
5. **Durable Deletion Truth Guardrail & Honest Async Failure Feedback** ([manager.py](file:///f:/Projects/Orbi/src/orbi/modules/mod03_tasks/manager.py), [service.py](file:///f:/Projects/Orbi/src/orbi/modules/mod18_delivery/service.py), [resolution.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/resolution.py)):
   - Deletion candidates are marked `USER_CONFIRMED_DELETION` only after `MOD-10` confirms `DeletionState.COMPLETED` and `_verify_zero_retrievability()`.
   - When an accepted button tap fails reconciliation (OpenFGA denial/revocation, stale/invalid candidate, deletion verification failure, or exhausted retries), `MOD-10` enqueues an idempotent `ASYNC_NOTICE` via `TaskManager.enqueue_async_user_notice()` delivered reliably through `MOD-18` `DeliveryService`.

### 5.2 Stage 2A Verification Results & Known Limitations
- **Focused Stage 2A suite** ([test_m7_stage2a_memory_clarification_and_reconciliation.py](file:///f:/Projects/Orbi/tests/m7/test_m7_stage2a_memory_clarification_and_reconciliation.py)): **`6 passed, 0 failed`** (`25.75s`).
- **Full `M0`–`M7` + verification regression**: **`201 passed, 4 skipped, 0 failed`** (`310.75s`; the 4 skips are pre-existing opt-in live external API credential smoke tests).
- **Remaining limitations / deferred to Stage 2B**:
  - Automatic anti-resurrection uses deterministic exact and canonical token-normalized SHA-256 hashes (no plaintext stored); semantically paraphrased automatic re-extraction with substantially different wording is not suppressed by hash matching alone.
  - Explicit user memory curation tools (`memory.remember`, `memory.forget`) and live Telegram manual validation of curation UX are intentionally deferred to **Stage 2B**.

---

## 6. Stage 2B — Memory Curation & Explicit User Memory Controls (`Automated Verified — Pending Review`)

> **Status**: **`Implemented — Automated Verified (Pending Review)`** (`2026-11-29`). Verified via focused Stage 2B E2E tests (`4 passed, 0 failed`), M6.2/M6.3 compatibility verification (`14 passed`), and full `M0`–`M7` + verification regression (`205 passed, 4 skipped, 0 failed`). **Zero database migrations added.** `ORBI_MEMORY_CURATION_ENABLED=false` by default (not enabled in live `.env`); sensitive/irreversible tool approvals remain hard-locked (`ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=false`); DAG planning remains unimplemented and deferred.

### 6.1 Delivered Capabilities & Hardening
1. **Immutable Hardened `memory.remember@1.1.0` & Curation Registration** ([memory.py](file:///f:/Projects/Orbi/src/orbi/tools/memory.py), [__init__.py](file:///f:/Projects/Orbi/src/orbi/tools/__init__.py)):
   - Published immutable `memory.remember@1.1.0` (`LOW_RISK_WRITE`) removing all LLM-controllable privilege fields (`trust_tier`, `explicit_user_confirmation`, `source_provenance`, `custom_reader_user_ids`, `confidence`) while preserving legacy `1.0.0` (`register_memory_tools`) intact for M6.2/M6.3 compatibility.
   - Enforced **Option 2B-1** in `register_memory_curation_tools()`: novel, non-conflicting, ordinary private facts commit immediately as `TrustTier.USER_INFERRED` + `VisibilityScope.PRIVATE_USER` + `allow_auto_supersede=False` + task-derived provenance (`tool:memory.remember:task:<task_id>`). Conflicts, corrections, refinements, supersessions, sharing (`CONFIRM_SHARE`), deletions, Tier-B sensitive personal info, and tombstoned re-remembering all route to Stage 2A non-suspending standalone confirmation interactions (`open_standalone_clarification_interaction`); only `MOD-10` elevates to `TrustTier.USER_EXPLICIT` upon verified button confirmation.
   - **Sensitivity enforcement**: Tier-A secrets are hard-rejected synchronously (`MEMORY_SECRET_BLOCKED`, redacted `memory.remember.tier_a_secret_blocked` audit with zero plaintext, zero DB/quarantine write); Tier-B sensitive personal data requires standalone confirmation (`TIER_B_SENSITIVE_CONFIRMATION_REQUIRED`) and persists strictly as `is_sensitive=True` + `PRIVATE_USER` (never auto-shared).
   - **Hybrid retrieval forget fallback**: `memory.forget@1.0.0` curation adapter passes `HybridMemoryRetriever` into `initiate_forget_confirmation()` and opens non-suspending Stage 2A standalone confirmation/disambiguation interactions (tasks complete cleanly as `TaskStatus.COMPLETED`, never stuck in `SUSPENDING_FOR_USER`).
2. **MOD-10 Confirmation Payloads & M6.5 Meta-Turn Filtering** ([resolution.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/resolution.py), [extraction.py](file:///f:/Projects/Orbi/src/orbi/modules/mod10_memory/extraction.py)):
   - Added `quarantine_confirmation_candidate()` and conflict-free `COMMIT_CREATE` (`confirm_save` / `cancel`) standalone confirmation prompts for Tier-B sensitive saves and tombstoned memory re-remembering (`Confirm Saving Sensitive Memory` / `Confirm Re-Saving Deleted Memory`).
   - Added optional `HybridMemoryRetriever` fallback in `initiate_forget_confirmation()`.
   - Expanded M6.5 Tier-1 deterministic skip filter (`evaluate_tier1_skip_filter`) to skip explicit forget phrasings (`EXPLICIT_FORGET_INTENT`) and memory-inspection meta-turns (`MEMORY_INSPECTION_META_TURN`) so deletion/inspection conversations never trigger automatic re-extraction.
3. **Feature-Gated Runtime, Prompts, Bootstrap, Ingress & Container Wiring** ([prompts.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/prompts.py), [graph.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/graph.py), [runtime.py](file:///f:/Projects/Orbi/src/orbi/modules/mod04_runtime/runtime.py), [bindings.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/bindings.py), [ingress.py](file:///f:/Projects/Orbi/src/orbi/modules/mod01_telegram/ingress.py), [container.py](file:///f:/Projects/Orbi/src/orbi/app/container.py)):
   - Gated `memory.remember` / `memory.forget` registration, `configured_tool_ids`, OpenFGA provisioning (`provision_user_memory_curation_access`), ingress per-user `tool_target_resources` binding, `MOD-04` `_DEFERRED_RUNTIME_MEMORY_WRITE_TOOLS` bypass, and curation prompt guidance strictly behind `ORBI_MEMORY_TOOLS_ENABLED=true` AND `ORBI_MEMORY_CURATION_ENABLED=true`.
   - Preserved byte-for-byte M6.4 prompt invariance when `ORBI_MEMORY_CURATION_ENABLED=false`.

### 6.2 Stage 2B Verification Results
- **Focused Stage 2B E2E suite** ([test_m7_stage2b_memory_curation_e2e.py](file:///f:/Projects/Orbi/tests/m7/test_m7_stage2b_memory_curation_e2e.py)): **`4 passed, 0 failed`** (`35.99s`) — covering flag off/on + M6.4 prompt invariance, novel explicit remember, LLM forgery rejection, sharing confirmation, Tier-A rejection, Tier-B standalone confirmation + private persistence, conflict/correction with bitemporal history, single/multi forget confirmation + deletion verification, tombstoned re-remember preserving tombstones, cross-user isolation, and M6.5 meta-turn skip filtering.
- **Stage 2B + M6.2/M6.3 compatibility verification**: **`14 passed, 0 failed`** (`57.16s`).
- **Full `M0`–`M7` + verification regression**: **`205 passed, 4 skipped, 0 failed`** (`369.38s`; the 4 skips are pre-existing opt-in live external credential smoke tests).
- **Pending**: User review & optional opt-in live Telegram manual validation (flag intentionally left `False` in `.env`).

---

## 7. Planned Decisions Locked for Upcoming Stages (Not Yet Implemented)

- **`OQ-08` Approval & Interaction TTL Defaults (Stage 3)**: `SENSITIVE_WRITE = 15m`, `IRREVERSIBLE = 5m`, in-turn clarification `= 15m` *(implemented in §4)*, async memory clarification `= 24h` *(implemented in §5)*.
- **Planning Architecture Status**: `MOD-04` remains a linear, single-turn reactive LangGraph state machine with bounded local V1.2 verification recovery. Persistent DAG planning, dynamic DAG revisions, dependency tracking, selective invalidation, and DAG-based parallel execution are **not implemented** and remain deferred beyond M7 Stage 2.
