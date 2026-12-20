"""M7 Stage 1 tests: Interactive Telegram UI, opaque callbacks, MOD-03/MOD-18 contracts, and HTML formatting."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest
from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import SendMessage
from aiogram.types import InlineKeyboardMarkup, Update
from fastapi.testclient import TestClient

from orbi.app.container import OrbiRuntimeContainer
from orbi.app.main import create_app
from orbi.config import OrbiSettings
from orbi.db.pool import DatabasePools
from orbi.modules.mod01_telegram import (
    TELEGRAM_CALLBACK_MAX_BYTES,
    TELEGRAM_MAX_MESSAGE_LENGTH,
    AiogramTelegramSender,
    CallbackActionKind,
    ChannelBindingRepository,
    IngressOutcome,
    TelegramIngressService,
    bootstrap_initial_owner,
    build_aiogram_dispatcher,
    build_inline_keyboard,
    decode_callback_data,
    encode_option_callback,
    encode_page_callback,
    format_telegram_messages,
    markdown_to_telegram_html,
    utf16_len,
    validate_telegram_html,
)
from orbi.modules.mod03_tasks import (
    InteractionStatus,
    InteractionType,
    OutboxEventType,
    PostgresTaskStateStore,
    PresentationKind,
    TaskManager,
    TaskStatus,
)
from orbi.modules.mod04_runtime import (
    AgentRuntime,
    OrbiPostgresCheckpointer,
    StubModelAdapter,
)
from orbi.modules.mod06_agent_registry import AgentRegistry
from orbi.modules.mod07_tool_registry import ToolRegistry
from orbi.modules.mod08_gateway import ToolExecutionGateway
from orbi.modules.mod09_authz import (
    AuthorizationService,
    OpenFGAClient,
    ToolDiscoveryService,
    TupleKey,
    format_ref,
)
from orbi.modules.mod15_audit import AuditService, sanitize_user_message
from orbi.modules.mod18_delivery import (
    ContentFormat,
    DeliveryService,
    DeliveryStatus,
    InteractionPresentation,
)


def _settings(**overrides: Any) -> OrbiSettings:
    defaults: dict[str, Any] = {
        "model_provider": "stub",
        "model_name": "stub-v1",
        "telegram_enabled": False,
        "enable_background_workers": False,
        "telegram_owner_user_id": None,
        "memory_tools_enabled": False,
        "memory_extraction_enabled": False,
        "allow_sensitive_tool_approvals": False,
    }
    defaults.update(overrides)
    return OrbiSettings(_env_file=None, **defaults)


class _RecordingTelegramSender:
    """In-memory Telegram sender recording formatted sends, edits, and callback acknowledgements."""

    def __init__(self, *, fail_edit: bool = False) -> None:
        self.sent: list[dict[str, Any]] = []
        self.edits: list[dict[str, Any]] = []
        self.callback_acks: list[dict[str, Any]] = []
        self._fail_edit = fail_edit
        self._next_msg_id = 5000

    @property
    def channel_name(self) -> str:
        return "telegram"

    def send_message(
        self,
        *,
        chat_id: str,
        text: str,
        reply_to_message_id: int | None = None,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> str:
        self._next_msg_id += 1
        chunks = format_telegram_messages(text, content_format=content_format)
        markup = build_inline_keyboard(presentation)
        self.sent.append(
            {
                "message_id": str(self._next_msg_id),
                "chat_id": chat_id,
                "raw_text": text,
                "chunks": chunks,
                "reply_to_message_id": reply_to_message_id,
                "presentation": presentation,
                "reply_markup": markup,
                "content_format": content_format,
            }
        )
        return str(self._next_msg_id)

    def edit_message(
        self,
        *,
        chat_id: str,
        message_id: int,
        text: str,
        presentation: InteractionPresentation | None = None,
        content_format: ContentFormat = ContentFormat.MARKDOWN,
    ) -> bool:
        if self._fail_edit:
            raise RuntimeError("Simulated Telegram edit failure")
        chunks = format_telegram_messages(text, content_format=content_format)
        markup = build_inline_keyboard(presentation)
        self.edits.append(
            {
                "chat_id": chat_id,
                "message_id": message_id,
                "raw_text": text,
                "chunks": chunks,
                "presentation": presentation,
                "reply_markup": markup,
            }
        )
        return True

    def answer_callback(
        self,
        *,
        callback_query_id: str,
        text: str | None = None,
        show_alert: bool = False,
    ) -> bool:
        self.callback_acks.append(
            {
                "callback_query_id": callback_query_id,
                "text": text,
                "show_alert": show_alert,
            }
        )
        return True


def _stub_adapter() -> StubModelAdapter:
    return StubModelAdapter()


def _callback_update(
    *,
    update_id: int,
    callback_query_id: str,
    user_id: int,
    chat_id: int,
    message_id: int,
    data: str,
    chat_type: str = "private",
    is_bot: bool = False,
) -> Update:
    return Update.model_validate(
        {
            "update_id": update_id,
            "callback_query": {
                "id": callback_query_id,
                "from": {
                    "id": user_id,
                    "is_bot": is_bot,
                    "first_name": "Tester",
                },
                "chat_instance": f"ci-{chat_id}",
                "data": data,
                "message": {
                    "message_id": message_id,
                    "date": 1732400000,
                    "chat": {"id": chat_id, "type": chat_type},
                    "text": "Prompt message",
                },
            },
        }
    )


def _seed_user_and_binding(
    pools: DatabasePools,
    binding_repo: ChannelBindingRepository,
    authz_service: AuthorizationService,
    *,
    tenant_id: UUID | None = None,
    external_user_id: str,
    external_chat_id: str,
    display_name: str,
) -> tuple[UUID, UUID]:
    tid = tenant_id or uuid4()
    uid = uuid4()
    with pools.app_connection() as conn:
        if tenant_id is None:
            conn.execute(
                """
                INSERT INTO orbi_app.tenants (tenant_id, slug, display_name, tenant_kind)
                VALUES (%s, %s, %s, 'PERSONAL')
                """,
                (tid, f"tenant-{tid.hex[:10]}", f"Tenant {tid.hex[:8]}"),
            )
        conn.execute(
            """
            INSERT INTO orbi_app.users (user_id, handle, display_name, status)
            VALUES (%s, %s, %s, 'ACTIVE')
            """,
            (uid, f"{display_name.lower()}-{uid.hex[:8]}", display_name),
        )
        conn.execute(
            """
            INSERT INTO orbi_app.tenant_memberships (tenant_id, user_id, role)
            VALUES (%s, %s, 'OWNER')
            """,
            (tid, uid),
        )
    authz_service.register_entity_tuples(
        writes=[
            TupleKey(
                user=format_ref("user", str(uid)),
                relation="member",
                object=format_ref("tenant", str(tid)),
            )
        ],
        actor="test:stage1",
    )
    binding_repo.upsert_binding(
        tenant_id=tid,
        user_id=uid,
        channel="telegram",
        external_user_id=external_user_id,
        external_chat_id=external_chat_id,
    )
    return tid, uid


# =============================================================================
# 1. Pure Unit Tests — Telegram HTML Formatter (Reusable & Separate from Callbacks)
# =============================================================================


def test_m7_stage1_telegram_formatter_markdown_features_and_nesting() -> None:
    """Verify bold, italic, underline, strike, headings, lists, code, links, Unicode, and nesting."""
    source = "\n".join(
        [
            "### **Note Details:**",
            "",
            "Here is **bold with *italic* and `inline <tag> & **raw**` and ~~strike~~** plus __underlined__ and <u>html_u</u> and ++plus_u++.",
            "",
            "Keep snake_case_var and my__dunder__name intact, and 2 * 3 * 4 math literal.",
            "",
            "- First **item** with [Docs (v2)](https://example.com/path_(v2)?a=1&b=2)",
            "  - Nested _sub-item_ with café 🚀 日本語",
            "1. Step one with `x < y && y > z`",
            "2. Step two with unsafe [click](javascript:alert(1))",
            "",
            "> Quoted **note** with <script>bad</script>",
            "",
            "```python",
            "def greet(name: str) -> str:",
            '    return f"Hello **literal** <{name}> & friends"',
            "```",
            "",
            "",
            "",
            "Final paragraph after extra blank lines.",
        ]
    )

    rendered = markdown_to_telegram_html(source)
    assert validate_telegram_html(rendered)

    # No literal Markdown bold syntax leaked for heading or bold text.
    assert "**Note Details:**" not in rendered
    assert "<b>Note Details:</b>" in rendered

    # Nested formatting & underline/strikethrough; non-standard ++...++ is preserved literally.
    assert "<b>bold with <i>italic</i> and <code>inline &lt;tag&gt; &amp; **raw**</code> and <s>strike</s></b>" in rendered
    assert "<u>underlined</u>" in rendered
    assert "<u>html_u</u>" in rendered
    assert "++plus_u++" in rendered and "<u>plus_u</u>" not in rendered

    # Identifiers & math expressions are NOT corrupted.
    assert "snake_case_var" in rendered
    assert "my__dunder__name" in rendered
    assert "2 * 3 * 4" in rendered

    # Lists, hyperlinks, Unicode, and unsafe URL rejection.
    assert '• First <b>item</b> with <a href="https://example.com/path_(v2)?a=1&amp;b=2">Docs (v2)</a>' in rendered
    assert "  ◦ Nested <i>sub-item</i> with café 🚀 日本語" in rendered
    assert "1. Step one with <code>x &lt; y &amp;&amp; y &gt; z</code>" in rendered
    assert "javascript:" in rendered and '<a href="javascript:' not in rendered

    # Escaped raw HTML inside blockquote and fenced code block.
    assert "<blockquote>Quoted <b>note</b> with &lt;script&gt;bad&lt;/script&gt;</blockquote>" in rendered
    assert (
        '<pre><code class="language-python">def greet(name: str) -&gt; str:\n'
        '    return f"Hello **literal** &lt;{name}&gt; &amp; friends"</code></pre>'
    ) in rendered

    # Paragraph spacing normalized (no 3+ blank lines).
    assert "\n\n\n" not in rendered
    assert rendered.endswith("\n\nFinal paragraph after extra blank lines.")


def test_m7_stage1_telegram_formatter_malformed_and_long_code_splitting() -> None:
    """Malformed input degrades gracefully; long fenced code blocks split without breaking HTML."""
    # Malformed / unclosed Markdown never crashes and produces valid Telegram HTML or plain text.
    malformed_samples = [
        "**unclosed bold with <raw & > chars",
        "Unclosed link [broken](https://example.com/no-close",
        "```python\nunclosed_code = '<tag>' & '**not bold**'",
        "Mismatched <b><i>overlap</b></i> and <script>alert(1)</script>",
        "Plain message with zero markdown formatting.",
    ]
    for sample in malformed_samples:
        chunks = format_telegram_messages(sample)
        assert chunks
        for chunk in chunks:
            assert utf16_len(chunk.text) <= TELEGRAM_MAX_MESSAGE_LENGTH
            if chunk.parse_mode == "HTML":
                assert validate_telegram_html(chunk.text)

    # Plain-text mode leaves text untouched without parse_mode.
    plain_chunks = format_telegram_messages("**Keep literal** <tag>", content_format=ContentFormat.PLAIN_TEXT)
    assert len(plain_chunks) == 1
    assert plain_chunks[0].parse_mode is None
    assert plain_chunks[0].text == "**Keep literal** <tag>"

    # Long fenced code block (> 5500 chars) splits safely with closed/reopened <pre><code> tags.
    long_code = "```python\n" + "\n".join(
        f"line_{i:04d} = 'value < {i} & rocket 🚀'" for i in range(180)
    ) + "\n```"
    chunks = format_telegram_messages(long_code, max_length=1500)
    assert len(chunks) >= 3
    for chunk in chunks:
        assert chunk.parse_mode == "HTML"
        assert utf16_len(chunk.text) <= 1500
        assert validate_telegram_html(chunk.text)
        assert chunk.text.startswith('<pre><code class="language-python">')
        assert chunk.text.endswith("</code></pre>")


def test_m7_stage1_aiogram_sender_html_rendering_fallback_and_safe_edits() -> None:
    """AiogramTelegramSender sends HTML, falls back to plain text on entity error, and edits safely."""

    class _FakeBot:
        def __init__(self, *, fail_first_html_parse: bool = False, edit_error: str | None = None) -> None:
            self.send_calls: list[dict[str, Any]] = []
            self.edit_calls: list[dict[str, Any]] = []
            self.ack_calls: list[dict[str, Any]] = []
            self._fail_first_html_parse = fail_first_html_parse
            self._edit_error = edit_error
            self._msg_seq = 100

        async def send_message(self, **kwargs: Any) -> Any:
            self.send_calls.append(dict(kwargs))
            if self._fail_first_html_parse and kwargs.get("parse_mode") == "HTML":
                self._fail_first_html_parse = False
                raise TelegramBadRequest(
                    method=SendMessage(chat_id=kwargs["chat_id"], text=kwargs["text"]),
                    message="Telegram server says - Bad Request: can't parse entities: unsupported start tag",
                )
            self._msg_seq += 1
            return SimpleNamespace(message_id=self._msg_seq)

        async def edit_message_text(self, **kwargs: Any) -> Any:
            self.edit_calls.append(dict(kwargs))
            if self._edit_error:
                raise TelegramBadRequest(
                    method=SendMessage(chat_id=kwargs["chat_id"], text=kwargs["text"]),
                    message=self._edit_error,
                )
            return SimpleNamespace(message_id=kwargs["message_id"])

        async def answer_callback_query(self, **kwargs: Any) -> bool:
            self.ack_calls.append(dict(kwargs))
            if kwargs.get("callback_query_id") == "expired-cb":
                raise TelegramBadRequest(
                    method=SendMessage(chat_id=1, text="x"),
                    message="Bad Request: query is too old and response timeout expired",
                )
            return True

    # 1. Normal Markdown renders as Telegram HTML (never literal **Note Details:**).
    bot = _FakeBot()
    sender = AiogramTelegramSender(bot)  # type: ignore[arg-type]
    msg_id = sender.send_message(chat_id="12345", text="**Note Details:**\n- Milk")
    assert msg_id == "101"
    assert len(bot.send_calls) == 1
    assert bot.send_calls[0]["parse_mode"] == "HTML"
    assert "<b>Note Details:</b>" in bot.send_calls[0]["text"]
    assert "**Note Details:**" not in bot.send_calls[0]["text"]

    # 2. Entity parse error triggers deterministic plain-text fallback without raising.
    fallback_bot = _FakeBot(fail_first_html_parse=True)
    fallback_sender = AiogramTelegramSender(fallback_bot)  # type: ignore[arg-type]
    fb_id = fallback_sender.send_message(chat_id="12345", text="**Hello** world")
    assert fb_id == "101"
    assert len(fallback_bot.send_calls) == 2
    assert fallback_bot.send_calls[0]["parse_mode"] == "HTML"
    assert "parse_mode" not in fallback_bot.send_calls[1]
    assert fallback_bot.send_calls[1]["text"] == "**Hello** world"

    # 3. Benign edit error ("message is not modified") and expired callback ack are swallowed cleanly.
    benign_bot = _FakeBot(edit_error="Bad Request: message is not modified")
    benign_sender = AiogramTelegramSender(benign_bot)  # type: ignore[arg-type]
    assert benign_sender.edit_message(chat_id="12345", message_id=101, text="**Done**") is False
    assert benign_sender.answer_callback(callback_query_id="expired-cb", text="OK") is False
    assert benign_sender.answer_callback(callback_query_id="fresh-cb", text="Recorded.") is True


# =============================================================================
# 2. Pure Unit Tests — Stateless Compact Opaque Callback Codec (<= 64 UTF-8 Bytes)
# =============================================================================


def test_m7_stage1_opaque_callback_codec_and_64_byte_utf8_limit() -> None:
    """Verify compact opaque encoding, 64-byte UTF-8 enforcement, and fail-closed decoding."""
    iid = uuid4()
    opt_cb = encode_option_callback(interaction_id=iid, interaction_version=3, option_id="opt_12")
    assert len(opt_cb.encode("utf-8")) <= TELEGRAM_CALLBACK_MAX_BYTES
    assert str(iid) not in opt_cb  # compact base64url, not verbose UUID

    parsed_opt = decode_callback_data(opt_cb)
    assert parsed_opt is not None
    assert parsed_opt.kind == CallbackActionKind.OPTION
    assert parsed_opt.interaction_id == iid
    assert parsed_opt.expected_version == 3
    assert parsed_opt.option_id == "opt_12"
    assert parsed_opt.page is None

    page_cb = encode_page_callback(interaction_id=iid, interaction_version=7, page=2)
    assert len(page_cb.encode("utf-8")) <= TELEGRAM_CALLBACK_MAX_BYTES
    parsed_page = decode_callback_data(page_cb)
    assert parsed_page is not None
    assert parsed_page.kind == CallbackActionKind.PAGE
    assert parsed_page.interaction_id == iid
    assert parsed_page.expected_version == 7
    assert parsed_page.page == 2
    assert parsed_page.option_id is None

    # Reject invalid / oversized / multi-byte > 64 UTF-8 byte payloads fail-closed.
    for bad in (
        None,
        "",
        "x" * 65,
        "🚀" * 17,  # 68 UTF-8 bytes despite only 17 chars
        "z:AAAAAAAAAAAAAAAAAAAAAA:1:o0",
        "i:not-valid-b64:1:o0",
        "i:AAAAAAAAAAAAAAAAAAAAAA:0:o0",
        "i:AAAAAAAAAAAAAAAAAAAAAA:-1:o0",
        "i:AAAAAAAAAAAAAAAAAAAAAA:1:bad option!",
        "p:AAAAAAAAAAAAAAAAAAAAAA:1:-1",
        "i:AAAAAAAAAAAAAAAAAAAAAA:1:o0:extra",
    ):
        assert decode_callback_data(bad) is None

    with pytest.raises(ValueError):
        encode_option_callback(interaction_id=iid, interaction_version=1, option_id="toolongoptionid12345")
    with pytest.raises(ValueError):
        encode_option_callback(interaction_id=iid, interaction_version=0, option_id="o0")
    with pytest.raises(ValueError):
        encode_page_callback(interaction_id=iid, interaction_version=1, page=-1)


# =============================================================================
# 3. End-to-End Stage 1 Integration Tests (Real PG + Real OpenFGA + FastAPI/Dispatcher)
# =============================================================================


def test_m7_stage1_interactive_telegram_e2e_presentation_pagination_and_security() -> None:
    """Verify MOD-03/MOD-18/MOD-01 interactive flows, pagination, authz isolation, replay, and locks."""
    settings = _settings()
    pools = DatabasePools(settings)
    pools.open(wait=True, timeout=15.0)
    created_tenant_ids: list[UUID] = []
    try:
        # Clear any pre-existing pending outbox rows left by aborted dev runs before test isolation.
        with pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSED', processed_at = now(), updated_at = now()
                WHERE status IN ('PENDING', 'PROCESSING')
                """
            )
        # Verify migration 0011 schema objects are present.
        with pools.app_connection() as conn:
            cols = conn.execute(
                """
                SELECT table_name, column_name
                FROM information_schema.columns
                WHERE table_schema = 'orbi_app'
                  AND table_name IN ('delivery_receipts', 'channel_ingress_events')
                  AND column_name = 'interaction_id'
                """
            ).fetchall()
            assert {(r["table_name"], r["column_name"]) for r in cols} == {
                ("delivery_receipts", "interaction_id"),
                ("channel_ingress_events", "interaction_id"),
            }

        audit_service = AuditService(pools)
        fga_client = OpenFGAClient(settings.openfga_api_url, timeout_seconds=10.0)
        authz_service = AuthorizationService(
            pools,
            fga_client,
            store_name=f"orbi-m7s1-{uuid4().hex[:8]}",
            audit_service=audit_service,
        )
        authz_service.bootstrap(actor="test:m7s1")

        tool_registry = ToolRegistry(pools, audit_service=audit_service)
        agent_registry = AgentRegistry(pools, audit_service=audit_service)
        binding_repo = ChannelBindingRepository(pools)
        task_manager = TaskManager(
            pools,
            authz_service=authz_service,
            audit_service=audit_service,
            approval_hmac_secret=settings.approval_hmac_secret.get_secret_value(),
        )
        sender = _RecordingTelegramSender()
        delivery_service = DeliveryService(
            pools,
            task_manager=task_manager,
            audit_service=audit_service,
        )
        delivery_service.register_sender(sender)

        # Seed Alice (Tenant A), Bob (same Tenant A — household member), and Charlie (Tenant B).
        alice_tg = 701000 + int(uuid4().int % 100000)
        bob_tg = alice_tg + 1
        charlie_tg = alice_tg + 2
        unbound_tg = alice_tg + 3

        tenant_a, alice_uid = _seed_user_and_binding(
            pools,
            binding_repo,
            authz_service,
            external_user_id=str(alice_tg),
            external_chat_id=str(alice_tg),
            display_name="Alice",
        )
        created_tenant_ids.append(tenant_a)
        _, bob_uid = _seed_user_and_binding(
            pools,
            binding_repo,
            authz_service,
            tenant_id=tenant_a,
            external_user_id=str(bob_tg),
            external_chat_id=str(bob_tg),
            display_name="Bob",
        )
        tenant_b, charlie_uid = _seed_user_and_binding(
            pools,
            binding_repo,
            authz_service,
            external_user_id=str(charlie_tg),
            external_chat_id=str(charlie_tg),
            display_name="Charlie",
        )
        created_tenant_ids.append(tenant_b)
        assert bob_uid != alice_uid and tenant_b != tenant_a and charlie_uid != alice_uid

        ingress = TelegramIngressService(
            pools,
            binding_repo=binding_repo,
            authz_service=authz_service,
            task_manager=task_manager,
            audit_service=audit_service,
            default_agent_id=settings.default_agent_id,
            instance_id=settings.instance_id,
            delivery_service=delivery_service,
            channel_sender=sender,
        )

        # Create a COMPLETED task for Alice to anchor standalone async interactions.
        task = task_manager.create_task(
            tenant_id=tenant_a,
            owner_user_id=alice_uid,
            agent_id=settings.default_agent_id,
            title="Completed turn",
            input_payload={
                "goal": "Remember Priya moved jobs",
                "reply_channel": "telegram",
                "reply_chat_id": str(alice_tg),
                "reply_to_message_id": 42,
            },
        )
        claimed = task_manager.claim_next_task(worker_id="w-stage1")
        assert claimed is not None
        completed_task = task_manager.complete_task_turn(
            task_id=task.task_id,
            worker_id="w-stage1",
            claim_epoch=claimed.claim_epoch,
            result_payload={"final_answer": "**Saved!**"},
        )
        assert completed_task.status == TaskStatus.COMPLETED
        # Drain TASK_COMPLETED delivery and confirm Markdown renders as HTML.
        completed_receipt = delivery_service.deliver_next_pending(worker_id="deliv-s1")
        assert completed_receipt is not None and completed_receipt.status == DeliveryStatus.SENT
        assert sender.sent[-1]["chunks"][0].parse_mode == "HTML"
        assert "<b>Saved!</b>" in sender.sent[-1]["chunks"][0].text
        assert "**Saved!**" not in sender.sent[-1]["chunks"][0].text

        # --- A. Standalone PAGINATION interaction on COMPLETED task (7 options, page_size=3) ---
        pag_res = task_manager.create_standalone_interaction(
            task_id=completed_task.task_id,
            logical_interaction_key="stage1-paginated-choice",
            interaction_type=InteractionType.CLARIFICATION,
            prompt_payload={
                "title": "Choose Target",
                "presentation_kind": PresentationKind.PAGINATION.value,
                "prompt": "Select the **matching** option below:",
                "page_size": 3,
                "options": [
                    {"option_id": f"opt{i}", "label": f"Option {i}", "action": f"ACT_{i}"}
                    for i in range(7)
                ],
            },
            expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )
        assert pag_res.deduplicated is False
        assert pag_res.interaction.status == InteractionStatus.PENDING
        # Parent completed task was NOT modified or re-suspended.
        reloaded_completed = task_manager.require_task(completed_task.task_id)
        assert reloaded_completed.status == TaskStatus.COMPLETED
        assert reloaded_completed.task_version == completed_task.task_version

        # Deliver DELIVER_INTERACTION_PROMPT via MOD-18.
        prompt_receipt = delivery_service.deliver_next_pending(worker_id="deliv-s1")
        assert prompt_receipt is not None
        assert prompt_receipt.status == DeliveryStatus.SENT
        assert prompt_receipt.interaction_id == pag_res.interaction.interaction_id
        sent_entry = sender.sent[-1]
        markup: InlineKeyboardMarkup = sent_entry["reply_markup"]
        assert isinstance(markup, InlineKeyboardMarkup)
        # Page 1 has 3 option buttons + 1 Next nav row.
        assert len(markup.inline_keyboard) == 4
        assert markup.inline_keyboard[3][0].text == "Next ▶"
        next_cb_data = markup.inline_keyboard[3][0].callback_data
        assert next_cb_data is not None and len(next_cb_data.encode("utf-8")) <= 64
        # No sensitive option payloads leaked in callback_data.
        assert "ACT_" not in next_cb_data
        delivered_msg_id = int(sent_entry["message_id"])

        # 1. Unauthorized household member (Bob) tries pagination & option tap -> 403, ZERO mutation!
        upd_seq = 100_000_000 + int(uuid4().int % 800_000_000)
        bob_page = ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-bob-page",
                user_id=bob_tg,
                chat_id=bob_tg,
                message_id=delivered_msg_id,
                data=next_cb_data,
            )
        )
        assert bob_page.outcome == IngressOutcome.REJECTED_UNAUTHORIZED
        assert sender.callback_acks[-1]["text"] == "Not authorized."
        assert len(sender.edits) == 0

        opt0_cb = markup.inline_keyboard[0][0].callback_data
        assert opt0_cb is not None
        upd_seq += 1
        bob_opt = ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-bob-opt",
                user_id=bob_tg,
                chat_id=bob_tg,
                message_id=delivered_msg_id,
                data=opt0_cb,
            )
        )
        assert bob_opt.outcome == IngressOutcome.REJECTED_UNAUTHORIZED
        assert len(sender.edits) == 0

        # 2. Cross-tenant user (Charlie) tries option tap -> REJECTED_UNAUTHORIZED, ZERO mutation!
        upd_seq += 1
        charlie_opt = ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-charlie-opt",
                user_id=charlie_tg,
                chat_id=charlie_tg,
                message_id=delivered_msg_id,
                data=opt0_cb,
            )
        )
        assert charlie_opt.outcome == IngressOutcome.REJECTED_UNAUTHORIZED

        # 3. Unbound user & group chat & malformed payload & tampered unknown option & stale version.
        upd_seq += 1
        assert ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-unbound",
                user_id=unbound_tg,
                chat_id=unbound_tg,
                message_id=delivered_msg_id,
                data=opt0_cb,
            )
        ).outcome == IngressOutcome.REJECTED_UNBOUND

        upd_seq += 1
        assert ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-group",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data=opt0_cb,
                chat_type="group",
            )
        ).outcome == IngressOutcome.REJECTED_CHAT_SCOPE

        upd_seq += 1
        assert ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-bad",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data="forged:payload:not:valid:64bytes" * 3,
            )
        ).outcome == IngressOutcome.REJECTED_INVALID_PAYLOAD

        upd_seq += 1
        tampered_opt = encode_option_callback(
            interaction_id=pag_res.interaction.interaction_id,
            interaction_version=1,
            option_id="nonexistent",
        )
        assert ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-tamper-opt",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data=tampered_opt,
            )
        ).outcome == IngressOutcome.REJECTED_INVALID_PAYLOAD

        upd_seq += 1
        stale_ver_cb = encode_option_callback(
            interaction_id=pag_res.interaction.interaction_id,
            interaction_version=99,
            option_id="opt0",
        )
        assert ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-stale-ver",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data=stale_ver_cb,
            )
        ).outcome == IngressOutcome.REJECTED_INVALID_PAYLOAD

        # Pending interaction is STILL untouched at version 1!
        still_pending = task_manager.get_interaction(pag_res.interaction.interaction_id)
        assert still_pending is not None
        assert still_pending.status == InteractionStatus.PENDING
        assert still_pending.interaction_version == 1

        # 4. Authorized Alice taps Next ▶ -> edits message to Page 2 with Prev & Next, no status mutation!
        upd_seq += 1
        alice_page2 = ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-alice-p2",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data=next_cb_data,
            )
        )
        assert alice_page2.outcome == IngressOutcome.ACCEPTED
        assert sender.callback_acks[-1]["text"] == "Page 2 of 3"
        assert len(sender.edits) == 1
        p2_markup: InlineKeyboardMarkup = sender.edits[-1]["reply_markup"]
        assert len(p2_markup.inline_keyboard) == 4  # opt3, opt4, opt5 + [Prev, Next]
        assert [b.text for b in p2_markup.inline_keyboard[3]] == ["◀ Prev", "Next ▶"]
        assert task_manager.get_interaction(pag_res.interaction.interaction_id).status == InteractionStatus.PENDING  # type: ignore[union-attr]

        # 5. Alice selects Option 4 on Page 2 via aiogram Dispatcher (polling path)!
        dispatcher = build_aiogram_dispatcher(ingress)
        opt4_cb = p2_markup.inline_keyboard[1][0].callback_data
        assert opt4_cb is not None
        upd_seq += 1
        asyncio.run(
            dispatcher.feed_update(
                bot=SimpleNamespace(id=1),  # type: ignore[arg-type]
                update=_callback_update(
                    update_id=upd_seq,
                    callback_query_id="cb-alice-opt4",
                    user_id=alice_tg,
                    chat_id=alice_tg,
                    message_id=delivered_msg_id,
                    data=opt4_cb,
                ),
            )
        )
        resolved = task_manager.get_interaction(pag_res.interaction.interaction_id)
        assert resolved is not None
        assert resolved.status == InteractionStatus.RESPONDED
        assert resolved.interaction_version == 2
        assert resolved.response_payload is not None
        assert resolved.response_payload["selected_option_id"] == "opt4"
        assert resolved.response_payload["action"] == "ACT_4"
        assert sender.callback_acks[-1]["text"] == "Recorded."
        assert sender.edits[-1]["reply_markup"] is None  # inline keyboard cleared!
        assert "Recorded: Option 4" in sender.edits[-1]["raw_text"]

        # Standalone interaction MUST NOT resume the completed task or emit RESUME_TASK!
        after_task = task_manager.require_task(completed_task.task_id)
        assert after_task.status == TaskStatus.COMPLETED
        assert after_task.task_version == completed_task.task_version
        outbox_types = [e.event_type for e in task_manager.list_outbox_events(completed_task.task_id)]
        assert OutboxEventType.RESUME_TASK not in outbox_types

        # 6. Double-tap replay (same option, new update_id) -> idempotent replay, no duplicate outbox.
        upd_seq += 1
        replay_res = ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-alice-replay",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data=opt4_cb,
            )
        )
        assert replay_res.outcome == IngressOutcome.ACCEPTED
        assert sender.callback_acks[-1]["text"] == "Already recorded."

        # 7. Conflicting second tap (different option opt0 after opt4 recorded) -> rejected!
        upd_seq += 1
        conflict_res = ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-alice-conflict",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data=opt0_cb,
            )
        )
        assert conflict_res.outcome == IngressOutcome.REJECTED_INVALID_PAYLOAD
        assert task_manager.get_interaction(pag_res.interaction.interaction_id).response_payload["selected_option_id"] == "opt4"  # type: ignore[union-attr,index]

        # --- B. CONFIRMATION & CHOICE presentation kinds + Expired interaction cleanup ---
        conf_res = task_manager.create_standalone_interaction(
            task_id=completed_task.task_id,
            logical_interaction_key="stage1-expired-confirm",
            interaction_type=InteractionType.CLARIFICATION,
            prompt_payload={
                "presentation_kind": PresentationKind.CONFIRMATION.value,
                "prompt": "Confirm **action**?",
                "options": [
                    {"option_id": "yes", "label": "Confirm", "style": "primary"},
                    {"option_id": "no", "label": "Cancel", "style": "danger"},
                ],
            },
            expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
        )
        # Verify 2-column layout for CONFIRMATION presentation.
        conf_pres = delivery_service.build_interaction_presentation(conf_res.interaction)
        conf_kb = build_inline_keyboard(conf_pres)
        assert conf_kb is not None and len(conf_kb.inline_keyboard) == 1
        assert len(conf_kb.inline_keyboard[0]) == 2

        upd_seq += 1
        expired_cb = encode_option_callback(
            interaction_id=conf_res.interaction.interaction_id,
            interaction_version=1,
            option_id="yes",
        )
        exp_res = ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-expired",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data=expired_cb,
            )
        )
        assert exp_res.outcome == IngressOutcome.REJECTED_INVALID_PAYLOAD
        exp_inter = task_manager.get_interaction(conf_res.interaction.interaction_id)
        assert exp_inter is not None and exp_inter.status == InteractionStatus.EXPIRED
        assert sender.edits[-1]["reply_markup"] is None

        # --- C. Safe edit failure must NOT roll back committed MOD-03 response ---
        choice_res = task_manager.create_standalone_interaction(
            task_id=completed_task.task_id,
            logical_interaction_key="stage1-edit-failure-resilience",
            interaction_type=InteractionType.CLARIFICATION,
            prompt_payload={
                "presentation_kind": PresentationKind.CHOICE.value,
                "prompt": "Pick one:",
                "options": [
                    {"option_id": "a", "label": "Alpha"},
                    {"option_id": "b", "label": "Beta"},
                ],
            },
            expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )
        failing_sender = _RecordingTelegramSender(fail_edit=True)
        ingress.set_channel_sender(failing_sender)
        upd_seq += 1
        res_edit_fail = ingress.handle_update(
            _callback_update(
                update_id=upd_seq,
                callback_query_id="cb-edit-fail",
                user_id=alice_tg,
                chat_id=alice_tg,
                message_id=delivered_msg_id,
                data=encode_option_callback(
                    interaction_id=choice_res.interaction.interaction_id,
                    interaction_version=1,
                    option_id="a",
                ),
            )
        )
        assert res_edit_fail.outcome == IngressOutcome.ACCEPTED
        assert task_manager.get_interaction(choice_res.interaction.interaction_id).status == InteractionStatus.RESPONDED  # type: ignore[union-attr]

        # --- D. Approval configuration remains fail-closed without HMAC secret ---
        with pytest.raises(ValueError, match="approval_hmac_secret"):
            _settings(allow_sensitive_tool_approvals=True, approval_hmac_secret="short")

        task_store = PostgresTaskStateStore(pools, audit_service=audit_service)
        with pytest.raises(ValueError, match="approval_hmac_secret"):
            ToolExecutionGateway(
                pools=pools,
                tool_registry=tool_registry,
                authz_service=authz_service,
                task_state=task_store,
                audit_service=audit_service,
                approval_hmac_secret=None,
                allow_sensitive_tool_execution=True,
            )

        discovery = ToolDiscoveryService(agent_registry, tool_registry, authz_service)
        gw = ToolExecutionGateway(
            pools=pools,
            tool_registry=tool_registry,
            authz_service=authz_service,
            task_state=task_store,
            audit_service=audit_service,
            allow_sensitive_tool_execution=False,
        )
        tm_no_secret = TaskManager(
            pools,
            authz_service=authz_service,
            audit_service=audit_service,
            approval_hmac_secret=None,
        )
        checkpointer = OrbiPostgresCheckpointer(pools)
        checkpointer.setup_once()
        with pytest.raises(ValueError, match="approval_hmac_secret"):
            AgentRuntime(
                pools=pools,
                settings=settings,
                task_manager=tm_no_secret,
                task_state=task_store,
                agent_registry=agent_registry,
                tool_registry=tool_registry,
                discovery_service=discovery,
                gateway=gw,
                model_adapter=_stub_adapter(),
                audit_service=audit_service,
                instance_id=settings.instance_id,
                checkpointer=checkpointer,
                allow_approval_interrupts=True,
            )

        fga_client.close()
    finally:
        if created_tenant_ids:
            with pools.app_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_app.task_lifecycle_outbox
                    SET status = 'PROCESSED', processed_at = now(), updated_at = now()
                    WHERE tenant_id = ANY(%s) AND status IN ('PENDING', 'PROCESSING')
                    """,
                    (created_tenant_ids,),
                )
        pools.close()


def test_m7_stage1_webhook_callback_and_container_wiring() -> None:
    """Verify FastAPI /webhooks/telegram accepts callback_query and container wires sender."""
    owner_tg_id = 805000 + int(uuid4().int % 50000)
    settings = _settings(
        telegram_owner_user_id=owner_tg_id,
        telegram_webhook_secret="stage1-secret-token",
    )
    sender = _RecordingTelegramSender()
    container = OrbiRuntimeContainer(
        settings,
        model_adapter=_stub_adapter(),
        channel_sender=sender,
    )
    app = create_app(settings=settings, container=container)

    with TestClient(app) as client:
        assert container.task_manager is not None
        assert container.owner_bootstrap is not None
        assert container.delivery_service is not None

        # Create a completed task and standalone CLARIFICATION interaction for the bootstrapped owner.
        task = container.task_manager.create_task(
            tenant_id=container.owner_bootstrap.tenant_id,
            owner_user_id=container.owner_bootstrap.owner_user_id,
            agent_id=settings.default_agent_id,
            title="Webhook callback anchor",
            input_payload={
                "goal": "Hello",
                "reply_channel": "telegram",
                "reply_chat_id": str(owner_tg_id),
            },
        )
        claim = container.task_manager.claim_next_task(worker_id="w-webhook")
        assert claim is not None
        container.task_manager.complete_task_turn(
            task_id=task.task_id,
            worker_id="w-webhook",
            claim_epoch=claim.claim_epoch,
            result_payload={"final_answer": "**Done**"},
        )
        standalone = container.task_manager.create_standalone_interaction(
            task_id=task.task_id,
            logical_interaction_key="webhook-clarify-1",
            interaction_type=InteractionType.CLARIFICATION,
            prompt_payload={
                "presentation_kind": PresentationKind.CLARIFICATION.value,
                "prompt": "Save this **fact**?",
                "options": [
                    {"option_id": "keep", "label": "Save"},
                    {"option_id": "drop", "label": "Discard"},
                ],
            },
            expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )
        cb_data = encode_option_callback(
            interaction_id=standalone.interaction.interaction_id,
            interaction_version=1,
            option_id="keep",
        )
        payload = _callback_update(
            update_id=950000 + int(uuid4().int % 40000),
            callback_query_id="cb-webhook-1",
            user_id=owner_tg_id,
            chat_id=owner_tg_id,
            message_id=777,
            data=cb_data,
        ).model_dump(mode="json", exclude_none=True)

        resp = client.post(
            "/webhooks/telegram",
            json=payload,
            headers={"X-Telegram-Bot-Api-Secret-Token": "stage1-secret-token"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert body["outcome"] == IngressOutcome.ACCEPTED.value

        updated = container.task_manager.get_interaction(standalone.interaction.interaction_id)
        assert updated is not None
        assert updated.status == InteractionStatus.RESPONDED
        assert updated.response_payload is not None
        assert updated.response_payload["selected_option_id"] == "keep"
        assert sender.callback_acks[-1]["text"] == "Recorded."
        assert len(sender.edits) == 1
        assert sender.edits[-1]["reply_markup"] is None

        # Mark this test's outbox events processed so subsequent suites start with a clean queue.
        assert container.pools is not None
        with container.pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSED', processed_at = now(), updated_at = now()
                WHERE task_id = %s AND status IN ('PENDING', 'PROCESSING')
                """,
                (task.task_id,),
            )


def test_m7_stage1_deterministic_formatter_headings_lists_bold_links_and_code() -> None:
    """Deterministic unit coverage for headings, nested lists, bold, links, code blocks & chunking."""
    # 1. Headings, nested bullet lists, nested numbered lists, and paragraph spacing.
    doc = "\n".join(
        [
            "## Weekly Summary",
            "",
            "### **Action Items**",
            "- Review **quarterly report**",
            "  - Check *appendix* numbers",
            "    - Verify `delta < 0.05`",
            "- Call dentist",
            "",
            "1. First step with **Note Details:**",
            "   1. Sub-step A",
            "2. Second step with **emphasis**",
            "",
            "Intro paragraph",
            "### Follow-up Heading Without Blank Line",
            "Final line.",
        ]
    )
    rendered = markdown_to_telegram_html(doc)
    assert validate_telegram_html(rendered)
    assert rendered == "\n".join(
        [
            "<b>Weekly Summary</b>",
            "",
            "<b>Action Items</b>",
            "• Review <b>quarterly report</b>",
            "  ◦ Check <i>appendix</i> numbers",
            "    ◦ Verify <code>delta &lt; 0.05</code>",
            "• Call dentist",
            "",
            "1. First step with <b>Note Details:</b>",
            "  1. Sub-step A",
            "2. Second step with <b>emphasis</b>",
            "",
            "Intro paragraph",
            "",
            "<b>Follow-up Heading Without Blank Line</b>",
            "Final line.",
        ]
    )

    # 2. Consistent bold formatting across punctuation, single chars, nesting, identifiers, ++, and bare URLs.
    bold_cases = [
        ("**Note Details:**", "<b>Note Details:</b>"),
        ("**A** and **B**", "<b>A</b> and <b>B</b>"),
        ("(**parenthesized**), **comma**, **period**.", "(<b>parenthesized</b>), <b>comma</b>, <b>period</b>."),
        ("**bold with *italic* inside**", "<b>bold with <i>italic</i> inside</b>"),
        ("*italic with **bold** inside*", "<i>italic with <b>bold</b> inside</i>"),
        ("snake_case_var and my__dunder__name", "snake_case_var and my__dunder__name"),
        ("**snake_case_var** and **my__dunder__name**", "<b>snake_case_var</b> and <b>my__dunder__name</b>"),
        ("++plus_underline++ and C++ and ++a + ++b", "++plus_underline++ and C++ and ++a + ++b"),
        (
            "Check https://example.com/_internal_/file_name_2 and https://example.com/__admin__/v1.",
            "Check https://example.com/_internal_/file_name_2 and https://example.com/__admin__/v1.",
        ),
    ]
    for md, expected in bold_cases:
        out = markdown_to_telegram_html(md)
        assert out == expected
        assert validate_telegram_html(out)

    # 2b. Blank lines inside fenced code blocks are preserved verbatim (not collapsed).
    code_with_blanks = "```python\na = 1\n\n\nb = 2\n```"
    assert markdown_to_telegram_html(code_with_blanks) == (
        '<pre><code class="language-python">a = 1\n\n\nb = 2</code></pre>'
    )

    # 3. Deterministic Markdown [label](URL) link conversion + unsafe scheme rejection.
    links_md = (
        "Read [Python Docs](https://docs.python.org/3/), "
        "[Wiki](https://en.wikipedia.org/wiki/Python_(programming_language)), "
        "[**Bold Link**](https://example.com/?a=1&b=2), "
        "[`code_fn`](https://example.com/fn), "
        "[Email](mailto:test@example.com), "
        "unsafe [xss](javascript:alert(1)) and [data](data:text/html,hi)."
    )
    links_html = markdown_to_telegram_html(links_md)
    assert validate_telegram_html(links_html)
    assert '<a href="https://docs.python.org/3/">Python Docs</a>' in links_html
    assert '<a href="https://en.wikipedia.org/wiki/Python_(programming_language)">Wiki</a>' in links_html
    assert '<a href="https://example.com/?a=1&amp;b=2"><b>Bold Link</b></a>' in links_html
    assert '<a href="https://example.com/fn"><code>code_fn</code></a>' in links_html
    assert '<a href="mailto:test@example.com">Email</a>' in links_html
    assert '<a href="javascript:' not in links_html
    assert '<a href="data:' not in links_html

    # 4. Inline code (incl. double-backtick containing single backtick) & fenced code variants.
    code_md = "\n".join(
        [
            "Inline `a < b && **raw**` and ``code with ` tick``.",
            "",
            '```python title="demo.py"',
            "def check(a: int, b: int) -> bool:",
            '    # **literal** & <tag>',
            "    return a < b and b > 0",
            "```",
            "",
            "    ```",
            "    indented_line = 1 < 2",
            "    ```",
            "",
            "~~~bash",
            'echo "café 🚀 & <ok>"',
            "~~~",
        ]
    )
    code_html = markdown_to_telegram_html(code_md)
    assert validate_telegram_html(code_html)
    assert "<code>a &lt; b &amp;&amp; **raw**</code>" in code_html
    assert "<code>code with ` tick</code>" in code_html
    assert (
        '<pre><code class="language-python">def check(a: int, b: int) -&gt; bool:\n'
        '    # **literal** &amp; &lt;tag&gt;\n'
        "    return a &lt; b and b &gt; 0</code></pre>"
    ) in code_html
    assert "<pre>indented_line = 1 &lt; 2</pre>" in code_html
    assert '<pre><code class="language-bash">echo "café 🚀 &amp; &lt;ok&gt;"</code></pre>' in code_html

    # 5. Long fenced code block (> 7000 chars) chunking produces zero empty code chunks.
    long_doc = "**Long Code Output**\n\n```python\n" + "\n".join(
        f'item_{i:03d} = "sample value < {i} & rocket 🚀"' for i in range(1, 165)
    ) + "\n```"
    chunks = format_telegram_messages(long_doc)
    assert len(chunks) >= 2
    reconstructed_lines: list[str] = []
    for chunk in chunks:
        assert chunk.parse_mode == "HTML"
        assert utf16_len(chunk.text) <= TELEGRAM_MAX_MESSAGE_LENGTH
        assert validate_telegram_html(chunk.text)
        assert '<pre><code class="language-python"></code></pre>' not in chunk.text
        reconstructed_lines.append(chunk.text)
    combined = "\n".join(reconstructed_lines)
    assert "<b>Long Code Output</b>" in chunks[0].text
    assert "item_001" in combined
    assert "item_164" in combined


def test_m7_stage1_delivery_preserves_multiline_markdown_code_blocks_and_interaction_spacing() -> None:
    """Prove MOD-15 sanitize_user_message -> MOD-18 DeliveryService -> MOD-01 AiogramTelegramSender preserves structure."""
    # 1. sanitize_user_message redacts secrets while keeping newlines, indentation, and fenced code.
    secret_val = "987654321:AAFakeSecretTokenValueForRedactionTest"
    raw_multiline = (
        "## Weekly Summary\n\n"
        "- Token leak: Bearer supersecrettoken12345\n"
        f"  - Bot token: {secret_val}\n\n"
        "```python\n"
        "def ok(x: int) -> bool:\n"
        "    return x > 0\n"
        "```"
    )
    sanitized = sanitize_user_message(raw_multiline, extra_secrets=(secret_val,))
    assert secret_val not in sanitized
    assert "supersecrettoken12345" not in sanitized
    assert "## Weekly Summary\n\n- Token leak: Bearer [REDACTED]\n  - Bot token: [REDACTED]\n\n```python\ndef ok(x: int) -> bool:\n    return x > 0\n```" == sanitized

    # 2. Full MOD-18 DeliveryService -> MOD-01 AiogramTelegramSender round-trip (real PG + OpenFGA).
    settings = _settings()
    pools = DatabasePools(settings)
    pools.open(wait=True, timeout=15.0)
    created_tenant_ids: list[UUID] = []
    try:
        with pools.app_connection() as conn:
            conn.execute(
                """
                UPDATE orbi_app.task_lifecycle_outbox
                SET status = 'PROCESSED', processed_at = now(), updated_at = now()
                WHERE status IN ('PENDING', 'PROCESSING')
                """
            )
        audit_service = AuditService(pools)
        fga_client = OpenFGAClient(settings.openfga_api_url, timeout_seconds=10.0)
        authz_service = AuthorizationService(
            pools,
            fga_client,
            store_name=f"orbi-m7fmt-{uuid4().hex[:8]}",
            audit_service=audit_service,
        )
        authz_service.bootstrap(actor="test:m7fmt")
        binding_repo = ChannelBindingRepository(pools)
        task_manager = TaskManager(
            pools,
            authz_service=authz_service,
            audit_service=audit_service,
            approval_hmac_secret=settings.approval_hmac_secret.get_secret_value(),
        )
        delivery_service = DeliveryService(
            pools,
            task_manager=task_manager,
            audit_service=audit_service,
            extra_secrets=(secret_val,),
        )

        class _CapturingBot:
            def __init__(self) -> None:
                self.sent: list[dict[str, Any]] = []
                self.edited: list[dict[str, Any]] = []
                self._seq = 800

            async def send_message(self, **kwargs: Any) -> Any:
                self.sent.append(dict(kwargs))
                self._seq += 1
                return SimpleNamespace(message_id=self._seq)

            async def edit_message_text(self, **kwargs: Any) -> Any:
                self.edited.append(dict(kwargs))
                return SimpleNamespace(message_id=kwargs["message_id"])

            async def answer_callback_query(self, **kwargs: Any) -> bool:
                return True

        fake_bot = _CapturingBot()
        tg_sender = AiogramTelegramSender(fake_bot)  # type: ignore[arg-type]
        delivery_service.register_sender(tg_sender)

        tg_uid = 750000 + int(uuid4().int % 100000)
        tid, uid = _seed_user_and_binding(
            pools,
            binding_repo,
            authz_service,
            external_user_id=str(tg_uid),
            external_chat_id=str(tg_uid),
            display_name="FormatUser",
        )
        created_tenant_ids.append(tid)

        # 2a. Deliver a multi-line TASK_COMPLETED response containing headings, nested lists, and >5500-char fenced code.
        long_answer = "\n".join(
            [
                "## Weekly Summary",
                "",
                "- Review **quarterly report**",
                "  - Check *appendix* numbers",
                "1. Run script:",
                "",
                "```python",
                *[f'item_{i:03d} = "val < {i} & 🚀"' for i in range(1, 165)],
                "```",
            ]
        )
        task = task_manager.create_task(
            tenant_id=tid,
            owner_user_id=uid,
            agent_id=settings.default_agent_id,
            title="Long formatted response",
            input_payload={
                "goal": "Format test",
                "reply_channel": "telegram",
                "reply_chat_id": str(tg_uid),
            },
        )
        claim = task_manager.claim_next_task(worker_id="w-fmt")
        assert claim is not None
        task_manager.complete_task_turn(
            task_id=task.task_id,
            worker_id="w-fmt",
            claim_epoch=claim.claim_epoch,
            result_payload={"final_answer": long_answer},
        )
        receipt = delivery_service.deliver_next_pending(worker_id="deliv-fmt")
        assert receipt is not None and receipt.status == DeliveryStatus.SENT
        # Must split into >= 2 HTML chunks without truncating at 3800 chars or collapsing newlines!
        assert len(fake_bot.sent) >= 2
        first_html = fake_bot.sent[0]["text"]
        assert fake_bot.sent[0]["parse_mode"] == "HTML"
        assert "<b>Weekly Summary</b>\n\n• Review <b>quarterly report</b>\n  ◦ Check <i>appendix</i> numbers\n1. Run script:\n\n<pre><code class=\"language-python\">" in first_html
        for call in fake_bot.sent:
            assert call["parse_mode"] == "HTML"
            assert validate_telegram_html(call["text"])
            assert utf16_len(call["text"]) <= TELEGRAM_MAX_MESSAGE_LENGTH
        assert "item_164" in fake_bot.sent[-1]["text"]

        # 2a-ii. Deliver exact FMT-01 + FMT-03 payloads through MOD-15 -> MOD-18 -> MOD-01
        # verifying inline code, fenced Python code, literal identifiers, and literal ++...++.
        fake_bot.sent.clear()
        fmt01_03_answer = (
            "**Note Details:** This has *italic*, __underline__, <u>html_underline</u>, "
            "++plus_underline++, ~~strikethrough~~, and **nested *italic* + ~~strike~~**.\n\n"
            "Keep snake_case_var, my__dunder__name, 2 * 3 * 4, and https://example.com/_v1_/my_doc untouched.\n\n"
            "Use inline code `x < y && **not_bold**` and this block:\n\n"
            "```python\n"
            "def check(a: int, b: int) -> bool:\n"
            "    # **literal comment** & <tag> 🚀\n"
            "\n\n"
            "    return a < b and b > 0\n"
            "```"
        )
        t_code = task_manager.create_task(
            tenant_id=tid,
            owner_user_id=uid,
            agent_id=settings.default_agent_id,
            title="FMT-01 and FMT-03 pipeline check",
            input_payload={
                "goal": "FMT-01/03 check",
                "reply_channel": "telegram",
                "reply_chat_id": str(tg_uid),
            },
        )
        c_code = task_manager.claim_next_task(worker_id="w-fmt")
        assert c_code is not None and c_code.task.task_id == t_code.task_id
        task_manager.complete_task_turn(
            task_id=t_code.task_id,
            worker_id="w-fmt",
            claim_epoch=c_code.claim_epoch,
            result_payload={"final_answer": fmt01_03_answer},
        )
        r_code = delivery_service.deliver_next_pending(worker_id="deliv-fmt")
        assert r_code is not None and r_code.status == DeliveryStatus.SENT
        assert len(fake_bot.sent) == 1
        html_01_03 = fake_bot.sent[0]["text"]
        assert fake_bot.sent[0]["parse_mode"] == "HTML"
        assert validate_telegram_html(html_01_03)
        assert "<b>Note Details:</b>" in html_01_03
        assert "<u>underline</u>" in html_01_03
        assert "<u>html_underline</u>" in html_01_03
        assert "++plus_underline++" in html_01_03 and "<u>plus_underline</u>" not in html_01_03
        assert "snake_case_var" in html_01_03
        assert "my__dunder__name" in html_01_03
        assert "https://example.com/_v1_/my_doc" in html_01_03
        assert "<code>x &lt; y &amp;&amp; **not_bold**</code>" in html_01_03
        assert (
            '<pre><code class="language-python">def check(a: int, b: int) -&gt; bool:\n'
            "    # **literal comment** &amp; &lt;tag&gt; 🚀\n"
            "\n\n"
            "    return a &lt; b and b &gt; 0</code></pre>"
        ) in html_01_03

        # 2b. Deliver standalone interaction & verify crisp paragraph spacing before and after selection.
        fake_bot.sent.clear()
        standalone = task_manager.create_standalone_interaction(
            task_id=task.task_id,
            logical_interaction_key="fmt-interaction-spacing",
            interaction_type=InteractionType.CLARIFICATION,
            prompt_payload={
                "title": "KB-01 Choice Test",
                "presentation_kind": PresentationKind.CHOICE.value,
                "prompt": "Pick your **preferred** option below:",
                "options": [
                    {"option_id": "alpha", "label": "Option Alpha"},
                    {"option_id": "beta", "label": "Option Beta"},
                ],
            },
            expires_at=datetime.now(timezone.utc) + timedelta(minutes=15),
        )
        inter_receipt = delivery_service.deliver_next_pending(worker_id="deliv-fmt")
        assert inter_receipt is not None and inter_receipt.status == DeliveryStatus.SENT
        assert len(fake_bot.sent) == 1
        assert fake_bot.sent[0]["text"] == (
            "<b>KB-01 Choice Test</b>\n\n"
            "Pick your <b>preferred</b> option below:"
        )

        # Respond via TelegramIngressService and verify edited terminal message preserves \n\n spacing.
        ingress = TelegramIngressService(
            pools,
            binding_repo=binding_repo,
            authz_service=authz_service,
            task_manager=task_manager,
            audit_service=audit_service,
            default_agent_id=settings.default_agent_id,
            instance_id=settings.instance_id,
            delivery_service=delivery_service,
            channel_sender=tg_sender,
        )
        cb_data = encode_option_callback(
            interaction_id=standalone.interaction.interaction_id,
            interaction_version=1,
            option_id="beta",
        )
        cb_res = ingress.handle_update(
            _callback_update(
                update_id=100_000_000 + int(uuid4().int % 800_000_000),
                callback_query_id="cb-fmt-spacing",
                user_id=tg_uid,
                chat_id=tg_uid,
                message_id=int(inter_receipt.external_message_id or "801"),
                data=cb_data,
            )
        )
        assert cb_res.outcome == IngressOutcome.ACCEPTED
        assert len(fake_bot.edited) == 1
        assert fake_bot.edited[0]["parse_mode"] == "HTML"
        assert fake_bot.edited[0]["text"] == (
            "<b>KB-01 Choice Test</b>\n\n"
            "Pick your <b>preferred</b> option below:\n\n"
            "<b>Recorded: Option Beta</b>"
        )
        assert fake_bot.edited[0]["reply_markup"] is None

        fga_client.close()
    finally:
        if created_tenant_ids:
            with pools.app_connection() as conn:
                conn.execute(
                    """
                    UPDATE orbi_app.task_lifecycle_outbox
                    SET status = 'PROCESSED', processed_at = now(), updated_at = now()
                    WHERE tenant_id = ANY(%s) AND status IN ('PENDING', 'PROCESSING')
                    """,
                    (created_tenant_ids,),
                )
        pools.close()
