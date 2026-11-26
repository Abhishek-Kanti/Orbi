"""MOD-01: Reusable Markdown-to-Telegram-HTML formatting and safe length-bounded chunking.

Design principles:
- Zero third-party dependencies (stdlib ``html``, ``html.parser``, ``re``, ``urllib.parse`` only).
- Converts standard LLM Markdown (bold, italic, underline, strikethrough, headings, bullet &
  numbered lists, inline code, fenced code blocks, hyperlinks, blockquotes, paragraph spacing)
  into Telegram-compatible HTML (``parse_mode="HTML"``).
- Escapes raw HTML/special characters safely and validates tag balance before emission.
- Falls back cleanly to plain text (``parse_mode=None``) if validation fails or Telegram rejects
  HTML entities.
- Splits long messages within Telegram's 4096-character limit without breaking HTML tags,
  HTML entities, or fenced code blocks across chunks.
"""

from __future__ import annotations

import html
import re
from dataclasses import dataclass
from html.parser import HTMLParser
from urllib.parse import urlparse

from orbi.modules.mod18_delivery.models import ContentFormat

TELEGRAM_MAX_MESSAGE_LENGTH = 4096
DEFAULT_TELEGRAM_CHUNK_LIMIT = 3900

_ALLOWED_TELEGRAM_TAGS: frozenset[str] = frozenset(
    {"b", "i", "u", "s", "code", "pre", "a", "blockquote"}
)
_ALLOWED_LINK_SCHEMES: frozenset[str] = frozenset({"http", "https", "tg", "mailto"})

_FENCE_OPEN_RE = re.compile(
    r"^([ \t]*)(`{3,}|~{3,})[ \t]*([A-Za-z0-9_+#.-]*)(?:[ \t]+[^\n]*)?$"
)
_HEADING_RE = re.compile(r"^[ \t]{0,3}(#{1,6})[ \t]+(.+?)[ \t]*#*[ \t]*$")
_BULLET_RE = re.compile(r"^([ \t]*)(?:[-*•])[ \t]+(.+)$")
_NUMBERED_RE = re.compile(r"^([ \t]*)(\d+)[.)][ \t]+(.+)$")
_BLOCKQUOTE_RE = re.compile(r"^[ \t]{0,3}>[ \t]?(.*)$")

_RAW_UNDERLINE_TAG_RE = re.compile(r"<(?:u|ins)>(.+?)</(?:u|ins)>", re.IGNORECASE | re.DOTALL)
_RAW_STRIKE_TAG_RE = re.compile(r"<(?:s|del|strike)>(.+?)</(?:s|del|strike)>", re.IGNORECASE | re.DOTALL)
_RAW_BOLD_TAG_RE = re.compile(r"<(?:b|strong)>(.+?)</(?:b|strong)>", re.IGNORECASE | re.DOTALL)
_RAW_ITALIC_TAG_RE = re.compile(r"<(?:i|em)>(.+?)</(?:i|em)>", re.IGNORECASE | re.DOTALL)

_INLINE_CODE_RE = re.compile(r"(?<!`)(`+)(?!`)([^\n]+?)(?<!`)\1(?!`)")
_BARE_URL_RE = re.compile(r"(?<!\S)((?:https?|tg)://[^\s<>()]+|mailto:[^\s<>()]+)")
_BOLD_RE = re.compile(r"\*\*(?=\S)(.+?)(?<=\S)\*\*")
_UNDERLINE_DUNDER_RE = re.compile(r"(?<![A-Za-z0-9_])__(?=\S)(.+?)(?<=\S)__(?![A-Za-z0-9_])")
_STRIKE_RE = re.compile(r"~~(?=\S)(.+?)(?<=\S)~~")
_ITALIC_STAR_RE = re.compile(r"(?<!\*)\*(?=\S)(?!\*)([^*\n]+?)(?<=\S)\*(?!\*)")
_ITALIC_UNDER_RE = re.compile(r"(?<![A-Za-z0-9_])_(?=\S)([^_\n]+?)(?<=\S)_(?![A-Za-z0-9_])")

_HTML_TAG_TOKEN_RE = re.compile(r"<(/?)([a-zA-Z0-9]+)(\s+[^<>]*)?>")
_PARSE_ERROR_MARKERS = (
    "can't parse entities",
    "cannot parse entities",
    "unsupported start tag",
    "unclosed start tag",
    "unexpected end tag",
    "can't find end tag",
)


@dataclass(frozen=True)
class FormattedChunk:
    """Single Telegram-ready outbound message chunk."""

    text: str
    parse_mode: str | None


def utf16_len(text: str) -> int:
    """Return UTF-16 code unit length matching Telegram's message length measurement."""
    return len(text.encode("utf-16-le")) // 2


def is_telegram_parse_error(exc: Exception) -> bool:
    """Return ``True`` when a Telegram API error indicates rejected HTML/entity formatting."""
    msg = str(exc).lower()
    return any(marker in msg for marker in _PARSE_ERROR_MARKERS)


class _TelegramHtmlValidator(HTMLParser):
    """Strict validator ensuring emitted HTML uses only balanced Telegram-supported tags."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=False)
        self.stack: list[str] = []
        self.valid = True

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        low = tag.lower()
        if low not in _ALLOWED_TELEGRAM_TAGS:
            self.valid = False
            return
        if low == "a":
            hrefs = [v for k, v in attrs if k.lower() == "href" and v]
            if not hrefs or not _is_safe_url(hrefs[0]):
                self.valid = False
                return
        self.stack.append(low)

    def handle_endtag(self, tag: str) -> None:
        low = tag.lower()
        if not self.stack or self.stack[-1] != low:
            self.valid = False
            return
        self.stack.pop()

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.valid = False


def validate_telegram_html(html_text: str) -> bool:
    """Return ``True`` iff ``html_text`` contains only properly balanced Telegram HTML tags."""
    validator = _TelegramHtmlValidator()
    try:
        validator.feed(html_text)
        validator.close()
    except Exception:
        return False
    return validator.valid and not validator.stack


def _is_safe_url(url: str) -> bool:
    cleaned = url.strip()
    if not cleaned or any(ch.isspace() for ch in cleaned):
        return False
    parsed = urlparse(cleaned)
    scheme = parsed.scheme.lower()
    if scheme not in _ALLOWED_LINK_SCHEMES:
        return False
    if scheme in ("http", "https") and not parsed.netloc:
        return False
    return True


def _strip_outer_bold(formatted: str) -> str:
    stripped = formatted.strip()
    if stripped.startswith("<b>") and stripped.endswith("</b>"):
        inner = stripped[3:-4]
        if validate_telegram_html(inner):
            return inner
    return stripped


class _InlineConverter:
    """Stateful single-message inline Markdown -> Telegram HTML converter."""

    def __init__(self) -> None:
        self._placeholders: list[tuple[str, str]] = []

    def _stash(self, rendered_html: str) -> str:
        token = f"\x00ORBIHTML{len(self._placeholders)}\x00"
        self._placeholders.append((token, rendered_html))
        return token

    def _restore(self, text: str) -> str:
        out = text
        # Restore in reverse order so nested placeholders unpack cleanly.
        for token, rendered in reversed(self._placeholders):
            out = out.replace(token, rendered)
        return out

    def convert(self, raw: str) -> str:
        """Convert one non-code inline text segment to escaped Telegram HTML."""
        # 1. Extract inline code spans before any other Markdown or HTML parsing.
        def _code_repl(match: re.Match[str]) -> str:
            code_body = match.group(2)
            return self._stash(f"<code>{html.escape(code_body, quote=False)}</code>")

        text = _INLINE_CODE_RE.sub(_code_repl, raw)

        # 2. Extract Markdown hyperlinks [label](url) with balanced parentheses in URLs.
        text = self._extract_links(text)

        # 2b. Protect bare URLs so underscores/asterisks inside URLs are never parsed as Markdown.
        text = self._protect_bare_urls(text)

        # 3. Recognize explicit inline formatting HTML tags (<u>, <b>, <i>, <s>) before escaping.
        text = self._extract_explicit_html_tag(text, _RAW_UNDERLINE_TAG_RE, "u")
        text = self._extract_explicit_html_tag(text, _RAW_STRIKE_TAG_RE, "s")
        text = self._extract_explicit_html_tag(text, _RAW_BOLD_TAG_RE, "b")
        text = self._extract_explicit_html_tag(text, _RAW_ITALIC_TAG_RE, "i")

        # 4. Escape all remaining raw HTML characters (&, <, >).
        text = html.escape(text, quote=False)

        # 5. Apply Markdown inline formatting (supporting nesting).
        text = self._apply_delimited(text)

        # 6. Restore stashed HTML tokens (inline code, links, explicit tags).
        return self._restore(text)

    def _extract_explicit_html_tag(
        self,
        text: str,
        pattern: re.Pattern[str],
        tag_name: str,
    ) -> str:
        def _repl(match: re.Match[str]) -> str:
            inner_html = self._convert_nested(match.group(1))
            return self._stash(f"<{tag_name}>{inner_html}</{tag_name}>")

        return pattern.sub(_repl, text)

    def _extract_links(self, text: str) -> str:
        out: list[str] = []
        i = 0
        n = len(text)
        while i < n:
            if text[i] == "[":
                # Find matching closing ']'
                close_bracket = _find_matching_bracket(text, i)
                if close_bracket != -1 and close_bracket + 1 < n and text[close_bracket + 1] == "(":
                    close_paren = _find_matching_paren(text, close_bracket + 1)
                    if close_paren != -1:
                        label_raw = text[i + 1 : close_bracket]
                        url_raw = text[close_bracket + 2 : close_paren].strip()
                        if label_raw.strip() and _is_safe_url(url_raw):
                            label_html = self._convert_nested(label_raw)
                            safe_href = html.escape(url_raw, quote=True)
                            out.append(self._stash(f'<a href="{safe_href}">{label_html}</a>'))
                            i = close_paren + 1
                            continue
            out.append(text[i])
            i += 1
        return "".join(out)

    def _protect_bare_urls(self, text: str) -> str:
        def _repl(match: re.Match[str]) -> str:
            raw_url = match.group(1)
            trimmed = raw_url.rstrip(".,;:!?")
            trailing = raw_url[len(trimmed) :]
            if trimmed and _is_safe_url(trimmed):
                return self._stash(html.escape(trimmed, quote=False)) + trailing
            return raw_url

        return _BARE_URL_RE.sub(_repl, text)

    def _convert_nested(self, raw_inner: str) -> str:
        escaped = html.escape(raw_inner, quote=False)
        return self._apply_delimited(escaped)

    def _apply_delimited(self, text: str) -> str:
        # Apply outer-to-inner rules; repeat a bounded number of passes to handle nesting cleanly.
        current = text
        for _ in range(3):
            prev = current
            current = _BOLD_RE.sub(lambda m: f"<b>{m.group(1)}</b>", current)
            current = _UNDERLINE_DUNDER_RE.sub(lambda m: f"<u>{m.group(1)}</u>", current)
            current = _STRIKE_RE.sub(lambda m: f"<s>{m.group(1)}</s>", current)
            current = _ITALIC_STAR_RE.sub(lambda m: f"<i>{m.group(1)}</i>", current)
            current = _ITALIC_UNDER_RE.sub(lambda m: f"<i>{m.group(1)}</i>", current)
            if current == prev:
                break
        return current


def _find_matching_bracket(text: str, start: int) -> int:
    depth = 0
    for idx in range(start, len(text)):
        ch = text[idx]
        if ch == "\n":
            return -1
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                return idx
    return -1


def _find_matching_paren(text: str, start: int) -> int:
    depth = 0
    for idx in range(start, len(text)):
        ch = text[idx]
        if ch == "\n":
            return -1
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return idx
    return -1


def markdown_to_telegram_html(text: str) -> str:
    """Convert standard Markdown text into validated Telegram-safe HTML.

    Raises ``ValueError`` only if the rendered HTML fails internal tag-balance validation
    (callers such as ``format_telegram_messages`` catch this and fall back to plain text).
    """
    normalized = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = normalized.split("\n")
    output_lines: list[str] = []
    i = 0
    n = len(lines)

    while i < n:
        line = lines[i]

        # 1. Fenced code block (```lang or ~~~lang, including indented fences).
        fence_match = _FENCE_OPEN_RE.match(line)
        if fence_match is not None:
            fence_indent = fence_match.group(1)
            fence_chars = fence_match.group(2)
            fence_char = fence_chars[0]
            fence_len = len(fence_chars)
            lang = fence_match.group(3).strip()
            close_re = re.compile(rf"^[ \t]*{re.escape(fence_char)}{{{fence_len},}}[ \t]*$")
            code_lines: list[str] = []
            i += 1
            while i < n and not close_re.match(lines[i]):
                code_line = lines[i]
                if fence_indent and code_line.startswith(fence_indent):
                    code_line = code_line[len(fence_indent) :]
                code_lines.append(code_line)
                i += 1
            if i < n:
                i += 1  # consume closing fence
            code_body = html.escape("\n".join(code_lines), quote=False)
            if lang:
                safe_lang = html.escape(lang, quote=True)
                output_lines.append(f'<pre><code class="language-{safe_lang}">{code_body}</code></pre>')
            else:
                output_lines.append(f"<pre>{code_body}</pre>")
            continue

        # 2. Blockquote block (consecutive lines starting with '>').
        bq_match = _BLOCKQUOTE_RE.match(line)
        if bq_match is not None:
            bq_lines: list[str] = []
            while i < n:
                m = _BLOCKQUOTE_RE.match(lines[i])
                if m is None:
                    break
                bq_lines.append(_InlineConverter().convert(m.group(1)))
                i += 1
            output_lines.append(f"<blockquote>{chr(10).join(bq_lines)}</blockquote>")
            continue

        # 3. Heading (# .. ######) rendered as bold text with clear separation.
        heading_match = _HEADING_RE.match(line)
        if heading_match is not None:
            if output_lines and output_lines[-1] != "":
                output_lines.append("")
            heading_inner = _strip_outer_bold(_InlineConverter().convert(heading_match.group(2)))
            output_lines.append(f"<b>{heading_inner}</b>")
            i += 1
            continue

        # 4. Bullet list item (-, *, •).
        bullet_match = _BULLET_RE.match(line)
        if bullet_match is not None:
            indent_raw = bullet_match.group(1).replace("\t", "  ")
            level = len(indent_raw) // 2
            marker = "•" if level == 0 else "◦"
            prefix = ("  " * min(level, 3)) + f"{marker} "
            item_html = _InlineConverter().convert(bullet_match.group(2))
            output_lines.append(f"{prefix}{item_html}")
            i += 1
            continue

        # 5. Numbered list item (1. or 1)).
        num_match = _NUMBERED_RE.match(line)
        if num_match is not None:
            indent_raw = num_match.group(1).replace("\t", "  ")
            level = len(indent_raw) // 2
            prefix = ("  " * min(level, 3)) + f"{num_match.group(2)}. "
            item_html = _InlineConverter().convert(num_match.group(3))
            output_lines.append(f"{prefix}{item_html}")
            i += 1
            continue

        # 6. Blank line or normal paragraph line (collapse consecutive blank lines outside code blocks).
        if not line.strip():
            if output_lines and output_lines[-1] != "":
                output_lines.append("")
        else:
            output_lines.append(_InlineConverter().convert(line))
        i += 1

    while output_lines and output_lines[-1] == "":
        output_lines.pop()
    rendered = "\n".join(output_lines)

    if not validate_telegram_html(rendered):
        raise ValueError("Rendered Telegram HTML failed tag-balance validation")
    return rendered


def _split_plain_text(text: str, *, max_length: int) -> list[str]:
    """Split plain text cleanly within Telegram's UTF-16 length limit."""
    if not text:
        return [""]
    if utf16_len(text) <= max_length:
        return [text]

    chunks: list[str] = []
    remaining = text
    while remaining:
        if utf16_len(remaining) <= max_length:
            chunks.append(remaining)
            break
        # Find safe split point <= max_length in UTF-16 code units.
        cut = _max_prefix_index_utf16(remaining, max_length)
        split_at = remaining.rfind("\n\n", 0, cut + 1)
        if split_at <= 0:
            split_at = remaining.rfind("\n", 0, cut + 1)
        if split_at <= 0:
            split_at = remaining.rfind(" ", 0, cut + 1)
        if split_at <= 0:
            split_at = cut
        chunk = remaining[:split_at].rstrip("\n")
        if chunk:
            chunks.append(chunk)
        remaining = remaining[split_at:].lstrip("\n")
    return chunks or [""]


def _max_prefix_index_utf16(text: str, max_utf16: int) -> int:
    total = 0
    for idx, ch in enumerate(text):
        cost = 2 if ord(ch) > 0xFFFF else 1
        if total + cost > max_utf16:
            return max(1, idx)
        total += cost
    return len(text)


def _split_telegram_html(html_text: str, *, max_length: int) -> list[str]:
    """Split validated Telegram HTML safely without breaking tags, entities, or code blocks."""
    if not html_text:
        return [""]
    if utf16_len(html_text) <= max_length:
        return [html_text]

    # Tokenize into HTML tags and text segments so splits NEVER cut through a tag.
    tokens: list[tuple[bool, str, str | None, bool, str]] = []
    # Each tuple: (is_tag, raw_text, tag_name, is_closing, full_open_tag)
    pos = 0
    for match in _HTML_TAG_TOKEN_RE.finditer(html_text):
        if match.start() > pos:
            tokens.append((False, html_text[pos : match.start()], None, False, ""))
        is_closing = bool(match.group(1))
        tag_name = match.group(2).lower()
        raw_tag = match.group(0)
        tokens.append((True, raw_tag, tag_name, is_closing, raw_tag))
        pos = match.end()
    if pos < len(html_text):
        tokens.append((False, html_text[pos:], None, False, ""))

    chunks: list[str] = []
    open_stack: list[tuple[str, str]] = []  # (tag_name, exact_open_tag_html)
    buf: list[str] = []
    buf_len = 0

    def _closing_suffix(stack: list[tuple[str, str]]) -> str:
        return "".join(f"</{name}>" for name, _ in reversed(stack))

    def _opening_prefix(stack: list[tuple[str, str]]) -> str:
        return "".join(open_tag for _, open_tag in stack)

    def _flush() -> None:
        nonlocal buf, buf_len
        if not buf:
            return
        body = "".join(buf)
        reopen_prefix = _opening_prefix(open_stack)
        if body != reopen_prefix:
            closing = _closing_suffix(open_stack)
            trimmed_body = body.rstrip("\n") if open_stack else body
            chunk = (trimmed_body + closing).strip("\n")
            if chunk and chunk != reopen_prefix + closing:
                chunks.append(chunk)
        buf = [reopen_prefix] if reopen_prefix else []
        buf_len = utf16_len(reopen_prefix)

    for is_tag, raw, tag_name, is_closing, open_tag in tokens:
        if is_tag:
            assert tag_name is not None
            raw_len = utf16_len(raw)
            closing_overhead = utf16_len(_closing_suffix(open_stack))
            if not is_closing and buf and (buf_len + raw_len + closing_overhead + 16 > max_length):
                _flush()
            buf.append(raw)
            buf_len += raw_len
            if is_closing:
                if open_stack and open_stack[-1][0] == tag_name:
                    open_stack.pop()
            else:
                open_stack.append((tag_name, open_tag))
            continue

        remaining = raw
        while remaining:
            closing_overhead = utf16_len(_closing_suffix(open_stack))
            avail = max_length - buf_len - closing_overhead
            if avail <= 32:
                _flush()
                closing_overhead = utf16_len(_closing_suffix(open_stack))
                avail = max_length - buf_len - closing_overhead
                if avail <= 16:
                    raise ValueError("Tag nesting overhead exceeds Telegram chunk limit")

            if utf16_len(remaining) <= avail:
                buf.append(remaining)
                buf_len += utf16_len(remaining)
                break

            cut = _max_prefix_index_utf16(remaining, avail)
            split_at = remaining.rfind("\n\n", 0, cut + 1)
            if split_at <= 0:
                split_at = remaining.rfind("\n", 0, cut + 1)
            if split_at <= 0:
                split_at = remaining.rfind(" ", 0, cut + 1)
            if split_at <= 0:
                split_at = cut
            # Never split inside an HTML entity (&amp;, &lt;, &gt;, &quot;).
            amp_idx = remaining.rfind("&", max(0, split_at - 10), split_at)
            if amp_idx != -1:
                semi_idx = remaining.find(";", amp_idx, min(len(remaining), amp_idx + 12))
                if semi_idx != -1 and semi_idx >= split_at:
                    split_at = amp_idx if amp_idx > 0 else semi_idx + 1

            piece = remaining[:split_at]
            if piece:
                buf.append(piece)
                buf_len += utf16_len(piece)
            remaining = remaining[split_at:].lstrip("\n") if not open_stack or open_stack[-1][0] != "code" else remaining[split_at:].lstrip("\n")
            _flush()

    if buf:
        final_chunk = ("".join(buf) + _closing_suffix(open_stack)).strip("\n")
        if final_chunk and final_chunk != _opening_prefix(open_stack) + _closing_suffix(open_stack):
            chunks.append(final_chunk)

    return chunks or [""]


def format_telegram_messages(
    text: str,
    *,
    content_format: ContentFormat = ContentFormat.MARKDOWN,
    max_length: int = DEFAULT_TELEGRAM_CHUNK_LIMIT,
) -> list[FormattedChunk]:
    """Format channel-independent content into bounded Telegram HTML chunks with plain-text fallback."""
    effective_limit = max(256, min(int(max_length), TELEGRAM_MAX_MESSAGE_LENGTH))
    if not text:
        return [FormattedChunk(text="", parse_mode=None)]

    if content_format == ContentFormat.PLAIN_TEXT:
        return [
            FormattedChunk(text=piece, parse_mode=None)
            for piece in _split_plain_text(text, max_length=effective_limit)
        ]

    try:
        rendered_html = markdown_to_telegram_html(text)
        html_chunks = _split_telegram_html(rendered_html, max_length=effective_limit)
        validated: list[FormattedChunk] = []
        for chunk in html_chunks:
            if utf16_len(chunk) <= TELEGRAM_MAX_MESSAGE_LENGTH and validate_telegram_html(chunk):
                validated.append(FormattedChunk(text=chunk, parse_mode="HTML"))
            else:
                raise ValueError("Chunk failed post-split Telegram HTML validation")
        return validated
    except Exception:
        # Guaranteed safe plain-text fallback on any malformed/pathological input.
        return [
            FormattedChunk(text=piece, parse_mode=None)
            for piece in _split_plain_text(text, max_length=effective_limit)
        ]
