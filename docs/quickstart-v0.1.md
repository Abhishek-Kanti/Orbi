# Orbi v0.1 — Local Windows Quickstart

Run Orbi v0.1 completely locally on Windows with PostgreSQL, OpenFGA, persistent memory, ADR-004 human approvals, Playwright Chromium browser automation (`MOD-13`), and the standalone Windows Companion (`MOD-14`: Native → UIA → Vision).

---

## 1. Prerequisites

- Windows 10/11
- Docker Desktop (for local PostgreSQL + OpenFGA)
- Python 3.12+ and `uv` (or `pip`)

Install dependencies into `.venv` and install Chromium for browser automation:

```powershell
uv pip install --python .venv\Scripts\python.exe -e ".[dev]"
.venv\Scripts\playwright.exe install chromium
```

---

## 2. Start Local Spine & Run Migrations

Start PostgreSQL (`127.0.0.1:54329`) and OpenFGA (`127.0.0.1:8080`):

```powershell
docker compose up -d --wait orbi-postgres orbi-openfga
.venv\Scripts\alembic.exe upgrade head
```

Expected Alembic head: `0018_local_channel_support`.

---

## 3. Configure `.env`

Copy `.env.example` to `.env` and configure your chosen model provider (local Ollama, Gemini, or Cohere) and optional capabilities:

```dotenv
# Local Memory Profile (enabled by default in .env.example)
ORBI_LOCAL_MEMORY_PROFILE=true

# Human-in-the-loop ADR-004 Approvals (required before enabling mutating browser/desktop actions)
ORBI_ALLOW_SENSITIVE_TOOL_APPROVALS=true
ORBI_APPROVAL_HMAC_SECRET=<at-least-16-chars-strong-random-secret>

# Optional Local API Bearer Token (recommended; mandatory if ORBI_API_HOST is non-loopback)
ORBI_LOCAL_API_TOKEN=<optional-local-bearer-token>

# Optional MOD-13 Browser Automation (Playwright Chromium)
ORBI_BROWSER_TOOLS_ENABLED=true
ORBI_BROWSER_HEADLESS=true
# ORBI_BROWSER_ALLOWED_DOMAINS=example.com,docs.python.org

# Optional MOD-14 Windows Companion (Zone 3 standalone process)
ORBI_WINDOWS_COMPANION_ENABLED=true
ORBI_WINDOWS_COMPANION_URL=http://127.0.0.1:8765
ORBI_WINDOWS_COMPANION_SECRET=<at-least-16-chars-shared-hmac-secret>
```

---

## 4. Start Orbi & Chat Locally

### Terminal 1 (Optional — only if `ORBI_WINDOWS_COMPANION_ENABLED=true`): Start Standalone Windows Companion

```powershell
$env:ORBI_WINDOWS_COMPANION_SECRET = "<same-shared-hmac-secret>"
.venv\Scripts\orbi-companion.exe --host 127.0.0.1 --port 8765 --allowed-apps "notepad.exe,calc.exe"
```

To enable Tier-3 Controlled Vision fallback with local Ollama:

```powershell
.venv\Scripts\orbi-companion.exe --host 127.0.0.1 --port 8765 --allowed-apps "notepad.exe,calc.exe" --vision-provider ollama --vision-model qwen2.5vl:7b --vision-min-confidence 0.85
```

*(External vision providers `openai_compatible` and `google_genai` stay blocked fail-closed unless both `--vision-allow-external` and `ORBI_WINDOWS_VISION_API_KEY` are explicitly set.)*

### Terminal 2: Start Orbi Core

```powershell
.venv\Scripts\orbi.exe serve
# or simply:
.venv\Scripts\orbi.exe
```

### Terminal 3: Check Health & Chat

```powershell
.venv\Scripts\orbi.exe status
.venv\Scripts\orbi.exe chat
# Or send a single message non-interactively:
.venv\Scripts\orbi.exe chat -m "What time is it?"
```

When a sensitive browser or desktop action requires approval, `orbi chat` displays the tool name, version, target resource, sanitized arguments, and expiry, prompting you to **Approve** or **Reject** before execution proceeds.
