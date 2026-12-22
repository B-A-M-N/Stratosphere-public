# Provider Capability Matrix

## Qualification States

| State | Meaning |
|---|---|
| **Unsupported** | Provider does not expose the operation |
| **Implemented** | Code exists |
| **Tested** | Automated integration tests pass |
| **Live-qualified** | Actual live provider operation has been demonstrated end-to-end |
| **Degraded** | Previously working live connection currently fails |

> **Policy:** No provider or operation is marked **Live-qualified** merely because credentials exist or a health endpoint returns successfully. Live qualification requires independent authenticated request/response evidence against the real external provider.

## Provider Matrix

| Provider | Accounts / Scope | `send` | `get_result` / `wait_result` | `history` | `conversations` | `events` | `cancel` | `attachments` | `invoke_native` | Live Qualification Status |
|---|---|---|---|---|---|---|---|---|---|---|
| `openai-dots` (Bridge × 3) | 3 isolated bridge instances (`personal`, `business-1`, `business-2`) | Tested | Tested | Unsupported | Unsupported | Unsupported | Unsupported | Unsupported | Implemented | Live qualification pending |
| `openai-dots` (Native) | Explicit `transport_mode="native"` outbound HTTPS | Tested | Tested | Tested | Unsupported | Unsupported | Unsupported | Unsupported | Implemented | Live qualification pending |
| `meta-muse` | Private profile-isolated Muse CLI | Tested | Tested | Tested | Tested | Unsupported | Unsupported | Unsupported | Implemented | Live qualification pending |
| `poke` | Inbound HTTP API + account-scoped MCP callback | Tested | Tested | Unsupported | Unsupported | Unsupported | Unsupported | Unsupported | Implemented | Live qualification pending |
| `hark` | Beeper Desktop API (Google Messages / RCS) | Tested | Tested | Tested | Tested | Unsupported | Unsupported | Unsupported | Implemented | Live qualification pending |
| `instinct` | Beeper Desktop API (messaging account + chat) | Tested | Tested | Tested | Tested | Unsupported | Unsupported | Unsupported | Implemented | Live qualification pending |
| `gemini-spark` | OAuth 2.1 + CIMD + StreamableHTTP MCP pull-queue | Tested | Tested | Unsupported | Unsupported | Unsupported | Unsupported | Unsupported | Implemented | External interop blocked (see `docs/GOOGLE-GEMINI-MCP-REPRO-REPORT-2026-12-15.md`) |
| `google-genai-interactions` | Google GenAI Interactions API (`v1beta`, default `antigravity-preview-09-2026`, optional `stratosphere[genai]`) | Tested | Tested | Unsupported | Tested | Unsupported | Tested | Unsupported | Tested | Live qualification pending (requires API key + preview agent access) |
| `gemini-apps-web` | Consumer Gemini Apps Web Tasks (opt-in isolated Chrome 156 / Playwright 1.57.0 worker, `2026-12-17.en-US.v1`) | Tested (`EMULATED`) | Tested (`EMULATED`) | Tested (`EMULATED`) | Tested (`EMULATED`) | Unsupported | Tested (`EMULATED`) | Unsupported | Tested (`EMULATED`) | Live qualification blocked/pending (terms/robots review + owner-authorized live canary + extra-usage OFF gate) |
| `fasho` | Stub only | Unsupported | Unsupported | Unsupported | Unsupported | Unsupported | Unsupported | Unsupported | Unsupported | Blocked (canonical product identity pending) |

## Notes

- **Security & Concurrency Hardening:** All automated suites cover thread-safe SQLite WAL concurrency, CIMD DNS-pinned SSRF protection, mandatory OAuth refresh client binding, shared redirect URI validation, per-publication DCR rate limiting/revocation/cleanup, centralized Bearer auth, and legacy Dots enrollment rejection.
- **Google GenAI Interactions API / Managed Agents (`google-genai-interactions`):** Implemented and locally tested with a dependency-injected mock SDK client across adapter, SQLite persistence, FastAPI service, MCP server, and CLI (`stratosphere setup antigravity`). Not yet live-qualified against Google's production endpoint. Strictly decoupled from `gemini-spark`; see [gemini-interactions-architecture.md](gemini-interactions-architecture.md).
- **Gemini Apps Web Tasks (`gemini-apps-web`):** Experimental opt-in adapter (`SupportLevel.EMULATED`, `QualificationStatus.IMPLEMENTED_NOT_LIVE`, evidence date `2026-12-17`, Chrome `156.0.8078.47`, Playwright `1.57.0`, locale `en-US`). Offline unit, registry, control-plane, Unix-socket IPC, and synthetic-HTML Playwright+Chrome tests pass. Unattended live execution remains blocked/unqualified pending Google terms/robots verification, owner-authorized interactive Chrome sign-in, and verified extra-usage OFF cost gate. Never invokes `agy`, Antigravity, Google GenAI Developer API, Gmail, or Spark MCP.
