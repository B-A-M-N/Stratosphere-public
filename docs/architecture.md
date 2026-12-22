# Architecture

## Overview

Stratosphere is a single deployable Python service providing unified multi-provider, multi-account agent orchestration with:

- **FastAPI HTTP API** (`src/stratosphere/service.py`):
  - Centralized HTTP Bearer authentication (`authenticate_request` / `extract_bearer_token`) shared by both middleware and route dependencies, using constant-time `secrets.compare_digest()` and rejecting missing `Bearer` schemes, malformed headers, and conflicting `Authorization` headers. Loopback-only access is preserved by default when `STRATOSPHERE_API_TOKEN` is unset.
  - Separated operational endpoints:
    - `/v1/health`: liveness (process is alive).
    - `/v1/ready`: core dependency readiness (SQLite registry + WAL accessibility and CredentialStore accessibility; returns HTTP 503 only on core dependency failure, never because an individual provider is disconnected).
    - `/v1/diagnostics`: authenticated subsystem and per-provider status summary.
    - `/v1/agents/{agent_id}/health`: individual provider/agent connection and transport status.
- **Typer CLI** (`src/stratosphere/cli/main.py`) and **interactive onboarding** (`src/stratosphere/onboarding.py`, `src/stratosphere/enrollment.py`).
- **Python client library** (`src/stratosphere/client.py`).
- **MCP server** (`src/stratosphere/mcp/server.py`, stdio FastMCP).
- **Thread-safe SQLite registry** (`src/stratosphere/registry.py`, `~/.stratosphere/stratosphere.db`):
  - Per-thread SQLite connections (`check_same_thread=True`, `isolation_level=None`) with `PRAGMA journal_mode=WAL`, `PRAGMA busy_timeout=15000`, `PRAGMA foreign_keys=ON`, and `PRAGMA synchronous=NORMAL`.
  - Explicit `BEGIN IMMEDIATE` transaction boundaries (`_transaction()`) for all multi-statement mutations, including atomic account deletion, OAuth revocation, OAuth code consumption, refresh-token rotation, approval-code rotation, and Spark task leasing.
  - Exclusive in-process and cross-process (`fcntl.flock`) initialization/migration locking.
- **Encrypted credential store** (`src/stratosphere/credentials.py`, `~/.stratosphere/secrets/`):
  - Fernet-encrypted JSON files with `0600` permissions and compare-and-swap (CAS) generation checks to prevent stale or post-disconnect writes.
- **Isolated Ocliv ingress & multi-listener proxy** (`src/stratosphere/ingress_proxy.py`):
  - Stratosphere-owned Ocliv runtime binary, configuration, systemd unit prefix, resource files (`--resource-file`), and narrowly scoped readiness probe tokens. Never mutates shared AgentGateway or Kontrol infrastructure.

## Adapter Contract

`AgentAdapter` (`src/stratosphere/adapters/base.py`) defines async operations:
`discover_accounts`, `authenticate`, `verify_account`, `discover_agents`, `capabilities`, `health`, `send`, `get_result`, `wait_result`, `history`, `conversations`, `events`, `invoke_native`. Optional operations raise `NotImplementedError`, which the HTTP API translates to HTTP `501`.

## Multi-Account Isolation

Accounts are first-class registry rows with unique `binding_id` and `external_account_id` constraints and independent encrypted credential references. There is no global active account; all operations route strictly by `agent_id -> account_id` and fail closed on cross-account access.

## Provider Transports

- **OpenAI Dots (`openai-dots`)**:
  - **Bridge transport** (default): Three independently configured Dots Bridge instances (`personal`, `business-1`, `business-2`) with account-scoped HTTP, OAuth, subscription/channel binding verification, and Ocliv resource-file handoff.
  - **Native transport**: Explicitly selectable (`transport_mode="native"`) outbound-only ChatGPT Dots HTTPS transport with JWT claim validation, cross-process refresh locking, and CAS credential generation checks.
  - Legacy token-only (`session_token`/`cookie`/`access_token` without `transport_mode="native"`) enrollment is rejected without persisting credentials.
- **Meta Muse (`meta-muse`)**:
  - Private profile-isolated Muse CLI transport under operator-owned profile directories (rejecting symlinks and path traversal).
- **Poke (`poke`)**:
  - Official inbound HTTP API paired with an account-scoped bidirectional JSON-RPC 2.0 MCP callback receiver (`/v1/callbacks/poke/{account_id}/mcp`).
- **Hark (`hark`)**:
  - Beeper Desktop API transport with Google Messages/RCS account binding, sender isolation, and delivery-state classification.
- **Instinct (`instinct`)**:
  - Beeper Desktop API transport with explicit messaging account/chat binding, sender isolation, and ambiguity-hazard tracking.
- **Gemini Spark (`gemini-spark`)**:
  - Consumer Gemini Custom Connected App integration using OAuth 2.1 (RFC 9728, RFC 8414, RFC 7591 DCR, RFC 7636 PKCE S256, RFC 8707 resource indicators, RFC 9207 `iss`), OAuth Client ID Metadata Documents (CIMD) with strict `ipaddress.is_global` + DNS-pinned SSRF protection (`src/stratosphere/cimd.py`), shared strict redirect URI validation (`validate_oauth_redirect_uri`), mandatory client binding on refresh tokens, per-publication DCR isolation/rate-limiting/revocation/cleanup, and StreamableHTTP MCP pull-queue (`poll_stratosphere_tasks`, `ack_stratosphere_task`, `reply_to_stratosphere`, `report_spark_status`).
  - *Note on external interoperability*: Google's consumer Gemini Connected App client currently stops after receiving the RFC 9728 401 challenge on unauthenticated `initialize` (reproduced identically against a reference FastMCP server; see `docs/GOOGLE-GEMINI-MCP-REPRO-REPORT-2026-12-15.md`). Authentication boundaries remain intact while this external blocker is tracked.
- **Google GenAI Interactions / Antigravity (`google-genai-interactions`)**:
  - Distinct outbound HTTPS integration using Google's official `google-genai` Python SDK (`v1beta`, optional extra `stratosphere[genai]`).
  - Persists remote agent sessions in `google_interaction_sessions` (`conversation_id -> google_agent_id, environment_id, last_completed_interaction_id`) and remote execution references (`remote_interaction_id`, `remote_environment_id`, `previous_interaction_id`, `remote_status`) on `operations`.
  - Supports remote environment provisioning (`environment="remote"`), stateful continuation (`previous_interaction_id` + `environment_id`), background polling (`interactions.get`), cancellation (`interactions.cancel` when exposed by the SDK), and decoupled `reset_context` / `reset_environment` via `invoke_native`.
  - Never conflated with `gemini-spark` (consumer Connected App OAuth/MCP). See [gemini-interactions-architecture.md](gemini-interactions-architecture.md) for prerequisites, preview-agent constraints, and cost/execution uncertainty.
- **Fasho (`fasho`)**:
  - Stub only; blocked pending canonical product identification.

## Distinction: Gemini Spark vs. Google Gemini Interactions API (Managed Agents)

Stratosphere's `gemini-spark` adapter targets **consumer Gemini Custom Connected Apps** (inbound OAuth 2.1 + MCP pull-queue). It is architecturally distinct from **Google's Gemini Interactions API / Managed Agents** (`google-genai` SDK `v1beta`: `client.interactions.create(...)` invoking remote agents such as `antigravity-preview-09-2026` or saved custom agents).

See [gemini-interactions-architecture.md](gemini-interactions-architecture.md) for the architectural design of integrating the Gemini Interactions API as a separate provider (`gemini-interactions`) without conflating it with `gemini-spark`.
