# Stratosphere

This is the public Stratosphere source snapshot. Operator-specific records and private history are not included. URLs and addresses in examples are placeholders.

Standalone programmatic remote control for your existing hosted personal and managed AI agents:
**Meta Muse**, **OpenAI Dots (×3)**, **Poke**, **Hark**, **Instinct**, and **Gemini** integrations (**Gemini Spark**, **Google GenAI Interactions / Antigravity**, and **Gemini Apps Web** — *currently under active development*; *Fasho remains blocked awaiting canonical product identification*).

Stratosphere talks directly to your actual hosted agents through a unified **CLI**, **HTTP API**, **Python SDK**, and **MCP server**. It is strictly a remote control layer — no orchestration, shared memory, task delegation, or LLM inference routing.

---

## 1. Install

Run the user-local installer once (no virtual environment activation or Docker required):

```bash
cd ~/Stratosphere
bash scripts/install.sh
```

This prepares the pinned local runtime, installs the persistent `systemd --user` services (sole runtime authority), and exposes `stratosphere` directly at `~/.local/bin/stratosphere`.

### Optional Provider Extras

Google's `google-genai` SDK is optional and only required if you use the **Google GenAI Interactions / Antigravity** provider (`google-genai-interactions`):

```bash
pip install '.[genai]'
```

---

## 2. Guided Setup

Launch the interactive connection setup wizard:

```bash
stratosphere setup
```

Or set up a specific provider directly (and resume anytime with `--resume`):

```bash
stratosphere setup muse            # Private profile-isolated Muse CLI (no public ingress needed)
stratosphere setup ingress         # Configure isolated Ocliv / HTTPS ingress
stratosphere setup dot-personal    # Dots Bridge OAuth pairing + subscription (or outbound native mode)
stratosphere setup dot-business-1
stratosphere setup dot-business-2
stratosphere setup poke            # Poke API key + account-scoped bidirectional MCP callback
stratosphere setup hark            # Shared Beeper Desktop setup + Google Messages/RCS sender discovery
stratosphere setup instinct        # Shared Beeper Desktop setup + chat/sender discovery
stratosphere setup spark           # Consumer Gemini Custom Connected App (OAuth 2.1 + MCP pull-queue)
stratosphere setup antigravity     # Google GenAI Interactions API (v1beta, default: antigravity-preview-09-2026)
stratosphere setup --resume
```

> **Note (Gemini Integrations — Under Development):** **Gemini Spark** (`gemini-spark`, consumer Connected App OAuth 2.1 + MCP pull-queue), **Google GenAI Interactions / Antigravity** (`google-genai-interactions`, outbound `google-genai` SDK `v1beta` remote managed agents), and **Gemini Apps Web** (`gemini-apps-web`) are distinct providers currently **under active development** with separate authentication, session persistence, and qualification workflows.

---

## 3. Everyday Usage

Use human-readable aliases (`muse`, `dot-personal`, `dot-business-1`, `dot-business-2`, `poke`, `hark`, `instinct`, `spark`, `antigravity`) — no internal UUIDs or venv paths needed:

```bash
# Check enrolled connections at a glance
stratosphere status

# Interactive terminal conversation (supports multiline """ and /switch <alias>)
stratosphere chat muse
stratosphere chat dot-personal

# Send a one-shot message or background remote interaction
stratosphere send dot-personal "Check on my pending tasks" --wait
stratosphere send poke "What do I have going on today?"
stratosphere send antigravity "Generate the first 20 Fibonacci numbers" --wait

# Continue a stateful remote environment conversation (reuses environment_id + previous_interaction_id)
stratosphere send antigravity "Now plot the sequence as chart.png" --conversation <conversation_id> --wait

# Poll, inspect durable remote sessions, or cancel eligible background interactions
stratosphere result antigravity <local_request_id>
stratosphere wait antigravity <local_request_id> --timeout 60
stratosphere sessions antigravity
stratosphere cancel antigravity <local_request_id>

# Inspect history, verify health, or diagnose/repair local infrastructure
stratosphere history muse
stratosphere verify muse --challenge
stratosphere doctor --json          # Read-only stages: installed, configured, reachable, verified
stratosphere doctor --fix

# Disable a single binding without affecting siblings, or issue narrowly scoped per-agent tokens
stratosphere disable dot-business-2 --reason "maintenance" --json
stratosphere tokens create pilot-runner --agent <agent_id> --scope dispatch --scope read_result --json
stratosphere tokens list --json
stratosphere tokens revoke <token_id> --json
```

> **Note (`muse-cli` vs `muse`):** Stratosphere's `meta-muse` adapter targets pinned `nikships/muse-cli` (personal Muse gateway protocol) with an isolated `HOME` profile under `~/.stratosphere/muse/<profile>`, not the separate `muse` (Muse Code) terminal coding CLI.

---

## 4. HTTP API & MCP Interface

- **Operational endpoints** (separated liveness vs. readiness vs. diagnostics):
  - `GET /v1/health` — process liveness (unauthenticated).
  - `GET /v1/ready` — core dependency readiness (SQLite WAL registry + encrypted credential store; returns `503` only on core dependency failure, never because an individual provider is disconnected).
  - `GET /v1/diagnostics` — operator-only subsystem and per-provider status summary.
  - `GET /v1/agents/{agent_id}/health` — individual provider/agent connection health.
- **Operator-only admin endpoints** (`STRATOSPHERE_API_TOKEN` or loopback; scoped tokens receive `403`):
  - `POST /v1/accounts/enroll`, `GET /v1/accounts`, `POST /v1/accounts/{account_id}/verify`, `POST /v1/accounts/{account_id}/disable`, `DELETE /v1/accounts/{account_id}`
  - `POST /v1/tokens`, `GET /v1/tokens`, `DELETE /v1/tokens/{token_id}` — issue, list (redacted), and revoke narrowly scoped `st_tok_*` tokens.
  - `GET /v1/operations/unresolved`, `POST /v1/operations/{local_request_id}/abandon`
- **Agent-scoped dispatch & result endpoints** (operator or `st_tok_*` token scoped to explicit `agent_id`s and `dispatch` / `read_result` / `read_health`):
  - `POST /v1/agents/{agent_id}/messages`, `GET /v1/agents/{agent_id}/results/{local_request_id}`, `POST /v1/agents/{agent_id}/results/{local_request_id}/wait`
  - `POST /v1/agents/{agent_id}/cancel` — cancel eligible remote background interactions (operator-only; returns `501` if unsupported by the provider).
  - `GET /v1/agents/{agent_id}/sessions` — inspect durable remote environment and interaction references without exposing credentials (operator-only).
- **MCP server** (`src/stratosphere/mcp/server.py`): exposes `list_accounts`, `verify_account`, `list_agents`, `inspect_agent`, `get_capabilities`, `send_message`, `get_result`, `wait_result`, `cancel_operation`, `inspect_sessions`, `get_messages`, `list_conversations`, `list_unresolved_operations`, `abandon_operation_local`, and `get_agent_status`.

---

## 5. Security & Operational Guarantees

- **Encrypted Credential Storage**: All provider secrets are stored locally in `~/.stratosphere/secrets/` (Fernet-encrypted, `0700`/`0600`) with compare-and-swap (CAS) generation checks. Credentials are never logged or returned in API/CLI/MCP payloads.
- **Thread-Safe WAL Persistence**: SQLite (`~/.stratosphere/stratosphere.db`) uses per-thread connections (`check_same_thread=True`), WAL mode, explicit `busy_timeout`, `PRAGMA foreign_keys=ON`, exclusive migration locking, and `BEGIN IMMEDIATE` transactions.
- **Centralized HTTP Authentication & Scoped Tokens**: Middleware and route dependencies share one strict `Bearer` parser with `secrets.compare_digest()`. `STRATOSPHERE_API_TOKEN` is strictly operator-only (never handed to agents or exposed via Ocliv); external coordinators use narrowly scoped `st_tok_*` tokens (stored as SHA-256 hashes in SQLite) restricted to explicit `agent_id`s and `dispatch`/`read_result`/`read_health` scopes.
- **Single-Binding Isolation**: Disabling one account (`stratosphere disable` / `POST /v1/accounts/{id}/disable`) blocks further dispatch on that binding immediately without deleting audit history or affecting other enrolled bindings.
- **OAuth 2.1 & CIMD Hardening**:
  - Mandatory `client_id` binding and client authentication on refresh-token grants (atomic single-use rotation).
  - Shared strict redirect URI validation across DCR and CIMD (rejecting embedded credentials, fragments, malformed IPv6 authorities, and unsafe schemes).
  - CIMD SSRF protection enforcing `ipaddress.is_global`, DNS connection pinning with original `Host` + TLS SNI, `trust_env=False`, and redirect rejection.
  - Per-publication DCR rate limiting, quota isolation, client revocation, and abandoned-client cleanup.
- **Fail-Closed Ingress & Isolated Ocliv Runtime**: Public callbacks and OAuth endpoints route through the hostname-routed ingress proxy (`127.0.0.1:8798`), blocking local control endpoints (`/v1/accounts`, `/v1/agents`, `/v1/operations/*`, `/v1/health`) with `HTTP 403`. Stratosphere uses its own isolated Ocliv runtime, config, resource files, and systemd unit prefix.
- **No Silent Retries on Ambiguous Remote Execution**: Network timeouts during remote dispatch record `indeterminate_delivery` rather than risking duplicate remote execution.

---

## 6. Standalone Pilot (`pilot/`) — Coordination Outside Stratosphere

Coordination stays strictly outside Stratosphere's transport layer. The self-contained `pilot/` package exercises multi-agent handoffs over Stratosphere's loopback HTTP API using a separate local SQLite queue and narrowly scoped `st_tok_*` tokens read from `0600` files or file descriptors:

- [pilot/run_pilot.py](pilot/run_pilot.py) — disposable project pilot (`--mode fixture` offline dry-run or `--mode stratosphere` live): reproduces baseline failing tests, requests a text-only unified diff from Muse (no shell access), validates allowed paths and applies only on a scratch branch via [pilot/patch_guard.py](pilot/patch_guard.py), runs acceptance checks, requires an independent reviewer verdict echoing `run_id` + `patch_sha256` on one exact line, sends a fixed-format handoff receipt to the coordinator Dot (zero raw peer speech), and stops at `awaiting_owner_merge_approval` (never auto-merges or pushes).
- [pilot/relay_once.py](pilot/relay_once.py) — opt-in, restart-safe single-pass nonce relay consuming versioned `kind="push"` envelopes from a source Dots Bridge (`AsyncBridgeClient.list_received`), persisting source receipt + per-destination legs atomically in SQLite before advancing the bridge consumer cursor.
- [pilot/project_once.py](pilot/project_once.py) & [pilot/completion.py](pilot/completion.py) — bounded project completion loop (see [pilot/COMPLETION.md](pilot/COMPLETION.md)).

---

## 7. Documentation & Qualification Status

- [docs/architecture.md](docs/architecture.md) — system architecture, persistence model, and provider transports.
- [docs/provider-capabilities.md](docs/provider-capabilities.md) — 5-state provider capability matrix (`Unsupported` / `Implemented` / `Tested` / `Live-qualified` / `Degraded`).
- [docs/gemini-interactions-architecture.md](docs/gemini-interactions-architecture.md) — Google GenAI Interactions / Antigravity integration design, prerequisites, preview constraints, and cost/execution notes.
- [docs/enrollment-runbook.md](docs/enrollment-runbook.md) and [docs/transports.md](docs/transports.md) — manual enrollment, deployment, rollback/revocation, and troubleshooting runbooks.
- [pilot/COMPLETION.md](pilot/COMPLETION.md) — pilot completion loop design and invariants.

> **Qualification Policy:** Automated tests cover all implemented providers, scoped tokens, concurrency, security boundaries, and the standalone pilot/relay suites, but no provider is marked **Live-qualified** until independent authenticated request/response evidence is captured against the live external provider.

## License

MIT (core). Pinned upstream components retain their respective licenses.
