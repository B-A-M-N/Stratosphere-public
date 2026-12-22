# Transport Setup, Enrollment, and Qualification Guide

Stratosphere is a standalone programmatic remote control for existing hosted personal and ephemeral AI agents.

Intended host: Pop!_OS workstation (`192.0.2.155` — treated as the intended target host, not assumed to be a verified running endpoint until explicitly checked via `stratosphere doctor --json`).

Current operational target:
- **OpenAI Dots**: Doobie + independently paired Dot bindings (`dot-personal`, `dot-business-1`, `dot-business-2`), each on its own isolated `dots-bridge` instance, API key, consumer ID, and subscription ID.
- **Meta Muse**: 1 explicitly selected personal Muse integration (`primary`) backed by pinned `nikships/muse-cli`.

> **Important — `muse-cli` vs `muse` (Muse Code):**
> Do **not** confuse the installed `/home/operator/.local/bin/muse` binary (**Muse Code**, an interactive terminal coding agent) with pinned `nikships/muse-cli` (`.venv-dots-bridge/bin/muse-cli`, which speaks the personal Muse gateway protocol for `status`, `send`, `history`, and `threads`). Stratosphere's `meta-muse` adapter targets pinned `muse-cli` (or an operator-configured `STRATOSPHERE_MUSE_CLI` binary matching that contract) with an isolated `HOME` profile under `~/.stratosphere/muse/<profile>`.

## 1. Reproducible Installation

From a fresh checkout on Linux with Python 3.12:

```bash
bash scripts/setup-transports.sh
```

What this does (idempotently):
1. Clones and verifies exact pinned upstream revisions into gitignored `research/upstream/`:
   - `uezo/dots-bridge` at `46010a7bd840ae673cccf432d321e53732243152`
   - `nikships/muse-cli` at `65a8e245e5240698620384f6d42b786276665c34`
2. Builds `.venv-dots-bridge` (gitignored) with `dots-bridge`, `muse-cli`, and `stratosphere[dev]`.
3. Initializes three private (`0700` / `0600`) Dots Bridge runtime configs under `~/.stratosphere/dots-bridges/`:
   - `dot-personal` (`http://127.0.0.1:8771`)
   - `dot-business-1` (`http://127.0.0.1:8772`)
   - `dot-business-2` (`http://127.0.0.1:8773`)
4. Writes `~/.stratosphere/trusted_bridges.json` (`0600`) so Stratosphere enforces fail-closed trusted bridge destinations.
5. Prepares one private (`0700`) Muse profile at `~/.stratosphere/muse/primary`.

### Why `muse-cli` instead of `muse-gadget-sdk`?
Inspection of `facebookincubator/muse-gadget-sdk` (`linux/README.md`) confirms it is a Bluetooth-paired device daemon that allows Muse to execute commands *on your Linux machine*, not a programmatic client for sending chat prompts to your Muse agent or reading conversation history. `nikships/muse-cli` speaks the Muse gateway protocol directly (HTTPS auth + Noise-XX WebSocket) and provides JSON `status`, `send`, `history`, and `threads` commands. Upstream `muse-cli` reads `~/.config/muse-cli` via `HOME`, so Stratosphere isolates the operator-owned profile by setting `HOME=~/.stratosphere/muse/primary`.

## 2. OpenAI Dots — Human Pairing and Enrollment

Stratosphere does **not** require raw ChatGPT browser session tokens for Dots. Each Dot uses its own `dots-bridge` instance, API key, and MCP Events subscription.

### Step A: Configure Public HTTPS MCP Origin (Owner Authorization Required)
Each Dots Bridge keeps its local application API on `127.0.0.1:<port>` (`8771`, `8772`, `8773`). To receive MCP Events callbacks from OpenAI Dots, each bridge requires a separate public HTTPS origin (`public_base_url` in its `bridge.toml`) pointing to its local port via your authorized reverse proxy/ingress (never exposed automatically).

1. Edit `~/.stratosphere/dots-bridges/<instance>/bridge.toml`:
   - Set `public_base_url = "https://<your-authorized-origin>"`
   - Set `redirect_uri = "<exact callback shown by OpenAI Dot plugin registration>"`
2. Re-run `bash scripts/setup-transports.sh` to refresh `~/.stratosphere/trusted_bridges.json` without overwriting keys.

### Step B: Start Bridges and Pair Each OpenAI Account
```bash
bash scripts/dots-bridges.sh start
bash scripts/dots-bridges.sh status
```

Pair each OpenAI account separately with its dedicated bridge's `/mcp` endpoint (`https://<origin>/mcp`) using the `owner_key` from that instance's `bridge.toml`.

### Step C: Discover Authenticated Subscription IDs
```bash
bash scripts/dots-bridges.sh subscriptions
```
This queries each bridge's authenticated `GET /api/subscriptions` endpoint so you know the exact `subscription_id` and `channel` for each instance.

### Step D: Enroll and Verify in Stratosphere
For each of `dot-personal`, `dot-business-1`, and `dot-business-2`, enroll using a private JSON file (never committed to Git):

```bash
.venv-dots-bridge/bin/stratosphere login openai-dots --alias dot-personal --credentials-file /tmp/dot-personal.json --json
```
Where `/tmp/dot-personal.json` contains:
```json
{
  "bridge_url": "http://127.0.0.1:8771",
  "bridge_api_key": "<api_key from ~/.stratosphere/dots-bridges/dot-personal/bridge.toml>",
  "consumer_id": "stratosphere-dot-personal",
  "subscription_id": "<id from dots-bridges.sh subscriptions>",
  "channel": "default"
}
```
Delete the temporary JSON file after enrollment. Verify and run a harmless correlated qualification challenge:
```bash
.venv-dots-bridge/bin/stratosphere verify <account_id> --challenge --timeout 60 --json
```

## 3. Meta Muse — Human Authentication and Enrollment

### Linux Authentication Prerequisites
Inspection of pinned `muse-cli` (`src/muse_cli/browsers.py`) shows that on Linux:
- Direct Chromium cookie decryption is macOS-only.
- `muse-cli auth export` reads **Firefox** profiles from `$HOME/.mozilla/firefox` (or Snap/Flatpak Firefox paths), or uses **Chrome via `agent-browser`** (`npm i -g agent-browser`).
- Because Stratosphere isolates Muse state under `HOME="$HOME/.stratosphere/muse/primary"`, running `muse-cli auth export` with overridden `HOME` will not see your normal `~/.mozilla/firefox` profile directly.

Recommended Linux procedure:
1. Log in at `https://muse.ai/` in Firefox, export once with your normal `HOME`, and move the cookies file into the isolated Stratosphere profile (mode `600`):
```bash
.venv-dots-bridge/bin/muse-cli auth export --browser firefox
mv "$HOME/.config/muse-cli/cookies.txt" "$HOME/.stratosphere/muse/primary/.config/muse-cli/cookies.txt"
chmod 600 "$HOME/.stratosphere/muse/primary/.config/muse-cli/cookies.txt"
HOME="$HOME/.stratosphere/muse/primary" .venv-dots-bridge/bin/muse-cli status
```
2. Enroll in Stratosphere (binding to the trusted profile name `primary`):
```bash
printf '{"muse_profile": "primary"}' | .venv-dots-bridge/bin/stratosphere login meta-muse --alias muse-primary --json
```
3. Verify connectivity and run a harmless qualification challenge:
```bash
.venv-dots-bridge/bin/stratosphere verify <account_id> --challenge --timeout 60 --json
```

## 4. Poke — Bidirectional Enrollment and MCP Callback

Poke supports bidirectional programmatic control by combining the official inbound API (`POST /api/v1/inbound/api-message`) with Stratosphere's account-scoped JSON-RPC 2.0 MCP callback (`/v1/callbacks/poke/{account_id}/mcp`, adapted from `f/poke-tui`).

1. Generate a V2 API key at `https://poke.com/kitchen/api-keys`.
2. Enroll in Stratosphere:
```bash
printf '{"api_key": "<POKE_API_KEY>", "callback_enabled": true}' | .venv-dots-bridge/bin/stratosphere login poke --alias poke-primary --json
```
3. Expose `/v1/callbacks/poke/<account_id>/mcp` over an authorized HTTPS origin or `PokeTunnel` with the account's Bearer `callback_token` so Poke can call `reply_to_stratosphere`.
4. Verify and run a qualification challenge:
```bash
.venv-dots-bridge/bin/stratosphere verify <account_id> --challenge --timeout 60 --json
```

## 5. Programmatic Control Commands (Verified Against `stratosphere --help`)

All commands support `--json` and return nonzero exit status on rejected or failed operations. Run `.venv-dots-bridge/bin/stratosphere --help` for the authoritative command list.

```bash
# List enrolled accounts and discovered agents
.venv-dots-bridge/bin/stratosphere accounts --json
.venv-dots-bridge/bin/stratosphere agents --json

# Read-only diagnostics (distinguishes installed, configured, reachable, and verified without sending messages)
.venv-dots-bridge/bin/stratosphere doctor --json
.venv-dots-bridge/bin/stratosphere status <agent_id> --json

# Send a message (fire-and-queue or bounded --wait)
.venv-dots-bridge/bin/stratosphere send <agent_id> "Hello" --json
.venv-dots-bridge/bin/stratosphere send <agent_id> "Hello" --wait --timeout 60 --json

# Retrieve or wait for correlated response by local_request_id
.venv-dots-bridge/bin/stratosphere result <agent_id> <local_request_id> --json
.venv-dots-bridge/bin/stratosphere wait <agent_id> <local_request_id> --timeout 60 --json

# Muse history and side-chat threads
.venv-dots-bridge/bin/stratosphere history <muse_agent_id> --limit 20 --json
.venv-dots-bridge/bin/stratosphere conversations <muse_agent_id> --json

# Inspect or locally abandon stuck/unresolved operations (never claims remote cancellation)
.venv-dots-bridge/bin/stratosphere unresolved --json
.venv-dots-bridge/bin/stratosphere abandon <local_request_id> --reason "timed out" --json
.venv-dots-bridge/bin/stratosphere send <agent_id> "Hello" --override-unresolved --json

# Disable a single binding without affecting other bindings, or disconnect completely
.venv-dots-bridge/bin/stratosphere disable <account_id_or_alias> --reason "maintenance" --json
.venv-dots-bridge/bin/stratosphere disconnect <account_id_or_alias> --json
```

### Private HTTP Admin Surface vs Narrowly Scoped Dispatch Tokens

- Keep the Stratosphere HTTP service bound to `127.0.0.1:8799`. **Never** expose `/v1/accounts/*`, `/v1/tokens/*`, `/v1/diagnostics`, or other admin routes via Ocliv or any public reverse proxy.
- `STRATOSPHERE_API_TOKEN` is an **operator-only** service-wide credential. **Never** hand `STRATOSPHERE_API_TOKEN` to agents or external coordinators.
- For an external coordinator (such as the disposable project pilot), issue a narrowly scoped per-agent token that can only dispatch and read results for explicitly listed `agent_id`s (and receives `403` on all enrollment, verification, disable, deletion, and token-management routes):

```bash
# Operator-only: issue a scoped token for specific agents
.venv-dots-bridge/bin/stratosphere tokens create pilot-runner \
  --agent <dot_agent_id> --agent <muse_agent_id> \
  --scope dispatch --scope read_result --scope read_health --json

# List (redacted) or revoke scoped tokens
.venv-dots-bridge/bin/stratosphere tokens list --json
.venv-dots-bridge/bin/stratosphere tokens revoke <token_id> --json
```

## 6. Hark (RCS) & Instinct (iMessage/WhatsApp/SMS/RCS) — Concrete Beeper Desktop API v1

Both **Hark** and **Instinct** connect directly to the real **Beeper Desktop API v1** (`http://127.0.0.1:23373`, Bearer token from **Beeper Desktop → Settings → Developers**):
- `GET /v1/chats/{chatID}` — verifies exact chat, messaging account, and network (`Google Messages`/`RCS` for Hark; `iMessage`/`WhatsApp`/`SMS`/`RCS` for Instinct).
- `POST /v1/chats/{chatID}/messages` — queues message (`pendingMessageID`).
- `GET /v1/chats/{chatID}/messages/{messageID}` — confirms network delivery.
- `GET /v1/chats/{chatID}/messages` — retrieves sender-verified inbound replies and history.

Enroll Hark (RCS) or Instinct:
```bash
printf '{"beeper_token": "<TOKEN>", "chat_id": "<CHAT_ID>", "expected_sender_id": "<AGENT_SENDER_ID>"}' \
  | .venv-dots-bridge/bin/stratosphere login hark --alias hark-rcs --json

printf '{"beeper_token": "<TOKEN>", "chat_id": "<CHAT_ID>", "expected_sender_id": "<AGENT_SENDER_ID>"}' \
  | .venv-dots-bridge/bin/stratosphere login instinct --alias instinct-imsg --json
```

## 7. Gemini Spark — OAuth 2.1 Custom Connected App (StreamableHTTP MCP)

Stratosphere implements the full OAuth 2.1 discovery, dynamic client registration (RFC 7591), RFC 8707 resource binding, and PKCE `S256` browser consent authorization-code flow (RFC 7636) with transactional SQLite grant/token storage required by consumer Gemini Spark Custom Connected Apps:
- `GET /.well-known/oauth-protected-resource` (RFC 9728)
- `GET /.well-known/oauth-authorization-server` (RFC 8414)
- `POST /v1/oauth/spark/register`
- `GET /v1/oauth/spark/authorize` (renders HTML consent form for standard OAuth parameters) & `POST /v1/oauth/spark/authorize` (consumes single-use `consent_nonce` and rotates the account's `oauth_approval_code`)
- `POST /v1/oauth/spark/token` (atomic single-use code exchange and atomic refresh-token rotation) & `POST /v1/oauth/spark/revoke`
- `POST /v1/callbacks/spark/{account_id}/mcp` (exposing `poll_stratosphere_tasks`, `ack_stratosphere_task`, `reply_to_stratosphere`, `report_spark_status`)

Set `STRATOSPHERE_PUBLIC_BASE_URL="https://<your-authorized-origin>"` on the Stratosphere service so OAuth metadata never relies on untrusted `Host` headers.

Enroll Spark:
```bash
printf '{}' | .venv-dots-bridge/bin/stratosphere login gemini-spark --alias spark-main --json
```
Then add `https://<your-authorized-origin>/v1/callbacks/spark/<account_id>/mcp` under Gemini **Settings & help → Connected Apps → Add a custom app**. When Gemini opens the browser authorization screen, select your enrolled Spark `account_id` and enter its one-time `oauth_approval_code` from your local credential store (note: Google does not expose an inbound webhook push API for consumer Spark; instructions are pull-leased by Spark).

If Spark acknowledges a task (`ack_stratosphere_task`) and later fails to reply, operators can inspect acknowledged unresolved tasks (`list_acknowledged_unresolved`) and explicitly requeue one (`authorize_retry`) via native invocation without automatic duplicate execution.

## 8. Rollback and Revocation Checklist

Use this checklist to isolate, disable, or revoke any single binding or token without disturbing other agents:

1. **Disable one binding immediately (preserves audit history, leaves other bindings working):**
   ```bash
   .venv-dots-bridge/bin/stratosphere disable <account_id_or_alias> --reason "revoking binding" --json
   ```
   Verify with `.venv-dots-bridge/bin/stratosphere doctor --json` that the target binding shows `configured: false, verified: false` while sibling bindings remain unaffected.
2. **Revoke any scoped coordinator/agent HTTP tokens:**
   ```bash
   .venv-dots-bridge/bin/stratosphere tokens list --json
   .venv-dots-bridge/bin/stratosphere tokens revoke <token_id> --json
   ```
3. **Remove local credentials for a binding (full local disconnect):**
   ```bash
   .venv-dots-bridge/bin/stratosphere disconnect <account_id_or_alias> --json
   ```
4. **Provider-side revocation (owner action):**
   - **OpenAI Dots**: Stop the dedicated bridge (`bash scripts/dots-bridges.sh stop <instance>`), rotate `api_key` / `owner_key` in `~/.stratosphere/dots-bridges/<instance>/bridge.toml`, and remove the plugin/subscription inside the OpenAI account. Do **not** touch Doobie's separate subscription.
   - **Meta Muse**: Remove `~/.stratosphere/muse/primary/.config/muse-cli/cookies.txt` and log out of the dedicated Muse session in the browser.
5. **Emergency service halt (local host only):**
   ```bash
   systemctl --user stop stratosphere.service stratosphere-ingress-proxy.service
   bash scripts/dots-bridges.sh stop
   ```

## 9. Remaining External Blockers
- **Fasho (`fasho`)**: Blocked on product identification (no hosted personal AI agent named "Fasho" found across GitHub, PyPI, or Crosswalk; requires owner-supplied canonical URL or product name).
- **Live provider qualification**: Requires owner-authorized OAuth/pairing/API-key/Beeper enrollment for Dots (×3), Muse (×1), Poke, Hark, Instinct, and Gemini Spark.
