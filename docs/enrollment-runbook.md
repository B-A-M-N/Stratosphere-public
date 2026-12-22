# Stratosphere — Operational Enrollment & Live Qualification Runbook

This runbook documents the persistent `systemd --user` services, fail-closed restricted public ingress proxy, secure credential workflows (no literal secrets in shell commands), and step-by-step operator enrollment + live qualification for all 8 target agent connections.

> **Security invariant**: NEVER expose the unrestricted Stratosphere control API (`/v1/accounts`, `/v1/agents`, `/v1/operations`, `/v1/health`) or Dots application API (`/api/*`, `/health`) to the public internet. Point any authorized public tunnel (`cloudflared`, `tailscale`, or `ngrok`) **strictly** at the fail-closed hostname-routed ingress proxy on `http://127.0.0.1:8798`.

> **Service authority**: Use `systemd --user` (`stratosphere-*.service`) as the sole operational authority for the Dots Bridges and Stratosphere services; do not launch competing manual `dots-bridges.sh start` processes while the systemd units are active.

---

## 1. Persistent Local Services (`systemd --user`)

Install and enable all 5 persistent background services (with `Linger=yes` on this host):
```bash
bash scripts/install-systemd-services.sh
```
This manages:
- `stratosphere-dot-personal.service` (`127.0.0.1:8771`)
- `stratosphere-dot-business-1.service` (`127.0.0.1:8772`)
- `stratosphere-dot-business-2.service` (`127.0.0.1:8773`)
- `stratosphere.service` (`127.0.0.1:8799`, local control & callback server; private `0600` env at `~/.stratosphere/service.env`)
- `stratosphere-ingress-proxy.service` (`127.0.0.1:8798`, fail-closed public route allowlist proxy)

Check status at any time:
```bash
systemctl --user status \
  stratosphere-dot-personal stratosphere-dot-business-1 stratosphere-dot-business-2 \
  stratosphere stratosphere-ingress-proxy
```

---

## 2. Hostname-Routed Restricted Public Ingress (`127.0.0.1:8798`)

Pinned upstream `dots-bridge` requires `public_base_url` to be a pure HTTPS origin with **no path prefix** and derives its OAuth protected resource as `<origin>/mcp`. Therefore, `stratosphere-ingress-proxy.service` (`src/stratosphere/ingress_proxy.py`) routes **by exact configured `Host` header** across 4 distinct HTTPS hostnames (rejecting unknown hosts, non-allowlisted paths, and traversal with `HTTP 403`):

| Public Hostname Env Var | Loopback Target | Allowed Public Routes ONLY | Explicitly Blocked (`HTTP 403`) |
|---|---|---|---|
| `STRATOSPHERE_INGRESS_HOST` | `127.0.0.1:8799` | `/.well-known/oauth-protected-resource`, `/.well-known/oauth-authorization-server`, `/v1/oauth/spark/{register,authorize,token,revoke}`, `/v1/callbacks/{spark,poke}/<account_id>/mcp` | `/v1/accounts`, `/v1/agents`, `/v1/operations/*`, `/v1/health`, `/v1/ready` |
| `STRATOSPHERE_DOT_PERSONAL_HOST` | `127.0.0.1:8771` | `/.well-known/oauth-authorization-server`, `/.well-known/oauth-protected-resource/mcp`, `/authorize`, `/consent`, `/token`, `/revoke`, `/mcp` | `/api/*`, `/health` |
| `STRATOSPHERE_DOT_BUSINESS_1_HOST` | `127.0.0.1:8772` | Same exact FastMCP OAuth + `/mcp` allowlist | `/api/*`, `/health` |
| `STRATOSPHERE_DOT_BUSINESS_2_HOST` | `127.0.0.1:8773` | Same exact FastMCP OAuth + `/mcp` allowlist | `/api/*`, `/health` |
| **Meta Muse / Hark / Instinct** | Local only | **None** (no public ingress required) | — |

A ready-to-use 4-hostname Cloudflare Tunnel template pointing exclusively to `http://127.0.0.1:8798` is generated at `~/.stratosphere/cloudflared-ingress.example.yml`. Configure your 4 authorized hostnames in `~/.stratosphere/service.env`, then run:
```bash
systemctl --user restart stratosphere stratosphere-ingress-proxy
```

---

## 3. Enrollment Sequence (No Literal Secrets in Shell Commands)

### 1. Meta Muse × 1 (`primary`) — Start Here (No Public Ingress Needed)

1. **Operator action**: Log in at `https://muse.ai/` in Firefox on this machine, then export cookies into the isolated Stratosphere profile:
   ```bash
   .venv-dots-bridge/bin/muse-cli auth export --browser firefox
   mv "$HOME/.config/muse-cli/cookies.txt" "$HOME/.stratosphere/muse/primary/.config/muse-cli/cookies.txt"
   chmod 600 "$HOME/.stratosphere/muse/primary/.config/muse-cli/cookies.txt"
   HOME="$HOME/.stratosphere/muse/primary" .venv-dots-bridge/bin/muse-cli status
   ```
2. Enroll and qualify:
   ```bash
   .venv-dots-bridge/bin/stratosphere login meta-muse --alias muse-primary --interactive --json
   .venv-dots-bridge/bin/stratosphere verify <account_id> --challenge --timeout 60 --json
   ```

---

### 2–4. OpenAI Dots × 3 (`dot-personal`, `dot-business-1`, `dot-business-2`)

1. **Operator action**: Configure 3 distinct HTTPS origins (e.g. `https://dot-personal.<domain>`, `https://dot-business-1.<domain>`, `https://dot-business-2.<domain>`) forwarding to `http://127.0.0.1:8798`, set `STRATOSPHERE_DOT_*_HOST` in `~/.stratosphere/service.env`, set each bridge's `public_base_url` (origin only, no path) and `redirect_uri` in `~/.stratosphere/dots-bridges/<instance>/bridge.toml`, and reload via `systemd --user`:
   ```bash
   bash scripts/setup-transports.sh
   systemctl --user restart stratosphere-dot-personal stratosphere-dot-business-1 stratosphere-dot-business-2 stratosphere-ingress-proxy
   ```
2. **Operator action**: Pair each OpenAI account separately with its dedicated `https://<dot-hostname>/mcp` endpoint using its `owner_key` from `bridge.toml`.
3. Enroll directly from `bridge.toml` + authenticated `/api/subscriptions` (no manual JSON file required):
   ```bash
   .venv-dots-bridge/bin/stratosphere provision dots-enroll dot-personal --json
   .venv-dots-bridge/bin/stratosphere provision dots-enroll dot-business-1 --json
   .venv-dots-bridge/bin/stratosphere provision dots-enroll dot-business-2 --json
   ```
4. Qualify each Dot:
   ```bash
   .venv-dots-bridge/bin/stratosphere verify <account_id> --challenge --timeout 60 --json
   ```

---

### 5. Poke (Bidirectional Inbound API + Account-Scoped MCP Callback)

1. **Operator action**: Create a Poke V2 API key at `https://poke.com/kitchen/api-keys`.
2. Enroll interactively (hidden API key prompt, never saved in shell history):
   ```bash
   .venv-dots-bridge/bin/stratosphere login poke --alias poke-primary --interactive --json
   ```
3. Retrieve the callback MCP URL and Bearer token via local provisioning:
   ```bash
   .venv-dots-bridge/bin/stratosphere provision poke-callback <account_id> --public-base-url "https://<your-authorized-origin>"
   ```
4. **Operator action**: Register the printed MCP callback URL and Bearer token in Poke, then qualify:
   ```bash
   .venv-dots-bridge/bin/stratosphere verify <account_id> --challenge --timeout 60 --json
   ```

---

### 6–7. Hark (RCS) & Instinct (iMessage / WhatsApp / SMS / RCS) — Beeper Desktop API v1

Beeper Desktop is installed locally at `~/.local/bin/beeper-desktop.AppImage` (via `bash scripts/install-beeper-linux.sh`).

1. **Operator action**: Launch `~/.local/bin/beeper-desktop.AppImage`, sign in, connect Google Messages (RCS for Hark) and your Instinct messaging channel, and enable **Settings → Developers → Desktop API** (`http://127.0.0.1:23373`).
2. Enroll interactively (hidden token prompt):
   ```bash
   .venv-dots-bridge/bin/stratosphere login hark --alias hark-rcs --interactive --json
   .venv-dots-bridge/bin/stratosphere login instinct --alias instinct-primary --interactive --json
   ```
3. Qualify both:
   ```bash
   .venv-dots-bridge/bin/stratosphere verify <hark_account_id> --challenge --timeout 60 --json
   .venv-dots-bridge/bin/stratosphere verify <instinct_account_id> --challenge --timeout 60 --json
   ```

---

### 8. Gemini Spark (OAuth 2.1 Custom Connected App)

1. Enroll Spark locally:
   ```bash
   .venv-dots-bridge/bin/stratosphere login gemini-spark --alias spark-main --interactive --json
   ```
2. Retrieve the MCP Connected App URL and one-time owner approval code:
   ```bash
   .venv-dots-bridge/bin/stratosphere provision spark-approval <account_id> --public-base-url "https://<your-authorized-origin>"
   ```
3. **Operator action**: Add the printed MCP URL in Gemini (**Settings & help → Connected Apps → Add a custom app**) and complete the browser consent screen with the printed one-time Owner Approval Code.
4. Qualify:
   ```bash
   .venv-dots-bridge/bin/stratosphere verify <account_id> --challenge --timeout 60 --json
   ```

---

### Blocked: Fasho (`fasho`)

Remains blocked on canonical product identification.
