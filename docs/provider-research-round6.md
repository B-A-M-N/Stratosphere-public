# Provider Integration Research & Capability Matrix (Round 6)

Date: December 6, 2026

Stratosphere is strictly a standalone programmatic remote control for existing hosted personal and ephemeral AI agents. Grok Bot is explicitly excluded.

## 1. Provider Status Summary

| Provider | Verified Product | Selected Transport | Bidirectional? | Status | Genuine External Blockers |
|---|---|---|---|---|---|
| **OpenAI Dots × 3** | ChatGPT Dots (MCP Events) | Pinned `uezo/dots-bridge` (`46010a7bd840ae673cccf432d321e53732243152`) | Yes (HTTP `/api/messages` + MCP Events webhook + `reply_to_app`) | Implemented & upstream-qualified (3-instance worker suite) | Live owner OAuth pairing + authorized public HTTPS MCP origin per Dot. Native conversation history & attachments are not exposed by MCP Events (complementary `beeper/chatgpt-dots` may be added later if needed). |
| **Meta Muse × 1** | Personal Muse agent (`muse.ai`) | Pinned `nikships/muse-cli` (`65a8e245e5240698620384f6d42b786276665c34`) with isolated `HOME` profile | Yes (`status`, `send`, `history`, `threads` over HTTPS + Noise-XX WS) | Implemented & CLI-contract tested | Live owner browser auth export on Linux (see Linux Firefox / `agent-browser` note in `docs/transports.md`). `muse-gadget-sdk` confirmed to be a BLE Linux gadget daemon (Muse controlling host), not a chat client. |
| **Poke** | Poke (`poke.com`, The Interaction Company of California) | Official `POST /api/v1/inbound/api-message` + `GET /api/v1/user/profile` + Stratosphere JSON-RPC 2.0 MCP callback (`/v1/callbacks/poke/{account_id}/mcp`, adapted from `f/poke-tui`) | Yes (inbound API + `reply_to_stratosphere` MCP callback tool) | Implemented & contract-tested | Live owner Poke V2 API key + authorized HTTPS/tunnel reachability for `/v1/callbacks/poke/{account_id}/mcp` (e.g., via `PokeTunnel` or reverse proxy). Native conversation history API is not exposed by Poke. |
| **Gemini Spark** | Consumer Gemini Spark 24/7 personal agent (`gemini.google/aw/overview/agent/spark/`) | Custom Connected App (StreamableHTTP MCP, Google Support `17209137` / `17094507`) | Outbound MCP only (no inbound push API) | Researched; explicit capability boundary recorded | Google has **not** published an inbound webhook or event-push API for consumer Gemini Spark. Custom MCP apps only allow Spark to call external tools during an active turn or native scheduled task; Gemini API/CLI inference must not be substituted. |
| **Hark** | Hark personal CUA assistant (`hark.com`) | None native (cloud browser CUA only) | No native API/MCP | Researched; explicit capability boundary recorded | Confirmed via `hark.com` and `crosswalk.to/agents/hark` that Hark publishes no developer API, webhook, or custom MCP connector. Only email handoffs or authorized browser automation of `hark.com` exist. |
| **Fasho** | **Unresolved** | None | Unknown | Researched; blocked on product identification | Dedicated searches across GitHub, PyPI, Crosswalk, and web returned no hosted personal AI agent named "Fasho" (results resolve only to unrelated fashion e-commerce tools `FASHN AI` / `Fashio AI`). Requires owner-supplied canonical URL or product name. |
| **Instinct** *(discovered)* | Instinct invite-only personal AI agent (`crosswalk.to/agents`) | Messaging (iMessage/WhatsApp) + Crosswalk MCP board | Via messaging/MCP board | Discovered & evaluated | Invite-only consumer access; no public developer API. Candidate for future MCP-board or messaging bridge if owner has an active invite. |

## 2. Upstream Repositories Inspected

| Repository | Pinned / Inspected SHA | Role |
|---|---|---|
| `uezo/dots-bridge` | `46010a7bd840ae673cccf432d321e53732243152` | Primary Dots MCP Events bridge (pinned in `scripts/setup-transports.sh`) |
| `nikships/muse-cli` | `65a8e245e5240698620384f6d42b786276665c34` | Primary Muse Noise-XX gateway CLI (pinned in `scripts/setup-transports.sh`) |
| `facebookincubator/muse-gadget-sdk` | `1ed2f5a2947c51bb40540c769efc6a43d0131081` | Evaluated and ruled out as chat client (BLE Linux gadget daemon) |
| `f/poke-tui` | Inspected `HEAD` (`src/mcp-server.js`, `src/poke-client.js`, `src/app.js`) | Reference architecture for Stratosphere's bidirectional Poke MCP callback (`reply_to_stratosphere`) and `GET /api/v1/user/profile` |
| `gabeperez/poke-bridge` | `ac2f1dc66cea6fe06e5d46b30f4d4f43f32f1e30` | Reference for Poke inbound API (`POST /api/v1/inbound/api-message`) |
