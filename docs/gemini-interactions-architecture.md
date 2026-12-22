# Google Gemini Interactions API (Managed Agents) — Stratosphere Integration Architecture

## 1. Clear Architectural Separation

Do **not** conflate Google's **Gemini Interactions API / Managed Agents** with Stratosphere's existing **Gemini Spark** adapter:

| Concept | Role | Transport Model |
|---|---|---|
| **Gemini Spark (`gemini-spark`)** | Consumer Gemini Custom Connected App | Inbound OAuth 2.1 (DCR/CIMD) + StreamableHTTP MCP pull-queue (`poll_stratosphere_tasks` / `reply_to_stratosphere`) behind Ocliv |
| **Gemini Interactions API (`gemini-interactions`, proposed)** | Google GenAI programmatic remote-agent API (`google-genai` SDK `v1beta`: `client.interactions.create`, `client.agents.create`, `client.environments.files`) | Outbound HTTPS API calls authenticated with a Google GenAI API key (no public ingress or Ocliv tunnel required unless passing a downstream MCP server tool) |
| **Antigravity (`antigravity-preview-09-2026`)** | Remote managed agent runtime invoked *via* the Interactions API | Target `agent` or `base_agent` inside `gemini-interactions`, not a separate OAuth Connected App |

## 2. What Stratosphere Already Has (Direct Reuse)

Integrating `gemini-interactions` reuses Stratosphere's core control plane with zero changes to existing providers:

1. **Adapter Contract (`AgentAdapter`)**: `authenticate`, `verify_account`, `discover_agents`, `capabilities`, `health`, `send`, `get_result`, `wait_result`, `conversations`, `invoke_native`.
2. **Thread-Safe WAL Registry (`Registry`)**:
   - `accounts` table for multi-account GenAI API key isolation (e.g., personal vs. workspace billing projects).
   - `agents` table mapping Stratosphere `agent_id` to either built-in managed agents (`antigravity-preview-09-2026`) or saved custom agents (`my-custom-agent`).
   - `conversations` table for session bindings.
   - `operations` table for idempotency keys, request fingerprinting, delivery/reply state, and correlation.
3. **Encrypted Credential Storage (`CredentialStore`)**:
   - Per-account encrypted storage of Google GenAI API keys (never stored in SQLite or logs).
4. **Centralized Service Auth & Readiness (`service.py`)**:
   - `/v1/health`, `/v1/ready`, `/v1/diagnostics`, and `/v1/agents/{agent_id}/...` routes automatically apply without affecting other providers.
5. **Downstream MCP Tool Exposure**:
   - When a managed agent needs to call back into Stratosphere or an external orchestrator (e.g. `visible-acp-bridge`), Stratosphere's existing OAuth/MCP endpoint can be passed via the Interactions API `tools` array (`mcp_server`), with secrets injected by Google's egress proxy rather than embedded in prompts.

## 3. Cleanest Integration Seam: Decoupled Session Bindings

A key capability of the Interactions API is that **conversation context** (`previous_interaction_id`) and **remote Linux sandbox state** (`environment_id`) are **decoupled**:

- Turn 1: `client.interactions.create(agent=..., environment="remote", input=...)` returns `interaction.id` and `interaction.environment_id`.
- Turn 2 (continue both): pass `previous_interaction_id=interaction.id` and `environment=interaction.environment_id`.
- Reset chat while preserving workspace files: omit `previous_interaction_id`, keep `environment=interaction.environment_id`.
- Keep chat in a fresh workspace: keep `previous_interaction_id`, pass `environment="remote"`.

### Recommended Mapping in Stratosphere

Store a structured JSON binding in `conversations.native_conversation_id` (or a dedicated `interaction_sessions` table keyed by `conversation_id`):

```json
{
  "agent": "antigravity-preview-09-2026",
  "previous_interaction_id": "inter_...",
  "environment_id": "env_...",
  "context_reset_count": 0
}
```

This maps cleanly to Stratosphere's existing `SendRequest`:
- `conversation_id` identifies the Stratosphere session binding.
- `send()` atomically loads the session's `(previous_interaction_id, environment_id)`, invokes `client.interactions.create(...)`, records the resulting `interaction.id` as `native_message_id` / `native_execution_id`, updates the session binding atomically in SQLite, and returns `SendReceipt` with `status=RESPONSE_RECEIVED` and `reply=interaction.output_text`.
- Because `send()` is outbound and synchronous/pollable via the Interactions API, it does **not** require Ocliv ingress, webhook callbacks, or OAuth browser consent.

## 4. Saved Custom Agents, Files, and Guardrails (`invoke_native`)

Expose Interactions API-specific capabilities through `invoke_native(NativeOperationRequest)` rather than overloading generic messaging fields:

| `operation` | Maps to `google-genai` SDK (`v1beta`) | Notes |
|---|---|---|
| `create_agent` | `client.agents.create(id=..., base_agent=..., agent_config=..., system_instruction=..., tools=...)` | Validate custom `id` rejects reserved prefixes (`google-`, `gemini-`, `antigravity-`). Register created agent in `agents` table. |
| `reset_context` | Clears `previous_interaction_id` on a Stratosphere `conversation_id` while retaining `environment_id` | Preserves sandbox files across fresh conversation turns. |
| `reset_environment` | Clears `environment_id` (next turn uses `environment="remote"`) while optionally retaining `previous_interaction_id` | Starts a clean remote Linux sandbox. |
| `list_files` / `download_file` | `client.environments.files` | Pulls generated artifacts (e.g., `fibonacci.txt`, `chart.png`) from the active `environment_id`. |
| `upload_file` | `client.environments.files.upload(...)` | Uploads workspace archives or `.agents/AGENTS.md` (auto-loaded as additive system instructions). |

## 5. Implemented Operational & Safety Details (`google-genai-interactions`)

Implemented in `src/stratosphere/adapters/google_genai_interactions.py`, `src/stratosphere/registry.py` (`google_interaction_sessions` + operation interaction columns), `src/stratosphere/service.py`, `src/stratosphere/mcp/server.py`, `src/stratosphere/cli/main.py`, and `src/stratosphere/onboarding.py` (`stratosphere setup antigravity`).

- **Optional Dependency**: `google-genai` is declared as an optional extra (`pip install 'stratosphere[genai]'`) and lazy-imported so installations that do not use Google GenAI do not require the SDK or Google credentials.
- **Authentication Prerequisites**: Requires a Google GenAI API key (stored Fernet-encrypted in `CredentialStore` at `~/.stratosphere/secrets/`, never logged or echoed in HTTP/CLI/MCP responses) and `v1beta` API access.
- **Preview-Agent Availability Constraints**: Default managed agent is `antigravity-preview-09-2026` (configurable per account/agent). Accounts without preview access receive a distinct `agent_access_unavailable` error rather than generic auth failure.
- **Remote Environment Lifecycle & Stateful Continuation**:
  - Turn 1 passes `environment="remote"` and persists the returned `environment_id` and `interaction_id`.
  - Only a **completed** interaction advances `last_completed_interaction_id` in `google_interaction_sessions`. Failed, cancelled, or indeterminate runs never corrupt conversation state.
  - Survives local restarts cleanly via WAL SQLite persistence.
- **Background Execution, Polling, & Cancellation Limitations**:
  - Background creation persists `DELIVERY_OBSERVED` (`accepted=True`, NOT completed) and polls via `interactions.get(id)`.
  - Cancellation invokes `interactions.cancel(id)` only when exposed by the SDK and records `OperationStatus.CANCELLED` (distinct from `DEFINITIVELY_FAILED`). If the SDK does not expose cancellation, Stratosphere returns `cancellation_unsupported` and never simulates cancellation.
- **Cost & Execution Uncertainty**:
  - Remote Linux sandboxes and managed-agent runs incur Google API usage costs and execute non-idempotent remote side effects.
  - If an `interactions.create` call times out or disconnects before returning an `interaction.id`, Stratosphere records `INDETERMINATE_DELIVERY` (`indeterminate_execution_state`) and **never** silently retries the request.
- **Qualification Status**:
  - **Locally tested**: Full mocked end-to-end integration tests pass (`tests/test_google_genai_interactions.py`).
  - **Live qualification**: **Pending** explicit operator authorization with a live Google GenAI API key and preview-enabled account (`stratosphere verify <alias> --challenge`).
