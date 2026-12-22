# Stratosphere Upstream Patches

## `dots-bridge-path-aware-oauth.patch`

- **Upstream repository**: `uezo/dots-bridge`
- **Pinned base revision**: `46010a7bd840ae673cccf432d321e53732243152`
- **License**: Preserves upstream `uezo/dots-bridge` license (see `research/upstream/dots-bridge/LICENSE`).
- **Purpose**: Enables RFC 8414 / RFC 9728 path-aware OAuth 2.1 publication hosting behind Ocliv's `single-host` `upstream-oauth` relay (`https://<relay>/r/<publication_id>`) while preserving 100% identical behavior for root-hosted deployments.
- **Exact changes**:
  1. `dots_bridge/config.py`: Allows `public_base_url` with either an empty path (root-hosted) or a strictly validated `/r/[A-Za-z0-9_-]{3,80}` publication prefix; rejects arbitrary paths, traversal, queries, fragments, and userinfo.
  2. `dots_bridge/app.py`: Binds `allowed_origins` for FastMCP and `RequestGuard` to the true HTTPS origin (`scheme://netloc`) without appending the publication path.
  3. `dots_bridge/auth.py`:
     - Derives `issuer = https://<relay>/r/<pub_id>/oauth`, `resource = https://<relay>/r/<pub_id>/mcp`, `consent_path = /r/<pub_id>/oauth/consent`, and `prm_url = https://<relay>/.well-known/oauth-protected-resource/r/<pub_id>/mcp` when path-bearing; keeps root-hosted identities unchanged.
     - Passes `base_url=self.issuer`, `resource_base_url=self.base`, `issuer_url=self.issuer` to FastMCP `OAuthProvider`.
     - Replaces hardcoded `action="/consent"` and cookie `path="/consent"` with `self.consent_path`.
     - Mounts `/oauth/{authorize,consent,token,revoke}` and `/.well-known/oauth-protected-resource/mcp` alongside root routes for direct Ocliv `IngressMCPUpstreamOAuth` forwarding.
- **Verification**: All 674 upstream `dots-bridge` unit tests pass, plus Stratosphere's real-relay multi-publication qualification suite.
