#!/usr/bin/env bash
set -euo pipefail

# Install and enable persistent systemd --user services for:
#   - 3 independent OpenAI Dots Bridges (127.0.0.1:8771-8773)
#   - Stratosphere local control & callback service (127.0.0.1:8799)
#   - Stratosphere restricted public ingress proxy (127.0.0.1:8798)

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VENV_DIR="$ROOT/.venv-dots-bridge"
STATE_ROOT="${STRATOSPHERE_STATE_DIR:-$HOME/.stratosphere}"
UNIT_DIR="$HOME/.config/systemd/user"
ENV_FILE="$STATE_ROOT/service.env"

mkdir -p "$UNIT_DIR" "$STATE_ROOT"
chmod 700 "$STATE_ROOT"

if [ ! -f "$ENV_FILE" ]; then
  API_TOK="$("$VENV_DIR/bin/python" -c 'import secrets; print(secrets.token_urlsafe(32))')"
  cat >"$ENV_FILE" <<EOF
# Private Stratosphere local service environment (mode 600)
STRATOSPHERE_API_TOKEN=${API_TOK}
# Set to your authorized HTTPS origins before pairing Spark, Poke, or Dots:
STRATOSPHERE_PUBLIC_BASE_URL=http://127.0.0.1:8798
STRATOSPHERE_INGRESS_HOST=127.0.0.1
STRATOSPHERE_DOT_PERSONAL_HOST=
STRATOSPHERE_DOT_BUSINESS_1_HOST=
STRATOSPHERE_DOT_BUSINESS_2_HOST=
EOF
  chmod 600 "$ENV_FILE"
  echo "Created private service environment at $ENV_FILE"
fi

for inst in dot-personal dot-business-1 dot-business-2; do
  cfg="$STATE_ROOT/dots-bridges/$inst/bridge.toml"
  if [ ! -f "$cfg" ]; then
    echo "ERROR: Missing $cfg. Run bash scripts/setup-transports.sh first." >&2
    exit 1
  fi
  cat >"$UNIT_DIR/stratosphere-${inst}.service" <<EOF
[Unit]
Description=Stratosphere OpenAI Dots Bridge (${inst})
After=network-online.target

[Service]
Type=simple
WorkingDirectory=${ROOT}
ExecStart=${VENV_DIR}/bin/dots-bridge serve --config ${cfg}
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
EOF
done

cat >"$UNIT_DIR/stratosphere.service" <<EOF
[Unit]
Description=Stratosphere Local Control & Callback Service (127.0.0.1:8799)
After=network-online.target

[Service]
Type=simple
WorkingDirectory=${ROOT}
EnvironmentFile=${ENV_FILE}
ExecStart=${VENV_DIR}/bin/uvicorn stratosphere.service:app --host 127.0.0.1 --port 8799
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
EOF

cat >"$UNIT_DIR/stratosphere-ingress-proxy.service" <<EOF
[Unit]
Description=Stratosphere Restricted Public Ingress Proxy (127.0.0.1:8798 + Ocliv publication listeners 8781+)
After=stratosphere.service stratosphere-dot-personal.service stratosphere-dot-business-1.service stratosphere-dot-business-2.service

[Service]
Type=simple
WorkingDirectory=${ROOT}
EnvironmentFile=${ENV_FILE}
ExecStart=${VENV_DIR}/bin/python -m stratosphere.ingress_proxy
Restart=on-failure
RestartSec=3

[Install]
WantedBy=default.target
EOF

# Generate ready-to-use cloudflared hostname-routed restricted ingress template
# pointing ONLY at 127.0.0.1:8798 (distinct HTTPS origins per Dot + Stratosphere callbacks).
cat >"$STATE_ROOT/cloudflared-ingress.example.yml" <<'EOF'
# Example Cloudflare Tunnel config forwarding 4 distinct HTTPS origins strictly
# through Stratosphere's fail-closed hostname-routed ingress proxy (127.0.0.1:8798).
# NEVER point a public tunnel directly at 127.0.0.1:8799 or 127.0.0.1:8771-8773.
tunnel: <YOUR_TUNNEL_UUID>
credentials-file: /home/operator/.cloudflared/<YOUR_TUNNEL_UUID>.json

ingress:
  - hostname: stratosphere-callbacks.example.com
    service: http://127.0.0.1:8798
  - hostname: dot-personal.example.com
    service: http://127.0.0.1:8798
  - hostname: dot-business-1.example.com
    service: http://127.0.0.1:8798
  - hostname: dot-business-2.example.com
    service: http://127.0.0.1:8798
  - service: http_status:404
EOF
chmod 600 "$STATE_ROOT/cloudflared-ingress.example.yml"

systemctl --user daemon-reload
for svc in \
  stratosphere-dot-personal.service \
  stratosphere-dot-business-1.service \
  stratosphere-dot-business-2.service \
  stratosphere.service \
  stratosphere-ingress-proxy.service; do
  systemctl --user enable --now "$svc"
done

echo "All 5 Stratosphere systemd user services enabled and started."
systemctl --user --no-pager status \
  stratosphere-dot-personal.service \
  stratosphere-dot-business-1.service \
  stratosphere-dot-business-2.service \
  stratosphere.service \
  stratosphere-ingress-proxy.service | grep -E "^(●|   Loaded:|   Active:)" || true
