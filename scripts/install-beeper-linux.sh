#!/usr/bin/env bash
set -euo pipefail

# Official free Beeper Desktop Linux AppImage installer for Hark (RCS) & Instinct (iMessage/WhatsApp/SMS/RCS)
# No paid service required; connects locally to Beeper Desktop API v1 on http://127.0.0.1:23373.

INSTALL_DIR="${HOME}/.local/bin"
TARGET="${INSTALL_DIR}/beeper-desktop.AppImage"
DOWNLOAD_URL="https://api.beeper.com/desktop/download/linux/x64/stable/com.automattic.beeper.desktop"

mkdir -p "${INSTALL_DIR}"

if [ -x "${TARGET}" ] && [ "${1:-}" != "--force" ]; then
  echo "Beeper Desktop AppImage already installed at ${TARGET} (pass --force to re-download)."
else
  echo "Downloading official Beeper Desktop Linux AppImage..."
  curl -fL --progress-bar "${DOWNLOAD_URL}" -o "${TARGET}.tmp"
  chmod +x "${TARGET}.tmp"
  mv "${TARGET}.tmp" "${TARGET}"
  echo "Installed: ${TARGET}"
fi

cat <<'EOF'

Next steps (operator interaction required):
1. Launch Beeper Desktop:
     ~/.local/bin/beeper-desktop.AppImage &
2. Sign in to your Beeper account and connect Google Messages (RCS for Hark) and/or iMessage/WhatsApp/SMS (for Instinct).
3. Enable the local Desktop API:
     Beeper Desktop -> Settings -> Developers -> Enable Desktop API (listens on http://127.0.0.1:23373)
   Copy the generated Bearer access token.
4. Verify local API reachability:
     curl -s -H "Authorization: Bearer <BEEPER_TOKEN>" http://127.0.0.1:23373/v1/chats | head -c 400
5. Enroll Hark / Instinct in Stratosphere interactively (hidden token prompt, no secrets in shell history):
     .venv-dots-bridge/bin/stratosphere login hark --alias hark-rcs --interactive --json
     .venv-dots-bridge/bin/stratosphere login instinct --alias instinct-primary --interactive --json
EOF
