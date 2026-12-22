#!/usr/bin/env bash
set -euo pipefail

# Stratosphere unified user-local installer (STS-UX-001).
# - Reuses existing pinned .venv-dots-bridge when healthy (pass --force to rebuild).
# - Preserves existing accounts, credentials, service.env, and bridge.toml configs.
# - Uses systemd --user as the sole runtime authority (never spawns duplicate services).
# - Exposes `stratosphere` in ~/.local/bin so no venv activation is required.

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VENV_DIR="$ROOT/.venv-dots-bridge"
STATE_ROOT="${STRATOSPHERE_STATE_DIR:-$HOME/.stratosphere}"
BIN_DIR="$HOME/.local/bin"
WRAPPER="$BIN_DIR/stratosphere"
FORCE_REINSTALL=0
SKIP_SYSTEMD=0
INSTALL_BEEPER=0

for arg in "$@"; do
  case "$arg" in
    --force) FORCE_REINSTALL=1 ;;
    --no-systemd) SKIP_SYSTEMD=1 ;;
    --with-beeper) INSTALL_BEEPER=1 ;;
    -h|--help)
      echo "Usage: $0 [--force] [--with-beeper] [--no-systemd]"
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 2
      ;;
  esac
done

mkdir -p "$STATE_ROOT" "$BIN_DIR"
chmod 700 "$STATE_ROOT"

need_transport_setup=0
MANIFEST_FILE="$STATE_ROOT/install_manifest.json"
PATCH_FILE="$ROOT/patches/dots-bridge-path-aware-oauth.patch"

if [ "$FORCE_REINSTALL" -eq 1 ]; then
  need_transport_setup=1
elif [ ! -x "$VENV_DIR/bin/stratosphere" ] || [ ! -x "$VENV_DIR/bin/dots-bridge" ] || [ ! -x "$VENV_DIR/bin/muse-cli" ]; then
  need_transport_setup=1
elif [ ! -f "$STATE_ROOT/dots-bridges/dot-personal/bridge.toml" ] \
  || [ ! -f "$STATE_ROOT/dots-bridges/dot-business-1/bridge.toml" ] \
  || [ ! -f "$STATE_ROOT/dots-bridges/dot-business-2/bridge.toml" ] \
  || [ ! -f "$STATE_ROOT/trusted_bridges.json" ] \
  || [ ! -f "$MANIFEST_FILE" ]; then
  need_transport_setup=1
fi

# STS-R15-017: On every install/upgrade, verify installation manifest (upstream SHAs + patch digest)
# AND verify runtime path-aware dots-bridge patch behavior rather than trusting import success alone.
if [ "$need_transport_setup" -eq 0 ]; then
  if ! "$VENV_DIR/bin/python" - "$MANIFEST_FILE" "$PATCH_FILE" "$VENV_DIR" <<'PY'
import hashlib, json, pathlib, sys
from cryptography.fernet import Fernet
from dots_bridge.config import Settings

manifest_path = pathlib.Path(sys.argv[1])
patch_path = pathlib.Path(sys.argv[2])
venv_dir = pathlib.Path(sys.argv[3])

data = json.loads(manifest_path.read_text(encoding="utf-8"))
want_patch_sha = hashlib.sha256(patch_path.read_bytes()).hexdigest()
if data.get("dots_bridge_patch_sha256") != want_patch_sha:
    raise SystemExit("manifest patch digest mismatch")
if data.get("dots_bridge_sha") != "46010a7bd840ae673cccf432d321e53732243152":
    raise SystemExit("manifest dots-bridge SHA mismatch")
if data.get("muse_cli_sha") != "65a8e245e5240698620384f6d42b786276665c34":
    raise SystemExit("manifest muse-cli SHA mismatch")
if data.get("venv_dir") != str(venv_dir):
    raise SystemExit("manifest venv_dir mismatch")

key = Fernet.generate_key().decode("ascii")
s = Settings(public_base_url="https://example.org/r/pub-check", owner_key="o"*40, api_key="a"*40, storage_key=key)
assert s.public_base_url == "https://example.org/r/pub-check"
try:
    Settings(public_base_url="https://example.org/path", owner_key="o"*40, api_key="a"*40, storage_key=key)
    raise SystemExit("unpatched dots-bridge accepted /path")
except ValueError:
    pass
PY
  then
    echo "Installation manifest or pinned dots-bridge patch verification failed; repairing runtime (preserving credentials & accounts)..."
    need_transport_setup=1
  fi
fi

if [ "$need_transport_setup" -eq 1 ]; then
  echo "Preparing pinned Stratosphere runtime and transport prerequisites..."
  bash "$ROOT/scripts/setup-transports.sh"
else
  echo "Reusing verified pinned runtime at $VENV_DIR (manifest + patch verified; accounts, credentials, and configs preserved)."
  # Ensure editable stratosphere package metadata stays current without reinstalling upstream deps
  if ! "$VENV_DIR/bin/python" -c "import stratosphere, dots_bridge, muse_cli" >/dev/null 2>&1; then
    echo "Repairing editable stratosphere package installation..."
    "$VENV_DIR/bin/pip" install --no-deps --no-build-isolation -e "$ROOT" >/dev/null
  fi
fi

if [ "$INSTALL_BEEPER" -eq 1 ] && [ ! -x "$BIN_DIR/beeper-desktop.AppImage" ]; then
  bash "$ROOT/scripts/install-beeper-linux.sh"
fi

# Expose clean user-local `stratosphere` entrypoint in ~/.local/bin
cat >"$WRAPPER" <<EOF
#!/usr/bin/env bash
exec "${VENV_DIR}/bin/stratosphere" "\$@"
EOF
chmod 755 "$WRAPPER"

if [ "$SKIP_SYSTEMD" -eq 0 ] && command -v systemctl >/dev/null 2>&1; then
  # Stop any stray manual bridge PIDs before systemd takes sole authority
  if [ -x "$ROOT/scripts/dots-bridges.sh" ]; then
    for inst in dot-personal dot-business-1 dot-business-2; do
      pidfile="$STATE_ROOT/dots-bridges/$inst/bridge.pid"
      if [ -f "$pidfile" ]; then
        bash "$ROOT/scripts/dots-bridges.sh" stop "$inst" >/dev/null 2>&1 || true
      fi
    done
  fi
  bash "$ROOT/scripts/install-systemd-services.sh"
fi

# Verify resulting installation
"$WRAPPER" --help >/dev/null
echo ""
echo "Stratosphere is installed at: $WRAPPER"
case ":$PATH:" in
  *":$BIN_DIR:"*) ;;
  *) echo "Note: Add $BIN_DIR to your PATH (e.g. export PATH=\"\$HOME/.local/bin:\$PATH\")." ;;
esac
echo "Next step: run 'stratosphere setup'"
