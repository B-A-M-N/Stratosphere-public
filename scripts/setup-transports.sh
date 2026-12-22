#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

PYTHON_BIN="${STRATOSPHERE_PYTHON:-python3.12}"
VENV_DIR="$ROOT/.venv-dots-bridge"
UPSTREAM_DIR="$ROOT/research/upstream"
CONSTRAINTS_FILE="$ROOT/constraints-py312.txt"

DOTS_BRIDGE_REPO="https://github.com/uezo/dots-bridge.git"
DOTS_BRIDGE_SHA="46010a7bd840ae673cccf432d321e53732243152"
DOTS_BRIDGE_PATCH="$ROOT/patches/dots-bridge-path-aware-oauth.patch"

MUSE_CLI_REPO="https://github.com/nikships/muse-cli.git"
MUSE_CLI_SHA="65a8e245e5240698620384f6d42b786276665c34"

STATE_ROOT="${STRATOSPHERE_STATE_DIR:-$HOME/.stratosphere}"
BRIDGES_ROOT="$STATE_ROOT/dots-bridges"
MUSE_ROOT="${STRATOSPHERE_MUSE_PROFILES_DIR:-$STATE_ROOT/muse}"
TRUSTED_FILE="${STRATOSPHERE_TRUSTED_BRIDGES_FILE:-$STATE_ROOT/trusted_bridges.json}"

if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  echo "ERROR: $PYTHON_BIN not found. Install Python 3.12 or set STRATOSPHERE_PYTHON." >&2
  exit 1
fi

fetch_pinned() {
  local name="$1"
  local repo="$2"
  local sha="$3"
  local patch_file="${4:-}"
  local dest="$UPSTREAM_DIR/$name"

  mkdir -p "$UPSTREAM_DIR"
  if [ ! -d "$dest/.git" ]; then
    echo "Cloning $name from $repo..."
    git clone "$repo" "$dest"
  else
    if [ -n "$(git -C "$dest" status --porcelain)" ]; then
      if [ -n "$patch_file" ] && [ -f "$patch_file" ] && git -C "$dest" apply --reverse --check "$patch_file" >/dev/null 2>&1; then
        echo "Verified $name already has pinned patch $(basename "$patch_file") applied"
      else
        echo "ERROR: $dest has uncommitted local modifications that do not match the pinned patch; refusing to trust or overwrite dirty upstream checkout." >&2
        exit 1
      fi
    fi
  fi
  if [ "$(git -C "$dest" rev-parse HEAD 2>/dev/null || true)" != "$sha" ]; then
    git -C "$dest" fetch --quiet origin
    git -C "$dest" checkout --quiet --detach "$sha"
  fi
  local actual
  actual="$(git -C "$dest" rev-parse HEAD)"
  if [ "$actual" != "$sha" ]; then
    echo "ERROR: $name SHA mismatch! Expected $sha, got $actual" >&2
    exit 1
  fi
  if [ -n "$patch_file" ]; then
    if [ ! -f "$patch_file" ]; then
      echo "ERROR: Required pinned patch missing: $patch_file" >&2
      exit 1
    fi
    if [ -z "$(git -C "$dest" status --porcelain)" ]; then
      echo "Applying pinned patch $(basename "$patch_file") to $name ($actual)..."
      git -C "$dest" apply --check "$patch_file"
      git -C "$dest" apply "$patch_file"
    fi
    if ! git -C "$dest" apply --reverse --check "$patch_file" >/dev/null 2>&1; then
      echo "ERROR: Pinned patch verification failed for $name at $actual" >&2
      exit 1
    fi
    echo "Verified $name at pinned revision $actual with $(basename "$patch_file")"
  else
    echo "Verified clean $name at pinned revision $actual"
  fi
}

fetch_pinned "dots-bridge" "$DOTS_BRIDGE_REPO" "$DOTS_BRIDGE_SHA" "$DOTS_BRIDGE_PATCH"
fetch_pinned "muse-cli" "$MUSE_CLI_REPO" "$MUSE_CLI_SHA"

if [ ! -x "$VENV_DIR/bin/python" ]; then
  echo "Creating Python 3.12 virtualenv at $VENV_DIR..."
  "$PYTHON_BIN" -m venv "$VENV_DIR"
fi

# Only run pip install if packages are not already installed, avoiding unnecessary upgrades on re-runs
if ! "$VENV_DIR/bin/python" -c "import dots_bridge, muse_cli, stratosphere, pytest" >/dev/null 2>&1; then
  echo "Installing pinned dots-bridge, muse-cli, and stratosphere[dev]..."
  CONSTRAINT_ARGS=()
  if [ -f "$CONSTRAINTS_FILE" ]; then
    CONSTRAINT_ARGS=(-c "$CONSTRAINTS_FILE")
  fi
  "$VENV_DIR/bin/pip" install --quiet "${CONSTRAINT_ARGS[@]}" \
    -e "$UPSTREAM_DIR/dots-bridge" \
    -e "$UPSTREAM_DIR/muse-cli" \
    -e "$ROOT[dev]"
else
  echo "Preserved existing verified Python 3.12 environment at $VENV_DIR"
fi

echo "Verifying imports, path-aware dots-bridge patch, and executables..."
"$VENV_DIR/bin/python" - <<'PY'
import dots_bridge, muse_cli, stratosphere
from cryptography.fernet import Fernet
from dots_bridge.config import Settings

key = Fernet.generate_key().decode("ascii")
s = Settings(
    public_base_url="https://example.org/r/pub-check",
    owner_key="o" * 40,
    api_key="a" * 40,
    storage_key=key,
)
assert s.public_base_url == "https://example.org/r/pub-check"
try:
    Settings(public_base_url="https://example.org/path", owner_key="o" * 40, api_key="a" * 40, storage_key=key)
    raise SystemExit("ERROR: unpatched or permissive dots-bridge accepted /path")
except ValueError:
    pass
print("Imports and path-aware dots-bridge patch verified:", dots_bridge.__name__, muse_cli.__name__, stratosphere.__name__)
PY
"$VENV_DIR/bin/dots-bridge" --help >/dev/null
"$VENV_DIR/bin/muse-cli" --help >/dev/null
"$VENV_DIR/bin/stratosphere" --help >/dev/null

echo "Preparing private runtime state directories under $STATE_ROOT..."
mkdir -p "$STATE_ROOT" "$BRIDGES_ROOT" "$MUSE_ROOT/primary/.config/muse-cli"
chmod 700 "$STATE_ROOT" "$BRIDGES_ROOT" "$MUSE_ROOT" "$MUSE_ROOT/primary" "$MUSE_ROOT/primary/.config" "$MUSE_ROOT/primary/.config/muse-cli"

init_bridge_instance() {
  local name="$1"
  local port="$2"
  local dir="$BRIDGES_ROOT/$name"
  local cfg="$dir/bridge.toml"
  mkdir -p "$dir/data"
  chmod 700 "$dir" "$dir/data"
  if [ ! -f "$cfg" ]; then
    "$VENV_DIR/bin/dots-bridge" init --config "$cfg" --public-url "http://127.0.0.1:$port" >/dev/null
    "$VENV_DIR/bin/python" - "$cfg" "$port" <<'PY'
import pathlib, re, sys
cfg = pathlib.Path(sys.argv[1])
port = int(sys.argv[2])
text = cfg.read_text(encoding="utf-8")
text = re.sub(r"^port\s*=\s*\d+", f"port = {port}", text, flags=re.MULTILINE)
text = re.sub(r'^host\s*=\s*"[^"]*"', 'host = "127.0.0.1"', text, flags=re.MULTILINE)
cfg.write_text(text, encoding="utf-8")
PY
    chmod 600 "$cfg"
    echo "Initialized $name config at $cfg (local loopback port $port)"
  else
    chmod 600 "$cfg"
    echo "Preserved existing $name config at $cfg"
  fi
}

init_bridge_instance "dot-personal" 8771
init_bridge_instance "dot-business-1" 8772
init_bridge_instance "dot-business-2" 8773

# Merge managed bridge entries into trusted_bridges.json while preserving existing operator trust entries
"$VENV_DIR/bin/python" - "$TRUSTED_FILE" "$BRIDGES_ROOT" <<'PY'
import json, os, pathlib, sys, tomllib

trusted_file = pathlib.Path(sys.argv[1])
bridges_root = pathlib.Path(sys.argv[2])

existing = {}
if trusted_file.is_file():
    try:
        loaded = json.loads(trusted_file.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            existing = loaded
    except Exception:
        existing = {}

trusted_origins = set(existing.get("trusted_origins", []) if isinstance(existing.get("trusted_origins"), list) else [])
trusted_hosts = set(existing.get("trusted_hosts", []) if isinstance(existing.get("trusted_hosts"), list) else [])
trusted_hosts.update(["127.0.0.1", "localhost", "::1"])
instances = dict(existing.get("instances", {}) if isinstance(existing.get("instances"), dict) else {})

for name in ("dot-personal", "dot-business-1", "dot-business-2"):
    cfg_path = bridges_root / name / "bridge.toml"
    with cfg_path.open("rb") as fh:
        data = tomllib.load(fh)
    port = int(data["port"])
    local_url = f"http://127.0.0.1:{port}"
    public_url = str(data.get("public_base_url", local_url)).rstrip("/")
    trusted_origins.add(local_url)
    trusted_origins.add(public_url)
    instances[name] = {
        "config_path": str(cfg_path),
        "local_url": local_url,
        "public_url": public_url,
        "port": port,
    }

payload = {
    **existing,
    "trusted_origins": sorted(trusted_origins),
    "trusted_hosts": sorted(trusted_hosts),
    "instances": instances,
}
tmp = trusted_file.with_suffix(".tmp")
fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w", encoding="utf-8") as fh:
    json.dump(payload, fh, indent=2)
    fh.write("\n")
os.replace(tmp, trusted_file)
os.chmod(trusted_file, 0o600)
PY

# STS-R15-017: Persist reproducible installation manifest (revisions, patch digest, entrypoints)
MANIFEST_FILE="$STATE_ROOT/install_manifest.json"
"$VENV_DIR/bin/python" - "$MANIFEST_FILE" "$ROOT" "$VENV_DIR" "$DOTS_BRIDGE_SHA" "$DOTS_BRIDGE_PATCH" "$MUSE_CLI_SHA" <<'PY'
import hashlib, json, os, pathlib, subprocess, sys
from datetime import datetime, timezone

manifest_file = pathlib.Path(sys.argv[1])
root = pathlib.Path(sys.argv[2])
venv_dir = pathlib.Path(sys.argv[3])
dots_sha = sys.argv[4]
patch_path = pathlib.Path(sys.argv[5])
muse_sha = sys.argv[6]

try:
    strat_sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
except Exception:
    strat_sha = "unknown"

patch_sha256 = hashlib.sha256(patch_path.read_bytes()).hexdigest() if patch_path.is_file() else ""
payload = {
    "schema_version": 1,
    "stratosphere_sha": strat_sha,
    "dots_bridge_sha": dots_sha,
    "dots_bridge_patch": patch_path.name,
    "dots_bridge_patch_sha256": patch_sha256,
    "muse_cli_sha": muse_sha,
    "venv_dir": str(venv_dir),
    "python_version": sys.version.split()[0],
    "entrypoints": {
        "stratosphere": str(venv_dir / "bin" / "stratosphere"),
        "dots_bridge": str(venv_dir / "bin" / "dots-bridge"),
        "muse_cli": str(venv_dir / "bin" / "muse-cli"),
    },
    "installed_at": datetime.now(timezone.utc).isoformat(),
}
tmp = manifest_file.with_suffix(".tmp")
fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w", encoding="utf-8") as fh:
    json.dump(payload, fh, indent=2, sort_keys=True)
    fh.write("\n")
os.replace(tmp, manifest_file)
os.chmod(manifest_file, 0o600)
PY

echo ""
echo "Setup complete."
echo "Prepared 3 Dots Bridge instances (loopback-only until owner configures public HTTPS MCP origin):"
echo "  - dot-personal   : $BRIDGES_ROOT/dot-personal/bridge.toml   (http://127.0.0.1:8771)"
echo "  - dot-business-1 : $BRIDGES_ROOT/dot-business-1/bridge.toml (http://127.0.0.1:8772)"
echo "  - dot-business-2 : $BRIDGES_ROOT/dot-business-2/bridge.toml (http://127.0.0.1:8773)"
echo "Prepared 1 Muse profile:"
echo "  - primary        : $MUSE_ROOT/primary"
