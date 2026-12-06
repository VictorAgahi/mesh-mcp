#!/usr/bin/env bash
# install.sh installs only an archive that matches its published .sha256. Offline: curl is a shim.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
mkdir -p "$T/bin" "$T/pkg" "$T/assets"
echo stub > "$T/pkg/mesh-mcp"
echo stub > "$T/pkg/meshd"
tar -czf "$T/assets/archive" -C "$T/pkg" mesh-mcp meshd
# The shim is called as: curl -fsSL <url> -o <out>
cat > "$T/bin/curl" <<'SHIM'
#!/bin/sh
echo "$2" >> "$ASSETS/urls"
case "$2" in *.sha256) f="$ASSETS/sha256" ;; *) f="$ASSETS/archive" ;; esac
[ -f "$f" ] && cp "$f" "$4"
SHIM
printf '#!/bin/sh\nexit 1\n' > "$T/bin/cargo"
chmod +x "$T/bin/curl" "$T/bin/cargo"
if command -v sha256sum >/dev/null 2>&1; then SUM=(sha256sum); else SUM=(shasum -a 256); fi
GOOD="$("${SUM[@]}" "$T/assets/archive" | awk '{print $1}')"

run() {
  rm -rf "$T/out"
  ASSETS="$T/assets" PATH="$T/bin:$PATH" HOME="$T" MESH_INSTALL_DIR="$T/out" bash "$ROOT/install.sh" > "$T/log" 2>&1
}
fail() { echo "FAIL: $1"; cat "$T/log"; exit 1; }
installs() {
  run || fail "$1: exit status"
  [ -x "$T/out/mesh-mcp" ] && [ -x "$T/out/meshd" ] || fail "$1: not installed"
  echo "ok: $1"
}
refuses() {
  if run; then fail "$1: exit 0"; fi
  [ ! -e "$T/out/mesh-mcp" ] && [ ! -e "$T/out/meshd" ] || fail "$1: installed anyway"
  grep -q "$2" "$T/log" || fail "$1: no message '$2'"
  echo "ok: $1"
}

echo "$GOOD  archive.tar.gz" > "$T/assets/sha256"
installs "matching checksum (shasum format)"
printf '%s' "$GOOD" | tr a-f A-F > "$T/assets/sha256"
installs "matching checksum (certutil format, upper case)"
printf '%064d  archive.tar.gz\n' 0 > "$T/assets/sha256"
refuses "wrong checksum" "mismatch"
: > "$T/assets/sha256"
refuses "empty checksum file" "mismatch"
rm "$T/assets/sha256"
refuses "no checksum published" "No checksum"

# A version without the leading "v" is the same release, not a 404 that falls through to a source build.
echo "$GOOD  archive.tar.gz" > "$T/assets/sha256"
rm -f "$T/assets/urls"
MESH_VERSION=1.0.0 installs "pinned version without v"
grep -q '/releases/download/v1.0.0/mesh-mcp-' "$T/assets/urls" || fail "pinned version: wrong URL"
rm -f "$T/assets/urls"
MESH_VERSION=v1.1.0 installs "pinned other version"
grep -q '/releases/download/v1.1.0/mesh-mcp-' "$T/assets/urls" || fail "pinned other version: wrong URL"
rm -f "$T/assets/urls"
installs "default is the latest release"
grep -q '/releases/latest/download/mesh-mcp-' "$T/assets/urls" || fail "default: wrong URL"
