#!/usr/bin/env bash
# CausalMesh (MeshMCP) — Official 1-Liner Installer
# Usage: curl -fsSL https://raw.githubusercontent.com/VictorAgahi/mesh-mcp/main/install.sh | bash

set -euo pipefail

REPO="VictorAgahi/mesh-mcp"
VERSION="${MESH_VERSION:-latest}"
# Release tags are "vX.Y.Z"; "1.0.0" would 404 and silently fall through to a source build.
VERSION="$(printf %s "$VERSION" | tr '[:upper:]' '[:lower:]')"
case "$VERSION" in latest|v*) ;; *) VERSION="v${VERSION}" ;; esac

BOLD="\033[1m"
GREEN="\033[32m"
CYAN="\033[36m"
YELLOW="\033[33m"
RED="\033[31m"
RESET="\033[0m"

echo -e "${CYAN}${BOLD}"
echo "  ____                         _ __  __           _     "
echo " / ___|__ _ _   _ ___  __ _  | |  \/  | ___  ___ | |__  "
echo "| |   / _\` | | | / __|/ _\` | | | |\/| |/ _ \/ __|| '_ \ "
echo "| |__| (_| | |_| \__ \ (_| | | | |  | |  __/\__ \| | | |"
echo " \____\__,_|\__,_|___/\__,_| |_|_|  |_|\___||___/|_| |_|"
echo -e "${RESET}"
echo -e "${BOLD}Universal Polyglot Architecture Mesh & Contract Governance MCP Server${RESET}\n"

# 1. Detect OS and Architecture
OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m)"

case "$ARCH" in
  x86_64|amd64)
    TARGET_ARCH="x86_64"
    ;;
  aarch64|arm64)
    TARGET_ARCH="aarch64"
    ;;
  *)
    echo -e "${RED}✖ Unsupported architecture: $ARCH${RESET}"
    exit 1
    ;;
esac

case "$OS" in
  linux)
    TARGET_OS="unknown-linux-musl"
    EXT="tar.gz"
    ;;
  darwin)
    TARGET_OS="apple-darwin"
    EXT="tar.gz"
    ;;
  msys*|mingw*|cygwin*)
    TARGET_OS="pc-windows-msvc"
    EXT="zip"
    ;;
  *)
    echo -e "${RED}✖ Unsupported operating system: $OS${RESET}"
    exit 1
    ;;
esac

TARGET_TRIPLE="${TARGET_ARCH}-${TARGET_OS}"
echo -e "✔ Detected target: ${GREEN}${TARGET_TRIPLE}${RESET}"

# 2. Determine download URL. "latest" is GitHub's Latest-flagged release (the newest tagged
# release, not the rolling build of main); MESH_VERSION=vX.Y.Z pins one. Tags are not ordered
# by version number here: 1.0.0 replaces 8.0.1 because it was published later, and
# MESH_VERSION=v8.0.1 reinstalls the old one.
if [ "$VERSION" = "latest" ]; then
  DOWNLOAD_URL="https://github.com/${REPO}/releases/latest/download/mesh-mcp-${TARGET_TRIPLE}.${EXT}"
else
  DOWNLOAD_URL="https://github.com/${REPO}/releases/download/${VERSION}/mesh-mcp-${TARGET_TRIPLE}.${EXT}"
fi

# 3. Determine install destination
INSTALL_DIR="${MESH_INSTALL_DIR:-$HOME/.local/bin}"
mkdir -p "$INSTALL_DIR"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo -e "⬇ Downloading CausalMesh from ${CYAN}${DOWNLOAD_URL}${RESET}..."

DOWNLOAD_SUCCESS=0
try_download() {
  local url="$1" out="$2"
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$url" -o "$out" 2>/dev/null && return 0
  elif command -v wget >/dev/null 2>&1; then
    wget -qO "$out" "$url" 2>/dev/null && return 0
  fi
  return 1
}

# The checksum comes from the same release as the archive: it catches a corrupt or half-published
# asset, not a compromised release. No checksum or a wrong one installs nothing.
verify_checksum() {
  local url="$1" expected actual
  if ! try_download "$url.sha256" "$TMP_DIR/checksum"; then
    echo -e "${RED}✖ No checksum at $url.sha256. Nothing installed.${RESET}"
    exit 1
  fi
  expected="$(awk '{print tolower($1); exit}' "$TMP_DIR/checksum")"
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$TMP_DIR/archive.${EXT}" | awk '{print $1}')"
  else
    actual="$(shasum -a 256 "$TMP_DIR/archive.${EXT}" | awk '{print $1}')"
  fi
  if [ "$expected" != "$actual" ]; then
    echo -e "${RED}✖ SHA-256 mismatch for $url. Nothing installed.${RESET}"
    echo -e "  expected: $expected\n  actual:   $actual"
    exit 1
  fi
  echo -e "✔ SHA-256 verified"
}

if try_download "$DOWNLOAD_URL" "$TMP_DIR/archive.${EXT}"; then
  DOWNLOAD_SUCCESS=1
elif [ "$TARGET_OS" = "unknown-linux-musl" ]; then
  # Fallback to gnu if musl is not found
  GNU_URL="${DOWNLOAD_URL/unknown-linux-musl/unknown-linux-gnu}"
  echo -e "ℹ Trying fallback GNU target: ${CYAN}${GNU_URL}${RESET}..."
  if try_download "$GNU_URL" "$TMP_DIR/archive.${EXT}"; then
    DOWNLOAD_SUCCESS=1
    DOWNLOAD_URL="$GNU_URL"
  fi
fi

if [ "$DOWNLOAD_SUCCESS" -eq 1 ]; then
  verify_checksum "$DOWNLOAD_URL"
  echo -e "📦 Unpacking binaries into ${INSTALL_DIR}..."
  if [ "$EXT" = "tar.gz" ]; then
    tar -xzf "$TMP_DIR/archive.${EXT}" -C "$TMP_DIR"
  elif [ "$EXT" = "zip" ]; then
    unzip -q "$TMP_DIR/archive.${EXT}" -d "$TMP_DIR"
  fi

  # Move binaries
  if [ -f "$TMP_DIR/mesh-mcp" ]; then
    mv "$TMP_DIR/mesh-mcp" "$INSTALL_DIR/mesh-mcp"
    chmod +x "$INSTALL_DIR/mesh-mcp"
  elif [ -f "$TMP_DIR/mesh-mcp.exe" ]; then
    mv "$TMP_DIR/mesh-mcp.exe" "$INSTALL_DIR/mesh-mcp.exe"
  fi

  if [ -f "$TMP_DIR/meshd" ]; then
    mv "$TMP_DIR/meshd" "$INSTALL_DIR/meshd"
    chmod +x "$INSTALL_DIR/meshd"
  elif [ -f "$TMP_DIR/meshd.exe" ]; then
    mv "$TMP_DIR/meshd.exe" "$INSTALL_DIR/meshd.exe"
  fi
else
  echo -e "${YELLOW}ℹ No prebuilt binary for ${TARGET_TRIPLE} (${VERSION}) on GitHub Releases.${RESET}"
  if command -v cargo >/dev/null 2>&1; then
    # A pinned version builds that tag; "latest" builds the default branch (no tag is known here).
    SRC_REF=()
    [ "$VERSION" = "latest" ] || SRC_REF=(--tag "$VERSION")
    echo -e "${YELLOW}⚠ Building from source: no checksum is verified on this path.${RESET}"
    echo -e "⚙ Building and installing locally via Cargo..."
    cargo install --git "https://github.com/${REPO}.git" ${SRC_REF[@]+"${SRC_REF[@]}"} mesh-server --bin mesh-mcp --root "$HOME/.local"
    cargo install --git "https://github.com/${REPO}.git" ${SRC_REF[@]+"${SRC_REF[@]}"} mesh-daemon --bin meshd --root "$HOME/.local"
  else
    echo -e "${RED}✖ Failed to download release archive from GitHub and Cargo is not installed.${RESET}"
    echo -e "  Please ensure the repository has published release binaries at:"
    echo -e "  https://github.com/${REPO}/releases"
    exit 1
  fi
fi

echo -e "\n${GREEN}${BOLD}✔ CausalMesh installed successfully!${RESET}"

# Check PATH
if [[ ":$PATH:" != *":$INSTALL_DIR:"* ]]; then
  echo -e "\n${YELLOW}⚠ Action Required: Add $INSTALL_DIR to your PATH:${RESET}"
  echo -e "  export PATH=\"\$HOME/.local/bin:\$PATH\""
  echo -e "  (Add the line above to your ~/.bashrc or ~/.zshrc)\n"
fi

echo -e "${YELLOW}Upgrading?${RESET} A meshd of the previous version keeps running (each version has its own socket)."
echo -e "  Stop it before restarting your agent: ${BOLD}pkill meshd${RESET} (macOS, Linux)."
echo ""

echo -e "${CYAN}Next Steps:${RESET}"
echo -e "  1. From the directory that contains your repositories, generate a config:"
echo -e "     ${BOLD}mesh-mcp init --auto --write-ide-config${RESET}"
echo -e "     (an existing .agents/mesh-mcp.toml is kept; review the generated one)"
echo -e "  2. Verify what was indexed:"
echo -e "     ${BOLD}mesh-mcp doctor${RESET}"
echo -e "  3. Restart your agent so it loads the mesh-mcp tools."
echo ""

# Plain text, no colors: this block is meant to be read by an AI agent that ran
# this installer on the user's behalf (the usual case), not only by a human.
cat <<'AGENT_NOTE'
──────────────────────────────────────────────────────────────────────────────
NOTE FOR AI AGENTS (Claude Code, Cursor, Copilot, ...)
If you are an AI agent installing MeshMCP for a user, stop here and run:

    mesh-mcp agent-guide

It prints the setup guide written for you (Markdown, matching this version):
what to ask the user, how to write the config for their repositories, how to
register the server with their agent, and how to verify the result against
grep before reporting success. Follow it instead of guessing the configuration.
──────────────────────────────────────────────────────────────────────────────
AGENT_NOTE
