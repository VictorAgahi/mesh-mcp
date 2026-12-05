#!/usr/bin/env bash
# make tools-refresh: build the stable mesh-mcp used by `make symbols` (release, from THIS worktree: run it on a
# fresh p9/base) into ~/cargo-targets/dev-tools/mesh-mcp. The build dir is kept so the next refresh is incremental.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
B="$HOME/cargo-targets/dev-tools-build"
CARGO_TARGET_DIR="$B" cargo build --release -p mesh-server --manifest-path "$ROOT/Cargo.toml" 2>&1 | tail -1
mkdir -p "$HOME/cargo-targets/dev-tools"
cp "$B/release/mesh-mcp" "$HOME/cargo-targets/dev-tools/mesh-mcp"
echo "tools-refresh: $HOME/cargo-targets/dev-tools/mesh-mcp from $(git -C "$ROOT" rev-parse --short HEAD)"
