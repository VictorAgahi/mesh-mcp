#!/usr/bin/env bash
# make warm: seed this worktree's CARGO_TARGET_DIR from a warm baseline with an APFS clone (cp -c: instant, no
# disk cost until files diverge). Workspace crates rebuild (their path differs), registry deps and the tree-sitter
# C grammars do not. `make warm REFRESH=1` rebuilds the baseline from THIS worktree: run it on a fresh p9/base.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
BASELINE="${WARM_BASELINE:-$HOME/cargo-targets/dev-base}"
if [ "${REFRESH:-}" = "1" ]; then
  rm -rf "$BASELINE"
  CARGO_TARGET_DIR="$BASELINE" cargo test --workspace --no-run --manifest-path "$ROOT/Cargo.toml" 2>&1 | tail -2
  CARGO_TARGET_DIR="$BASELINE" cargo build -p mesh-server --manifest-path "$ROOT/Cargo.toml" 2>&1 | tail -1
  echo "warm: baseline refreshed at $BASELINE"; exit 0
fi
[ -d "$BASELINE" ] || { echo "warm: no baseline at $BASELINE; run: make warm REFRESH=1 (on a fresh p9/base)" >&2; exit 1; }
if [ -d "$CARGO_TARGET_DIR/debug" ]; then echo "warm: $CARGO_TARGET_DIR already has a debug dir, left alone"; exit 0; fi
mkdir -p "$(dirname "$CARGO_TARGET_DIR")"
cp -cR "$BASELINE" "$CARGO_TARGET_DIR"
echo "warm: cloned $BASELINE -> $CARGO_TARGET_DIR"
