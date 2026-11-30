#!/usr/bin/env bash
# make ci-local: what the Linux PR CI runs, in the same order (release builds included: slow, rarely needed).
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
M="--manifest-path $ROOT/Cargo.toml"
export RUSTFLAGS="${RUSTFLAGS:--D warnings}"
# shellcheck disable=SC2086
{
  cargo fmt --all --manifest-path "$ROOT/Cargo.toml" -- --check
  cargo clippy --workspace --all-targets $M -- -D warnings
  if cargo nextest --version >/dev/null 2>&1; then cargo nextest run --workspace --no-fail-fast $M; cargo test --workspace --doc $M; else cargo test --workspace $M; fi
  cargo build --release -p mesh-server $M
  MESH_MCP_BIN="$CARGO_TARGET_DIR/release/mesh-mcp" "$ROOT/scripts/determinism.sh"
  cargo build --workspace --release $M
  "$CARGO_TARGET_DIR/release/mesh-mcp" doctor
  MESH_BIN_DIR="$CARGO_TARGET_DIR/release" "$ROOT/scripts/test_install_pilot.sh"
}
echo "ci-local: done (golden corpus job: scripts/golden/fetch.sh + .github/workflows/golden.yml, not repeated here)"
