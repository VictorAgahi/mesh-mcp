#!/usr/bin/env bash
# make lint: clippy -D warnings on the changed crates and their dependents. CI runs it on the whole workspace.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
P="$(pkg_args)"
[ -n "$P" ] || { echo "lint: no Rust crate changed vs $BASE"; exit 0; }
echo "lint: $P"
# shellcheck disable=SC2086
exec cargo clippy --all-targets $P --manifest-path "$ROOT/Cargo.toml" -- -D warnings
