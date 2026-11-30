#!/usr/bin/env bash
# make check: cargo check (all targets, dev profile) on the changed crates and their dependents.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
P="$(pkg_args)"
[ -n "$P" ] || { echo "check: no Rust crate changed vs $BASE"; exit 0; }
echo "check: $P"
# shellcheck disable=SC2086
exec cargo check --all-targets $P --manifest-path "$ROOT/Cargo.toml"
