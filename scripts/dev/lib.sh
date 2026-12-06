#!/usr/bin/env bash
# Shared helpers for scripts/dev/*. Source it; never run it. No `cd` is used: every path is absolute.
set -euo pipefail

ROOT="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
BASE="${BASE:-origin/p9/base}"
# Where per-worktree target dirs, the warm baseline and the stable tool binary live.
MESH_DEV_DIR="${MESH_DEV_DIR:-$HOME/.cache/mesh-mcp-dev}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$MESH_DEV_DIR/$(basename "$ROOT")}"

# Files changed since the merge-base with $BASE: commits, working tree and untracked files.
changed_files() {
  local mb
  mb="$(git -C "$ROOT" merge-base HEAD "$BASE" 2>/dev/null || git -C "$ROOT" rev-parse HEAD)"
  { git -C "$ROOT" diff --name-only "$mb"; git -C "$ROOT" ls-files -o --exclude-standard; } | sort -u
}

# Crates to build for the changed files, in dependency order, dependents included
# (a change in mesh-core can break mesh-parsers, mesh-server and mesh-daemon).
# A change to Cargo.toml / Cargo.lock selects every crate.
changed_crates() {
  local all=(mesh-core mesh-parsers mesh-server mesh-daemon) f c start=9
  while IFS= read -r f; do
    case "$f" in
      Cargo.toml|Cargo.lock|.cargo/*) start=0 ;;
      crates/*) c="${f#crates/}"; c="${c%%/*}"
        for i in 0 1 2 3; do [ "${all[$i]}" = "$c" ] && [ "$i" -lt "$start" ] && start=$i; done ;;
    esac
  done < <(changed_files)
  [ "$start" -le 3 ] && printf '%s\n' "${all[@]:$start}" || true
}

# "-p a -p b" for the changed crates, empty when none.
pkg_args() { local c; for c in $(changed_crates); do printf -- '-p %s ' "$c"; done; }
