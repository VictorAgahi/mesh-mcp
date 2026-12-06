#!/usr/bin/env bash
# make t: ONE test binary (or --lib) in the dev profile with a name filter. Never --release.
# usage: t.sh CRATE [TEST|lib] [FILTER]
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
CRATE="${1:?usage: t.sh CRATE [TEST|lib] [FILTER]}"; TEST="${2:-lib}"; FILTER="${3:-}"
sel=(--lib); [ "$TEST" = "lib" ] || [ -z "$TEST" ] || sel=(--test "$TEST")
[ "$TEST" = "all" ] && sel=()
exec cargo test -p "$CRATE" ${sel[@]+"${sel[@]}"} --manifest-path "$ROOT/Cargo.toml" ${FILTER:+-- "$FILTER"}
