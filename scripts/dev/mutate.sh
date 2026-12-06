#!/usr/bin/env bash
# make mutate: apply ONE sed mutation to a clean file, run the targeted test in the dev profile,
# print KILLED (test failed, good) or SURVIVED (test passed, the test does not guard the rule).
# The file is ALWAYS restored (trap: normal exit, Ctrl-C, SIGTERM, SIGHUP).
# usage: mutate.sh FILE SED CRATE [TEST|lib] [FILTER]     SED is a sed -E script, e.g. 's/>= 5/>= 6/'
# exit: 0 KILLED, 1 SURVIVED, 2 refused or the mutation changed nothing, 3 the mutant does not compile
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
FILE="${1:?FILE}"; SED="${2:?SED}"; CRATE="${3:?CRATE}"; TEST="${4:-lib}"; FILTER="${5:-}"
case "$FILE" in /*) ABS="$FILE" ;; *) ABS="$ROOT/$FILE" ;; esac
[ -f "$ABS" ] || { echo "mutate: no such file: $ABS" >&2; exit 2; }
REL="${ABS#"$ROOT"/}"
if [ -n "$(git -C "$ROOT" status --porcelain -- "$REL")" ]; then
  echo "mutate: refusing $REL: it has uncommitted changes (commit or stash first, so the restore is exact)" >&2; exit 2
fi
BAK="$(mktemp)"; MUT="$(mktemp)"
cp -p "$ABS" "$BAK"
# plain cp, not cp -p: a fresh mtime makes cargo rebuild the restored file instead of trusting the mutant build
restore() { cp "$BAK" "$ABS"; rm -f "$BAK" "$MUT"; }
trap restore EXIT
trap 'exit 130' INT TERM HUP
sed -E -e "$SED" "$ABS" > "$MUT"
if cmp -s "$ABS" "$MUT"; then echo "mutate: the sed script changed nothing in $REL" >&2; exit 2; fi
cp "$MUT" "$ABS"
echo "mutate: applied to $REL:"; diff "$BAK" "$ABS" | head -10 || true
T=(-p "$CRATE" --manifest-path "$ROOT/Cargo.toml" --lib)
if [ "$TEST" != "lib" ] && [ -n "$TEST" ]; then T=(-p "$CRATE" --manifest-path "$ROOT/Cargo.toml" --test "$TEST"); fi
if ! cargo test "${T[@]}" --no-run >/dev/null 2>&1; then echo "BROKEN: the mutant does not compile (not a valid mutation)"; exit 3; fi
if cargo test "${T[@]}" ${FILTER:+-- "$FILTER"} >/dev/null 2>&1; then echo "SURVIVED: $REL ($SED)"; exit 1; fi
echo "KILLED: $REL ($SED)"
