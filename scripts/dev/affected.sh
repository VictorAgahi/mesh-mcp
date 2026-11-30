#!/usr/bin/env bash
# make affected: changed files vs $BASE -> areas (scripts/dev/areas.json) -> run ONLY those tests (dev profile).
# The full suite is CI's job (.github/workflows/ci.yml), not this script's.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
PLAN="$(changed_files | python3 -I "$(dirname "${BASH_SOURCE[0]}")/areas.py")"
[ -n "$PLAN" ] || { echo "affected: no Rust or tooling file changed vs $BASE: nothing to run"; exit 0; }
echo "affected: changed vs $BASE -> areas:"; echo "$PLAN" | awk -F'\t' '{print "  " $1 "  " $3 "  (playbook: " ($2==""?"-":$2) ")"}'
fail=0
while IFS=$'\t' read -r _ _ test; do
  case "$test" in
    cmd:*) echo "==> ${test#cmd:}"; (builtin cd "$ROOT" && bash -c "${test#cmd:}") || fail=1 ;;
    *) IFS=: read -r c t f <<<"$test"; echo "==> make t CRATE=$c TEST=${t} FILTER=${f}"
       "$(dirname "${BASH_SOURCE[0]}")/t.sh" "$c" "$t" "${f:-}" || fail=1 ;;
  esac
done <<<"$PLAN"
echo "affected: this is NOT the full suite. CI runs it on the PR (cargo test --workspace, determinism, release smoke)."
exit $fail
