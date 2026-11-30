#!/usr/bin/env bash
# make verify: release build + the golden event scorer run twice (trace_flow chains); the two runs
# must be byte-identical. EXPECT (optional, first 12 hex of shasum) is the hash the base produces:
# it is passed in, never hard-coded, because it changes with every extraction change.
# usage: verify.sh [WT=<worktree>] TARGET=<target dir name under ~/cargo-targets> [EXPECT=<sha12>]
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
WT="${WT:-$ROOT}"; TARGET="${TARGET:?TARGET=<name under ~/cargo-targets>}"; EXPECT="${EXPECT:-}"
TGT="$HOME/cargo-targets/$TARGET"; BIN="$TGT/release/mesh-mcp"
CARGO_TARGET_DIR="$TGT" cargo build --release -p mesh-server --manifest-path "$WT/Cargo.toml" 2>&1 | tail -2
for i in 1 2; do
  HOME_TMP="$(mktemp -d)"
  HOME="$HOME_TMP" MESH_AUDIT_DB="$HOME_TMP/a.db" perl -e 'alarm 600; exec @ARGV' \
    python3 "$WT/scripts/golden/score_events.py" "$WT"/tests/golden/events/*.expected.yaml --binary "$BIN" --chain-tool trace_flow --json 2>/dev/null \
    | python3 -c "import json,sys;d=json.load(sys.stdin);d.pop('binary');print(json.dumps(d,sort_keys=True))" > "$TGT/score_$i.json"
  rm -rf "$HOME_TMP"
done
H1="$(shasum "$TGT/score_1.json" | cut -c1-12)"; H2="$(shasum "$TGT/score_2.json" | cut -c1-12)"
echo "run1 $H1  run2 $H2"
python3 -c "import json;d=json.load(open('$TGT/score_1.json'))['all'];d=d.get('total',d);print({k:d[k] for k in ('tp','fp','fn','chains_total','chains_in_order') if k in d})"
echo "BIN=$BIN"
[ "$H1" = "$H2" ] || { echo "verify: FAIL, two runs differ (non-determinism)"; exit 1; }
if [ -n "$EXPECT" ] && [ "$EXPECT" != "$H1" ]; then echo "verify: DIFFERS from expected $EXPECT: explain every delta item by item"; exit 1; fi
echo "verify: OK ($H1)"
