#!/usr/bin/env bash
# Gate-3 campaign launcher. Dry run by default (prints the plan, the ceiling, one example command; spends nothing).
# A paid run needs EXECUTE=1 and MESH_AB_APPROVED_RUNS=48 in the environment, and the user's agreement to CEILING.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WS="${WS:-$HOME/bench-ws/ab-9.1}"
CEILING="${CEILING:-12}"
# The session's own CLAUDE* variables would reach the child agent.
for v in $(env | sed -n 's/^\(CLAUDE[A-Za-z_0-9]*\)=.*/\1/p'); do unset "$v"; done
exec python3 "$HERE/../run.py" --tasks "$WS/tasks.json" --arms A C D E --reps 3 \
  --routing-file "$WS/routing-askmesh.md" \
  --arm-suffix "D=$WS/suffix-D.txt" --arm-suffix "E=$WS/suffix-E.txt" \
  --exclude-claude-md "$HOME/.claude/**" --results "$WS/results.jsonl" \
  --mesh-binary "$WS/bin/mesh-mcp" --mesh-config "$WS/cfg/eShop.toml" \
  --model claude-sonnet-5-5 --max-budget-usd 1 --max-total-usd "$CEILING" --reset-worktree \
  --claude-arg=--setting-sources --claude-arg=project,local \
  --claude-arg=--allowedTools --claude-arg=mcp__mesh-mcp \
  ${EXECUTE:+--execute}
