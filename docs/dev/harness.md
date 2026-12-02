# Agent harness (v0)

Scripts first: anything a script can decide (format, clippy, golden scorer, recall, `scripts/dev/drift.py`) is not a model's job.

| Role | File | Model | Writes code |
| :-- | :-- | :-- | :-- |
| planner | `.claude/agents/planner.md` | Opus | no |
| implementer | `.claude/agents/implementer.md` | Sonnet | yes, one worktree per ticket |
| reviewer | `.claude/agents/reviewer.md` | Opus | no |

One writer per ticket; reads and reviews may run in parallel. A role that does not pay for itself is removed.
Spawning any of them spends usage: the user agrees to it first.

## Retro, at the end of a ticket

1. Propose at most 3 learnings, each with its proof (the correction made, or the test that shows it).
2. The reviewer accepts or rejects each one, then the user does.
3. File an accepted one in its area playbook (`docs/dev/areas/`) or skill, with the date. A playbook holds at most 60 lines
   (checked by `scripts/dev/drift.py`): to add an entry, remove one.

## Keep or drop

The harness must lower usage per ticket over two sprints. If it does not, simplify it.
