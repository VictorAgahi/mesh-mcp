# Grep-weak A/B task set (backlog 17, frozen before any run)

Three read-only questions whose topic names are not written at the publish or subscribe site, judged by exact set
equality (`tasks.py check`). Truth: sources read at the pinned commit, without mesh-mcp; evidence per line in the lead's
write-up (`~/.claude/plans/v9-TASKS17-PROPOSAL.md`, not in the repository), summarised here. Purpose: arm A (no tool)
against arm F (`run.py`, the prompt names MeshMCP), what the tool is worth once used. The value-first pass (#194) found
MeshMCP blind or partial on all three; #195, #196, #197 made it read them (10/10, 5/5, 5/5 on `p9/base` 286703a).

| task | repository @ commit | why one grep is not enough |
| :-- | :-- | :-- |
| T1 | python-kafka-microservices @ 506301a | every topic is `SYS_CONFIG["kafka-topics"][key]`, the key resolves in `app/config/webapp.ini`; README claims a producer of `PIZZA_STATUS` the code does not have |
| T2 | kafka-for-developers-using-spring-boot @ c617a03 | retry topic from `${topics.retry}`, dead-letter topics only in `@Value` fields read by a recoverer the listener container factory bean wires, producer topic in a field passed through a helper; three dead sites (`//@Component`, disabled config, disabled scheduler) |
| T3 | spring-cloud-stream-samples @ 2ff1168, `kafka-e2e-kotlin-sample/` | code names only logical bindings (`Source`, `@Input`, `@SendTo`), topics in each service's yml; the shipment goes back onto `order` |

Limits. These shapes were chosen where grep is weak and MeshMCP was then fixed to read them: a win of F here says the
tool helps on these shapes, not in general. T3 comes from the official Spring samples (the model may know it). The
checker keeps case: topic names are case-sensitive on the broker, and mesh-mcp shows lower-cased topic keys
(`pizza_status`, `library-events.retry`), so an F agent that copies them without checking fails T1 and T2. The first word
of a line is reduced to its last path component (`app/webapp.py` = `webapp.py`); `publish` reads as `produce`. T3 asks
for application topics only (Kafka Streams changelog and repartition topics left out).

```bash
python3 tasks.py selftest
python3 tasks.py prepare ~/bench-ab17/ws          # refuses existing copies
mkdir -p ~/bench-results/ab17                    # outside the copies' parent
python3 ../run.py --tasks ~/bench-ab17/ws/tasks.json --arms A F --reps 3 --results ~/bench-results/ab17/results.jsonl \
  --exclude-claude-md "$HOME/.claude/**" --mesh-binary PATH/mesh-mcp --mesh-config UNUSED_EACH_TASK_HAS_ITS_OWN --model MODEL \
  --max-budget-usd 0.5 --reset-worktree --claude-arg=--allowedTools --claude-arg=mcp__mesh-mcp
```
