# Measurements

This page says what was measured, how, with what result and with what limits, and what has not
been measured. It replaces the earlier dated log of per-change measurements (it is in the Git
history). If a number is not here, it has not been measured; the README quotes this page and
nothing else.

The harnesses are listed in [`benchmarks.md`](benchmarks.md). Per-stack event extraction is in
[`eda-support-matrix.md`](eda-support-matrix.md) (generated) and [`eda-known-limits.md`](eda-known-limits.md).

---

## 1. Method

- **Blind truth.** For the agent benchmark, the expected answer was built by agents that never ran
  MeshMCP, then hand-checked and re-checked in a second pass. For extraction recall, the truth is a
  cold regex scan of the source, checked by hand per repository, not an oracle. For gRPC, the truth
  is written by hand from each project's source (`tests/golden/*.expected.yaml`), never from
  MeshMCP output.
- **Pre-registered bars.** Agent benchmark and out-of-sample checks only: the pass bar and the
  verdict rule were written before the runs. Extraction recall has no pre-registered bar; the gRPC
  golden is hand-written regression truth; performance is one machine, measured once.
- **Blind configuration.** Where MeshMCP was configured for an unseen system, a blind agent did it
  by following `mesh-mcp agent-guide`, without seeing the truth.
- **Two scoring rules.** *Lenient*: a truth item is found when its name is found. *Strict*: its
  name and the same file as the truth. Both are reported when they differ.
- **Sample size.** Agent benchmark: 3 runs per task per arm, 3 tasks per system. Out-of-sample
  checks: 5 or 6 tasks per repository. Small samples: read the figures as orders of magnitude,
  not as rates.
- **Model.** `claude-sonnet-5-5` for every agent run of the main benchmark.
- **Isolation.** Isolated `HOME` and a private daemon socket, so a run never reuses another
  daemon's cache.

---

## 2. Agent benchmark (three unseen systems)

Question, fixed: "I must modify job X: give me everything that ends up triggering X, and everything
X triggers to the end of the chain", answered with `path:line`.

| System | Stack | Size |
| :--- | :--- | :--- |
| PostHog | Python, Django, Celery, Temporal | about 3M lines of Python |
| Twenty | TypeScript, NestJS, BullMQ | about 740k lines of server code |
| Squidex | C#, .NET, event-sourced CMS | about 127k lines |

Three tasks per system, 3 runs per task per arm, 81 runs, 13.91 USD. Arms: **A** agent alone;
**C** MeshMCP installed with the `CLAUDE.md` routing text that `mesh-mcp init` writes; **F** MeshMCP
named in the prompt.

**Unprompted use (arm C): 0 calls in 27 runs.** The routing text says plain search is right for an
exact name, and every task names its job. Pre-registered verdict, A against C: no gain on any of
the three systems.

**Forced use (arm F), 1 to 2 calls per run.** Recall (lenient), median time, median cost:

| System | A | F |
| :--- | :--- | :--- |
| PostHog | 0.93 / 49 s / 0.18 USD | 0.95 / 70 s / 0.21 USD |
| Twenty | 0.77 / 57 s / 0.23 USD | 0.70 / 54 s / 0.19 USD |
| Squidex | 0.40 / 32 s / 0.11 USD | 0.40 / 32 s / 0.15 USD |

Strict recall: PostHog A 0.62, F 0.72; Twenty A 0.77, F 0.70; Squidex A 0.32, F 0.33.

**Conclusion.** MeshMCP did not make the agent faster, cheaper or more complete on these
questions. An agent with grep follows job chains whose hops are literal names quickly; where grep
fails (runtime registries, a C# command bus), MeshMCP fails too.

**Earlier run** (6 smaller tasks, 54 runs, 5.04 USD): 54 of 54 correct in every arm; MeshMCP used
in 0 of 18 runs in one arm and 4 of 18 in another; no net cost difference. With forced use, cost
+13 %, time -8 %, and one task clearly faster because the answer was compact and complete.

**Limits.** One model, one question type, n = 9 runs per arm and system (3 tasks, 3 runs each).
The one visible gap is PostHog strict recall, 0.62 for A against 0.72 for F (+0.10), while lenient
recall is 0.93 against 0.95; the run-to-run spread is not published, so no gap here is claimed as
significant. Not tested: questions that name nothing ("what happens when a user cancels"),
cross-repository joins, weaker models.

---

## 3. The tool alone, on the same systems

No agent: the tool's own answer, strict recall of the expected rows.

| System | Result |
| :--- | :--- |
| PostHog | zero configuration 0.75 to 1.0 on 5 of 6 directions (upstream and downstream, three tasks), 0 on the sixth; blind configuration identical. Index plus 6 queries about 60 s, peak RSS about 3.6 GB, index cache 662 MB, cold index 66 s |
| Twenty | zero configuration 0 everywhere; blind configuration: task 2 upstream 7 of 8, downstream 4 of 4, task 3 downstream 2 of 3, the rest low |
| Squidex | about 0 with or without configuration. C# has no call facts: the hops are same-file guesses, and route, command, aggregate is not connected |

---

## 4. Out-of-sample checks

Blind truth, blind configuration, pass bar written before the run.

| Repository | Result |
| :--- | :--- |
| immich (TypeScript) | 0 of 6 pass (control 0 of 6) |
| paperless-ngx (Python, Django) | 0 of 6 pass |
| baserow (Python, Django) | blind configuration 0 of 5; zero configuration 1 of 5 (Django signal receivers) |
| saleor, novu, vendure (blind configuration) | event coverage 2.2 % to 95.1 % after ignore rules (35.6 % raw); task recall mostly unchanged; best in-sample run (after fixes) 2 of 6 |

After fixes designed from the baserow failure (Celery canvas, queue names), the same repository
scores 2 of 5. That is an in-sample diagnostic on the repository the fixes were designed from, not
a generalisation claim.

**Reading.** Zero-configuration extraction covers common library calls. A codebase's own dispatch
idioms need configuration. An agent that writes the configuration reaches high coverage numbers
mostly through ignore rules, which raises the coverage figure without raising task recall.

---

## 5. Extraction recall at scale

Cold regex truth, checked by hand, on 30 public repositories (pinned commits), default
configuration, no recipes. Production producer and consumer sites that the indexer reports, out of
the sites the scan found:

- Overall: **541 of 1016 (53 %)**; held-out repositories: **43 %**.
- Supported: Axon, Spring Cloud Stream, NestJS CQRS. Partial: NATS, RabbitMQ, MediatR. Minimal:
  Kafka clients (26 of 103). Not read: Eventuate Tram, in-house C# typed buses, Dapr, Wolverine,
  Debezium, hand-made Python buses.
- Per stack, with the statuses: [`eda-support-matrix.md`](eda-support-matrix.md).

**Limits.** The first 16 repositories were chosen to contain frameworks and in-house buses; read
the figure by corpus group in the matrix rather than the overall one. A site found is not a topic
linked. Python Celery and Django signal support was added after this run, with no new matrix run.

---

## 6. Contracts and determinism

- **gRPC edges**: 27 hand-written gRPC edges in online-boutique (14) and otel-demo (13), pinned
  commits (`scripts/golden/repos.txt`): precision 1.0, recall 1.0. bank-of-anthos has no gRPC edges
  (HTTP only); it only checks that none is invented. The truth is hand-written regression truth,
  not blind. Enforced on every pull request (`.github/workflows/golden.yml`). It is a regression
  gate, not a measure of accuracy on your code. Only gRPC edges are scored; Kafka chains and
  HTTP routes have hand-written truth but no scorer.
- **Event golden corpus** (synthetic and example fixtures): true positives 352, false positives 1,
  false negatives 14, 36 of 40 chains in order, content hash `f957e7c3bd72`, two runs byte-identical.
  Fixtures, not real code.
- **Determinism**: indexing the same content gives the same index; `scripts/determinism.sh` requires
  one fingerprint over 5 sequential and 8 concurrent runs per example workspace (CI gate).

---

## 7. Performance

kubernetes, 30,526 files, 2026-11-19, one machine, release build:

| What | Result |
| :--- | :--- |
| Cold ready | 8 to 17 s, load-dependent |
| Daemon RSS, one view | 350 to 380 MB |
| Second worktree ready (shared cache) | 2.5 s |
| 4 concurrent sessions ready | 8.1 s, one daemon, about 410 MB in total |
| Incremental reload on 30k files | median 106 ms |

PostHog: see section 3 (peak RSS about 3.6 GB). Single-machine measurements, not guarantees for
your hardware.

---

## 8. What is not measured

- Questions that name nothing, cross-repository joins, weaker models (agent benchmark).
- Rust, Kotlin, Scala, C++, Ruby, PHP and Swift extraction against any truth; event recall per
  language other than through the stacks in the matrix (the Axon and Spring Cloud Stream rows
  cover Java and Kotlin together, so Kotlin has no figure of its own).
- Accuracy of HTTP route extraction, and of `analyze_impact` beyond one hop.
- Hundreds of roots in one workspace, many worktrees at once, a `meshd` left running for weeks.
- Stacks outside the matrix corpus (AWS SQS/SNS, Google Pub/Sub, Azure Service Bus beyond the C#
  client, Akka, Vert.x, Quarkus beyond SmallRye, Ruby, PHP, Rust event idioms).
- Any comparison with language servers or code-search products.
- A claim that MeshMCP saves an agent tokens, time or cost: the measurement above found none.
