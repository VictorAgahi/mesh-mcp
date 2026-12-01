# Results log

Each run is `compare.py --label <label>`; the per-repo JSON lands in `results/<label>/`. Compare two runs with
`--baseline results/<old-label>` (lost / new sites), or a run against the truth (recall, precision, per broker).

## p9base-701c76a-depth10 (2026-11-30): 9.0.0 candidate (p9/base after T19), default config, no recipes, crawl depth 10

Recall of the cold truth (production producer/consumer sites), by broker, all 16 repos: kafka 4/66, rabbit 4/30, nestcqrs 7/9,
masstransit 1/3, redis 1/3, everything else 0 (axon 237, scs 143, tram 52, mediatr 46, eshopbus 37, dapr 21, wolverine 14).
Lost sites split by file depth (more than 10 levels under the repo root = never read): kafka 22 deep / 40 shallow, tram 17 / 35,
axon 58 / 179, scs 9 / 134, smallrye 9 / 0, outbox 7 / 0. Depth explains a minority of the losses.

Known cause of a shallow Kafka loss (sample-spring-kafka-microservices): `template.send("orders", ...)` on a field typed
`KafkaTemplate<K, V>` but not named `kafkaTemplate` is not read as a producer (java.rs detects the receiver name).

Caveats: the truth is a regex scan (see notes/<repo>.md for the precision and recall check of each repo); in-process buses
(mediatr, inproc, springevent) and annotation-only models (axon) are in the truth but are not what mesh-mcp 9.0 models as topics.

## Crawl depth sweep (build with the depth read from an environment variable, 4 values, one run each)

Files scanned, depth 10 -> 16 (24 and 100 give the same file count as 16 on every repo): kubernetes 30,527 -> 31,255,
vscode 18,208 -> 18,642, deno 14,548 -> 14,553, react 7,164 -> 7,250, grpc 10,246 -> 10,335, googleapis unchanged,
rust-lang 61,989 -> 62,014, linux 95,578 -> 95,701; event-driven set: ftgo 457 -> 506, eventuate 83 -> 191, debezium 1,066 -> 1,270,
digital-restaurant 311 -> 402, spring-cloud-stream-samples 581 -> 608, petclinic 155 -> 202, dapr samples 763 -> 786.
Wall time and peak RSS do not move with depth beyond run-to-run noise (kubernetes 7.3 s / 586-610 MB at every depth; rust-lang RSS
varies 4.0 to 7.7 GB between runs without a file-count change, so that is noise, not depth).

## 8.0.1 against the 9.0.0 candidate (2026-11-30, no recipes, default config)

Totals over the 16 repositories, 704 production truth sites (production producers + consumers found by the cold scan):

| Run | Truth sites found | Recall | mesh-mcp sites | Matched / mesh sites |
| :-- | --: | --: | --: | --: |
| 8.0.1, depth 10 (`v8.0.1-depth10`) | 5 | 0.7 % | 6 | 83.3 % |
| p9/base after T19, depth 10 (`p9base-701c76a-depth10`) | 17 | 2.4 % | 33 | 51.5 % |
| + T20 depth 24 (`p9base-T20-depth24`) | 17 | 2.4 % | 33 | 51.5 % |
| + T21 typed Java producers (`p9base-T21`) | 22 | 3.1 % | 38 | 57.9 % |

By broker, 8.0.1 -> candidate: kafka 4/66 -> 9/66, rabbit 0/30 -> 4/30, nestcqrs 0/9 -> 7/9, masstransit 0/3 -> 1/3, redis 1/3 -> 1/3.

Reading the "Matched / mesh sites" column: 8.0.1 reports very few sites, so little can be wrong. Of the 16 candidate sites the truth does
not contain, 12 are one site repeated (digital-restaurant AMQPMessageSourceConfiguration.java:21, 3 names x 4 rows, L20), 2 are NestJS
queries (L21) and 2 are false positives (L18 lifecycle listener, L19 email address). Whether the 12 repeated rows are real consumers
was not verified. The recall figure is low because most idioms of these repositories are listed as open limits in
`docs/eda-known-limits.md`; the ledger says which ones a regex recipe can reach (ftgo 0 -> 34 of 50).

Volontariapp (own project, real config, `eda_unresolved_share.py`): 136 topics, no producer 82 (60.3 %), no consumer 31 (22.8 %): identical to
the phase 5 measurement; T20 and T21 do not touch that TypeScript workspace.

## 30 repositories, p9/base `35d33bc` (run `D-35d33bc`, 2026-12-01)

The corpus grew from 16 to 30 repositories (pilot of 5, batch of 9; `split` fixed before cloning) and the truth scan was fixed
(`notes/`). The production sites of the first 16 did not change.

| Group | No recipes | With `recipes/` |
| :-- | --: | --: |
| First 16 (frameworks, in-house buses) | 22/704 (3.1 %) | 57/704 (8.1 %) |
| 14 added | 137/312 (43.9 %) | 137/312 (no recipe written for them) |
| 14 added without `nats.java` | 60/117 (51.3 %) | 60/117 |
| All 30 | 159/1016 (15.6 %) | 194/1016 (19.1 %) |

Per topic (`linked_topics.py D-35d33bc`): 182 literal topics, 67 with both ends in the truth; mesh-mcp sees 73 and reports both ends for 17
(77 and 17 with recipes). Held-out is 97/229, but 195 of those 229 sites are the `nats.java` library: without it, 20/34, and those 20 all
come from one NestJS CQRS repository (the three other held-out repositories: 0/14). The added repositories do not show that a "typical
project" reaches 51 %: it depends on the library (NestJS CQRS 100 % and 71 %, Spring AMQP 79 %, aiokafka 62 %, Python Kafka with variable topics 0 %).

Recipes cover only two repositories: ftgo (62 lines of TOML, 48 without comments and blanks) and eventuate (78, 60). The configuration curve (step E) is not measured further.

## After the three reader tickets, p9/base `11d57ab` (run `night-11d57ab`, 2026-12-01)

| Run | Sites found / truth | Topics linked by mesh-mcp / linked in truth |
| :-- | --: | --: |
| `35d33bc` (`D-35d33bc`) | 159/1016 (15.6 %) | 17/67 |
| + T27 Axon (#150) | 396/1016 | not measured |
| + T28 Spring Cloud Stream (#151) | 514/1016 | not measured |
| + T29 MediatR (#152) | 535/1016 (52.7 %) | 26/67 |

Read with care:
- Each of Axon (237 sites) and Spring Cloud Stream (118 found) comes from ONE repository, which was also the one the worker could
  read, and no held-out repository uses either. These figures do not show that another Axon or Spring Cloud Stream project does
  as well. Both readers follow framework annotations, imports and configuration keys, but that is an argument, not a measure.
- digital-restaurant repeats the same services in several application variants, so its 237 sites are far fewer distinct events.
- MediatR is the one ticket with a held-out check: 2/3 on CleanArchitecture (3 sites only), 19/56 on the dev repositories.
- Held-out total: 97/229 -> 99/229. Apart from those 2 sites, the night's readers changed nothing on held-out code.
- Sites grew much more than linked topics: Axon sites have no literal name in the truth, so they count in no topic figure.
- No recipe was written for the added repositories. The recipe run only differs for ftgo and eventuate.

## + T30 Kafka Streams (#155), p9/base `8ac0f4c` (run `T30`, 2026-12-01)

541/1016 sites (53.2 %), 28/67 linked topics. First 16 repositories: 402/704 (57.1 %). Kafka Streams added 6 of the 29 sites it
targeted: 17 take their name from MicroProfile `@ConfigProperty` (not read), 6 build it at run time.
