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
