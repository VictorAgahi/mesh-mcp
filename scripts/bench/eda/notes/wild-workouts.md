# wild-workouts (ThreeDotsLabs @ 8ecfcdf) -- CONTROL

Expectation: zero production event sites. Result: 0 sites (truth/wild-workouts.json is empty).

## Proof
rg --no-ignore-vcs -i over *.go, *.ts, *.vue, *.js (excluding node_modules) for `pubsub|watermill|amqp|rabbit|kafka|nats|publish\(|\.Subscribe|eventbus|PublishMessage|nsq|sqs|sns|asynq|machinery|redis` returned no hits. Case-insensitive `\bevent` over *.go: no hits. Only mentions of pubsub/kafka/rabbit are in go.work.sum / yarn.lock / package-lock.json (dependency hashes). The repo is DDD/CQRS with synchronous command/query handlers and Firestore/gRPC/HTTP, no message broker.

## Numbers
producers 0, consumers 0, bindings 0, test sites 0, dynamic 0. Precision N/A. No patterns added or changed for this repo; no false positives.

## Anchors
Absence anchor: any future run reporting a producer or consumer here is a regression (false positive).
