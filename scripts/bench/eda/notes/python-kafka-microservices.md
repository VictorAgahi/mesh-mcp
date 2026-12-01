# python-kafka-microservices (https://github.com/ifnesi/python-kafka-microservices @ 506301a) -- held-out

Kind: eda. Sparse: whole repository.

## Numbers (generated, truth scanner 663124af7a0c)
| broker / role / prod or test | sites |
| :-- | --: |
| kafka / consumer / prod | 4 |
| kafka / producer / prod | 5 |

Dynamic production sites (name not literal): 9. Max file depth 5, files deeper than 10: 0.

## Precision (from the sample)
9 of 9 real (`PRODUCER.produce(`, `CONSUMER.subscribe(`), all with a non-literal topic.

## Recall holes (from the unmatched clusters)
- The first scan found 0 sites: every row required a literal topic on the call line. Fixed by `py.kafka.send.dyn` / `py.kafka.subscribe.dyn`.
- Remaining clusters (`send_from_directory`, `Producer(`/`Consumer(` constructors in utils/__init__.py) are not sites.

## Anchors
app/msvc_assemble.py:118 producer; app/msvc_assemble.py:127 consumer
