#!/usr/bin/env python3
"""Self-check of the corpus tooling (no network, no mesh-mcp binary). usage: test_tools.py"""
import os
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import bench_repo  # noqa: E402
import sample  # noqa: E402
import scan_truth  # noqa: E402
import unmatched  # noqa: E402


def rejected(row):
    try:
        bench_repo.check_entry(row)
    except ValueError:
        return True
    return False


def main():
    good = dict(name="a-b.c", url="https://github.com/o/r", sha="a" * 40, sparse=["src/x"], split="held-out")
    assert not rejected(good)
    for key, value in (("name", ".."), ("name", "a/b"), ("url", "ext::sh -c id"), ("url", "file:///etc"),
                       ("sha", "main"), ("sparse", ["--help"]), ("sparse", ["a/../.."]), ("sparse", ["/etc"]),
                       ("alias", "../x"), ("split", "test")):
        assert rejected({**good, key: value}), (key, value)

    sites = [["f.java", n, "producer", "kafka", "t", False, "p"] for n in range(1, 41)]
    sites += [["f.java", 99, "binding", "kafka", "t", False, "p"], ["T.java", 1, "producer", "kafka", "t", True, "p"]]
    drawn, total = sample.pick(sites, 25)
    assert total == 40 and len(drawn) == 25
    assert drawn == sample.pick(list(reversed(sites)), 25)[0], "the draw must not depend on input order"

    with tempfile.TemporaryDirectory() as tmp:
        t2 = os.path.join(tmp, "truthfix")
        os.makedirs(t2)
        Path(t2, "C.java").write_text('//@KafkaListener(topics = "gone")\n * @KafkaListener(topics = "javadoc")\n@KafkaListener(topics = "kept")\n')
        Path(t2, "g.go").write_text('import "github.com/segmentio/kafka-go"\nfunc f(r *kafka.Reader, w *kafka.Writer) {}\n'
                                    'a := kafka.NewReader(cfg)\nb := &kafka.Writer{}\n')
        Path(t2, "p.py").write_text('from confluent_kafka import Producer\nPRODUCER.produce(\n    TOPIC)\nCONSUMER.subscribe(TOPICS)\n'
                                    'producer.produce("lit")\n# PRODUCER.produce(OLD)\nproducer.send_and_wait(\n    "next-line")\n * x\n')
        Path(t2, "K.py").write_text('c = AIOKafkaConsumer(\n    bootstrap_servers="localhost:9092")\nd = KafkaConsumer("orders", group_id="g")\n')
        Path(t2, "R.java").write_text('import org.springframework.amqp.rabbit.core.RabbitTemplate;\nrabbitTemplate.convertAndSend("Hello World");\n'
                                      'rabbitTemplate.convertAndSend("ex", msg);\n')
        Path(t2, "N.java").write_text('import io.nats.client.Connection;\nnc.publish("subj", data);\nnc.subscribe(subject);\n')
        Path(t2, "h.go").write_text('import "github.com/rabbitmq/amqp091-go"\nd, _ := queue.Consume()\nlog("could not consume")\n'
                                    'ch.Consume("jobs", "", true)\n')
        names = {(s[0], s[1]): s[4] for s in scan_truth.scan_repo(t2)[0] if s[0] in ("K.py", "R.java", "N.java", "h.go")}
        assert names == {("K.py", 1): None, ("K.py", 3): "orders", ("R.java", 2): None, ("R.java", 3): "ex",
                         ("N.java", 2): "subj", ("N.java", 3): None, ("h.go", 2): None, ("h.go", 4): "jobs"}, names
        for extra in ("K.py", "R.java", "N.java", "h.go"):
            os.remove(os.path.join(t2, extra))
        got = sorted((s[0], s[1], s[2], s[4] or "") for s in scan_truth.scan_repo(t2)[0])
        assert got == [("C.java", 3, "consumer", "kept"), ("g.go", 3, "consumer", ""), ("g.go", 4, "producer", ""),
                       ("p.py", 2, "producer", ""), ("p.py", 4, "consumer", ""), ("p.py", 5, "producer", "lit"), ("p.py", 7, "producer", "next-line")], got
        root = os.path.join(tmp, "repo")
        os.makedirs(os.path.join(root, "src"))
        outside = os.path.join(tmp, "outside.java")
        Path(outside).write_text("bus.publish(outsideMarker);\n")
        os.symlink(outside, os.path.join(root, "src", "Link.java"))
        Path(root, "src", "A.java").write_text(
            "import org.apache.pulsar.client.api.Producer;\n"
            "bus.publishOrder(evt);\n"
            + "\n" * 6 +
            "@PulsarListener(topics = x)\n"
            "// bus.publish(commented)\n"
            "list.add(x);\n")
        Path(root, "src", "w.py").write_text("PRODUCER.produce(topic, value=v)\n")
        assert ("call", "produce") in unmatched.collect(root, {}), "every language the scanner reads must be netted"
        os.remove(os.path.join(root, "src", "w.py"))
        assert sample.read_lines(root, "src/Link.java") == [], "a link out of the clone must not be read"
        clusters = unmatched.collect(root, {})
        assert ("call", "publishorder") in clusters
        assert ("annotation", "PulsarListener") in clusters
        assert any(k[0] == "import" and "pulsar" in k[1] for k in clusters)
        assert ("call", "publish") not in clusters, "comment and linked file must give no call row"
        assert not any(k[1].startswith("add") for k in clusters)
        covered = unmatched.collect(root, {"src/A.java": [2]})
        assert ("call", "publishorder") not in covered, "a truth site nearby covers the line"
        assert ("annotation", "PulsarListener") in covered, "a site 7 lines away does not"
        assert "CUT: " in unmatched.render("x", clusters, 0)
        found = {s[0] for s in scan_truth.scan_repo(root)[0]}
        assert "src/Link.java" not in found, "the truth scan must not read through a link"
    print("ok")


if __name__ == "__main__":
    main()
