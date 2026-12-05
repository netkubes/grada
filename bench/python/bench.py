#!/usr/bin/env python3
"""Python benchmark driver (confluent-kafka or kafka-python), same CLI and
JSON output as the other drivers.

  bench.py --client confluent|kafka-python produce --brokers B --topic T
           --messages N --size S [--acks A] [--linger-ms L] [--batch-size BYTES]
           [--compression C]
  bench.py --client confluent|kafka-python consume --brokers B --topic T --messages N
"""
import argparse
import json
import time


def perf_payload(size):
    """As Java's kafka-producer-perf-test: random A-Z, reused for every record."""
    import random
    rnd = random.Random(42)
    return bytes(rnd.randrange(65, 91) for _ in range(size))


def report(client, version, mode, n, size, elapsed, latencies, errors):
    latencies.sort()
    p50 = latencies[len(latencies) // 2] * 1000 if latencies else 0
    p99 = latencies[int(len(latencies) * 0.99)] * 1000 if latencies else 0
    print(json.dumps({
        "client": client, "version": version, "mode": mode, "messages": n,
        "bytes": n * size, "elapsed_ms": round(elapsed * 1000, 1),
        "msgs_per_sec": round(n / elapsed, 1), "mb_per_sec": round(n * size / elapsed / 1048576, 2),
        "p50_ms": round(p50, 2), "p99_ms": round(p99, 2), "errors": errors,
    }), flush=True)


def confluent_produce(a):
    import confluent_kafka as ck
    p = ck.Producer({
        "bootstrap.servers": a.brokers, "acks": a.acks, "linger.ms": a.linger_ms,
        "batch.size": a.batch_size, "compression.type": a.compression,
        "queue.buffering.max.messages": 1000000,
    })
    payload = perf_payload(a.size)
    lat, errors = [], [0]

    def cb(err, _msg, sent):
        if err:
            errors[0] += 1
        else:
            lat.append(time.monotonic() - sent)

    start = time.monotonic()
    for _ in range(a.messages):
        while True:
            try:
                sent = time.monotonic()
                p.produce(a.topic, payload, on_delivery=lambda e, m, s=sent: cb(e, m, s))
                break
            except BufferError:
                p.poll(0.01)
        p.poll(0)
    p.flush(120)
    report("confluent-kafka", f"{ck.version()[0]}/librdkafka {ck.libversion()[0]}", "produce",
           a.messages, a.size, time.monotonic() - start, lat, errors[0])


def confluent_consume(a):
    import confluent_kafka as ck
    c = ck.Consumer({"bootstrap.servers": a.brokers, "group.id": f"bench-py-{time.time()}",
                     "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe([a.topic])
    got, size, start = 0, 0, None
    while got < a.messages:
        msgs = c.consume(10000, 1.0)
        for m in msgs:
            if m.error():
                continue
            if start is None:
                start = time.monotonic()
            got += 1
            size = len(m.value())
    report("confluent-kafka", f"{ck.version()[0]}/librdkafka {ck.libversion()[0]}", "consume",
           got, size, time.monotonic() - start, [], 0)
    c.close()


def kafka_python_produce(a):
    import kafka
    acks = "all" if a.acks in ("all", "-1") else int(a.acks)
    p = kafka.KafkaProducer(bootstrap_servers=a.brokers.split(","), acks=acks,
                            linger_ms=int(a.linger_ms), batch_size=int(a.batch_size),
                            compression_type=None if a.compression == "none" else a.compression)
    payload = perf_payload(a.size)
    lat, errors = [], [0]
    start = time.monotonic()
    for _ in range(a.messages):
        sent = time.monotonic()
        f = p.send(a.topic, payload)
        f.add_callback(lambda _md, s=sent: lat.append(time.monotonic() - s))
        f.add_errback(lambda _e: errors.__setitem__(0, errors[0] + 1))
    p.flush()
    report("kafka-python", kafka.__version__, "produce", a.messages, a.size,
           time.monotonic() - start, lat, errors[0])


def kafka_python_consume(a):
    import kafka
    c = kafka.KafkaConsumer(a.topic, bootstrap_servers=a.brokers.split(","),
                            group_id=f"bench-kp-{time.time()}", auto_offset_reset="earliest",
                            enable_auto_commit=False)
    got, size, start = 0, 0, None
    while got < a.messages:
        for _tp, msgs in c.poll(timeout_ms=1000, max_records=10000).items():
            for m in msgs:
                if start is None:
                    start = time.monotonic()
                got += 1
                size = len(m.value)
    report("kafka-python", kafka.__version__, "consume", got, size, time.monotonic() - start, [], 0)
    c.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--client", required=True)
    ap.add_argument("mode", choices=["produce", "consume"])
    ap.add_argument("--brokers", default="localhost:9092")
    ap.add_argument("--topic", default="bench")
    ap.add_argument("--messages", type=int, default=1000000)
    ap.add_argument("--size", type=int, default=100)
    ap.add_argument("--acks", default="1")
    ap.add_argument("--linger-ms", default="5")
    ap.add_argument("--batch-size", default="16384")
    ap.add_argument("--compression", default="none")
    a = ap.parse_args()
    fn = {("confluent", "produce"): confluent_produce, ("confluent", "consume"): confluent_consume,
          ("kafka-python", "produce"): kafka_python_produce,
          ("kafka-python", "consume"): kafka_python_consume}[(a.client, a.mode)]
    fn(a)


if __name__ == "__main__":
    main()
