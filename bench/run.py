#!/usr/bin/env python3
"""Benchmark orchestrator.

Runs every client on the same broker, same topics and payloads: one warm-up
and RUNS measured runs per (scenario, client), median reported. Writes
bench/results/<date>.md and .json.

  bench/run.py [--brokers localhost:19092] [--container grada-kafka-test]
               [--clients ...] [--scenarios ...] [--runs 5]

Broker CPUs and client CPUs are pinned apart (--broker-cpus / --client-cpus).
"""
import argparse
import datetime
import json
import os
import random
import re
import signal
import statistics
import string
import subprocess
import sys
import time

# On macOS (Docker in a VM) client processes cannot be pinned: BEAM clients
# get as many schedulers as --client-cpus has CPUs, and `time -l` replaces
# GNU `time -v`
MAC = sys.platform == "darwin"

ROOT = os.path.dirname(os.path.abspath(__file__))
KAFKA_IMAGE = "apache/kafka:3.8.1"
JAVA_VERSION = KAFKA_IMAGE.split(":")[1]

# name -> settings. Each client produces `messages` to a fresh topic per run
# (Java's producer takes about 12 s with 100 B on the reference machine; each
# Java run is a new JVM, so its warm-up weighs on the 1 000-partition runs). Consumers all read one topic per scenario, `consume` records
# written once by Java's producer with the scenario's settings, so every
# consumer reads the same batches; None: no consume runs (the data of
# 100B-acks1).
SCENARIOS = {
    "100B-acks1": dict(size=100, messages=15_000_000, consume=30_000_000, acks="1", compression="none",
                       partitions=8),
    "1KB-acks1": dict(size=1024, messages=3_000_000, consume=5_000_000, acks="1", compression="none",
                      partitions=8),
    "100B-acksall": dict(size=100, messages=15_000_000, consume=None, acks="all", compression="none",
                         partitions=8),
    "1KB-lz4": dict(size=1024, messages=3_000_000, consume=5_000_000, acks="1", compression="lz4",
                    partitions=8),
    "100B-1partition": dict(size=100, messages=15_000_000, consume=15_000_000, acks="1", compression="none",
                            partitions=1),
    # the consume topic of 1 000 partitions is filled with a longer linger
    # (not measured)
    "100B-1000partitions": dict(size=100, messages=1_000_000, consume=15_000_000, acks="1", compression="none",
                                partitions=1000, fill_linger_ms=50),
}

# Message caps for clients that would take minutes per run at --scale
CAPS = {"kafka-python": 200_000, "brod": 2_000_000, "brod-sync": 2_000_000,
        "grada-sync": 3_000_000, "kafka_ex": 3_000_000, "confluent-kafka": 5_000_000}

CLIENTS = ["java", "java-x4", "java-x8", "librdkafka", "rdkafka-perf", "confluent-kafka", "kafka-python", "grada",
           "grada-x4", "grada-x8", "grada-x8c1", "grada-sync", "grada-nospin", "brod", "brod-sync", "kafka_ex"]

# grada-x8: produce only, from 8 processes over 4 connections per broker, as
# brod and kafka_ex produce from 8 (java, grada: one thread or process)
# (grada-x8c1: one connection per broker, as Java's)
# grada-x4: 4 services from one process each, as java-x4's 4 producers
GRADA_X8 = {"grada-x8": "--callers 8 --connections 4", "grada-x8c1": "--callers 8 --connections 1",
            "grada-x4": "--callers 4 --services 4"}

# java-x4: produce only, 4 Java producers at once (one KafkaProducer has one
# connection per broker and one sender thread): every record over the
# slowest one's time
JAVA_PRODUCERS = 4

PRODUCE_ONLY = ("java-x4", "grada-x4", "grada-x8", "grada-x8c1")

# java-x8: consume only, with up to 8 Java consumers in one group (Java's
# KafkaConsumer is one thread; Grada and brod read partitions in parallel)
JAVA_GROUP = 8


def sh(cmd, timeout=None):
    # its own process group, so a timeout kills the client too, not just the shell
    p = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                         start_new_session=True)
    try:
        out, err = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        p.communicate()
        raise
    return subprocess.CompletedProcess(cmd, p.returncode, out, err)


# Creates a topic and waits until every partition's leader is ready: no client
# starts on a topic still settling (brod and kafka_ex give up sooner than Java
# and Grada, which retry)
def topic_create(a, name, partitions):
    sh(f"docker exec {a.container} /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "
       f"--create --topic {name} --partitions {partitions} --replication-factor {a.replication}")
    for _ in range(120):
        # ListOffsets answers only from a leader that is ready, unlike the
        # metadata, which names leaders before they accept records
        out = sh(f"docker exec {a.container} /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 "
                 f"--topic {name}").stdout
        if len(re.findall(rf"^{re.escape(name)}:\d+:\d+$", out, re.M)) == partitions:
            break
        time.sleep(1)
    time.sleep(2)


def topic_delete(a, name):
    sh(f"docker exec {a.container} /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "
       f"--delete --topic {name}")


# GNU time (BusyBox time in the Kafka image) reports the client's CPU and
# peak RSS, startup included
def pinned(a, cmd):
    if MAC:
        return f"/usr/bin/time -l {cmd}"
    return f"taskset -c {a.client_cpus} /usr/bin/time -v {cmd}"


def cpu_count(cpus):
    """CPUs in a taskset list such as 4-9 or 4,6-7."""
    n = 0
    for part in cpus.split(","):
        lo, _, hi = part.partition("-")
        n += int(hi or lo) - int(lo) + 1
    return n


def command(a, client, mode, topic, sc):
    common = (f"--brokers {a.brokers} --topic {topic} --messages {sc['messages']} --size {sc['size']} "
              f"--acks {sc['acks']} --linger-ms 5 --batch-size 16384 --compression {sc['compression']}")
    if client == "librdkafka":
        return pinned(a, f"{ROOT}/c/bench {mode} {common}")
    if client == "rdkafka-perf":
        perf = f"{ROOT}/c/rdkafka_performance -t {topic} -b {a.brokers} -c {sc['messages']}"
        if mode == "produce":
            return pinned(a, f"{perf} -P -s {sc['size']} -a {'-1' if sc['acks'] == 'all' else sc['acks']} "
                             f"-z {sc['compression']} -m {payload(sc['size'])} -X linger.ms=5 -X batch.size=16384")
        # a new group per run: the consume topic is read by every run
        return pinned(a, f"{perf} -G {topic}-g-{time.time_ns()} -X auto.offset.reset=earliest")
    if client in ("confluent-kafka", "kafka-python"):
        c = "confluent" if client == "confluent-kafka" else "kafka-python"
        return pinned(a, f"{ROOT}/python/.venv/bin/python {ROOT}/python/bench.py --client {c} {mode} {common}")
    if client in ("grada", "grada-x4", "grada-x8", "grada-x8c1", "grada-sync", "grada-nospin", "brod", "brod-sync", "kafka_ex"):
        # grada-nospin: grada with idle schedulers sleeping instead of spinning,
        # so cpu_s counts work only
        flags = "+sbwt none +sbwtdcpu none +sbwtdio none " if client == "grada-nospin" else ""
        if MAC:
            flags += f"+S {cpu_count(a.client_cpus)}"
        flags = f"ERL_FLAGS=\"{flags.strip()}\" " if flags else ""
        extra = f" {GRADA_X8[client]}" if client in GRADA_X8 else ""
        name = re.sub(r"-(nospin|x8c1|x8|x4)$", "", client)
        return pinned(a, f"sh -c 'cd {ROOT}/beam && {flags}mix run --no-compile -e "
                         f"\"BeamBench.main(System.argv())\" -- --client {name} "
                         f"{mode} {common}{extra}'")
    if client == "java":
        docker = (f"docker run --rm --network host --cpuset-cpus {a.client_cpus} "
                  f"--entrypoint /usr/bin/time {KAFKA_IMAGE} -v")
        acks = "-1" if sc["acks"] == "all" else sc["acks"]
        if mode == "produce":
            return (f"{docker} /opt/kafka/bin/kafka-producer-perf-test.sh --topic {topic} "
                    f"--num-records {sc['messages']} --record-size {sc['size']} --throughput -1 "
                    f"--producer-props bootstrap.servers={a.brokers} acks={acks} linger.ms=5 "
                    f"batch.size=16384 compression.type={sc['compression']}")
        return (f"{docker} /opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server {a.brokers} "
                f"--topic {topic} --messages {sc['messages']} --timeout 120000 "
                f"--group perf-{sc.get('group', time.time_ns())}")
    raise ValueError(client)


# Java's kafka-producer-perf-test payload: random A-Z, the same for every record
def payload(size):
    rnd = random.Random(42)
    return "".join(rnd.choice(string.ascii_uppercase) for _ in range(size))


RDKAFKA_PERF = {
    "produce": r"(\d+) messages produced \((\d+) bytes\), (\d+) delivered .* (\d+) msgs/s and ([\d.]+) MB/s",
    "consume": r"(\d+) messages \((\d+) bytes\) consumed in \d+ms: (\d+) msgs/s \(([\d.]+) MB/s\)",
}


def parse(client, mode, out, sc):
    if client == "rdkafka-perf":
        # it prints the same line every second; the last one is the total
        m = list(re.finditer(RDKAFKA_PERF[mode], out))
        if not m:
            return None
        m = m[-1]
        rate, mb = (m.group(4), m.group(5)) if mode == "produce" else (m.group(3), m.group(4))
        return dict(client=client, version=rdkafka_version(), mode=mode, messages=int(m.group(1)),
                    msgs_per_sec=float(rate), mb_per_sec=float(mb), p50_ms=0, p99_ms=0, errors=0)
    if client != "java":
        lines = [l for l in out.splitlines() if l.startswith("{")]
        return json.loads(lines[-1]) if lines else None
    if mode == "produce":
        m = re.search(r"(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), ([\d.]+) ms avg latency, "
                      r"([\d.]+) ms max latency, (\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th", out)
        if not m:
            return None
        n, rate, mb = int(m.group(1)), float(m.group(2)), float(m.group(3))
        return dict(client="java", version=JAVA_VERSION, mode="produce", messages=n, msgs_per_sec=rate, mb_per_sec=mb,
                    p50_ms=float(m.group(6)), p99_ms=float(m.group(8)), errors=0)
    # consumer perf: CSV after a header line; fetch.nMsg.sec excludes the group join
    rows = [l for l in out.splitlines() if re.match(r"^\d{4}-", l)]
    if not rows:
        return None
    f = rows[-1].split(", ")
    return dict(client="java", version=JAVA_VERSION, mode="consume", messages=int(float(f[4])), msgs_per_sec=float(f[9]),
                mb_per_sec=float(f[8]), p50_ms=0, p99_ms=0, errors=0)


def rdkafka_version():
    return sh("pkg-config --modversion rdkafka").stdout.strip()


def resources(out):
    """CPU seconds (user + system) and peak RSS (MB) from `time -v` (or macOS `time -l`)."""
    if MAC and "Maximum resident set size" not in out:
        t = re.search(r"([\d.]+) real\s+([\d.]+) user\s+([\d.]+) sys", out)
        m = re.search(r"(\d+)\s+maximum resident set size", out)
        if not t or not m:
            return {}
        return {"cpu_s": round(float(t.group(2)) + float(t.group(3)), 2), "rss_mb": round(int(m.group(1)) / 2**20, 1)}
    def field(label):
        m = re.search(label + r" \(\w+\): ([\d.]+)", out)
        return float(m.group(1)) if m else None
    user, system, rss = field("User time"), field("System time"), field("Maximum resident set size")
    if user is None or system is None or rss is None:
        return {}
    return {"cpu_s": round(user + system, 2), "rss_mb": round(rss / 1024, 1)}


# A run that does not finish in RUN_TIMEOUT seconds counts as failed (as a
# consume run whose produce run failed, with nothing to read)
RUN_TIMEOUT = 600


def run_one(a, client, mode, topic, sc):
    if client == "java-x8":
        return run_java_group(a, topic, sc)
    if client == "java-x4":
        return run_java_producers(a, topic, sc)
    try:
        r = sh(command(a, client, mode, topic, sc), timeout=RUN_TIMEOUT)
    except subprocess.TimeoutExpired:
        print(f"  !! {client} {mode} timed out after {RUN_TIMEOUT} s", file=sys.stderr)
        return None
    out = r.stdout + r.stderr
    res = parse(client, mode, out, sc)
    if res is None:
        print(f"  !! {client} {mode} failed:\n{out[-1500:]}", file=sys.stderr)
    else:
        res.update(resources(out))
    return res


# Up to JAVA_GROUP Java consumers in one group, one per partition (or a
# share of them): each reads its share of the records; the rate is every
# record over the slowest one's fetch time (Java's fetch.nMsg.sec, without
# the group join); CPU and RSS add up
def run_java_group(a, topic, sc):
    n = min(JAVA_GROUP, sc["partitions"])
    # partitions written by Java's sticky partitioner differ by a few percent
    each = int(sc["messages"] / n * 0.9)
    one = dict(sc, messages=each, group=time.time_ns())
    procs = [subprocess.Popen(command(a, "java", "consume", topic, one), shell=True, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, start_new_session=True)
             for _ in range(n)]
    results = []
    for p in procs:
        try:
            out, _ = p.communicate(timeout=RUN_TIMEOUT)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            out, _ = p.communicate()
        rows = [l for l in out.splitlines() if re.match(r"^\d{4}-", l)]
        if not rows:
            print(f"  !! java-x8 consume failed:\n{out[-1500:]}", file=sys.stderr)
            return None
        f = rows[-1].split(", ")
        results.append((int(float(f[4])), float(f[7]), float(f[2]), resources(out)))
    messages = sum(r[0] for r in results)
    slowest_s = max(r[1] for r in results) / 1000
    res = dict(client="java-x8", version=JAVA_VERSION, mode="consume", messages=messages,
               msgs_per_sec=round(messages / slowest_s, 1), mb_per_sec=round(sum(r[2] for r in results) / slowest_s, 2),
               p50_ms=0, p99_ms=0, errors=0)
    if all(r[3] for r in results):
        res.update(cpu_s=round(sum(r[3]["cpu_s"] for r in results), 2),
                   rss_mb=round(sum(r[3]["rss_mb"] for r in results), 1))
    return res


# JAVA_PRODUCERS Java producers at once, each with its share of the records,
# to the same topic: every record over the slowest one's time (its records
# over its rate); CPU and RSS add up, the latencies are the worst one's
def run_java_producers(a, topic, sc):
    n = JAVA_PRODUCERS
    shares = [sc["messages"] // n + (1 if i < sc["messages"] % n else 0) for i in range(n)]
    procs = [subprocess.Popen(command(a, "java", "produce", topic, dict(sc, messages=k)), shell=True,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
             for k in shares]
    results = []
    for p in procs:
        try:
            out, _ = p.communicate(timeout=RUN_TIMEOUT)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            out, _ = p.communicate()
        r = parse("java", "produce", out, sc)
        if r is None:
            print(f"  !! java-x4 produce failed:\n{out[-1500:]}", file=sys.stderr)
            return None
        results.append((r, resources(out)))
    messages = sum(r["messages"] for r, _ in results)
    slowest_s = max(r["messages"] / r["msgs_per_sec"] for r, _ in results)
    res = dict(client="java-x4", version=JAVA_VERSION, mode="produce", messages=messages,
               msgs_per_sec=round(messages / slowest_s, 1),
               mb_per_sec=round(messages * sc["size"] / 2**20 / slowest_s, 2),
               p50_ms=max(r["p50_ms"] for r, _ in results), p99_ms=max(r["p99_ms"] for r, _ in results), errors=0)
    if all(x for _, x in results):
        res.update(cpu_s=round(sum(x["cpu_s"] for _, x in results), 2),
                   rss_mb=round(sum(x["rss_mb"] for _, x in results), 1))
    return res


# Java's producer fills a scenario's consume topic once, with its settings
def fill(a, topic, sc):
    acks = "-1" if sc["acks"] == "all" else sc["acks"]
    r = sh(f"docker run --rm --network host --cpuset-cpus {a.client_cpus} {KAFKA_IMAGE} "
           f"/opt/kafka/bin/kafka-producer-perf-test.sh --topic {topic} --num-records {sc['consume']} "
           f"--record-size {sc['size']} --throughput -1 --producer-props bootstrap.servers={a.brokers} "
           f"acks={acks} linger.ms={sc.get('fill_linger_ms', 5)} batch.size=16384 "
           f"compression.type={sc['compression']}", timeout=3600)
    if not re.search(rf"{sc['consume']} records sent", r.stdout + r.stderr):
        raise RuntimeError(f"filling {topic} failed:\n{(r.stdout + r.stderr)[-1500:]}")


def values(results, key):
    return [r[key] for r in results if r and r.get(key) is not None]


def median(results, key):
    vals = values(results, key)
    return round(statistics.median(vals), 2) if vals else None


def low(results, key):
    vals = values(results, key)
    return round(min(vals), 2) if vals else None


def high(results, key):
    vals = values(results, key)
    return round(max(vals), 2) if vals else None


def environment(a):
    """Host and setup, recorded in the report so a run can be compared."""
    cpu = (sh("sysctl -n machdep.cpu.brand_string") if MAC
           else sh("lscpu | sed -n 's/^Model name: *//p'")).stdout.strip()
    return {
        "cpu": cpu, "cpus": os.cpu_count(), "kernel": f"{os.uname().sysname} {os.uname().release}",
        "memory_gb": round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30, 1),
        "kafka_image": KAFKA_IMAGE, "brokers": a.brokers, "replication": a.replication,
        "broker_cpus": a.broker_cpus, "client_cpus": a.client_cpus, "runs": a.runs, "scale": a.scale,
        "otp": sh("erl -noshell -eval 'io:put_chars(erlang:system_info(otp_release)), halt().'").stdout.strip(),
        "elixir": sh("elixir --short-version").stdout.strip(),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--brokers", default="localhost:19092")
    ap.add_argument("--container", default="grada-kafka-test")
    ap.add_argument("--clients", nargs="*", default=CLIENTS)
    ap.add_argument("--scenarios", nargs="*", default=list(SCENARIOS))
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--messages", type=int, help="override every scenario's message count (smoke tests)")
    ap.add_argument("--scale", type=int, default=1, help="multiply message counts (longer runs)")
    ap.add_argument("--replication", type=int, default=1, help="topic replication factor")
    ap.add_argument("--broker-containers", nargs="*", help="containers pinned to --broker-cpus "
                    "(default: --container)")
    ap.add_argument("--broker-cpus", default="0-3")
    ap.add_argument("--client-cpus", default="4-9")
    ap.add_argument("--label", default="", help="added to the report title")
    a = ap.parse_args()

    for c in a.broker_containers or [a.container]:
        sh(f"docker update --cpuset-cpus {a.broker_cpus} {c}")
    rows = []
    stamp = datetime.datetime.now().strftime("%Y-%m-%d-%H%M")
    for name in a.scenarios:
        scale = a.scale if SCENARIOS[name].get("scale", True) else 1
        base = dict(SCENARIOS[name])
        base["messages"] = a.messages or base["messages"] * scale
        # producers only (java-x4, grada-x*): no topic to fill
        if not any(c not in PRODUCE_ONLY for c in a.clients):
            base["consume"] = None
        if base["consume"]:
            base["consume"] = a.messages or base["consume"] * scale
            consume_topic = f"c-{name}-{int(time.time())}"
            topic_create(a, consume_topic, base["partitions"])
            fill(a, consume_topic, base)
        for client in a.clients:
            sc = dict(base)
            if not a.messages and client in CAPS:
                sc["messages"] = min(sc["messages"], CAPS[client])
                if sc["consume"]:
                    sc["consume"] = min(sc["consume"], CAPS[client])
            modes = [m for m in ("produce", "consume")
                     if (m == "produce" and client != "java-x8")
                     or (m == "consume" and sc["consume"] and client not in PRODUCE_ONLY)]
            if not modes:
                continue
            measured = {m: [] for m in modes}
            for run in range(a.runs + 1):
                for mode in modes:
                    if mode == "produce":
                        # a fresh topic per run, deleted after it: one run's
                        # data is on disk at a time
                        topic = f"b-{name}-{client}-{run}-{int(time.time())}".replace("_", "-")
                        topic_create(a, topic, sc["partitions"])
                        res = run_one(a, client, "produce", topic, sc)
                        topic_delete(a, topic)
                    else:
                        res = run_one(a, client, "consume", consume_topic, dict(sc, messages=sc["consume"]))
                    if run > 0:
                        measured[mode].append(res)
                    print(f"{name} {client} {mode} run={run} {json.dumps(res)}", flush=True)
            for mode in modes:
                runs = measured[mode]
                messages = sc["messages"] if mode == "produce" else sc["consume"]
                rows.append(dict(scenario=name, client=client, mode=mode, messages=messages,
                                 version=next((r.get("version") for r in runs if r and r.get("version")), ""),
                                 msgs_per_sec=median(runs, "msgs_per_sec"),
                                 min_msgs_per_sec=low(runs, "msgs_per_sec"),
                                 max_msgs_per_sec=high(runs, "msgs_per_sec"),
                                 mb_per_sec=median(runs, "mb_per_sec"),
                                 p50_ms=median(runs, "p50_ms"), p99_ms=median(runs, "p99_ms"),
                                 cpu_s=median(runs, "cpu_s"), rss_mb=median(runs, "rss_mb"),
                                 errors=sum((r or {}).get("errors", 0) for r in runs),
                                 runs=runs))
            # after every client: a run cut short keeps what it measured
            write(rows, a, stamp, quiet=True)
        if base["consume"]:
            topic_delete(a, consume_topic)
    write(rows, a, stamp)


def write(rows, a, stamp, quiet=False):
    env = environment(a)
    os.makedirs(f"{ROOT}/results", exist_ok=True)
    with open(f"{ROOT}/results/{stamp}.json", "w") as f:
        json.dump({"environment": env, "rows": rows}, f, indent=1)
    title = f"# Benchmark {stamp}" + (f" ({a.label})" if a.label else "")
    lines = [title, "",
             f"{env['cpu']}, {env['cpus']} CPUs, {env['memory_gb']} GB, {env['kernel']}; "
             f"`{KAFKA_IMAGE}`, brokers `{a.brokers}` on CPUs {a.broker_cpus}, replication "
             f"{a.replication}; clients on CPUs {a.client_cpus}; OTP {env['otp']}, Elixir {env['elixir']}.", "",
             f"Median (min–max) of {a.runs} runs after a warm-up. Each client produces to a fresh "
             f"topic per run; every consumer reads the same topic per scenario, written once by "
             f"Java's producer. java and grada produce from one thread or process; grada-x8 from 8 "
             f"processes over 4 connections per broker (grada-x8c1: over 1), as brod and kafka_ex from 8; grada-x4 is 4 Grada services and java-x4 4 Java producers "
             f"at once (one KafkaProducer has one connection per broker): every record over the slowest one's "
             f"time. java-x8 is up to 8 Java consumers in one group (one KafkaConsumer "
             f"is one thread): every record over the slowest one's fetch time. CPU (user + system) "
             f"and peak RSS are the whole client process, startup included; CPU µs/msg divides it "
             f"by the messages of the run.", ""]
    for scenario in dict.fromkeys(r["scenario"] for r in rows):
        lines += [f"## {scenario}", "",
                  "| client | version | mode | messages | msgs/s (min–max) | MB/s | p50 ms | p99 ms "
                  "| CPU s | CPU µs/msg | RSS MB | errors |",
                  "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
        for r in rows:
            if r["scenario"] == scenario:
                per_msg = (round(r["cpu_s"] * 1e6 / r["messages"], 2)
                           if r["cpu_s"] is not None and r["messages"] else None)
                lines.append(f"| {r['client']} | {r['version']} | {r['mode']} | {r['messages']} | "
                             f"{fmt(r['msgs_per_sec'])} ({fmt(r['min_msgs_per_sec'])}–"
                             f"{fmt(r['max_msgs_per_sec'])}) | {r['mb_per_sec']} | {r['p50_ms']} | "
                             f"{r['p99_ms']} | {r['cpu_s']} | {per_msg} | {r['rss_mb']} | {r['errors']} |")
        lines.append("")
    with open(f"{ROOT}/results/{stamp}.md", "w") as f:
        f.write("\n".join(lines))
    if not quiet:
        print("\n".join(lines))


def fmt(n):
    return "—" if n is None else f"{n / 1000:.0f} k"


if __name__ == "__main__":
    main()
