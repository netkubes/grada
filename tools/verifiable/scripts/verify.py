#!/usr/bin/env python3
"""Check Verifiable* event logs: every acked record must be consumed.

usage: verify.py PRODUCER_LOG CONSUMER_LOG... (consumers run with --verbose)
Prints a JSON summary; exits 1 if an acked record was lost.
"""
import json
import sys
from collections import Counter


def events(path):
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line.startswith("{"):
                yield json.loads(line)


def main(producer_log, *consumer_logs):
    acked = {}
    errors = 0
    ack_times = []
    for e in events(producer_log):
        if e["name"] == "producer_send_success":
            acked[(e["topic"], e["partition"], e["offset"])] = e["value"]
            ack_times.append(e["timestamp"])
        elif e["name"] == "producer_send_error":
            errors += 1

    ack_times.sort()
    # Longest stretch without any ack: how long producing was unavailable
    max_gap = max((b - a for a, b in zip(ack_times, ack_times[1:])), default=0)

    seen = Counter()
    values = {}
    rebalances = Counter()
    for path in consumer_logs:
        for e in events(path):
            if e["name"] == "record_data":
                key = (e["topic"], e["partition"], e["offset"])
                seen[key] += 1
                values[key] = e["value"]
            elif e["name"] in ("partitions_assigned", "partitions_revoked"):
                rebalances[e["name"]] += 1

    lost = [k for k in acked if k not in seen]
    mismatched = [k for k in acked if k in values and values[k] != acked[k]]

    summary = {
        "acked": len(acked),
        "send_errors": errors,
        "max_ack_gap_ms": max_gap,
        "consumed_unique": len(seen),
        "duplicates": sum(c - 1 for c in seen.values() if c > 1),
        "lost": len(lost),
        "lost_sample": [list(k) for k in lost[:10]],
        "value_mismatch": len(mismatched),
        "rebalances": dict(rebalances),
    }
    print(json.dumps(summary))
    return 1 if lost or mismatched else 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
