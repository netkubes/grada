#!/usr/bin/env python3
"""Rebuilds a report from run.py logs (a run cut short, or several logs of
one benchmark), with the tables run.py writes.

  bench/fromlog.py --label "1 broker" [run.py options] LOG...

The run lines (`scenario client mode run=N {json}`) carry the results; the
options describe the setup for the report header, as given to run.py.
"""
import argparse
import json
import re
import sys

import run

LINE = re.compile(r"^(\S+) (\S+) (produce|consume) run=(\d+) (.*)$")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("logs", nargs="+")
    ap.add_argument("--label", default="")
    ap.add_argument("--brokers", default="localhost:19092")
    ap.add_argument("--replication", type=int, default=1)
    ap.add_argument("--broker-cpus", default="0-3")
    ap.add_argument("--client-cpus", default="4-9")
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--scale", type=int, default=10)
    ap.add_argument("--stamp", required=True, help="report name, as run.py's (date-time)")
    a = ap.parse_args()

    # (scenario, client, mode) => measured runs (run 0 is the warm-up); a
    # later log replaces an earlier one's runs
    runs = {}
    for path in a.logs:
        for line in open(path):
            m = LINE.match(line.strip())
            if not m:
                continue
            scenario, client, mode, n, res = m.groups()
            if int(n) == 0:
                runs[(scenario, client, mode)] = []
                continue
            try:
                runs.setdefault((scenario, client, mode), []).append(json.loads(res))
            except json.JSONDecodeError:
                pass

    rows = []
    for (scenario, client, mode), measured in runs.items():
        sc = run.SCENARIOS[scenario]
        messages = next((r["messages"] for r in measured if r), sc["messages"])
        rows.append(dict(scenario=scenario, client=client, mode=mode, messages=messages,
                         version=next((r.get("version") for r in measured if r and r.get("version")), ""),
                         msgs_per_sec=run.median(measured, "msgs_per_sec"),
                         min_msgs_per_sec=run.low(measured, "msgs_per_sec"),
                         max_msgs_per_sec=run.high(measured, "msgs_per_sec"),
                         mb_per_sec=run.median(measured, "mb_per_sec"),
                         p50_ms=run.median(measured, "p50_ms"), p99_ms=run.median(measured, "p99_ms"),
                         cpu_s=run.median(measured, "cpu_s"), rss_mb=run.median(measured, "rss_mb"),
                         errors=sum((r or {}).get("errors", 0) for r in measured), runs=measured))
    run.write(rows, a, a.stamp)


if __name__ == "__main__":
    sys.exit(main())
