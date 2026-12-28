#!/usr/bin/env python3
"""Turns RESULT lines (out/*.txt) into the markdown tables used in RESULTS.md."""
import re
import sys

LOG = ["engine", "delay_ms", "records", "rec_per_s", "p50", "p99", "max",
       "wa_loop", "wa_settled", "disk_mb", "logical_mb", "peak_rss_mb"]
ROWS_LAT = ["engine", "upd_per_s", "commit_p50", "commit_p99", "commit_max",
            "read_p50", "read_p99", "read_p999", "read_max"]
ROWS_RES = ["engine", "load_s", "load_peak_rss_mb", "peak_rss_mb", "rss_max_mb",
            "rss_mean_mb", "wa", "load_disk_mb", "disk_mb", "compaction_samples"]


def parse(line):
    notes = dict(re.findall(r"(\w+)=\[(.*?)\]", line))
    fields = dict(kv.split("=", 1) for kv in re.sub(r"\w+=\[.*?\]", "", line).split()[1:])
    return {**fields, **notes}


def table(rows, cols):
    print("| " + " | ".join(cols) + " |")
    print("|" + "|".join("---" for _ in cols) + "|")
    for r in rows:
        print("| " + " | ".join(r.get(c, "") for c in cols) + " |")
    print()


for path in sys.argv[1:]:
    results = [parse(l) for l in open(path) if l.startswith("RESULT")]
    print(f"### {path}\n")
    log = [r for r in results if r["workload"] == "log"]
    rows = [r for r in results if r["workload"] == "rows"]
    if log:
        table(log, LOG)
        table([r for r in log if r["notes"]], ["engine", "delay_ms", "notes"])
    if rows:
        table(rows, ROWS_LAT)
        table(rows, ROWS_RES)
        table([r for r in rows if r["notes"]], ["engine", "load_notes", "notes"])
