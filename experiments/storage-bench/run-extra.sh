#!/usr/bin/env bash
# Follow-up runs: RocksDB index/filter handling variants for workload B, and
# repeats of the baseline configs to get a feeling for run-to-run variance.
set -euo pipefail
cd "$(dirname "$0")"
BIN="$PWD/target/release/storage-bench"
mkdir -p out
for engine in rocks-wal-part rocks-nowal-part rocks-wal-heapidx rocks-direct-part rocks-wal rocks-nowal rocks-wal-part; do
  while pgrep -x rustc >/dev/null; do sleep 5; done
  echo ">>> rows $engine" >&2
  "$BIN" rows "$engine" 4000000 60 | tee -a out/results-extra.txt
done
