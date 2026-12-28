#!/usr/bin/env bash
# Runs every configuration once (each in a fresh process) and appends the
# RESULT lines to out/results.txt.   Usage: ./run-all.sh [log|rows|all]
set -euo pipefail
cd "$(dirname "$0")"
export CARGO_TARGET_DIR="$PWD/target"
cargo build --release
BIN="$CARGO_TARGET_DIR/release/storage-bench"
mkdir -p out
what="${1:-all}"

run() {
  # Do not measure while someone else's compiler is hogging the CPUs.
  local waited=0
  while pgrep -x rustc >/dev/null && [ "$waited" -lt 600 ]; do sleep 5; waited=$((waited + 5)); done
  pgrep -x rustc >/dev/null && echo "NOTE rustc still busy during: $*" | tee -a out/results.txt
  echo ">>> $*" >&2
  "$BIN" "$@" | tee -a out/results.txt
}

if [ "$what" = log ] || [ "$what" = all ]; then
  for engine in file rocks-level rocks-level-zstd rocks-universal rocks-nocompact rocks-global fjall redb; do
    run log "$engine" 0 2000000 90   # as fast as this machine's fsync allows
    run log "$engine" 2 2000000 30   # +2 ms after every fsync, 30 s time limit
  done
fi
if [ "$what" = rows ] || [ "$what" = all ]; then
  for engine in rocks-wal rocks-nowal rocks-direct fjall redb; do
    run rows "$engine" 4000000 60
  done
fi
