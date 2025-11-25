#!/usr/bin/env bash
set -euo pipefail

# This script builds the test binary and runs helper processes to exercise
# true OS-level multiprocess CRDT appends, then runs the crdt_check tool to
# validate that replay produced expected snapshots.

BASE=./tmp/crdt_integ
CRDT_DIR=${BASE}/crdt
WORKERS=3
NOPS=5

rm -rf "${BASE}"
mkdir -p "${CRDT_DIR}"

echo "building test binary..."
PIDS=()
for i in $(seq 0 $((WORKERS-1))); do
  WDIR=${BASE}/w${i}
  mkdir -p "${WDIR}"
  echo "starting helper-like process $i"
  # Use the small helper-like program which opens a DB and writes entries.
  go run -tags tools ./tools/run_helper_like.go -base ${BASE}/w${i} -crdt ${CRDT_DIR} > ${BASE}/helper${i}.log 2>&1 &
  PIDS+=($!)
done

wait_status=0
for pid in "${PIDS[@]}"; do
  if ! wait "$pid"; then
    echo "helper pid $pid failed"
    wait_status=1
  fi
done

if [ $wait_status -ne 0 ]; then
  echo "one or more helpers failed; inspect ${BASE}/helper*.log"
  exit 2
fi

echo "helpers finished, running crdt_check"
go run ./tools/crdt_check.go -dbdir ${BASE}/db3 -crdtdir ${CRDT_DIR} -expected $((WORKERS*NOPS))

echo "integration successful"
