#!/usr/bin/env bash
# Load test of the whole stack (REST -> Redis -> Kafka -> worker -> PostgreSQL) at the SIS #1
# rates, repeated RUNS times. Writes results/stack_load.txt.
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/app_up.sh >/dev/null
mkdir -p bin results
for c in server worker loadtest; do go build -o bin/$c ./cmd/$c; done
DSN='postgres://postgres@127.0.0.1:55432/polls_app?sslmode=disable'
ulimit -n 8192
bin/server -rest-addr 127.0.0.1:18080 -grpc-addr 127.0.0.1:19090 -redis 127.0.0.1:56379 \
  -kafka 127.0.0.1:59092 -pg-primary "$DSN" -pg-pool 10 >bin/server.log 2>&1 &
SERVER_PID=$!
bin/worker -pg-primary "$DSN" >bin/worker.log 2>&1 &
WORKER_PID=$!
trap 'kill $SERVER_PID $WORKER_PID 2>/dev/null || true' EXIT
until curl -s -o /dev/null http://127.0.0.1:18080/v1/polls/none; do perl -e 'select(undef,undef,undef,0.2)'; done
# warm-up, not recorded
bin/loadtest -url http://127.0.0.1:18080 -polls 100 -votes 500 -reads 2000 -duration 5s >/dev/null
for run in $(seq 1 "${RUNS:-3}"); do
  echo "== run $run: 3,000 votes/s + 15,000 reads/s for 30 s"
  bin/loadtest -url http://127.0.0.1:18080 -polls 1000 -votes 3000 -reads 15000 -duration 30s
done | tee results/stack_load.txt
