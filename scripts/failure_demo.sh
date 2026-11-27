#!/usr/bin/env bash
# Shows what happens to a vote when the worker, Redis, the service or Kafka is down.
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/app_up.sh >/dev/null
mkdir -p bin
go build -o bin/server ./cmd/server
go build -o bin/worker ./cmd/worker
URL=http://127.0.0.1:18080
DSN='postgres://postgres@127.0.0.1:55432/polls_app?sslmode=disable'
SERVER_PID= WORKER_PID=
trap 'kill $SERVER_PID $WORKER_PID 2>/dev/null || true; docker compose --profile app start kafka redis >/dev/null 2>&1 || true' EXIT

pause() { perl -e 'select(undef,undef,undef,$ARGV[0])' "$1"; }
start_server() {
  bin/server -rest-addr 127.0.0.1:18080 -grpc-addr 127.0.0.1:19090 -redis 127.0.0.1:56379 \
    -kafka 127.0.0.1:59092 -pg-primary "$DSN" >>bin/server.log 2>&1 &
  SERVER_PID=$!
  until curl -s -o /dev/null $URL/v1/polls/none; do pause 0.2; done
}
start_worker() { bin/worker -pg-primary "$DSN" >>bin/worker.log 2>&1 & WORKER_PID=$!; }
stored() { docker compose exec -T primary psql -U postgres -d polls_app -At -c "SELECT count(*) FROM votes WHERE poll_id = '$POLL'"; }
wait_stored() { for _ in $(seq 1 200); do [ "$(stored)" = "$1" ] && return; pause 0.3; done; echo "FAIL: stored=$(stored), want $1"; exit 1; }
vote() { curl -s -o bin/body -w '%{http_code}' --max-time 5 -X POST $URL/v1/polls/$POLL/vote -H "X-User-ID: $1" -d "{\"option_id\":$2}"; }
expect() { local got; got=$(vote "$1" "$2"); echo "   $1 votes $2 -> HTTP $got $(cut -c1-90 bin/body)"; [ "$got" = "$3" ] || { echo "FAIL: want HTTP $3"; exit 1; }; }

start_server
POLL=$(curl -s -X POST $URL/v1/polls -H 'X-User-ID: demo' -d '{"title":"failure demo","options":["A","B"]}' | sed -E 's/.*"poll_id":"([^"]+)".*/\1/')

echo "1. The worker is down: votes are accepted and wait in Kafka"
for i in $(seq 1 20); do [ "$(vote user-$i 1)" = 200 ]; done
echo "   accepted 20, rows in PostgreSQL: $(stored)"
start_worker
wait_stored 20
echo "   worker started, rows in PostgreSQL: $(stored)"

echo "2. Redis and the service restart: the voters survive"
kill $SERVER_PID; wait $SERVER_PID || true
docker compose --profile app restart redis >/dev/null 2>&1
docker compose --profile app up -d --wait redis >/dev/null 2>&1
start_server
expect user-1 2 409

echo "3. Kafka is down: the vote is not acknowledged"
docker compose --profile app stop kafka >/dev/null 2>&1
expect late-voter 2 503
echo "   rows in PostgreSQL: $(stored)"
docker compose --profile app up -d --wait kafka >/dev/null 2>&1
echo "   Kafka is back, the client retries the same vote"
for _ in $(seq 1 30); do [ "$(vote late-voter 2)" = 200 ] && break; pause 1; done
echo "   retry -> $(cut -c1-90 bin/body)"
grep -q '"idempotent_hit":true' bin/body || { echo "FAIL: the retry must be a replay"; exit 1; }
wait_stored 21
echo "   rows in PostgreSQL: $(stored) (the replay published the lost event, counted once)"
docker compose exec -T primary psql -U postgres -d polls_app -At -c "SELECT 'counters: total_votes=' || total_votes FROM polls WHERE poll_id = '$POLL'"
echo "PASS"
