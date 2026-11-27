#!/usr/bin/env bash
# Reproduces every number in the report: about 45 minutes. RUNS=1 gives a quick pass.
# Needs Docker and Go. Do not use the machine for anything else while it runs.
set -euo pipefail
cd "$(dirname "$0")/.."
RUNS=${RUNS:-3}
PRIMARY=postgres://postgres@127.0.0.1:55432
REPLICA=postgres://postgres@127.0.0.1:55433
BOUNCER=postgres://postgres@127.0.0.1:56432
export PGSSLMODE=disable # the lab has no TLS; without this every new connection tries it first
ulimit -n 8192

dc() { docker compose --profile replica --profile pooler "$@"; }
psql_in() { docker compose exec -T primary psql -U postgres -v ON_ERROR_STOP=1 "$@"; }
step() { echo; echo "== $* ($(date +%H:%M:%S))"; }
# Loads one stage's tables and indexes into the cache and stops the other stages from
# benefiting from what the previous measurement left there.
prewarm() {
  psql_in -q -d "$1" -At -c "CREATE EXTENSION IF NOT EXISTS pg_prewarm" \
    -c "SELECT sum(pg_prewarm(oid, 'buffer')) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'i')" >/dev/null
}

scripts/setup.sh
rm -rf results && mkdir -p results/plans
go build -o bin/dbbench ./cmd/dbbench
B=bin/dbbench

{
  echo "date: $(date -u +%FT%TZ)"
  echo "host: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null || nproc) CPUs"
  echo "docker: $(docker info --format '{{.ServerVersion}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes')"
  echo "postgres: $(psql_in -At -c 'SHOW server_version')"
  echo "$(go version)"
  echo "runs: $RUNS"
} > results/environment.txt

step "EXPLAIN (ANALYZE, BUFFERS)"
for s in s0 s1 s2; do prewarm polls_$s; $B explain -dsn $PRIMARY/polls_$s -variant $s; done

for run in $(seq 1 "$RUNS"); do
  for s in s0 s1 s2; do
    step "run $run, stage $s: single queries, 8 clients"
    prewarm polls_$s
    window=10s; [ $s = s0 ] && window=30s # s0 queries take up to seconds: more samples for p99
    $B queries -dsn $PRIMARY/polls_$s -variant $s -run "$run" -workers 8 -duration $window
    step "run $run, stage $s: read mix offered at 3,000 queries/s"
    $B mixed -dsn $PRIMARY/polls_$s -variant $s -run "$run" -rate 3000 -pool 20 -duration 20s
    step "run $run, stage $s: vote writes"
    $B writes -dsn $PRIMARY/polls_$s -variant $s -run "$run" -workers 8 -duration 15s
  done
done

step "HOT updates caused by the write experiments"
for s in s0 s1 s2; do
  psql_in -d polls_$s -At -F ' | ' -c "SELECT '$s', relname, n_tup_upd AS updates, n_tup_hot_upd AS hot, round(100.0 * n_tup_hot_upd / nullif(n_tup_upd, 0), 1) AS hot_pct FROM pg_stat_user_tables WHERE relname IN ('polls', 'poll_options') ORDER BY relname"
done | tee results/hot_updates.txt

step "starting the replica (base backup of the primary)"
dc up -d --wait replica
until [ "$(psql_in -At -c "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'")" = 1 ]; do :; done
prewarm polls_s2
dc exec -T replica psql -U postgres -d polls_s2 -At -c "SELECT sum(pg_prewarm(oid, 'buffer')) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'i')" >/dev/null

for run in $(seq 1 "$RUNS"); do
  step "run $run: read capacity, primary only vs primary + replica"
  $B replica -dsn $PRIMARY/polls_s2 -variant primary_only -run "$run" -workers 64 -pool 16 -duration 15s
  $B replica -dsn $PRIMARY/polls_s2 -replica $REPLICA/polls_s2 -variant primary+replica -run "$run" -workers 64 -pool 16 -duration 15s
  step "run $run: replication lag under 3,000 votes/s"
  $B lag -dsn $PRIMARY/polls_s2 -replica $REPLICA/polls_s2 -variant s2 -run "$run" -duration 20s
done

step "failover: the replica is stopped in the middle of the measurement"
( perl -e 'select(undef, undef, undef, 8)'; dc stop -t 2 replica ) &
$B replica -dsn $PRIMARY/polls_s2 -replica $REPLICA/polls_s2 -variant replica_stopped_midway -workers 64 -pool 16 -duration 15s | tee results/failover.txt
wait
dc rm -f -s replica >/dev/null

scripts/pooling.sh

step "design alternatives, sizes and VACUUM"
psql_in -d polls_s2 -f /db/experiments.sql > results/alternatives.txt 2>&1
docker compose exec -T primary sh /db/maintenance.sh > results/maintenance.txt

$B summary
step "finished"
