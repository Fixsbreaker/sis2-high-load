#!/usr/bin/env bash
# The connection pooling experiments. Called by run_all.sh; can be repeated on its own once
# the databases and bin/dbbench exist.
set -euo pipefail
cd "$(dirname "$0")/.."
RUNS=${RUNS:-3}
PRIMARY=postgres://postgres@127.0.0.1:55432/polls_s2
BOUNCER=postgres://postgres@127.0.0.1:56432/polls_s2
export PGSSLMODE=disable
ulimit -n 8192
B=bin/dbbench

dc() { docker compose --profile pooler "$@"; }
step() { echo; echo "== $* ($(date +%H:%M:%S))"; }
# Waits until the client ports of earlier connections have left TIME_WAIT.
drain_ports() { perl -e 'sleep 35'; }

rm -f results/raw/pool.csv
dc rm -f -s pgbouncer >/dev/null 2>&1 || true
docker compose up -d --wait primary
docker compose exec -T primary psql -U postgres -d polls_s2 -q -At -c "CREATE EXTENSION IF NOT EXISTS pg_prewarm" \
  -c "SELECT sum(pg_prewarm(oid, 'buffer')) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r', 'i')" >/dev/null

step "connection pooling, direct to PostgreSQL (PgBouncer not running)"
for run in $(seq 1 "$RUNS"); do
  drain_ports
  $B connect-each -dsn "$PRIMARY" -variant a_direct_new_connection -run "$run" -workers 16
  $B pool-size -dsn "$PRIMARY" -variant c_app_pool_persistent -run "$run" -workers 16 -pool 16
  for size in 02 04 08 16 32 64 90; do
    $B pool-size -dsn "$PRIMARY" -variant "sweep_pool_$size" -run "$run" -workers 200 -pool $((10#$size))
  done
  $B many-clients -dsn "$PRIMARY" -variant d_direct_0090_clients -run "$run" -workers 90
  $B many-clients -dsn "$PRIMARY" -variant e_direct_0500_clients -run "$run" -workers 500
done

step "connection pooling through PgBouncer"
dc up -d pgbouncer
until docker compose exec -T primary psql -h pgbouncer -p 6432 -U postgres -d polls_s2 -At -c 'SELECT 1' >/dev/null 2>&1; do :; done
for run in $(seq 1 "$RUNS"); do
  drain_ports
  $B connect-each -dsn "$BOUNCER" -variant b_pgbouncer_new_connection -run "$run" -workers 16
  drain_ports
  $B many-clients -dsn "$BOUNCER" -variant f_pgbouncer_0500_clients -run "$run" -workers 500
  $B many-clients -dsn "$BOUNCER" -variant g_pgbouncer_1000_clients -run "$run" -workers 1000
done
dc rm -f -s pgbouncer >/dev/null
