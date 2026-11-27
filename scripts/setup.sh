#!/usr/bin/env bash
# Creates three databases with identical data, one per tuning stage:
#   polls_s0 baseline, polls_s1 + indexes, polls_s2 + partitioning
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile replica --profile pooler --profile app down -v --remove-orphans
docker compose up -d --wait primary

psql_in() { docker compose exec -T primary psql -U postgres -v ON_ERROR_STOP=1 -q "$@"; }

step() { echo "== $* ($(date +%H:%M:%S))"; }

step "s0: tables + seed + baseline constraints"
psql_in -c 'CREATE DATABASE polls_s0'
psql_in -d polls_s0 -f /db/migrations/000_tables.sql
psql_in -d polls_s0 -f /db/seed/seed.sql
psql_in -d polls_s0 -f /db/migrations/001_baseline.sql

step "s1: copy of s0 + indexes"
psql_in -c 'CREATE DATABASE polls_s1 TEMPLATE polls_s0'
psql_in -d polls_s1 -f /db/migrations/002_indexes.sql

step "s2: copy of s1 + partitioning"
psql_in -c 'CREATE DATABASE polls_s2 TEMPLATE polls_s1'
psql_in -d polls_s2 -f /db/migrations/003_partitioning.sql >/dev/null
psql_in -c 'CHECKPOINT'

step "row counts"
for db in polls_s0 polls_s1 polls_s2; do
  psql_in -d "$db" -At -c "SELECT current_database(), (SELECT count(*) FROM polls), (SELECT count(*) FROM poll_options), (SELECT count(*) FROM votes), pg_size_pretty(pg_database_size(current_database()))"
done
step "done"
