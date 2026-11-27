# SIS #3 — Database Tuning: Polls & Voting (T8)

**Student:** Alnur Kunbolov (`23B031111`)
**Topic:** T8. Polls & Voting (~3,000 peak voting RPS, 100k active polls, p99 latency < 100 ms)
**Stack:** PostgreSQL 16.15, streaming replica, PgBouncer 1.26.1, Redis 7.4, Apache Kafka 4.1.0, the Go service of SIS #2

---

## 1. Result in Short

| Change | What it gained (median of 3 runs) | What it cost |
| :--- | :--- | :--- |
| **Indexes** (s0 → s1) | The 3,000 queries/s read mix went from **0 queries finished within 2 s** to p99 **1.8 ms**. One-vote-per-transaction writes went from **20 to 2,101 votes/s** | Indexes on `votes` grew from 472 to 1,201 MiB; each insert touches more pages |
| **Hash partitioning** (s1 → s2) | Recount (Q3) p99 6.1 → 3.3 ms, +46% throughput. VACUUM can work in steps of ~26 ms instead of ~400 ms | **No overall latency gain.** Mix p99 1.8 → 2.6 ms, user history (Q4) throughput −45%, time-window count (Q7) −87% |
| **Read replica** | Read capacity **+58%** (10,980 → 17,398 queries/s); an earlier full run gave +44% | Replicated reads can be stale: lag p99 85 ms, maximum 618 ms (earlier run: p99 181 ms) |
| **Application pool** | **28×** the throughput of one connection per request, p50 29.3 → 0.98 ms | The pool size has to be chosen (§7.1) |
| **PgBouncer** | 1,000 clients with no errors. Directly, 400 of 500 clients are refused. New connection per request: **7.5×** faster | One more process and network hop |

At the SIS #1 targets, stages s1 and s2 both stay far inside the 100 ms budget for reads. Partitioning is the one change that does **not** pay off in latency at this data size; §5 explains why it is still defensible and when it would not be.

The service of SIS #2 now runs on real PostgreSQL, Redis and Kafka instead of in-memory stand-ins. At 3,000 votes/s plus 15,000 reads/s the whole stack has a vote p99 of **15–16 ms**, and all 270,000 acknowledged votes reached the database (§9).

All database tables are in [`results/summary.md`](results/summary.md), raw runs in [`results/raw/`](results/raw), plans in [`results/plans/`](results/plans).

---

## 2. Reproducing

Needs Docker (about 8 GB of memory for the VM, 20 GB of free disk) and Go 1.25. All software used is free to run locally.

```bash
scripts/run_all.sh
```

It recreates the databases, runs every experiment 3 times and writes `results/` (about an hour; `RUNS=1` is a quick pass). It **deletes** the previous `results/` and the Docker volumes of this project. Single steps:

```bash
scripts/setup.sh
```

```bash
go run ./cmd/dbbench explain -variant s2
```

The pooling experiments can be repeated alone with `scripts/pooling.sh`.

The service stack has its own two scripts (§9). Redis and Kafka were not running during the database experiments.

```bash
scripts/failure_demo.sh
```

```bash
scripts/stack_load.sh
```

The database numbers in `results/` come from one complete, uninterrupted run of `scripts/run_all.sh` on 27 November 2026. `failure_demo.sh` and `stack_load.sh` were run right after it. The connect-per-request pooling tests open a fixed 3,000 connections: an earlier version ran for a fixed time and used up all 16,384 client ports of the host.

### What repeated between two full runs

An earlier full run (its files are not kept in `results/`; its pooling part was run separately) used the same data set and method.

| Result | Earlier run → this run | Repeats? |
| :--- | :--- | :--- |
| Per-query throughput and p99, indexed stages | within about 6% | Yes |
| s0 collapses under the mix; mix p99 s1 / s2 | 1.82 / 2.51 → 1.77 / 2.59 ms | Yes |
| Pooling throughput and pool-size curve | within a few percent, same peak at 32 | Yes |
| Long tail of flat-out batches in s1 and s2 | p99 over 1 s in both | Yes, but its size varies |
| Replica gain | +44% → +58% | **Only the direction** |
| Replication lag p99 | 181 → 85 ms | **No**, only "well under 1 s" |
| Failover p99 (one measurement each) | 45 → 14 ms; no failed reads in both | **Latency no**, no errors yes |
| Paced batches, p99 in s1 | 481 → 278 ms | **No** |

### Layout

```text
db/migrations/000_tables.sql       SIS #1 tables, no constraints
db/seed/seed.sql                   deterministic data set (no random())
db/migrations/001_baseline.sql     s0: constraints only
db/migrations/002_indexes.sql      s1: indexes, fillfactor, autovacuum
db/migrations/003_partitioning.sql s2: 16 hash partitions
db/experiments.sql, maintenance.sh rejected alternatives, VACUUM times, sizes
docker-compose.yml, deploy/        primary, replica, PgBouncer, Redis, Kafka
internal/pgstore/queries.go        every SQL statement: used by service, benchmark and EXPLAIN
internal/pgstore/router.go         primary / replica routing, pools, fallback
internal/pgstore/sink.go           batch writer with retries and bad-row isolation
internal/redisstore/               live poll state: Lua scripts for the atomic vote check
internal/kafkabus/                 VoteCast publisher and the consumer of the worker
cmd/server/, cmd/worker/           API service and Batch Aggregator Worker
cmd/loadtest/                      load test of the whole stack
cmd/dbbench/                       load generator and measurements
```

### Method

| Item | Setting |
| :--- | :--- |
| Host | Apple M1 Pro; Docker Desktop VM with 10 CPUs, 7.7 GiB |
| CPU | Primary pinned to 2 cores, replica to 2 other cores, PgBouncer to 1 (`cpuset`). A `cpus:` quota was rejected: it pauses a container until the next 100 ms period, which distorts p99 |
| Memory | 3 GiB per PostgreSQL, `shared_buffers=512MB`; same server settings in every stage; `jit=off` |
| Stages | Three databases with identical rows: `polls_s0`, `polls_s1`, `polls_s2` |
| Cache | The stage's tables and indexes are pre-warmed (`pg_prewarm`) before its measurements, plus a 3 s warm-up per test |
| Repeats | 3 runs; tables show the median of each column. Failover was run once |
| Percentiles | Nearest rank over all samples |
| Open loop | Latency counts from the planned send time, so waiting is not hidden (no coordinated omission) |

---

## 3. Workload and Data

### Data set

| Table | Rows | Note |
| :--- | ---: | :--- |
| `polls` | 500,000 | 100,000 active (SIS #1), 500 of them expired and waiting to be closed |
| `poll_options` | 2,500,000 | 5 per poll |
| `votes` | 9,945,000 | skewed: 500 polls × 5,000, 5,000 × 500, 494,500 × 10; appended in time order |

SIS #1 estimates 10⁸ votes for active polls; this is a **1:10 scale**, chosen to fit a laptop. Query parameters are drawn from stored votes, so popular polls are also read more often.

### Queries

SIS #1 puts Redis in front of PostgreSQL. The database therefore gets the batch writes, plus reads that Redis cannot answer. **Assumption:** about 10% of the 15,000–30,000 result reads/s reach PostgreSQL, so the read mix is offered at **3,000 queries/s**.

| ID | Query | Share | Served by |
| :--- | :--- | ---: | :--- |
| Q1 | Poll with options and counters | 60% | replica |
| Q2 | Has this user voted in this poll? | 30% | **primary** (must be exact) |
| Q3 | Recount a poll from `votes` | 1.4% | primary |
| Q4 | A user's last 20 votes | 5% | replica |
| Q5 | Active polls past `expires_at` | 0.1% | primary |
| Q6 | A creator's last 20 polls | 3.4% | replica |
| Q7 | Votes in a 5-minute window | 0.1% | replica |
| W1 | Batch of 1,500 votes + counters | 2 per second | primary |

Q4, Q6 and Q7 are not in the SIS #1 API; they are plausible history, listing and monitoring reads, added so that the design is tested on access paths other than `poll_id`.

---

## 4. Schema and Indexes

### What "before" means

**s0 has only what correctness needs:** primary and foreign keys, including `PRIMARY KEY (poll_id, user_id)` on `votes`. PostgreSQL does not create indexes for foreign keys. s0 is therefore *weaker than the SIS #1 drawing*, which already marked indexes on `poll_options.poll_id` and `expires_at` and planned partitioning. This split lets every gain be attributed to one step.

### Corrections to SIS #1

| SIS #1 | Now | Why |
| :--- | :--- | :--- |
| `poll_options` PK `option_id` | PK `(poll_id, option_id)` | The API numbers options 1–10 inside a poll; this key also serves Q1 and W1 |
| `votes` has a PK **and** `UNIQUE (poll_id, user_id)` | PK only | The second index would be an exact duplicate: more disk and slower inserts for nothing |
| ~100 bytes per vote | about **204 bytes** measured in s1: 77 heap, 59 PK, 68 history index | At 51.8M votes/day this is about **10.6 GB/day, not 5.2 GB** |

### Indexes of s1

| Index | For | Design decision |
| :--- | :--- | :--- |
| `votes (poll_id, user_id) INCLUDE (option_id)` | uniqueness, Q2, Q3 | Reuses the PK to get index-only scans instead of adding an index |
| `votes (user_id, created_at DESC) INCLUDE (poll_id, option_id)` | Q4 | Equality column, then sort column; no sort and no heap access. **The most expensive index: 641 MiB** |
| `votes USING brin (created_at)` | Q7 | **384 kB** against 212 MB for a B-tree (about 550× smaller). The B-tree is faster (0.65 ms against ~2.1 ms in s2), but Q7 is 0.1% of reads |
| `poll_options (poll_id, option_id)` | Q1, W1 | Natural key |
| `polls (expires_at) WHERE status = 0` | Q5 | Partial: **1.1 MB** against 13 MB for `(status, expires_at)` |
| `polls (creator_id, created_at DESC)` | Q6 | Equality, then sort |

`vote_count` and `total_votes` are **not indexed**, and these two tables have `fillfactor = 80`. An update can then stay on the same page (HOT) and touch no index. Share of HOT updates after the write tests:

| Table | s0 | s1 | s2 |
| :--- | ---: | ---: | ---: |
| `poll_options` | 13.1% | 100% | 100% |
| `polls` | 38.9% | 100% | 100% |

In s0 the freshly rewritten pages are full, so there is no room for a new row version. The totals also include the benchmark's own cleanup updates ([`results/hot_updates.txt`](results/hot_updates.txt)).

### Before and after, query by query

8 clients in a closed loop, one query type at a time. Latency in ms.

| Query | s0 p95 / p99 | s1 p95 / p99 | s2 p95 / p99 | Queries/s: s0 → s1 → s2 |
| :--- | ---: | ---: | ---: | ---: |
| Q1 results | 753 / 867 | 1.35 / 1.83 | 1.36 / 1.85 | 19.4 → 11,432 → 11,404 |
| Q2 has voted | 1.45 / 1.86 | 1.39 / 1.85 | 1.37 / 1.93 | 11,513 → 11,311 → 10,442 |
| Q3 recount | 50.6 / 67.0 | 4.29 / 6.06 | 2.45 / 3.25 | 688 → 4,993 → 7,286 |
| Q4 user history | 587 / 676 | 1.36 / 1.85 | 2.20 / 2.81 | 18.6 → 11,107 → 6,091 |
| Q5 expired | 222 / 236 | 3.02 / 3.88 | 3.02 / 3.89 | 56.1 → 4,927 → 4,934 |
| Q6 creator polls | 160 / 178 | 1.42 / 1.87 | 1.44 / 1.89 | 71.8 → 11,390 → 11,333 |
| Q7 recent activity | 3,141 / 3,283 | 4.22 / 5.26 | 26.4 / 31.5 | 5.0 → 3,356 → 420 |

Slow s0 queries give few samples (a median run has 582 for Q1 and 149 for Q7, in 30 s). Their p99 is close to the maximum and should be read that way.

**Q1, Q2, Q4 and Q6 level off at about 11,000/s and 1.85 ms in s1.** Their execution time is 0.02–0.04 ms, against a p50 of about 0.6 ms seen by the client. So most of what the client sees is the round trip through Docker and the load generator. For these queries the benchmark shows *that* the database stopped being the limit; the plans below show by how much.

### Why each query got faster (EXPLAIN ANALYZE)

Times are single executions with fixed parameters (a 5,000-vote poll). *Buffers* counts page accesses (hits + reads) of the whole query.

| Query | s0 plan | s1 plan | Execution | Buffers | Cause of the gain |
| :--- | :--- | :--- | ---: | ---: | :--- |
| Q1 | Parallel seq scan of `poll_options`, ~2.5M rows | Index scans on both keys | 54 → 0.040 ms | 28,445 → 12 | No index on the join column. Under load, 8 clients × 3 parallel processes also share 2 cores, hence p50 352 ms |
| Q2 | Index scan on the PK | **Index-only** scan | 0.014 → 0.019 ms | 5 → 5 | **No gain, as expected:** the s0 primary key already served it |
| Q3 | Index scan on the PK, 5,000 heap pages | Index-only scan, 0 heap fetches | 3.47 → 0.98 ms | 5,034 → 3,396 | `option_id` is in the index. A poll's votes are spread over the table, one page each |
| Q4 | Full scan of the PK index (`user_id` is its 2nd column) | Index-only scan on the new index | 89 → 0.022 ms | 59,922 → 7 | The leading column now matches the filter, and rows arrive sorted |
| Q5 | Parallel seq scan of `polls` + sort | Partial index, stops after 500 rows | 19.4 → 0.29 ms | 8,687 → 502 | Already ordered; completed polls are not in the index |
| Q6 | Parallel seq scan + sort | Index scan | 15.5 → 0.018 ms | 8,687 → 13 | Same reason as Q4 |
| Q7 | Parallel seq scan of `votes` | BRIN bitmap scan | 207 → 0.34 ms | 92,944 → 33 | Rows are in time order, so min/max per block range excludes almost every block |
| W1 | Hash join with a seq scan of all options, spills to disk (`temp read=16057`) | 1,385 index probes | 767 → 318 ms | — | The counter update no longer reads 2.5M rows. Single cold execution; see §6 for repeated measurements |

Plans can change between runs, because `ANALYZE` samples rows at random: in the earlier full run s0 served Q3 with a bitmap heap scan, with the same 5,034 buffers.

### The read mix at 3,000 queries/s

Open loop, 20 connections, 20 s per run, 2 s timeout.

| Stage | Achieved | p50 | p95 | p99 | Failed (3 runs) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| s0 | **0/s** | – | – | – | 179,997 (all) |
| s1 | 3,000/s | 0.48 ms | 1.14 ms | **1.77 ms** | 0 |
| s2 | 3,000/s | 0.52 ms | 1.42 ms | **2.59 ms** | 0 |

s0 does not just run slowly, it collapses. Q1 alone peaks at 19.4/s and the mix needs 1,800/s of it. The queue grows without limit, so every query, **including the cheap Q2**, misses its 2 s timeout while waiting for a connection.

---

## 5. Partitioning

`votes PARTITION BY HASH (poll_id)`, 16 partitions of about 620k rows, with the same indexes as s1.

### Why this key

A unique constraint on a partitioned table **must contain the partition key**. Range partitioning by time is therefore rejected by PostgreSQL ([`results/alternatives.txt`](results/alternatives.txt)):

```text
ERROR:  unique constraint on partitioned table must include all partitioning columns
```

Adding `created_at` to the key would allow one user to vote twice. That leaves `poll_id` or `user_id`; the hot paths (insert, Q2, Q3) filter by `poll_id` and touch **1 partition of 16**.

### What it changed

| Effect | s1 | s2 | Explanation |
| :--- | ---: | ---: | :--- |
| Q3 p99 / throughput | 6.06 ms / 4,993/s | 3.25 ms / 7,286/s | Buffers fall from **3,396 to 40**, see below |
| Q4 p99 / throughput | 1.85 ms / 11,107/s | 2.81 ms / 6,091/s | No pruning by `user_id`: 16 index probes instead of 1, buffers 7 → 54, 0.022 → 0.193 ms |
| Q7 p99 / throughput | 5.26 ms / 3,356/s | 31.5 ms / 420/s | No pruning by time: 16 BRIN scans, buffers 33 → 279, 0.34 → 2.10 ms |
| Read mix p99 | 1.77 ms | 2.59 ms | Q4 is the main visible contributor: 5% of the mix, with mix p99 of 4.00 ms for Q4 against 2.10 ms for Q1 |
| Q1, Q5, Q6 | — | unchanged | They do not touch `votes` |
| Q2 | 1.85 ms | 1.93 ms | No meaningful change. In s2 the planner served it from the user history index (`user_id` condition, `poll_id` filter) inside the 1 pruned partition, 4 buffers |
| Largest single index | 641 MiB | 42 MiB | Each partition has its own indexes |
| VACUUM, every page of `votes` | 404 ms | 342 ms for all 16 | Similar total work (all-partition runs ranged 341–509 ms) |
| VACUUM, smallest unit | 404 ms | **26.0 ms** (1 partition) | Maintenance can be split, and autovacuum treats partitions separately |

**Why Q3 improved although the plan is the same index-only scan.** An index-only scan checks the *visibility map* for every row. One map page covers about 255 MiB of table. In s1 the 730 MiB table needs 3 map pages. The index returns a poll's rows in `user_id` order, which is random in the heap, so about 2 of every 3 rows need a different map page than the row before: 5,000 × ⅔ ≈ 3,333 page accesses, plus ~40 index pages. That matches the measured 3,396. In s2 a 46 MiB partition fits in one map page, which stays pinned: 40 buffers in total. The throughput gain is consistent with much less pinning of the same shared pages by 8 clients.

### Verdict

At 10M rows, **partitioning is not a latency optimisation here**: B-trees get only slightly deeper as tables grow. It is kept because SIS #1 adds 51.8M votes per day, and one table and one set of indexes would soon be too large to vacuum or reindex in one piece. This benefit is argued from the VACUUM and index-size measurements; it was **not** tested at that size. If the data stayed near 10M rows, s1 would be the better choice.

Hash partitioning does **not** solve retention: old votes cannot be removed by dropping a partition. At 10.6 GB/day a real system needs a separate archive step, for example moving the votes of closed polls to a history table partitioned by time, where uniqueness no longer has to be enforced.

---

## 6. Writes

The SIS #1 peak is 3,000 votes/s: 2 batches of 1,500 per second.

| Test | s0 | s1 | s2 |
| :--- | ---: | ---: | ---: |
| One transaction per vote, 8 writers: votes/s | 19.7 | 2,101 | 2,126 |
| — p95 / p99 | 456 / 496 ms | 5.27 / 7.17 ms | 5.19 / 6.91 ms |
| One batch writer, flat out: votes/s | 5,400 | 5,600 | 7,000 |
| — batch p50 / p95 | 274 / 280 ms | 206 / 271 ms | 158 / 246 ms |
| — batch p99 (worst batches) | 288 ms | 2,231 ms | 2,345 ms |
| **2 batches/s:** p50 / p95 / p99 | 310 / 327 / 329 ms | 250 / 270 / 278 ms | 208 / 231 / 236 ms |

- **Batching is required even with indexes.** One transaction per vote reaches 2,101/s, below the 3,000 target: each vote needs 3 statements, its own commit, and row locks on the counters of popular polls.
- **Row-by-row 107× gain (s0 → s1):** in s0 every vote's counter update scans all 2.5M options.
- **Why s0 batching still keeps up:** its one scan of `poll_options` is shared by 1,500 votes. That cost grows with the table.
- **One batch statement** means one WAL flush for 1,500 votes. `ON CONFLICT DO NOTHING` makes a redelivered batch harmless, and counters grow only by the rows really inserted.
- **No reliable s1/s2 difference:** flat-out throughput ranged 5,600–6,900 votes/s in s1 and 6,000–7,100 in s2 (earlier full run: 5,500–7,700 and 5,000–8,900).
- **The worst flat-out batches got slower with indexes.** p99 was 1.1–2.4 s in single runs of s1 and s2, against about 0.3 s in s0. This is a real cost of the change. After the earlier full run, a one-off repeat of the s1 test with `auto_explain` (flat-out p99 1.1 s; its log was not kept) showed that in the slow batches shown, most of the time was **reading pages from disk** (818 of 931 ms in the vote insert of one; about 500 of 642 ms in the counter update of another). The likely reason is that new `user_id` values are random, so inserts reach uncached index leaf pages; s0 has only the primary key on `votes`, s1 and s2 also have the history and BRIN indexes. These batches also wrote many full-page images to WAL, which PostgreSQL does for the first change of a page after a checkpoint; the benchmark's cleanup forces a checkpoint between tests.
- **Consequence:** at the median the worker has about 2× headroom (5,600–7,000 against 3,000 votes/s). The paced test has only 30 batches per run, so its p99 is the slowest batch. In this run it stayed below the 500 ms interval in s1 and s2, and one s0 run had a 558 ms batch. In the earlier run it reached 937 ms (s1) and 653 ms (s2). A late batch delays the next one; the vote response does not wait for it. A longer test on production-like disks is needed before promising a bound.

---

## 7. Connection Pooling

All on s2, with 2/3 Q1 and 1/3 Q2.

| Setup | Queries/s | p50 | p95 | p99 | Errors (3 runs) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| New connection per request, direct (16 clients) | 525 | 29.3 ms | 44.2 ms | 57.5 ms | 0 |
| New connection per request, via PgBouncer | 3,920 | 3.69 ms | 6.45 ms | 10.4 ms | 0 |
| Persistent application pool of 16 | 14,674 | 0.98 ms | 1.94 ms | 2.62 ms | 0 |
| 90 clients, own connections, direct | 13,963 | 5.79 ms | 11.6 ms | 15.7 ms | 0 |
| 500 clients, direct | 13,659* | 6.57 ms | 13.0 ms | 17.7 ms | **1,200 refused** (400 per run) |
| 500 clients, via PgBouncer (20 server connections) | 15,817 | 31.2 ms | 36.5 ms | 39.3 ms | 0 |
| 1,000 clients, via PgBouncer | 16,197 | 61.0 ms | 69.0 ms | 76.4 ms | 0 |

\* only the 100 accepted clients (`max_connections=100`) did any work, so its latency is not comparable with the 500-client rows.

**Why:**

- A direct new connection makes PostgreSQL start a **new backend process** and fill its caches before the first query. Through PgBouncer the client still opens a TCP connection, but reuses a ready backend: 7.5× the throughput. This explanation follows from how both work; the two costs were not measured separately.
- A persistent pool removes connection setup completely: 28× the direct per-request throughput.
- PgBouncer protects PostgreSQL from the **number** of clients: extra clients wait in a queue instead of being refused. Latency then follows Little's law: 500 / 15,817 per s = 32 ms (measured p50 31 ms), and 1,000 / 16,197 = 62 ms (measured 61 ms). Pooling does not make the database faster; it moves the waiting.
- With 20 active backends instead of 90, PgBouncer gives 13% more throughput than 90 direct connections.

Clients connect at most 32 at a time in the many-client tests, because the Docker Desktop port proxy dropped bursts of 500 simultaneous connects before they reached a server (500 clients from inside the Docker network connected without errors). PgBouncer runs in transaction mode with `max_prepared_statements=200`, so `pgx` keeps its prepared statements.

### 7.1 Pool size

200 concurrent clients, only the number of connections changes. The database has 2 cores.

| Connections | 2 | 4 | 8 | 16 | **32** | 64 | 90 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Queries/s | 4,121 | 6,624 | 11,025 | 14,542 | **15,365** | 14,351 | 13,837 |
| p50 ms | 48.1 | 29.8 | 17.8 | 13.5 | **12.7** | 13.4 | 13.7 |
| p99 ms | 58.3 | 38.2 | 24.5 | 20.2 | **18.3** | 21.8 | 24.5 |

Below 16 connections requests wait for a free one (with 2: 200 / 4,121 = 49 ms, measured p50 48 ms). The curve is flat from 16 to 32 (within 6% of each other). Beyond that, more backends only compete for 2 cores: at 90, throughput is 10% below the peak and p99 34% higher. **PgBouncer is set to 20**, inside the flat range. With several application instances, the *sum* of their pools has to respect this, which is the case for a shared pooler.

---

## 8. Read Replica

Asynchronous streaming replication; the replica has its own 2 cores. 64 clients run the read mix in a closed loop, with 16 connections per server.

| Setup | Queries/s | p95 | p99 | Primary-only queries p99 |
| :--- | ---: | ---: | ---: | ---: |
| Primary only | 10,980 | 7.97 ms | 11.6 ms | 11.3 ms |
| Primary + replica | **17,398** (+58%) | 6.23 ms | 8.45 ms | **3.91 ms** |

**Why less than +100%.** Only lag-tolerant queries move: Q1, Q4, Q6, Q7 are **68.5%** of the mix *by count*, and the primary keeps the rest. With one replica, the busier server sets the limit. The latencies show that this is the replica: lag-tolerant reads have p50 4.5 ms, while reads left on the primary fall to p50 1.1 ms.

**How large the gain is, is less certain.** The three runs gave 1.53–1.60×; the earlier full run gave a median of 1.44×. If all queries cost the same, the gain could not exceed 1 / 0.685 = 1.46×. These runs exceed that figure, so **queries cannot be assumed to cost the same**, and the share by count does not give a ceiling. A plausible reason is that the moved queries cost more than average (Q1 is a join returning 5 rows, Q2 a single lookup), but the CPU cost of each query was not measured. The difference between the two full runs is not explained either.

### Replication lag at 3,000 votes/s

Time from commit on the primary until the vote is visible on the replica (about 270 probes per run, medians of 3 runs):

| p50 | p95 | p99 | Worst of 3 runs |
| ---: | ---: | ---: | ---: |
| 1.40 ms | 34.0 ms | 85.1 ms | 618 ms |

All inside the 1–2 s staleness that SIS #1 allows. p99 varied between runs (81–130 ms here, 102–400 ms in the earlier full run), and nothing here guarantees a bound: production needs a lag alert that routes reads to the primary.

### Routing and failure

- **Primary:** all writes, Q2, Q3, Q5. A replica could answer "not voted" just after a vote.
- **Replica:** Q1, Q4, Q6, Q7.
- **Replica failure:** a read that fails there for a connection reason or a recovery conflict is repeated on the primary. Stopping the replica in the middle of a 15 s test gave **0 failed reads**, 61,032 reads served by the primary instead, and p99 14 ms for the whole window (45 ms in the earlier run) ([`results/failover.txt`](results/failover.txt), one run).

---

## 9. The Service on PostgreSQL, Redis and Kafka

SIS #2 simulated all three inside one process. The SIS #1 architecture now runs for real:

```mermaid
flowchart LR
    client[Client] --> api["cmd/server<br/>L1 cache + singleflight"]
    api -- "Lua: check and count" --> redis[(Redis<br/>meta, counts, voters)]
    api -- "VoteCast, acks=all" --> kafka[["Kafka<br/>votes-events, 6 partitions, key = poll_id"]]
    kafka --> worker["cmd/worker<br/>batch every 500 ms"]
    worker -- W1 --> pg[(PostgreSQL primary)]
    api -- "create, close, exact reads" --> pg
    pg -. streaming .-> replica[(Replica)]
    api -- "polls that Redis lost" --> replica
```

### Run it

```bash
scripts/app_up.sh
```

It starts PostgreSQL, Redis and Kafka and creates the empty database `polls_app` with the final schema. The benchmark databases are not touched and the seed is not needed. Then, in two terminals:

```bash
go run ./cmd/worker
```

```bash
go run ./cmd/server -redis 127.0.0.1:56379 -kafka 127.0.0.1:59092 -pg-primary 'postgres://postgres@127.0.0.1:55432/polls_app?sslmode=disable'
```

`-redis`, `-kafka` and `-pg-primary` are optional; without them the service behaves as in SIS #2 (`-kafka` needs `-pg-primary`). `-pg-replica` adds the replica of §8.

### Redis: who may vote

Redis runs a **Lua script** atomically, so "has this user voted? if not, record and count" cannot be interleaved with another vote. It uses the SIS #1 keys `poll:{id}:meta`, `:counts`, `:voters`, plus `:idem` for idempotency keys. Settings: append-only file flushed every second, and `noeviction`, because an evicted voter could vote twice. Keys expire 24 h after the poll; later reads come from PostgreSQL.

PostgreSQL stays a second guard: `PRIMARY KEY (poll_id, user_id)` rejects a duplicate even if Redis lost data.

### Kafka: no acknowledged vote is lost

SIS #2 had a dual-write hole: the vote was counted, and the event waited in memory. Now:

1. The service answers 200 **only after Kafka has acknowledged** the event (`acks=all`).
2. If publishing fails, the client gets **503** and retries. Redis recognises the replay and the service **publishes the event again**.
3. The worker commits its Kafka offset **only after PostgreSQL has the batch**.
4. Both 2 and 3 can deliver an event twice. `ON CONFLICT DO NOTHING` counts it once.

This costs the vote a wait for Kafka (including a 2 ms producer linger).

If a client gets 503 and **never** retries, Redis has counted a vote that PostgreSQL does not have. Closing that case needs an outbox written inside the same Lua script, or a periodic comparison of Redis voters with `votes`; neither is implemented.

### Failure scenarios

`scripts/failure_demo.sh`, output in [`results/failure_demo.txt`](results/failure_demo.txt):

| Failure | Observed |
| :--- | :--- |
| Worker down | 20 votes accepted, 0 rows; after the worker starts, 20 rows |
| Redis and service restarted | A second vote of an earlier voter still gets 409 |
| Kafka down | Vote gets 503. After recovery the retry returns `idempotent_hit: true`; the row appears once and `total_votes` is 21 |

### Load test of the whole stack

3,000 votes/s and 15,000 result reads/s (the SIS #1 peak and the low end of its read range) over 1,000 polls, open loop, 30 s per run ([`results/stack_load.txt`](results/stack_load.txt)). The service, the worker and the load generator run on the host; Redis has 1 core, Kafka 2, PostgreSQL 2.

| Run | Vote p50 / p95 / p99 | Read p50 / p95 / p99 | Failed | Rows in PostgreSQL / acknowledged |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 3.96 / 10.3 / 16.3 ms | 1.76 / 5.48 / 10.6 ms | 0 | 90,000 / 90,000 |
| 2 | 3.61 / 9.34 / 15.1 ms | 1.68 / 4.93 / 9.65 ms | 0 | 90,000 / 90,000 |
| 3 | 3.73 / 9.49 / 15.4 ms | 1.73 / 5.16 / 11.0 ms | 0 | 90,000 / 90,000 |

Both stay far below the 100 ms target. All rows were present 0.4–0.6 s after the load ended, in line with the 500 ms batch interval. This is not a capacity limit: higher rates, including the 30,000 reads/s upper end, were not tested. These numbers are not comparable with SIS #2, which had no real network calls to Redis or Kafka.

### PostgreSQL in the service

| Operation | PostgreSQL |
| :--- | :--- |
| Create poll | Poll and options in one transaction, safe to repeat |
| Vote | Not touched in the request; `cmd/worker` writes W1 batches |
| Close poll | Written through |
| Get a poll that Redis no longer has | Q1 from the replica, the caller's vote from the primary |

A failed batch is retried until it is stored, and stays uncommitted in Kafka meanwhile. A row that can never succeed (a constraint violation) is isolated by halving the batch, logged and skipped, so it cannot block the other votes. There is no dead-letter topic.

### Tests

Each group of integration tests is skipped unless its variable is set. After `scripts/app_up.sh`:

```bash
PG_TEST_DSN='postgres://postgres@127.0.0.1:55432/polls_app?sslmode=disable' REDIS_TEST_ADDR=127.0.0.1:56379 KAFKA_TEST_BROKERS=127.0.0.1:59092 go test -race ./...
```

| Backend | Checked |
| :--- | :--- |
| PostgreSQL | Redelivered batch counted once; 100 concurrent writes of one vote store one row; a bad row does not block its batch; dead replica falls back to the primary; polls survive a service restart |
| Redis | 500 concurrent voters all counted; 200 concurrent votes of one user count once; idempotency, conflict, closed and invalid cases; idempotent poll creation |
| Kafka | A batch the worker could not store is delivered again to the next worker |

---

## 10. Limitations

- **One laptop.** The load generator shares the machine, traffic passes the Docker Desktop port proxy, and replica and primary share one disk. Compare the stages with each other; the numbers do not predict production capacity. The machine was not completely idle: an unrelated script ran during the 27 November measurements (its process used about 20 s of CPU time in an hour; its other effects were not measured).
- **Scale.** 10M votes instead of 10⁸, mostly cached in memory. With a larger data set, disk reads would matter more.
- **Assumed read mix.** The 10% Redis miss rate and the query shares are assumptions.
- **Short windows.** 10–30 s per test and 3 runs. p99 values with few samples (slow s0 queries, paced batches, lag, rare queries in the mix) are weak.
- **Writes and reads are measured separately,** except in the lag test. The read mix was not measured under write load.
- **No primary failover.** Replication is asynchronous: promoting the replica could lose the latest commits.
- **No circuit breaker.** While the replica is down, each lag-tolerant read still tries it first.
- **Single nodes.** One Redis (not a cluster; creating a poll with an idempotency key spans two hash slots) and one Kafka broker with replication factor 1, so `acks=all` means one copy.
- **Redis durability.** The append-only file is flushed once per second; a crash of Redis or its host can lose the last second of voters. `PRIMARY KEY (poll_id, user_id)` still prevents a duplicate row, but Redis counters could then differ from PostgreSQL.
- **Unretried 503.** See §9: such a vote stays in Redis and does not reach PostgreSQL.
- **Failures not tested.** The service and Redis were restarted cleanly; a worker killed without shutdown and a crash under load were not tried.
- **Security.** No passwords and no TLS on PostgreSQL, Redis or Kafka, with ports bound to `127.0.0.1`. For the lab only.
