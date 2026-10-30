# SIS #2 — Protocol Implementation: Polls & Voting (T8)

**Student:** Alnur Kunbolov (`23B031111`)  
**Topic:** T8. Polls & Voting (~3,000 peak voting RPS, 100k active polls, p99 latency < 100 ms)  
**Protocol:** **REST/JSON over HTTP/1.1**, as designed in SIS #1, measured against **gRPC over HTTP/2**

---

## 1. Result in Short

My SIS #1 design uses REST/JSON. The instructor confirmed that a design that chose REST should compare it with gRPC and justify the choice. So this project implements the service in both protocols on top of the same business logic and measures them under equal conditions.

**Conclusion: REST is enough for this system.**

| Question | Measured answer |
| :--- | :--- |
| Does REST meet the SIS #1 target at 3,000 votes/s? | **Yes.** Voting p99 is 0.72 ms against the 100 ms target |
| Is gRPC faster? | **Slightly, and it does not matter here.** gRPC has a 30–70 µs lower p50 at 3,000 requests/s |
| Does gRPC use fewer bytes? | **Yes.** 38–45% fewer bytes per call on the TCP connection |
| Does gRPC handle more load? | **No.** Throughput is equal within 1% with 8 gRPC connections, and 5–10% lower with 1 |

### Why REST

- **The latency target is met with a large margin.** Protocol differences are measured in microseconds, while the target is 100 ms.
- **The traffic saving is small at this scale.** At 3,000 votes/s gRPC saves about 1.4 MB/s (3.1 MB/s against 1.7 MB/s), which is about 11 Mbit/s.
- **It fits the clients in the design.** SIS #1 has clients calling the API over HTTPS. Browsers cannot call gRPC directly and would need gRPC-Web and a proxy.
- **It is simpler to use and debug.** `curl` is enough, and no generated code or extra tooling is needed.

### What REST costs

These are real advantages of gRPC, and they are the reasons to revisit the choice:

- **Traffic.** If traffic grows by orders of magnitude, or if services are split and call each other often, the 38–45% saving becomes worth paying for.
- **Connections.** REST needed 50 connections where one gRPC connection carried nearly the same load.
- **Contract.** `polls.proto` generates both sides of gRPC, while the REST contract is only kept by convention in this project.
- **Deadlines.** A gRPC client's deadline reaches the server through `grpc-timeout`. A REST server only learns that the client has gone away.
- **Streaming.** Live results would need another mechanism on top of REST.

---

## 2. How It Works

### Architecture

Redis, Kafka and PostgreSQL are simulated in process memory, so the project runs without external services. The instructor allowed mocks. See [Limitations](#7-limitations).

```mermaid
flowchart TD
    client["REST client<br/>timeouts, retries, idempotency key"]
    grpcClient["gRPC client<br/>used for comparison"]

    subgraph transport["Transport layer"]
        rest["restserver :8080<br/>main protocol"]
        grpc["grpcserver :9090<br/>comparison"]
    end

    subgraph logic["PollService"]
        read["Poll Read: L1 cache + singleflight"]
        vote["Voting: atomic check + async event"]
    end

    subgraph simulated["Simulated infrastructure"]
        redis[("Redis<br/>meta, counts, voters")]
        queue[["Kafka topic votes-events<br/>Go channel"]]
        worker["Batch Aggregator Worker<br/>flush every 500 ms"]
        db[("PostgreSQL<br/>votes")]
    end

    client --> rest
    grpcClient --> grpc
    rest --> read
    rest --> vote
    grpc --> read
    grpc --> vote
    read --> redis
    vote --> redis
    vote --> queue
    queue --> worker
    worker --> db
```

### Casting a vote

```mermaid
sequenceDiagram
    participant C as rest_client.go
    participant R as retry.go
    participant S as restserver
    participant P as PollService
    participant M as MemoryStore
    participant W as Worker

    C->>R: ExecuteWithRetry, budget 90 ms
    R->>S: POST /v1/polls/ID/vote, attempt limit 25 ms
    S->>P: CastVote
    P->>M: AtomicCheckAndVote under lock
    M-->>P: new vote or repeat
    P->>W: PublishVoteCast, only for a new vote
    P-->>S: result
    S-->>R: 200 OK with JSON
    R-->>C: response and attempt count
    Note over W,M: Every 500 ms the worker writes one batch
```

### Retry after a lost response

The client cannot tell a lost request from a lost response, so it retries in both cases. The idempotency key makes that safe.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    participant M as MemoryStore

    C->>S: Vote with key k1
    S->>M: Check key: not found
    M->>M: Count the vote and save the result under k1
    S--xC: Response is lost
    Note over C: Attempt times out after 25 ms
    Note over C: Wait about 5 ms
    C->>S: Same vote with key k1
    S->>M: Check key: found
    M-->>S: Saved result, counter unchanged
    S-->>C: 200 OK, idempotent_hit = true
```

### Reading results

```mermaid
flowchart LR
    req["GET /v1/polls/ID"] --> l1{"In L1 cache<br/>and younger than 1 s?"}
    l1 -- yes --> vote["Read this user's vote"]
    l1 -- no --> sf["Singleflight:<br/>one fetch per poll"]
    sf --> redis[("Redis")]
    redis --> save["Save in L1"]
    save --> vote
    vote --> resp["Response"]
```

Aggregated counts may lag by up to 1 second, which the SIS #1 requirements allow. The user's own vote is always read fresh, because it must be exact.

---

## 3. Project Structure

```text
.
├── sis1 Alnur Kunbolov 23B031111.excalidraw  # The SIS #1 design
├── buf.gen.yaml                 # Code generation settings for gRPC
├── api/pollspb/
│   ├── polls.proto              # gRPC contract
│   ├── polls.pb.go              # Generated: messages and their serialization
│   └── polls_grpc.pb.go         # Generated: client stub and server interface
├── cmd/
│   ├── server/main.go           # Runs both servers (:8080 REST, :9090 gRPC), graceful shutdown
│   └── benchmark/
│       ├── main.go              # Load stages, percentiles, result tables
│       └── targets.go           # Protocol setups, one shared interface, TCP byte counter
└── internal/
    ├── domain/poll.go           # Models, limits, domain errors
    ├── storage/
    │   ├── l1_cache.go          # L1 cache with TTL
    │   └── memory_store.go      # Redis simulation (meta, counts, voters) + DB persistence
    ├── worker/batch_aggregator.go  # Kafka consumer simulation, batch writes
    ├── service/poll_service.go  # Business logic shared by both transports
    ├── transport/
    │   ├── restserver/server.go # REST/JSON API from SIS #1
    │   └── grpcserver/server.go # gRPC server for the comparison
    └── client/
        ├── retry.go             # Time budget, per-attempt timeout, backoff with jitter
        ├── rest_client.go       # HTTP/1.1 client + retries
        └── grpc_client.go       # Generated stubs + retries
```

### Regenerating the gRPC code

The generated files are part of the project, so building does not need these tools.

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
go install github.com/bufbuild/buf/cmd/buf@latest
buf generate --path api/pollspb/polls.proto
```

---

## 4. API

| Operation | REST endpoint | gRPC method |
| :--- | :--- | :--- |
| FR #1 Create poll | `POST /v1/polls` | `polls.v1.PollService/CreatePoll` |
| FR #2 Vote | `POST /v1/polls/{id}/vote` | `polls.v1.PollService/CastVote` |
| FR #3 Results | `GET /v1/polls/{id}` | `polls.v1.PollService/GetPoll` |
| FR #4 Close | `POST /v1/polls/{id}/close` | `polls.v1.PollService/ClosePoll` |

REST takes the caller in the `X-User-ID` header and the key in the `Idempotency-Key` header. gRPC takes both as message fields.

| Situation | HTTP status | gRPC status | Retried? |
| :--- | ---: | :--- | :--- |
| Poll not found | 404 | `NOT_FOUND` | No |
| Second vote for another option | 409 | `ALREADY_EXISTS` | No |
| Poll closed or expired | 410 | `FAILED_PRECONDITION` | No |
| Close by someone other than the creator | 403 | `PERMISSION_DENIED` | No |
| Invalid input | 400 | `INVALID_ARGUMENT` | No |
| Idempotency key reused with other parameters | 422 | `INVALID_ARGUMENT` | No |
| Server temporarily unavailable | 503 | `UNAVAILABLE` | Yes |
| Timeout | 504 | `DEADLINE_EXCEEDED` | Yes |

### Try it

```bash
go run ./cmd/server
```

```bash
curl -i -X POST localhost:8080/v1/polls -H 'X-User-ID: alice' -H 'Idempotency-Key: demo-1' -d '{"title":"Demo","options":["A","B"]}'
```

The gRPC server has reflection enabled, so [`grpcurl`](https://github.com/fullstorydev/grpcurl) works without the `.proto` file:

```bash
grpcurl -plaintext -d '{"creator_id":"alice","title":"Demo","options":["A","B"]}' localhost:9090 polls.v1.PollService/CreatePoll
```

---

## 5. Idempotency, Timeouts and Retries

### Idempotency (`internal/storage/memory_store.go`)

If the server counts a vote and the response is lost, the client retries. Without protection, the retry would count the vote twice or return a false error.

1. **Idempotency key.** A vote key is stored per `(poll_id, user_id, key)` and a poll key per `(creator_id, key)`. Scoping matters: with one global key space, a second user sending the same key would receive a success while their vote was never counted.
2. **Same key, different parameters.** This is a client bug, so it returns an error instead of silently returning the old result.
3. **Voter check (`poll:{id}:voters`).** It protects even without a key: the same option returns success with no increment, and a different option is rejected.
4. **Generated keys.** Both clients create a key for `CreatePoll` when the caller gives none, once per call, so a retry cannot create a second poll.

### Timeouts and retries (`internal/client/retry.go`)

| Setting | Value | Why |
| :--- | ---: | :--- |
| Total budget | 90 ms | Attempts and pauses together stay under the 100 ms target |
| Per attempt | 25 ms | One hung attempt cannot use the whole budget |
| Attempts | 3 | More would not fit in the budget |
| Backoff | 5 ms, then 10 ms | Gives an overloaded server time to recover |
| Jitter | ±25% | Clients that failed together do not all return at the same moment |

Only temporary failures are retried. A retry cannot fix a validation error or a duplicate vote, so those fail on the first attempt.

### Shutdown (`cmd/server/main.go`)

On `SIGTERM` the servers stop first, so no new votes arrive. The worker then writes everything left in its queue.

---

## 6. Measurements

```bash
go test -race ./...
go run ./cmd/benchmark
```

**Setup:** client and server on one Apple Silicon Mac, real TCP over loopback, 5 seconds per stage. Values are the median of 3 runs. Both protocols use the same service, with simulated Redis round trips of 300–400 µs.

**Fairness rules:**

- The REST pool has 50 connections for 50 workers, so requests do not queue inside the client.
- Each protocol has its own storage and starts from an empty state.
- Connections are opened before measuring.
- Open-loop latency counts from the planned send time, which avoids coordinated omission.

### 6.1 Bytes per call

*Wire* is every byte on the TCP connection in both directions: headers, HTTP/2 frames and gRPC trailers, without TCP/IP headers. It averages 200 calls on warmed-up connections.

| Operation | REST wire | gRPC wire | gRPC saves | REST request + response body | gRPC request + response message |
| :--- | ---: | ---: | ---: | ---: | ---: |
| CreatePoll (5 options) | 1,364 B | 852 B | **37.5%** | 325 + 648 B | 349 + 349 B |
| CastVote | 1,026 B | 567 B | **44.7%** | 15 + 577 B | 131 + 282 B |
| GetPoll | 994 B | 560 B | **43.7%** | 0 + 707 B | 55 + 349 B |

Compare the *wire* column. Body sizes alone mislead here: REST sends the user ID and the key in headers, while gRPC sends them inside the message.

### 6.2 Maximum throughput (closed loop, 50 workers)

| Operation | Protocol | RPS | p50 | p95 | p99 |
| :--- | :--- | ---: | ---: | ---: | ---: |
| CastVote | REST, 50 connections | 75,392 | 602 µs | 960 µs | 1.72 ms |
| CastVote | gRPC, 1 connection | 71,318 | 644 µs | 971 µs | 1.48 ms |
| CastVote | gRPC, 8 connections | 75,042 | 621 µs | 928 µs | 1.40 ms |
| GetPoll | REST, 50 connections | 88,715 | 520 µs | 835 µs | 1.26 ms |
| GetPoll | gRPC, 1 connection | 80,187 | 566 µs | 847 µs | 1.29 ms |
| GetPoll | gRPC, 8 connections | 87,897 | 531 µs | 821 µs | 1.14 ms |

REST has the highest throughput here, and all of these rates are far above the 3,000 RPS target. One gRPC connection carries the load of 50 REST connections at 5–10% lower throughput. That is the practical value of HTTP/2 multiplexing: far fewer sockets, not lower latency.

### 6.3 Latency at the target rate (open loop, 3,000 requests/s)

| Operation | Protocol | p50 | p95 | p99 | Failed | DB writes/s |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| CastVote | REST, 50 connections | 551 µs | 618 µs | 718 µs | 0 | 2.0 |
| CastVote | gRPC, 1 connection | 523 µs | 555 µs | 615 µs | 0 | 2.0 |
| CastVote | gRPC, 8 connections | 527 µs | 559 µs | 618 µs | 0 | 2.0 |
| GetPoll | REST, 50 connections | 518 µs | 602 µs | 1.04 ms | 0 | – |
| GetPoll | gRPC, 1 connection | 449 µs | 518 µs | 592 µs | 0 | – |
| GetPoll | gRPC, 8 connections | 454 µs | 516 µs | 976 µs | 0 | – |

Most of this time is the simulated Redis round trip, so the protocol itself adds very little. gRPC is consistently a little ahead at p50. The p99 is unstable: single runs jumped to about 1–1.4 ms on both protocols, and an earlier series of runs showed under 50 µs between them, so these p99 differences should not be read as a protocol advantage. DB writes match the 2 per second planned in SIS #1.

### 6.4 Verified behaviour

The tests cover the following, and all pass with the race detector:

- REST: status codes, retries, closing a poll, rejecting an invalid date.
- A real `grpc-go` client and server: status codes, retries, deadlines.
- 2 injected failures followed by success; replaying a vote keeps `total_votes` at 1.
- 500 concurrent voters are all counted; 200 concurrent requests from one user count once.
- Two users sharing an idempotency key both keep their votes.
- Invalid input is rejected.
- 100 concurrent cold reads cause one Redis fetch.
- A hung server stays within the time budget.
- Every queued vote is persisted on shutdown.

---

## 7. Limitations

- **Simulated infrastructure.** Redis, Kafka and PostgreSQL live in one process, so these numbers compare protocols. They do not predict production capacity.
- **Loopback only.** With no real network, the byte savings have no latency effect. On a slow link, smaller messages would matter more and the conclusion should be measured again.
- **Dual write.** The vote is counted first and the event is published second. A crash between them loses the event, because the queue is in memory. A real system would use an outbox or a Redis Stream written in the same atomic step.
- **Authentication.** The user ID is trusted as sent. SIS #1 assumes an authenticated user, which would come from a gateway validating a token.
- **One lock.** All polls share one mutex, while real Redis Cluster would keep polls on different shards. The vote path is correct, but this model does not show how the system scales.
- **Memory.** Polls, voters, idempotency keys and persisted votes are never evicted. Real Redis would use a TTL on these keys.
- **Read path.** `GetPoll` always reads the user's own vote from Redis, because it must be exact. This means reads do not avoid Redis entirely, unlike the "1 request/s" estimate for aggregated counts.
- **No retry budget.** Retries are limited per call, not across all clients, so a long outage still adds retry traffic.
- **No TLS.** Traffic is plaintext; production would need TLS.
