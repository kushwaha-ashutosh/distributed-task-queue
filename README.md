# Distributed Task Queue (DTQ)

A from-scratch reliable task queue built on Redis primitives in Go 1.22+.

**Delivery guarantee:** at-least-once. Idempotency is the handler's responsibility.  
**Broker:** hand-rolled on Redis ZSETs/HASHes/LISTs via atomic Lua scripts.  
**Honest scope:** Redis Streams / Asynq are the correct production choice; this rebuilds the mechanism by hand as a learning exercise.

---

## Architecture

```
Producer (gRPC)  →  Redis (broker state)  →  Worker pool
                         ↑
              scheduler (promote_due)
              reaper    (reap_expired)
                         ↓
              Prometheus /metrics  +  CLI
```

**Key schema:**

| Key           | Type | Purpose                                    |
|---------------|------|--------------------------------------------|
| `q:ready`     | ZSET | ready jobs, score = priority+ts            |
| `q:delayed`   | ZSET | delayed/retry jobs, score = due-time ms    |
| `q:inflight`  | ZSET | leased jobs, score = lease-deadline ms     |
| `q:dead`      | LIST | dead-letter jobs                           |
| `job:{id}`    | HASH | all job fields                             |
| `q:count`     | INT  | total non-terminal jobs (backpressure cap) |

---

## Running locally

### With Docker Compose (recommended)

```bash
docker compose up --build
```

- gRPC ingress: `localhost:50051`
- Prometheus metrics + health: `localhost:9090`

### Without Docker

Requires Redis running on `localhost:6379`.

```bash
# Start server
REDIS_ADDR=localhost:6379 go run ./cmd/server

# CLI
go run ./cmd/dtq --help
go run ./cmd/dtq depths
go run ./cmd/dtq peek-dead
go run ./cmd/dtq requeue-dead -n 10
go run ./cmd/dtq purge ready
go run ./cmd/dtq status <job-id>
```

---

## Environment variables (server)

| Variable       | Default          | Description                     |
|----------------|------------------|---------------------------------|
| `REDIS_ADDR`   | `localhost:6379` | Redis address                   |
| `GRPC_ADDR`    | `:50051`         | gRPC listen address             |
| `METRICS_ADDR` | `:9090`          | Prometheus + healthz address    |

---

## Running the tests

```bash
go test -race ./...
```

All tests use `miniredis` — no external Redis needed.

---

## Submitting a job (grpcurl)

```bash
grpcurl -plaintext -proto grpc/proto/dtq.proto \
  -d '{"payload": "aGVsbG8=", "priority": 5, "max_attempts": 3}' \
  localhost:50051 dtq.TaskQueue/Submit

# Check status
grpcurl -plaintext -proto grpc/proto/dtq.proto \
  -d '{"job_id": "<id>"}' \
  localhost:50051 dtq.TaskQueue/GetJobStatus

# Cancel
grpcurl -plaintext -proto grpc/proto/dtq.proto \
  -d '{"job_id": "<id>"}' \
  localhost:50051 dtq.TaskQueue/Cancel
```

---

## Phases built

| Phase | What                                       | Proof                                    |
|-------|--------------------------------------------|------------------------------------------|
| 0     | Broker primitives (6 Lua scripts)          | 14 unit tests, all passing under -race   |
| 1     | Worker pool (fetcher+backoff, graceful shutdown) | 3 tests incl. graceful drain        |
| 2+3   | Scheduler, reaper, chaos tests             | At-least-once + bounded deliveries verified |
| 4     | gRPC ingress                               | 6 tests incl. ResourceExhausted         |
| 5+6   | CLI + Prometheus metrics                   | Full build, live /metrics endpoint       |
| 7     | Docker + end-to-end                        | Live grpcurl Submit → worker logs → metrics |

---

## Deferred (intentionally not built in v1)

- **Heartbeat / lease renewal** — fixed generous visibility timeout instead; upgrade path documented in design doc.
- **`sync.Pool`** — removed as premature; Redis RTT dominates allocation cost.
- **Strict FIFO within priority lane** — rough FIFO via `ts_ms` in score; hot `INCR` counter cut.
- **Priority aging** — strict priority can starve low lanes; weighted selection is a documented upgrade.
- **Fuzz tests** — protobuf deserialization fuzzing deferred post-v1.
- **`ghz` load test automation** — manual tuning only in v1.
- **Redis Sentinel / Cluster** — single Redis instance; sharding is the 10× scale path.
- **TLS on gRPC** — plaintext only; add cert injection for production.

---

## Known limitations & first hardening steps

1. **Durability asterisk:** AOF `everysec` means ~1s acknowledged writes can be lost on Redis crash. `always` fsync removes the window but likely breaks 10k/s throughput target.
2. **Single Redis instance** is the throughput ceiling (~10–50k ops/s). First scale step: shard across Redis instances.
3. **Visibility timeout is fixed** — a job that takes longer than `VisTimeout` will be redelivered while still running (duplicate). Heartbeat upgrade resolves this.
4. **No TLS** on gRPC or metrics endpoint in v1.
5. **In-process handlers only** — job handlers are Go functions registered in the same binary. Remote worker protocol is a v2 concern.
