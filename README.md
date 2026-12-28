# Conduit

**Zero-panic, capability-bounded, linear-lease durable message broker, job queue & cron scheduler written in pure [NC (Nomancry)](https://github.com/nomancry-inprod/nomancry).**

![Conduit Architecture](assets/architecture.svg)

## Why Conduit?

Conduit completes the core Nomancry production infrastructure triad alongside **`nc`** (language/runtime) and **[`strata`](https://github.com/nomancry-inprod/strata)** (multi-model database):

- **Compile-Time Delivery Guarantees (`linear struct DeliveryLease`)**: Leasing a job returns a linear token that NC's move-checker statically forces every worker path to consume via `conduit_ack`, `conduit_nack`, or `conduit_dead_letter`. Forgetting to acknowledge a job or double-acking a moved lease is rejected at compile time (`E219_USE_AFTER_MOVE`).
- **All-in-One Async Primitives**:
  - **Work Queues**: Delayed jobs, idempotency deduplication (`IDEM`), visibility lease expiration & automatic reclaim, exponential backoff retries, Dead-Letter Queue (`DLQ`), and one-command replay.
  - **Pub/Sub Streams**: Append-only event streams with independent multi-consumer-group fan-out and durable offset commits.
  - **Persistent Cron Scheduler**: Register recurring schedules (`CRON ADD`) and dispatch due jobs atomically (`CRON TICK`).
- **Cryptographic Hash-Chained WAL**: Every broker event chains `prev_hex -> leaf_hex = BLAKE2b-256(...)`, supporting on-disk integrity audits (`VERIFY`), Merkle inclusion proofs (`PROOF <seq>`), automatic torn-tail crash recovery, and atomic snapshot compaction (`fs_write_atomic`).
- **Static Capability Isolation**: Pure WAL framing, Merkle proofs, and types declare `uses []`. The broker engine is strictly scoped to `[FS.Read, FS.Write, Clock]` with `Proc`, `FFI`, and outbound `Net.Http`/`Net.Https` denied in `nc.toml`.
- **595 KB Zero-Dependency Native Binary**: Compiles via `nc` to a standalone ISO C99 executable with an embedded `.nc` library API, CLI, live HTTP/1.1 REST server, and Prometheus `/metrics` endpoint.

## Quick Start

```bash
# Type-check, verify capability policy, and run the 8-suite test harness
nc check --manifest nc.toml
nc test src/main.nc

# Build native release binary (595 KB)
nc build --release src/main.nc -o conduit

# Work Queue + Idempotency + Lease + Ack
./conduit init --dir ./my_broker
./conduit exec --dir ./my_broker --q 'ENQUEUE emails RETRIES 3 IDEM welcome-1 PAYLOAD {"to":"dev@nomancry.io"}'
./conduit exec --dir ./my_broker --q 'LEASE emails WORKER w1 TTL 30000'
./conduit exec --dir ./my_broker --q 'ACK job_1'

# Pub/Sub Streams + Consumer Groups
./conduit exec --dir ./my_broker --q 'PUBLISH events {"kind":"deploy","ver":"0.1.0"}'
./conduit exec --dir ./my_broker --q 'SUBSCRIBE events GROUP analytics LIMIT 10'
./conduit exec --dir ./my_broker --q 'COMMIT events GROUP analytics OFFSET 1'

# Persistent Cron Scheduler
./conduit exec --dir ./my_broker --q 'CRON ADD heartbeat EVERY 60000 QUEUE ops PAYLOAD {"ping":true}'
./conduit exec --dir ./my_broker --q 'CRON TICK'

# Cryptographic Verification, Compaction & Prometheus Metrics
./conduit verify --dir ./my_broker
./conduit compact --dir ./my_broker
./conduit metrics --dir ./my_broker

# Start live HTTP/1.1 REST + /metrics server
./conduit serve --dir ./my_broker --port 7433
```

## Linear Delivery Lease API (Embedded `.nc`)

```nc
let lo: LeaseOutcome = conduit_lease_open(broker, "org1", "orders", "worker_1", 30000)
broker = lo.broker
if lo.info.found {
    let lease: DeliveryLease = conduit_lease_begin("org1", lo.info)
    // Compiler statically requires consuming `lease` exactly once:
    // conduit_ack(broker, lease) | conduit_nack(broker, lease, reason, backoff_ms) | conduit_dead_letter(broker, lease, reason)
    broker = conduit_ack(broker, lease).unwrap_or(broker)
}
```

## ConduitQL Reference

| Category | Command |
| :--- | :--- |
| **Work Queues** | `ENQUEUE <queue> [DELAY <ms>] [RETRIES <n>] [IDEM <key>] PAYLOAD <data>`, `LEASE <queue> WORKER <id> [TTL <ms>]`, `ACK <job_id>`, `NACK <job_id> [BACKOFF <ms>] [REASON <text>]` |
| **Dead-Letter Queue** | `DLQ LIST <queue>`, `DLQ REPLAY <queue> <job_id>` |
| **Pub/Sub Streams** | `PUBLISH <stream> <payload>`, `SUBSCRIBE <stream> GROUP <group> [LIMIT <n>]`, `COMMIT <stream> GROUP <group> OFFSET <n>` |
| **Cron Scheduler** | `CRON ADD <name> EVERY <ms> QUEUE <queue> PAYLOAD <data>`, `CRON TICK` |
| **Integrity & Ops** | `VERIFY`, `PROOF <seq>`, `COMPACT`, `STATS` |

## HTTP/1.1 API (`conduit serve`)

| Method & Route | Description |
| :--- | :--- |
| `GET /health` | Liveness check (`{"ok":true,"engine":"conduit","version":"0.1.0"}`) |
| `GET /metrics` | Prometheus text exposition metrics (`conduit_jobs_ready`, `conduit_wal_seq`, etc.) |
| `GET /stats` | Live queue, stream, cron & Merkle root statistics |
| `GET /verify` | Full on-disk BLAKE2b-256 WAL hash-chain verification |
| `POST /compact` | Atomically write `snapshot.conduit` and reset `wal.conduit` |
| `POST /cmd` | Execute any ConduitQL statement in request body (supports `?tenant=<id>`) |
| `POST /queues/<q>/enqueue` | Enqueue job (`?delay_ms=0&retries=3&idem=<key>&tenant=<id>`) |
| `POST /queues/<q>/lease` | Lease next ready job (`?worker=<id>&ttl_ms=30000`) |
| `POST /queues/<q>/ack/<id>` | Acknowledge leased job |
| `POST /queues/<q>/nack/<id>` | Nack job with exponential backoff or DLQ transition (`?backoff_ms=100&reason=...`) |
| `GET /queues/<q>/dlq` | List dead-lettered jobs for queue |
| `POST /streams/<s>/publish` | Append event to stream |
| `GET /streams/<s>/read` | Read stream events for consumer group (`?group=<name>&limit=50`) |
| `POST /cron/tick` | Fire all due cron schedules |

## Architecture & Module Map

| Module | Capabilities (`uses`) | Responsibility |
| :--- | :--- | :--- |
| `src/types.nc` | `[]` (Pure) | `linear struct DeliveryLease`, `ConduitBroker`, WAL/Stats/Lease structs |
| `src/merkle.nc` | `[]` (Pure) | BLAKE2b-256 Merkle tree, inclusion proofs, constant-time `ct_eq` verification |
| `src/log_codec.nc` | `[]` (Pure) | Length-prefixed binary-safe WAL & snapshot encoder/decoder |
| `src/engine.nc` | `[FS.Read, FS.Write, Clock]` | Crash-safe WAL, torn-tail repair, work queues, DLQ, streams, cron, compaction, metrics |
| `src/cql.nc` | `[FS.Read, FS.Write, Clock]` | ConduitQL parser and command dispatcher |
| `src/server.nc` | `[IO, FS.Read, FS.Write, Clock, Net.Listen]` | Zero-dependency HTTP/1.1 TCP server & Prometheus `/metrics` |
| `src/main.nc` | `[IO, FS.Read, FS.Write, Clock, CLI, Net.Listen]` | CLI entry point, durable benchmark runner, and 8-suite test harness |

## License

Apache-2.0
