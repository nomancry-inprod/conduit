<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/brand/y2k-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="assets/brand/y2k-light.png">
    <img src="assets/brand/y2k-light.png" width="280" alt="ncp-broker logo">
  </picture>
</p>

# ncp-broker

**Version `1.0.0`** · **Zero-panic, capability-bounded, linear-lease durable message broker, job queue & cron scheduler written in pure [NC (Nomancry)](https://github.com/nomancry-inprod/nomancry).**

![Conduit Architecture](assets/architecture.svg)

## Why Conduit?

Conduit completes the core Nomancry production infrastructure triad alongside **`nc`** (language/runtime) and **[`ncp-db`](https://github.com/nomancry-inprod/ncp-db)** (multi-model database):

- **Compile-Time Delivery Guarantees (`linear struct DeliveryLease`)**: Leasing a job returns a linear token that NC's move-checker statically forces every worker path to consume via `conduit_ack`, `conduit_nack`, or `conduit_dead_letter`. Forgetting to acknowledge a job or double-acking a moved lease is rejected at compile time (`E219_USE_AFTER_MOVE`).
- **All-in-One Async Primitives**:
  - **Work Queues**: Priority scheduling (`PRIORITY 0–9`), lease heartbeat extension (`EXTEND`), per-queue token-bucket rate limiting (`RATE LIMIT` / HTTP `429`), delayed jobs, idempotency deduplication (`IDEM`), visibility lease reclaim, exponential backoff retries, and single/batch Dead-Letter Queue (`DLQ REPLAY ALL`) recovery.
  - **Pub/Sub Streams**: Append-only event streams with independent multi-consumer-group fan-out and durable offset commits.
  - **Persistent Cron Scheduler**: Register recurring schedules (`CRON ADD`) and dispatch due jobs atomically (`CRON TICK`).
- **AEAD Encryption-at-Rest (`src/crypto_at_rest.nc`, `uses []`)**: `crypto_kdf` key derivation, Monocypher **XChaCha20-Poly1305 AEAD**, and **Keyed BLAKE2b-256 Encrypt-then-MAC** (`CENC1|<nonce>|<ct>|<mac>`) bound to `(tenant, queue, item_id)` context and verified in constant time (`ct_eq`) before decryption.
- **Incremental WAL Replication & Cryptographic Integrity**: Every WAL frame chains `prev_hex -> leaf_hex = BLAKE2b-256(...)`, supporting `REPLICATE FROM <seq>`, `GET/POST /replicate` (`409 Conflict` on tamper or sequence gap), Merkle inclusion proofs (`PROOF <seq>`), torn-tail auto-repair, and atomic snapshot compaction (`fs_write_atomic`).
- **Typed `.nc` Client SDK & ncp-db Outbox Relay (`src/client.nc`)**: Ergonomic `ConduitClient` wrapper plus `client_outbox_relay` for idempotent `outbox::<entity_id>::<ncp_db_seq>` fan-out from `ncp-db` transactions.
- **Multi-Node Raft-Lite Consensus & Fencing (`src/cluster.nc`, `uses []`)**: Deterministic leader election with log up-to-date checks, majority quorum commit advancement (`(N/2)+1`), stale-leader split-brain step-down, and monotonically increasing fencing tokens (`--node-id`, `--peers`).
- **Durable Workflow DAGs (`DEPENDS_ON`)**: Declare parent-child job dependencies (`DEPENDS_ON job_1,job_2`) persisted across WAL replay and snapshot compaction (`JDEP`); downstream tasks stay gated until every parent is `done` and expose live dependency/DLQ status (`DAG STATUS` / `GET /queues/<q>/dag/<id>`).
- **Built-In Live Web Console (`GET /` & `GET /ui`)**: Zero-dependency dark-mode observability dashboard served directly from the native binary with auto-refreshing queue/cluster/Merkle telemetry, interactive ConduitQL runner, and Bearer token support.
- **Job TTL Auto-Expiry, Queue Pause/Resume, Schema Contracts & Stream Retention**: Expire stale jobs (`EXPIRES_IN <ms>`, `SWEEP` / `POST /sweep`), durably pause/resume queues (`PAUSE`/`RESUME` returning HTTP `503`), enforce JSON payload contracts per queue (`SCHEMA SET <q> REQUIRED <f1,f2>`), and cap stream storage (`STREAM RETENTION <s> <max>`).
- **Quorum Vote Promotion & Deterministic Tenant Export (`POST /cluster/vote`, `EXPORT`, `GET /export`)**: Candidates record peer votes over live HTTP/1.1 to promote to `leader` with monotonically increasing fencing tokens, and export tenant-scoped deterministic JSON snapshots bound to the live BLAKE2b-256 `merkle_root`.
- **Durable Dead-Letter Alert Rules (`ALERT SET`/`LIST`, `POST /queues/<q>/alert`, `GET /alerts`)**: Automatically publish structured JSON alert events (`dlq_alert`) to a durable alert stream whenever a job transitions to `dlq` (via exhausted retries or `conduit_dead_letter`), persisted across WAL (`ALRT`) and snapshots (`ALRT`) with `conduit_dlq_alerts_total` telemetry, zero outbound `Net.Http` capability required.
- **Stream Consumer Group Lag & Live Cluster Failover E2E (`LAG`, `GET /streams/<s>/lag`, `examples/cluster_failover_e2e.sh`)**: Inspect real-time consumer lag (`latest_offset - committed_offset`) per group and reproduce live 2-node replication, `409 Conflict` tamper rejection, identical BLAKE2b-256 Merkle roots, and Raft-lite term-2 failover.
- **Per-Tenant Quotas & Backpressure (`QUOTA SET`/`GET`, `POST/GET /tenant/quota`)**: Enforce durable max-ready job caps per tenant (`TQUOTA` WAL / `TQUO` snapshots) across single and atomic batch enqueues with HTTP `429 Too Many Requests` backpressure and `conduit_quota_rejected_total` Prometheus telemetry (while preserving idempotent duplicate retries).
- **Live ncp-db ↔ Conduit End-to-End Integration (`examples/ncp_db_conduit_e2e.sh`)**: Reproducible end-to-end harness pairing real `ncp-db` and `conduit` native binaries over live HTTP/1.1 Bearer Auth, schema validation, tenant quotas, priority leasing, progress checkpoints, audit streams, and dual BLAKE2b-256 Merkle WAL verification.
- **Atomic Batch Enqueue, Worker Progress Checkpoints & Cancel/Purge**: Pre-validated all-or-nothing batch enqueue (`POST /queues/<q>/enqueue_batch`), durable worker progress checkpoints (`PROGRESS` / `GET /queues/<q>/job/<id>`, `JPRO` snapshots), single-job cancellation (`CANCEL`), and queue purge (`PURGE`).
- **1.38 MB Zero-Dependency Native Binary**: Compiles via `nc` to a standalone ISO C99 executable with an embedded `.nc` library API, CLI, live HTTP/1.1 REST server + Web Console, constant-time Bearer Auth (`--auth-token`), and Prometheus `/metrics`.

## Quick Start

```bash
# Type-check, verify capability policy, and run the 44-suite test harness
nc check --manifest nc.toml
nc test src/main.nc

# Build native release binary (1.38 MB)
nc build --release src/main.nc -o conduit

# Work Queue + Idempotency + Lease + Ack
./conduit init --dir ./my_broker
./conduit exec --dir ./my_broker --q 'ENQUEUE emails RETRIES 3 IDEM welcome-1 PAYLOAD {"to":"dev@nomancry.io"}'
./conduit exec --dir ./my_broker --q 'LEASE emails WORKER w1 TTL 30000'
./conduit exec --dir ./my_broker --q 'ACK job_1'

# Pub/Sub Streams + Consumer Groups
./conduit exec --dir ./my_broker --q 'PUBLISH events {"kind":"deploy","ver":"1.0.0"}'
./conduit exec --dir ./my_broker --q 'SUBSCRIBE events GROUP analytics LIMIT 10'
./conduit exec --dir ./my_broker --q 'COMMIT events GROUP analytics OFFSET 1'

# Persistent Cron Scheduler
./conduit exec --dir ./my_broker --q 'CRON ADD heartbeat EVERY 60000 QUEUE ops PAYLOAD {"ping":true}'
./conduit exec --dir ./my_broker --q 'CRON TICK'

# Cryptographic Verification, Compaction & Prometheus Metrics
./conduit verify --dir ./my_broker
./conduit compact --dir ./my_broker
./conduit metrics --dir ./my_broker

# Start live HTTP/1.1 REST + Web Console + /metrics server with constant-time Bearer Auth
./conduit serve --dir ./my_broker --host 127.0.0.1 --port 7433 --auth-token "your-secret-token" --node-id node-1 --peers "node-2,node-3"
# Global tenant flag for CLI commands (default: "default"): --tenant <id>
# Additional serve flag: --max-reqs <n> (default: 0 = unlimited)
```

## Typed Client SDK, AEAD & Linear Lease API (Embedded `.nc`)

```nc
let mut c: ConduitClient = client_open("./broker_data", "org1").unwrap_or(...)
let key: secret[bytes[32]] = conduit_derive_key(secret("master-passphrase"), "conduit-prod")

// Encrypt payload at rest (XChaCha20-Poly1305 + Keyed BLAKE2b-256 context MAC)
let enq: ClientEnqueueResult = client_enqueue_encrypted(c, "payments", "{\"amount\":100}", 0, 3, "pay-1", key, "conduit-prod")
c = enq.client

// Lease -> decrypt -> consume linear DeliveryLease (compile-time enforced)
let lr: ClientLeaseResult = client_lease(c, "payments", "worker_1", 30000)
c = lr.client
if lr.info.found {
    let plain: str = client_decrypt_job(c, lr.info, key).unwrap_or("")
    let lease: DeliveryLease = client_begin_lease(c, lr.info)
    c = client_ack(c, lease).unwrap_or(c)
}

// Transactional Outbox Relay (pairs with ncp-db MVCC seq)
let relay: OutboxRelayResult = client_outbox_relay(c, "dispatch", "audit_stream", "order_42", 7, "{\"status\":\"paid\"}")
```

## ConduitQL Reference

| Category | Command |
| :--- | :--- |
| **Work Queues & DAGs** | `ENQUEUE <queue> [PRIORITY <0-9>] [DELAY <ms>] [RETRIES <n>] [IDEM <key>] [DEPENDS_ON <id1,id2>] PAYLOAD <data>`, `DAG STATUS <queue> <job_id>`, `LEASE <queue> WORKER <id> [TTL <ms>]`, `EXTEND <queue> <job_id> WORKER <id> TTL <ms>`, `RATE LIMIT <queue> <per_sec>`, `ACK <job_id> [WORKER <id>] [ATTEMPT <n>]`, `NACK <job_id> [WORKER <id>] [ATTEMPT <n>] [BACKOFF <ms>] [REASON <text>]` |
| **Dead-Letter Queue** | `DLQ LIST <queue>`, `DLQ REPLAY <queue> <job_id>`, `DLQ REPLAY <queue> ALL [LIMIT <n>]` |
| **Pub/Sub Streams** | `PUBLISH <stream> <payload>`, `SUBSCRIBE <stream> GROUP <group> [LIMIT <n>]`, `COMMIT <stream> GROUP <group> OFFSET <n>` |
| **Cron Scheduler** | `CRON ADD <name> EVERY <ms> QUEUE <queue> PAYLOAD <data>`, `CRON TICK` |
| **Alerts, Lag & Ops** | `ALERT SET <queue> <stream>`, `ALERT LIST`, `LAG <stream> [GROUP <group>]`, `QUOTA SET <max_ready>`, `QUOTA GET`, `CLUSTER STATUS`, `REPLICATE FROM <seq>`, `VERIFY`, `PROOF <seq>`, `COMPACT`, `STATS` |

## HTTP/1.1 API (`conduit serve`)

| Method & Route | Description |
| :--- | :--- |
| `GET /`, `GET /ui` | Built-in zero-dependency live Web Console (stats, cluster, Merkle, ConduitQL runner; always open) |
| `GET /health` | Liveness check (`{"ok":true,"engine":"conduit","version":"1.0.0"}`, always open) |
| `GET /metrics` | Prometheus text exposition metrics (`conduit_jobs_ready`, `conduit_wal_seq`, etc.) |
| `GET /stats` | Live queue, stream, cron & Merkle root statistics |
| `GET /verify` | Full on-disk BLAKE2b-256 WAL hash-chain verification |
| `POST /compact` | Atomically write `snapshot.conduit` and reset `wal.conduit` |
| `GET /replicate?since=<seq>` | Stream verified WAL frames after `<seq>` |
| `POST /replicate` | Cryptographically verify and apply replicated WAL chunk (`409 Conflict` on tamper/gap) |
| `POST /cmd` | Execute any ConduitQL statement in request body (supports `?tenant=<id>`) |
| `GET /tenant/quota`, `POST /tenant/quota` | Inspect or set durable per-tenant max-ready job quota (`?tenant=<id>&max_ready=<n>`) |
| `GET /alerts`, `POST /queues/<q>/alert` | List active DLQ alert rules/counts or bind a queue to an alert stream (`?stream=<s>`) |
| `GET /streams/<s>/lag` | Inspect consumer group lag (`latest_offset`, `committed_offset`, `lag`) |
| `GET /cluster/status` | Live Raft-lite node role, term, leader, quorum, commit_seq & fencing token |
| `POST /cluster/election` | Start election or process vote request (`?candidate=<id>&term=<n>&last_seq=<n>`) |
| `POST /cluster/vote` | Record a peer vote and promote candidate to `leader` with fencing token when quorum is met (`?voter=<id>&term=<n>&granted=true`) |
| `GET /export` | Export deterministic tenant-scoped JSON snapshot with live `merkle_root` (`?tenant=<id>`) |
| `POST /cluster/stepdown` | Step down leader gracefully (`?term=<n>&leader=<id>`) |
| `POST /cluster/ack` | Record follower WAL ack and advance quorum commit (`?peer=<id>&seq=<n>`) |
| `POST /queues/<q>/enqueue` | Enqueue job (`?priority=5&delay_ms=0&retries=3&idem=<key>&depends_on=job_1,job_2&tenant=<id>`) |
| `GET /queues/<q>/dag/<id>` | Inspect DAG dependency satisfaction, pending parents & failed/DLQ parents |
| `POST /queues/<q>/lease` | Lease highest-priority ready job (`?worker=<id>&ttl_ms=30000`, `429` if throttled) |
| `POST /queues/<q>/extend/<id>` | Extend active lease TTL by owning worker (`?worker=<id>&ttl_ms=30000`) |
| `POST /queues/<q>/ratelimit` | Set durable per-queue rate limit (`?per_sec=<n>`, `0` = unlimited) |
| `POST /queues/<q>/ack/<id>` | Acknowledge leased job (`?worker=<id>&attempt=<n>`, `409` if that delivery no longer holds the lease) |
| `POST /queues/<q>/nack/<id>` | Nack job with exponential backoff or DLQ transition (`?worker=<id>&attempt=<n>&backoff_ms=100&reason=...`, `409` as for ack) |
| `GET /queues/<q>/dlq` | List dead-lettered jobs for queue |
| `POST /queues/<q>/dlq/replay` | Batch replay DLQ jobs back to ready (`?limit=<n>`) |
| `POST /streams/<s>/publish` | Append event to stream |
| `GET /streams/<s>/read` | Read stream events for consumer group (`?group=<name>&limit=50`) |
| `POST /cron/tick` | Fire all due cron schedules |

### Delivery and request rules

- Send `worker` and `attempt` from the lease response with every ack and nack. Without them the broker only checks that the job is leased, so a worker whose lease expired can still settle a job that another worker now holds.
- Repeating an ack for a finished job succeeds and writes nothing.
- A lease that expires on the job's last allowed attempt moves the job to the DLQ with reason `lease_expired` at the next `LEASE` on that queue.
- Request bodies need `Content-Length` (`411` otherwise, chunked encoding included) and may be up to 1 MiB (`413`). A request that never arrives in full gets `408` and changes nothing.

## Architecture & Module Map

| Module | Capabilities (`uses`) | Responsibility |
| :--- | :--- | :--- |
| `src/types.nc` | `[]` (Pure) | `linear struct DeliveryLease`, `ConduitBroker`, WAL/Stats/Lease structs |
| `src/merkle.nc` | `[]` (Pure) | BLAKE2b-256 Merkle tree, inclusion proofs, constant-time `ct_eq` verification |
| `src/log_codec.nc` | `[]` (Pure) | Length-prefixed binary-safe WAL & snapshot encoder/decoder |
| `src/crypto_at_rest.nc` | `[]` (Pure) | `crypto_kdf`, Monocypher XChaCha20-Poly1305 AEAD, Keyed BLAKE2b-256 Encrypt-then-MAC |
| `src/cluster.nc` | `[]` (Pure) | Raft-lite leader election, majority quorum commit, split-brain step-down & fencing tokens |
| `src/ui.nc` | `[]` (Pure) | Zero-dependency built-in HTML/CSS/JS live broker Web Console (`GET /`, `GET /ui`) |
| `src/engine.nc` | `[FS.Read, FS.Write, Clock]` | Crash-safe WAL, replication, work queues, DLQ, streams, cron, AEAD, compaction, metrics |
| `src/client.nc` | `[FS.Read, FS.Write, Clock]` | Typed `ConduitClient` SDK and `client_outbox_relay` for ncp-db integration |
| `src/cql.nc` | `[FS.Read, FS.Write, Clock]` | ConduitQL parser and command dispatcher |
| `src/server.nc` | `[IO, FS.Read, FS.Write, Clock, Net.Listen]` | Zero-dependency HTTP/1.1 TCP server, constant-time Bearer Auth, `/replicate`, `/metrics` |
| `src/main.nc` | `[IO, FS.Read, FS.Write, Clock, CLI, Net.Listen]` | CLI entry point, durable benchmark runner, and 44-suite test harness |

## Contributors & AI Agents

See [`AGENTS.md`](AGENTS.md) for capability boundaries, architectural invariants, versioning rules (`MAJOR.FEATURE.HOTFIX`), verification commands, and PR workflow.

## License

Apache-2.0
