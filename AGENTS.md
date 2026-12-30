# AGENTS.md: Conduit

Guidance for AI coding agents and contributors working in **`nomancry-inprod/ncp-broker`**.

## 1. Overview & Current Version

- **Package**: `conduit`
- **Current Version**: **`1.0.0`** (authoritative source: `nc.toml` `[package].version`)
- **Entry Point**: `src/main.nc`
- **Language**: Pure [NC (Nomancry)](https://github.com/nomancry-inprod/nomancry) (`.nc`), compiled to a standalone ISO C99 native binary with zero external runtime dependencies.
- **Role**: Zero-panic, capability-bounded, linear-lease durable message broker, job queue, pub/sub stream store, workflow DAG coordinator, and persistent cron scheduler.
- **Test Harness**: 44 `pub fn test_*` suites in `src/main.nc`.

## 2. Core Architectural Invariants & Capability Boundaries

### Manifest Policy (`nc.toml`)

```toml
[policy]
allow = ["IO", "FS.Read", "FS.Write", "Clock", "CLI", "Net.Listen"]
deny = ["Proc", "Net.Http", "Net.Https", "FFI"]
allow_hosts = ["127.0.0.1", "localhost"]
```

- **Do not** introduce `Proc`, `Net.Http`, `Net.Https`, or `FFI` capabilities.
- **Do not** widen `allow` or `allow_hosts` without explicit approval.
- Keep pure modules free of side effects (`uses []`).

### Module-Level Invariants

- **Compile-Time Delivery Guarantees (`src/types.nc`)**: `DeliveryLease` is a `linear struct`. Every leased job consumed through the linear API **must** be settled via `conduit_ack`, `conduit_nack`, or `conduit_dead_letter`. Never bypass or weaken linearity.
- **Cryptographic Integrity (`src/merkle.nc`, `src/log_codec.nc`)**:
  - Every WAL frame chains `prev_hex -> leaf_hex = BLAKE2b-256(...)` with length-prefixed encoding.
  - Merkle inclusion proofs and verification use constant-time comparison (`ct_eq`).
  - Torn tails are detected on open and repaired safely; compaction checks that the snapshot loads, writes `snapshot.conduit` atomically (`fs_write_atomic`), then empties the WAL. `conduit_open` finishes a compaction that crashed between those two writes.
- **AEAD Encryption-at-Rest (`src/crypto_at_rest.nc`, `uses []`)**:
  - Uses `crypto_kdf` key derivation, XChaCha20-Poly1305 AEAD, and keyed BLAKE2b-256 Encrypt-then-MAC (`CENC1|<nonce>|<ct>|<mac>`) bound to `(tenant, queue, item_id)` context.
  - Tags must be verified in constant time before decryption.
- **Consensus & Fencing (`src/cluster.nc`, `uses []`)**:
  - Pure Raft-lite state machine: leader election with log up-to-date checks, majority quorum commit advancement (`(N/2)+1`), stale-leader split-brain step-down, and monotonically increasing fencing tokens.
- **Durable Workflow DAGs (`src/engine.nc`)**:
  - Job dependencies (`DEPENDS_ON`) are normalized and persisted across WAL replay and snapshot compaction (`JDEP`).
  - Downstream jobs remain gated until all parent jobs reach `done`.
- **HTTP/1.1 Server Security (`src/server.nc`)**:
  - Rejects path traversal tokens (`..`, `\`) with `400 Bad Request`.
  - `GET /`, `GET /ui`, and `GET /health` are intentionally unauthenticated (checked before `http_verify_bearer`). All other endpoints enforce constant-time Bearer token verification when `--auth-token` is set.
  - `conduit_serve` defaults to `host = "127.0.0.1"`, `port = 7433`, `max_reqs = 0`, `timeout_ms = 5000`.
- **CLI Notes (`src/main.nc`)**:
  - `serve` flags: `--dir`, `--host`, `--port`, `--max-reqs`, `--auth-token`, `--node-id`, `--peers`.
  - Global tenant flag: `--tenant` (default `"default"`).
  - `bench` defaults `--n` to `200` in `main()` (note: `print_usage()` currently displays `[--n 300]`).

## 3. Repository Map

| Path | Capabilities (`uses`) | Role |
| :--- | :--- | :--- |
| `nc.toml` |, | Package manifest, version (`1.0.0`), entry point, capability policy |
| `.gitignore` |: | Ignores build output, `conduit_data/`, `.nc-cache/`, `.nc/`, temp files |
| `LICENSE` |: | Apache-2.0 license |
| `README.md` |: | Public documentation, Quick Start, ConduitQL & HTTP/1.1 reference |
| `AGENTS.md` |, | Contributor and AI agent guide (this file) |
| `assets/architecture.svg` |: | Architecture diagram referenced by `README.md` |
| `src/types.nc` |, (pure types) | `linear struct DeliveryLease`, `ConduitBroker`, WAL/Stats/Lease/Outcome types |
| `src/merkle.nc` | `[]` | BLAKE2b-256 hashing, Merkle tree root/proof/verify, parsing & list helpers |
| `src/log_codec.nc` | `[]` | Length-prefixed WAL frame and snapshot encoder/decoder |
| `src/crypto_at_rest.nc` | `[]` | `crypto_kdf`, XChaCha20-Poly1305 AEAD, keyed BLAKE2b-256 Encrypt-then-MAC |
| `src/cluster.nc` | `[]` | Raft-lite leader election, quorum commit, step-down, fencing tokens |
| `src/ui.nc` | `[]` | Static zero-dependency HTML/CSS/JS Live Web Console (`GET /`, `GET /ui`) |
| `src/engine.nc` | `[FS.Read, FS.Write, Clock]` | WAL persistence, replication, queues, priority, rate limit, DAGs, DLQ, streams, cron, compaction, Prometheus metrics |
| `src/client.nc` | `[FS.Read, FS.Write, Clock]` | Typed `ConduitClient` SDK, encrypted enqueue/decrypt, DAG helpers, `client_outbox_relay` |
| `src/cql.nc` | `[FS.Read, FS.Write, Clock]` | ConduitQL parser and command dispatcher |
| `src/server.nc` | `[IO, FS.Read, FS.Write, Clock, Net.Listen]` | HTTP/1.1 TCP server, route dispatch, constant-time Bearer auth, `/replicate`, `/metrics`, Web Console |
| `src/main.nc` | `[IO, FS.Read, FS.Write, Clock, CLI, Net.Listen]` | CLI entry point, benchmark runner, and 44-suite `nc test` harness |

## 4. Local Verification Commands

Run these before merging code changes (when the `nc` compiler is installed):

```bash
# Type-check and enforce nc.toml capability policy
nc check --manifest nc.toml

# Run all 44 verification test suites
nc test src/main.nc

# Build standalone native release binary
nc build --release src/main.nc -o conduit
```

Do not commit compiled binaries (`conduit`), `conduit_data/`, or `.nc/` / `.nc-cache/` compiler caches.

## 5. Versioning Rule

Strictly follow **`MAJOR.FEATURE.HOTFIX`** (`X.Y.Z`):

- **`MAJOR` (`X`)**: Breaking changes or major architectural shifts.
- **`FEATURE` (`Y`)**: Backward-compatible new features or capabilities.
- **`HOTFIX` (`Z`)**: Bug fixes, security patches, or small non-breaking fixes.

**Hard rule**: Never bump versions in `nc.toml`, source strings, or docs, and never cut release tags autonomously unless explicitly asked.

## 6. Brand & Extension Rule

- Strictly use **`nc`** / **Nomancry**, GitHub org **`nomancry-inprod`**, and **`.nc`** file extensions only.
- Never reintroduce legacy names or extensions.

## 7. Git & PR Workflow

1. Never push directly to `main`.
2. Create a topic branch (e.g., `docs/<topic>`, `feat/<topic>`, `fix/<topic>`).
3. Make focused commits. For documentation-only changes, include `[skip ci]` in the commit message.
4. Self-review `git diff` against `main` before opening/merging.
5. Open a pull request with `gh pr create --base main --head <branch>`.
6. Merge with `gh pr merge --squash --delete-branch`.
