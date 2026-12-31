# ADR-001: Pure-NC Durable Log Broker with Merkle Integrity and Cluster Failover

- **Status:** Accepted
- **Date:** 2026-12-30
- **Scope:** `ncp-broker` (`:7433`, `v1.0.0`)

## Context

Distributed services need durable pub/sub messaging and workflow coordination without relying on JVM runtimes, Erlang VMs, or opaque C FFI dependencies.

## Decision

Build `ncp-broker` (`v1.0.0`) as a pure-`.nc` daemon on `:7433` using a durable segment log (`src/log_codec.nc`), Merkle-chained audit integrity (`src/merkle.nc`), encrypted-at-rest payloads (`src/crypto_at_rest.nc`), clustering (`src/cluster.nc`), CQL (`src/cql.nc`), and `nc_reflex` backpressure control (`src/reflex_ctrl.nc`).

## Alternatives Considered

| Option | Pros | Cons | Reason Rejected |
| :--- | :--- | :--- | :--- |
| In-memory-only pub/sub | Minimal latency and code size | Drops messages on restart or crash | Unacceptable for durable event pipelines. |
| Wrapping external Kafka/NATS via FFI | Mature feature set | Violates pure-`.nc` zero-`FFI` and single-binary goals | External runtime ops and expanded capability surface. |

## Consequences

- **Positive:** First daemon in the stack to reach `v1.0.0` stability with zero `FFI`, deterministic replay, and built-in cluster failover.
- **Negative / Trade-offs:** Higher storage overhead than ephemeral brokers due to durable WAL and Merkle metadata.
- **Follow-up / Verification:** Verified on `nc v0.0.44` via `nc check`, `nc test`, and `nc build --release`.
