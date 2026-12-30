# GLOSSARY.md — Domain Vocabulary for `ncp-broker`

Pure domain definitions for `ncp-broker` (`:7433`, `v1.0.0`).

| Term | Domain Definition | Invariants & Edge Cases | Not to Be Confused With |
| :--- | :--- | :--- | :--- |
| **Durable Log** | Append-only sequence of ordered messages persisted to disk before acknowledgement. | Survives process restarts and supports deterministic replay. | Ephemeral in-memory channels. |
| **Consumer Offset** | The logical position tracking the last acknowledged message processed by a consumer. | Advances monotonically within a partition/topic. | Wall-clock timestamps. |
| **Reflex Controller** | Deterministic backpressure and flow-control module powered by `nc_reflex`. | Requires no cold-start training; responds deterministically to load. | Heuristic autoscalers. |
| **Cluster Failover** | Peer coordination mechanism transferring leadership when an active broker node becomes unavailable. | Preserves committed log ordering across node restarts. | Client-side random retry loops. |
