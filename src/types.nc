mod types

import cluster

// Core data types and compile-time linear delivery lease for Conduit.
//
// `DeliveryLease` is a compile-time `linear struct`: every leased job MUST
// be consumed by `conduit_ack`, `conduit_nack`, or `conduit_dead_letter`.
// Forgetting to acknowledge a job or double-acking a moved lease is rejected
// statically by `nc check`.

// Compile-time Validated Types (Nomancry v4.1+) for CLI/network boundaries.
pub type ListenPort = i64 where self >= 0 && self <= 65535
pub type NonNegCount = i64 where self >= 0

pub fn parse_listen_port(raw: str) -> res[ListenPort, str] {
    return ListenPort.parse(untrusted(raw))
}

pub fn parse_non_neg_count(raw: str) -> res[NonNegCount, str] {
    return NonNegCount.parse(untrusted(raw))
}

pub linear struct DeliveryLease {
    token: str,
}

pub struct LogFrame {
    seq: i64,
    ts_ms: i64,
    op: str,
    tenant: str,
    queue: str,
    item_id: str,
    payload: str,
    meta: str,
    prev_hex: str,
    leaf_hex: str,
    end_pos: i64,
}

pub struct LogDecodeResult {
    ok: bool,
    frame: LogFrame,
}

pub struct BrokerStats {
    seq: i64,
    ready_jobs: i64,
    leased_jobs: i64,
    done_jobs: i64,
    dlq_jobs: i64,
    stream_events: i64,
    cron_jobs: i64,
    wal_frames: i64,
    merkle_root: str,
    torn_tail_repaired: bool,
}

pub struct VerifyResult {
    ok: bool,
    checked_frames: i64,
    merkle_root: str,
    err: str,
}

pub struct CmdResult {
    ok: bool,
    status: i64,
    body_json: str,
    err: str,
}

pub struct LeaseInfo {
    found: bool,
    job_id: str,
    queue: str,
    worker_id: str,
    attempt: i64,
    priority: i64,
    throttled: bool,
    paused: bool,
    payload: str,
}

pub struct EnqueueOutcome {
    broker: ConduitBroker,
    job_id: str,
    deduplicated: bool,
    err: str,
}

pub struct LeaseOutcome {
    broker: ConduitBroker,
    info: LeaseInfo,
}

pub struct DlqReplayBatchOutcome {
    broker: ConduitBroker,
    replayed: i64,
    err: str,
}

pub struct ConduitBroker {
    dir: str,
    wal_path: str,
    snap_path: str,
    base_seq: i64,
    base_root: str,
    seq: i64,
    last_leaf: str,
    leaves_nl: str,

    // Work queues: scoped_job_id -> serialized job record
    jobs: map[str, str],
    job_ids_nl: str,
    job_priorities: map[str, i64],
    job_deps: map[str, str],
    job_expires_at: map[str, i64],
    job_progress: map[str, str],
    queue_paused: map[str, bool],
    queue_paused_keys_nl: str,
    queue_schemas: map[str, str],
    queue_schema_keys_nl: str,
    stream_retention: map[str, i64],
    stream_retention_keys_nl: str,

    // Per-queue token-bucket rate limiting (max leases/sec, 0 = unlimited)
    queue_rate_limits: map[str, i64],
    queue_rate_keys_nl: str,
    queue_window_sec: map[str, i64],
    queue_window_count: map[str, i64],

    // Per-tenant max-ready job quotas (0 = unlimited)
    tenant_quotas: map[str, i64],
    tenant_quota_keys_nl: str,

    // Per-queue durable dead-letter alert routing (tenant::queue -> alert_stream)
    dlq_alert_streams: map[str, str],
    dlq_alert_keys_nl: str,

    // Idempotency keys: tenant::queue::idem_key -> job_id
    idem_index: map[str, str],
    idem_keys_nl: str,

    // Pub/Sub streams
    stream_offsets: map[str, i64],
    stream_names_nl: str,
    stream_events: map[str, str],
    group_offsets: map[str, i64],
    group_keys_nl: str,

    // Persistent Cron schedules
    cron_jobs: map[str, str],
    cron_names_nl: str,

    // Multi-node Raft-lite consensus & fencing state
    cluster: ClusterNode,

    // Counters for Prometheus /metrics
    enqueued_total: i64,
    acked_total: i64,
    nacked_total: i64,
    dlq_total: i64,
    published_total: i64,
    cron_fired_total: i64,
    throttled_total: i64,
    extended_total: i64,
    replayed_total: i64,
    expired_total: i64,
    cancelled_total: i64,
    quota_rejected_total: i64,
    dlq_alerts_total: i64,

    // Crash recovery state
    torn_tail: bool,
    wal_valid_len: i64,
    next_job_num: i64,
}

pub struct SweepOutcome {
    broker: ConduitBroker,
    expired: i64,
    err: str,
}

pub struct BatchEnqueueOutcome {
    broker: ConduitBroker,
    count: i64,
    job_ids_json: str,
    err: str,
}

pub struct PurgeOutcome {
    broker: ConduitBroker,
    purged: i64,
    err: str,
}
