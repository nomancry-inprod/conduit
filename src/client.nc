mod client

import types
import merkle
import crypto_at_rest
import engine

// Typed Embedded .nc Client SDK for Conduit.
//
// Provides ergonomic tenant-scoped queue, stream, cron, encryption-at-rest,
// and transactional Outbox Relay helpers (for pairing with Strata).

pub struct ConduitClient {
    tenant: str,
    broker: ConduitBroker,
}

pub struct ClientEnqueueResult {
    client: ConduitClient,
    job_id: str,
    deduplicated: bool,
    err: str,
}

pub struct ClientLeaseResult {
    client: ConduitClient,
    info: LeaseInfo,
}

pub struct OutboxRelayResult {
    client: ConduitClient,
    job_id: str,
    stream_offset: i64,
    deduplicated: bool,
    err: str,
}

pub fn client_open(dir: str, tenant: str) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let opened: res[ConduitBroker, str] = conduit_open(dir)
    match opened {
        Ok(b) => return Ok(ConduitClient { tenant: norm_tenant(tenant), broker: b }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_enqueue(
    c: ConduitClient,
    queue: str,
    payload: str,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str
) -> ClientEnqueueResult
    uses [FS.Read, FS.Write, Clock]
{
    let out: EnqueueOutcome = conduit_enqueue(c.broker, c.tenant, queue, payload, delay_ms, max_retries, idem_key)
    return ClientEnqueueResult {
        client: ConduitClient { tenant: c.tenant, broker: out.broker },
        job_id: out.job_id,
        deduplicated: out.deduplicated,
        err: out.err,
    }
}

pub fn client_enqueue_encrypted(
    c: ConduitClient,
    queue: str,
    payload: str,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str,
    key: secret[bytes[32]],
    salt_label: str
) -> ClientEnqueueResult
    uses [FS.Read, FS.Write, Clock]
{
    let out: EnqueueOutcome = conduit_enqueue_encrypted(c.broker, c.tenant, queue, payload, delay_ms, max_retries, idem_key, key, salt_label)
    return ClientEnqueueResult {
        client: ConduitClient { tenant: c.tenant, broker: out.broker },
        job_id: out.job_id,
        deduplicated: out.deduplicated,
        err: out.err,
    }
}

pub fn client_lease(
    c: ConduitClient,
    queue: str,
    worker_id: str,
    ttl_ms: i64
) -> ClientLeaseResult
    uses [FS.Read, FS.Write, Clock]
{
    let lo: LeaseOutcome = conduit_lease_open(c.broker, c.tenant, queue, worker_id, ttl_ms)
    return ClientLeaseResult {
        client: ConduitClient { tenant: c.tenant, broker: lo.broker },
        info: lo.info,
    }
}

pub fn client_begin_lease(c: ConduitClient, info: LeaseInfo) -> DeliveryLease {
    return conduit_lease_begin(c.tenant, info)
}

pub fn client_ack(c: ConduitClient, lease: DeliveryLease) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let ar: res[ConduitBroker, str] = conduit_ack(c.broker, lease)
    match ar {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_nack(c: ConduitClient, lease: DeliveryLease, reason: str, backoff_ms: i64) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let nr: res[ConduitBroker, str] = conduit_nack(c.broker, lease, reason, backoff_ms)
    match nr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_decrypt_job(c: ConduitClient, info: LeaseInfo, key: secret[bytes[32]]) -> res[str, str] {
    return conduit_decrypt_payload(info.payload, c.tenant, info.queue, info.job_id, key)
}

pub fn client_publish(c: ConduitClient, stream: str, payload: str) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let pr: res[ConduitBroker, str] = conduit_publish(c.broker, c.tenant, stream, payload)
    match pr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_read_stream(c: ConduitClient, stream: str, group: str, limit: i64) -> str {
    return conduit_stream_read_json(c.broker, c.tenant, stream, group, limit)
}

pub fn client_commit_stream(c: ConduitClient, stream: str, group: str, offset: i64) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let cr: res[ConduitBroker, str] = conduit_stream_commit(c.broker, c.tenant, stream, group, offset)
    match cr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

// Transactional Outbox Relay helper (designed to pair with Strata MVCC seq):
// Idempotently enqueues a worker job AND publishes to an audit stream using
// deterministic key `outbox::<entity_id>::<strata_seq>`.
pub fn client_outbox_relay(
    c: ConduitClient,
    queue: str,
    stream: str,
    entity_id: str,
    strata_seq: i64,
    payload: str
) -> OutboxRelayResult
    uses [FS.Read, FS.Write, Clock]
{
    let idem: str = str_concat(str_concat("outbox::", entity_id), str_concat("::", i64_to_str(strata_seq)))
    let enq: EnqueueOutcome = conduit_enqueue(c.broker, c.tenant, queue, payload, 0, 5, idem)
    if str_len(enq.err) > 0 {
        return OutboxRelayResult {
            client: ConduitClient { tenant: c.tenant, broker: enq.broker },
            job_id: "",
            stream_offset: 0,
            deduplicated: false,
            err: enq.err,
        }
    }
    if enq.deduplicated {
        let skey: str = scoped_stream_key(c.tenant, stream)
        let cur_off: i64 = enq.broker.stream_offsets.get(skey).unwrap_or(0)
        return OutboxRelayResult {
            client: ConduitClient { tenant: c.tenant, broker: enq.broker },
            job_id: enq.job_id,
            stream_offset: cur_off,
            deduplicated: true,
            err: "",
        }
    }
    let pr: res[ConduitBroker, str] = conduit_publish(enq.broker, c.tenant, stream, payload)
    match pr {
        Ok(nb) => {
            let skey: str = scoped_stream_key(c.tenant, stream)
            let off: i64 = nb.stream_offsets.get(skey).unwrap_or(0)
            return OutboxRelayResult {
                client: ConduitClient { tenant: c.tenant, broker: nb },
                job_id: enq.job_id,
                stream_offset: off,
                deduplicated: false,
                err: "",
            }
        }
        Err(e) => {
            return OutboxRelayResult {
                client: ConduitClient { tenant: c.tenant, broker: enq.broker },
                job_id: enq.job_id,
                stream_offset: 0,
                deduplicated: false,
                err: e,
            }
        }
    }
    return OutboxRelayResult { client: c, job_id: "", stream_offset: 0, deduplicated: false, err: "unreachable" }
}

pub fn client_enqueue_priority(
    c: ConduitClient,
    queue: str,
    payload: str,
    priority: i64,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str
) -> ClientEnqueueResult
    uses [FS.Read, FS.Write, Clock]
{
    let out: EnqueueOutcome = conduit_enqueue_priority(c.broker, c.tenant, queue, payload, priority, delay_ms, max_retries, idem_key)
    return ClientEnqueueResult {
        client: ConduitClient { tenant: c.tenant, broker: out.broker },
        job_id: out.job_id,
        deduplicated: out.deduplicated,
        err: out.err,
    }
}

pub fn client_extend_lease(
    c: ConduitClient,
    queue: str,
    job_id: str,
    worker_id: str,
    extra_ttl_ms: i64
) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let er: res[ConduitBroker, str] = conduit_extend_lease(c.broker, c.tenant, queue, job_id, worker_id, extra_ttl_ms)
    match er {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_set_rate_limit(c: ConduitClient, queue: str, per_sec: i64) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let rr: res[ConduitBroker, str] = conduit_set_rate_limit(c.broker, c.tenant, queue, per_sec)
    match rr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_enqueue_dag(
    c: ConduitClient,
    queue: str,
    payload: str,
    priority: i64,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str,
    deps_csv: str
) -> ClientEnqueueResult
    uses [FS.Read, FS.Write, Clock]
{
    let out: EnqueueOutcome = conduit_enqueue_dag(c.broker, c.tenant, queue, payload, priority, delay_ms, max_retries, idem_key, deps_csv)
    return ClientEnqueueResult {
        client: ConduitClient { tenant: c.tenant, broker: out.broker },
        job_id: out.job_id,
        deduplicated: out.deduplicated,
        err: out.err,
    }
}

pub fn client_dag_status(c: ConduitClient, queue: str, job_id: str) -> str {
    return conduit_dag_status_json(c.broker, c.tenant, queue, job_id)
}

pub fn client_pause_queue(c: ConduitClient, queue: str) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let pr: res[ConduitBroker, str] = conduit_pause_queue(c.broker, c.tenant, queue)
    match pr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_resume_queue(c: ConduitClient, queue: str) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let rr: res[ConduitBroker, str] = conduit_resume_queue(c.broker, c.tenant, queue)
    match rr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_set_schema(c: ConduitClient, queue: str, required_csv: str) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let sr: res[ConduitBroker, str] = conduit_set_schema(c.broker, c.tenant, queue, required_csv)
    match sr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_report_progress(
    c: ConduitClient,
    queue: str,
    job_id: str,
    worker_id: str,
    pct: i64,
    note: str
) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let pr: res[ConduitBroker, str] = conduit_report_progress(c.broker, c.tenant, queue, job_id, worker_id, pct, note)
    match pr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_job_inspect(c: ConduitClient, queue: str, job_id: str) -> str {
    return conduit_job_inspect_json(c.broker, c.tenant, queue, job_id)
}

pub fn client_set_tenant_quota(c: ConduitClient, max_ready: i64) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let qr: res[ConduitBroker, str] = conduit_set_tenant_quota(c.broker, c.tenant, max_ready)
    match qr {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_get_tenant_quota(c: ConduitClient) -> str {
    return conduit_tenant_quota_json(c.broker, c.tenant)
}

pub fn client_set_dlq_alert(c: ConduitClient, queue: str, alert_stream: str) -> res[ConduitClient, str]
    uses [FS.Read, FS.Write, Clock]
{
    let ar: res[ConduitBroker, str] = conduit_set_dlq_alert(c.broker, c.tenant, queue, alert_stream)
    match ar {
        Ok(nb) => return Ok(ConduitClient { tenant: c.tenant, broker: nb }),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn client_stream_lag(c: ConduitClient, stream: str, group: str) -> str {
    return conduit_stream_lag_json(c.broker, c.tenant, stream, group)
}

pub fn client_export_json(c: ConduitClient) -> str {
    return conduit_export_json(c.broker, c.tenant)
}
