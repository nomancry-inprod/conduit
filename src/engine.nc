mod engine

import types
import merkle
import log_codec
import crypto_at_rest
import cluster
import reflex_ctrl

// Conduit Core Broker Engine:
//   - Crash-safe append-only WAL (wal.conduit) + BLAKE2b-256 Merkle chain
//   - Atomic snapshot compaction (snapshot.conduit via fs_write_atomic)
//   - Work Queues: delayed jobs, idempotency keys, visibility lease reclaim,
//     exponential backoff retries, Dead-Letter Queue (DLQ) & replay
//   - Compile-time linear delivery guarantees via `linear struct DeliveryLease`
//   - Pub/Sub Streams with independent multi-consumer-group offsets
//   - Persistent Cron scheduler (`CRON ADD` / `CRON TICK`)
//   - Multi-tenant namespace isolation & Prometheus /metrics exposition
//
// Scoped strictly to FS.Read, FS.Write, Clock — ZERO network capabilities.

pub fn norm_tenant(tenant: str) -> str {
    let t: str = str_trim(tenant)
    if str_len(t) == 0 {
        return "default"
    }
    return t
}

pub fn scoped_job_key(tenant: str, queue: str, job_id: str) -> str {
    let t: str = norm_tenant(tenant)
    return str_concat(str_concat(t, "::"), str_concat(str_concat(queue, "::"), job_id))
}

pub fn scoped_idem_key(tenant: str, queue: str, idem_key: str) -> str {
    let t: str = norm_tenant(tenant)
    return str_concat(str_concat(t, "::"), str_concat(str_concat(queue, "::"), idem_key))
}

pub fn scoped_stream_key(tenant: str, stream: str) -> str {
    let t: str = norm_tenant(tenant)
    return str_concat(str_concat(t, "::"), stream)
}

pub fn scoped_stream_event_key(tenant: str, stream: str, offset: i64) -> str {
    return str_concat(str_concat(scoped_stream_key(tenant, stream), "::"), i64_to_str(offset))
}

pub fn scoped_group_key(tenant: str, stream: str, group: str) -> str {
    return str_concat(str_concat(scoped_stream_key(tenant, stream), "::"), group)
}

pub fn scoped_cron_key(tenant: str, name: str) -> str {
    let t: str = norm_tenant(tenant)
    return str_concat(str_concat(t, "::"), name)
}

pub fn clamp_priority(p: i64) -> i64 {
    if p < 0 { return 0 }
    if p > 9 { return 9 }
    return p
}

pub fn conduit_empty_broker(dir: str) -> ConduitBroker {
    let empty_jobs: map[str, str] = map[str, str]()
    let empty_pri: map[str, i64] = map[str, i64]()
    let empty_deps: map[str, str] = map[str, str]()
    let empty_exp: map[str, i64] = map[str, i64]()
    let empty_prog: map[str, str] = map[str, str]()
    let empty_paused: map[str, bool] = map[str, bool]()
    let empty_schemas: map[str, str] = map[str, str]()
    let empty_sret: map[str, i64] = map[str, i64]()
    let empty_rl: map[str, i64] = map[str, i64]()
    let empty_ws: map[str, i64] = map[str, i64]()
    let empty_wc: map[str, i64] = map[str, i64]()
    let empty_tq: map[str, i64] = map[str, i64]()
    let empty_da: map[str, str] = map[str, str]()
    let empty_idem: map[str, str] = map[str, str]()
    let empty_so: map[str, i64] = map[str, i64]()
    let empty_se: map[str, str] = map[str, str]()
    let empty_go: map[str, i64] = map[str, i64]()
    let empty_cron: map[str, str] = map[str, str]()
    return ConduitBroker {
        dir: dir,
        wal_path: str_concat(dir, "/wal.conduit"),
        snap_path: str_concat(dir, "/snapshot.conduit"),
        base_seq: 0,
        base_root: conduit_zero_hash(),
        seq: 0,
        last_leaf: conduit_zero_hash(),
        leaves_nl: "",
        jobs: empty_jobs,
        job_ids_nl: "",
        job_priorities: empty_pri,
        job_deps: empty_deps,
        job_expires_at: empty_exp,
        job_progress: empty_prog,
        queue_paused: empty_paused,
        queue_paused_keys_nl: "",
        queue_schemas: empty_schemas,
        queue_schema_keys_nl: "",
        stream_retention: empty_sret,
        stream_retention_keys_nl: "",
        queue_rate_limits: empty_rl,
        queue_rate_keys_nl: "",
        queue_window_sec: empty_ws,
        queue_window_count: empty_wc,
        tenant_quotas: empty_tq,
        tenant_quota_keys_nl: "",
        dlq_alert_streams: empty_da,
        dlq_alert_keys_nl: "", 
        idem_index: empty_idem,
        idem_keys_nl: "",
        stream_offsets: empty_so,
        stream_names_nl: "",
        stream_events: empty_se,
        group_offsets: empty_go,
        group_keys_nl: "",
        cron_jobs: empty_cron,
        cron_names_nl: "",
        cluster: cluster_init("node-1", ""),
        enqueued_total: 0,
        acked_total: 0,
        nacked_total: 0,
        dlq_total: 0,
        published_total: 0,
        cron_fired_total: 0,
        throttled_total: 0,
        extended_total: 0,
        replayed_total: 0,
        expired_total: 0,
        cancelled_total: 0,
        quota_rejected_total: 0,
        dlq_alerts_total: 0,
        torn_tail: false,
        wal_valid_len: 0,
        next_job_num: 1,
    }
}

pub fn conduit_with_cluster(b_in: ConduitBroker, node_id: str, peers_csv: str) -> ConduitBroker {
    let mut b: ConduitBroker = b_in
    b.cluster = cluster_init(node_id, peers_csv)
    return b
}

pub fn normalize_deps_csv(deps_csv: str, self_id: str) -> res[str, str] {
    let trimmed: str = str_trim(deps_csv)
    if str_len(trimmed) == 0 {
        return Ok("")
    }
    let mut out: str = ""
    let total: i64 = str_len(trimmed)
    let mut pos: i64 = 0
    while pos < total {
        let comma: i64 = find_char(trimmed, ",", pos)
        let mut end: i64 = total
        if comma >= 0 { end = comma }
        let dep: str = str_trim(str_slice(trimmed, pos, end))
        if str_len(dep) > 0 {
            if !is_safe_ident(dep) {
                return Err(str_concat("invalid dependency job_id: ", dep))
            }
            if str_eq(dep, self_id) {
                return Err("job cannot depend on itself")
            }
            if str_len(out) > 0 {
                out = str_concat(out, ",")
            }
            out = str_concat(out, dep)
        }
        if comma < 0 { return Ok(out) }
        pos = comma + 1
    }
    return Ok(out)
}

pub fn dag_deps_satisfied(b: ConduitBroker, tenant: str, queue: str, deps_csv: str) -> bool {
    let total: i64 = str_len(deps_csv)
    if total == 0 {
        return true
    }
    let t: str = norm_tenant(tenant)
    let mut pos: i64 = 0
    while pos < total {
        let comma: i64 = find_char(deps_csv, ",", pos)
        let mut end: i64 = total
        if comma >= 0 { end = comma }
        let dep: str = str_trim(str_slice(deps_csv, pos, end))
        if str_len(dep) > 0 {
            let pkey: str = scoped_job_key(t, queue, dep)
            let prec: opt[str] = b.jobs.get(pkey)
            match prec {
                None => return false,
                Some(r) => {
                    if !str_eq(job_field_state(r), "done") {
                        return false
                    }
                }
            }
        }
        if comma < 0 { return true }
        pos = comma + 1
    }
    return true
}

pub fn conduit_dag_status_json(b: ConduitBroker, tenant: str, queue: str, job_id: str) -> str {
    let t: str = norm_tenant(tenant)
    let jkey: str = scoped_job_key(t, queue, job_id)
    let rec_opt: opt[str] = b.jobs.get(jkey)
    match rec_opt {
        None => return "{\"ok\":false,\"error\":\"job not found\"}",
        Some(rec) => {
            let st: str = job_field_state(rec)
            let deps_csv: str = b.job_deps.get(jkey).unwrap_or("")
            let sat: bool = dag_deps_satisfied(b, t, queue, deps_csv)
            let mut deps_arr: str = "["
            let mut pend_arr: str = "["
            let mut fail_arr: str = "["
            let mut d_first: bool = true
            let mut p_first: bool = true
            let mut f_first: bool = true
            let total: i64 = str_len(deps_csv)
            let mut pos: i64 = 0
            while pos < total {
                let comma: i64 = find_char(deps_csv, ",", pos)
                let mut end: i64 = total
                if comma >= 0 { end = comma }
                let dep: str = str_trim(str_slice(deps_csv, pos, end))
                if str_len(dep) > 0 {
                    if !d_first { deps_arr = str_concat(deps_arr, ",") }
                    d_first = false
                    deps_arr = str_concat(deps_arr, json_quote(dep))
                    let pkey: str = scoped_job_key(t, queue, dep)
                    let prec: opt[str] = b.jobs.get(pkey)
                    match prec {
                        None => {
                            if !p_first { pend_arr = str_concat(pend_arr, ",") }
                            p_first = false
                            pend_arr = str_concat(pend_arr, json_quote(dep))
                        }
                        Some(pr) => {
                            let pst: str = job_field_state(pr)
                            if str_eq(pst, "dlq") {
                                if !f_first { fail_arr = str_concat(fail_arr, ",") }
                                f_first = false
                                fail_arr = str_concat(fail_arr, json_quote(dep))
                            } else {
                                if !str_eq(pst, "done") {
                                    if !p_first { pend_arr = str_concat(pend_arr, ",") }
                                    p_first = false
                                    pend_arr = str_concat(pend_arr, json_quote(dep))
                                }
                            }
                        }
                    }
                }
                if comma < 0 { pos = total } else { pos = comma + 1 }
            }
            deps_arr = str_concat(deps_arr, "]")
            pend_arr = str_concat(pend_arr, "]")
            fail_arr = str_concat(fail_arr, "]")
            let mut j: str = "{\"ok\":true,\"job_id\":"
            j = str_concat(j, json_quote(job_id))
            j = str_concat(j, ",\"state\":")
            j = str_concat(j, json_quote(st))
            j = str_concat(j, ",\"satisfied\":")
            j = str_concat(j, json_encode_bool(sat))
            j = str_concat(j, ",\"deps\":")
            j = str_concat(j, deps_arr)
            j = str_concat(j, ",\"pending_parents\":")
            j = str_concat(j, pend_arr)
            j = str_concat(j, ",\"failed_parents\":")
            j = str_concat(j, fail_arr)
            j = str_concat(j, "}")
            return j
        }
    }
    return "{\"ok\":false,\"error\":\"unreachable\"}"
}


pub fn validate_payload_schema(payload: str, required_csv: str) -> res[bool, str] {
    let req: str = str_trim(required_csv)
    if str_len(req) == 0 {
        return Ok(true)
    }
    let p: str = str_trim(payload)
    if !str_starts_with(p, "{") || !str_ends_with(p, "}") {
        return Err("schema validation failed: payload must be a JSON object")
    }
    let total: i64 = str_len(req)
    let mut pos: i64 = 0
    while pos < total {
        let comma: i64 = find_char(req, ",", pos)
        let mut end: i64 = total
        if comma >= 0 { end = comma }
        let fld: str = str_trim(str_slice(req, pos, end))
        if str_len(fld) > 0 {
            let needle: str = str_concat(str_concat("\"", fld), "\":")
            if !str_contains(p, needle) {
                return Err(str_concat("schema validation failed: missing required field ", fld))
            }
        }
        if comma < 0 { return Ok(true) }
        pos = comma + 1
    }
    return Ok(true)
}

pub fn pack_job(
    state: str,
    attempt: i64,
    max_retries: i64,
    available_at_ms: i64,
    lease_until_ms: i64,
    worker: str,
    reason: str,
    payload: str
) -> str {
    let mut s: str = state
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(attempt))
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(max_retries))
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(available_at_ms))
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(lease_until_ms))
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(str_len(worker)))
    s = str_concat(s, "|")
    s = str_concat(s, worker)
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(str_len(reason)))
    s = str_concat(s, "|")
    s = str_concat(s, reason)
    s = str_concat(s, "|")
    s = str_concat(s, payload)
    return s
}

pub fn job_field_state(rec: str) -> str { return field_at(rec, "|", 0) }
pub fn job_field_attempt(rec: str) -> i64 { return parse_i64(field_at(rec, "|", 1)) }
pub fn job_field_max_retries(rec: str) -> i64 { return parse_i64(field_at(rec, "|", 2)) }
pub fn job_field_available_at(rec: str) -> i64 { return parse_i64(field_at(rec, "|", 3)) }
pub fn job_field_lease_until(rec: str) -> i64 { return parse_i64(field_at(rec, "|", 4)) }

pub fn job_tail_after_n_pipes(rec: str, count: i64) -> i64 {
    let mut i: i64 = 0
    let mut pos: i64 = 0
    while i < count {
        let p: i64 = find_char(rec, "|", pos)
        if p < 0 { return -1 }
        pos = p + 1
        i = i + 1
    }
    return pos
}

pub fn job_field_worker(rec: str) -> str {
    let pos: i64 = job_tail_after_n_pipes(rec, 5)
    if pos < 0 { return "" }
    let p_wlen: i64 = find_char(rec, "|", pos)
    if p_wlen < 0 { return "" }
    let wlen: i64 = parse_i64(str_slice(rec, pos, p_wlen))
    return str_slice(rec, p_wlen + 1, p_wlen + 1 + wlen)
}

pub fn job_field_reason(rec: str) -> str {
    let pos: i64 = job_tail_after_n_pipes(rec, 5)
    if pos < 0 { return "" }
    let p_wlen: i64 = find_char(rec, "|", pos)
    if p_wlen < 0 { return "" }
    let wlen: i64 = parse_i64(str_slice(rec, pos, p_wlen))
    let r_pos: i64 = p_wlen + 1 + wlen + 1
    let p_rlen: i64 = find_char(rec, "|", r_pos)
    if p_rlen < 0 { return "" }
    let rlen: i64 = parse_i64(str_slice(rec, r_pos, p_rlen))
    return str_slice(rec, p_rlen + 1, p_rlen + 1 + rlen)
}

pub fn job_field_payload(rec: str) -> str {
    let pos: i64 = job_tail_after_n_pipes(rec, 5)
    if pos < 0 { return "" }
    let p_wlen: i64 = find_char(rec, "|", pos)
    if p_wlen < 0 { return "" }
    let wlen: i64 = parse_i64(str_slice(rec, pos, p_wlen))
    let r_pos: i64 = p_wlen + 1 + wlen + 1
    let p_rlen: i64 = find_char(rec, "|", r_pos)
    if p_rlen < 0 { return "" }
    let rlen: i64 = parse_i64(str_slice(rec, r_pos, p_rlen))
    let p_start: i64 = p_rlen + 1 + rlen + 1
    if p_start >= str_len(rec) { return "" }
    return str_slice(rec, p_start, str_len(rec))
}

pub fn pack_cron(queue: str, interval_ms: i64, next_run_ms: i64, payload: str) -> str {
    let mut s: str = i64_to_str(str_len(queue))
    s = str_concat(s, "|")
    s = str_concat(s, queue)
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(interval_ms))
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(next_run_ms))
    s = str_concat(s, "|")
    s = str_concat(s, payload)
    return s
}

pub fn cron_field_queue(rec: str) -> str {
    let p: i64 = find_char(rec, "|", 0)
    if p < 0 { return "" }
    let qlen: i64 = parse_i64(str_slice(rec, 0, p))
    return str_slice(rec, p + 1, p + 1 + qlen)
}

pub fn cron_field_interval(rec: str) -> i64 {
    let p: i64 = find_char(rec, "|", 0)
    if p < 0 { return 0 }
    let qlen: i64 = parse_i64(str_slice(rec, 0, p))
    let rest_start: i64 = p + 1 + qlen + 1
    let p2: i64 = find_char(rec, "|", rest_start)
    if p2 < 0 { return 0 }
    return parse_i64(str_slice(rec, rest_start, p2))
}

pub fn cron_field_next_run(rec: str) -> i64 {
    let p: i64 = find_char(rec, "|", 0)
    if p < 0 { return 0 }
    let qlen: i64 = parse_i64(str_slice(rec, 0, p))
    let rest_start: i64 = p + 1 + qlen + 1
    let p2: i64 = find_char(rec, "|", rest_start)
    if p2 < 0 { return 0 }
    let p3: i64 = find_char(rec, "|", p2 + 1)
    if p3 < 0 { return 0 }
    return parse_i64(str_slice(rec, p2 + 1, p3))
}

pub fn cron_field_payload(rec: str) -> str {
    let p: i64 = find_char(rec, "|", 0)
    if p < 0 { return "" }
    let qlen: i64 = parse_i64(str_slice(rec, 0, p))
    let rest_start: i64 = p + 1 + qlen + 1
    let p2: i64 = find_char(rec, "|", rest_start)
    if p2 < 0 { return "" }
    let p3: i64 = find_char(rec, "|", p2 + 1)
    if p3 < 0 { return "" }
    return str_slice(rec, p3 + 1, str_len(rec))
}

pub fn compute_backoff_ms(base_ms: i64, attempt: i64) -> i64 {
    let mut b: i64 = base_ms
    if b <= 0 {
        b = 100
    }
    let mut a: i64 = attempt - 1
    if a < 0 { a = 0 }
    return reflex_retry_delay_ms(a, b, 3600000, 1.0)
}

pub fn apply_frame_in_mem(b_in: ConduitBroker, f: LogFrame) -> ConduitBroker {
    let mut b: ConduitBroker = b_in

    if str_eq(f.op, "ENQ") {
        let avail: i64 = parse_i64(field_at(f.meta, "|", 0))
        let max_r: i64 = parse_i64(field_at(f.meta, "|", 1))
        let idem: str = field_at(f.meta, "|", 2)
        let pri_s: str = field_at(f.meta, "|", 3)
        let mut pri: i64 = 5
        if str_len(pri_s) > 0 {
            pri = clamp_priority(parse_i64(pri_s))
        }
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let rec: str = pack_job("ready", 0, max_r, avail, 0, "", "", f.payload)
        let mut jm: map[str, str] = b.jobs
        jm.set(jkey, rec)
        b.jobs = jm
        let mut pm: map[str, i64] = b.job_priorities
        pm.set(jkey, pri)
        b.job_priorities = pm
        let deps_s: str = field_at(f.meta, "|", 4)
        if str_len(deps_s) > 0 {
            let mut dm: map[str, str] = b.job_deps
            dm.set(jkey, deps_s)
            b.job_deps = dm
        }
        let exp_s: str = field_at(f.meta, "|", 5)
        if str_len(exp_s) > 0 {
            let exp_ms: i64 = parse_i64(exp_s)
            if exp_ms > 0 {
                let mut em: map[str, i64] = b.job_expires_at
                em.set(jkey, exp_ms)
                b.job_expires_at = em
            }
        }
        b.job_ids_nl = nl_add_unique(b.job_ids_nl, jkey)
        if str_len(idem) > 0 {
            let ikey: str = scoped_idem_key(f.tenant, f.queue, idem)
            let mut im: map[str, str] = b.idem_index
            im.set(ikey, f.item_id)
            b.idem_index = im
            b.idem_keys_nl = nl_add_unique(b.idem_keys_nl, ikey)
        }
        b.enqueued_total = b.enqueued_total + 1
        b.next_job_num = b.next_job_num + 1
    }

    if str_eq(f.op, "LEASE") {
        let worker: str = field_at(f.meta, "|", 0)
        let lease_until: i64 = parse_i64(field_at(f.meta, "|", 1))
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let prev_opt: opt[str] = b.jobs.get(jkey)
        match prev_opt {
            Some(prev) => {
                let att: i64 = job_field_attempt(prev) + 1
                let max_r: i64 = job_field_max_retries(prev)
                let avail: i64 = job_field_available_at(prev)
                let pay: str = job_field_payload(prev)
                let rec: str = pack_job("leased", att, max_r, avail, lease_until, worker, "", pay)
                let mut jm: map[str, str] = b.jobs
                jm.set(jkey, rec)
                b.jobs = jm
            }
            None => {}
        }
    }

    if str_eq(f.op, "ACK") {
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let prev_opt: opt[str] = b.jobs.get(jkey)
        match prev_opt {
            Some(prev) => {
                let att: i64 = job_field_attempt(prev)
                let max_r: i64 = job_field_max_retries(prev)
                let avail: i64 = job_field_available_at(prev)
                let worker: str = job_field_worker(prev)
                let pay: str = job_field_payload(prev)
                let rec: str = pack_job("done", att, max_r, avail, 0, worker, "", pay)
                let mut jm: map[str, str] = b.jobs
                jm.set(jkey, rec)
                b.jobs = jm
                b.acked_total = b.acked_total + 1
            }
            None => {}
        }
    }

    if str_eq(f.op, "NACK") {
        let next_state: str = field_at(f.meta, "|", 0)
        let next_avail: i64 = parse_i64(field_at(f.meta, "|", 1))
        let reason: str = field_at(f.meta, "|", 2)
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let prev_opt: opt[str] = b.jobs.get(jkey)
        match prev_opt {
            Some(prev) => {
                let att: i64 = job_field_attempt(prev)
                let max_r: i64 = job_field_max_retries(prev)
                let pay: str = job_field_payload(prev)
                let rec: str = pack_job(next_state, att, max_r, next_avail, 0, "", reason, pay)
                let mut jm: map[str, str] = b.jobs
                jm.set(jkey, rec)
                b.jobs = jm
                b.nacked_total = b.nacked_total + 1
                if str_eq(next_state, "dlq") {
                    b.dlq_total = b.dlq_total + 1
                }
            }
            None => {}
        }
    }

    if str_eq(f.op, "DLQ") {
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let prev_opt: opt[str] = b.jobs.get(jkey)
        match prev_opt {
            Some(prev) => {
                let att: i64 = job_field_attempt(prev)
                let max_r: i64 = job_field_max_retries(prev)
                let avail: i64 = job_field_available_at(prev)
                let pay: str = job_field_payload(prev)
                let rec: str = pack_job("dlq", att, max_r, avail, 0, "", f.meta, pay)
                let mut jm: map[str, str] = b.jobs
                jm.set(jkey, rec)
                b.jobs = jm
                b.dlq_total = b.dlq_total + 1
            }
            None => {}
        }
    }

    if str_eq(f.op, "EXTEND") {
        let worker: str = field_at(f.meta, "|", 0)
        let new_until: i64 = parse_i64(field_at(f.meta, "|", 1))
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let prev_opt: opt[str] = b.jobs.get(jkey)
        match prev_opt {
            Some(prev) => {
                let att: i64 = job_field_attempt(prev)
                let max_r: i64 = job_field_max_retries(prev)
                let avail: i64 = job_field_available_at(prev)
                let pay: str = job_field_payload(prev)
                let rec: str = pack_job("leased", att, max_r, avail, new_until, worker, "", pay)
                let mut jm: map[str, str] = b.jobs
                jm.set(jkey, rec)
                b.jobs = jm
                b.extended_total = b.extended_total + 1
            }
            None => {}
        }
    }

    if str_eq(f.op, "QLIMIT") {
        let qkey: str = scoped_stream_key(f.tenant, f.queue)
        let lim: i64 = parse_i64(f.meta)
        let mut rlm: map[str, i64] = b.queue_rate_limits
        rlm.set(qkey, lim)
        b.queue_rate_limits = rlm
        b.queue_rate_keys_nl = nl_add_unique(b.queue_rate_keys_nl, qkey)
    }

    if str_eq(f.op, "EXPIRE") {
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let prev_opt: opt[str] = b.jobs.get(jkey)
        match prev_opt {
            Some(prev) => {
                let att: i64 = job_field_attempt(prev)
                let max_r: i64 = job_field_max_retries(prev)
                let avail: i64 = job_field_available_at(prev)
                let pay: str = job_field_payload(prev)
                let rec: str = pack_job("expired", att, max_r, avail, 0, "", "ttl_expired", pay)
                let mut jm: map[str, str] = b.jobs
                jm.set(jkey, rec)
                b.jobs = jm
                b.expired_total = b.expired_total + 1
            }
            None => {}
        }
    }

    if str_eq(f.op, "QPAUSE") {
        let qkey: str = scoped_stream_key(f.tenant, f.queue)
        let is_p: bool = str_eq(f.meta, "1")
        let mut qpm: map[str, bool] = b.queue_paused
        qpm.set(qkey, is_p)
        b.queue_paused = qpm
        b.queue_paused_keys_nl = nl_add_unique(b.queue_paused_keys_nl, qkey)
    }

    if str_eq(f.op, "QSCHEMA") {
        let qkey: str = scoped_stream_key(f.tenant, f.queue)
        let mut qsm: map[str, str] = b.queue_schemas
        qsm.set(qkey, f.meta)
        b.queue_schemas = qsm
        b.queue_schema_keys_nl = nl_add_unique(b.queue_schema_keys_nl, qkey)
    }

    if str_eq(f.op, "SRET") {
        let skey: str = scoped_stream_key(f.tenant, f.queue)
        let keep: i64 = parse_i64(f.meta)
        let mut srm: map[str, i64] = b.stream_retention
        srm.set(skey, keep)
        b.stream_retention = srm
        b.stream_retention_keys_nl = nl_add_unique(b.stream_retention_keys_nl, skey)
    }

    if str_eq(f.op, "CANCEL") {
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let prev_opt: opt[str] = b.jobs.get(jkey)
        match prev_opt {
            Some(prev) => {
                let att: i64 = job_field_attempt(prev)
                let max_r: i64 = job_field_max_retries(prev)
                let avail: i64 = job_field_available_at(prev)
                let pay: str = job_field_payload(prev)
                let rec: str = pack_job("cancelled", att, max_r, avail, 0, "", f.meta, pay)
                let mut jm: map[str, str] = b.jobs
                jm.set(jkey, rec)
                b.jobs = jm
                b.cancelled_total = b.cancelled_total + 1
            }
            None => {}
        }
    }

    if str_eq(f.op, "PROG") {
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let pv: str = str_concat(str_concat(f.meta, "|"), f.payload)
        let mut pm: map[str, str] = b.job_progress
        pm.set(jkey, pv)
        b.job_progress = pm
    }

    if str_eq(f.op, "REPLAY") {
        let jkey: str = scoped_job_key(f.tenant, f.queue, f.item_id)
        let prev_opt: opt[str] = b.jobs.get(jkey)
        match prev_opt {
            Some(prev) => {
                let max_r: i64 = job_field_max_retries(prev)
                let pay: str = job_field_payload(prev)
                let rec: str = pack_job("ready", 0, max_r, f.ts_ms, 0, "", "", pay)
                let mut jm: map[str, str] = b.jobs
                jm.set(jkey, rec)
                b.jobs = jm
                b.replayed_total = b.replayed_total + 1
            }
            None => {}
        }
    }

    if str_eq(f.op, "PUB") {
        let skey: str = scoped_stream_key(f.tenant, f.queue)
        let cur: i64 = b.stream_offsets.get(skey).unwrap_or(0)
        let next_off: i64 = cur + 1
        let mut so: map[str, i64] = b.stream_offsets
        so.set(skey, next_off)
        b.stream_offsets = so
        b.stream_names_nl = nl_add_unique(b.stream_names_nl, skey)

        let ekey: str = scoped_stream_event_key(f.tenant, f.queue, next_off)
        let eval: str = str_concat(str_concat(i64_to_str(f.ts_ms), "|"), f.payload)
        let mut se: map[str, str] = b.stream_events
        se.set(ekey, eval)
        let keep: i64 = b.stream_retention.get(skey).unwrap_or(0)
        if keep > 0 && next_off > keep {
            let drop_off: i64 = next_off - keep
            let dkey: str = scoped_stream_event_key(f.tenant, f.queue, drop_off)
            se.remove(dkey)
        }
        b.stream_events = se
        b.published_total = b.published_total + 1
    }

    if str_eq(f.op, "SUB_ACK") {
        let gkey: str = scoped_group_key(f.tenant, f.queue, f.item_id)
        let off: i64 = parse_i64(f.meta)
        let mut go: map[str, i64] = b.group_offsets
        go.set(gkey, off)
        b.group_offsets = go
        b.group_keys_nl = nl_add_unique(b.group_keys_nl, gkey)
    }

    if str_eq(f.op, "CRON_ADD") {
        let interval_ms: i64 = parse_i64(field_at(f.meta, "|", 0))
        let next_run_ms: i64 = parse_i64(field_at(f.meta, "|", 1))
        let ckey: str = scoped_cron_key(f.tenant, f.item_id)
        let crec: str = pack_cron(f.queue, interval_ms, next_run_ms, f.payload)
        let mut cm: map[str, str] = b.cron_jobs
        cm.set(ckey, crec)
        b.cron_jobs = cm
        b.cron_names_nl = nl_add_unique(b.cron_names_nl, ckey)
    }

    if str_eq(f.op, "CRON_ADV") {
        let ckey: str = scoped_cron_key(f.tenant, f.item_id)
        let new_next: i64 = parse_i64(f.meta)
        let prev_opt: opt[str] = b.cron_jobs.get(ckey)
        match prev_opt {
            Some(prev) => {
                let q: str = cron_field_queue(prev)
                let iv: i64 = cron_field_interval(prev)
                let pay: str = cron_field_payload(prev)
                let mut cm: map[str, str] = b.cron_jobs
                cm.set(ckey, pack_cron(q, iv, new_next, pay))
                b.cron_jobs = cm
                b.cron_fired_total = b.cron_fired_total + 1
            }
            None => {}
        }
    }

    if str_eq(f.op, "TQUOTA") {
        let t: str = norm_tenant(f.tenant)
        let lim: i64 = parse_i64(f.meta)
        let mut tqm: map[str, i64] = b.tenant_quotas
        tqm.set(t, lim)
        b.tenant_quotas = tqm
        b.tenant_quota_keys_nl = nl_add_unique(b.tenant_quota_keys_nl, t)
    }

    if str_eq(f.op, "ALRT") {
        let qkey: str = scoped_stream_key(f.tenant, f.queue)
        let mut dam: map[str, str] = b.dlq_alert_streams
        dam.set(qkey, f.meta)
        b.dlq_alert_streams = dam
        b.dlq_alert_keys_nl = nl_add_unique(b.dlq_alert_keys_nl, qkey)
    }

    b.seq = f.seq
    b.last_leaf = f.leaf_hex
    b.leaves_nl = nl_append(b.leaves_nl, f.leaf_hex)
    return b
}

pub fn load_snapshot_buf(b_in: ConduitBroker, buf: str) -> res[ConduitBroker, str] {
    let mut b: ConduitBroker = b_in
    let total: i64 = str_len(buf)
    if total == 0 {
        return Ok(b)
    }
    let first_nl: i64 = find_char(buf, "\n", 0)
    if first_nl < 0 {
        return Err("corrupt snapshot header")
    }
    let hdr: str = str_slice(buf, 0, first_nl)
    if !str_eq(field_at(hdr, "|", 0), "CND1SNAP") {
        return Err("invalid snapshot magic")
    }
    let snap_seq: i64 = parse_i64(field_at(hdr, "|", 1))
    let snap_root: str = field_at(hdr, "|", 2)
    let snap_next: i64 = parse_i64(field_at(hdr, "|", 3))
    b.base_seq = snap_seq
    b.base_root = snap_root
    b.seq = snap_seq
    b.last_leaf = snap_root
    if snap_next > b.next_job_num {
        b.next_job_num = snap_next
    }

    let mut pos: i64 = first_nl + 1
    while pos < total {
        let p_kind: i64 = find_char(buf, "|", pos)
        if p_kind < 0 { return Err("corrupt snapshot entry kind") }
        let kind: str = str_slice(buf, pos, p_kind)

        let p_klen: i64 = find_char(buf, "|", p_kind + 1)
        if p_klen < 0 { return Err("corrupt snapshot key len") }
        let klen: i64 = parse_i64(str_slice(buf, p_kind + 1, p_klen))
        let k_start: i64 = p_klen + 1
        let k_end: i64 = k_start + klen
        if klen < 0 || k_end >= total { return Err("corrupt snapshot key slice") }
        let key: str = str_slice(buf, k_start, k_end)

        let p_vlen: i64 = find_char(buf, "|", k_end + 1)
        if p_vlen < 0 { return Err("corrupt snapshot val len") }
        let vlen: i64 = parse_i64(str_slice(buf, k_end + 1, p_vlen))
        let v_start: i64 = p_vlen + 1
        let v_end: i64 = v_start + vlen
        if vlen < 0 || v_end > total { return Err("corrupt snapshot val slice") }
        let val: str = str_slice(buf, v_start, v_end)

        let p_nl: i64 = find_char(buf, "\n", v_end)
        if p_nl < 0 { return Err("corrupt snapshot newline") }

        if str_eq(kind, "JOB") {
            let mut jm: map[str, str] = b.jobs
            jm.set(key, val)
            b.jobs = jm
            b.job_ids_nl = nl_add_unique(b.job_ids_nl, key)
        }
        if str_eq(kind, "IDEM") {
            let mut im: map[str, str] = b.idem_index
            im.set(key, val)
            b.idem_index = im
            b.idem_keys_nl = nl_add_unique(b.idem_keys_nl, key)
        }
        if str_eq(kind, "SOFF") {
            let mut so: map[str, i64] = b.stream_offsets
            so.set(key, parse_i64(val))
            b.stream_offsets = so
            b.stream_names_nl = nl_add_unique(b.stream_names_nl, key)
        }
        if str_eq(kind, "SEVT") {
            let mut se: map[str, str] = b.stream_events
            se.set(key, val)
            b.stream_events = se
        }
        if str_eq(kind, "GOFF") {
            let mut go: map[str, i64] = b.group_offsets
            go.set(key, parse_i64(val))
            b.group_offsets = go
            b.group_keys_nl = nl_add_unique(b.group_keys_nl, key)
        }
        if str_eq(kind, "CRON") {
            let mut cm: map[str, str] = b.cron_jobs
            cm.set(key, val)
            b.cron_jobs = cm
            b.cron_names_nl = nl_add_unique(b.cron_names_nl, key)
        }
        if str_eq(kind, "JPRI") {
            let mut pm: map[str, i64] = b.job_priorities
            pm.set(key, clamp_priority(parse_i64(val)))
            b.job_priorities = pm
        }
        if str_eq(kind, "QLIM") {
            let mut rlm: map[str, i64] = b.queue_rate_limits
            rlm.set(key, parse_i64(val))
            b.queue_rate_limits = rlm
            b.queue_rate_keys_nl = nl_add_unique(b.queue_rate_keys_nl, key)
        }
        if str_eq(kind, "JDEP") {
            let mut dm: map[str, str] = b.job_deps
            dm.set(key, val)
            b.job_deps = dm
        }
        if str_eq(kind, "JEXP") {
            let mut em: map[str, i64] = b.job_expires_at
            em.set(key, parse_i64(val))
            b.job_expires_at = em
        }
        if str_eq(kind, "QPAU") {
            let mut qpm: map[str, bool] = b.queue_paused
            qpm.set(key, str_eq(val, "1"))
            b.queue_paused = qpm
            b.queue_paused_keys_nl = nl_add_unique(b.queue_paused_keys_nl, key)
        }
        if str_eq(kind, "QSCH") {
            let mut qsm: map[str, str] = b.queue_schemas
            qsm.set(key, val)
            b.queue_schemas = qsm
            b.queue_schema_keys_nl = nl_add_unique(b.queue_schema_keys_nl, key)
        }
        if str_eq(kind, "SRET") {
            let mut srm: map[str, i64] = b.stream_retention
            srm.set(key, parse_i64(val))
            b.stream_retention = srm
            b.stream_retention_keys_nl = nl_add_unique(b.stream_retention_keys_nl, key)
        }
        if str_eq(kind, "JPRO") {
            let mut pm: map[str, str] = b.job_progress
            pm.set(key, val)
            b.job_progress = pm
        }
        if str_eq(kind, "TQUO") {
            let mut tqm: map[str, i64] = b.tenant_quotas
            tqm.set(key, parse_i64(val))
            b.tenant_quotas = tqm
            b.tenant_quota_keys_nl = nl_add_unique(b.tenant_quota_keys_nl, key)
        }
        if str_eq(kind, "ALRT") {
            let mut dam: map[str, str] = b.dlq_alert_streams
            dam.set(key, val)
            b.dlq_alert_streams = dam
            b.dlq_alert_keys_nl = nl_add_unique(b.dlq_alert_keys_nl, key)
        }
        pos = p_nl + 1
    }
    return Ok(b)
}

// Compaction replaces the snapshot and then empties the WAL. A crash between the two
// leaves a WAL whose frames the snapshot already holds. Returns the byte length of those
// frames (0 when there are none), after checking that they hash to the snapshot's root.
pub fn wal_len_covered_by_snapshot(wbuf: str, snap_seq: i64, snap_root: str) -> res[i64, str] {
    let wlen: i64 = str_len(wbuf)
    let mut pos: i64 = 0
    let mut leaves: str = ""
    let mut last_seq: i64 = 0
    let mut last_leaf: str = ""
    let mut scanning: bool = true
    while pos < wlen && scanning {
        let dec: LogDecodeResult = log_decode_frame(wbuf, pos)
        if !dec.ok || dec.frame.seq > snap_seq {
            scanning = false
        } else {
            let f: LogFrame = dec.frame
            if last_seq > 0 && (f.seq != last_seq + 1 || !ct_eq(f.prev_hex, last_leaf)) {
                return Err("WAL integrity error: broken chain in compacted frames")
            }
            leaves = nl_append(leaves, f.leaf_hex)
            last_seq = f.seq
            last_leaf = f.leaf_hex
            pos = f.end_pos
        }
    }
    if pos == 0 {
        return Ok(0)
    }
    if last_seq != snap_seq || !ct_eq(conduit_merkle_root(leaves), snap_root) {
        return Err("WAL integrity error: compacted frames do not match snapshot root")
    }
    return Ok(pos)
}

pub fn conduit_open(dir: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if str_len(dir) == 0 || str_contains(dir, "..") {
        return Err("invalid broker directory")
    }
    if !fs_exists(dir) {
        let mk: res[i64, str] = fs_mkdir(dir)
        match mk {
            Ok(_) => {}
            Err(e) => return Err(str_concat("mkdir failed: ", e)),
        }
    }
    let mut b: ConduitBroker = conduit_empty_broker(dir)

    if fs_exists(b.snap_path) {
        let sraw: res[str, str] = fs_read(b.snap_path)
        match sraw {
            Ok(sbuf) => {
                let loaded: res[ConduitBroker, str] = load_snapshot_buf(b, sbuf)
                match loaded {
                    Ok(nb) => { b = nb }
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(str_concat("snapshot read failed: ", e)),
        }
    }

    if fs_exists(b.wal_path) {
        let wraw: res[str, str] = fs_read(b.wal_path)
        match wraw {
            Ok(wbuf) => {
                let wlen: i64 = str_len(wbuf)
                let mut pos: i64 = 0
                let mut stop: bool = false
                let covered: res[i64, str] = wal_len_covered_by_snapshot(wbuf, b.base_seq, b.base_root)
                match covered {
                    Err(e) => return Err(e),
                    Ok(clen) => { pos = clen }
                }
                let covered_len: i64 = pos
                while pos < wlen && !stop {
                    let dec: LogDecodeResult = log_decode_frame(wbuf, pos)
                    if !dec.ok {
                        let next_nl: i64 = find_char(wbuf, "\n", pos)
                        if next_nl >= 0 && next_nl + 1 < wlen {
                            return Err("WAL integrity error: tampered mid-log frame")
                        }
                        b.torn_tail = true
                        b.wal_valid_len = pos
                        stop = true
                    } else {
                        let f: LogFrame = dec.frame
                        if f.seq != b.seq + 1 {
                            return Err("WAL integrity error: non-monotonic sequence")
                        }
                        if !ct_eq(f.prev_hex, b.last_leaf) {
                            return Err("WAL integrity error: broken BLAKE2b hash chain")
                        }
                        b = apply_frame_in_mem(b, f)
                        pos = f.end_pos
                        b.wal_valid_len = pos
                    }
                }
                if covered_len > 0 {
                    let rest: str = str_slice(wbuf, covered_len, wlen)
                    let ww: res[i64, str] = fs_write_atomic(b.wal_path, rest)
                    match ww {
                        Err(e) => return Err(str_concat("failed to finish interrupted compaction: ", e)),
                        Ok(_) => {}
                    }
                    b.wal_valid_len = pos - covered_len
                }
            }
            Err(e) => return Err(str_concat("WAL read failed: ", e)),
        }
    }

    return Ok(b)
}

pub fn repair_torn_tail_if_needed(b_in: ConduitBroker) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write]
{
    let mut b: ConduitBroker = b_in
    if !b.torn_tail {
        return Ok(b)
    }
    let wraw: res[str, str] = fs_read(b.wal_path)
    match wraw {
        Ok(wbuf) => {
            let clean: str = str_slice(wbuf, 0, b.wal_valid_len)
            let wr: res[i64, str] = fs_write_atomic(b.wal_path, clean)
            match wr {
                Ok(_) => {
                    b.torn_tail = false
                    return Ok(b)
                }
                Err(e) => return Err(str_concat("failed to repair torn WAL tail: ", e)),
            }
        }
        Err(e) => return Err(e),
    }
    return Ok(b)
}

pub fn append_op(
    b_in: ConduitBroker,
    op: str,
    tenant: str,
    queue: str,
    item_id: str,
    payload: str,
    meta: str
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    let repaired: res[ConduitBroker, str] = repair_torn_tail_if_needed(b_in)
    match repaired {
        Err(e) => return Err(e),
        Ok(b0) => {
            let mut b: ConduitBroker = b0
            let next_seq: i64 = b.seq + 1
            let now_ms: i64 = clock_now_ms()
            let t: str = norm_tenant(tenant)
            let encoded: str = log_encode_frame(next_seq, now_ms, op, t, queue, item_id, payload, meta, b.last_leaf)
            let ap: res[i64, str] = fs_append(b.wal_path, encoded)
            match ap {
                Err(e) => return Err(str_concat("WAL append failed: ", e)),
                Ok(_) => {
                    let dec: LogDecodeResult = log_decode_frame(encoded, 0)
                    if !dec.ok {
                        return Err("internal error: failed to decode encoded WAL frame")
                    }
                    b = apply_frame_in_mem(b, dec.frame)
                    b.wal_valid_len = b.wal_valid_len + str_len(encoded)
                    return Ok(b)
                }
            }
        }
    }
    return Err("unreachable")
}

pub fn conduit_enqueue_full(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    payload: str,
    priority: i64,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str,
    deps_csv: str,
    expires_in_ms: i64
) -> EnqueueOutcome
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) {
        return EnqueueOutcome { broker: b_in, job_id: "", deduplicated: false, err: "invalid queue name" }
    }
    let t: str = norm_tenant(tenant)
    let qkey: str = scoped_stream_key(t, queue)
    let req_schema: str = b_in.queue_schemas.get(qkey).unwrap_or("")
    if str_len(req_schema) > 0 {
        let sv: res[bool, str] = validate_payload_schema(payload, req_schema)
        match sv {
            Err(se) => return EnqueueOutcome { broker: b_in, job_id: "", deduplicated: false, err: se },
            Ok(_) => {}
        }
    }
    if str_len(idem_key) > 0 {
        let ikey: str = scoped_idem_key(t, queue, idem_key)
        let existing: opt[str] = b_in.idem_index.get(ikey)
        match existing {
            Some(eid) => {
                return EnqueueOutcome { broker: b_in, job_id: eid, deduplicated: true, err: "" }
            }
            None => {}
        }
    }
    let max_ready: i64 = b_in.tenant_quotas.get(t).unwrap_or(0)
    if max_ready > 0 {
        let cur_ready: i64 = conduit_tenant_ready_count(b_in, t)
        if cur_ready >= max_ready {
            let mut bq: ConduitBroker = b_in
            bq.quota_rejected_total = bq.quota_rejected_total + 1
            return EnqueueOutcome { broker: bq, job_id: "", deduplicated: false, err: "tenant quota exceeded" }
        }
    }
    let jid: str = str_concat("job_", i64_to_str(b_in.next_job_num))
    let norm_d: res[str, str] = normalize_deps_csv(deps_csv, jid)
    let mut clean_deps: str = ""
    match norm_d {
        Err(de) => return EnqueueOutcome { broker: b_in, job_id: "", deduplicated: false, err: de },
        Ok(cd) => { clean_deps = cd }
    }
    let mut retries: i64 = max_retries
    if retries <= 0 {
        retries = 3
    }
    let mut dms: i64 = delay_ms
    if dms < 0 {
        dms = 0
    }
    let pri: i64 = clamp_priority(priority)
    let now_ms: i64 = clock_now_ms()
    let avail_at: i64 = now_ms + dms
    let mut meta: str = i64_to_str(avail_at)
    meta = str_concat(meta, "|")
    meta = str_concat(meta, i64_to_str(retries))
    meta = str_concat(meta, "|")
    meta = str_concat(meta, idem_key)
    meta = str_concat(meta, "|")
    meta = str_concat(meta, i64_to_str(pri))
    if str_len(clean_deps) > 0 || expires_in_ms > 0 {
        meta = str_concat(meta, "|")
        meta = str_concat(meta, clean_deps)
        if expires_in_ms > 0 {
            meta = str_concat(meta, "|")
            meta = str_concat(meta, i64_to_str(now_ms + expires_in_ms))
        }
    }

    let ap: res[ConduitBroker, str] = append_op(b_in, "ENQ", t, queue, jid, payload, meta)
    match ap {
        Ok(nb) => return EnqueueOutcome { broker: nb, job_id: jid, deduplicated: false, err: "" },
        Err(e) => return EnqueueOutcome { broker: b_in, job_id: "", deduplicated: false, err: e },
    }
    return EnqueueOutcome { broker: b_in, job_id: "", deduplicated: false, err: "unreachable" }
}

pub fn conduit_enqueue_dag(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    payload: str,
    priority: i64,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str,
    deps_csv: str
) -> EnqueueOutcome
    uses [FS.Read, FS.Write, Clock]
{
    return conduit_enqueue_full(b_in, tenant, queue, payload, priority, delay_ms, max_retries, idem_key, deps_csv, 0)
}

pub fn conduit_enqueue_priority(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    payload: str,
    priority: i64,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str
) -> EnqueueOutcome
    uses [FS.Read, FS.Write, Clock]
{
    return conduit_enqueue_dag(b_in, tenant, queue, payload, priority, delay_ms, max_retries, idem_key, "")
}

pub fn conduit_enqueue(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    payload: str,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str
) -> EnqueueOutcome
    uses [FS.Read, FS.Write, Clock]
{
    return conduit_enqueue_priority(b_in, tenant, queue, payload, 5, delay_ms, max_retries, idem_key)
}

pub fn empty_lease_info() -> LeaseInfo {
    return LeaseInfo { found: false, job_id: "", queue: "", worker_id: "", attempt: 0, priority: 5, throttled: false, paused: false, payload: "" }
}

pub fn throttled_lease_info(queue: str) -> LeaseInfo {
    return LeaseInfo { found: false, job_id: "", queue: queue, worker_id: "", attempt: 0, priority: 5, throttled: true, paused: false, payload: "" }
}

pub fn paused_lease_info(queue: str) -> LeaseInfo {
    return LeaseInfo { found: false, job_id: "", queue: queue, worker_id: "", attempt: 0, priority: 5, throttled: false, paused: true, payload: "" }
}

pub fn conduit_lease_open(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    worker_id: str,
    lease_ms: i64
) -> LeaseOutcome
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) || !is_safe_ident(worker_id) {
        return LeaseOutcome { broker: b_in, info: empty_lease_info() }
    }
    let mut b: ConduitBroker = b_in
    let t: str = norm_tenant(tenant)
    let qkey: str = scoped_stream_key(t, queue)
    let now_ms: i64 = clock_now_ms()
    let cur_sec: i64 = now_ms / 1000

    // Queue pause gate
    if b.queue_paused.get(qkey).unwrap_or(false) {
        return LeaseOutcome { broker: b, info: paused_lease_info(queue) }
    }

    // Per-queue token-bucket rate limit enforcement
    let rlim: i64 = b.queue_rate_limits.get(qkey).unwrap_or(0)
    if rlim > 0 {
        let wsec: i64 = b.queue_window_sec.get(qkey).unwrap_or(-1)
        let mut wcnt: i64 = b.queue_window_count.get(qkey).unwrap_or(0)
        if wsec != cur_sec {
            wcnt = 0
        }
        if wcnt >= rlim {
            b.throttled_total = b.throttled_total + 1
            return LeaseOutcome { broker: b, info: throttled_lease_info(queue) }
        }
    }

    let prefix: str = str_concat(str_concat(t, "::"), str_concat(queue, "::"))
    let plen: i64 = str_len(prefix)
    let mut ttl: i64 = lease_ms
    if ttl <= 0 {
        ttl = 30000
    }

    // Select highest-priority eligible job (FIFO tie-break by earliest index)
    let n: i64 = nl_count(b.job_ids_nl)
    let mut i: i64 = 0
    let mut best_jkey: str = ""
    let mut best_rec: str = ""
    let mut best_pri: i64 = -1
    while i < n {
        let jkey: str = nl_at(b.job_ids_nl, i)
        if str_starts_with(jkey, prefix) {
            let rec_opt: opt[str] = b.jobs.get(jkey)
            match rec_opt {
                Some(rec) => {
                    let st: str = job_field_state(rec)
                    let avail: i64 = job_field_available_at(rec)
                    let luntil: i64 = job_field_lease_until(rec)
                    let deps_csv: str = b.job_deps.get(jkey).unwrap_or("")
                    let deps_ok: bool = dag_deps_satisfied(b, t, queue, deps_csv)
                    let exp_at: i64 = b.job_expires_at.get(jkey).unwrap_or(0)
                    let not_expired: bool = exp_at <= 0 || exp_at > now_ms
                    let is_ready: bool = str_eq(st, "ready") && avail <= now_ms && deps_ok && not_expired
                    let is_expired_lease: bool = str_eq(st, "leased") && luntil > 0 && luntil <= now_ms
                    let exhausted: bool = is_expired_lease && job_field_attempt(rec) >= job_field_max_retries(rec)
                    if exhausted {
                        // The worker died on its last allowed attempt, so nobody will nack this job.
                        let dead_jid: str = str_slice(jkey, plen, str_len(jkey))
                        let dr: res[ConduitBroker, str] = append_op(b, "DLQ", t, queue, dead_jid, "", "lease_expired")
                        match dr {
                            Ok(nb) => { b = conduit_emit_dlq_alert(nb, t, queue, dead_jid, "lease_expired") }
                            Err(_) => return LeaseOutcome { broker: b, info: empty_lease_info() },
                        }
                    }
                    if (is_ready || is_expired_lease) && !exhausted {
                        let pri: i64 = b.job_priorities.get(jkey).unwrap_or(5)
                        if pri > best_pri {
                            best_pri = pri
                            best_jkey = jkey
                            best_rec = rec
                        }
                    }
                }
                None => {}
            }
        }
        i = i + 1
    }

    if str_len(best_jkey) == 0 {
        return LeaseOutcome { broker: b, info: empty_lease_info() }
    }

    let jid: str = str_slice(best_jkey, plen, str_len(best_jkey))
    let lease_until: i64 = now_ms + ttl
    let meta: str = str_concat(str_concat(worker_id, "|"), i64_to_str(lease_until))
    let ap: res[ConduitBroker, str] = append_op(b, "LEASE", t, queue, jid, "", meta)
    match ap {
        Ok(nb0) => {
            let mut nb: ConduitBroker = nb0
            if rlim > 0 {
                let prev_sec: i64 = nb.queue_window_sec.get(qkey).unwrap_or(-1)
                let mut prev_cnt: i64 = nb.queue_window_count.get(qkey).unwrap_or(0)
                if prev_sec != cur_sec {
                    prev_cnt = 0
                }
                let mut ws: map[str, i64] = nb.queue_window_sec
                ws.set(qkey, cur_sec)
                nb.queue_window_sec = ws
                let mut wc: map[str, i64] = nb.queue_window_count
                wc.set(qkey, prev_cnt + 1)
                nb.queue_window_count = wc
            }
            let att: i64 = job_field_attempt(best_rec) + 1
            let pay: str = job_field_payload(best_rec)
            return LeaseOutcome {
                broker: nb,
                info: LeaseInfo {
                    found: true,
                    job_id: jid,
                    queue: queue,
                    worker_id: worker_id,
                    attempt: att,
                    priority: best_pri,
                    throttled: false,
                    paused: false,
                    payload: pay,
                },
            }
        }
        Err(_) => {
            return LeaseOutcome { broker: b, info: empty_lease_info() }
        }
    }
    return LeaseOutcome { broker: b, info: empty_lease_info() }
}

pub fn conduit_extend_lease(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    job_id: str,
    worker_id: str,
    extra_ttl_ms: i64
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) || !is_safe_ident(worker_id) {
        return Err("invalid queue or worker id")
    }
    let t: str = norm_tenant(tenant)
    let jkey: str = scoped_job_key(t, queue, job_id)
    let rec_opt: opt[str] = b_in.jobs.get(jkey)
    match rec_opt {
        None => return Err("job not found"),
        Some(rec) => {
            if !str_eq(job_field_state(rec), "leased") {
                return Err("job is not currently leased")
            }
            let owner: str = job_field_worker(rec)
            if !ct_eq(owner, worker_id) {
                return Err("lease owned by a different worker")
            }
            let mut ttl: i64 = extra_ttl_ms
            if ttl <= 0 { ttl = 30000 }
            let new_until: i64 = clock_now_ms() + ttl
            let meta: str = str_concat(str_concat(worker_id, "|"), i64_to_str(new_until))
            return append_op(b_in, "EXTEND", t, queue, job_id, "", meta)
        }
    }
    return Err("unreachable")
}

pub fn conduit_set_rate_limit(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    per_sec: i64
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) {
        return Err("invalid queue name")
    }
    if per_sec < 0 {
        return Err("rate limit must be >= 0")
    }
    return append_op(b_in, "QLIMIT", norm_tenant(tenant), queue, "", "", i64_to_str(per_sec))
}

pub fn conduit_pause_queue(b_in: ConduitBroker, tenant: str, queue: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) { return Err("invalid queue name") }
    return append_op(b_in, "QPAUSE", norm_tenant(tenant), queue, "", "", "1")
}

pub fn conduit_resume_queue(b_in: ConduitBroker, tenant: str, queue: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) { return Err("invalid queue name") }
    return append_op(b_in, "QPAUSE", norm_tenant(tenant), queue, "", "", "0")
}

pub fn conduit_set_schema(b_in: ConduitBroker, tenant: str, queue: str, required_csv: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) { return Err("invalid queue name") }
    return append_op(b_in, "QSCHEMA", norm_tenant(tenant), queue, "", "", str_trim(required_csv))
}

pub fn conduit_set_stream_retention(b_in: ConduitBroker, tenant: str, stream: str, max_events: i64) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(stream) { return Err("invalid stream name") }
    if max_events < 0 { return Err("max_events must be >= 0") }
    return append_op(b_in, "SRET", norm_tenant(tenant), stream, "", "", i64_to_str(max_events))
}

pub fn conduit_sweep_expired(b_in: ConduitBroker, tenant: str) -> SweepOutcome
    uses [FS.Read, FS.Write, Clock]
{
    let mut b: ConduitBroker = b_in
    let t: str = norm_tenant(tenant)
    let tpref: str = str_concat(t, "::")
    let tplen: i64 = str_len(tpref)
    let now_ms: i64 = clock_now_ms()
    let n: i64 = nl_count(b.job_ids_nl)
    let mut count: i64 = 0
    let mut i: i64 = 0
    while i < n {
        let jkey: str = nl_at(b.job_ids_nl, i)
        if str_starts_with(jkey, tpref) {
            let exp_at: i64 = b.job_expires_at.get(jkey).unwrap_or(0)
            if exp_at > 0 && exp_at <= now_ms {
                let rec_opt: opt[str] = b.jobs.get(jkey)
                match rec_opt {
                    Some(rec) => {
                        if str_eq(job_field_state(rec), "ready") {
                            let rest: str = str_slice(jkey, tplen, str_len(jkey))
                            let sep: i64 = find_char(rest, ":", 0)
                            if sep > 0 && sep + 2 < str_len(rest) {
                                let q: str = str_slice(rest, 0, sep)
                                let jid: str = str_slice(rest, sep + 2, str_len(rest))
                                let er: res[ConduitBroker, str] = append_op(b, "EXPIRE", t, q, jid, "", "")
                                match er {
                                    Ok(nb) => {
                                        b = nb
                                        count = count + 1
                                    }
                                    Err(err_s) => return SweepOutcome { broker: b, expired: count, err: err_s },
                                }
                            }
                        }
                    }
                    None => {}
                }
            }
        }
        i = i + 1
    }
    return SweepOutcome { broker: b, expired: count, err: "" }
}

pub fn conduit_enqueue_batch(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    payloads_nl: str,
    priority: i64,
    delay_ms: i64,
    max_retries: i64,
    expires_in_ms: i64
) -> BatchEnqueueOutcome
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) {
        return BatchEnqueueOutcome { broker: b_in, count: 0, job_ids_json: "[]", err: "invalid queue name" }
    }
    let t: str = norm_tenant(tenant)
    let qkey: str = scoped_stream_key(t, queue)
    let req_schema: str = b_in.queue_schemas.get(qkey).unwrap_or("")
    let total: i64 = str_len(payloads_nl)

    // Pass 1: atomic pre-validation of all payloads before touching WAL
    let mut pos: i64 = 0
    let mut valid_count: i64 = 0
    while pos < total {
        let nl: i64 = find_char(payloads_nl, "\n", pos)
        let mut end: i64 = total
        if nl >= 0 { end = nl }
        let line: str = str_trim(str_slice(payloads_nl, pos, end))
        if str_len(line) > 0 {
            if str_len(req_schema) > 0 {
                let sv: res[bool, str] = validate_payload_schema(line, req_schema)
                match sv {
                    Err(se) => return BatchEnqueueOutcome { broker: b_in, count: 0, job_ids_json: "[]", err: se },
                    Ok(_) => {}
                }
            }
            valid_count = valid_count + 1
        }
        if nl < 0 { pos = total } else { pos = nl + 1 }
    }
    if valid_count == 0 {
        return BatchEnqueueOutcome { broker: b_in, count: 0, job_ids_json: "[]", err: "empty batch" }
    }
    let max_ready: i64 = b_in.tenant_quotas.get(t).unwrap_or(0)
    if max_ready > 0 {
        let cur_ready: i64 = conduit_tenant_ready_count(b_in, t)
        if cur_ready + valid_count > max_ready {
            let mut bq: ConduitBroker = b_in
            bq.quota_rejected_total = bq.quota_rejected_total + 1
            return BatchEnqueueOutcome { broker: bq, count: 0, job_ids_json: "[]", err: "tenant quota exceeded for batch" }
        }
    }

    // Pass 2: durably enqueue every validated payload
    let mut b: ConduitBroker = b_in
    let mut ids: str = "["
    let mut count: i64 = 0
    let mut p2: i64 = 0
    while p2 < total {
        let nl: i64 = find_char(payloads_nl, "\n", p2)
        let mut end: i64 = total
        if nl >= 0 { end = nl }
        let line: str = str_trim(str_slice(payloads_nl, p2, end))
        if str_len(line) > 0 {
            let enq: EnqueueOutcome = conduit_enqueue_full(b, t, queue, line, priority, delay_ms, max_retries, "", "", expires_in_ms)
            if str_len(enq.err) > 0 {
                return BatchEnqueueOutcome { broker: enq.broker, count: count, job_ids_json: str_concat(ids, "]"), err: enq.err }
            }
            b = enq.broker
            if count > 0 { ids = str_concat(ids, ",") }
            ids = str_concat(ids, json_quote(enq.job_id))
            count = count + 1
        }
        if nl < 0 { p2 = total } else { p2 = nl + 1 }
    }
    return BatchEnqueueOutcome { broker: b, count: count, job_ids_json: str_concat(ids, "]"), err: "" }
}

pub fn conduit_tenant_ready_count(b: ConduitBroker, tenant: str) -> i64 {
    let t: str = norm_tenant(tenant)
    let prefix: str = str_concat(t, "::")
    let n: i64 = nl_count(b.job_ids_nl)
    let mut ready: i64 = 0
    let mut i: i64 = 0
    while i < n {
        let jkey: str = nl_at(b.job_ids_nl, i)
        if str_starts_with(jkey, prefix) {
            let rec_opt: opt[str] = b.jobs.get(jkey)
            match rec_opt {
                Some(rec) => {
                    if str_eq(job_field_state(rec), "ready") {
                        ready = ready + 1
                    }
                }
                None => {}
            }
        }
        i = i + 1
    }
    return ready
}

pub fn conduit_set_tenant_quota(b_in: ConduitBroker, tenant: str, max_ready: i64) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if max_ready < 0 {
        return Err("max_ready must be >= 0")
    }
    let t: str = norm_tenant(tenant)
    return append_op(b_in, "TQUOTA", t, "", "", "", i64_to_str(max_ready))
}

pub fn conduit_tenant_quota_json(b: ConduitBroker, tenant: str) -> str {
    let t: str = norm_tenant(tenant)
    let max_ready: i64 = b.tenant_quotas.get(t).unwrap_or(0)
    let cur_ready: i64 = conduit_tenant_ready_count(b, t)
    let mut j: str = "{\"ok\":true,\"tenant\":"
    j = str_concat(j, json_quote(t))
    j = str_concat(j, ",\"max_ready\":")
    j = str_concat(j, i64_to_str(max_ready))
    j = str_concat(j, ",\"ready_jobs\":")
    j = str_concat(j, i64_to_str(cur_ready))
    j = str_concat(j, "}")
    return j
}

pub fn conduit_set_dlq_alert(b_in: ConduitBroker, tenant: str, queue: str, alert_stream: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) {
        return Err("invalid queue name")
    }
    if str_len(alert_stream) > 0 && !is_safe_ident(alert_stream) {
        return Err("invalid alert stream name")
    }
    return append_op(b_in, "ALRT", norm_tenant(tenant), queue, "", "", alert_stream)
}

pub fn conduit_emit_dlq_alert(b_in: ConduitBroker, tenant: str, queue: str, job_id: str, reason: str) -> ConduitBroker
    uses [FS.Read, FS.Write, Clock]
{
    let t: str = norm_tenant(tenant)
    let qkey: str = scoped_stream_key(t, queue)
    let target: str = b_in.dlq_alert_streams.get(qkey).unwrap_or("")
    if str_len(target) == 0 {
        return b_in
    }
    let mut ev: str = "{\"event\":\"dlq_alert\",\"queue\":"
    ev = str_concat(ev, json_quote(queue))
    ev = str_concat(ev, ",\"job_id\":")
    ev = str_concat(ev, json_quote(job_id))
    ev = str_concat(ev, ",\"reason\":")
    ev = str_concat(ev, json_quote(reason))
    ev = str_concat(ev, "}")
    let pr: res[ConduitBroker, str] = conduit_publish(b_in, t, target, ev)
    match pr {
        Ok(nb) => {
            let mut b2: ConduitBroker = nb
            b2.dlq_alerts_total = b2.dlq_alerts_total + 1
            return b2
        }
        Err(_) => return b_in,
    }
    return b_in
}

pub fn conduit_dlq_alerts_json(b: ConduitBroker, tenant: str) -> str {
    let t: str = norm_tenant(tenant)
    let prefix: str = str_concat(t, "::")
    let plen: i64 = str_len(prefix)
    let n: i64 = nl_count(b.dlq_alert_keys_nl)
    let mut arr: str = "["
    let mut first: bool = true
    let mut i: i64 = 0
    while i < n {
        let qkey: str = nl_at(b.dlq_alert_keys_nl, i)
        if str_starts_with(qkey, prefix) {
            let target: str = b.dlq_alert_streams.get(qkey).unwrap_or("")
            if str_len(target) > 0 {
                let qname: str = str_slice(qkey, plen, str_len(qkey))
                if !first { arr = str_concat(arr, ",") }
                first = false
                arr = str_concat(arr, "{\"queue\":")
                arr = str_concat(arr, json_quote(qname))
                arr = str_concat(arr, ",\"alert_stream\":")
                arr = str_concat(arr, json_quote(target))
                arr = str_concat(arr, "}")
            }
        }
        i = i + 1
    }
    arr = str_concat(arr, "]")
    let mut j: str = "{\"ok\":true,\"alerts_total\":"
    j = str_concat(j, i64_to_str(b.dlq_alerts_total))
    j = str_concat(j, ",\"rules\":")
    j = str_concat(j, arr)
    j = str_concat(j, "}")
    return j
}

pub fn conduit_stream_lag_json(b: ConduitBroker, tenant: str, stream: str, group: str) -> str {
    let t: str = norm_tenant(tenant)
    let skey: str = scoped_stream_key(t, stream)
    let latest: i64 = b.stream_offsets.get(skey).unwrap_or(0)
    let gkey: str = scoped_group_key(t, stream, group)
    let committed: i64 = b.group_offsets.get(gkey).unwrap_or(0)
    let mut lag: i64 = latest - committed
    if lag < 0 { lag = 0 }
    let mut j: str = "{\"ok\":true,\"stream\":"
    j = str_concat(j, json_quote(stream))
    j = str_concat(j, ",\"group\":")
    j = str_concat(j, json_quote(group))
    j = str_concat(j, ",\"latest_offset\":")
    j = str_concat(j, i64_to_str(latest))
    j = str_concat(j, ",\"committed_offset\":")
    j = str_concat(j, i64_to_str(committed))
    j = str_concat(j, ",\"lag\":")
    j = str_concat(j, i64_to_str(lag))
    j = str_concat(j, "}")
    return j
}

pub fn conduit_export_json(b: ConduitBroker, tenant: str) -> str {
    let t: str = norm_tenant(tenant)
    let prefix: str = str_concat(t, "::")
    let plen: i64 = str_len(prefix)
    let root: str = conduit_merkle_current_root(b)
    let max_ready: i64 = b.tenant_quotas.get(t).unwrap_or(0)

    let mut jobs_arr: str = "["
    let mut j_first: bool = true
    let jn: i64 = nl_count(b.job_ids_nl)
    let mut i: i64 = 0
    while i < jn {
        let jkey: str = nl_at(b.job_ids_nl, i)
        if str_starts_with(jkey, prefix) {
            let rec_opt: opt[str] = b.jobs.get(jkey)
            match rec_opt {
                Some(rec) => {
                    let rest: str = str_slice(jkey, plen, str_len(jkey))
                    let sep: i64 = find_char(rest, "::", 0)
                    let mut q: str = ""
                    let mut jid: str = rest
                    if sep >= 0 {
                        q = str_slice(rest, 0, sep)
                        jid = str_slice(rest, sep + 2, str_len(rest))
                    }
                    if !j_first { jobs_arr = str_concat(jobs_arr, ",") }
                    j_first = false
                    jobs_arr = str_concat(jobs_arr, "{\"queue\":")
                    jobs_arr = str_concat(jobs_arr, json_quote(q))
                    jobs_arr = str_concat(jobs_arr, ",\"job_id\":")
                    jobs_arr = str_concat(jobs_arr, json_quote(jid))
                    jobs_arr = str_concat(jobs_arr, ",\"state\":")
                    jobs_arr = str_concat(jobs_arr, json_quote(job_field_state(rec)))
                    jobs_arr = str_concat(jobs_arr, ",\"priority\":")
                    jobs_arr = str_concat(jobs_arr, i64_to_str(b.job_priorities.get(jkey).unwrap_or(5)))
                    jobs_arr = str_concat(jobs_arr, ",\"payload\":")
                    jobs_arr = str_concat(jobs_arr, json_quote(job_field_payload(rec)))
                    jobs_arr = str_concat(jobs_arr, "}")
                }
                None => {}
            }
        }
        i = i + 1
    }
    jobs_arr = str_concat(jobs_arr, "]")

    let mut streams_arr: str = "["
    let mut s_first: bool = true
    let sn: i64 = nl_count(b.stream_names_nl)
    let mut si: i64 = 0
    while si < sn {
        let skey: str = nl_at(b.stream_names_nl, si)
        if str_starts_with(skey, prefix) {
            let sname: str = str_slice(skey, plen, str_len(skey))
            let soff: i64 = b.stream_offsets.get(skey).unwrap_or(0)
            if !s_first { streams_arr = str_concat(streams_arr, ",") }
            s_first = false
            streams_arr = str_concat(streams_arr, "{\"stream\":")
            streams_arr = str_concat(streams_arr, json_quote(sname))
            streams_arr = str_concat(streams_arr, ",\"offset\":")
            streams_arr = str_concat(streams_arr, i64_to_str(soff))
            streams_arr = str_concat(streams_arr, "}")
        }
        si = si + 1
    }
    streams_arr = str_concat(streams_arr, "]")

    let mut j: str = "{\"ok\":true,\"version\":\"1.0.0\",\"tenant\":"
    j = str_concat(j, json_quote(t))
    j = str_concat(j, ",\"seq\":")
    j = str_concat(j, i64_to_str(b.seq))
    j = str_concat(j, ",\"merkle_root\":")
    j = str_concat(j, json_quote(root))
    j = str_concat(j, ",\"max_ready_quota\":")
    j = str_concat(j, i64_to_str(max_ready))
    j = str_concat(j, ",\"jobs\":")
    j = str_concat(j, jobs_arr)
    j = str_concat(j, ",\"streams\":")
    j = str_concat(j, streams_arr)
    j = str_concat(j, "}")
    return j
}

pub fn conduit_cancel_job(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    job_id: str,
    reason: str
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) { return Err("invalid queue name") }
    let t: str = norm_tenant(tenant)
    let jkey: str = scoped_job_key(t, queue, job_id)
    let rec_opt: opt[str] = b_in.jobs.get(jkey)
    match rec_opt {
        None => return Err("job not found"),
        Some(rec) => {
            let st: str = job_field_state(rec)
            if str_eq(st, "done") || str_eq(st, "cancelled") {
                return Err(str_concat("cannot cancel job in state: ", st))
            }
            let clean_r: str = str_replace(reason, "|", "/")
            return append_op(b_in, "CANCEL", t, queue, job_id, "", clean_r)
        }
    }
    return Err("unreachable")
}

pub fn conduit_purge_queue(b_in: ConduitBroker, tenant: str, queue: str) -> PurgeOutcome
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) {
        return PurgeOutcome { broker: b_in, purged: 0, err: "invalid queue name" }
    }
    let mut b: ConduitBroker = b_in
    let t: str = norm_tenant(tenant)
    let prefix: str = str_concat(str_concat(t, "::"), str_concat(queue, "::"))
    let plen: i64 = str_len(prefix)
    let n: i64 = nl_count(b.job_ids_nl)
    let mut count: i64 = 0
    let mut i: i64 = 0
    while i < n {
        let jkey: str = nl_at(b.job_ids_nl, i)
        if str_starts_with(jkey, prefix) {
            let rec_opt: opt[str] = b.jobs.get(jkey)
            match rec_opt {
                Some(rec) => {
                    if str_eq(job_field_state(rec), "ready") {
                        let jid: str = str_slice(jkey, plen, str_len(jkey))
                        let cr: res[ConduitBroker, str] = append_op(b, "CANCEL", t, queue, jid, "", "queue_purge")
                        match cr {
                            Ok(nb) => {
                                b = nb
                                count = count + 1
                            }
                            Err(err_s) => return PurgeOutcome { broker: b, purged: count, err: err_s },
                        }
                    }
                }
                None => {}
            }
        }
        i = i + 1
    }
    return PurgeOutcome { broker: b, purged: count, err: "" }
}

pub fn conduit_report_progress(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    job_id: str,
    worker_id: str,
    pct: i64,
    note: str
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) || !is_safe_ident(worker_id) {
        return Err("invalid queue or worker id")
    }
    let t: str = norm_tenant(tenant)
    let jkey: str = scoped_job_key(t, queue, job_id)
    let rec_opt: opt[str] = b_in.jobs.get(jkey)
    match rec_opt {
        None => return Err("job not found"),
        Some(rec) => {
            if !str_eq(job_field_state(rec), "leased") {
                return Err("job is not currently leased")
            }
            if !ct_eq(job_field_worker(rec), worker_id) {
                return Err("lease owned by a different worker")
            }
            let mut clamped: i64 = pct
            if clamped < 0 { clamped = 0 }
            if clamped > 100 { clamped = 100 }
            return append_op(b_in, "PROG", t, queue, job_id, note, i64_to_str(clamped))
        }
    }
    return Err("unreachable")
}

pub fn conduit_job_inspect_json(b: ConduitBroker, tenant: str, queue: str, job_id: str) -> str {
    let t: str = norm_tenant(tenant)
    let jkey: str = scoped_job_key(t, queue, job_id)
    let rec_opt: opt[str] = b.jobs.get(jkey)
    match rec_opt {
        None => return "{\"ok\":false,\"error\":\"job not found\"}",
        Some(rec) => {
            let st: str = job_field_state(rec)
            let att: i64 = job_field_attempt(rec)
            let pri: i64 = b.job_priorities.get(jkey).unwrap_or(5)
            let worker: str = job_field_worker(rec)
            let reason: str = job_field_reason(rec)
            let deps: str = b.job_deps.get(jkey).unwrap_or("")
            let exp_at: i64 = b.job_expires_at.get(jkey).unwrap_or(0)
            let pv: str = b.job_progress.get(jkey).unwrap_or("")
            let mut pct: i64 = 0
            let mut note: str = ""
            if str_len(pv) > 0 {
                let sep: i64 = find_char(pv, "|", 0)
                if sep >= 0 {
                    pct = parse_i64(str_slice(pv, 0, sep))
                    note = str_slice(pv, sep + 1, str_len(pv))
                }
            }
            let mut j: str = "{\"ok\":true,\"job_id\":"
            j = str_concat(j, json_quote(job_id))
            j = str_concat(j, ",\"queue\":")
            j = str_concat(j, json_quote(queue))
            j = str_concat(j, ",\"state\":")
            j = str_concat(j, json_quote(st))
            j = str_concat(j, ",\"attempt\":")
            j = str_concat(j, i64_to_str(att))
            j = str_concat(j, ",\"priority\":")
            j = str_concat(j, i64_to_str(pri))
            j = str_concat(j, ",\"worker\":")
            j = str_concat(j, json_quote(worker))
            j = str_concat(j, ",\"reason\":")
            j = str_concat(j, json_quote(reason))
            j = str_concat(j, ",\"progress_pct\":")
            j = str_concat(j, i64_to_str(pct))
            j = str_concat(j, ",\"progress_note\":")
            j = str_concat(j, json_quote(note))
            j = str_concat(j, ",\"deps\":")
            j = str_concat(j, json_quote(deps))
            j = str_concat(j, ",\"expires_at_ms\":")
            j = str_concat(j, i64_to_str(exp_at))
            j = str_concat(j, "}")
            return j
        }
    }
    return "{\"ok\":false,\"error\":\"unreachable\"}"
}

// `worker` and `attempt` identify one delivery. An empty worker or attempt 0 means the
// caller did not say which delivery it holds, so only the job's state is checked.
pub fn pack_lease_token(tenant: str, queue: str, job_id: str, worker: str, attempt: i64) -> str {
    let mut s: str = norm_tenant(tenant)
    s = str_concat(s, "|")
    s = str_concat(s, queue)
    s = str_concat(s, "|")
    s = str_concat(s, job_id)
    s = str_concat(s, "|")
    s = str_concat(s, worker)
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(attempt))
    return s
}

pub fn conduit_lease_begin(tenant: str, info: LeaseInfo) -> DeliveryLease {
    return DeliveryLease {
        token: pack_lease_token(tenant, info.queue, info.job_id, info.worker_id, info.attempt),
    }
}

pub fn lease_token_holds_job(tok: str, rec: str) -> bool {
    let worker: str = field_at(tok, "|", 3)
    let attempt: i64 = parse_i64(field_at(tok, "|", 4))
    if str_len(worker) > 0 && !ct_eq(worker, job_field_worker(rec)) {
        return false
    }
    return attempt <= 0 || attempt == job_field_attempt(rec)
}

// Ok only while the delivery in `tok` still holds the lease on `rec`.
pub fn check_lease_held(tok: str, rec: str) -> res[bool, str] {
    if !str_eq(job_field_state(rec), "leased") {
        return Err("job is not currently leased")
    }
    if !lease_token_holds_job(tok, rec) {
        return Err("lease lost: job is leased by a different delivery")
    }
    return Ok(true)
}

pub fn conduit_ack(b_in: ConduitBroker, lease: DeliveryLease) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    let tok: str = lease.token
    let t: str = field_at(tok, "|", 0)
    let q: str = field_at(tok, "|", 1)
    let jid: str = field_at(tok, "|", 2)
    let rec_opt: opt[str] = b_in.jobs.get(scoped_job_key(t, q, jid))
    match rec_opt {
        None => return Err("job not found"),
        Some(rec) => {
            // A worker that lost the response retries its ack; that must not fail or count twice.
            if str_eq(job_field_state(rec), "done") && lease_token_holds_job(tok, rec) {
                return Ok(b_in)
            }
            let held: res[bool, str] = check_lease_held(tok, rec)
            match held {
                Err(e) => return Err(e),
                Ok(_) => return append_op(b_in, "ACK", t, q, jid, "", ""),
            }
        }
    }
    return Err("unreachable")
}

pub fn conduit_nack(
    b_in: ConduitBroker,
    lease: DeliveryLease,
    reason: str,
    base_backoff_ms: i64
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    let tok: str = lease.token
    let t: str = field_at(tok, "|", 0)
    let q: str = field_at(tok, "|", 1)
    let jid: str = field_at(tok, "|", 2)
    let jkey: str = scoped_job_key(t, q, jid)
    let rec_opt: opt[str] = b_in.jobs.get(jkey)
    match rec_opt {
        None => return Err("job not found"),
        Some(rec) => {
            let held: res[bool, str] = check_lease_held(tok, rec)
            match held {
                Err(e) => return Err(e),
                Ok(_) => {}
            }
            let att: i64 = job_field_attempt(rec)
            let max_r: i64 = job_field_max_retries(rec)
            let now_ms: i64 = clock_now_ms()
            let clean_reason: str = str_replace(reason, "|", "/")
            let mut next_state: str = "ready"
            let mut next_avail: i64 = now_ms + compute_backoff_ms(base_backoff_ms, att)
            if att >= max_r {
                next_state = "dlq"
                next_avail = now_ms
            }
            let mut meta: str = next_state
            meta = str_concat(meta, "|")
            meta = str_concat(meta, i64_to_str(next_avail))
            meta = str_concat(meta, "|")
            meta = str_concat(meta, clean_reason)
            let nr: res[ConduitBroker, str] = append_op(b_in, "NACK", t, q, jid, "", meta)
            match nr {
                Ok(nb) => {
                    if str_eq(next_state, "dlq") {
                        return Ok(conduit_emit_dlq_alert(nb, t, q, jid, clean_reason))
                    }
                    return Ok(nb)
                }
                Err(e) => return Err(e),
            }
        }
    }
    return Err("unreachable")
}

pub fn conduit_dead_letter(b_in: ConduitBroker, lease: DeliveryLease, reason: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    let tok: str = lease.token
    let t: str = field_at(tok, "|", 0)
    let q: str = field_at(tok, "|", 1)
    let jid: str = field_at(tok, "|", 2)
    let rec_opt: opt[str] = b_in.jobs.get(scoped_job_key(t, q, jid))
    match rec_opt {
        None => return Err("job not found"),
        Some(rec) => {
            let held: res[bool, str] = check_lease_held(tok, rec)
            match held {
                Err(e) => return Err(e),
                Ok(_) => {}
            }
        }
    }
    let clean_reason: str = str_replace(reason, "|", "/")
    let dr: res[ConduitBroker, str] = append_op(b_in, "DLQ", t, q, jid, "", clean_reason)
    match dr {
        Ok(nb) => return Ok(conduit_emit_dlq_alert(nb, t, q, jid, clean_reason)),
        Err(e) => return Err(e),
    }
    return Err("unreachable")
}

pub fn find_job_queue(b: ConduitBroker, tenant: str, job_id: str) -> str {
    let t: str = norm_tenant(tenant)
    let tpref: str = str_concat(t, "::")
    let suffix: str = str_concat("::", job_id)
    let n: i64 = nl_count(b.job_ids_nl)
    let mut i: i64 = 0
    while i < n {
        let jkey: str = nl_at(b.job_ids_nl, i)
        if str_starts_with(jkey, tpref) && str_ends_with(jkey, suffix) {
            let mid: str = str_slice(jkey, str_len(tpref), str_len(jkey) - str_len(suffix))
            return mid
        }
        i = i + 1
    }
    return ""
}

pub fn conduit_ack_by_id(b_in: ConduitBroker, tenant: str, queue_hint: str, job_id: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    return conduit_ack_delivery(b_in, tenant, queue_hint, job_id, "", 0)
}

pub fn conduit_ack_delivery(
    b_in: ConduitBroker,
    tenant: str,
    queue_hint: str,
    job_id: str,
    worker: str,
    attempt: i64
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    let mut q: str = queue_hint
    if str_len(q) == 0 {
        q = find_job_queue(b_in, tenant, job_id)
    }
    if str_len(q) == 0 {
        return Err("job not found")
    }
    let lease: DeliveryLease = DeliveryLease {
        token: pack_lease_token(tenant, q, job_id, worker, attempt),
    }
    return conduit_ack(b_in, lease)
}

pub fn conduit_nack_by_id(
    b_in: ConduitBroker,
    tenant: str,
    queue_hint: str,
    job_id: str,
    reason: str,
    base_backoff_ms: i64
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    return conduit_nack_delivery(b_in, tenant, queue_hint, job_id, reason, base_backoff_ms, "", 0)
}

pub fn conduit_nack_delivery(
    b_in: ConduitBroker,
    tenant: str,
    queue_hint: str,
    job_id: str,
    reason: str,
    base_backoff_ms: i64,
    worker: str,
    attempt: i64
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    let mut q: str = queue_hint
    if str_len(q) == 0 {
        q = find_job_queue(b_in, tenant, job_id)
    }
    if str_len(q) == 0 {
        return Err("job not found")
    }
    let lease: DeliveryLease = DeliveryLease {
        token: pack_lease_token(tenant, q, job_id, worker, attempt),
    }
    return conduit_nack(b_in, lease, reason, base_backoff_ms)
}

pub fn conduit_dlq_list_json(b: ConduitBroker, tenant: str, queue: str) -> str {
    let t: str = norm_tenant(tenant)
    let prefix: str = str_concat(str_concat(t, "::"), str_concat(queue, "::"))
    let plen: i64 = str_len(prefix)
    let n: i64 = nl_count(b.job_ids_nl)
    let mut out: str = "["
    let mut first: bool = true
    let mut i: i64 = 0
    while i < n {
        let jkey: str = nl_at(b.job_ids_nl, i)
        if str_starts_with(jkey, prefix) {
            let rec_opt: opt[str] = b.jobs.get(jkey)
            match rec_opt {
                Some(rec) => {
                    if str_eq(job_field_state(rec), "dlq") {
                        if !first { out = str_concat(out, ",") }
                        first = false
                        let jid: str = str_slice(jkey, plen, str_len(jkey))
                        out = str_concat(out, "{\"job_id\":")
                        out = str_concat(out, json_quote(jid))
                        out = str_concat(out, ",\"attempts\":")
                        out = str_concat(out, i64_to_str(job_field_attempt(rec)))
                        out = str_concat(out, ",\"reason\":")
                        out = str_concat(out, json_quote(job_field_reason(rec)))
                        out = str_concat(out, ",\"payload\":")
                        out = str_concat(out, json_quote(job_field_payload(rec)))
                        out = str_concat(out, "}")
                    }
                }
                None => {}
            }
        }
        i = i + 1
    }
    return str_concat(out, "]")
}

pub fn conduit_dlq_replay(b_in: ConduitBroker, tenant: str, queue: str, job_id: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    let t: str = norm_tenant(tenant)
    let jkey: str = scoped_job_key(t, queue, job_id)
    let rec_opt: opt[str] = b_in.jobs.get(jkey)
    match rec_opt {
        None => return Err("job not found"),
        Some(rec) => {
            if !str_eq(job_field_state(rec), "dlq") {
                return Err("job is not in DLQ")
            }
            return append_op(b_in, "REPLAY", t, queue, job_id, "", "")
        }
    }
    return Err("unreachable")
}

pub fn conduit_dlq_replay_all(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    limit: i64
) -> DlqReplayBatchOutcome
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) {
        return DlqReplayBatchOutcome { broker: b_in, replayed: 0, err: "invalid queue name" }
    }
    let mut b: ConduitBroker = b_in
    let t: str = norm_tenant(tenant)
    let prefix: str = str_concat(str_concat(t, "::"), str_concat(queue, "::"))
    let plen: i64 = str_len(prefix)
    let n: i64 = nl_count(b.job_ids_nl)
    let mut count: i64 = 0
    let mut i: i64 = 0
    while i < n {
        if limit > 0 && count >= limit {
            return DlqReplayBatchOutcome { broker: b, replayed: count, err: "" }
        }
        let jkey: str = nl_at(b.job_ids_nl, i)
        if str_starts_with(jkey, prefix) {
            let rec_opt: opt[str] = b.jobs.get(jkey)
            match rec_opt {
                Some(rec) => {
                    if str_eq(job_field_state(rec), "dlq") {
                        let jid: str = str_slice(jkey, plen, str_len(jkey))
                        let rr: res[ConduitBroker, str] = append_op(b, "REPLAY", t, queue, jid, "", "")
                        match rr {
                            Ok(nb) => {
                                b = nb
                                count = count + 1
                            }
                            Err(e) => return DlqReplayBatchOutcome { broker: b, replayed: count, err: e },
                        }
                    }
                }
                None => {}
            }
        }
        i = i + 1
    }
    return DlqReplayBatchOutcome { broker: b, replayed: count, err: "" }
}

pub fn conduit_publish(b_in: ConduitBroker, tenant: str, stream: str, payload: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(stream) {
        return Err("invalid stream name")
    }
    return append_op(b_in, "PUB", norm_tenant(tenant), stream, "", payload, "")
}

pub fn conduit_stream_read_json(b: ConduitBroker, tenant: str, stream: str, group: str, limit: i64) -> str {
    let t: str = norm_tenant(tenant)
    let skey: str = scoped_stream_key(t, stream)
    let latest: i64 = b.stream_offsets.get(skey).unwrap_or(0)
    let gkey: str = scoped_group_key(t, stream, group)
    let committed: i64 = b.group_offsets.get(gkey).unwrap_or(0)
    let mut lim: i64 = limit
    if lim <= 0 { lim = 50 }

    let mut out: str = "["
    let mut count: i64 = 0
    let mut off: i64 = committed + 1
    while off <= latest && count < lim {
        let ekey: str = scoped_stream_event_key(t, stream, off)
        let ev_opt: opt[str] = b.stream_events.get(ekey)
        match ev_opt {
            Some(ev) => {
                if count > 0 { out = str_concat(out, ",") }
                let sep: i64 = find_char(ev, "|", 0)
                let mut ts_s: str = "0"
                let mut pay: str = ev
                if sep >= 0 {
                    ts_s = str_slice(ev, 0, sep)
                    pay = str_slice(ev, sep + 1, str_len(ev))
                }
                out = str_concat(out, "{\"offset\":")
                out = str_concat(out, i64_to_str(off))
                out = str_concat(out, ",\"ts_ms\":")
                out = str_concat(out, ts_s)
                out = str_concat(out, ",\"payload\":")
                out = str_concat(out, json_quote(pay))
                out = str_concat(out, "}")
                count = count + 1
            }
            None => {}
        }
        off = off + 1
    }
    return str_concat(out, "]")
}

pub fn conduit_stream_commit(
    b_in: ConduitBroker,
    tenant: str,
    stream: str,
    group: str,
    offset: i64
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(stream) || !is_safe_ident(group) {
        return Err("invalid stream or group name")
    }
    if offset < 0 {
        return Err("offset must be >= 0")
    }
    return append_op(b_in, "SUB_ACK", norm_tenant(tenant), stream, group, "", i64_to_str(offset))
}

pub fn conduit_cron_add(
    b_in: ConduitBroker,
    tenant: str,
    name: str,
    queue: str,
    interval_ms: i64,
    payload: str
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(name) || !is_safe_ident(queue) {
        return Err("invalid cron or queue name")
    }
    if interval_ms <= 0 {
        return Err("interval_ms must be > 0")
    }
    let now_ms: i64 = clock_now_ms()
    let meta: str = str_concat(str_concat(i64_to_str(interval_ms), "|"), i64_to_str(now_ms))
    return append_op(b_in, "CRON_ADD", norm_tenant(tenant), queue, name, payload, meta)
}

pub struct CronTickOutcome {
    broker: ConduitBroker,
    fired: i64,
    err: str,
}

pub fn conduit_cron_tick(b_in: ConduitBroker, tenant: str) -> CronTickOutcome
    uses [FS.Read, FS.Write, Clock]
{
    let mut b: ConduitBroker = b_in
    let t: str = norm_tenant(tenant)
    let prefix: str = str_concat(t, "::")
    let plen: i64 = str_len(prefix)
    let now_ms: i64 = clock_now_ms()
    let n: i64 = nl_count(b.cron_names_nl)
    let mut fired: i64 = 0
    let mut i: i64 = 0
    while i < n {
        let ckey: str = nl_at(b.cron_names_nl, i)
        if str_starts_with(ckey, prefix) {
            let crec_opt: opt[str] = b.cron_jobs.get(ckey)
            match crec_opt {
                Some(crec) => {
                    let next_run: i64 = cron_field_next_run(crec)
                    if next_run <= now_ms {
                        let q: str = cron_field_queue(crec)
                        let iv: i64 = cron_field_interval(crec)
                        let pay: str = cron_field_payload(crec)
                        let cname: str = str_slice(ckey, plen, str_len(ckey))
                        let enq: EnqueueOutcome = conduit_enqueue(b, t, q, pay, 0, 3, "")
                        if str_len(enq.err) > 0 {
                            return CronTickOutcome { broker: enq.broker, fired: fired, err: enq.err }
                        }
                        b = enq.broker
                        let adv: res[ConduitBroker, str] = append_op(b, "CRON_ADV", t, q, cname, "", i64_to_str(now_ms + iv))
                        match adv {
                            Ok(nb) => {
                                b = nb
                                fired = fired + 1
                            }
                            Err(e) => return CronTickOutcome { broker: b, fired: fired, err: e },
                        }
                    }
                }
                None => {}
            }
        }
        i = i + 1
    }
    return CronTickOutcome { broker: b, fired: fired, err: "" }
}

pub fn conduit_merkle_current_root(b: ConduitBroker) -> str {
    if str_len(b.leaves_nl) == 0 {
        return b.base_root
    }
    return conduit_merkle_root(b.leaves_nl)
}

pub fn conduit_stats(b: ConduitBroker) -> BrokerStats {
    let mut ready: i64 = 0
    let mut leased: i64 = 0
    let mut done: i64 = 0
    let mut dlq: i64 = 0
    let jn: i64 = nl_count(b.job_ids_nl)
    let mut i: i64 = 0
    while i < jn {
        let jkey: str = nl_at(b.job_ids_nl, i)
        let rec_opt: opt[str] = b.jobs.get(jkey)
        match rec_opt {
            Some(rec) => {
                let st: str = job_field_state(rec)
                if str_eq(st, "ready") { ready = ready + 1 }
                if str_eq(st, "leased") { leased = leased + 1 }
                if str_eq(st, "done") { done = done + 1 }
                if str_eq(st, "dlq") { dlq = dlq + 1 }
            }
            None => {}
        }
        i = i + 1
    }
    let mut sevts: i64 = 0
    let sn: i64 = nl_count(b.stream_names_nl)
    let mut k: i64 = 0
    while k < sn {
        let skey: str = nl_at(b.stream_names_nl, k)
        sevts = sevts + b.stream_offsets.get(skey).unwrap_or(0)
        k = k + 1
    }
    return BrokerStats {
        seq: b.seq,
        ready_jobs: ready,
        leased_jobs: leased,
        done_jobs: done,
        dlq_jobs: dlq,
        stream_events: sevts,
        cron_jobs: nl_count(b.cron_names_nl),
        wal_frames: nl_count(b.leaves_nl),
        merkle_root: conduit_merkle_current_root(b),
        torn_tail_repaired: b.torn_tail,
    }
}

pub fn conduit_verify_on_disk(b: ConduitBroker) -> VerifyResult
    uses [FS.Read]
{
    if !fs_exists(b.wal_path) {
        return VerifyResult { ok: true, checked_frames: 0, merkle_root: b.base_root, err: "" }
    }
    let wraw: res[str, str] = fs_read(b.wal_path)
    match wraw {
        Err(e) => return VerifyResult { ok: false, checked_frames: 0, merkle_root: "", err: e },
        Ok(wbuf) => {
            let wlen: i64 = str_len(wbuf)
            let mut pos: i64 = 0
            let mut checked: i64 = 0
            let mut expected_seq: i64 = b.base_seq + 1
            let mut expected_prev: str = b.base_root
            let mut leaves: str = ""
            while pos < wlen {
                let dec: LogDecodeResult = log_decode_frame(wbuf, pos)
                if !dec.ok {
                    return VerifyResult { ok: false, checked_frames: checked, merkle_root: "", err: "corrupt or tampered WAL frame" }
                }
                let f: LogFrame = dec.frame
                if f.seq != expected_seq {
                    return VerifyResult { ok: false, checked_frames: checked, merkle_root: "", err: "non-monotonic WAL sequence" }
                }
                if !ct_eq(f.prev_hex, expected_prev) {
                    return VerifyResult { ok: false, checked_frames: checked, merkle_root: "", err: "broken BLAKE2b hash chain" }
                }
                leaves = nl_append(leaves, f.leaf_hex)
                expected_prev = f.leaf_hex
                expected_seq = expected_seq + 1
                checked = checked + 1
                pos = f.end_pos
            }
            let mut root: str = b.base_root
            if str_len(leaves) > 0 {
                root = conduit_merkle_root(leaves)
            }
            return VerifyResult { ok: true, checked_frames: checked, merkle_root: root, err: "" }
        }
    }
    return VerifyResult { ok: false, checked_frames: 0, merkle_root: "", err: "unreachable" }
}

pub fn snapshot_matches_broker(b: ConduitBroker, snap: str) -> res[bool, str] {
    let loaded: res[ConduitBroker, str] = load_snapshot_buf(conduit_empty_broker(b.dir), snap)
    match loaded {
        Err(e) => return Err(e),
        Ok(r) => {
            if r.seq != b.seq || r.next_job_num != b.next_job_num {
                return Err("sequence mismatch")
            }
            if !str_eq(r.job_ids_nl, b.job_ids_nl) || !str_eq(r.idem_keys_nl, b.idem_keys_nl) {
                return Err("job or idempotency keys differ")
            }
            if !str_eq(r.stream_names_nl, b.stream_names_nl) || !str_eq(r.group_keys_nl, b.group_keys_nl) || !str_eq(r.cron_names_nl, b.cron_names_nl) {
                return Err("stream, group or cron keys differ")
            }
            return Ok(true)
        }
    }
    return Err("unreachable")
}

pub fn conduit_compact(b_in: ConduitBroker) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write]
{
    let mut b: ConduitBroker = b_in
    let root: str = conduit_merkle_current_root(b)
    let mut snap: str = snap_encode_header(b.seq, root, b.next_job_num)

    let jn: i64 = nl_count(b.job_ids_nl)
    let mut i: i64 = 0
    while i < jn {
        let jkey: str = nl_at(b.job_ids_nl, i)
        let rec_opt: opt[str] = b.jobs.get(jkey)
        match rec_opt {
            Some(rec) => { snap = str_concat(snap, snap_encode_entry("JOB", jkey, rec)) }
            None => {}
        }
        i = i + 1
    }

    let in_cnt: i64 = nl_count(b.idem_keys_nl)
    let mut j: i64 = 0
    while j < in_cnt {
        let ikey: str = nl_at(b.idem_keys_nl, j)
        let val_opt: opt[str] = b.idem_index.get(ikey)
        match val_opt {
            Some(v) => { snap = str_concat(snap, snap_encode_entry("IDEM", ikey, v)) }
            None => {}
        }
        j = j + 1
    }

    let sn: i64 = nl_count(b.stream_names_nl)
    let mut s_idx: i64 = 0
    while s_idx < sn {
        let skey: str = nl_at(b.stream_names_nl, s_idx)
        let max_off: i64 = b.stream_offsets.get(skey).unwrap_or(0)
        snap = str_concat(snap, snap_encode_entry("SOFF", skey, i64_to_str(max_off)))
        let mut off: i64 = 1
        while off <= max_off {
            let ekey: str = str_concat(str_concat(skey, "::"), i64_to_str(off))
            let ev_opt: opt[str] = b.stream_events.get(ekey)
            match ev_opt {
                Some(ev) => { snap = str_concat(snap, snap_encode_entry("SEVT", ekey, ev)) }
                None => {}
            }
            off = off + 1
        }
        s_idx = s_idx + 1
    }

    let gn: i64 = nl_count(b.group_keys_nl)
    let mut g_idx: i64 = 0
    while g_idx < gn {
        let gkey: str = nl_at(b.group_keys_nl, g_idx)
        let goff: i64 = b.group_offsets.get(gkey).unwrap_or(0)
        snap = str_concat(snap, snap_encode_entry("GOFF", gkey, i64_to_str(goff)))
        g_idx = g_idx + 1
    }

    let cn: i64 = nl_count(b.cron_names_nl)
    let mut c_idx: i64 = 0
    while c_idx < cn {
        let ckey: str = nl_at(b.cron_names_nl, c_idx)
        let crec_opt: opt[str] = b.cron_jobs.get(ckey)
        match crec_opt {
            Some(crec) => { snap = str_concat(snap, snap_encode_entry("CRON", ckey, crec)) }
            None => {}
        }
        c_idx = c_idx + 1
    }

    let mut pi: i64 = 0
    while pi < jn {
        let jkey: str = nl_at(b.job_ids_nl, pi)
        let pri: i64 = b.job_priorities.get(jkey).unwrap_or(5)
        if pri != 5 {
            snap = str_concat(snap, snap_encode_entry("JPRI", jkey, i64_to_str(pri)))
        }
        let dep_v: str = b.job_deps.get(jkey).unwrap_or("")
        if str_len(dep_v) > 0 {
            snap = str_concat(snap, snap_encode_entry("JDEP", jkey, dep_v))
        }
        let exp_v: i64 = b.job_expires_at.get(jkey).unwrap_or(0)
        if exp_v > 0 {
            snap = str_concat(snap, snap_encode_entry("JEXP", jkey, i64_to_str(exp_v)))
        }
        let pro_v: str = b.job_progress.get(jkey).unwrap_or("")
        if str_len(pro_v) > 0 {
            snap = str_concat(snap, snap_encode_entry("JPRO", jkey, pro_v))
        }
        pi = pi + 1
    }

    let rln: i64 = nl_count(b.queue_rate_keys_nl)
    let mut ri: i64 = 0
    while ri < rln {
        let qkey: str = nl_at(b.queue_rate_keys_nl, ri)
        let rlim: i64 = b.queue_rate_limits.get(qkey).unwrap_or(0)
        snap = str_concat(snap, snap_encode_entry("QLIM", qkey, i64_to_str(rlim)))
        ri = ri + 1
    }

    let qpn: i64 = nl_count(b.queue_paused_keys_nl)
    let mut qpi: i64 = 0
    while qpi < qpn {
        let qkey: str = nl_at(b.queue_paused_keys_nl, qpi)
        let is_p: bool = b.queue_paused.get(qkey).unwrap_or(false)
        let mut pval: str = "0"
        if is_p { pval = "1" }
        snap = str_concat(snap, snap_encode_entry("QPAU", qkey, pval))
        qpi = qpi + 1
    }

    let qsn: i64 = nl_count(b.queue_schema_keys_nl)
    let mut qsi: i64 = 0
    while qsi < qsn {
        let qkey: str = nl_at(b.queue_schema_keys_nl, qsi)
        let sch: str = b.queue_schemas.get(qkey).unwrap_or("")
        snap = str_concat(snap, snap_encode_entry("QSCH", qkey, sch))
        qsi = qsi + 1
    }

    let srn: i64 = nl_count(b.stream_retention_keys_nl)
    let mut sri: i64 = 0
    while sri < srn {
        let skey: str = nl_at(b.stream_retention_keys_nl, sri)
        let keep: i64 = b.stream_retention.get(skey).unwrap_or(0)
        snap = str_concat(snap, snap_encode_entry("SRET", skey, i64_to_str(keep)))
        sri = sri + 1
    }

    let tqn: i64 = nl_count(b.tenant_quota_keys_nl)
    let mut tqi: i64 = 0
    while tqi < tqn {
        let tkey: str = nl_at(b.tenant_quota_keys_nl, tqi)
        let qlim: i64 = b.tenant_quotas.get(tkey).unwrap_or(0)
        snap = str_concat(snap, snap_encode_entry("TQUO", tkey, i64_to_str(qlim)))
        tqi = tqi + 1
    }

    let dan: i64 = nl_count(b.dlq_alert_keys_nl)
    let mut dai: i64 = 0
    while dai < dan {
        let qkey: str = nl_at(b.dlq_alert_keys_nl, dai)
        let target: str = b.dlq_alert_streams.get(qkey).unwrap_or("")
        if str_len(target) > 0 {
            snap = str_concat(snap, snap_encode_entry("ALRT", qkey, target))
        }
        dai = dai + 1
    }

    // The WAL is the only other copy of this data: prove the snapshot loads before dropping it.
    let check: res[bool, str] = snapshot_matches_broker(b, snap)
    match check {
        Err(e) => return Err(str_concat("snapshot verification failed, WAL kept: ", e)),
        Ok(_) => {}
    }

    let ws: res[i64, str] = fs_write_atomic(b.snap_path, snap)
    match ws {
        Err(e) => return Err(str_concat("snapshot write failed: ", e)),
        Ok(_) => {
            b.base_seq = b.seq
            b.base_root = root
            b.last_leaf = root
            b.leaves_nl = ""
            b.wal_valid_len = 0
            // The snapshot is durable now, so a failed reset must not fail the compaction:
            // marking the tail torn makes the next append empty the WAL before it writes.
            let ww: res[i64, str] = fs_write_atomic(b.wal_path, "")
            match ww {
                Err(_) => { b.torn_tail = true }
                Ok(_) => { b.torn_tail = false }
            }
            return Ok(b)
        }
    }
    return Err("unreachable")
}

pub fn conduit_prometheus_metrics(b: ConduitBroker) -> str {
    let st: BrokerStats = conduit_stats(b)
    let mut m: str = "# HELP conduit_wal_seq Current monotonic WAL sequence number\n"
    m = str_concat(m, "# TYPE conduit_wal_seq counter\nconduit_wal_seq ")
    m = str_concat(m, i64_to_str(st.seq))
    m = str_concat(m, "\n# HELP conduit_jobs_ready Number of ready jobs\n# TYPE conduit_jobs_ready gauge\nconduit_jobs_ready ")
    m = str_concat(m, i64_to_str(st.ready_jobs))
    m = str_concat(m, "\n# HELP conduit_jobs_leased Number of leased in-flight jobs\n# TYPE conduit_jobs_leased gauge\nconduit_jobs_leased ")
    m = str_concat(m, i64_to_str(st.leased_jobs))
    m = str_concat(m, "\n# HELP conduit_jobs_done Number of completed jobs\n# TYPE conduit_jobs_done gauge\nconduit_jobs_done ")
    m = str_concat(m, i64_to_str(st.done_jobs))
    m = str_concat(m, "\n# HELP conduit_jobs_dlq Number of dead-lettered jobs\n# TYPE conduit_jobs_dlq gauge\nconduit_jobs_dlq ")
    m = str_concat(m, i64_to_str(st.dlq_jobs))
    m = str_concat(m, "\n# HELP conduit_stream_events_total Total events stored across streams\n# TYPE conduit_stream_events_total counter\nconduit_stream_events_total ")
    m = str_concat(m, i64_to_str(st.stream_events))
    m = str_concat(m, "\n# HELP conduit_cron_schedules Number of registered cron schedules\n# TYPE conduit_cron_schedules gauge\nconduit_cron_schedules ")
    m = str_concat(m, i64_to_str(st.cron_jobs))
    m = str_concat(m, "\n# HELP conduit_jobs_enqueued_total Total jobs enqueued since open\n# TYPE conduit_jobs_enqueued_total counter\nconduit_jobs_enqueued_total ")
    m = str_concat(m, i64_to_str(b.enqueued_total))
    m = str_concat(m, "\n# HELP conduit_jobs_acked_total Total jobs acknowledged since open\n# TYPE conduit_jobs_acked_total counter\nconduit_jobs_acked_total ")
    m = str_concat(m, i64_to_str(b.acked_total))
    m = str_concat(m, "\n# HELP conduit_jobs_nacked_total Total jobs nacked since open\n# TYPE conduit_jobs_nacked_total counter\nconduit_jobs_nacked_total ")
    m = str_concat(m, i64_to_str(b.nacked_total))
    m = str_concat(m, "\n# HELP conduit_jobs_throttled_total Total lease attempts throttled by rate limits\n# TYPE conduit_jobs_throttled_total counter\nconduit_jobs_throttled_total ")
    m = str_concat(m, i64_to_str(b.throttled_total))
    m = str_concat(m, "\n# HELP conduit_leases_extended_total Total lease heartbeat extensions\n# TYPE conduit_leases_extended_total counter\nconduit_leases_extended_total ")
    m = str_concat(m, i64_to_str(b.extended_total))
    m = str_concat(m, "\n# HELP conduit_dlq_replayed_total Total DLQ jobs replayed\n# TYPE conduit_dlq_replayed_total counter\nconduit_dlq_replayed_total ")
    m = str_concat(m, i64_to_str(b.replayed_total))
    m = str_concat(m, "\n# HELP conduit_cluster_term Current Raft-lite consensus term\n# TYPE conduit_cluster_term gauge\nconduit_cluster_term ")
    m = str_concat(m, i64_to_str(b.cluster.term))
    m = str_concat(m, "\n# HELP conduit_cluster_commit_seq Quorum-committed WAL sequence\n# TYPE conduit_cluster_commit_seq counter\nconduit_cluster_commit_seq ")
    m = str_concat(m, i64_to_str(b.cluster.commit_seq))
    m = str_concat(m, "\n# HELP conduit_jobs_expired_total Total jobs expired by TTL\n# TYPE conduit_jobs_expired_total counter\nconduit_jobs_expired_total ")
    m = str_concat(m, i64_to_str(b.expired_total))
    m = str_concat(m, "\n# HELP conduit_jobs_cancelled_total Total jobs cancelled or purged\n# TYPE conduit_jobs_cancelled_total counter\nconduit_jobs_cancelled_total ")
    m = str_concat(m, i64_to_str(b.cancelled_total))
    m = str_concat(m, "\n# HELP conduit_quota_rejected_total Total enqueues rejected by tenant quota backpressure\n# TYPE conduit_quota_rejected_total counter\nconduit_quota_rejected_total ")
    m = str_concat(m, i64_to_str(b.quota_rejected_total))
    m = str_concat(m, "\n# HELP conduit_dlq_alerts_total Total DLQ alert events emitted to alert streams\n# TYPE conduit_dlq_alerts_total counter\nconduit_dlq_alerts_total ")
    m = str_concat(m, i64_to_str(b.dlq_alerts_total))
    m = str_concat(m, "\n")
    return m
}

// --- Phase 2: AEAD Encryption-at-Rest (XChaCha20-Poly1305 + Keyed BLAKE2b) --

pub fn conduit_enqueue_encrypted(
    b_in: ConduitBroker,
    tenant: str,
    queue: str,
    plaintext: str,
    delay_ms: i64,
    max_retries: i64,
    idem_key: str,
    key: secret[bytes[32]],
    salt_label: str
) -> EnqueueOutcome
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(queue) {
        return EnqueueOutcome { broker: b_in, job_id: "", deduplicated: false, err: "invalid queue name" }
    }
    let t: str = norm_tenant(tenant)
    if str_len(idem_key) > 0 {
        let ikey: str = scoped_idem_key(t, queue, idem_key)
        let existing: opt[str] = b_in.idem_index.get(ikey)
        match existing {
            Some(eid) => {
                return EnqueueOutcome { broker: b_in, job_id: eid, deduplicated: true, err: "" }
            }
            None => {}
        }
    }
    let jid: str = str_concat("job_", i64_to_str(b_in.next_job_num))
    let sealed: str = conduit_aead_seal(key, b_in.seq + 1, t, queue, jid, salt_label, plaintext)
    return conduit_enqueue(b_in, t, queue, sealed, delay_ms, max_retries, idem_key)
}

pub fn conduit_decrypt_payload(
    stored: str,
    tenant: str,
    queue: str,
    item_id: str,
    key: secret[bytes[32]]
) -> res[str, str] {
    return conduit_aead_open(key, norm_tenant(tenant), queue, item_id, stored)
}

pub fn conduit_publish_encrypted(
    b_in: ConduitBroker,
    tenant: str,
    stream: str,
    plaintext: str,
    key: secret[bytes[32]],
    salt_label: str
) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    if !is_safe_ident(stream) {
        return Err("invalid stream name")
    }
    let t: str = norm_tenant(tenant)
    let skey: str = scoped_stream_key(t, stream)
    let next_off: i64 = b_in.stream_offsets.get(skey).unwrap_or(0) + 1
    let item_id: str = i64_to_str(next_off)
    let sealed: str = conduit_aead_seal(key, b_in.seq + 1, t, stream, item_id, salt_label, plaintext)
    return conduit_publish(b_in, t, stream, sealed)
}

pub fn conduit_keyed_root_tag(b: ConduitBroker, key: secret[bytes[32]]) -> str {
    let root: str = conduit_merkle_current_root(b)
    let msg: str = str_concat(str_concat("CND1ROOT|", i64_to_str(b.seq)), str_concat("|", root))
    return conduit_keyed_blake2b_tag(key, msg)
}

// --- Phase 2: Incremental Cryptographically-Verified WAL Replication --------

pub fn conduit_replicate_from(b: ConduitBroker, since_seq: i64) -> res[str, str]
    uses [FS.Read]
{
    if !fs_exists(b.wal_path) {
        return Ok("")
    }
    let wraw: res[str, str] = fs_read(b.wal_path)
    match wraw {
        Err(e) => return Err(e),
        Ok(wbuf) => {
            let wlen: i64 = str_len(wbuf)
            let mut pos: i64 = 0
            let mut out: str = ""
            while pos < wlen {
                let dec: LogDecodeResult = log_decode_frame(wbuf, pos)
                if !dec.ok {
                    return Err("source WAL corrupt during replication export")
                }
                let f: LogFrame = dec.frame
                if f.seq > since_seq {
                    out = str_concat(out, str_slice(wbuf, pos, f.end_pos))
                }
                pos = f.end_pos
            }
            return Ok(out)
        }
    }
    return Err("unreachable")
}

pub fn conduit_apply_replication_chunk(b_in: ConduitBroker, chunk: str) -> res[ConduitBroker, str]
    uses [FS.Read, FS.Write, Clock]
{
    let clen: i64 = str_len(chunk)
    if clen == 0 {
        return Ok(b_in)
    }
    // Pass 1: cryptographically validate every frame BEFORE touching disk
    let mut pos: i64 = 0
    let mut exp_seq: i64 = b_in.seq + 1
    let mut exp_prev: str = b_in.last_leaf
    while pos < clen {
        let dec: LogDecodeResult = log_decode_frame(chunk, pos)
        if !dec.ok {
            return Err("replication rejected: corrupt or tampered frame")
        }
        let f: LogFrame = dec.frame
        if f.seq != exp_seq {
            return Err("replication rejected: sequence gap or out-of-order frame")
        }
        if !ct_eq(f.prev_hex, exp_prev) {
            return Err("replication rejected: broken BLAKE2b hash chain")
        }
        exp_prev = f.leaf_hex
        exp_seq = exp_seq + 1
        pos = f.end_pos
    }

    // Pass 2: repair any torn tail, durably append validated chunk, and apply in memory
    let repaired: res[ConduitBroker, str] = repair_torn_tail_if_needed(b_in)
    match repaired {
        Err(e) => return Err(e),
        Ok(b0) => {
            let ap: res[i64, str] = fs_append(b0.wal_path, chunk)
            match ap {
                Err(e) => return Err(str_concat("replication WAL append failed: ", e)),
                Ok(_) => {
                    let mut b: ConduitBroker = b0
                    let mut p2: i64 = 0
                    while p2 < clen {
                        let d2: LogDecodeResult = log_decode_frame(chunk, p2)
                        if !d2.ok {
                            return Err("internal replication decode error")
                        }
                        b = apply_frame_in_mem(b, d2.frame)
                        p2 = d2.frame.end_pos
                    }
                    b.wal_valid_len = b.wal_valid_len + clen
                    return Ok(b)
                }
            }
        }
    }
    return Err("unreachable")
}
