mod server

import types
import merkle
import engine
import cql
import cluster
import ui

// Conduit Live HTTP/1.1 TCP Server.
// Zero external dependencies; validates paths, exposes Prometheus /metrics,
// REST queue/stream/cron routes, and ConduitQL POST /cmd.

pub struct HttpDispatchResult {
    broker: ConduitBroker,
    response: str,
}

// Offset of the first body byte, or -1 while the blank line ending the headers is missing.
pub fn http_body_start(raw_req: str) -> i64 {
    let n: i64 = str_len(raw_req)
    let mut i: i64 = 0
    while i + 3 < n {
        if str_eq(str_slice(raw_req, i, i + 4), "\r\n\r\n") {
            return i + 4
        }
        i = i + 1
    }
    return -1
}

pub fn http_extract_body(raw_req: str) -> str {
    let start: i64 = http_body_start(raw_req)
    if start < 0 {
        return ""
    }
    return str_slice(raw_req, start, str_len(raw_req))
}

pub fn ascii_lower(s: str) -> str {
    let n: i64 = str_len(s)
    let mut out: str = ""
    let mut i: i64 = 0
    while i < n {
        let ch: str = str_slice(s, i, i + 1)
        let k: i64 = find_char("ABCDEFGHIJKLMNOPQRSTUVWXYZ", ch, 0)
        if k >= 0 {
            out = str_concat(out, str_slice("abcdefghijklmnopqrstuvwxyz", k, k + 1))
        } else {
            out = str_concat(out, ch)
        }
        i = i + 1
    }
    return out
}

pub fn http_resp(status: i64, content_type: str, body: str) -> str {
    let mut reason: str = http_status_reason(status)
    if status == 409 { reason = "Conflict" }
    if status == 408 { reason = "Request Timeout" }
    if status == 411 { reason = "Length Required" }
    if status == 413 { reason = "Content Too Large" }
    if status == 431 { reason = "Request Header Fields Too Large" }
    if status == 429 { reason = "Too Many Requests" }
    if status == 503 { reason = "Service Unavailable" }
    let mut r: str = "HTTP/1.1 "
    r = str_concat(r, i64_to_str(status))
    r = str_concat(r, " ")
    r = str_concat(r, reason)
    r = str_concat(r, "\r\nContent-Type: ")
    r = str_concat(r, content_type)
    r = str_concat(r, "\r\nContent-Length: ")
    r = str_concat(r, i64_to_str(str_len(body)))
    r = str_concat(r, "\r\nConnection: close\r\n\r\n")
    return str_concat(r, body)
}

pub fn http_json_resp(status: i64, body: str) -> str {
    return http_resp(status, "application/json", body)
}

pub fn http_parse_raw_target(raw_req: str) -> str {
    let sp1: i64 = find_char(raw_req, " ", 0)
    if sp1 < 0 { return "" }
    let sp2: i64 = find_char(raw_req, " ", sp1 + 1)
    if sp2 < 0 { return "" }
    return str_slice(raw_req, sp1 + 1, sp2)
}

pub fn strip_query_string(path: str) -> str {
    let q: i64 = find_char(path, "?", 0)
    if q < 0 {
        return path
    }
    return str_slice(path, 0, q)
}

pub fn extract_query_param(raw_path: str, key: str, fallback: str) -> str {
    let q: i64 = find_char(raw_path, "?", 0)
    if q < 0 {
        return fallback
    }
    let qs: str = str_slice(raw_path, q + 1, str_len(raw_path))
    let prefix: str = str_concat(key, "=")
    let mut pos: i64 = 0
    let total: i64 = str_len(qs)
    while pos < total {
        let amp: i64 = find_char(qs, "&", pos)
        let mut end: i64 = total
        if amp >= 0 { end = amp }
        let pair: str = str_slice(qs, pos, end)
        if str_starts_with(pair, prefix) {
            return str_slice(pair, str_len(prefix), str_len(pair))
        }
        if amp < 0 { return fallback }
        pos = amp + 1
    }
    return fallback
}

pub fn http_extract_header(raw_req: str, header_name: str) -> str {
    // Field names are case-insensitive (RFC 9110 5.1); some clients send them in lower case.
    let prefix: str = ascii_lower(str_concat(header_name, ":"))
    let plen: i64 = str_len(prefix)
    let n: i64 = str_len(raw_req)
    let mut pos: i64 = 0
    while pos < n {
        let eol: i64 = find_char(raw_req, "\n", pos)
        let mut end: i64 = n
        if eol >= 0 { end = eol }
        let line: str = str_trim(str_slice(raw_req, pos, end))
        if str_len(line) == 0 {
            return ""
        }
        if str_len(line) >= plen && str_eq(ascii_lower(str_slice(line, 0, plen)), prefix) {
            return str_trim(str_slice(line, plen, str_len(line)))
        }
        if eol < 0 { return "" }
        pos = eol + 1
    }
    return ""
}

pub fn http_verify_bearer(raw_req: str, expected_token: str) -> bool {
    if str_len(expected_token) == 0 {
        return true
    }
    let auth: str = http_extract_header(raw_req, "Authorization")
    if !str_starts_with(auth, "Bearer ") {
        return false
    }
    let provided: str = str_slice(auth, 7, str_len(auth))
    return ct_eq(provided, expected_token)
}

pub fn conduit_http_dispatch(b_in: ConduitBroker, raw_req: str) -> HttpDispatchResult
    uses [FS.Read, FS.Write, Clock]
{
    return conduit_http_dispatch_auth(b_in, raw_req, "")
}

pub fn conduit_http_dispatch_auth(b_in: ConduitBroker, raw_req: str, auth_token: str) -> HttpDispatchResult
    uses [FS.Read, FS.Write, Clock]
{
    let method: str = http_parse_method(raw_req)
    let raw_path: str = http_parse_raw_target(raw_req)
    if str_contains(raw_path, "..") || str_contains(raw_path, "\\") {
        return HttpDispatchResult {
            broker: b_in,
            response: http_json_resp(400, "{\"ok\":false,\"error\":\"invalid path\"}"),
        }
    }
    let path: str = strip_query_string(raw_path)
    let tenant: str = extract_query_param(raw_path, "tenant", "default")
    let body: str = http_extract_body(raw_req)

    if (str_eq(path, "/") || str_eq(path, "/ui")) && str_eq(method, "GET") {
        return HttpDispatchResult {
            broker: b_in,
            response: http_resp(200, "text/html; charset=utf-8", conduit_console_html()),
        }
    }

    if str_eq(path, "/health") {
        if !str_eq(method, "GET") {
            return HttpDispatchResult { broker: b_in, response: http_json_resp(405, "{\"ok\":false,\"error\":\"method not allowed\"}") }
        }
        return HttpDispatchResult {
            broker: b_in,
            response: http_json_resp(200, "{\"ok\":true,\"engine\":\"conduit\",\"version\":\"1.0.0\"}"),
        }
    }

    if !http_verify_bearer(raw_req, auth_token) {
        return HttpDispatchResult {
            broker: b_in,
            response: http_json_resp(401, "{\"ok\":false,\"error\":\"unauthorized\"}"),
        }
    }

    if str_eq(path, "/replicate") {
        if str_eq(method, "GET") {
            let since: i64 = parse_i64(extract_query_param(raw_path, "since", "0"))
            let rr: res[str, str] = conduit_replicate_from(b_in, since)
            match rr {
                Ok(chunk) => return HttpDispatchResult { broker: b_in, response: http_resp(200, "text/plain", chunk) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(500, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }
        if str_eq(method, "POST") {
            let ar: res[ConduitBroker, str] = conduit_apply_replication_chunk(b_in, body)
            match ar {
                Ok(nb) => {
                    let j: str = str_concat(str_concat("{\"ok\":true,\"seq\":", i64_to_str(nb.seq)), "}")
                    return HttpDispatchResult { broker: nb, response: http_json_resp(200, j) }
                }
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(409, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }
        return HttpDispatchResult { broker: b_in, response: http_json_resp(405, "{\"ok\":false,\"error\":\"method not allowed\"}") }
    }

    if str_eq(path, "/cluster/status") && str_eq(method, "GET") {
        return HttpDispatchResult {
            broker: b_in,
            response: http_json_resp(200, cluster_status_json(b_in.cluster)),
        }
    }

    if str_eq(path, "/cluster/election") && str_eq(method, "POST") {
        let cand: str = extract_query_param(raw_path, "candidate", "")
        if str_len(cand) == 0 {
            let mut b: ConduitBroker = b_in
            b.cluster = cluster_start_election(b.cluster)
            return HttpDispatchResult { broker: b, response: http_json_resp(200, cluster_status_json(b.cluster)) }
        }
        let req_term: i64 = parse_i64(extract_query_param(raw_path, "term", "1"))
        let last_seq: i64 = parse_i64(extract_query_param(raw_path, "last_seq", "0"))
        let vr: VoteReply = cluster_handle_vote_request(b_in.cluster, cand, req_term, last_seq, b_in.seq)
        let mut b: ConduitBroker = b_in
        b.cluster = vr.node
        let mut j: str = "{\"ok\":true,\"granted\":"
        j = str_concat(j, json_encode_bool(vr.granted))
        j = str_concat(j, ",\"term\":")
        j = str_concat(j, i64_to_str(vr.term))
        j = str_concat(j, ",\"reason\":")
        j = str_concat(j, json_quote(vr.reason))
        j = str_concat(j, "}")
        return HttpDispatchResult { broker: b, response: http_json_resp(200, j) }
    }

    if str_eq(path, "/cluster/vote") && str_eq(method, "POST") {
        let voter: str = extract_query_param(raw_path, "voter", "")
        let vterm: i64 = parse_i64(extract_query_param(raw_path, "term", "1"))
        let granted_s: str = extract_query_param(raw_path, "granted", "true")
        let granted: bool = str_eq(granted_s, "true") || str_eq(granted_s, "1")
        let mut b: ConduitBroker = b_in
        b.cluster = cluster_receive_vote(b.cluster, voter, vterm, granted, b.seq)
        return HttpDispatchResult { broker: b, response: http_json_resp(200, cluster_status_json(b.cluster)) }
    }

    if str_eq(path, "/export") && str_eq(method, "GET") {
        return HttpDispatchResult { broker: b_in, response: http_json_resp(200, conduit_export_json(b_in, tenant)) }
    }

    if str_eq(path, "/cluster/stepdown") && str_eq(method, "POST") {
        let new_term: i64 = parse_i64(extract_query_param(raw_path, "term", "0"))
        let new_leader: str = extract_query_param(raw_path, "leader", "")
        let mut b: ConduitBroker = b_in
        b.cluster = cluster_stepdown(b.cluster, new_term, new_leader)
        return HttpDispatchResult { broker: b, response: http_json_resp(200, cluster_status_json(b.cluster)) }
    }

    if str_eq(path, "/cluster/ack") && str_eq(method, "POST") {
        let peer: str = extract_query_param(raw_path, "peer", "")
        let pseq: i64 = parse_i64(extract_query_param(raw_path, "seq", "0"))
        let mut b: ConduitBroker = b_in
        b.cluster = cluster_ack_replica(b.cluster, peer, pseq, b.seq)
        return HttpDispatchResult { broker: b, response: http_json_resp(200, cluster_status_json(b.cluster)) }
    }

    if str_eq(path, "/metrics") && str_eq(method, "GET") {
        let prom: str = conduit_prometheus_metrics(b_in)
        return HttpDispatchResult {
            broker: b_in,
            response: http_resp(200, "text/plain; version=0.0.4", prom),
        }
    }

    if str_eq(path, "/stats") && str_eq(method, "GET") {
        let out: CqlExecResult = conduit_exec_cql(b_in, tenant, "STATS")
        return HttpDispatchResult { broker: out.broker, response: http_json_resp(out.res.status, out.res.body_json) }
    }

    if str_eq(path, "/verify") && str_eq(method, "GET") {
        let out: CqlExecResult = conduit_exec_cql(b_in, tenant, "VERIFY")
        return HttpDispatchResult { broker: out.broker, response: http_json_resp(out.res.status, out.res.body_json) }
    }

    if str_eq(path, "/compact") && str_eq(method, "POST") {
        let out: CqlExecResult = conduit_exec_cql(b_in, tenant, "COMPACT")
        return HttpDispatchResult { broker: out.broker, response: http_json_resp(out.res.status, out.res.body_json) }
    }

    if str_eq(path, "/cmd") && str_eq(method, "POST") {
        let out: CqlExecResult = conduit_exec_cql(b_in, tenant, body)
        return HttpDispatchResult { broker: out.broker, response: http_json_resp(out.res.status, out.res.body_json) }
    }

    if str_eq(path, "/alerts") && str_eq(method, "GET") {
        return HttpDispatchResult { broker: b_in, response: http_json_resp(200, conduit_dlq_alerts_json(b_in, tenant)) }
    }

    if str_eq(path, "/sweep") && str_eq(method, "POST") {
        let out: CqlExecResult = conduit_exec_cql(b_in, tenant, "SWEEP")
        return HttpDispatchResult { broker: out.broker, response: http_json_resp(out.res.status, out.res.body_json) }
    }

    if str_eq(path, "/tenant/quota") {
        if str_eq(method, "GET") {
            return HttpDispatchResult { broker: b_in, response: http_json_resp(200, conduit_tenant_quota_json(b_in, tenant)) }
        }
        if str_eq(method, "POST") {
            let max_r: i64 = parse_i64(extract_query_param(raw_path, "max_ready", "0"))
            let qr: res[ConduitBroker, str] = conduit_set_tenant_quota(b_in, tenant, max_r)
            match qr {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, conduit_tenant_quota_json(nb, tenant)) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }
        return HttpDispatchResult { broker: b_in, response: http_json_resp(405, "{\"ok\":false,\"error\":\"method not allowed\"}") }
    }

    if str_eq(path, "/cron/tick") && str_eq(method, "POST") {
        let out: CqlExecResult = conduit_exec_cql(b_in, tenant, "CRON TICK")
        return HttpDispatchResult { broker: out.broker, response: http_json_resp(out.res.status, out.res.body_json) }
    }

    if str_starts_with(path, "/queues/") {
        let rest: str = str_slice(path, 8, str_len(path))
        let slash: i64 = find_char(rest, "/", 0)
        if slash <= 0 {
            return HttpDispatchResult { broker: b_in, response: http_json_resp(400, "{\"ok\":false,\"error\":\"invalid queue route\"}") }
        }
        let queue: str = str_slice(rest, 0, slash)
        let action: str = str_slice(rest, slash + 1, str_len(rest))

        if str_eq(action, "enqueue") && str_eq(method, "POST") {
            let priority: i64 = clamp_priority(parse_i64(extract_query_param(raw_path, "priority", "5")))
            let delay_ms: i64 = parse_i64(extract_query_param(raw_path, "delay_ms", "0"))
            let retries: i64 = parse_i64(extract_query_param(raw_path, "retries", "3"))
            let idem: str = extract_query_param(raw_path, "idem", "")
            let deps_csv: str = extract_query_param(raw_path, "depends_on", "")
            let expires_in_ms: i64 = parse_i64(extract_query_param(raw_path, "expires_in_ms", "0"))
            let enq: EnqueueOutcome = conduit_enqueue_full(b_in, tenant, queue, body, priority, delay_ms, retries, idem, deps_csv, expires_in_ms)
            if str_len(enq.err) > 0 {
                let mut st_code: i64 = 400
                if str_contains(enq.err, "quota") { st_code = 429 }
                return HttpDispatchResult { broker: enq.broker, response: http_json_resp(st_code, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(enq.err)), "}")) }
            }
            let mut j: str = "{\"ok\":true,\"job_id\":"
            j = str_concat(j, json_quote(enq.job_id))
            j = str_concat(j, ",\"deduplicated\":")
            j = str_concat(j, json_encode_bool(enq.deduplicated))
            j = str_concat(j, "}")
            return HttpDispatchResult { broker: enq.broker, response: http_json_resp(200, j) }
        }

        if str_eq(action, "lease") && str_eq(method, "POST") {
            let worker: str = extract_query_param(raw_path, "worker", "http_worker")
            let ttl_ms: i64 = parse_i64(extract_query_param(raw_path, "ttl_ms", "30000"))
            let cmd: str = str_concat(str_concat(str_concat("LEASE ", queue), str_concat(" WORKER ", worker)), str_concat(" TTL ", i64_to_str(ttl_ms)))
            let out: CqlExecResult = conduit_exec_cql(b_in, tenant, cmd)
            return HttpDispatchResult { broker: out.broker, response: http_json_resp(out.res.status, out.res.body_json) }
        }

        if str_eq(action, "dlq") && str_eq(method, "GET") {
            let out: CqlExecResult = conduit_exec_cql(b_in, tenant, str_concat("DLQ LIST ", queue))
            return HttpDispatchResult { broker: out.broker, response: http_json_resp(out.res.status, out.res.body_json) }
        }

        if str_eq(action, "dlq/replay") && str_eq(method, "POST") {
            let lim: i64 = parse_i64(extract_query_param(raw_path, "limit", "0"))
            let bo: DlqReplayBatchOutcome = conduit_dlq_replay_all(b_in, tenant, queue, lim)
            if str_len(bo.err) > 0 {
                return HttpDispatchResult { broker: bo.broker, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(bo.err)), "}")) }
            }
            return HttpDispatchResult { broker: bo.broker, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"replayed\":", i64_to_str(bo.replayed)), "}")) }
        }

        if str_eq(action, "ratelimit") && str_eq(method, "POST") {
            let per_sec: i64 = parse_i64(extract_query_param(raw_path, "per_sec", "0"))
            let rr: res[ConduitBroker, str] = conduit_set_rate_limit(b_in, tenant, queue, per_sec)
            match rr {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"queue\":", json_quote(queue)), str_concat(",\"per_sec\":", str_concat(i64_to_str(per_sec), "}")))) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_eq(action, "enqueue_batch") && str_eq(method, "POST") {
            let priority: i64 = clamp_priority(parse_i64(extract_query_param(raw_path, "priority", "5")))
            let delay_ms: i64 = parse_i64(extract_query_param(raw_path, "delay_ms", "0"))
            let retries: i64 = parse_i64(extract_query_param(raw_path, "retries", "3"))
            let expires_in_ms: i64 = parse_i64(extract_query_param(raw_path, "expires_in_ms", "0"))
            let bo: BatchEnqueueOutcome = conduit_enqueue_batch(b_in, tenant, queue, body, priority, delay_ms, retries, expires_in_ms)
            if str_len(bo.err) > 0 {
                let mut st_code: i64 = 400
                if str_contains(bo.err, "quota") { st_code = 429 }
                return HttpDispatchResult { broker: bo.broker, response: http_json_resp(st_code, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(bo.err)), "}")) }
            }
            let mut j: str = "{\"ok\":true,\"count\":"
            j = str_concat(j, i64_to_str(bo.count))
            j = str_concat(j, ",\"job_ids\":")
            j = str_concat(j, bo.job_ids_json)
            j = str_concat(j, "}")
            return HttpDispatchResult { broker: bo.broker, response: http_json_resp(200, j) }
        }

        if str_eq(action, "purge") && str_eq(method, "POST") {
            let po: PurgeOutcome = conduit_purge_queue(b_in, tenant, queue)
            if str_len(po.err) > 0 {
                return HttpDispatchResult { broker: po.broker, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(po.err)), "}")) }
            }
            return HttpDispatchResult { broker: po.broker, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"purged\":", i64_to_str(po.purged)), "}")) }
        }

        if str_starts_with(action, "cancel/") && str_eq(method, "POST") {
            let jid: str = str_slice(action, 7, str_len(action))
            let reason: str = extract_query_param(raw_path, "reason", "http_cancel")
            let cr: res[ConduitBroker, str] = conduit_cancel_job(b_in, tenant, queue, jid, reason)
            match cr {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"cancelled\":", json_quote(jid)), "}")) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_starts_with(action, "progress/") && str_eq(method, "POST") {
            let jid: str = str_slice(action, 9, str_len(action))
            let worker: str = extract_query_param(raw_path, "worker", "http_worker")
            let pct: i64 = parse_i64(extract_query_param(raw_path, "pct", "0"))
            let pr: res[ConduitBroker, str] = conduit_report_progress(b_in, tenant, queue, jid, worker, pct, body)
            match pr {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"job_id\":", json_quote(jid)), str_concat(",\"pct\":", str_concat(i64_to_str(pct), "}")))) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_starts_with(action, "job/") && str_eq(method, "GET") {
            let jid: str = str_slice(action, 4, str_len(action))
            let j: str = conduit_job_inspect_json(b_in, tenant, queue, jid)
            if str_contains(j, "\"ok\":false") {
                return HttpDispatchResult { broker: b_in, response: http_json_resp(404, j) }
            }
            return HttpDispatchResult { broker: b_in, response: http_json_resp(200, j) }
        }

        if str_eq(action, "pause") && str_eq(method, "POST") {
            let pr: res[ConduitBroker, str] = conduit_pause_queue(b_in, tenant, queue)
            match pr {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"paused\":", json_quote(queue)), "}")) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_eq(action, "resume") && str_eq(method, "POST") {
            let rr: res[ConduitBroker, str] = conduit_resume_queue(b_in, tenant, queue)
            match rr {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"resumed\":", json_quote(queue)), "}")) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_eq(action, "alert") && str_eq(method, "POST") {
            let target: str = extract_query_param(raw_path, "stream", body)
            let ar: res[ConduitBroker, str] = conduit_set_dlq_alert(b_in, tenant, queue, target)
            match ar {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, conduit_dlq_alerts_json(nb, tenant)) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_eq(action, "schema") && str_eq(method, "POST") {
            let req: str = extract_query_param(raw_path, "required", body)
            let sr: res[ConduitBroker, str] = conduit_set_schema(b_in, tenant, queue, req)
            match sr {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"queue\":", json_quote(queue)), str_concat(",\"required\":", str_concat(json_quote(req), "}")))) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_starts_with(action, "dag/") && str_eq(method, "GET") {
            let jid: str = str_slice(action, 4, str_len(action))
            let j: str = conduit_dag_status_json(b_in, tenant, queue, jid)
            if str_contains(j, "\"ok\":false") {
                return HttpDispatchResult { broker: b_in, response: http_json_resp(404, j) }
            }
            return HttpDispatchResult { broker: b_in, response: http_json_resp(200, j) }
        }

        if str_starts_with(action, "extend/") && str_eq(method, "POST") {
            let jid: str = str_slice(action, 7, str_len(action))
            let worker: str = extract_query_param(raw_path, "worker", "http_worker")
            let ttl_ms: i64 = parse_i64(extract_query_param(raw_path, "ttl_ms", "30000"))
            let er: res[ConduitBroker, str] = conduit_extend_lease(b_in, tenant, queue, jid, worker, ttl_ms)
            match er {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"extended\":", json_quote(jid)), "}")) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_starts_with(action, "ack/") && str_eq(method, "POST") {
            let jid: str = str_slice(action, 4, str_len(action))
            let ar: res[ConduitBroker, str] = conduit_ack_delivery(b_in, tenant, queue, jid, extract_query_param(raw_path, "worker", ""), parse_i64(extract_query_param(raw_path, "attempt", "0")))
            match ar {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"acked\":", json_quote(jid)), "}")) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(settle_error_status(e), str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_starts_with(action, "nack/") && str_eq(method, "POST") {
            let jid: str = str_slice(action, 5, str_len(action))
            let backoff: i64 = parse_i64(extract_query_param(raw_path, "backoff_ms", "100"))
            let reason: str = extract_query_param(raw_path, "reason", "http_nack")
            let nr: res[ConduitBroker, str] = conduit_nack_delivery(b_in, tenant, queue, jid, reason, backoff, extract_query_param(raw_path, "worker", ""), parse_i64(extract_query_param(raw_path, "attempt", "0")))
            match nr {
                Ok(nb) => return HttpDispatchResult { broker: nb, response: http_json_resp(200, str_concat(str_concat("{\"ok\":true,\"nacked\":", json_quote(jid)), "}")) },
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(settle_error_status(e), str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }
    }

    if str_starts_with(path, "/streams/") {
        let rest: str = str_slice(path, 9, str_len(path))
        let slash: i64 = find_char(rest, "/", 0)
        if slash <= 0 {
            return HttpDispatchResult { broker: b_in, response: http_json_resp(400, "{\"ok\":false,\"error\":\"invalid stream route\"}") }
        }
        let stream: str = str_slice(rest, 0, slash)
        let action: str = str_slice(rest, slash + 1, str_len(rest))

        if str_eq(action, "publish") && str_eq(method, "POST") {
            let pr: res[ConduitBroker, str] = conduit_publish(b_in, tenant, stream, body)
            match pr {
                Ok(nb) => {
                    let off: i64 = nb.stream_offsets.get(scoped_stream_key(tenant, stream)).unwrap_or(0)
                    let j: str = str_concat(str_concat("{\"ok\":true,\"stream\":", json_quote(stream)), str_concat(",\"offset\":", str_concat(i64_to_str(off), "}")))
                    return HttpDispatchResult { broker: nb, response: http_json_resp(200, j) }
                }
                Err(e) => return HttpDispatchResult { broker: b_in, response: http_json_resp(400, str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(e)), "}")) },
            }
        }

        if str_eq(action, "lag") && str_eq(method, "GET") {
            let group: str = extract_query_param(raw_path, "group", "default")
            return HttpDispatchResult { broker: b_in, response: http_json_resp(200, conduit_stream_lag_json(b_in, tenant, stream, group)) }
        }

        if str_eq(action, "read") && str_eq(method, "GET") {
            let group: str = extract_query_param(raw_path, "group", "default")
            let limit: i64 = parse_i64(extract_query_param(raw_path, "limit", "50"))
            let arr: str = conduit_stream_read_json(b_in, tenant, stream, group, limit)
            let j: str = str_concat(str_concat("{\"ok\":true,\"stream\":", json_quote(stream)), str_concat(",\"events\":", str_concat(arr, "}")))
            return HttpDispatchResult { broker: b_in, response: http_json_resp(200, j) }
        }
    }

    return HttpDispatchResult {
        broker: b_in,
        response: http_json_resp(404, "{\"ok\":false,\"error\":\"route not found\"}"),
    }
}

pub struct HttpFrame {
    need_more: bool,
    total_len: i64,
    err_status: i64,
    err: str,
}

pub struct HttpReadResult {
    raw_req: str,
    err_resp: str,
}

pub fn http_max_header_bytes() -> i64 { return 65536 }
pub fn http_max_body_bytes() -> i64 { return 1048576 }

pub fn http_frame_err(status: i64, err: str) -> HttpFrame {
    return HttpFrame { need_more: false, total_len: 0, err_status: status, err: err }
}

// Decides from the bytes received so far whether `buf` holds one whole request.
pub fn http_frame(buf: str) -> HttpFrame {
    let n: i64 = str_len(buf)
    let body_start: i64 = http_body_start(buf)
    if body_start < 0 {
        if n >= http_max_header_bytes() {
            return http_frame_err(431, "request headers too large")
        }
        return HttpFrame { need_more: true, total_len: 0, err_status: 0, err: "" }
    }
    let head: str = str_slice(buf, 0, body_start)
    if str_len(http_extract_header(head, "Transfer-Encoding")) > 0 {
        return http_frame_err(411, "chunked bodies are not supported; send Content-Length")
    }
    let cl_s: str = http_extract_header(head, "Content-Length")
    if str_len(cl_s) == 0 {
        if n > body_start {
            return http_frame_err(411, "body without Content-Length")
        }
        return HttpFrame { need_more: false, total_len: body_start, err_status: 0, err: "" }
    }
    let cl: i64 = parse_i64(cl_s)
    if cl < 0 || !str_eq(i64_to_str(cl), cl_s) {
        return http_frame_err(400, "invalid Content-Length")
    }
    if cl > http_max_body_bytes() {
        return http_frame_err(413, "request body too large")
    }
    return HttpFrame { need_more: n < body_start + cl, total_len: body_start + cl, err_status: 0, err: "" }
}

pub fn http_error_body(err: str) -> str {
    return str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(err)), "}")
}

// TCP may deliver a request in any number of pieces, so read until it is whole. A request
// that never completes is refused: running it would store a truncated payload as if valid.
pub fn http_read_request(fd: i64, timeout_ms: i64) -> HttpReadResult
    uses [Clock, Net.Listen]
{
    let deadline: i64 = clock_now_ms() + timeout_ms
    let mut buf: str = ""
    let mut reading: bool = true
    while reading {
        let chunk: str = reactor_recv_nb(fd, 65536)
        if str_len(chunk) == 0 {
            reading = false
        } else {
            buf = str_concat(buf, chunk)
            let fr: HttpFrame = http_frame(buf)
            if fr.err_status > 0 {
                return HttpReadResult { raw_req: "", err_resp: http_json_resp(fr.err_status, http_error_body(fr.err)) }
            }
            if !fr.need_more {
                return HttpReadResult { raw_req: str_slice(buf, 0, fr.total_len), err_resp: "" }
            }
            if clock_now_ms() >= deadline { reading = false }
        }
    }
    if str_len(buf) == 0 {
        return HttpReadResult { raw_req: "", err_resp: "" }
    }
    return HttpReadResult { raw_req: "", err_resp: http_json_resp(408, http_error_body("incomplete request")) }
}

pub fn http_should_keep_alive(raw_req: str) -> bool {
    let conn: str = ascii_lower(http_extract_header(raw_req, "Connection"))
    if str_contains(conn, "close") {
        return false
    }
    let crlf: i64 = find_char(raw_req, "\n", 0)
    let first_line: str = if crlf > 0 { str_slice(raw_req, 0, crlf) } else { raw_req }
    if str_contains(first_line, "HTTP/1.0") {
        return str_contains(conn, "keep-alive")
    }
    return true
}

pub fn http_apply_connection_header(resp: str, keep_alive: bool) -> str {
    if !keep_alive {
        return resp
    }
    let marker: str = "\r\nConnection: close\r\n\r\n"
    let n: i64 = str_len(resp)
    let mlen: i64 = str_len(marker)
    let mut i: i64 = 0
    while i + mlen <= n {
        if str_eq(str_slice(resp, i, i + mlen), marker) {
            let head: str = str_slice(resp, 0, i)
            let tail: str = str_slice(resp, i + mlen, n)
            return str_concat(str_concat(head, "\r\nConnection: keep-alive\r\nKeep-Alive: timeout=1, max=64\r\n\r\n"), tail)
        }
        i = i + 1
    }
    return resp
}

pub fn conduit_serve(b_in: ConduitBroker, host: str, port: i64, max_reqs: i64, timeout_ms: i64, auth_token: str) -> res[i64, str]
    uses [IO, FS.Read, FS.Write, Clock, Net.Listen]
{
    let mut b: ConduitBroker = b_in
    let listen_fd: i64 = tcp_listen_addr(host, port)
    if listen_fd < 0 {
        return Err("failed to bind TCP listener")
    }
    let bound_port: i64 = tcp_listen_port(listen_fd)
    print(str_concat(str_concat("Conduit HTTP/1.1 listening on http://", host), str_concat(":", i64_to_str(bound_port))))
    let mut served: i64 = 0
    let mut running: bool = true
    let max_ka_reqs: i64 = 64
    let ka_idle_ms: i64 = if timeout_ms < 25 { timeout_ms } else { 25 }
    while running {
        let cli_fd: i64 = tcp_accept_timeout(listen_fd, timeout_ms)
        if cli_fd >= 0 {
            let _rc0: i64 = http_set_sock_timeouts(cli_fd, timeout_ms, timeout_ms)
            let mut conn_reqs: i64 = 0
            let mut keep_alive: bool = true
            while keep_alive && conn_reqs < max_ka_reqs {
                let req_timeout: i64 = if conn_reqs > 0 { ka_idle_ms } else { timeout_ms }
                if conn_reqs > 0 {
                    let _rck: i64 = http_set_sock_timeouts(cli_fd, ka_idle_ms, timeout_ms)
                }
                let rr: HttpReadResult = http_read_request(cli_fd, req_timeout)
                let raw_req: str = rr.raw_req
                if str_len(rr.err_resp) > 0 {
                    let _we: res[i64, str] = tcp_write_all_timeout(cli_fd, rr.err_resp, timeout_ms)
                    served = served + 1
                    keep_alive = false
                } else {
                    if str_len(raw_req) == 0 {
                        keep_alive = false
                    } else {
                        let disp: HttpDispatchResult = conduit_http_dispatch_auth(b, raw_req, auth_token)
                        b = disp.broker
                        let next_served: i64 = served + 1
                        let next_conn_reqs: i64 = conn_reqs + 1
                        let can_continue: bool = http_should_keep_alive(raw_req) && next_conn_reqs < max_ka_reqs && (max_reqs <= 0 || next_served < max_reqs)
                        let out_resp: str = http_apply_connection_header(disp.response, can_continue)
                        let wr: res[i64, str] = tcp_write_all_timeout(cli_fd, out_resp, timeout_ms)
                        served = next_served
                        conn_reqs = next_conn_reqs
                        match wr {
                            Ok(_) => { keep_alive = can_continue }
                            Err(_) => { keep_alive = false }
                        }
                    }
                }
            }
            tcp_close(cli_fd)
        }
        if max_reqs > 0 && served >= max_reqs {
            running = false
        }
    }
    tcp_close(listen_fd)
    return Ok(served)
}
