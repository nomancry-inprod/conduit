mod cql

import types
import merkle
import engine
import cluster

// ConduitQL Command Parser & Dispatcher.
// Scoped to [FS.Read, FS.Write, Clock] — zero network capabilities.

pub struct CqlExecResult {
    broker: ConduitBroker,
    res: CmdResult,
}

pub fn cql_ok(status: i64, body_json: str) -> CmdResult {
    return CmdResult { ok: true, status: status, body_json: body_json, err: "" }
}

pub fn cql_err(status: i64, msg: str) -> CmdResult {
    let body: str = str_concat(str_concat("{\"ok\":false,\"error\":", json_quote(msg)), "}")
    return CmdResult { ok: false, status: status, body_json: body, err: msg }
}

pub fn next_tok_end(s: str, start: i64) -> i64 {
    let n: i64 = str_len(s)
    let mut i: i64 = start
    while i < n && !str_eq(str_slice(s, i, i + 1), " ") && !str_eq(str_slice(s, i, i + 1), "\t") {
        i = i + 1
    }
    return i
}

pub fn skip_ws(s: str, start: i64) -> i64 {
    let n: i64 = str_len(s)
    let mut i: i64 = start
    while i < n && (str_eq(str_slice(s, i, i + 1), " ") || str_eq(str_slice(s, i, i + 1), "\t")) {
        i = i + 1
    }
    return i
}

pub fn tok_at(s: str, idx: i64) -> str {
    let n: i64 = str_len(s)
    let mut pos: i64 = skip_ws(s, 0)
    let mut cur: i64 = 0
    while pos < n {
        let end: i64 = next_tok_end(s, pos)
        if cur == idx {
            return str_slice(s, pos, end)
        }
        pos = skip_ws(s, end)
        cur = cur + 1
    }
    return ""
}

pub fn rest_after_keyword(s: str, kw: str) -> str {
    let needle: str = str_concat(str_concat(" ", kw), " ")
    let n: i64 = str_len(s)
    let kn: i64 = str_len(needle)
    let mut i: i64 = 0
    while i + kn <= n {
        if str_eq(str_slice(s, i, i + kn), needle) {
            return str_slice(s, i + kn, n)
        }
        i = i + 1
    }
    return ""
}

pub fn rest_after_tok(s: str, idx: i64) -> str {
    let n: i64 = str_len(s)
    let mut pos: i64 = skip_ws(s, 0)
    let mut cur: i64 = 0
    while pos < n {
        let end: i64 = next_tok_end(s, pos)
        if cur == idx {
            let nxt: i64 = skip_ws(s, end)
            if nxt >= n { return "" }
            return str_slice(s, nxt, n)
        }
        pos = skip_ws(s, end)
        cur = cur + 1
    }
    return ""
}

// Value of `<name> <value>` among the options after the job id. Stops at REASON,
// whose free text may contain any word.
pub fn option_after(cmd: str, name: str) -> str {
    let mut ti: i64 = 2
    while str_len(tok_at(cmd, ti)) > 0 && !str_eq(tok_at(cmd, ti), "REASON") {
        if str_eq(tok_at(cmd, ti), name) {
            return tok_at(cmd, ti + 1)
        }
        ti = ti + 1
    }
    return ""
}

pub fn settle_error_status(err: str) -> i64 {
    if str_contains(err, "lease") { return 409 }
    return 404
}

pub fn conduit_exec_cql(b_in: ConduitBroker, tenant: str, raw_cmd: str) -> CqlExecResult
    uses [FS.Read, FS.Write, Clock]
{
    let cmd: str = str_trim(raw_cmd)
    if str_len(cmd) == 0 {
        return CqlExecResult { broker: b_in, res: cql_err(400, "empty command") }
    }
    let op: str = tok_at(cmd, 0)

    if str_eq(op, "STATS") {
        let st: BrokerStats = conduit_stats(b_in)
        let mut j: str = "{\"ok\":true,\"seq\":"
        j = str_concat(j, i64_to_str(st.seq))
        j = str_concat(j, ",\"ready_jobs\":")
        j = str_concat(j, i64_to_str(st.ready_jobs))
        j = str_concat(j, ",\"leased_jobs\":")
        j = str_concat(j, i64_to_str(st.leased_jobs))
        j = str_concat(j, ",\"done_jobs\":")
        j = str_concat(j, i64_to_str(st.done_jobs))
        j = str_concat(j, ",\"dlq_jobs\":")
        j = str_concat(j, i64_to_str(st.dlq_jobs))
        j = str_concat(j, ",\"stream_events\":")
        j = str_concat(j, i64_to_str(st.stream_events))
        j = str_concat(j, ",\"cron_jobs\":")
        j = str_concat(j, i64_to_str(st.cron_jobs))
        j = str_concat(j, ",\"wal_frames\":")
        j = str_concat(j, i64_to_str(st.wal_frames))
        j = str_concat(j, ",\"merkle_root\":")
        j = str_concat(j, json_quote(st.merkle_root))
        j = str_concat(j, "}")
        return CqlExecResult { broker: b_in, res: cql_ok(200, j) }
    }

    if str_eq(op, "VERIFY") {
        let vr: VerifyResult = conduit_verify_on_disk(b_in)
        if !vr.ok {
            return CqlExecResult { broker: b_in, res: cql_err(500, vr.err) }
        }
        let mut j: str = "{\"ok\":true,\"checked_frames\":"
        j = str_concat(j, i64_to_str(vr.checked_frames))
        j = str_concat(j, ",\"merkle_root\":")
        j = str_concat(j, json_quote(vr.merkle_root))
        j = str_concat(j, "}")
        return CqlExecResult { broker: b_in, res: cql_ok(200, j) }
    }

    if str_eq(op, "PROOF") {
        let seq_num: i64 = parse_i64(tok_at(cmd, 1))
        let idx: i64 = seq_num - b_in.base_seq - 1
        let proof: str = conduit_merkle_proof(b_in.leaves_nl, idx)
        if str_len(proof) == 0 {
            return CqlExecResult { broker: b_in, res: cql_err(404, "sequence not in active WAL") }
        }
        let leaf: str = nl_at(b_in.leaves_nl, idx)
        let root: str = conduit_merkle_current_root(b_in)
        let valid: bool = conduit_merkle_verify(root, leaf, proof)
        let mut j: str = "{\"ok\":true,\"seq\":"
        j = str_concat(j, i64_to_str(seq_num))
        j = str_concat(j, ",\"leaf\":")
        j = str_concat(j, json_quote(leaf))
        j = str_concat(j, ",\"root\":")
        j = str_concat(j, json_quote(root))
        j = str_concat(j, ",\"verified\":")
        j = str_concat(j, json_encode_bool(valid))
        j = str_concat(j, "}")
        return CqlExecResult { broker: b_in, res: cql_ok(200, j) }
    }

    if str_eq(op, "COMPACT") {
        let cr: res[ConduitBroker, str] = conduit_compact(b_in)
        match cr {
            Ok(nb) => {
                let mut j: str = "{\"ok\":true,\"compacted_seq\":"
                j = str_concat(j, i64_to_str(nb.base_seq))
                j = str_concat(j, ",\"merkle_root\":")
                j = str_concat(j, json_quote(nb.base_root))
                j = str_concat(j, "}")
                return CqlExecResult { broker: nb, res: cql_ok(200, j) }
            }
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(500, e) },
        }
    }

    if str_eq(op, "ENQUEUE") {
        let queue: str = tok_at(cmd, 1)
        if str_len(queue) == 0 {
            return CqlExecResult { broker: b_in, res: cql_err(400, "missing queue name") }
        }
        let mut delay_ms: i64 = 0
        let mut max_retries: i64 = 3
        let mut priority: i64 = 5
        let mut idem_key: str = ""
        let mut deps_csv: str = ""
        let mut expires_in_ms: i64 = 0
        let mut payload: str = rest_after_keyword(cmd, "PAYLOAD")
        let mut ti: i64 = 2
        let mut stop_opts: bool = false
        while !stop_opts {
            let t: str = tok_at(cmd, ti)
            if str_len(t) == 0 || str_eq(t, "PAYLOAD") {
                stop_opts = true
            } else {
                if str_eq(t, "DELAY") {
                    delay_ms = parse_i64(tok_at(cmd, ti + 1))
                    ti = ti + 2
                } else {
                    if str_eq(t, "RETRIES") {
                        max_retries = parse_i64(tok_at(cmd, ti + 1))
                        ti = ti + 2
                    } else {
                        if str_eq(t, "PRIORITY") {
                            priority = clamp_priority(parse_i64(tok_at(cmd, ti + 1)))
                            ti = ti + 2
                        } else {
                            if str_eq(t, "IDEM") {
                                idem_key = tok_at(cmd, ti + 1)
                                ti = ti + 2
                            } else {
                                if str_eq(t, "DEPENDS_ON") {
                                    deps_csv = tok_at(cmd, ti + 1)
                                    ti = ti + 2
                                } else {
                                    if str_eq(t, "EXPIRES_IN") {
                                        expires_in_ms = parse_i64(tok_at(cmd, ti + 1))
                                        ti = ti + 2
                                    } else {
                                        if str_len(payload) == 0 {
                                            payload = rest_after_tok(cmd, ti - 1)
                                        }
                                        stop_opts = true
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        let enq: EnqueueOutcome = conduit_enqueue_full(b_in, tenant, queue, payload, priority, delay_ms, max_retries, idem_key, deps_csv, expires_in_ms)
        if str_len(enq.err) > 0 {
            let mut st_code: i64 = 400
            if str_contains(enq.err, "quota") { st_code = 429 }
            return CqlExecResult { broker: enq.broker, res: cql_err(st_code, enq.err) }
        }
        let mut j: str = "{\"ok\":true,\"job_id\":"
        j = str_concat(j, json_quote(enq.job_id))
        j = str_concat(j, ",\"queue\":")
        j = str_concat(j, json_quote(queue))
        j = str_concat(j, ",\"deduplicated\":")
        j = str_concat(j, json_encode_bool(enq.deduplicated))
        j = str_concat(j, "}")
        return CqlExecResult { broker: enq.broker, res: cql_ok(200, j) }
    }

    if str_eq(op, "LEASE") {
        let queue: str = tok_at(cmd, 1)
        let mut worker: str = "worker_default"
        let mut ttl_ms: i64 = 30000
        let mut ti: i64 = 2
        while str_len(tok_at(cmd, ti)) > 0 {
            let t: str = tok_at(cmd, ti)
            if str_eq(t, "WORKER") {
                worker = tok_at(cmd, ti + 1)
                ti = ti + 2
            } else {
                if str_eq(t, "TTL") {
                    ttl_ms = parse_i64(tok_at(cmd, ti + 1))
                    ti = ti + 2
                } else {
                    ti = ti + 1
                }
            }
        }
        let out: LeaseOutcome = conduit_lease_open(b_in, tenant, queue, worker, ttl_ms)
        if out.info.paused {
            return CqlExecResult { broker: out.broker, res: cql_err(503, "queue is paused") }
        }
        if out.info.throttled {
            return CqlExecResult { broker: out.broker, res: cql_err(429, "rate limit exceeded") }
        }
        if !out.info.found {
            return CqlExecResult { broker: out.broker, res: cql_ok(200, "{\"ok\":true,\"found\":false}") }
        }
        let mut j: str = "{\"ok\":true,\"found\":true,\"job_id\":"
        j = str_concat(j, json_quote(out.info.job_id))
        j = str_concat(j, ",\"queue\":")
        j = str_concat(j, json_quote(out.info.queue))
        j = str_concat(j, ",\"worker\":")
        j = str_concat(j, json_quote(out.info.worker_id))
        j = str_concat(j, ",\"attempt\":")
        j = str_concat(j, i64_to_str(out.info.attempt))
        j = str_concat(j, ",\"priority\":")
        j = str_concat(j, i64_to_str(out.info.priority))
        j = str_concat(j, ",\"payload\":")
        j = str_concat(j, json_quote(out.info.payload))
        j = str_concat(j, "}")
        return CqlExecResult { broker: out.broker, res: cql_ok(200, j) }
    }

    if str_eq(op, "ACK") {
        let jid: str = tok_at(cmd, 1)
        let ar: res[ConduitBroker, str] = conduit_ack_delivery(b_in, tenant, "", jid, option_after(cmd, "WORKER"), parse_i64(option_after(cmd, "ATTEMPT")))
        match ar {
            Ok(nb) => {
                let j: str = str_concat(str_concat("{\"ok\":true,\"acked\":", json_quote(jid)), "}")
                return CqlExecResult { broker: nb, res: cql_ok(200, j) }
            }
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(settle_error_status(e), e) },
        }
    }

    if str_eq(op, "NACK") {
        let jid: str = tok_at(cmd, 1)
        let mut backoff_ms: i64 = 100
        let mut reason: str = rest_after_keyword(cmd, "REASON")
        if str_len(reason) == 0 {
            reason = "worker_nack"
        }
        let mut ti: i64 = 2
        while str_len(tok_at(cmd, ti)) > 0 {
            let t: str = tok_at(cmd, ti)
            if str_eq(t, "BACKOFF") {
                backoff_ms = parse_i64(tok_at(cmd, ti + 1))
                ti = ti + 2
            } else {
                ti = ti + 1
            }
        }
        let nr: res[ConduitBroker, str] = conduit_nack_delivery(b_in, tenant, "", jid, reason, backoff_ms, option_after(cmd, "WORKER"), parse_i64(option_after(cmd, "ATTEMPT")))
        match nr {
            Ok(nb) => {
                let j: str = str_concat(str_concat("{\"ok\":true,\"nacked\":", json_quote(jid)), "}")
                return CqlExecResult { broker: nb, res: cql_ok(200, j) }
            }
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(settle_error_status(e), e) },
        }
    }

    if str_eq(op, "DLQ") {
        let sub: str = tok_at(cmd, 1)
        let queue: str = tok_at(cmd, 2)
        if str_eq(sub, "LIST") {
            let arr: str = conduit_dlq_list_json(b_in, tenant, queue)
            let j: str = str_concat(str_concat("{\"ok\":true,\"queue\":", json_quote(queue)), str_concat(",\"dlq\":", str_concat(arr, "}")))
            return CqlExecResult { broker: b_in, res: cql_ok(200, j) }
        }
        if str_eq(sub, "REPLAY") {
            let jid: str = tok_at(cmd, 3)
            if str_len(jid) == 0 || str_eq(jid, "ALL") {
                let mut lim: i64 = 0
                if str_eq(tok_at(cmd, 4), "LIMIT") {
                    lim = parse_i64(tok_at(cmd, 5))
                }
                let bo: DlqReplayBatchOutcome = conduit_dlq_replay_all(b_in, tenant, queue, lim)
                if str_len(bo.err) > 0 {
                    return CqlExecResult { broker: bo.broker, res: cql_err(400, bo.err) }
                }
                let j: str = str_concat(str_concat("{\"ok\":true,\"replayed\":", i64_to_str(bo.replayed)), "}")
                return CqlExecResult { broker: bo.broker, res: cql_ok(200, j) }
            }
            let rr: res[ConduitBroker, str] = conduit_dlq_replay(b_in, tenant, queue, jid)
            match rr {
                Ok(nb) => {
                    let j: str = str_concat(str_concat("{\"ok\":true,\"replayed\":", json_quote(jid)), "}")
                    return CqlExecResult { broker: nb, res: cql_ok(200, j) }
                }
                Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
            }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected DLQ LIST or DLQ REPLAY") }
    }

    if str_eq(op, "PUBLISH") {
        let stream: str = tok_at(cmd, 1)
        let payload: str = rest_after_tok(cmd, 1)
        let pr: res[ConduitBroker, str] = conduit_publish(b_in, tenant, stream, payload)
        match pr {
            Ok(nb) => {
                let skey: str = scoped_stream_key(tenant, stream)
                let off: i64 = nb.stream_offsets.get(skey).unwrap_or(0)
                let mut j: str = "{\"ok\":true,\"stream\":"
                j = str_concat(j, json_quote(stream))
                j = str_concat(j, ",\"offset\":")
                j = str_concat(j, i64_to_str(off))
                j = str_concat(j, "}")
                return CqlExecResult { broker: nb, res: cql_ok(200, j) }
            }
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
        }
    }

    if str_eq(op, "SUBSCRIBE") {
        let stream: str = tok_at(cmd, 1)
        let mut group: str = "default"
        let mut limit: i64 = 50
        let mut ti: i64 = 2
        while str_len(tok_at(cmd, ti)) > 0 {
            let t: str = tok_at(cmd, ti)
            if str_eq(t, "GROUP") {
                group = tok_at(cmd, ti + 1)
                ti = ti + 2
            } else {
                if str_eq(t, "LIMIT") {
                    limit = parse_i64(tok_at(cmd, ti + 1))
                    ti = ti + 2
                } else {
                    ti = ti + 1
                }
            }
        }
        let arr: str = conduit_stream_read_json(b_in, tenant, stream, group, limit)
        let mut j: str = "{\"ok\":true,\"stream\":"
        j = str_concat(j, json_quote(stream))
        j = str_concat(j, ",\"group\":")
        j = str_concat(j, json_quote(group))
        j = str_concat(j, ",\"events\":")
        j = str_concat(j, arr)
        j = str_concat(j, "}")
        return CqlExecResult { broker: b_in, res: cql_ok(200, j) }
    }

    if str_eq(op, "COMMIT") {
        let stream: str = tok_at(cmd, 1)
        let mut group: str = "default"
        let mut offset: i64 = 0
        let mut ti: i64 = 2
        while str_len(tok_at(cmd, ti)) > 0 {
            let t: str = tok_at(cmd, ti)
            if str_eq(t, "GROUP") {
                group = tok_at(cmd, ti + 1)
                ti = ti + 2
            } else {
                if str_eq(t, "OFFSET") {
                    offset = parse_i64(tok_at(cmd, ti + 1))
                    ti = ti + 2
                } else {
                    ti = ti + 1
                }
            }
        }
        let cr: res[ConduitBroker, str] = conduit_stream_commit(b_in, tenant, stream, group, offset)
        match cr {
            Ok(nb) => {
                let mut j: str = "{\"ok\":true,\"stream\":"
                j = str_concat(j, json_quote(stream))
                j = str_concat(j, ",\"group\":")
                j = str_concat(j, json_quote(group))
                j = str_concat(j, ",\"offset\":")
                j = str_concat(j, i64_to_str(offset))
                j = str_concat(j, "}")
                return CqlExecResult { broker: nb, res: cql_ok(200, j) }
            }
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
        }
    }

    if str_eq(op, "CRON") {
        let sub: str = tok_at(cmd, 1)
        if str_eq(sub, "ADD") {
            let name: str = tok_at(cmd, 2)
            let mut interval_ms: i64 = 60000
            let mut queue: str = "default"
            let payload: str = rest_after_keyword(cmd, "PAYLOAD")
            let mut ti: i64 = 3
            while str_len(tok_at(cmd, ti)) > 0 {
                let t: str = tok_at(cmd, ti)
                if str_eq(t, "EVERY") {
                    interval_ms = parse_i64(tok_at(cmd, ti + 1))
                    ti = ti + 2
                } else {
                    if str_eq(t, "QUEUE") {
                        queue = tok_at(cmd, ti + 1)
                        ti = ti + 2
                    } else {
                        ti = ti + 1
                    }
                }
            }
            let ar: res[ConduitBroker, str] = conduit_cron_add(b_in, tenant, name, queue, interval_ms, payload)
            match ar {
                Ok(nb) => {
                    let mut j: str = "{\"ok\":true,\"cron\":"
                    j = str_concat(j, json_quote(name))
                    j = str_concat(j, ",\"queue\":")
                    j = str_concat(j, json_quote(queue))
                    j = str_concat(j, ",\"interval_ms\":")
                    j = str_concat(j, i64_to_str(interval_ms))
                    j = str_concat(j, "}")
                    return CqlExecResult { broker: nb, res: cql_ok(200, j) }
                }
                Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
            }
        }
        if str_eq(sub, "TICK") {
            let to: CronTickOutcome = conduit_cron_tick(b_in, tenant)
            if str_len(to.err) > 0 {
                return CqlExecResult { broker: to.broker, res: cql_err(500, to.err) }
            }
            let j: str = str_concat(str_concat("{\"ok\":true,\"fired\":", i64_to_str(to.fired)), "}")
            return CqlExecResult { broker: to.broker, res: cql_ok(200, j) }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected CRON ADD or CRON TICK") }
    }

    if str_eq(op, "REPLICATE") {
        let kw: str = tok_at(cmd, 1)
        let mut since: i64 = 0
        if str_eq(kw, "FROM") {
            since = parse_i64(tok_at(cmd, 2))
        } else {
            since = parse_i64(kw)
        }
        let rr: res[str, str] = conduit_replicate_from(b_in, since)
        match rr {
            Ok(chunk) => {
                let mut j: str = "{\"ok\":true,\"since\":"
                j = str_concat(j, i64_to_str(since))
                j = str_concat(j, ",\"bytes\":")
                j = str_concat(j, i64_to_str(str_len(chunk)))
                j = str_concat(j, ",\"wal_chunk\":")
                j = str_concat(j, json_quote(chunk))
                j = str_concat(j, "}")
                return CqlExecResult { broker: b_in, res: cql_ok(200, j) }
            }
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(500, e) },
        }
    }

    if str_eq(op, "EXTEND") {
        let queue: str = tok_at(cmd, 1)
        let jid: str = tok_at(cmd, 2)
        let mut worker: str = "worker_default"
        let mut ttl_ms: i64 = 30000
        let mut ti: i64 = 3
        while str_len(tok_at(cmd, ti)) > 0 {
            let t: str = tok_at(cmd, ti)
            if str_eq(t, "WORKER") {
                worker = tok_at(cmd, ti + 1)
                ti = ti + 2
            } else {
                if str_eq(t, "TTL") {
                    ttl_ms = parse_i64(tok_at(cmd, ti + 1))
                    ti = ti + 2
                } else {
                    ti = ti + 1
                }
            }
        }
        let er: res[ConduitBroker, str] = conduit_extend_lease(b_in, tenant, queue, jid, worker, ttl_ms)
        match er {
            Ok(nb) => {
                let j: str = str_concat(str_concat("{\"ok\":true,\"extended\":", json_quote(jid)), str_concat(",\"ttl_ms\":", str_concat(i64_to_str(ttl_ms), "}")))
                return CqlExecResult { broker: nb, res: cql_ok(200, j) }
            }
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
        }
    }

    if str_eq(op, "RATE") {
        let sub: str = tok_at(cmd, 1)
        if !str_eq(sub, "LIMIT") {
            return CqlExecResult { broker: b_in, res: cql_err(400, "expected RATE LIMIT <queue> <per_sec>") }
        }
        let queue: str = tok_at(cmd, 2)
        let per_sec: i64 = parse_i64(tok_at(cmd, 3))
        let rr: res[ConduitBroker, str] = conduit_set_rate_limit(b_in, tenant, queue, per_sec)
        match rr {
            Ok(nb) => {
                let j: str = str_concat(str_concat("{\"ok\":true,\"queue\":", json_quote(queue)), str_concat(",\"per_sec\":", str_concat(i64_to_str(per_sec), "}")))
                return CqlExecResult { broker: nb, res: cql_ok(200, j) }
            }
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
        }
    }

    if str_eq(op, "CANCEL") {
        let queue: str = tok_at(cmd, 1)
        let jid: str = tok_at(cmd, 2)
        let mut reason: str = rest_after_keyword(cmd, "REASON")
        if str_len(reason) == 0 { reason = "user_cancel" }
        let cr: res[ConduitBroker, str] = conduit_cancel_job(b_in, tenant, queue, jid, reason)
        match cr {
            Ok(nb) => return CqlExecResult { broker: nb, res: cql_ok(200, str_concat(str_concat("{\"ok\":true,\"cancelled\":", json_quote(jid)), "}")) },
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
        }
    }

    if str_eq(op, "PURGE") {
        let queue: str = tok_at(cmd, 1)
        let po: PurgeOutcome = conduit_purge_queue(b_in, tenant, queue)
        if str_len(po.err) > 0 {
            return CqlExecResult { broker: po.broker, res: cql_err(400, po.err) }
        }
        return CqlExecResult { broker: po.broker, res: cql_ok(200, str_concat(str_concat("{\"ok\":true,\"purged\":", i64_to_str(po.purged)), "}")) }
    }

    if str_eq(op, "PROGRESS") {
        let queue: str = tok_at(cmd, 1)
        let jid: str = tok_at(cmd, 2)
        let mut worker: str = "worker_default"
        let mut pct: i64 = 0
        let note: str = rest_after_keyword(cmd, "NOTE")
        let mut ti: i64 = 3
        while str_len(tok_at(cmd, ti)) > 0 {
            let t: str = tok_at(cmd, ti)
            if str_eq(t, "WORKER") {
                worker = tok_at(cmd, ti + 1)
                ti = ti + 2
            } else {
                if str_eq(t, "PCT") {
                    pct = parse_i64(tok_at(cmd, ti + 1))
                    ti = ti + 2
                } else {
                    ti = ti + 1
                }
            }
        }
        let pr: res[ConduitBroker, str] = conduit_report_progress(b_in, tenant, queue, jid, worker, pct, note)
        match pr {
            Ok(nb) => return CqlExecResult { broker: nb, res: cql_ok(200, str_concat(str_concat("{\"ok\":true,\"job_id\":", json_quote(jid)), str_concat(",\"pct\":", str_concat(i64_to_str(pct), "}")))) },
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
        }
    }

    if str_eq(op, "JOB") {
        let sub: str = tok_at(cmd, 1)
        if str_eq(sub, "INSPECT") {
            let queue: str = tok_at(cmd, 2)
            let jid: str = tok_at(cmd, 3)
            let j: str = conduit_job_inspect_json(b_in, tenant, queue, jid)
            if str_contains(j, "\"ok\":false") {
                return CqlExecResult { broker: b_in, res: CmdResult { ok: false, status: 404, body_json: j, err: "job not found" } }
            }
            return CqlExecResult { broker: b_in, res: cql_ok(200, j) }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected JOB INSPECT <queue> <job_id>") }
    }

    if str_eq(op, "PAUSE") {
        let queue: str = tok_at(cmd, 1)
        let pr: res[ConduitBroker, str] = conduit_pause_queue(b_in, tenant, queue)
        match pr {
            Ok(nb) => return CqlExecResult { broker: nb, res: cql_ok(200, str_concat(str_concat("{\"ok\":true,\"paused\":", json_quote(queue)), "}")) },
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
        }
    }

    if str_eq(op, "RESUME") {
        let queue: str = tok_at(cmd, 1)
        let rr: res[ConduitBroker, str] = conduit_resume_queue(b_in, tenant, queue)
        match rr {
            Ok(nb) => return CqlExecResult { broker: nb, res: cql_ok(200, str_concat(str_concat("{\"ok\":true,\"resumed\":", json_quote(queue)), "}")) },
            Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
        }
    }

    if str_eq(op, "SCHEMA") {
        let sub: str = tok_at(cmd, 1)
        if str_eq(sub, "SET") {
            let queue: str = tok_at(cmd, 2)
            let req: str = rest_after_keyword(cmd, "REQUIRED")
            let sr: res[ConduitBroker, str] = conduit_set_schema(b_in, tenant, queue, req)
            match sr {
                Ok(nb) => return CqlExecResult { broker: nb, res: cql_ok(200, str_concat(str_concat("{\"ok\":true,\"queue\":", json_quote(queue)), str_concat(",\"required\":", str_concat(json_quote(req), "}")))) },
                Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
            }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected SCHEMA SET <queue> REQUIRED <f1,f2>") }
    }

    if str_eq(op, "STREAM") {
        let sub: str = tok_at(cmd, 1)
        if str_eq(sub, "RETENTION") {
            let stream: str = tok_at(cmd, 2)
            let keep: i64 = parse_i64(tok_at(cmd, 3))
            let sr: res[ConduitBroker, str] = conduit_set_stream_retention(b_in, tenant, stream, keep)
            match sr {
                Ok(nb) => return CqlExecResult { broker: nb, res: cql_ok(200, str_concat(str_concat("{\"ok\":true,\"stream\":", json_quote(stream)), str_concat(",\"max_events\":", str_concat(i64_to_str(keep), "}")))) },
                Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
            }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected STREAM RETENTION <stream> <max_events>") }
    }

    if str_eq(op, "SWEEP") {
        let sw: SweepOutcome = conduit_sweep_expired(b_in, tenant)
        if str_len(sw.err) > 0 {
            return CqlExecResult { broker: sw.broker, res: cql_err(500, sw.err) }
        }
        return CqlExecResult { broker: sw.broker, res: cql_ok(200, str_concat(str_concat("{\"ok\":true,\"expired\":", i64_to_str(sw.expired)), "}")) }
    }

    if str_eq(op, "DAG") {
        let sub: str = tok_at(cmd, 1)
        if str_eq(sub, "STATUS") {
            let queue: str = tok_at(cmd, 2)
            let jid: str = tok_at(cmd, 3)
            let j: str = conduit_dag_status_json(b_in, tenant, queue, jid)
            if str_contains(j, "\"ok\":false") {
                return CqlExecResult { broker: b_in, res: CmdResult { ok: false, status: 404, body_json: j, err: "job not found" } }
            }
            return CqlExecResult { broker: b_in, res: cql_ok(200, j) }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected DAG STATUS <queue> <job_id>") }
    }

    if str_eq(op, "QUOTA") {
        let sub: str = tok_at(cmd, 1)
        if str_eq(sub, "SET") {
            let lim: i64 = parse_i64(tok_at(cmd, 2))
            let qr: res[ConduitBroker, str] = conduit_set_tenant_quota(b_in, tenant, lim)
            match qr {
                Ok(nb) => return CqlExecResult { broker: nb, res: cql_ok(200, conduit_tenant_quota_json(nb, tenant)) },
                Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
            }
        }
        if str_eq(sub, "GET") {
            return CqlExecResult { broker: b_in, res: cql_ok(200, conduit_tenant_quota_json(b_in, tenant)) }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected QUOTA SET <max_ready> or QUOTA GET") }
    }

    if str_eq(op, "ALERT") {
        let sub: str = tok_at(cmd, 1)
        if str_eq(sub, "SET") {
            let queue: str = tok_at(cmd, 2)
            let stream: str = tok_at(cmd, 3)
            let ar: res[ConduitBroker, str] = conduit_set_dlq_alert(b_in, tenant, queue, stream)
            match ar {
                Ok(nb) => return CqlExecResult { broker: nb, res: cql_ok(200, conduit_dlq_alerts_json(nb, tenant)) },
                Err(e) => return CqlExecResult { broker: b_in, res: cql_err(400, e) },
            }
        }
        if str_eq(sub, "LIST") {
            return CqlExecResult { broker: b_in, res: cql_ok(200, conduit_dlq_alerts_json(b_in, tenant)) }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected ALERT SET <queue> <stream> or ALERT LIST") }
    }

    if str_eq(op, "LAG") {
        let stream: str = tok_at(cmd, 1)
        let mut group: str = "default"
        if str_eq(tok_at(cmd, 2), "GROUP") {
            group = tok_at(cmd, 3)
        }
        return CqlExecResult { broker: b_in, res: cql_ok(200, conduit_stream_lag_json(b_in, tenant, stream, group)) }
    }

    if str_eq(op, "EXPORT") {
        return CqlExecResult { broker: b_in, res: cql_ok(200, conduit_export_json(b_in, tenant)) }
    }

    if str_eq(op, "CLUSTER") {
        let sub: str = tok_at(cmd, 1)
        if str_eq(sub, "STATUS") {
            return CqlExecResult { broker: b_in, res: cql_ok(200, cluster_status_json(b_in.cluster)) }
        }
        return CqlExecResult { broker: b_in, res: cql_err(400, "expected CLUSTER STATUS") }
    }

    return CqlExecResult { broker: b_in, res: cql_err(400, str_concat("unknown command: ", op)) }
}
