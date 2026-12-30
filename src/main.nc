mod main

import types
import merkle
import log_codec
import crypto_at_rest
import client
import engine
import cql
import server
import reflex_ctrl
import cluster

// Conduit — Zero-Panic, Capability-Bounded, Linear-Lease Durable Message Broker,
// Job Queue & Cron Scheduler in Pure NC (.nc).

pub fn print_usage() uses [IO] {
    print("Conduit v1.0.0 — Durable Message Broker, Job Queue & Cron Scheduler (Pure NC)")
    print("Commands:")
    print("  init    --dir <path>                       Initialize a Conduit data directory")
    print("  exec    --dir <path> --q \"<ConduitQL>\"     Execute a ConduitQL command")
    print("  stats   --dir <path>                       Show live queue, stream & Merkle stats")
    print("  verify  --dir <path>                       Cryptographically verify WAL on disk")
    print("  export  --dir <path> [--tenant <id>]       Export deterministic JSON snapshot")
    print("  compact --dir <path>                       Compact WAL into an atomic snapshot")
    print("  metrics --dir <path>                       Print Prometheus exposition metrics")
    print("  bench   --dir <path> [--n 300]             Run durable enqueue + lease + ack benchmark")
    print("  serve   --dir <path> [--port 7433]         Start live HTTP/1.1 JSON + /metrics server")
}

pub fn run_bench(dir: str, count: i64) -> i64
    uses [IO, FS.Read, FS.Write, Clock]
{
    let opened: res[ConduitBroker, str] = conduit_open(dir)
    match opened {
        Err(e) => {
            print(str_concat("bench error: ", e))
            return 1
        }
        Ok(b_in) => {
            let mut b: ConduitBroker = b_in
            let t0: i64 = clock_now_ms()
            let mut i: i64 = 0
            while i < count {
                let pay: str = str_concat("{\"job\":", str_concat(i64_to_str(i), ",\"broker\":\"conduit\"}"))
                let enq: EnqueueOutcome = conduit_enqueue(b, "bench", "tasks", pay, 0, 3, "")
                if str_len(enq.err) > 0 {
                    print(str_concat("enqueue failed: ", enq.err))
                    return 1
                }
                b = enq.broker
                i = i + 1
            }
            let t1: i64 = clock_now_ms()
            let mut acked: i64 = 0
            let mut j: i64 = 0
            while j < count {
                let lo: LeaseOutcome = conduit_lease_open(b, "bench", "tasks", "bench_w1", 30000)
                b = lo.broker
                if lo.info.found {
                    let lease: DeliveryLease = conduit_lease_begin("bench", lo.info)
                    let ar: res[ConduitBroker, str] = conduit_ack(b, lease)
                    match ar {
                        Ok(nb) => {
                            b = nb
                            acked = acked + 1
                        }
                        Err(e) => {
                            print(str_concat("ack failed: ", e))
                            return 1
                        }
                    }
                }
                j = j + 1
            }
            let t2: i64 = clock_now_ms()
            let vr: VerifyResult = conduit_verify_on_disk(b)
            let mut out: str = "{\"ok\":"
            out = str_concat(out, json_encode_bool(vr.ok))
            out = str_concat(out, ",\"jobs\":")
            out = str_concat(out, i64_to_str(count))
            out = str_concat(out, ",\"acked\":")
            out = str_concat(out, i64_to_str(acked))
            out = str_concat(out, ",\"enqueue_ms\":")
            out = str_concat(out, i64_to_str(t1 - t0))
            out = str_concat(out, ",\"lease_ack_ms\":")
            out = str_concat(out, i64_to_str(t2 - t1))
            out = str_concat(out, ",\"merkle_root\":")
            out = str_concat(out, json_quote(vr.merkle_root))
            out = str_concat(out, "}")
            print(out)
            return 0
        }
    }
    return 0
}

pub fn main() -> i64
    uses [IO, FS.Read, FS.Write, Clock, CLI, Net.Listen]
{
    if args_len() < 2 {
        print_usage()
        return 0
    }
    let cmd: str = args_get(1).unwrap_or("")
    let dir: str = cli_flag("--dir").unwrap_or("./conduit_data")
    let tenant: str = cli_flag("--tenant").unwrap_or("default")

    if str_eq(cmd, "init") {
        let opened: res[ConduitBroker, str] = conduit_open(dir)
        match opened {
            Ok(b) => {
                let st: BrokerStats = conduit_stats(b)
                print(str_concat(str_concat("{\"ok\":true,\"dir\":", json_quote(dir)), str_concat(",\"seq\":", str_concat(i64_to_str(st.seq), "}"))))
                return 0
            }
            Err(e) => {
                print(str_concat("error: ", e))
                return 1
            }
        }
    }

    if str_eq(cmd, "exec") {
        let q: str = cli_flag("--q").unwrap_or("")
        let opened: res[ConduitBroker, str] = conduit_open(dir)
        match opened {
            Ok(b) => {
                let out: CqlExecResult = conduit_exec_cql(b, tenant, q)
                print(out.res.body_json)
                if out.res.ok { return 0 }
                return 1
            }
            Err(e) => {
                print(str_concat("error: ", e))
                return 1
            }
        }
    }

    if str_eq(cmd, "stats") || str_eq(cmd, "verify") || str_eq(cmd, "compact") || str_eq(cmd, "export") {
        let mut q: str = "STATS"
        if str_eq(cmd, "verify") { q = "VERIFY" }
        if str_eq(cmd, "compact") { q = "COMPACT" }
        if str_eq(cmd, "export") { q = "EXPORT" }
        let opened: res[ConduitBroker, str] = conduit_open(dir)
        match opened {
            Ok(b) => {
                let out: CqlExecResult = conduit_exec_cql(b, tenant, q)
                print(out.res.body_json)
                if out.res.ok { return 0 }
                return 1
            }
            Err(e) => {
                print(str_concat("error: ", e))
                return 1
            }
        }
    }

    if str_eq(cmd, "metrics") {
        let opened: res[ConduitBroker, str] = conduit_open(dir)
        match opened {
            Ok(b) => {
                print(conduit_prometheus_metrics(b))
                return 0
            }
            Err(e) => {
                print(str_concat("error: ", e))
                return 1
            }
        }
    }

    if str_eq(cmd, "bench") {
        let n: i64 = parse_i64(cli_flag("--n").unwrap_or("200"))
        return run_bench(dir, n)
    }

    if str_eq(cmd, "serve") {
        let host: str = cli_flag("--host").unwrap_or("127.0.0.1")
        let mut port: i64 = 7433
        match parse_listen_port(cli_flag("--port").unwrap_or("7433")) {
            Ok(p) => { port = p.raw() }
            Err(e) => { print(str_concat("error: invalid --port: ", e)) return 1 }
        }
        let mut max_reqs: i64 = 0
        match parse_non_neg_count(cli_flag("--max-reqs").unwrap_or("0")) {
            Ok(c) => { max_reqs = c.raw() }
            Err(e) => { print(str_concat("error: invalid --max-reqs: ", e)) return 1 }
        }
        let auth_token: str = cli_flag("--auth-token").unwrap_or("")
        let node_id: str = cli_flag("--node-id").unwrap_or("node-1")
        let peers_csv: str = cli_flag("--peers").unwrap_or("")
        let opened: res[ConduitBroker, str] = conduit_open(dir)
        match opened {
            Ok(b0) => {
                let b: ConduitBroker = conduit_with_cluster(b0, node_id, peers_csv)
                let sr: res[i64, str] = conduit_serve(b, host, port, max_reqs, 5000, auth_token)
                match sr {
                    Ok(_) => return 0,
                    Err(e) => {
                        print(str_concat("server error: ", e))
                        return 1
                    }
                }
            }
            Err(e) => {
                print(str_concat("error: ", e))
                return 1
            }
        }
    }

    print_usage()
    return 0
}

// ============================================================================
// Comprehensive Verification Test Suite (`nc test`)
// ============================================================================

pub fn test_merkle_tree_and_proof() {
    let l0: str = conduit_merkle_leaf("evt_a")
    let l1: str = conduit_merkle_leaf("evt_b")
    let l2: str = conduit_merkle_leaf("evt_c")
    let leaves: str = nl_append(nl_append(l0, l1), l2)
    let root: str = conduit_merkle_root(leaves)
    assert(str_len(root) == 64)

    let p0: str = conduit_merkle_proof(leaves, 0)
    let p2: str = conduit_merkle_proof(leaves, 2)
    assert(conduit_merkle_verify(root, l0, p0))
    assert(conduit_merkle_verify(root, l2, p2))
    assert(!conduit_merkle_verify(root, conduit_merkle_leaf("tampered"), p0))
}

pub fn test_log_codec_roundtrip_and_tamper() {
    let raw: str = log_encode_frame(1, 1700000000, "ENQ", "acme", "emails", "job_1", "hello|world\nline2", "0|3|k1", conduit_zero_hash())
    let dec: LogDecodeResult = log_decode_frame(raw, 0)
    assert(dec.ok)
    assert(dec.frame.seq == 1)
    assert(str_eq(dec.frame.tenant, "acme"))
    assert(str_eq(dec.frame.queue, "emails"))
    assert(str_eq(dec.frame.payload, "hello|world\nline2"))

    let tampered: str = str_replace(raw, "line2", "line3")
    let dec_bad: LogDecodeResult = log_decode_frame(tampered, 0)
    assert(!dec_bad.ok)
}

pub fn test_linear_delivery_lease_ack_nack_dlq_replay()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_lease_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let e1: EnqueueOutcome = conduit_enqueue(b, "org1", "orders", "{\"order\":1}", 0, 2, "")
    assert(str_len(e1.err) == 0)
    b = e1.broker
    let e2: EnqueueOutcome = conduit_enqueue(b, "org1", "orders", "{\"order\":2}", 0, 1, "")
    assert(str_len(e2.err) == 0)
    b = e2.broker

    let l1: LeaseOutcome = conduit_lease_open(b, "org1", "orders", "w1", 30000)
    b = l1.broker
    assert(l1.info.found)
    assert(str_eq(l1.info.job_id, e1.job_id))
    let lease1: DeliveryLease = conduit_lease_begin("org1", l1.info)
    b = conduit_ack(b, lease1).unwrap_or(b)

    let l2: LeaseOutcome = conduit_lease_open(b, "org1", "orders", "w1", 30000)
    b = l2.broker
    assert(l2.info.found)
    assert(str_eq(l2.info.job_id, e2.job_id))
    let lease2: DeliveryLease = conduit_lease_begin("org1", l2.info)
    b = conduit_nack(b, lease2, "downstream_timeout", 50).unwrap_or(b)

    let dlq_json: str = conduit_dlq_list_json(b, "org1", "orders")
    assert(str_contains(dlq_json, e2.job_id))
    assert(str_contains(dlq_json, "downstream_timeout"))

    b = conduit_dlq_replay(b, "org1", "orders", e2.job_id).unwrap_or(b)
    let l3: LeaseOutcome = conduit_lease_open(b, "org1", "orders", "w2", 30000)
    b = l3.broker
    assert(l3.info.found)
    assert(str_eq(l3.info.job_id, e2.job_id))
    let lease3: DeliveryLease = conduit_lease_begin("org1", l3.info)
    b = conduit_ack(b, lease3).unwrap_or(b)

    let st: BrokerStats = conduit_stats(b)
    assert(st.done_jobs == 2)
    assert(st.dlq_jobs == 0)
}

pub fn test_idempotency_and_delayed_visibility()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_idem_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let a1: EnqueueOutcome = conduit_enqueue(b, "t1", "billing", "{\"amt\":50}", 0, 3, "inv-999")
    b = a1.broker
    assert(!a1.deduplicated)

    let a2: EnqueueOutcome = conduit_enqueue(b, "t1", "billing", "{\"amt\":50}", 0, 3, "inv-999")
    b = a2.broker
    assert(a2.deduplicated)
    assert(str_eq(a1.job_id, a2.job_id))

    let d1: EnqueueOutcome = conduit_enqueue(b, "t1", "delayed_q", "future_job", 3600000, 3, "")
    b = d1.broker
    let lo: LeaseOutcome = conduit_lease_open(b, "t1", "delayed_q", "w1", 30000)
    b = lo.broker
    assert(!lo.info.found)
}

pub fn test_pubsub_streams_and_consumer_groups()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_stream_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    b = conduit_publish(b, "acme", "events", "{\"type\":\"signup\",\"u\":\"alice\"}").unwrap_or(b)
    b = conduit_publish(b, "acme", "events", "{\"type\":\"purchase\",\"u\":\"alice\"}").unwrap_or(b)

    let ga1: str = conduit_stream_read_json(b, "acme", "events", "analytics", 10)
    assert(str_contains(ga1, "signup"))
    assert(str_contains(ga1, "purchase"))
    b = conduit_stream_commit(b, "acme", "events", "analytics", 1).unwrap_or(b)

    let ga2: str = conduit_stream_read_json(b, "acme", "events", "analytics", 10)
    assert(!str_contains(ga2, "signup"))
    assert(str_contains(ga2, "purchase"))

    let gb1: str = conduit_stream_read_json(b, "acme", "events", "audit", 10)
    assert(str_contains(gb1, "signup"))
    assert(str_contains(gb1, "purchase"))
}

pub fn test_persistent_cron_scheduler()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_cron_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    b = conduit_cron_add(b, "ops", "nightly_cleanup", "maintenance", 60000, "{\"task\":\"vacuum\"}").unwrap_or(b)
    let t1: CronTickOutcome = conduit_cron_tick(b, "ops")
    b = t1.broker
    assert(t1.fired == 1)

    let t2: CronTickOutcome = conduit_cron_tick(b, "ops")
    b = t2.broker
    assert(t2.fired == 0)

    let lo: LeaseOutcome = conduit_lease_open(b, "ops", "maintenance", "cron_w1", 30000)
    b = lo.broker
    assert(lo.info.found)
    assert(str_contains(lo.info.payload, "vacuum"))
    let lease: DeliveryLease = conduit_lease_begin("ops", lo.info)
    b = conduit_ack(b, lease).unwrap_or(b)
}

pub fn test_torn_tail_recovery_verify_and_compaction()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_wal_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    let e1: EnqueueOutcome = conduit_enqueue(b, "default", "q1", "p1", 0, 3, "")
    b = e1.broker
    b = conduit_publish(b, "default", "s1", "ev1").unwrap_or(b)

    let _ap: res[i64, str] = fs_append(b.wal_path, "C|99|1234|ENQ|7|defau")

    let mut b2: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    assert(b2.torn_tail)
    assert(b2.seq == 2)

    let e2: EnqueueOutcome = conduit_enqueue(b2, "default", "q1", "p2", 0, 3, "")
    b2 = e2.broker
    assert(!b2.torn_tail)
    assert(conduit_verify_on_disk(b2).ok)

    b2 = conduit_compact(b2).unwrap_or(b2)
    let b3: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    let st3: BrokerStats = conduit_stats(b3)
    assert(st3.ready_jobs == 2)
    assert(st3.stream_events == 1)
    assert(conduit_verify_on_disk(b3).ok)
}

pub fn test_http_dispatch_and_metrics()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_http_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let h: HttpDispatchResult = conduit_http_dispatch(b, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = h.broker
    assert(str_contains(h.response, "200 OK"))
    assert(str_contains(h.response, "\"engine\":\"conduit\""))

    let trav: HttpDispatchResult = conduit_http_dispatch(b, "GET /queues/../etc/passwd HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = trav.broker
    assert(str_contains(trav.response, "400 Bad Request"))

    let enq: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/jobs/enqueue?idem=k1 HTTP/1.1\r\nHost: localhost\r\n\r\n{\"x\":42}")
    b = enq.broker
    assert(str_contains(enq.response, "200 OK"))
    assert(str_contains(enq.response, "\"job_id\":\"job_1\""))

    let met: HttpDispatchResult = conduit_http_dispatch(b, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = met.broker
    assert(str_contains(met.response, "200 OK"))
    assert(str_contains(met.response, "conduit_jobs_ready 1"))
}

pub fn test_aead_encryption_at_rest_and_context_binding()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_aead_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let k1: secret[bytes[32]] = conduit_derive_key(secret("super-secret-master-key"), "conduit-prod")
    let k2: secret[bytes[32]] = conduit_derive_key(secret("wrong-master-key"), "conduit-prod")

    let enq: EnqueueOutcome = conduit_enqueue_encrypted(b, "acme", "payments", "{\"card\":\"4242\"}", 0, 3, "pay-1", k1, "conduit-prod")
    assert(str_len(enq.err) == 0)
    b = enq.broker

    let lo: LeaseOutcome = conduit_lease_open(b, "acme", "payments", "w1", 30000)
    b = lo.broker
    assert(lo.info.found)
    assert(conduit_is_encrypted_envelope(lo.info.payload))
    assert(!str_contains(lo.info.payload, "4242"))

    let dec: res[str, str] = conduit_decrypt_payload(lo.info.payload, "acme", "payments", lo.info.job_id, k1)
    assert(dec.is_ok())
    assert(str_eq(dec.unwrap_or(""), "{\"card\":\"4242\"}"))

    assert(conduit_decrypt_payload(lo.info.payload, "acme", "payments", lo.info.job_id, k2).is_err())
    assert(conduit_decrypt_payload(lo.info.payload, "other_org", "payments", lo.info.job_id, k1).is_err())
    assert(conduit_decrypt_payload(lo.info.payload, "acme", "other_queue", lo.info.job_id, k1).is_err())

    let lease: DeliveryLease = conduit_lease_begin("acme", lo.info)
    b = conduit_ack(b, lease).unwrap_or(b)

    let root_tag: str = conduit_keyed_root_tag(b, k1)
    assert(str_len(root_tag) == 64)
}

pub fn test_incremental_wal_replication_and_tamper_reject()
    uses [FS.Read, FS.Write, Clock]
{
    let ts: str = i64_to_str(clock_now_ns())
    let dir_leader: str = str_concat("/tmp/conduit_rep_leader_", ts)
    let dir_follow: str = str_concat("/tmp/conduit_rep_follow_", ts)

    let mut leader: ConduitBroker = conduit_open(dir_leader).unwrap_or(conduit_empty_broker(dir_leader))
    let e1: EnqueueOutcome = conduit_enqueue(leader, "org", "jobs", "payload_1", 0, 3, "")
    leader = e1.broker
    leader = conduit_publish(leader, "org", "events", "evt_1").unwrap_or(leader)

    let chunk1: str = conduit_replicate_from(leader, 0).unwrap_or("")
    assert(str_len(chunk1) > 0)

    let mut follower: ConduitBroker = conduit_open(dir_follow).unwrap_or(conduit_empty_broker(dir_follow))
    follower = conduit_apply_replication_chunk(follower, chunk1).unwrap_or(follower)
    assert(follower.seq == 2)
    assert(ct_eq(conduit_merkle_current_root(leader), conduit_merkle_current_root(follower)))

    let bad_chunk: str = str_replace(chunk1, "payload_1", "payload_X")
    assert(conduit_apply_replication_chunk(follower, bad_chunk).is_err())

    let e2: EnqueueOutcome = conduit_enqueue(leader, "org", "jobs", "payload_2", 0, 3, "")
    leader = e2.broker
    let e3: EnqueueOutcome = conduit_enqueue(leader, "org", "jobs", "payload_3", 0, 3, "")
    leader = e3.broker
    let gap_chunk: str = conduit_replicate_from(leader, 3).unwrap_or("")
    assert(conduit_apply_replication_chunk(follower, gap_chunk).is_err())

    let delta: str = conduit_replicate_from(leader, 2).unwrap_or("")
    follower = conduit_apply_replication_chunk(follower, delta).unwrap_or(follower)
    assert(follower.seq == 4)
    assert(conduit_verify_on_disk(follower).ok)
}

pub fn test_http_bearer_auth_and_replicate_routes()
    uses [FS.Read, FS.Write, Clock]
{
    let ts: str = i64_to_str(clock_now_ns())
    let d1: str = str_concat("/tmp/conduit_http_auth1_", ts)
    let d2: str = str_concat("/tmp/conduit_http_auth2_", ts)
    let mut b1: ConduitBroker = conduit_open(d1).unwrap_or(conduit_empty_broker(d1))
    let mut b2: ConduitBroker = conduit_open(d2).unwrap_or(conduit_empty_broker(d2))

    let h: HttpDispatchResult = conduit_http_dispatch_auth(b1, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n", "tok_secret")
    b1 = h.broker
    assert(str_contains(h.response, "200 OK"))

    let u: HttpDispatchResult = conduit_http_dispatch_auth(b1, "GET /stats HTTP/1.1\r\nHost: localhost\r\n\r\n", "tok_secret")
    b1 = u.broker
    assert(str_contains(u.response, "401 Unauthorized"))

    let ok_enq: HttpDispatchResult = conduit_http_dispatch_auth(b1, "POST /queues/q/enqueue HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok_secret\r\n\r\nhello", "tok_secret")
    b1 = ok_enq.broker
    assert(str_contains(ok_enq.response, "200 OK"))

    let rep_get: HttpDispatchResult = conduit_http_dispatch_auth(b1, "GET /replicate?since=0 HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok_secret\r\n\r\n", "tok_secret")
    b1 = rep_get.broker
    assert(str_contains(rep_get.response, "200 OK"))
    let chunk: str = http_extract_body(rep_get.response)
    let rep_post: HttpDispatchResult = conduit_http_dispatch_auth(b2, str_concat("POST /replicate HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok_secret\r\n\r\n", chunk), "tok_secret")
    b2 = rep_post.broker
    assert(str_contains(rep_post.response, "200 OK"))
    assert(b2.seq == 1)

    let bad_post: HttpDispatchResult = conduit_http_dispatch_auth(b2, "POST /replicate HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok_secret\r\n\r\nC|2|1|ENQ|tampered\n", "tok_secret")
    b2 = bad_post.broker
    assert(str_contains(bad_post.response, "409 Conflict"))
}

pub fn test_typed_client_sdk_and_outbox()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_sdk_", i64_to_str(clock_now_ns()))
    let mut c: ConduitClient = client_open(dir, "hospital_a").unwrap_or(ConduitClient { tenant: "hospital_a", broker: conduit_empty_broker(dir) })

    let o1: OutboxRelayResult = client_outbox_relay(c, "dispatch", "audit_stream", "rx_1001", 42, "{\"drug\":\"paracetamol\"}")
    c = o1.client
    assert(str_len(o1.err) == 0)
    assert(!o1.deduplicated)
    assert(o1.stream_offset == 1)

    let o2: OutboxRelayResult = client_outbox_relay(c, "dispatch", "audit_stream", "rx_1001", 42, "{\"drug\":\"paracetamol\"}")
    c = o2.client
    assert(o2.deduplicated)
    assert(str_eq(o1.job_id, o2.job_id))

    let lr: ClientLeaseResult = client_lease(c, "dispatch", "sdk_worker", 30000)
    c = lr.client
    assert(lr.info.found)
    let lease: DeliveryLease = client_begin_lease(c, lr.info)
    c = client_ack(c, lease).unwrap_or(c)

    let evs: str = client_read_stream(c, "audit_stream", "compliance", 10)
    assert(str_contains(evs, "paracetamol"))
}

pub fn test_cluster_raft_election_quorum_and_fencing() {
    let mut n1: ClusterNode = cluster_init("node-1", "node-2,node-3")
    let mut n2: ClusterNode = cluster_init("node-2", "node-1,node-3")
    let mut n3: ClusterNode = cluster_init("node-3", "node-1,node-2")

    assert(cluster_size(n1) == 3)
    assert(cluster_quorum_size(n1) == 2)
    assert(!cluster_can_accept_write(n1))

    // node-1 starts election in term 1
    n1 = cluster_start_election(n1)
    assert(str_eq(n1.role, "candidate"))
    assert(n1.term == 1)

    // node-2 rejects behind candidate (cand_last_seq 2 < local_seq 5)
    let bad_vote: VoteReply = cluster_handle_vote_request(n2, "node-1", 1, 2, 5)
    n2 = bad_vote.node
    assert(!bad_vote.granted)

    // node-2 grants vote when candidate log is up-to-date (5 >= 5)
    let v2: VoteReply = cluster_handle_vote_request(n2, "node-1", 1, 5, 5)
    n2 = v2.node
    assert(v2.granted)
    // node-2 cannot double-vote for node-3 in same term 1
    let v2_dup: VoteReply = cluster_handle_vote_request(n2, "node-3", 1, 5, 5)
    n2 = v2_dup.node
    assert(!v2_dup.granted)

    // node-1 receives quorum vote -> becomes leader with monotonic fencing token
    n1 = cluster_receive_vote(n1, "node-2", v2.term, v2.granted, 5)
    assert(str_eq(n1.role, "leader"))
    assert(cluster_can_accept_write(n1))
    let tok1: i64 = n1.fencing_token
    assert(tok1 > 1000000)

    // Quorum commit advances only once >= 2 nodes (self + node-2) confirm seq 5
    n1 = cluster_ack_replica(n1, "node-2", 5, 5)
    assert(n1.commit_seq == 5)

    // Split-brain prevention: node-3 starts term 2 election and heartbeats node-1 -> node-1 steps down
    n3 = cluster_start_election(n3)
    n3 = cluster_start_election(n3)
    let hb: HeartbeatReply = cluster_handle_heartbeat(n1, "node-3", n3.term, 5)
    n1 = hb.node
    assert(hb.accepted)
    assert(hb.stepped_down)
    assert(str_eq(n1.role, "follower"))
    assert(str_eq(n1.leader_id, "node-3"))
    assert(!cluster_can_accept_write(n1))
}

pub fn test_priority_queue_ordering_and_lease_heartbeat()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_pri_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let e_low: EnqueueOutcome = conduit_enqueue_priority(b, "ops", "alerts", "low_task", 1, 0, 3, "")
    b = e_low.broker
    let e_mid: EnqueueOutcome = conduit_enqueue_priority(b, "ops", "alerts", "mid_task", 5, 0, 3, "")
    b = e_mid.broker
    let e_crit: EnqueueOutcome = conduit_enqueue_priority(b, "ops", "alerts", "critical_task", 9, 0, 3, "")
    b = e_crit.broker

    // Reopen from disk to prove priority persists across WAL replay
    b = conduit_open(dir).unwrap_or(b)

    let l1: LeaseOutcome = conduit_lease_open(b, "ops", "alerts", "w_pri", 5000)
    b = l1.broker
    assert(l1.info.found)
    assert(l1.info.priority == 9)
    assert(str_eq(l1.info.payload, "critical_task"))

    // Extend active lease by owner succeeds; wrong worker is rejected
    let bad_ext: res[ConduitBroker, str] = conduit_extend_lease(b, "ops", "alerts", l1.info.job_id, "intruder", 60000)
    assert(bad_ext.is_err())
    let good_ext: res[ConduitBroker, str] = conduit_extend_lease(b, "ops", "alerts", l1.info.job_id, "w_pri", 60000)
    assert(good_ext.is_ok())
    b = good_ext.unwrap_or(b)
    assert(b.extended_total == 1)

    let lease1: DeliveryLease = conduit_lease_begin("ops", l1.info)
    b = conduit_ack(b, lease1).unwrap_or(b)

    // Next dispatch must be mid_task (5), then low_task (1)
    let l2: LeaseOutcome = conduit_lease_open(b, "ops", "alerts", "w_pri", 5000)
    b = l2.broker
    assert(l2.info.priority == 5)
    assert(str_eq(l2.info.payload, "mid_task"))
    let lease2: DeliveryLease = conduit_lease_begin("ops", l2.info)
    b = conduit_ack(b, lease2).unwrap_or(b)

    let l3: LeaseOutcome = conduit_lease_open(b, "ops", "alerts", "w_pri", 5000)
    b = l3.broker
    assert(l3.info.priority == 1)
    assert(str_eq(l3.info.payload, "low_task"))
    let lease3: DeliveryLease = conduit_lease_begin("ops", l3.info)
    b = conduit_ack(b, lease3).unwrap_or(b)
}

pub fn test_rate_limiting_and_dlq_replay()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_rl_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    // Set durable rate limit of 2 leases/sec on queue "emails"
    b = conduit_set_rate_limit(b, "mkt", "emails", 2).unwrap_or(b)
    let e1: EnqueueOutcome = conduit_enqueue(b, "mkt", "emails", "m1", 0, 1, "")
    b = e1.broker
    let e2: EnqueueOutcome = conduit_enqueue(b, "mkt", "emails", "m2", 0, 1, "")
    b = e2.broker
    let e3: EnqueueOutcome = conduit_enqueue(b, "mkt", "emails", "m3", 0, 1, "")
    b = e3.broker

    // The limit counts per wall-clock second: start early in one so all three leases share it
    while clock_now_ms() % 1000 > 300 { }
    let l1: LeaseOutcome = conduit_lease_open(b, "mkt", "emails", "w1", 5000)
    b = l1.broker
    assert(l1.info.found && !l1.info.throttled)
    let ls1: DeliveryLease = conduit_lease_begin("mkt", l1.info)
    b = conduit_nack(b, ls1, "smtp_down", 0).unwrap_or(b)

    let l2: LeaseOutcome = conduit_lease_open(b, "mkt", "emails", "w1", 5000)
    b = l2.broker
    assert(l2.info.found && !l2.info.throttled)
    let ls2: DeliveryLease = conduit_lease_begin("mkt", l2.info)
    b = conduit_nack(b, ls2, "smtp_down", 0).unwrap_or(b)

    // 3rd lease in the same second must be throttled
    let l3: LeaseOutcome = conduit_lease_open(b, "mkt", "emails", "w1", 5000)
    b = l3.broker
    assert(!l3.info.found && l3.info.throttled)
    assert(b.throttled_total == 1)

    // Lift rate limit, verify 2 jobs in DLQ, then batch replay all
    b = conduit_set_rate_limit(b, "mkt", "emails", 0).unwrap_or(b)
    let st_before: BrokerStats = conduit_stats(b)
    assert(st_before.dlq_jobs == 2)

    let bo: DlqReplayBatchOutcome = conduit_dlq_replay_all(b, "mkt", "emails", 0)
    b = bo.broker
    assert(str_len(bo.err) == 0)
    assert(bo.replayed == 2)
    assert(b.replayed_total == 2)

    let st_after: BrokerStats = conduit_stats(b)
    assert(st_after.dlq_jobs == 0)
    assert(st_after.ready_jobs == 3)
}

pub fn test_v03_http_cluster_and_priority_routes()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_v03http_", i64_to_str(clock_now_ns()))
    let b0: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    let mut b: ConduitBroker = conduit_with_cluster(b0, "node-a", "node-b,node-c")

    let st_r: HttpDispatchResult = conduit_http_dispatch(b, "GET /cluster/status HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = st_r.broker
    let el_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /cluster/election HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = el_r.broker
    let enq_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/jobs/enqueue?priority=9 HTTP/1.1\r\nHost: localhost\r\n\r\nurgent_payload")
    b = enq_r.broker
    let rl_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/jobs/ratelimit?per_sec=1 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = rl_r.broker
    let l1_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/jobs/lease?worker=w_http&ttl_ms=5000 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = l1_r.broker
    let ext_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/jobs/extend/job_1?worker=w_http&ttl_ms=60000 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = ext_r.broker
    let l2_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/jobs/lease?worker=w_http&ttl_ms=5000 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = l2_r.broker
    let met_r: HttpDispatchResult = conduit_http_dispatch(b, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = met_r.broker

    assert(str_contains(st_r.response, "200 OK"))
    assert(str_contains(st_r.response, "\"role\":\"follower\""))
    assert(str_contains(st_r.response, "\"quorum\":2"))
    assert(str_contains(el_r.response, "\"role\":\"candidate\""))
    assert(str_contains(el_r.response, "\"term\":1"))
    assert(str_contains(enq_r.response, "200 OK"))
    assert(str_contains(rl_r.response, "200 OK"))
    assert(str_contains(l1_r.response, "200 OK"))
    assert(str_contains(l1_r.response, "\"priority\":9"))
    assert(str_contains(ext_r.response, "200 OK"))
    assert(str_contains(l2_r.response, "429 Too Many Requests"))
    assert(str_contains(met_r.response, "conduit_jobs_throttled_total 1"))
    assert(str_contains(met_r.response, "conduit_leases_extended_total 1"))
}

pub fn test_dag_dependencies_unlock_and_persist()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_dag_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    // Diamond DAG: job_1 (extract) -> job_2 (tx_a), job_3 (tx_b) -> job_4 (load)
    let e1: EnqueueOutcome = conduit_enqueue_dag(b, "etl", "pipe", "extract", 5, 0, 3, "", "")
    b = e1.broker
    let e2: EnqueueOutcome = conduit_enqueue_dag(b, "etl", "pipe", "tx_a", 5, 0, 3, "", e1.job_id)
    b = e2.broker
    let e3: EnqueueOutcome = conduit_enqueue_dag(b, "etl", "pipe", "tx_b", 5, 0, 3, "", e1.job_id)
    b = e3.broker
    let parents_load: str = str_concat(str_concat(e2.job_id, ","), e3.job_id)
    let e4: EnqueueOutcome = conduit_enqueue_dag(b, "etl", "pipe", "load", 9, 0, 3, "", parents_load)
    b = e4.broker

    // Compact + reopen from snapshot to prove JDEP persists across compaction
    b = conduit_compact(b).unwrap_or(b)
    b = conduit_open(dir).unwrap_or(b)

    // Only job_1 is eligible despite job_4 having priority 9!
    let l1: LeaseOutcome = conduit_lease_open(b, "etl", "pipe", "w1", 5000)
    b = l1.broker
    assert(l1.info.found && str_eq(l1.info.job_id, e1.job_id))
    let l_blocked: LeaseOutcome = conduit_lease_open(b, "etl", "pipe", "w2", 5000)
    b = l_blocked.broker
    assert(!l_blocked.info.found)

    // Ack job_1 -> unlocks job_2 and job_3 (job_4 still blocked!)
    let ls1: DeliveryLease = conduit_lease_begin("etl", l1.info)
    b = conduit_ack(b, ls1).unwrap_or(b)

    let l2: LeaseOutcome = conduit_lease_open(b, "etl", "pipe", "w1", 5000)
    b = l2.broker
    assert(l2.info.found && str_eq(l2.info.job_id, e2.job_id))
    let ls2: DeliveryLease = conduit_lease_begin("etl", l2.info)
    b = conduit_ack(b, ls2).unwrap_or(b)

    // job_4 still blocked waiting on job_3
    let l3: LeaseOutcome = conduit_lease_open(b, "etl", "pipe", "w1", 5000)
    b = l3.broker
    assert(l3.info.found && str_eq(l3.info.job_id, e3.job_id))
    let ls3: DeliveryLease = conduit_lease_begin("etl", l3.info)
    b = conduit_ack(b, ls3).unwrap_or(b)

    // Now BOTH parents are done -> job_4 (priority 9) unlocks!
    let l4: LeaseOutcome = conduit_lease_open(b, "etl", "pipe", "w1", 5000)
    b = l4.broker
    assert(l4.info.found && str_eq(l4.info.job_id, e4.job_id))
    assert(str_eq(l4.info.payload, "load"))
    let ls4: DeliveryLease = conduit_lease_begin("etl", l4.info)
    b = conduit_ack(b, ls4).unwrap_or(b)
}

pub fn test_dag_parent_dlq_blocking_and_status()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_dagdlq_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let p: EnqueueOutcome = conduit_enqueue_dag(b, "fin", "settle", "step1", 5, 0, 1, "", "")
    b = p.broker
    let ch: EnqueueOutcome = conduit_enqueue_dag(b, "fin", "settle", "step2", 5, 0, 3, "", p.job_id)
    b = ch.broker

    // Fail parent into DLQ
    let lp: LeaseOutcome = conduit_lease_open(b, "fin", "settle", "w1", 5000)
    b = lp.broker
    let lsp: DeliveryLease = conduit_lease_begin("fin", lp.info)
    b = conduit_nack(b, lsp, "gateway_timeout", 0).unwrap_or(b)

    // Child status must show satisfied=false and parent in failed_parents
    let st_fail: str = conduit_dag_status_json(b, "fin", "settle", ch.job_id)
    assert(str_contains(st_fail, "\"satisfied\":false"))
    assert(str_contains(st_fail, "\"failed_parents\":[\"job_1\"]"))

    // Replay parent from DLQ, ack it -> child unlocks!
    b = conduit_dlq_replay(b, "fin", "settle", p.job_id).unwrap_or(b)
    let lp2: LeaseOutcome = conduit_lease_open(b, "fin", "settle", "w1", 5000)
    b = lp2.broker
    assert(str_eq(lp2.info.job_id, p.job_id))
    let lsp2: DeliveryLease = conduit_lease_begin("fin", lp2.info)
    b = conduit_ack(b, lsp2).unwrap_or(b)

    let st_ok: str = conduit_dag_status_json(b, "fin", "settle", ch.job_id)
    assert(str_contains(st_ok, "\"satisfied\":true"))
    let lc: LeaseOutcome = conduit_lease_open(b, "fin", "settle", "w1", 5000)
    b = lc.broker
    assert(lc.info.found && str_eq(lc.info.job_id, ch.job_id))
    let lsc: DeliveryLease = conduit_lease_begin("fin", lc.info)
    b = conduit_ack(b, lsc).unwrap_or(b)
}

pub fn test_ui_console_html_and_dag_http_routes()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_ui_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let ui_r: HttpDispatchResult = conduit_http_dispatch_auth(b, "GET /ui HTTP/1.1\r\nHost: localhost\r\n\r\n", "secret_tok")
    b = ui_r.broker
    assert(str_contains(ui_r.response, "200 OK"))
    assert(str_contains(ui_r.response, "text/html"))
    assert(str_contains(ui_r.response, "Conduit Broker Console"))

    let e1: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/wf/enqueue HTTP/1.1\r\nHost: localhost\r\n\r\nparent")
    b = e1.broker
    let e2: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/wf/enqueue?depends_on=job_1 HTTP/1.1\r\nHost: localhost\r\n\r\nchild")
    b = e2.broker
    assert(str_contains(e2.response, "200 OK"))

    let dag_r: HttpDispatchResult = conduit_http_dispatch(b, "GET /queues/wf/dag/job_2 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = dag_r.broker
    assert(str_contains(dag_r.response, "200 OK"))
    assert(str_contains(dag_r.response, "\"satisfied\":false"))
    assert(str_contains(dag_r.response, "\"pending_parents\":[\"job_1\"]"))
}

pub fn test_client_sdk_dag_workflow_end_to_end()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_sdkdag_", i64_to_str(clock_now_ns()))
    let mut c: ConduitClient = client_open(dir, "acme").unwrap_or(ConduitClient { tenant: "acme", broker: conduit_empty_broker(dir) })

    let r1: ClientEnqueueResult = client_enqueue_dag(c, "build", "compile", 5, 0, 3, "", "")
    c = r1.client
    let r2: ClientEnqueueResult = client_enqueue_dag(c, "build", "deploy", 9, 0, 3, "", r1.job_id)
    c = r2.client

    assert(str_contains(client_dag_status(c, "build", r2.job_id), "\"satisfied\":false"))

    let l1: ClientLeaseResult = client_lease(c, "build", "ci_w1", 5000)
    c = l1.client
    assert(str_eq(l1.info.job_id, r1.job_id))
    let ls1: DeliveryLease = client_begin_lease(c, l1.info)
    c = client_ack(c, ls1).unwrap_or(c)

    assert(str_contains(client_dag_status(c, "build", r2.job_id), "\"satisfied\":true"))
    let l2: ClientLeaseResult = client_lease(c, "build", "ci_w1", 5000)
    c = l2.client
    assert(str_eq(l2.info.job_id, r2.job_id))
    let ls2: DeliveryLease = client_begin_lease(c, l2.info)
    c = client_ack(c, ls2).unwrap_or(c)
}

pub fn test_job_ttl_expiry_and_sweep()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_ttl_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let e1: EnqueueOutcome = conduit_enqueue_full(b, "ttl", "ephemeral", "short_lived", 5, 0, 3, "", "", 1)
    b = e1.broker
    let e2: EnqueueOutcome = conduit_enqueue_full(b, "ttl", "ephemeral", "long_lived", 5, 0, 3, "", "", 60000)
    b = e2.broker

    // Wait 5ms so e1 expires while e2 remains valid
    let start: i64 = clock_now_ms()
    while clock_now_ms() < start + 5 {}

    // Lease skips expired e1 and dispatches e2
    let lo: LeaseOutcome = conduit_lease_open(b, "ttl", "ephemeral", "w_ttl", 5000)
    b = lo.broker
    assert(lo.info.found && str_eq(lo.info.job_id, e2.job_id))
    let ls: DeliveryLease = conduit_lease_begin("ttl", lo.info)
    b = conduit_ack(b, ls).unwrap_or(b)

    // Sweep transitions expired e1 durably
    let sw: SweepOutcome = conduit_sweep_expired(b, "ttl")
    b = sw.broker
    assert(str_len(sw.err) == 0)
    assert(sw.expired == 1)
    assert(b.expired_total == 1)

    // Compact + reopen preserves expired state
    b = conduit_compact(b).unwrap_or(b)
    b = conduit_open(dir).unwrap_or(b)
    let st: BrokerStats = conduit_stats(b)
    assert(st.ready_jobs == 0)
    assert(st.done_jobs == 1)
}

pub fn test_queue_pause_resume_and_persistence()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_pause_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let e1: EnqueueOutcome = conduit_enqueue(b, "ops", "billing", "inv_1", 0, 3, "")
    b = e1.broker
    b = conduit_pause_queue(b, "ops", "billing").unwrap_or(b)

    // Persist pause across snapshot + reopen
    b = conduit_compact(b).unwrap_or(b)
    b = conduit_open(dir).unwrap_or(b)

    // Enqueue still works while paused, but lease returns paused=true
    let e2: EnqueueOutcome = conduit_enqueue(b, "ops", "billing", "inv_2", 0, 3, "")
    b = e2.broker
    assert(str_len(e2.err) == 0)

    let l_paused: LeaseOutcome = conduit_lease_open(b, "ops", "billing", "w1", 5000)
    b = l_paused.broker
    assert(!l_paused.info.found && l_paused.info.paused)

    // Resume restores lease dispatch immediately
    b = conduit_resume_queue(b, "ops", "billing").unwrap_or(b)
    let l_ok: LeaseOutcome = conduit_lease_open(b, "ops", "billing", "w1", 5000)
    b = l_ok.broker
    assert(l_ok.info.found && !l_ok.info.paused)
    let ls: DeliveryLease = conduit_lease_begin("ops", l_ok.info)
    b = conduit_ack(b, ls).unwrap_or(b)
}

pub fn test_payload_schema_validation_and_stream_retention()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_schema_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    b = conduit_set_schema(b, "shop", "orders", "order_id,amount").unwrap_or(b)
    b = conduit_set_stream_retention(b, "shop", "audit", 2).unwrap_or(b)

    // Persist schema + retention across reopen
    b = conduit_open(dir).unwrap_or(b)

    let bad_nonjson: EnqueueOutcome = conduit_enqueue(b, "shop", "orders", "plain_text", 0, 3, "")
    assert(str_len(bad_nonjson.err) > 0)
    let bad_missing: EnqueueOutcome = conduit_enqueue(b, "shop", "orders", "{\"order_id\":\"o1\"}", 0, 3, "")
    assert(str_contains(bad_missing.err, "amount"))
    let good: EnqueueOutcome = conduit_enqueue(b, "shop", "orders", "{\"order_id\":\"o1\",\"amount\":99}", 0, 3, "")
    b = good.broker
    assert(str_len(good.err) == 0)

    // Publish 4 events to retention=2 stream -> only offsets 3 and 4 remain
    b = conduit_publish(b, "shop", "audit", "ev1").unwrap_or(b)
    b = conduit_publish(b, "shop", "audit", "ev2").unwrap_or(b)
    b = conduit_publish(b, "shop", "audit", "ev3").unwrap_or(b)
    b = conduit_publish(b, "shop", "audit", "ev4").unwrap_or(b)

    let evs: str = conduit_stream_read_json(b, "shop", "audit", "g1", 10)
    assert(!str_contains(evs, "ev1"))
    assert(!str_contains(evs, "ev2"))
    assert(str_contains(evs, "ev3"))
    assert(str_contains(evs, "ev4"))
}

pub fn test_v05_http_pause_schema_sweep_routes()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_v05http_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let sch_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/pay/schema?required=tx_id HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = sch_r.broker
    assert(str_contains(sch_r.response, "200 OK"))

    let bad_enq: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/pay/enqueue HTTP/1.1\r\nHost: localhost\r\n\r\n{\"other\":1}")
    b = bad_enq.broker
    assert(str_contains(bad_enq.response, "400 Bad Request"))

    let ok_enq: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/pay/enqueue HTTP/1.1\r\nHost: localhost\r\n\r\n{\"tx_id\":\"t1\"}")
    b = ok_enq.broker
    assert(str_contains(ok_enq.response, "200 OK"))

    let p_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/pay/pause HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = p_r.broker
    assert(str_contains(p_r.response, "200 OK"))

    let l_p: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/pay/lease?worker=w1 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = l_p.broker
    assert(str_contains(l_p.response, "503 Service Unavailable"))

    let r_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/pay/resume HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = r_r.broker
    assert(str_contains(r_r.response, "200 OK"))

    let sw_r: HttpDispatchResult = conduit_http_dispatch(b, "POST /sweep HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = sw_r.broker
    assert(str_contains(sw_r.response, "200 OK"))
}

pub fn test_batch_enqueue_and_atomic_schema_reject()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_batch_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    b = conduit_set_schema(b, "batch", "items", "sku").unwrap_or(b)
    let seq_before: i64 = b.seq

    // Batch with 1 bad item rejects atomically (0 frames written!)
    let bad_batch: BatchEnqueueOutcome = conduit_enqueue_batch(b, "batch", "items", "{\"sku\":\"A\"}\n{\"missing\":1}\n{\"sku\":\"C\"}", 7, 0, 3, 0)
    b = bad_batch.broker
    assert(str_len(bad_batch.err) > 0)
    assert(bad_batch.count == 0)
    assert(b.seq == seq_before)

    // Valid batch of 3 enqueues all 3 atomically
    let ok_batch: BatchEnqueueOutcome = conduit_enqueue_batch(b, "batch", "items", "{\"sku\":\"A\"}\n{\"sku\":\"B\"}\n{\"sku\":\"C\"}", 7, 0, 3, 0)
    b = ok_batch.broker
    assert(str_len(ok_batch.err) == 0)
    assert(ok_batch.count == 3)
    assert(str_contains(ok_batch.job_ids_json, "job_3"))
    assert(conduit_stats(b).ready_jobs == 3)
}

pub fn test_job_cancel_and_queue_purge()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_cancel_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let e1: EnqueueOutcome = conduit_enqueue(b, "ops", "q1", "j1", 0, 3, "")
    b = e1.broker
    let e2: EnqueueOutcome = conduit_enqueue(b, "ops", "q1", "j2", 0, 3, "")
    b = e2.broker
    let e3: EnqueueOutcome = conduit_enqueue(b, "ops", "q1", "j3", 0, 3, "")
    b = e3.broker

    b = conduit_cancel_job(b, "ops", "q1", e1.job_id, "duplicate_req").unwrap_or(b)
    assert(b.cancelled_total == 1)

    let po: PurgeOutcome = conduit_purge_queue(b, "ops", "q1")
    b = po.broker
    assert(str_len(po.err) == 0)
    assert(po.purged == 2)
    assert(b.cancelled_total == 3)

    // Reopen from WAL confirms 0 ready jobs remain
    b = conduit_open(dir).unwrap_or(b)
    assert(conduit_stats(b).ready_jobs == 0)
}

pub fn test_worker_progress_checkpoint_and_inspect()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_prog_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let e1: EnqueueOutcome = conduit_enqueue(b, "ml", "train", "epoch_job", 0, 3, "")
    b = e1.broker
    let lo: LeaseOutcome = conduit_lease_open(b, "ml", "train", "gpu_w1", 30000)
    b = lo.broker
    assert(lo.info.found)

    // Intruder worker cannot overwrite progress
    let bad_p: res[ConduitBroker, str] = conduit_report_progress(b, "ml", "train", lo.info.job_id, "gpu_w2", 80, "hijack")
    assert(bad_p.is_err())

    // Owner worker saves checkpoint -> persists across compaction + reopen
    b = conduit_report_progress(b, "ml", "train", lo.info.job_id, "gpu_w1", 65, "epoch=13/20").unwrap_or(b)
    b = conduit_compact(b).unwrap_or(b)
    b = conduit_open(dir).unwrap_or(b)

    let insp: str = conduit_job_inspect_json(b, "ml", "train", lo.info.job_id)
    assert(str_contains(insp, "\"state\":\"leased\""))
    assert(str_contains(insp, "\"progress_pct\":65"))
    assert(str_contains(insp, "\"progress_note\":\"epoch=13/20\""))

    let ls: DeliveryLease = conduit_lease_begin("ml", lo.info)
    b = conduit_ack(b, ls).unwrap_or(b)
}

pub fn test_v06_http_batch_progress_cancel_purge_routes()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_v06http_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let br: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/etl/enqueue_batch?priority=8 HTTP/1.1\r\nHost: localhost\r\n\r\na\nb\nc")
    b = br.broker
    assert(str_contains(br.response, "200 OK"))
    assert(str_contains(br.response, "\"count\":3"))

    let lr: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/etl/lease?worker=w_etl HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = lr.broker
    assert(str_contains(lr.response, "200 OK"))

    let pr: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/etl/progress/job_1?worker=w_etl&pct=40 HTTP/1.1\r\nHost: localhost\r\n\r\nchunk_4")
    b = pr.broker
    assert(str_contains(pr.response, "200 OK"))

    let ir: HttpDispatchResult = conduit_http_dispatch(b, "GET /queues/etl/job/job_1 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = ir.broker
    assert(str_contains(ir.response, "\"progress_pct\":40"))
    assert(str_contains(ir.response, "\"progress_note\":\"chunk_4\""))

    let cr: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/etl/cancel/job_2?reason=skip HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = cr.broker
    assert(str_contains(cr.response, "200 OK"))

    let pur: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/etl/purge HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = pur.broker
    assert(str_contains(pur.response, "\"purged\":1"))
}

pub fn test_tenant_quota_backpressure_and_batch_limit()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_quota_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    // Set tenant "acme" max_ready = 2 and persist through compaction + reopen
    b = conduit_set_tenant_quota(b, "acme", 2).unwrap_or(b)
    b = conduit_compact(b).unwrap_or(b)
    b = conduit_open(dir).unwrap_or(b)

    let e1: EnqueueOutcome = conduit_enqueue(b, "acme", "orders", "p1", 0, 3, "k1")
    b = e1.broker
    assert(str_len(e1.err) == 0)

    let e2: EnqueueOutcome = conduit_enqueue(b, "acme", "billing", "p2", 0, 3, "k2")
    b = e2.broker
    assert(str_len(e2.err) == 0)

    // Third ready job across any queue for "acme" is rejected by quota
    let e3: EnqueueOutcome = conduit_enqueue(b, "acme", "orders", "p3", 0, 3, "k3")
    b = e3.broker
    assert(str_contains(e3.err, "quota"))
    assert(b.quota_rejected_total == 1)

    // Duplicate idempotency retry still succeeds even at quota
    let dup: EnqueueOutcome = conduit_enqueue(b, "acme", "orders", "p1", 0, 3, "k1")
    b = dup.broker
    assert(dup.deduplicated)
    assert(str_len(dup.err) == 0)

    // Another tenant ("beta") is isolated and unaffected
    let ob: EnqueueOutcome = conduit_enqueue(b, "beta", "orders", "b1", 0, 3, "")
    b = ob.broker
    assert(str_len(ob.err) == 0)

    // Leasing one job frees a ready slot, but a batch of 2 still exceeds max_ready=2 atomically
    let lo: LeaseOutcome = conduit_lease_open(b, "acme", "orders", "w1", 30000)
    b = lo.broker
    assert(lo.info.found)
    let batch_fail: BatchEnqueueOutcome = conduit_enqueue_batch(b, "acme", "orders", "x1\nx2", 5, 0, 3, 0)
    b = batch_fail.broker
    assert(str_contains(batch_fail.err, "quota"))
    assert(batch_fail.count == 0)

    let ls: DeliveryLease = conduit_lease_begin("acme", lo.info)
    b = conduit_ack(b, ls).unwrap_or(b)
}

pub fn test_v07_http_tenant_quota_and_429_backpressure()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_v07http_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let hr: HttpDispatchResult = conduit_http_dispatch(b, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = hr.broker
    assert(str_contains(hr.response, "\"version\":\"1.0.0\""))

    let qr: HttpDispatchResult = conduit_http_dispatch(b, "POST /tenant/quota?tenant=shop&max_ready=1 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = qr.broker
    assert(str_contains(qr.response, "200 OK"))
    assert(str_contains(qr.response, "\"max_ready\":1"))

    let ok1: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/orders/enqueue?tenant=shop HTTP/1.1\r\nHost: localhost\r\n\r\nfirst")
    b = ok1.broker
    assert(str_contains(ok1.response, "200 OK"))

    let rej: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/orders/enqueue?tenant=shop HTTP/1.1\r\nHost: localhost\r\n\r\nsecond")
    b = rej.broker
    assert(str_contains(rej.response, "429 Too Many Requests"))

    let met: HttpDispatchResult = conduit_http_dispatch(b, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = met.broker
    assert(str_contains(met.response, "conduit_quota_rejected_total 1"))
}

pub fn test_end_to_end_ncp_db_outbox_dag_aead_pipeline()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_e2e_pipe_", i64_to_str(clock_now_ns()))
    let mut cli: ConduitClient = client_open(dir, "store_prod").unwrap_or(ConduitClient { tenant: "store_prod", broker: conduit_empty_broker(dir) })

    // 1. Configure tenant quota + schema contract via SDK
    cli = client_set_tenant_quota(cli, 10).unwrap_or(cli)
    cli = client_set_schema(cli, "orders", "order_id,amount").unwrap_or(cli)

    // 2. Relay a ncp-db MVCC outbox record (seq=42) -> enqueues job + publishes audit stream
    let pay: str = "{\"order_id\":\"ORD-7001\",\"amount\":1499}"
    let r1: OutboxRelayResult = client_outbox_relay(cli, "orders", "audit", "ORD-7001", 42, pay)
    cli = r1.client
    assert(str_len(r1.err) == 0)
    assert(!r1.deduplicated)
    assert(r1.stream_offset == 1)

    // 3. Duplicate relay of same ncp-db seq=42 deduplicates cleanly
    let r2: OutboxRelayResult = client_outbox_relay(cli, "orders", "audit", "ORD-7001", 42, pay)
    cli = r2.client
    assert(r2.deduplicated)
    assert(str_eq(r2.job_id, r1.job_id))

    // 4. Add downstream Workflow DAG child depending on the relayed order job
    let child_pay: str = "{\"order_id\":\"ORD-7001\",\"amount\":1499,\"stage\":\"ship\"}"
    let ch: ClientEnqueueResult = client_enqueue_dag(cli, "orders", child_pay, 8, 0, 3, "ship_7001", r1.job_id)
    cli = ch.client
    assert(str_len(ch.err) == 0)
    assert(str_contains(client_dag_status(cli, "orders", ch.job_id), "\"satisfied\":false"))

    // 5. Lease parent order, record progress checkpoint, ack with linear DeliveryLease
    let lo1: ClientLeaseResult = client_lease(cli, "orders", "worker_pay", 30000)
    cli = lo1.client
    assert(lo1.info.found)
    assert(str_eq(lo1.info.job_id, r1.job_id))
    cli = client_report_progress(cli, "orders", lo1.info.job_id, "worker_pay", 50, "captured").unwrap_or(cli)
    assert(str_contains(client_job_inspect(cli, "orders", lo1.info.job_id), "\"progress_pct\":50"))
    let ls1: DeliveryLease = client_begin_lease(cli, lo1.info)
    cli = client_ack(cli, ls1).unwrap_or(cli)

    // 6. Child DAG job is now unlocked, leased, and acked
    assert(str_contains(client_dag_status(cli, "orders", ch.job_id), "\"satisfied\":true"))
    let lo2: ClientLeaseResult = client_lease(cli, "orders", "worker_ship", 30000)
    cli = lo2.client
    assert(lo2.info.found)
    assert(str_eq(lo2.info.job_id, ch.job_id))
    let ls2: DeliveryLease = client_begin_lease(cli, lo2.info)
    cli = client_ack(cli, ls2).unwrap_or(cli)

    // 7. Verify cryptographic BLAKE2b-256 Merkle WAL on disk
    let vr: VerifyResult = conduit_verify_on_disk(cli.broker)
    assert(vr.ok)
    assert(vr.checked_frames >= 7)
}

pub fn test_dlq_alert_rules_and_persistence()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_alert_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    // Configure durable DLQ alert rule -> compact -> reopen
    b = conduit_set_dlq_alert(b, "fin", "payouts", "ops_alerts").unwrap_or(b)
    b = conduit_compact(b).unwrap_or(b)
    b = conduit_open(dir).unwrap_or(b)

    let enq: EnqueueOutcome = conduit_enqueue(b, "fin", "payouts", "bad_tx", 0, 1, "")
    b = enq.broker
    let lo: LeaseOutcome = conduit_lease_open(b, "fin", "payouts", "w1", 30000)
    b = lo.broker
    assert(lo.info.found)
    let ls: DeliveryLease = conduit_lease_begin("fin", lo.info)
    b = conduit_nack(b, ls, "bank_timeout", 10).unwrap_or(b)

    // Alert automatically published to ops_alerts stream
    assert(b.dlq_alerts_total == 1)
    let evs: str = conduit_stream_read_json(b, "fin", "ops_alerts", "pager", 10)
    assert(str_contains(evs, "dlq_alert"))
    assert(str_contains(evs, "bank_timeout"))
    assert(str_contains(conduit_dlq_alerts_json(b, "fin"), "\"alert_stream\":\"ops_alerts\""))
}

pub fn test_stream_consumer_group_lag_inspection()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_lag_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    b = conduit_publish(b, "t1", "orders", "e1").unwrap_or(b)
    b = conduit_publish(b, "t1", "orders", "e2").unwrap_or(b)
    b = conduit_publish(b, "t1", "orders", "e3").unwrap_or(b)
    b = conduit_stream_commit(b, "t1", "orders", "analytics", 1).unwrap_or(b)

    let lag_j: str = conduit_stream_lag_json(b, "t1", "orders", "analytics")
    assert(str_contains(lag_j, "\"latest_offset\":3"))
    assert(str_contains(lag_j, "\"committed_offset\":1"))
    assert(str_contains(lag_j, "\"lag\":2"))

    let lag_cql: CqlExecResult = conduit_exec_cql(b, "t1", "LAG orders GROUP analytics")
    assert(lag_cql.res.ok)
    assert(str_contains(lag_cql.res.body_json, "\"lag\":2"))
}

pub fn test_v08_http_alerts_lag_and_metrics()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_v08http_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let hr: HttpDispatchResult = conduit_http_dispatch(b, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = hr.broker
    assert(str_contains(hr.response, "\"version\":\"1.0.0\""))

    let ar: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/jobs/alert?tenant=ops&stream=dlq_feed HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = ar.broker
    assert(str_contains(ar.response, "200 OK"))
    assert(str_contains(ar.response, "dlq_feed"))

    let al: HttpDispatchResult = conduit_http_dispatch(b, "GET /alerts?tenant=ops HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = al.broker
    assert(str_contains(al.response, "200 OK"))

    let p1: HttpDispatchResult = conduit_http_dispatch(b, "POST /streams/events/publish?tenant=ops HTTP/1.1\r\nHost: localhost\r\n\r\nev1")
    b = p1.broker
    let lg: HttpDispatchResult = conduit_http_dispatch(b, "GET /streams/events/lag?tenant=ops&group=sub1 HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = lg.broker
    assert(str_contains(lg.response, "\"lag\":1"))

    let met: HttpDispatchResult = conduit_http_dispatch(b, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = met.broker
    assert(str_contains(met.response, "conduit_dlq_alerts_total 0"))
}

pub fn test_cluster_vote_quorum_promotion_http()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_cvote_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_with_cluster(conduit_open(dir).unwrap_or(conduit_empty_broker(dir)), "n1", "n2")

    let e1: HttpDispatchResult = conduit_http_dispatch(b, "POST /cluster/election HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = e1.broker
    assert(str_contains(e1.response, "\"role\":\"candidate\""))
    assert(str_contains(e1.response, "\"quorum\":2"))

    let v1: HttpDispatchResult = conduit_http_dispatch(b, "POST /cluster/vote?voter=n2&term=1&granted=true HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = v1.broker
    assert(str_contains(v1.response, "200 OK"))
    assert(str_contains(v1.response, "\"role\":\"leader\""))
    assert(str_contains(v1.response, "\"leader_id\":\"n1\""))
    assert(b.cluster.fencing_token > 0)
}

pub fn test_tenant_export_json_and_merkle_root()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_export_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    b = conduit_set_tenant_quota(b, "acme", 5).unwrap_or(b)
    let e1: EnqueueOutcome = conduit_enqueue_priority(b, "acme", "orders", "pay_1", 9, 0, 3, "")
    b = e1.broker
    b = conduit_publish(b, "acme", "audit", "ev_1").unwrap_or(b)
    let e2: EnqueueOutcome = conduit_enqueue(b, "other", "orders", "secret_other", 0, 3, "")
    b = e2.broker

    let exp: str = conduit_export_json(b, "acme")
    assert(str_contains(exp, "\"tenant\":\"acme\""))
    assert(str_contains(exp, "\"max_ready_quota\":5"))
    assert(str_contains(exp, "pay_1"))
    assert(str_contains(exp, "\"stream\":\"audit\""))
    assert(!str_contains(exp, "secret_other"))
    assert(str_contains(exp, conduit_merkle_current_root(b)))
}

pub fn test_v09_http_export_and_cluster_vote_routes()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_v09http_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))

    let hr: HttpDispatchResult = conduit_http_dispatch(b, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = hr.broker
    assert(str_contains(hr.response, "\"version\":\"1.0.0\""))

    let eq: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/tasks/enqueue?tenant=ops HTTP/1.1\r\nHost: localhost\r\n\r\nhello_v09")
    b = eq.broker
    let ex: HttpDispatchResult = conduit_http_dispatch(b, "GET /export?tenant=ops HTTP/1.1\r\nHost: localhost\r\n\r\n")
    b = ex.broker
    assert(str_contains(ex.response, "200 OK"))
    assert(str_contains(ex.response, "hello_v09"))

    let cql_ex: CqlExecResult = conduit_exec_cql(b, "ops", "EXPORT")
    assert(cql_ex.res.ok)
    assert(str_contains(cql_ex.res.body_json, "hello_v09"))
}

pub fn test_v10_full_soak_and_sdk_surface()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_v10_soak_", i64_to_str(clock_now_ns()))
    let mut c: ConduitClient = client_open(dir, "prod").unwrap_or(ConduitClient { tenant: "prod", broker: conduit_empty_broker(dir) })

    // Configure quota, rate limit, DLQ alert rule & encrypted stream event
    c = client_set_tenant_quota(c, 100).unwrap_or(c)
    assert(str_contains(client_get_tenant_quota(c), "\"max_ready\":100"))
    c = client_set_rate_limit(c, "soak", 1000).unwrap_or(c)
    c = client_set_dlq_alert(c, "soak", "soak_alerts").unwrap_or(c)

    let k: secret[bytes[32]] = conduit_derive_key(secret("conduit-v10-master"), "soak-salt")
    let pub_enc: res[ConduitBroker, str] = conduit_publish_encrypted(c.broker, "prod", "sec_stream", "{\"secret\":\"v1\"}", k, "soak-salt")
    assert(pub_enc.is_ok())
    c = ConduitClient { tenant: "prod", broker: pub_enc.unwrap_or(c.broker) }
    assert(str_contains(client_stream_lag(c, "sec_stream", "sec_grp"), "\"lag\":1"))

    // Pause -> verify lease blocked -> resume
    c = client_pause_queue(c, "soak").unwrap_or(c)
    let e_p: ClientEnqueueResult = client_enqueue_priority(c, "soak", "{\"n\":0}", 9, 0, 3, "soak_0")
    c = e_p.client
    let lp: ClientLeaseResult = client_lease(c, "soak", "w_soak", 30000)
    c = lp.client
    assert(lp.info.paused)
    c = client_resume_queue(c, "soak").unwrap_or(c)

    // 25-job durable soak loop: enqueue -> lease -> extend -> progress -> ack
    let mut i: i64 = 1
    while i < 25 {
        let eq: ClientEnqueueResult = client_enqueue_priority(c, "soak", str_concat("{\"n\":", str_concat(i64_to_str(i), "}")), 5, 0, 3, "")
        c = eq.client
        assert(str_len(eq.err) == 0)
        i = i + 1
    }
    let mut acked: i64 = 0
    let mut j: i64 = 0
    while j < 25 {
        let lo: ClientLeaseResult = client_lease(c, "soak", "w_soak", 30000)
        c = lo.client
        assert(lo.info.found)
        c = client_extend_lease(c, "soak", lo.info.job_id, "w_soak", 60000).unwrap_or(c)
        c = client_report_progress(c, "soak", lo.info.job_id, "w_soak", 100, "ok").unwrap_or(c)
        let ls: DeliveryLease = client_begin_lease(c, lo.info)
        c = client_ack(c, ls).unwrap_or(c)
        acked = acked + 1
        j = j + 1
    }
    assert(acked == 25)

    // Compact, reopen, export JSON, and verify BLAKE2b-256 Merkle WAL
    let cb: ConduitBroker = conduit_compact(c.broker).unwrap_or(c.broker)
    let rb: ConduitBroker = conduit_open(dir).unwrap_or(cb)
    c = ConduitClient { tenant: "prod", broker: rb }
    let exp: str = client_export_json(c)
    assert(str_contains(exp, "\"version\":\"1.0.0\""))
    assert(conduit_stats(c.broker).done_jobs == 25)
    assert(conduit_verify_on_disk(c.broker).ok)
}

pub fn test_compaction_interrupted_before_wal_reset()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_midcompact_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    b = conduit_enqueue(b, "t", "q", "first", 0, 3, "k1").broker
    b = conduit_enqueue(b, "t", "q", "second", 0, 3, "k2").broker
    let old_wal: str = fs_read(b.wal_path).unwrap_or("")
    assert(str_len(old_wal) > 0)
    b = conduit_compact(b).unwrap_or(b)

    // Crash after the snapshot was replaced and before the WAL was emptied
    assert(fs_write_atomic(b.wal_path, old_wal).is_ok())
    let mut r: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker("lost"))
    assert(r.seq == 2)
    assert(conduit_stats(r).ready_jobs == 2)
    assert(conduit_verify_on_disk(r).ok)

    // The recovered log must take new writes and still reopen
    r = conduit_enqueue(r, "t", "q", "third", 0, 3, "k3").broker
    let r2: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker("lost"))
    assert(r2.seq == 3)
    assert(conduit_stats(r2).ready_jobs == 3)
    assert(conduit_verify_on_disk(r2).ok)

    // Leftover frames that are not the ones in the snapshot are refused
    let other_dir: str = str_concat(dir, "_other")
    let mut o: ConduitBroker = conduit_open(other_dir).unwrap_or(conduit_empty_broker(other_dir))
    o = conduit_enqueue(o, "t", "q", "forged", 0, 3, "").broker
    let forged: str = fs_read(o.wal_path).unwrap_or("")
    let c: ConduitBroker = conduit_compact(r2).unwrap_or(r2)
    assert(fs_write_atomic(c.wal_path, forged).is_ok())
    assert(conduit_open(dir).is_err())
}

pub fn test_truncated_snapshot_is_never_accepted()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_snapcheck_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    b = conduit_enqueue(b, "t", "q", "first", 0, 3, "").broker
    b = conduit_enqueue(b, "t", "q", "second", 0, 3, "").broker
    b = conduit_compact(b).unwrap_or(b)
    let snap: str = fs_read(b.snap_path).unwrap_or("")
    assert(snapshot_matches_broker(b, snap).is_ok())
    assert(snapshot_matches_broker(b, str_slice(snap, 0, str_len(snap) - 20)).is_err())
    // Cut right after the header, so what is left still parses
    let header_end: i64 = find_char(snap, "\n", 0) + 1
    assert(snapshot_matches_broker(b, str_slice(snap, 0, header_end)).is_err())
}

pub fn wait_ms(ms: i64)
    uses [Clock]
{
    let until: i64 = clock_now_ms() + ms
    while clock_now_ms() < until { }
}

pub fn test_stale_delivery_cannot_settle_job()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_stale_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    b = conduit_enqueue(b, "t", "q", "p", 0, 5, "").broker

    // Never leased: nothing to settle
    assert(conduit_ack_by_id(b, "t", "q", "job_1").is_err())
    assert(conduit_nack_by_id(b, "t", "q", "job_1", "x", 0).is_err())

    let l1: LeaseOutcome = conduit_lease_open(b, "t", "q", "w1", 1)
    b = l1.broker
    assert(l1.info.found)
    wait_ms(5)
    let l2: LeaseOutcome = conduit_lease_open(b, "t", "q", "w2", 60000)
    b = l2.broker
    assert(l2.info.found && l2.info.attempt == 2)

    let seq_before: i64 = b.seq
    assert(conduit_ack(b, conduit_lease_begin("t", l1.info)).is_err())
    assert(conduit_nack(b, conduit_lease_begin("t", l1.info), "late", 0).is_err())
    assert(conduit_dead_letter(b, conduit_lease_begin("t", l1.info), "late").is_err())
    // The same worker name with an old attempt is stale too
    assert(conduit_ack_delivery(b, "t", "q", "job_1", "w2", 1).is_err())
    assert(b.seq == seq_before)

    b = conduit_ack(b, conduit_lease_begin("t", l2.info)).unwrap_or(b)
    assert(conduit_stats(b).done_jobs == 1)
    let seq_done: i64 = b.seq

    // Retrying the same ack succeeds without a second WAL frame; a stale one still fails
    b = conduit_ack(b, conduit_lease_begin("t", l2.info)).unwrap_or(conduit_empty_broker("lost"))
    assert(b.seq == seq_done && b.acked_total == 1)
    assert(conduit_ack(b, conduit_lease_begin("t", l1.info)).is_err())
    // A finished job cannot be brought back
    assert(conduit_nack_by_id(b, "t", "q", "job_1", "x", 0).is_err())
}

pub fn test_settle_ownership_over_http_and_cql()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_own_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    b = conduit_enqueue(b, "default", "q", "a", 0, 5, "").broker
    b = conduit_enqueue(b, "default", "q", "b", 0, 5, "").broker
    b = conduit_lease_open(b, "default", "q", "w1", 60000).broker
    b = conduit_lease_open(b, "default", "q", "w1", 60000).broker

    let wrong: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/q/ack/job_1?worker=w2&attempt=1 HTTP/1.1\r\n\r\n")
    assert(str_contains(wrong.response, "409 Conflict"))
    let wrong_n: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/q/nack/job_1?worker=w1&attempt=9 HTTP/1.1\r\n\r\n")
    assert(str_contains(wrong_n.response, "409 Conflict"))
    let missing: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/q/ack/job_99 HTTP/1.1\r\n\r\n")
    assert(str_contains(missing.response, "404"))
    let right: HttpDispatchResult = conduit_http_dispatch(b, "POST /queues/q/ack/job_1?worker=w1&attempt=1 HTTP/1.1\r\n\r\n")
    b = right.broker
    assert(str_contains(right.response, "200 OK"))

    let q_ack: CqlExecResult = conduit_exec_cql(b, "default", "ACK job_2 WORKER w2")
    assert(q_ack.res.status == 409)
    let q_nack: CqlExecResult = conduit_exec_cql(b, "default", "NACK job_2 WORKER w1 ATTEMPT 7 REASON x")
    assert(q_nack.res.status == 409)
    // Words inside REASON are text, not options; and the plain form keeps working
    let q_reason: CqlExecResult = conduit_exec_cql(b, "default", "NACK job_2 REASON lost WORKER w2")
    assert(q_reason.res.status == 200)
    let q_plain: CqlExecResult = conduit_exec_cql(b, "default", "ACK job_2")
    assert(q_plain.res.status == 200)
}

pub fn test_lease_expiry_on_last_attempt_dead_letters()
    uses [FS.Read, FS.Write, Clock]
{
    let dir: str = str_concat("/tmp/conduit_test_poison_", i64_to_str(clock_now_ns()))
    let mut b: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker(dir))
    b = conduit_set_dlq_alert(b, "t", "q", "alerts").unwrap_or(b)
    b = conduit_enqueue(b, "t", "q", "poison", 0, 2, "").broker
    b = conduit_enqueue(b, "t", "q", "healthy", 0, 2, "").broker
    let mut round: i64 = 0
    while round < 2 {
        let lo: LeaseOutcome = conduit_lease_open(b, "t", "q", "w", 1)
        b = lo.broker
        assert(str_eq(lo.info.job_id, "job_1") && lo.info.attempt == round + 1)
        wait_ms(5)
        round = round + 1
    }
    let next: LeaseOutcome = conduit_lease_open(b, "t", "q", "w", 60000)
    b = next.broker
    assert(str_eq(next.info.job_id, "job_2"))
    assert(conduit_stats(b).dlq_jobs == 1)
    assert(str_contains(conduit_dlq_list_json(b, "t", "q"), "lease_expired"))
    assert(b.dlq_alerts_total == 1)
    let r: ConduitBroker = conduit_open(dir).unwrap_or(conduit_empty_broker("lost"))
    assert(conduit_stats(r).dlq_jobs == 1)
}

pub fn test_http_request_framing() {
    let head: str = "POST /queues/q/enqueue HTTP/1.1\r\ncontent-length: 5\r\n\r\n"
    assert(http_frame("POST /queues/q/enq").need_more)
    assert(http_frame(head).need_more)
    assert(http_frame(str_concat(head, "abc")).need_more)
    let whole: HttpFrame = http_frame(str_concat(head, "abcde"))
    assert(!whole.need_more && whole.err_status == 0 && whole.total_len == str_len(head) + 5)
    // Bytes after the declared body do not become part of it
    assert(http_frame(str_concat(head, "abcdeXYZ")).total_len == str_len(head) + 5)
    let bare: HttpFrame = http_frame("GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
    assert(!bare.need_more && bare.err_status == 0)

    assert(http_frame("POST / HTTP/1.1\r\n\r\nabc").err_status == 411)
    assert(http_frame("POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n").err_status == 411)
    assert(http_frame("POST / HTTP/1.1\r\nContent-Length: 5x\r\n\r\n").err_status == 400)
    assert(http_frame("POST / HTTP/1.1\r\nContent-Length: -1\r\n\r\n").err_status == 400)
    assert(http_frame("POST / HTTP/1.1\r\nContent-Length: 1048577\r\n\r\n").err_status == 413)
    assert(http_verify_bearer("GET / HTTP/1.1\r\nauthorization: Bearer tok\r\n\r\n", "tok"))
    assert(!http_verify_bearer("GET / HTTP/1.1\r\nauthorization: Bearer TOK\r\n\r\n", "tok"))
}

pub fn test_conduit_validated_cli_boundaries() {
    let fixed: ListenPort = ListenPort(7433)
    assert_eq(fixed.raw(), 7433)
    match parse_listen_port("0") {
        Ok(p) => assert_eq(p.raw(), 0),
        Err(_) => assert(false),
    }
    match parse_listen_port("65535") {
        Ok(p) => assert_eq(p.raw(), 65535),
        Err(_) => assert(false),
    }
    match parse_listen_port("-1") {
        Ok(_) => assert(false),
        Err(_) => assert(true),
    }
    match parse_listen_port("65536") {
        Ok(_) => assert(false),
        Err(_) => assert(true),
    }
    match parse_listen_port("secret-bad-port-sentinel") {
        Ok(_) => assert(false),
        Err(msg) => assert(!str_contains(msg, "secret-bad-port-sentinel")),
    }
    match parse_non_neg_count("0") {
        Ok(c) => assert_eq(c.raw(), 0),
        Err(_) => assert(false),
    }
    match parse_non_neg_count("-1") {
        Ok(_) => assert(false),
        Err(_) => assert(true),
    }
}

pub fn test_http_keep_alive_headers() {
    assert(http_should_keep_alive("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"))
    assert(!http_should_keep_alive("GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"))
    assert(!http_should_keep_alive("GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n"))
    assert(http_should_keep_alive("GET /health HTTP/1.0\r\nHost: localhost\r\nConnection: Keep-Alive\r\n\r\n"))
    let base: str = http_json_resp(200, "{\"ok\":true}")
    let kept: str = http_apply_connection_header(base, true)
    let closed: str = http_apply_connection_header(base, false)
    assert(str_contains(kept, "Connection: keep-alive"))
    assert(str_contains(kept, "Keep-Alive: timeout=1, max=64"))
    assert(str_contains(closed, "Connection: close"))
}
