mod log_codec

import types
import merkle

// Pure length-prefixed WAL & Snapshot encoder/decoder for Conduit.
// Declares ZERO capabilities (uses []) — safe for fuzzing and formal proofs.

pub fn log_payload_body(
    seq: i64,
    ts_ms: i64,
    op: str,
    tenant: str,
    queue: str,
    item_id: str,
    payload: str,
    meta: str,
    prev_hex: str
) -> str {
    let mut out: str = "C|"
    out = str_concat(out, i64_to_str(seq))
    out = str_concat(out, "|")
    out = str_concat(out, i64_to_str(ts_ms))
    out = str_concat(out, "|")
    out = str_concat(out, op)
    out = str_concat(out, "|")
    out = str_concat(out, i64_to_str(str_len(tenant)))
    out = str_concat(out, "|")
    out = str_concat(out, tenant)
    out = str_concat(out, "|")
    out = str_concat(out, i64_to_str(str_len(queue)))
    out = str_concat(out, "|")
    out = str_concat(out, queue)
    out = str_concat(out, "|")
    out = str_concat(out, i64_to_str(str_len(item_id)))
    out = str_concat(out, "|")
    out = str_concat(out, item_id)
    out = str_concat(out, "|")
    out = str_concat(out, i64_to_str(str_len(payload)))
    out = str_concat(out, "|")
    out = str_concat(out, payload)
    out = str_concat(out, "|")
    out = str_concat(out, i64_to_str(str_len(meta)))
    out = str_concat(out, "|")
    out = str_concat(out, meta)
    out = str_concat(out, "|")
    out = str_concat(out, prev_hex)
    return out
}

pub fn log_compute_leaf(body: str) -> str {
    return conduit_merkle_leaf(body)
}

pub fn log_encode_frame(
    seq: i64,
    ts_ms: i64,
    op: str,
    tenant: str,
    queue: str,
    item_id: str,
    payload: str,
    meta: str,
    prev_hex: str
) -> str {
    let body: str = log_payload_body(seq, ts_ms, op, tenant, queue, item_id, payload, meta, prev_hex)
    let leaf: str = log_compute_leaf(body)
    return str_concat(str_concat(body, "|"), str_concat(leaf, "\n"))
}

pub fn empty_log_frame() -> LogFrame {
    return LogFrame {
        seq: 0,
        ts_ms: 0,
        op: "",
        tenant: "",
        queue: "",
        item_id: "",
        payload: "",
        meta: "",
        prev_hex: "",
        leaf_hex: "",
        end_pos: 0,
    }
}

pub fn log_decode_frame(buf: str, start: i64) -> LogDecodeResult {
    let total: i64 = str_len(buf)
    if start < 0 || start + 2 >= total {
        return LogDecodeResult { ok: false, frame: empty_log_frame() }
    }
    if !str_eq(str_slice(buf, start, start + 2), "C|") {
        return LogDecodeResult { ok: false, frame: empty_log_frame() }
    }

    let p_seq: i64 = find_char(buf, "|", start + 2)
    if p_seq < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let seq: i64 = parse_i64(str_slice(buf, start + 2, p_seq))

    let p_ts: i64 = find_char(buf, "|", p_seq + 1)
    if p_ts < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let ts_ms: i64 = parse_i64(str_slice(buf, p_seq + 1, p_ts))

    let p_op: i64 = find_char(buf, "|", p_ts + 1)
    if p_op < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let op: str = str_slice(buf, p_ts + 1, p_op)

    let p_tlen: i64 = find_char(buf, "|", p_op + 1)
    if p_tlen < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let tlen: i64 = parse_i64(str_slice(buf, p_op + 1, p_tlen))
    let t_start: i64 = p_tlen + 1
    let t_end: i64 = t_start + tlen
    if tlen < 0 || t_end >= total || !str_eq(str_slice(buf, t_end, t_end + 1), "|") {
        return LogDecodeResult { ok: false, frame: empty_log_frame() }
    }
    let tenant: str = str_slice(buf, t_start, t_end)

    let p_qlen: i64 = find_char(buf, "|", t_end + 1)
    if p_qlen < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let qlen: i64 = parse_i64(str_slice(buf, t_end + 1, p_qlen))
    let q_start: i64 = p_qlen + 1
    let q_end: i64 = q_start + qlen
    if qlen < 0 || q_end >= total || !str_eq(str_slice(buf, q_end, q_end + 1), "|") {
        return LogDecodeResult { ok: false, frame: empty_log_frame() }
    }
    let queue: str = str_slice(buf, q_start, q_end)

    let p_ilen: i64 = find_char(buf, "|", q_end + 1)
    if p_ilen < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let ilen: i64 = parse_i64(str_slice(buf, q_end + 1, p_ilen))
    let i_start: i64 = p_ilen + 1
    let i_end: i64 = i_start + ilen
    if ilen < 0 || i_end >= total || !str_eq(str_slice(buf, i_end, i_end + 1), "|") {
        return LogDecodeResult { ok: false, frame: empty_log_frame() }
    }
    let item_id: str = str_slice(buf, i_start, i_end)

    let p_plen: i64 = find_char(buf, "|", i_end + 1)
    if p_plen < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let plen: i64 = parse_i64(str_slice(buf, i_end + 1, p_plen))
    let p_start: i64 = p_plen + 1
    let p_end: i64 = p_start + plen
    if plen < 0 || p_end >= total || !str_eq(str_slice(buf, p_end, p_end + 1), "|") {
        return LogDecodeResult { ok: false, frame: empty_log_frame() }
    }
    let payload: str = str_slice(buf, p_start, p_end)

    let p_mlen: i64 = find_char(buf, "|", p_end + 1)
    if p_mlen < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let mlen: i64 = parse_i64(str_slice(buf, p_end + 1, p_mlen))
    let m_start: i64 = p_mlen + 1
    let m_end: i64 = m_start + mlen
    if mlen < 0 || m_end >= total || !str_eq(str_slice(buf, m_end, m_end + 1), "|") {
        return LogDecodeResult { ok: false, frame: empty_log_frame() }
    }
    let meta: str = str_slice(buf, m_start, m_end)

    let p_prev: i64 = find_char(buf, "|", m_end + 1)
    if p_prev < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let prev_hex: str = str_slice(buf, m_end + 1, p_prev)

    let p_nl: i64 = find_char(buf, "\n", p_prev + 1)
    if p_nl < 0 { return LogDecodeResult { ok: false, frame: empty_log_frame() } }
    let leaf_hex: str = str_slice(buf, p_prev + 1, p_nl)

    let expected_body: str = log_payload_body(seq, ts_ms, op, tenant, queue, item_id, payload, meta, prev_hex)
    let expected_leaf: str = log_compute_leaf(expected_body)
    if !ct_eq(leaf_hex, expected_leaf) {
        return LogDecodeResult { ok: false, frame: empty_log_frame() }
    }

    return LogDecodeResult {
        ok: true,
        frame: LogFrame {
            seq: seq,
            ts_ms: ts_ms,
            op: op,
            tenant: tenant,
            queue: queue,
            item_id: item_id,
            payload: payload,
            meta: meta,
            prev_hex: prev_hex,
            leaf_hex: leaf_hex,
            end_pos: p_nl + 1,
        },
    }
}

pub fn snap_encode_header(seq: i64, root_hex: str, next_job_num: i64) -> str {
    let mut s: str = "CND1SNAP|"
    s = str_concat(s, i64_to_str(seq))
    s = str_concat(s, "|")
    s = str_concat(s, root_hex)
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(next_job_num))
    return str_concat(s, "\n")
}

pub fn snap_encode_entry(kind: str, key: str, value: str) -> str {
    let mut s: str = str_concat(kind, "|")
    s = str_concat(s, i64_to_str(str_len(key)))
    s = str_concat(s, "|")
    s = str_concat(s, key)
    s = str_concat(s, "|")
    s = str_concat(s, i64_to_str(str_len(value)))
    s = str_concat(s, "|")
    s = str_concat(s, value)
    return str_concat(s, "\n")
}
