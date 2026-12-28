#!/usr/bin/env bash
set -euo pipefail

# Real Live End-to-End Integration Harness: Strata (DB) <-> Conduit (Broker v0.7.0)
# Usage: bash examples/strata_conduit_e2e.sh <path-to-strata-bin> <path-to-conduit-bin>

STRATA_BIN="${1:?usage: $0 <strata-bin> <conduit-bin>}"
CONDUIT_BIN="${2:?usage: $0 <strata-bin> <conduit-bin>}"

WORK_DIR="$(mktemp -d /tmp/strata_conduit_e2e.XXXXXX)"
STRATA_DIR="$WORK_DIR/strata_data"
CONDUIT_DIR="$WORK_DIR/conduit_data"
PORT="${CONDUIT_E2E_PORT:-17433}"
AUTH_TOKEN="e2e-bearer-token-v07"
SERVER_PID=""

cleanup() {
    if [[ -n "$SERVER_PID" ]]; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

echo "=== [1/7] Initializing Strata DB & writing transactional order + outbox ==="
"$STRATA_BIN" init --dir "$STRATA_DIR" >/dev/null
"$STRATA_BIN" exec --dir "$STRATA_DIR" --q 'PUT order:ORD-7001 {"order_id":"ORD-7001","amount":1499,"status":"pending"}' >/dev/null
"$STRATA_BIN" exec --dir "$STRATA_DIR" --q 'PUT outbox:ORD-7001 {"order_id":"ORD-7001","amount":1499,"strata_seq":2}' >/dev/null
OUTBOX_RAW="$("$STRATA_BIN" exec --dir "$STRATA_DIR" --q 'GET outbox:ORD-7001')"
echo "Strata outbox read: $OUTBOX_RAW"
echo "$OUTBOX_RAW" | grep -q 'ORD-7001'

echo "=== [2/7] Initializing Conduit v0.7.0 & configuring schema + tenant quota ==="
"$CONDUIT_BIN" init --dir "$CONDUIT_DIR" >/dev/null
"$CONDUIT_BIN" exec --dir "$CONDUIT_DIR" --tenant store_prod --q 'SCHEMA SET orders REQUIRED order_id,amount' >/dev/null
"$CONDUIT_BIN" exec --dir "$CONDUIT_DIR" --tenant store_prod --q 'QUOTA SET 2' >/dev/null

echo "=== [3/7] Starting live Conduit HTTP/1.1 server with Bearer Auth on 127.0.0.1:$PORT ==="
"$CONDUIT_BIN" serve --dir "$CONDUIT_DIR" --host 127.0.0.1 --port "$PORT" --auth-token "$AUTH_TOKEN" >"$WORK_DIR/conduit.log" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 40); do
    if curl -fsS "http://127.0.0.1:$PORT/health" >/dev/null 2>&1; then
        break
    fi
    sleep 0.1
done

HEALTH="$(curl -fsS "http://127.0.0.1:$PORT/health")"
echo "Health: $HEALTH"
echo "$HEALTH" | grep -q '"version":"0.7.0"'

# Verify unauthenticated request is rejected with 401
UNAUTH_CODE="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT/stats")"
echo "Unauthenticated /stats HTTP status: $UNAUTH_CODE"
[[ "$UNAUTH_CODE" == "401" ]]

echo "=== [4/7] Relaying Strata outbox -> Conduit over live HTTP/1.1 + testing idempotency & 429 quota ==="
ORDER_JSON='{"order_id":"ORD-7001","amount":1499}'
ENQ1="$(curl -fsS -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    --data "$ORDER_JSON" \
    "http://127.0.0.1:$PORT/queues/orders/enqueue?tenant=store_prod&priority=9&idem=outbox::ORD-7001::2")"
echo "Enqueue #1: $ENQ1"
echo "$ENQ1" | grep -q '"deduplicated":false'

# Idempotent retry of same Strata outbox record
ENQ_DUP="$(curl -fsS -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    --data "$ORDER_JSON" \
    "http://127.0.0.1:$PORT/queues/orders/enqueue?tenant=store_prod&priority=9&idem=outbox::ORD-7001::2")"
echo "Idempotent retry: $ENQ_DUP"
echo "$ENQ_DUP" | grep -q '"deduplicated":true'

# Fill 2nd slot of tenant quota (max_ready=2)
ENQ2="$(curl -fsS -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    --data '{"order_id":"ORD-7002","amount":500}' \
    "http://127.0.0.1:$PORT/queues/orders/enqueue?tenant=store_prod&priority=5")"
echo "Enqueue #2: $ENQ2"
echo "$ENQ2" | grep -q '"ok":true'

# 3rd ready job hits tenant quota backpressure -> HTTP 429 Too Many Requests
QUOTA_CODE="$(curl -s -o "$WORK_DIR/quota_err.json" -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    --data '{"order_id":"ORD-7003","amount":999}' \
    "http://127.0.0.1:$PORT/queues/orders/enqueue?tenant=store_prod")"
echo "Quota overflow HTTP status: $QUOTA_CODE ($(cat "$WORK_DIR/quota_err.json"))"
[[ "$QUOTA_CODE" == "429" ]]

echo "=== [5/7] Worker lease -> progress checkpoint -> ack -> audit stream publish ==="
LEASE="$(curl -fsS -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    "http://127.0.0.1:$PORT/queues/orders/lease?tenant=store_prod&worker=worker_fulfill&ttl_ms=30000")"
echo "Leased highest-priority job: $LEASE"
echo "$LEASE" | grep -q '"job_id":"job_1"'
echo "$LEASE" | grep -q 'ORD-7001'

PROG="$(curl -fsS -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    --data "payment_captured_via_strata" \
    "http://127.0.0.1:$PORT/queues/orders/progress/job_1?tenant=store_prod&worker=worker_fulfill&pct=75")"
echo "Progress checkpoint: $PROG"
echo "$PROG" | grep -q '"pct":75'

ACK="$(curl -fsS -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    "http://127.0.0.1:$PORT/queues/orders/ack/job_1?tenant=store_prod")"
echo "Ack: $ACK"
echo "$ACK" | grep -q '"acked":"job_1"'

PUB="$(curl -fsS -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    --data '{"event":"order_fulfilled","order_id":"ORD-7001"}' \
    "http://127.0.0.1:$PORT/streams/audit/publish?tenant=store_prod")"
echo "Audit stream publish: $PUB"
echo "$PUB" | grep -q '"offset":1'

echo "=== [6/7] Checking live Prometheus /metrics & Built-In /ui Web Console ==="
METRICS="$(curl -fsS -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$PORT/metrics")"
echo "$METRICS" | grep -q 'conduit_quota_rejected_total 1'
echo "$METRICS" | grep -q 'conduit_jobs_acked_total 1'
UI_HTML="$(curl -fsS "http://127.0.0.1:$PORT/ui")"
echo "$UI_HTML" | grep -q 'Conduit v0.7.0'
echo "Metrics & Web Console verified!"

# Stop server before offline WAL check
kill "$SERVER_PID" 2>/dev/null || true
wait "$SERVER_PID" 2>/dev/null || true
SERVER_PID=""

echo "=== [7/7] Cryptographic BLAKE2b-256 Merkle WAL verification on BOTH Strata & Conduit ==="
STRATA_VERIFY="$("$STRATA_BIN" verify --dir "$STRATA_DIR")"
CONDUIT_VERIFY="$("$CONDUIT_BIN" verify --dir "$CONDUIT_DIR")"
echo "Strata  verify: $STRATA_VERIFY"
echo "Conduit verify: $CONDUIT_VERIFY"
echo "$STRATA_VERIFY" | grep -q '"ok":true'
echo "$CONDUIT_VERIFY" | grep -q '"ok":true'

echo "=== E2E PASS: Strata <-> Conduit v0.7.0 Live Integration Verified! ==="
