#!/usr/bin/env bash
set -euo pipefail

# Live Multi-Node Cluster Replication & Failover E2E Harness: Conduit v0.9.0
# Usage: bash examples/cluster_failover_e2e.sh <path-to-conduit-bin>

CONDUIT_BIN="${1:?usage: $0 <conduit-bin>}"

WORK_DIR="$(mktemp -d /tmp/conduit_cluster_e2e.XXXXXX)"
N1_DIR="$WORK_DIR/node1"
N2_DIR="$WORK_DIR/node2"
P1="${CONDUIT_N1_PORT:-17441}"
P2="${CONDUIT_N2_PORT:-17442}"
AUTH_TOKEN="cluster-e2e-token-v08"
PID1=""
PID2=""

cleanup() {
    if [[ -n "$PID1" ]]; then kill "$PID1" 2>/dev/null || true; wait "$PID1" 2>/dev/null || true; fi
    if [[ -n "$PID2" ]]; then kill "$PID2" 2>/dev/null || true; wait "$PID2" 2>/dev/null || true; fi
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

echo "=== [1/6] Starting 2-node Conduit v0.9.0 cluster (node-1:$P1, node-2:$P2) ==="
"$CONDUIT_BIN" init --dir "$N1_DIR" >/dev/null
"$CONDUIT_BIN" init --dir "$N2_DIR" >/dev/null

"$CONDUIT_BIN" serve --dir "$N1_DIR" --host 127.0.0.1 --port "$P1" --auth-token "$AUTH_TOKEN" --node-id node-1 --peers "node-2" >"$WORK_DIR/n1.log" 2>&1 &
PID1=$!
"$CONDUIT_BIN" serve --dir "$N2_DIR" --host 127.0.0.1 --port "$P2" --auth-token "$AUTH_TOKEN" --node-id node-2 --peers "node-1" >"$WORK_DIR/n2.log" 2>&1 &
PID2=$!

for p in "$P1" "$P2"; do
    for _ in $(seq 1 40); do
        if curl -fsS "http://127.0.0.1:$p/health" >/dev/null 2>&1; then break; fi
        sleep 0.1
    done
done

echo "=== [2/6] Running Raft-lite election & peer vote check (quorum=2) ==="
E1="$(curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P1/cluster/election")"
echo "node-1 election: $E1"
echo "$E1" | grep -q '"term":1'
V1="$(curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P2/cluster/election?candidate=node-1&term=1&last_seq=0")"
echo "node-2 vote reply for node-1: $V1"
echo "$V1" | grep -q '"granted":true'
P1_LEAD="$(curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P1/cluster/vote?voter=node-2&term=1&granted=true")"
echo "node-1 promoted: $P1_LEAD"
echo "$P1_LEAD" | grep -q '"role":"leader"'

curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" \
    "http://127.0.0.1:$P1/queues/payments/alert?tenant=prod&stream=dlq_alerts" >/dev/null

echo "=== [3/6] Processing job lifecycle (enqueue -> lease -> nack -> DLQ alert) on node-1 ==="
curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" \
    --data '{"tx":"TX-9001"}' \
    "http://127.0.0.1:$P1/queues/payments/enqueue?tenant=prod&priority=9&retries=1" >/dev/null
curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" \
    "http://127.0.0.1:$P1/queues/payments/lease?tenant=prod&worker=w1&ttl_ms=30000" >/dev/null
curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" \
    "http://127.0.0.1:$P1/queues/payments/nack/job_1?tenant=prod&reason=card_declined" >/dev/null

LAG_JSON="$(curl -fsS -H "Authorization: Bearer $AUTH_TOKEN" \
    "http://127.0.0.1:$P1/streams/dlq_alerts/lag?tenant=prod&group=pager")"
echo "node-1 dlq_alerts lag: $LAG_JSON"
echo "$LAG_JSON" | grep -q '"lag":1'

echo "=== [4/6] Incremental WAL replication (node-1 -> node-2) & tamper rejection (409) ==="
curl -fsS -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P1/replicate?since=0" -o "$WORK_DIR/wal.chunk"
BAD_CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $AUTH_TOKEN" \
    --data "CORRUPT_FRAME_DATA" \
    "http://127.0.0.1:$P2/replicate")"
echo "Tampered replication HTTP status: $BAD_CODE"
[[ "$BAD_CODE" == "409" ]]

REP_OK="$(curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" --data-binary @"$WORK_DIR/wal.chunk" "http://127.0.0.1:$P2/replicate")"
echo "node-2 apply replication: $REP_OK"
echo "$REP_OK" | grep -q '"ok":true'

echo "=== [5/6] Verifying identical BLAKE2b-256 Merkle roots across BOTH live nodes ==="
R1="$(curl -fsS -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P1/stats" | sed -n 's/.*"merkle_root":"\([^"]*\)".*/\1/p')"
R2="$(curl -fsS -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P2/stats" | sed -n 's/.*"merkle_root":"\([^"]*\)".*/\1/p')"
echo "node-1 root: $R1"
echo "node-2 root: $R2"
[[ -n "$R1" && "$R1" == "$R2" ]]

echo "=== [6/6] Split-brain step-down & failover vote transition to term 2 ==="
SD="$(curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P1/cluster/stepdown?term=2&leader=node-2")"
echo "node-1 stepdown: $SD"
echo "$SD" | grep -q '"role":"follower"'

E2="$(curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P2/cluster/election")"
echo "node-2 election: $E2"
V2="$(curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P1/cluster/election?candidate=node-2&term=2&last_seq=5")"
echo "node-1 vote reply for node-2 (term 2): $V2"
echo "$V2" | grep -q '"granted":true'
P2_LEAD="$(curl -fsS -X POST -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P2/cluster/vote?voter=node-1&term=2&granted=true")"
echo "node-2 promoted: $P2_LEAD"
echo "$P2_LEAD" | grep -q '"role":"leader"'
EXP2="$(curl -fsS -H "Authorization: Bearer $AUTH_TOKEN" "http://127.0.0.1:$P2/export?tenant=prod")"
echo "$EXP2" | grep -q '"stream":"dlq_alerts"'

echo "=== E2E PASS: Live 2-Node Conduit v0.9.0 Replication, DLQ Alerts & Failover Verified! ==="
