mod cluster

import merkle

// Conduit Phase 3: Raft-Lite Multi-Node Consensus, Quorum Commit & Fencing Tokens.
//
// Pure deterministic state machine (`uses []`):
//   - Election safety: at most 1 vote per term + log up-to-date check
//   - Majority quorum promotion: (N / 2) + 1 votes -> leader + monotonic fencing token
//   - Split-brain prevention: stale leaders immediately step down on higher term
//   - Quorum commit advancement: commit_seq advances only when >= quorum nodes persisted seq

pub struct ClusterNode {
    node_id: str,
    role: str,
    term: i64,
    voted_for: str,
    leader_id: str,
    peers_nl: str,
    votes_nl: str,
    match_seq: map[str, i64],
    commit_seq: i64,
    fencing_token: i64,
}

pub struct VoteReply {
    node: ClusterNode,
    granted: bool,
    term: i64,
    reason: str,
}

pub struct HeartbeatReply {
    node: ClusterNode,
    accepted: bool,
    term: i64,
    stepped_down: bool,
}

pub fn cluster_parse_peers_csv(peers_csv: str, self_id: str) -> str {
    let mut out: str = ""
    let total: i64 = str_len(peers_csv)
    let mut pos: i64 = 0
    while pos < total {
        let comma: i64 = find_char(peers_csv, ",", pos)
        let mut end: i64 = total
        if comma >= 0 { end = comma }
        let p: str = str_trim(str_slice(peers_csv, pos, end))
        if str_len(p) > 0 && !str_eq(p, self_id) {
            out = nl_add_unique(out, p)
        }
        if comma < 0 { return out }
        pos = comma + 1
    }
    return out
}

pub fn cluster_mint_fencing_token(prev_tok: i64, term: i64, commit_seq: i64) -> i64 {
    let cand: i64 = term * 1000000 + commit_seq + 1
    if cand > prev_tok {
        return cand
    }
    return prev_tok + 1
}

pub fn cluster_init(node_id: str, peers_csv: str) -> ClusterNode {
    let mut nid: str = str_trim(node_id)
    if str_len(nid) == 0 {
        nid = "node-1"
    }
    let peers: str = cluster_parse_peers_csv(peers_csv, nid)
    let empty_m: map[str, i64] = map[str, i64]()
    if nl_count(peers) == 0 {
        // Standalone single-node cluster starts immediately as leader in term 1
        return ClusterNode {
            node_id: nid,
            role: "leader",
            term: 1,
            voted_for: nid,
            leader_id: nid,
            peers_nl: "",
            votes_nl: nid,
            match_seq: empty_m,
            commit_seq: 0,
            fencing_token: 1000001,
        }
    }
    return ClusterNode {
        node_id: nid,
        role: "follower",
        term: 0,
        voted_for: "",
        leader_id: "",
        peers_nl: peers,
        votes_nl: "",
        match_seq: empty_m,
        commit_seq: 0,
        fencing_token: 0,
    }
}

pub fn cluster_size(c: ClusterNode) -> i64 {
    return 1 + nl_count(c.peers_nl)
}

pub fn cluster_quorum_size(c: ClusterNode) -> i64 {
    return (cluster_size(c) / 2) + 1
}

pub fn cluster_can_accept_write(c: ClusterNode) -> bool {
    return str_eq(c.role, "leader")
}

pub fn cluster_start_election(c_in: ClusterNode) -> ClusterNode {
    let mut c: ClusterNode = c_in
    c.term = c.term + 1
    c.role = "candidate"
    c.voted_for = c.node_id
    c.leader_id = ""
    c.votes_nl = c.node_id
    if nl_count(c.votes_nl) >= cluster_quorum_size(c) {
        c.role = "leader"
        c.leader_id = c.node_id
        c.fencing_token = cluster_mint_fencing_token(c.fencing_token, c.term, c.commit_seq)
    }
    return c
}

pub fn cluster_handle_vote_request(
    c_in: ClusterNode,
    candidate_id: str,
    req_term: i64,
    cand_last_seq: i64,
    local_seq: i64
) -> VoteReply {
    let mut c: ClusterNode = c_in
    if req_term < c.term {
        return VoteReply { node: c, granted: false, term: c.term, reason: "stale term" }
    }
    if req_term > c.term {
        c.term = req_term
        c.role = "follower"
        c.voted_for = ""
        c.leader_id = ""
        c.votes_nl = ""
    }
    if cand_last_seq < local_seq {
        return VoteReply { node: c, granted: false, term: c.term, reason: "candidate log behind local WAL" }
    }
    if str_len(c.voted_for) == 0 || str_eq(c.voted_for, candidate_id) {
        c.voted_for = candidate_id
        return VoteReply { node: c, granted: true, term: c.term, reason: "granted" }
    }
    return VoteReply { node: c, granted: false, term: c.term, reason: "already voted in term" }
}

pub fn cluster_receive_vote(
    c_in: ClusterNode,
    voter_id: str,
    vote_term: i64,
    granted: bool,
    local_seq: i64
) -> ClusterNode {
    let mut c: ClusterNode = c_in
    if vote_term > c.term {
        c.term = vote_term
        c.role = "follower"
        c.voted_for = ""
        c.leader_id = ""
        c.votes_nl = ""
        return c
    }
    if !str_eq(c.role, "candidate") || vote_term != c.term || !granted {
        return c
    }
    c.votes_nl = nl_add_unique(c.votes_nl, voter_id)
    if nl_count(c.votes_nl) >= cluster_quorum_size(c) {
        c.role = "leader"
        c.leader_id = c.node_id
        c.fencing_token = cluster_mint_fencing_token(c.fencing_token, c.term, local_seq)
    }
    return c
}

pub fn cluster_handle_heartbeat(
    c_in: ClusterNode,
    leader_id: str,
    leader_term: i64,
    leader_commit: i64
) -> HeartbeatReply {
    let mut c: ClusterNode = c_in
    if leader_term < c.term {
        return HeartbeatReply { node: c, accepted: false, term: c.term, stepped_down: false }
    }
    let was_leader: bool = str_eq(c.role, "leader") && !str_eq(leader_id, c.node_id)
    if leader_term > c.term {
        c.term = leader_term
        c.voted_for = ""
        c.votes_nl = ""
    }
    c.role = "follower"
    c.leader_id = leader_id
    if leader_commit > c.commit_seq {
        c.commit_seq = leader_commit
    }
    return HeartbeatReply { node: c, accepted: true, term: c.term, stepped_down: was_leader }
}

pub fn cluster_stepdown(c_in: ClusterNode, new_term: i64, new_leader: str) -> ClusterNode {
    let mut c: ClusterNode = c_in
    if new_term > c.term {
        c.term = new_term
    } else {
        c.term = c.term + 1
    }
    c.role = "follower"
    c.voted_for = ""
    c.votes_nl = ""
    c.leader_id = new_leader
    return c
}

pub fn cluster_count_replicated(c: ClusterNode, target_seq: i64, local_seq: i64) -> i64 {
    let mut count: i64 = 0
    if local_seq >= target_seq {
        count = count + 1
    }
    let n: i64 = nl_count(c.peers_nl)
    let mut i: i64 = 0
    while i < n {
        let peer: str = nl_at(c.peers_nl, i)
        let pseq: i64 = c.match_seq.get(peer).unwrap_or(0)
        if pseq >= target_seq {
            count = count + 1
        }
        i = i + 1
    }
    return count
}

pub fn cluster_ack_replica(
    c_in: ClusterNode,
    peer_id: str,
    peer_seq: i64,
    local_seq: i64
) -> ClusterNode {
    let mut c: ClusterNode = c_in
    if !str_eq(c.role, "leader") {
        return c
    }
    let prev: i64 = c.match_seq.get(peer_id).unwrap_or(0)
    if peer_seq > prev {
        let mut m: map[str, i64] = c.match_seq
        m.set(peer_id, peer_seq)
        c.match_seq = m
    }
    let q: i64 = cluster_quorum_size(c)
    // Check candidate sequences (peer_seq and local_seq) for quorum commit advancement
    let mut best: i64 = c.commit_seq
    if peer_seq > best && peer_seq <= local_seq && cluster_count_replicated(c, peer_seq, local_seq) >= q {
        best = peer_seq
    }
    let n: i64 = nl_count(c.peers_nl)
    let mut i: i64 = 0
    while i < n {
        let p: str = nl_at(c.peers_nl, i)
        let ps: i64 = c.match_seq.get(p).unwrap_or(0)
        if ps > best && ps <= local_seq && cluster_count_replicated(c, ps, local_seq) >= q {
            best = ps
        }
        i = i + 1
    }
    if best > c.commit_seq {
        c.commit_seq = best
    }
    return c
}

pub fn cluster_status_json(c: ClusterNode) -> str {
    let mut j: str = "{\"ok\":true,\"node_id\":"
    j = str_concat(j, json_quote(c.node_id))
    j = str_concat(j, ",\"role\":")
    j = str_concat(j, json_quote(c.role))
    j = str_concat(j, ",\"term\":")
    j = str_concat(j, i64_to_str(c.term))
    j = str_concat(j, ",\"leader_id\":")
    j = str_concat(j, json_quote(c.leader_id))
    j = str_concat(j, ",\"commit_seq\":")
    j = str_concat(j, i64_to_str(c.commit_seq))
    j = str_concat(j, ",\"fencing_token\":")
    j = str_concat(j, i64_to_str(c.fencing_token))
    j = str_concat(j, ",\"cluster_size\":")
    j = str_concat(j, i64_to_str(cluster_size(c)))
    j = str_concat(j, ",\"quorum\":")
    j = str_concat(j, i64_to_str(cluster_quorum_size(c)))
    j = str_concat(j, "}")
    return j
}
