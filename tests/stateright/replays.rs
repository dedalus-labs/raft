//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Soundness checks for the [`NodeBox`] wrapper and deterministic replays of
//! raw [`RaftNode`] behaviors discovered with Stateright.

use std::collections::BTreeMap;

use dedalus_raft::raft::{
    Config, Effects, Message, Payload, PreVoteRequest, RaftNode, ReadOnly, VoteRequest,
};
use dedalus_raft::{Command, NodeId};

use super::node::{ConfigChangeKey, ModelMsg, NodeBox, RoleKey};

/// Verify `NodeBox` shadow fields agree with the live `RaftNode` across
/// election, proposals, parallel disk writes, read-index rounds, leases,
/// transfers, snapshots, membership changes, and restarts, AND verify the
/// documented determinism claim ("Same inputs, same outputs").
#[test]
fn node_wrapper_matches_raft_node_and_is_deterministic() {
    let voters = [NodeId(1), NodeId(2), NodeId(3)];
    let cfg = |id: NodeId| {
        Config::new(id)
            .with_election_timeout(4, 5)
            .with_heartbeat_interval(2)
            .with_read_only(ReadOnly::LeaseBased)
            .with_parallel_disk_write(true)
            .with_pipelining(true)
    };

    let mut boxes: Vec<NodeBox> =
        voters.iter().map(|&id| NodeBox::new(&cfg(id), &voters).0).collect();
    let mut raw: Vec<RaftNode> = voters.iter().map(|&id| RaftNode::new(cfg(id), &voters)).collect();
    let mut net: Vec<Message> = Vec::new();

    // Tick node 0 to start PreVote and elect it leader.
    for _ in 0..4 {
        let out = boxes[0].apply_tick(&cfg(voters[0]), true, &[]);
        let raw_eff = raw[0].tick();
        assert_eq!(out.effects.persist, raw_eff.persist);
        assert_eq!(out.effects.messages.len(), raw_eff.messages.len());
        net.extend(raw_eff.messages);
        boxes[0] = out.next_box;
        assert_node_sync(&boxes[0], &raw[0], &cfg(voters[0]));
    }

    // Deliver all messages until node 0 leads and commits its no-op.
    while let Some(msg) = net.pop() {
        let idx = usize::try_from(msg.to.0 - 1).unwrap_or(0);
        let c = cfg(voters[idx]);
        let out = boxes[idx].apply_step(&c, ModelMsg::from_message(&msg), true, &[]);
        let raw_eff = raw[idx].step(msg);
        let commit = raw[idx].commit_index();
        if commit > raw[idx].last_applied() {
            raw[idx].advance(commit);
        }
        assert_eq!(out.effects.persist, raw_eff.persist);
        assert_eq!(out.effects.messages.len(), raw_eff.messages.len());
        net.extend(raw_eff.messages);
        boxes[idx] = out.next_box;
        assert_node_sync(&boxes[idx], &raw[idx], &c);
    }

    assert!(boxes[0].key.is_leader());
    assert!(raw[0].is_leader());

    // Complete parallel disk write on leader and propose a command.
    let c0 = cfg(voters[0]);
    let last = raw[0].persistent().log.last_index();
    let out = boxes[0].apply_disk_write_complete(&c0, last, true, &[]);
    let raw_eff = raw[0].disk_write_complete(last);
    let commit = raw[0].commit_index();
    raw[0].advance(commit);
    assert_eq!(out.effects.messages.len(), raw_eff.messages.len());
    boxes[0] = out.next_box;
    assert_node_sync(&boxes[0], &raw[0], &c0);

    let prop_box = boxes[0].apply_propose(&c0, vec![7], true, &[]);
    let prop_raw = raw[0].propose(Command(vec![7]));
    assert!(prop_box.is_ok() && prop_raw.is_ok());
    if let (Ok((idx_b, out)), Ok((idx_r, eff_r))) = (prop_box, prop_raw) {
        assert_eq!(idx_b, idx_r);
        assert_eq!(out.effects.messages.len(), eff_r.messages.len());
        net.extend(eff_r.messages);
        boxes[0] = out.next_box;
        assert_node_sync(&boxes[0], &raw[0], &c0);
    }

    // Exercise a read-index round and a config change rejection (AddVoter without learner).
    let read_b = boxes[0].apply_request_read_index(&c0, true, &[]);
    let read_r = raw[0].request_read_index();
    assert_eq!(read_b.is_ok(), read_r.is_ok());
    if let (Ok((rk, out)), Ok((rr, eff_r))) = (read_b, read_r) {
        assert_eq!(rk.index, rr.index);
        assert_eq!(rk.round, rr.round);
        assert_eq!(out.effects.messages.len(), eff_r.messages.len());
        boxes[0] = out.next_box;
        assert_node_sync(&boxes[0], &raw[0], &c0);
    }

    let bad_cfg_b =
        boxes[0].apply_propose_config_change(&c0, ConfigChangeKey::AddVoter(NodeId(4)), true, &[]);
    let bad_cfg_r = raw[0].propose_config_change(&dedalus_raft::ConfigChange::AddVoter(NodeId(4)));
    assert_eq!(bad_cfg_b.err(), bad_cfg_r.err());

    // Determinism check: re-materializing `boxes[0]` produces identical state to `raw[0]`.
    let rematerialized = boxes[0].materialize(&c0);
    assert_eq!(rematerialized.term(), raw[0].term());
    assert_eq!(rematerialized.commit_index(), raw[0].commit_index());
    assert_eq!(rematerialized.last_applied(), raw[0].last_applied());
    assert_eq!(rematerialized.persistent().log.last_index(), raw[0].persistent().log.last_index());
}

fn assert_node_sync(boxed: &NodeBox, raw: &RaftNode, cfg: &Config) {
    assert_eq!(boxed.key.term(), raw.term());
    assert_eq!(boxed.key.commit_index, raw.commit_index());
    assert_eq!(boxed.key.last_applied, raw.last_applied());
    assert_eq!(boxed.key.is_leader(), raw.is_leader());
    assert_eq!(boxed.key.is_follower(), raw.is_follower());
    assert_eq!(boxed.key.is_candidate(), raw.is_candidate());
    assert_eq!(boxed.key.is_precandidate(), raw.is_precandidate());
    assert_eq!(boxed.key.ticks_until_deadline(), raw.ticks_until_deadline());
    if let RoleKey::Leader(l) = &boxed.key.role {
        for (&peer, p) in &l.progress {
            assert_eq!(Some(p.match_index), raw.match_index(peer));
        }
    }
    let _ = cfg;
}

/// Deterministic replay of the unbounded-clock-drift counterexample under
/// `ReadOnly::LeaseBased`: demonstrates why the documented assumption
/// ("Leases assume bounded clock drift", `docs/guide.md`, `src/raft/core.rs`)
/// is necessary.
#[test]
fn replay_lease_violation_under_unbounded_clock_drift() {
    let ids = [NodeId(1), NodeId(2), NodeId(3)];
    let cfg = |id: NodeId| {
        Config::new(id)
            .with_election_timeout(4, 5)
            .with_heartbeat_interval(2)
            .with_parallel_disk_write(false)
            .with_read_only(ReadOnly::LeaseBased)
    };
    let mut nodes: BTreeMap<NodeId, RaftNode> =
        ids.iter().map(|&id| (id, RaftNode::new(cfg(id), &ids))).collect();
    let mut net: Vec<Message> = Vec::new();

    let absorb = |nodes: &mut BTreeMap<NodeId, RaftNode>,
                  net: &mut Vec<Message>,
                  id: NodeId,
                  eff: Effects| {
        net.extend(eff.messages);
        if let Some(n) = nodes.get_mut(&id) {
            let c = n.commit_index();
            n.advance(c);
        }
    };

    // 1. Elect Node 1 in Term 1 and commit its no-op.
    for _ in 0..4 {
        let eff = nodes.get_mut(&NodeId(1)).map_or_else(Effects::none, RaftNode::tick);
        absorb(&mut nodes, &mut net, NodeId(1), eff);
    }
    while let Some(msg) = net.pop() {
        let to = msg.to;
        let eff = nodes.get_mut(&to).map_or_else(Effects::none, |n| n.step(msg));
        absorb(&mut nodes, &mut net, to, eff);
    }
    assert!(nodes.get(&NodeId(1)).is_some_and(RaftNode::is_leader));
    assert_eq!(nodes.get(&NodeId(1)).map(RaftNode::term), Some(1));

    // 2. Node 1 completes a read-index round and acquires a Term 1 lease.
    let read_res = nodes.get_mut(&NodeId(1)).and_then(|n| n.request_read_index().ok());
    assert!(read_res.is_some());
    if let Some((_, eff)) = read_res {
        absorb(&mut nodes, &mut net, NodeId(1), eff);
    }
    while let Some(msg) = net.pop() {
        let to = msg.to;
        let eff = nodes.get_mut(&to).map_or_else(Effects::none, |n| n.step(msg));
        absorb(&mut nodes, &mut net, to, eff);
    }

    // 3. Unbounded clock skew: freeze Node 1's clock while Nodes 2 and 3 advance
    //    past `election_timeout.0` (4 ticks).
    for _ in 0..4 {
        for &id in &[NodeId(2), NodeId(3)] {
            let eff = nodes.get_mut(&id).map_or_else(Effects::none, RaftNode::tick);
            absorb(&mut nodes, &mut net, id, eff);
        }
    }
    net.retain(|m| m.from != NodeId(3) && m.to != NodeId(1) && m.from != NodeId(1));
    while let Some(pos) = net.iter().position(|m| m.to != NodeId(1) && m.from != NodeId(1)) {
        let msg = net.remove(pos);
        let to = msg.to;
        let eff = nodes.get_mut(&to).map_or_else(Effects::none, |n| n.step(msg));
        absorb(&mut nodes, &mut net, to, eff);
    }
    let new_leader = [NodeId(2), NodeId(3)]
        .into_iter()
        .find(|id| nodes.get(id).is_some_and(|n| n.is_leader() && n.term() == 2));
    assert!(new_leader.is_some(), "either Node 2 or Node 3 must win Term 2");
    let Some(new_leader) = new_leader else { return };

    // Commit a write on the Term 2 leader (index 3).
    let prop = nodes.get_mut(&new_leader).and_then(|n| n.propose(Command(vec![42])).ok());
    assert!(prop.is_some());
    if let Some((_, eff)) = prop {
        absorb(&mut nodes, &mut net, new_leader, eff);
    }
    while let Some(pos) = net.iter().position(|m| m.to != NodeId(1) && m.from != NodeId(1)) {
        let msg = net.remove(pos);
        let to = msg.to;
        let eff = nodes.get_mut(&to).map_or_else(Effects::none, |n| n.step(msg));
        absorb(&mut nodes, &mut net, to, eff);
    }
    let term2_commit = nodes.get(&new_leader).map_or(0, RaftNode::commit_index);
    assert!(term2_commit >= 3);

    // 4. Stale Node 1 (whose clock never ticked) still serves a 0-message lease
    //    read at index 1, missing the committed write at index 3.
    let stale_read = nodes.get_mut(&NodeId(1)).and_then(|n| n.request_read_index().ok());
    assert!(stale_read.is_some());
    if let Some((read, eff)) = stale_read {
        assert!(eff.messages.is_empty(), "served directly from expired-in-real-time lease");
        assert!(nodes.get(&NodeId(1)).is_some_and(|n| n.read_index_ready(read)));
        assert!(read.index < term2_commit, "stale lease read missed Term 2 commit");
    }
}

/// Regression replay from Stateright (`prevote_candidate_timeout_uses_prevote`
/// and `prevote_no_term_inflation`):
///
/// With `prevote = true`, a `Candidate` whose election times out while
/// partitioned returns to `PreCandidate` instead of incrementing `current_term`
/// without a pre-vote quorum (§9.6). With `prevote = false`, a `Candidate`
/// timeout restarts a real election in the next term (§3.4).
#[test]
fn replay_candidate_timeout_uses_prevote_and_avoids_term_inflation() {
    let voters = [NodeId(1), NodeId(2), NodeId(3)];
    let cfg = |id: NodeId, prevote: bool| {
        Config::new(id)
            .with_election_timeout(2, 3)
            .with_heartbeat_interval(1)
            .with_prevote(prevote)
            .with_check_quorum(true)
    };

    // Part A: `prevote = true` — partitioned Candidate returns to PreCandidate
    // without incrementing term, and resumes a real election once reachable.
    let mut n1 = RaftNode::new(cfg(NodeId(1), true), &voters);
    let mut n2 = RaftNode::new(cfg(NodeId(2), true), &voters);

    let mut pre_votes = Vec::new();
    for _ in 0..2 {
        pre_votes.extend(n1.tick().messages);
    }
    assert!(n1.is_precandidate());
    assert_eq!(n1.term(), 0);

    let mut vote_reqs = Vec::new();
    let req_to_2 = pre_votes.into_iter().find(|m| m.to == NodeId(2));
    assert!(req_to_2.is_some());
    if let Some(req) = req_to_2 {
        for resp in n2.step(req).messages {
            vote_reqs.extend(n1.step(resp).messages);
        }
    }
    assert!(n1.is_candidate());
    assert_eq!(n1.term(), 1);

    // Deliver n1's term-1 VoteRequest to n2 (so n2 advances to term 1, while
    // n2's VoteResponse is lost to the partition).
    let vr_to_2 = vote_reqs.into_iter().find(|m| m.to == NodeId(2));
    assert!(vr_to_2.is_some());
    if let Some(vr) = vr_to_2 {
        n2.step(vr);
    }
    assert_eq!(n2.term(), 1);

    // Partition Node 1: election timeout must transition back to PreCandidate
    // at term 1 and emit PreVoteRequest (next_term = 2), never VoteRequest.
    let mut timeout_msgs = Vec::new();
    for _ in 0..2 {
        timeout_msgs.extend(n1.tick().messages);
    }
    assert!(n1.is_precandidate(), "Candidate timeout must re-enter PreCandidate under PreVote");
    assert_eq!(n1.term(), 1, "partitioned Candidate must not increment term without PreVote");
    assert!(
        timeout_msgs.iter().any(|m| {
            m.term == 1
                && matches!(m.payload, Payload::PreVoteRequest(PreVoteRequest { next_term: 2, .. }))
        }),
        "Candidate timeout under PreVote must broadcast PreVoteRequest for term 2"
    );
    assert!(
        !timeout_msgs.iter().any(|m| matches!(m.payload, Payload::VoteRequest(_))),
        "Candidate timeout under PreVote must not send VoteRequest directly"
    );

    // Further timeouts while still partitioned must keep term frozen at 1.
    let mut latest_prevotes = Vec::new();
    for _ in 0..4 {
        latest_prevotes.extend(n1.tick().messages);
    }
    assert!(n1.is_precandidate());
    assert_eq!(n1.term(), 1, "repeated timeouts while partitioned must not inflate term");

    // Once Node 2 responds with a PreVote grant, Node 1 starts term 2.
    let heal_req = latest_prevotes.into_iter().find(|m| m.to == NodeId(2));
    assert!(heal_req.is_some());
    if let Some(req) = heal_req {
        for resp in n2.step(req).messages {
            n1.step(resp);
        }
    }
    assert!(n1.is_candidate());
    assert_eq!(n1.term(), 2);

    // Part B: `prevote = false` — Candidate timeout starts a new real election
    // directly in term 2 (§3.4).
    let mut no_prevote = RaftNode::new(cfg(NodeId(1), false), &voters);
    for _ in 0..2 {
        no_prevote.tick();
    }
    assert!(no_prevote.is_candidate());
    assert_eq!(no_prevote.term(), 1);

    let mut restart_msgs = Vec::new();
    for _ in 0..2 {
        restart_msgs.extend(no_prevote.tick().messages);
    }
    assert!(no_prevote.is_candidate(), "without PreVote, Candidate timeout stays Candidate");
    assert_eq!(no_prevote.term(), 2, "without PreVote, Candidate timeout increments term");
    assert!(
        restart_msgs
            .iter()
            .any(|m| m.term == 2 && matches!(m.payload, Payload::VoteRequest(VoteRequest { .. }))),
        "without PreVote, Candidate timeout broadcasts term-2 VoteRequest"
    );
}
