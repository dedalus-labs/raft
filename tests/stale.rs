//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//
//! Figure 3.1, receivers step 1: every role refuses an append from an earlier
//! term with its own term and log length, so the stale leader steps down.
#![allow(clippy::expect_used)]

use dedalus_raft::NodeId;
use dedalus_raft::raft::{
    AppendRequest, AppendResponse, Config, Message, Payload, RaftNode, VoteResponse,
};

const VOTERS: &[NodeId] = &[NodeId(0), NodeId(1), NodeId(2)];

fn node() -> RaftNode {
    RaftNode::new(Config::new(NodeId(0)).with_prevote(false), VOTERS)
}

fn candidate() -> RaftNode {
    let mut node = node();
    while !node.is_candidate() {
        node.tick();
    }
    node
}

/// Refuse an append from node 2 one term behind, and return the refusal.
fn refusal(node: &mut RaftNode) -> AppendResponse {
    let term = node.term();
    let effects = node.step(Message {
        from: NodeId(2),
        to: NodeId(0),
        term: term - 1,
        payload: Payload::AppendRequest(AppendRequest {
            prev_log_index: 0,
            prev_log_term: 0,
            entries: Vec::new(),
            leader_commit: 0,
        }),
    });
    effects
        .messages
        .iter()
        .find_map(|message| match message.payload {
            Payload::AppendResponse(resp) if message.to == NodeId(2) && message.term == term => {
                Some(resp)
            }
            _ => None,
        })
        .expect("a refusal in the current term")
}

fn assert_refused(resp: AppendResponse, last_log_index: u64) {
    assert!(!resp.success);
    assert_eq!(resp.last_log_index, last_log_index);
    assert!(resp.durable);
}

#[test]
fn follower_refuses_an_earlier_term() {
    let mut node = candidate();
    // A vote request from node 1 in a later term makes this node its follower.
    let term = node.term() + 1;
    node.step(Message {
        from: NodeId(1),
        to: NodeId(0),
        term,
        payload: Payload::VoteResponse(VoteResponse { granted: false }),
    });
    assert!(node.is_follower());
    assert_refused(refusal(&mut node), 0);
}

#[test]
fn candidate_refuses_an_earlier_term() {
    let mut node = candidate();
    assert_refused(refusal(&mut node), 0);
}

#[test]
fn leader_refuses_an_earlier_term() {
    let mut node = candidate();
    let term = node.term();
    node.step(Message {
        from: NodeId(1),
        to: NodeId(0),
        term,
        payload: Payload::VoteResponse(VoteResponse { granted: true }),
    });
    assert!(node.is_leader());
    let last = node.persistent().log.last_index();
    assert_refused(refusal(&mut node), last);
}
