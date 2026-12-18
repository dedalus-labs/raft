//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//
//! A configuration can fix the commit rule (`ConfigChange::SetCommitRule`).
//! Like membership, the rule takes effect when its entry is appended (§4.1),
//! so the group switches at one point in its log, and each entry commits
//! under the rule in effect where it sits.
#![allow(clippy::expect_used, clippy::cast_possible_truncation)]

use dedalus_raft::raft::{
    AppendRequest, AppendResponse, CommitRule, Config, ConfigChange, ConfigChangeError,
    Configuration, Effects, Entry, EntryPayload, InstallSnapshotRequest, Message, Payload,
    VoteResponse,
};
use dedalus_raft::{Command, LogIndex, NodeId, RaftNode};

const VOTERS: &[NodeId] = &[NodeId(0), NodeId(1), NodeId(2)];

fn config(id: NodeId, rule: CommitRule) -> Config {
    Config::new(id).with_prevote(false).with_pipelining(false).with_commit_rule(rule)
}

/// Node 0 leads term 1 under `rule`, its no-op durable on itself and node 1.
fn ready(rule: CommitRule) -> RaftNode {
    let mut node = RaftNode::new(config(NodeId(0), rule), VOTERS);
    while !node.is_candidate() {
        node.tick();
    }
    let term = node.term();
    node.step(Message {
        from: NodeId(1),
        to: NodeId(0),
        term,
        payload: Payload::VoteResponse(VoteResponse { granted: true }),
    });
    assert!(node.is_leader());
    node.disk_write_complete(1);
    ack(&mut node, 1, 1, true);
    assert_eq!(node.commit_index(), 1);
    node
}

fn ack(node: &mut RaftNode, from: u64, last_log_index: LogIndex, durable: bool) -> Effects {
    let term = node.term();
    node.step(Message {
        from: NodeId(from),
        to: node.id(),
        term,
        payload: Payload::AppendResponse(AppendResponse { success: true, last_log_index, durable }),
    })
}

fn propose(node: &mut RaftNode, byte: u8) -> LogIndex {
    node.propose(Command(vec![byte])).expect("the leader proposes").0
}

fn switch(node: &mut RaftNode, rule: CommitRule) -> LogIndex {
    node.propose_config_change(&ConfigChange::SetCommitRule(rule)).expect("the rule changes").0
}

#[test]
fn leader_switches_to_received_at_the_entry_and_not_before() {
    let mut node = ready(CommitRule::Durable);
    let before = propose(&mut node, 1);
    let change = switch(&mut node, CommitRule::Received);
    assert_eq!(node.commit_rule(), CommitRule::Received, "the rule takes effect on append");
    assert_eq!(node.commit_rule_at(before), CommitRule::Durable, "earlier entries keep theirs");
    assert_eq!(node.commit_rule_at(change), CommitRule::Received);
    let after = propose(&mut node, 2);
    node.disk_write_complete(after);

    ack(&mut node, 1, after, false);
    ack(&mut node, 2, after, false);
    assert_eq!(
        node.commit_index(),
        1,
        "an entry proposed under the durable rule committed on receipt"
    );

    ack(&mut node, 1, before, true);
    assert_eq!(node.commit_index(), before);
    assert_eq!(node.durable_commit_index(), before);

    // The change itself must be durable; once it is, receipt commits what follows.
    ack(&mut node, 1, change, true);
    assert_eq!(node.commit_index(), after);
    assert_eq!(node.durable_commit_index(), change);
    let next = propose(&mut node, 3);
    node.disk_write_complete(next);
    ack(&mut node, 2, next, false);
    assert_eq!(node.commit_index(), next);
}

#[test]
fn leader_switches_to_durable_at_the_entry_and_not_before() {
    let mut node = ready(CommitRule::Received);
    let before = propose(&mut node, 1);
    let change = switch(&mut node, CommitRule::Durable);
    assert_eq!(node.commit_rule(), CommitRule::Durable);
    assert_eq!(node.commit_rule_at(before), CommitRule::Received);
    let after = propose(&mut node, 2);
    node.disk_write_complete(after);

    ack(&mut node, 1, after, false);
    assert_eq!(node.commit_index(), before, "an entry proposed under the received rule keeps it");
    assert_eq!(node.durable_commit_index(), 1);

    ack(&mut node, 2, after, false);
    assert_eq!(node.commit_index(), before, "receipt committed past the switch");

    ack(&mut node, 1, change, true);
    assert_eq!(node.commit_index(), change);
    assert_eq!(node.durable_commit_index(), change, "under the durable rule committed is durable");

    ack(&mut node, 2, after, false);
    assert_eq!(node.commit_index(), change, "receipt counted under the durable rule");
    ack(&mut node, 2, after, true);
    assert_eq!(node.commit_index(), after);
}

#[test]
fn rule_in_effect_cannot_be_set_again() {
    let mut node = ready(CommitRule::Durable);
    let unchanged = node.propose_config_change(&ConfigChange::SetCommitRule(CommitRule::Durable));
    assert_eq!(unchanged.err(), Some(ConfigChangeError::NoChange), "the default rule is in effect");

    let change = switch(&mut node, CommitRule::Received);
    let pending = node.propose_config_change(&ConfigChange::SetCommitRule(CommitRule::Durable));
    assert_eq!(pending.err(), Some(ConfigChangeError::ChangeInProgress));

    node.disk_write_complete(change);
    ack(&mut node, 1, change, true);
    assert_eq!(node.commit_index(), change);
    let unchanged = node.propose_config_change(&ConfigChange::SetCommitRule(CommitRule::Received));
    assert_eq!(unchanged.err(), Some(ConfigChangeError::NoChange));
}

#[test]
fn membership_changes_keep_the_rule() {
    let mut node = ready(CommitRule::Durable);
    let change = switch(&mut node, CommitRule::Received);
    node.disk_write_complete(change);
    ack(&mut node, 1, change, true);

    let (learner, _) =
        node.propose_config_change(&ConfigChange::AddLearner(NodeId(3))).expect("a learner joins");
    assert_eq!(node.commit_rule(), CommitRule::Received);
    assert_eq!(node.configuration().commit_rule(), Some(CommitRule::Received));
    assert!(node.configuration().is_learner(NodeId(3)));
    assert!(learner > change);
}

#[test]
fn snapshot_carries_the_rule() {
    let mut node = ready(CommitRule::Durable);
    let change = switch(&mut node, CommitRule::Received);
    let meta = node.snapshot_meta_at(change);
    assert_eq!(meta.configuration.commit_rule(), Some(CommitRule::Received));
    assert_eq!(node.snapshot_meta_at(1).configuration.commit_rule(), None);

    let mut follower = RaftNode::new(config(NodeId(1), CommitRule::Durable), VOTERS);
    follower.step(Message {
        from: NodeId(0),
        to: NodeId(1),
        term: node.term(),
        payload: Payload::InstallSnapshotRequest(InstallSnapshotRequest { meta }),
    });
    assert_eq!(follower.commit_rule(), CommitRule::Received);
}

fn append(term: u64, prev: (LogIndex, u64), entries: Vec<Entry>) -> Message {
    Message {
        from: NodeId(0),
        to: NodeId(1),
        term,
        payload: Payload::AppendRequest(AppendRequest {
            prev_log_index: prev.0,
            prev_log_term: prev.1,
            entries,
            leader_commit: 0,
        }),
    }
}

fn command(term: u64, index: LogIndex) -> Entry {
    Entry { term, index, payload: EntryPayload::Command(Command(vec![index as u8])) }
}

fn rule(term: u64, index: LogIndex, rule: CommitRule) -> Entry {
    let configuration = Configuration::simple(VOTERS.iter().copied()).with_commit_rule(rule);
    Entry { term, index, payload: EntryPayload::Config(configuration) }
}

fn acknowledgment(messages: &[Message]) -> Option<(LogIndex, bool)> {
    messages.iter().find_map(|message| match message.payload {
        Payload::AppendResponse(AppendResponse { success: true, last_log_index, durable }) => {
            Some((last_log_index, durable))
        }
        _ => None,
    })
}

#[test]
fn follower_acknowledges_receipt_once_it_appends_the_switch_and_reverts_on_truncation() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Durable), VOTERS);
    let effects =
        node.step(append(1, (0, 0), vec![command(1, 1), rule(1, 2, CommitRule::Received)]));
    assert_eq!(node.commit_rule(), CommitRule::Received);
    assert_eq!(acknowledgment(&effects.early_messages), Some((2, false)));
    let effects = node.disk_write_complete(2);
    assert_eq!(acknowledgment(&effects.early_messages), Some((2, true)));

    // Term 2's leader never had the switch, and its log replaces it.
    let effects = node.step(append(2, (1, 1), vec![command(2, 2)]));
    assert_eq!(node.commit_rule(), CommitRule::Durable, "the rule left with its entry");
    assert!(effects.early_messages.is_empty());
    assert_eq!(acknowledgment(&effects.messages), Some((2, true)));
}

#[test]
fn follower_acknowledges_only_after_its_write_once_it_appends_a_switch_to_durable() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Received), VOTERS);
    let effects = node.step(append(1, (0, 0), vec![command(1, 1)]));
    assert_eq!(acknowledgment(&effects.early_messages), Some((1, false)));

    let effects = node.step(append(1, (1, 1), vec![rule(1, 2, CommitRule::Durable)]));
    assert!(effects.early_messages.is_empty());
    assert_eq!(acknowledgment(&effects.messages), Some((2, true)), "it covers the earlier receipt");
}

#[test]
fn restart_keeps_the_rule_from_the_log() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Durable), VOTERS);
    node.step(append(1, (0, 0), vec![rule(1, 1, CommitRule::Received)]));
    let disk = node.persistent().clone();
    let node = RaftNode::restore(config(NodeId(1), CommitRule::Durable), disk);
    assert_eq!(node.commit_rule(), CommitRule::Received);
}
