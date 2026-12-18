//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//
//! `CommitRule::Received`: followers acknowledge an append before their disk
//! write and again after it, and a leader commits once its own disk and a
//! quorum's memory hold an entry. Entries that must survive any crash still
//! wait for a quorum's disks.
#![allow(clippy::expect_used, clippy::cast_possible_truncation)]

use std::collections::BTreeMap;

use dedalus_raft::raft::{
    AppendRequest, AppendResponse, CommitRule, Config, ConfigChange, Effects, Entry, EntryPayload,
    Message, Payload, VoteResponse,
};
use dedalus_raft::{Command, LogIndex, NodeId, ProposeError, RaftNode};

const VOTERS: &[NodeId] = &[NodeId(0), NodeId(1), NodeId(2)];

fn config(id: NodeId, rule: CommitRule) -> Config {
    Config::new(id).with_prevote(false).with_pipelining(false).with_commit_rule(rule)
}

/// Node 0 wins term 1 with node 1's vote. Its no-op at index 1 is not yet on its disk.
fn elect(config: Config) -> RaftNode {
    let mut node = RaftNode::new(config, VOTERS);
    while !node.is_candidate() {
        node.tick();
    }
    node.step(Message {
        from: NodeId(1),
        to: NodeId(0),
        term: node.term(),
        payload: Payload::VoteResponse(VoteResponse { granted: true }),
    });
    assert!(node.is_leader());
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

/// A leader under `rule` whose no-op is durable on itself and node 1.
fn ready(rule: CommitRule) -> RaftNode {
    let mut node = elect(config(NodeId(0), rule));
    node.disk_write_complete(1);
    ack(&mut node, 1, 1, true);
    assert_eq!(node.commit_index(), 1);
    assert_eq!(node.durable_commit_index(), 1);
    node
}

fn propose(node: &mut RaftNode, byte: u8) -> LogIndex {
    node.propose(Command(vec![byte])).expect("the leader proposes").0
}

#[test]
fn noop_commits_only_once_a_quorum_holds_it_on_disk() {
    let mut node = elect(config(NodeId(0), CommitRule::Received));
    node.disk_write_complete(1);
    ack(&mut node, 1, 1, false);
    ack(&mut node, 2, 1, false);
    assert_eq!(node.commit_index(), 0, "the no-op commits earlier terms' entries");

    ack(&mut node, 2, 1, true);
    assert_eq!(node.commit_index(), 1);
    assert_eq!(node.durable_commit_index(), 1);
}

#[test]
fn received_quorum_commits_once_the_leader_disk_holds_the_entry() {
    let mut node = ready(CommitRule::Received);
    let index = propose(&mut node, 1);

    // Both followers hold it in memory only: no disk holds it yet.
    ack(&mut node, 1, index, false);
    ack(&mut node, 2, index, false);
    assert_eq!(node.commit_index(), 1, "committed with no durable copy");

    node.disk_write_complete(index);
    assert_eq!(node.commit_index(), index);
    assert_eq!(node.durable_commit_index(), 1, "committed is not yet durable on a quorum");

    ack(&mut node, 2, index, true);
    assert_eq!(node.durable_commit_index(), index);
}

#[test]
fn leader_disk_alone_does_not_commit() {
    let mut node = ready(CommitRule::Received);
    let index = propose(&mut node, 1);
    node.disk_write_complete(index);
    assert_eq!(node.commit_index(), 1);
    ack(&mut node, 1, index, false);
    assert_eq!(node.commit_index(), index);
}

#[test]
fn received_quorum_commits_below_what_the_leader_disk_holds() {
    let mut node = ready(CommitRule::Received);
    let first = propose(&mut node, 1);
    let last = propose(&mut node, 2);
    node.disk_write_complete(last);
    ack(&mut node, 1, first, false);
    assert_eq!(node.commit_index(), first);
}

#[test]
fn rejection_at_the_received_index_keeps_it() {
    let mut node = ready(CommitRule::Received);
    let last = propose(&mut node, 1);
    node.disk_write_complete(last);
    ack(&mut node, 1, last, false);

    // A refusal whose hint equals what node 1 acknowledged says nothing was lost.
    let term = node.term();
    node.step(Message {
        from: NodeId(1),
        to: NodeId(0),
        term,
        payload: Payload::AppendResponse(AppendResponse {
            success: false,
            last_log_index: last,
            durable: true,
        }),
    });
    assert_eq!(node.match_index(NodeId(1)), Some(last));
}

#[test]
fn durable_rule_counts_only_durable_acknowledgments() {
    let mut node = ready(CommitRule::Durable);
    let index = propose(&mut node, 1);
    node.disk_write_complete(index);
    ack(&mut node, 1, index, false);
    ack(&mut node, 2, index, false);
    assert_eq!(node.commit_index(), 1, "a received acknowledgment counted under the durable rule");
    assert_eq!(node.match_index(NodeId(1)), Some(index));

    ack(&mut node, 1, index, true);
    assert_eq!(node.commit_index(), index);
    assert_eq!(node.durable_commit_index(), index);
}

#[test]
fn durable_proposal_and_entries_after_it_wait_for_a_durable_quorum() {
    let mut node = ready(CommitRule::Received);
    let barrier = node.propose_durable(Command(vec![1])).expect("the leader proposes").0;
    let after = propose(&mut node, 2);
    node.disk_write_complete(after);
    ack(&mut node, 1, after, false);
    assert_eq!(node.commit_index(), 1, "a durable proposal committed on receipt");

    ack(&mut node, 1, barrier, true);
    assert_eq!(node.commit_index(), after, "once the barrier is durable, receipt commits the rest");
    assert_eq!(node.durable_commit_index(), barrier);
}

#[test]
fn configuration_entries_wait_for_a_durable_quorum() {
    let mut node = ready(CommitRule::Received);
    let (index, _) =
        node.propose_config_change(&ConfigChange::AddLearner(NodeId(3))).expect("a learner joins");
    node.disk_write_complete(index);
    ack(&mut node, 1, index, false);
    ack(&mut node, 2, index, false);
    assert_eq!(node.commit_index(), 1, "a configuration committed on receipt");

    ack(&mut node, 1, index, true);
    assert_eq!(node.commit_index(), index);
}

#[test]
fn received_acknowledgments_bound_unfinalized_proposals() {
    let mut config = config(NodeId(0), CommitRule::Received);
    config.max_uncommitted_entries = 2;
    let mut node = elect(config);
    node.disk_write_complete(1);
    ack(&mut node, 1, 1, true);

    let last = propose(&mut node, 1);
    let last = last.max(propose(&mut node, 2));
    node.disk_write_complete(last);
    ack(&mut node, 1, last, false);
    assert_eq!(node.commit_index(), last);
    assert!(
        matches!(node.propose(Command(vec![3])), Err(ProposeError::Throttled)),
        "committed but not durable entries must count against the bound"
    );

    ack(&mut node, 1, last, true);
    assert!(node.propose(Command(vec![3])).is_ok());
}

#[test]
fn restarted_follower_falls_back_to_its_durable_acknowledgment() {
    let mut node = ready(CommitRule::Received);
    propose(&mut node, 1);
    let last = propose(&mut node, 2);
    node.disk_write_complete(last);
    ack(&mut node, 1, last, false);
    assert_eq!(node.match_index(NodeId(1)), Some(last));

    // Node 1 restarted holding only its durable no-op and refuses the next append.
    let term = node.term();
    node.step(Message {
        from: NodeId(1),
        to: NodeId(0),
        term,
        payload: Payload::AppendResponse(AppendResponse {
            success: false,
            last_log_index: 1,
            durable: true,
        }),
    });
    assert_eq!(node.match_index(NodeId(1)), Some(1));
}

fn append(term: u64, prev_log_index: LogIndex, prev_log_term: u64, entries: Vec<Entry>) -> Message {
    Message {
        from: NodeId(0),
        to: NodeId(1),
        term,
        payload: Payload::AppendRequest(AppendRequest {
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: 0,
        }),
    }
}

fn command(term: u64, index: LogIndex) -> Entry {
    Entry { term, index, payload: EntryPayload::Command(Command(vec![index as u8])) }
}

fn acknowledgment(effects: &[Message]) -> Option<(NodeId, LogIndex, bool)> {
    effects.iter().find_map(|message| match message.payload {
        Payload::AppendResponse(AppendResponse { success: true, last_log_index, durable }) => {
            Some((message.to, last_log_index, durable))
        }
        _ => None,
    })
}

#[test]
fn follower_acknowledges_receipt_before_its_write_then_durability_after() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Received), VOTERS);
    let effects = node.step(append(1, 0, 0, vec![command(1, 1), command(1, 2)]));
    assert!(effects.persist);
    assert!(acknowledgment(&effects.messages).is_none(), "receipt waited for the write");
    assert_eq!(acknowledgment(&effects.early_messages), Some((NodeId(0), 2, false)));

    let effects = node.disk_write_complete(2);
    assert!(effects.messages.is_empty());
    assert_eq!(acknowledgment(&effects.early_messages), Some((NodeId(0), 2, true)));
}

#[test]
fn durable_follower_acknowledges_only_after_its_write() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Durable), VOTERS);
    let effects = node.step(append(1, 0, 0, vec![command(1, 1)]));
    assert!(effects.early_messages.is_empty());
    assert_eq!(acknowledgment(&effects.messages), Some((NodeId(0), 1, true)));
    let effects = node.disk_write_complete(1);
    assert!(effects.messages.is_empty() && effects.early_messages.is_empty());
}

#[test]
fn durable_acknowledgment_never_claims_entries_the_leader_has_not_matched() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Received), VOTERS);
    // Term 1's leader sends three entries.
    node.step(append(1, 0, 0, vec![command(1, 1), command(1, 2), command(1, 3)]));
    // Term 2's leader has matched only the first so far.
    let mut heartbeat = append(2, 1, 1, Vec::new());
    heartbeat.from = NodeId(2);
    let effects = node.step(heartbeat);
    assert_eq!(acknowledgment(&effects.early_messages), Some((NodeId(2), 1, false)));

    // The earlier write of entries 2 and 3 completes: they may be term 1's alone.
    let effects = node.disk_write_complete(3);
    assert_eq!(acknowledgment(&effects.early_messages), Some((NodeId(2), 1, true)));
}

#[test]
fn follower_without_a_matched_leader_reports_nothing() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Received), VOTERS);
    let effects = node.disk_write_complete(1);
    assert!(effects.early_messages.is_empty());

    // A refused append names the leader but matches nothing.
    let effects = node.step(append(1, 5, 1, Vec::new()));
    assert!(acknowledgment(&effects.messages).is_none());
    let effects = node.disk_write_complete(1);
    assert!(effects.early_messages.is_empty());
}

#[test]
fn acknowledgment_without_durability_on_the_wire_is_durable() {
    let resp: AppendResponse =
        serde_json::from_str(r#"{"success":true,"last_log_index":4}"#).expect("an older sender");
    assert!(resp.durable);
}

/// A heartbeat skips the consistency check, so the commit it carries must be one the follower
/// still holds after a restart: what it acknowledged durably, not what it only received.
#[test]
fn heartbeat_commits_only_what_the_follower_holds_durably() {
    let config =
        config(NodeId(0), CommitRule::Received).with_pipelining(true).with_heartbeat_interval(3);
    let mut node = elect(config);
    node.disk_write_complete(1);
    ack(&mut node, 1, 1, true);
    let index = propose(&mut node, 1);
    node.disk_write_complete(index);
    ack(&mut node, 1, index, false);
    assert_eq!(node.commit_index(), index);

    // An append still in flight turns the next heartbeat interval into a bare heartbeat.
    propose(&mut node, 2);
    let commits: Vec<LogIndex> = (0..20)
        .flat_map(|_| node.tick().messages)
        .filter(|message| message.to == NodeId(1))
        .filter_map(|message| match message.payload {
            Payload::Heartbeat { commit } => Some(commit),
            _ => None,
        })
        .collect();
    assert!(!commits.is_empty(), "the leader heartbeats node 1");
    // Node 1 durably holds the no-op at 1, and only received the entry at `index`.
    assert!(
        commits.iter().all(|commit| *commit == 1),
        "a heartbeat carries what node 1 acknowledged durably, and no more: {commits:?}"
    );
}

/// Exchange messages between `leader` and `follower` until neither sends more, or `rounds` pass.
fn exchange(leader: &mut RaftNode, follower: &mut RaftNode, first: Effects, rounds: usize) {
    let mut to_follower: Vec<Message> = first
        .early_messages
        .into_iter()
        .chain(first.messages)
        .filter(|m| m.to == follower.id())
        .collect();
    for _ in 0..rounds {
        let mut to_leader = Vec::new();
        for message in to_follower.drain(..) {
            let effects = follower.step(message);
            to_leader.extend(effects.early_messages.into_iter().chain(effects.messages));
        }
        for message in to_leader {
            let effects = leader.step(message);
            to_follower.extend(
                effects
                    .early_messages
                    .into_iter()
                    .chain(effects.messages)
                    .filter(|m| m.to == follower.id()),
            );
        }
        if to_follower.is_empty() {
            return;
        }
    }
}

/// A follower holds an older term's entries on disk. The leader overwrites them, commits one
/// on the follower's receipt, and the follower restarts before writing it. With the leader
/// still up nothing committed is lost, so the follower must never commit its stale copies.
#[test]
fn restarted_follower_never_commits_the_stale_entries_it_received_over() {
    let follower_config = || config(NodeId(1), CommitRule::Received);
    let stale = |node: &mut RaftNode, entries: Vec<Entry>| {
        let mut message = append(1, 0, 0, entries);
        message.from = NodeId(2);
        message.to = node.id();
        node.step(message);
    };
    // Term 1's leader, node 2, left index 1 committed everywhere and 2 and 3 on node 1 alone.
    let mut follower = RaftNode::new(follower_config(), VOTERS);
    stale(&mut follower, vec![command(1, 1), command(1, 2), command(1, 3)]);
    let disk = follower.persistent().clone();

    // Node 0 holds index 1 and wins term 2 with node 2's vote; its no-op at 2 commits durably
    // on node 2, before node 1 hears from it.
    let leader_config =
        config(NodeId(0), CommitRule::Received).with_pipelining(true).with_heartbeat_interval(3);
    let mut leader = RaftNode::new(leader_config, VOTERS);
    stale(&mut leader, vec![command(1, 1)]);
    while !leader.is_candidate() {
        leader.tick();
    }
    leader.step(Message {
        from: NodeId(2),
        to: NodeId(0),
        term: leader.term(),
        payload: Payload::VoteResponse(VoteResponse { granted: true }),
    });
    assert!(leader.is_leader());
    leader.disk_write_complete(2);
    ack(&mut leader, 2, 2, true);
    assert_eq!(leader.commit_index(), 2);

    // Index 3 replaces node 1's stale entries and commits on its receipt; its write never runs.
    let (index, effects) = leader.propose(Command(vec![3])).expect("the leader proposes");
    leader.disk_write_complete(index);
    exchange(&mut leader, &mut follower, effects, 10);
    for _ in 0..20 {
        if leader.commit_index() == index {
            break;
        }
        let effects = leader.tick();
        exchange(&mut leader, &mut follower, effects, 10);
    }
    assert_eq!(leader.commit_index(), index, "node 1's receipt commits index 3");
    assert_eq!(follower.persistent().log.term_at(index), 2);

    // Node 1 restarts from its disk, holding term 1's entries at 2 and 3 again.
    let mut follower = RaftNode::restore(follower_config(), disk);
    assert_eq!(follower.persistent().log.term_at(index), 1);
    // An append in flight makes the next heartbeat interval a bare heartbeat.
    leader.propose(Command(vec![4])).expect("the leader proposes");
    for _ in 0..20 {
        let effects = leader.tick();
        exchange(&mut leader, &mut follower, effects, 10);
        let log = &follower.persistent().log;
        let stale = (2..=follower.commit_index()).find(|i| log.term_at(*i) != 2);
        assert_eq!(stale, None, "node 1 committed term 1's entry over the leader's");
    }
}

#[test]
fn follower_restates_a_durable_acknowledgment_the_network_lost() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Received), VOTERS);
    node.step(append(1, 0, 0, vec![command(1, 1), command(1, 2)]));
    let lost = node.disk_write_complete(2);
    assert_eq!(acknowledgment(&lost.early_messages), Some((NodeId(0), 2, true)));

    // The leader's next append, empty or not, finds the entries on disk.
    let effects = node.step(append(1, 2, 1, Vec::new()));
    assert!(effects.early_messages.is_empty());
    assert_eq!(acknowledgment(&effects.messages), Some((NodeId(0), 2, true)));
}

#[test]
fn truncated_entries_are_not_durable_until_their_replacements_are_written() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Received), VOTERS);
    node.step(append(1, 0, 0, vec![command(1, 1), command(1, 2), command(1, 3)]));
    node.disk_write_complete(3);

    // Term 2's leader replaces entry 2 and drops entry 3.
    let mut replace = append(2, 1, 1, vec![command(2, 2)]);
    replace.from = NodeId(2);
    let effects = node.step(replace);
    assert_eq!(acknowledgment(&effects.early_messages), Some((NodeId(2), 2, false)));
    let mut probe = append(2, 2, 2, Vec::new());
    probe.from = NodeId(2);
    let effects = node.step(probe.clone());
    assert_eq!(acknowledgment(&effects.early_messages), Some((NodeId(2), 2, false)));

    node.disk_write_complete(2);
    let effects = node.step(probe);
    assert_eq!(acknowledgment(&effects.messages), Some((NodeId(2), 2, true)));
}

#[test]
fn restored_follower_acknowledges_its_disk_as_durable() {
    let mut node = RaftNode::new(config(NodeId(1), CommitRule::Received), VOTERS);
    node.step(append(1, 0, 0, vec![command(1, 1), command(1, 2)]));
    let disk = node.persistent().clone();

    let mut node = RaftNode::restore(config(NodeId(1), CommitRule::Received), disk);
    let effects = node.step(append(1, 2, 1, Vec::new()));
    assert_eq!(acknowledgment(&effects.messages), Some((NodeId(0), 2, true)));
}

/// Three nodes whose disks write each request at once, delivering messages
/// in the order sent.
struct Cluster {
    nodes: BTreeMap<NodeId, RaftNode>,
    network: Vec<Message>,
}

impl Cluster {
    fn absorb(&mut self, id: NodeId, effects: Effects) {
        self.network.extend(effects.early_messages);
        self.network.extend(effects.messages);
        if effects.persist {
            let node = self.nodes.get_mut(&id).expect("node exists");
            let written = node.persistent().log.last_index();
            let effects = node.disk_write_complete(written);
            self.absorb(id, effects);
        }
    }

    /// Deliver every message and what it causes, losing those `lose` picks.
    fn deliver(&mut self, lose: impl Fn(&Message) -> bool) {
        while !self.network.is_empty() {
            for message in std::mem::take(&mut self.network) {
                if lose(&message) {
                    continue;
                }
                let to = message.to;
                let effects = self.nodes.get_mut(&to).expect("node exists").step(message);
                self.absorb(to, effects);
            }
        }
    }

    fn tick(&mut self, id: NodeId) {
        let effects = self.nodes.get_mut(&id).expect("node exists").tick();
        self.absorb(id, effects);
    }
}

#[test]
fn leader_commits_its_noop_after_losing_every_durable_acknowledgment() {
    let nodes = VOTERS
        .iter()
        .map(|&id| (id, RaftNode::new(config(id, CommitRule::Received), VOTERS)))
        .collect();
    let mut cluster = Cluster { nodes, network: Vec::new() };
    let durable_ack = |message: &Message| {
        matches!(message.payload, Payload::AppendResponse(AppendResponse { durable: true, .. }))
    };
    while !cluster.nodes[&NodeId(0)].is_leader() {
        cluster.tick(NodeId(0));
        cluster.deliver(durable_ack);
    }
    assert_eq!(cluster.nodes[&NodeId(0)].commit_index(), 0, "the no-op waits for a durable quorum");

    // The network delivers from here on, and only the leader's clock runs.
    for _ in 0..100 {
        cluster.tick(NodeId(0));
        cluster.deliver(|_| false);
    }
    assert_eq!(cluster.nodes[&NodeId(0)].commit_index(), 1, "a heartbeat recovers the lost acks");
}
