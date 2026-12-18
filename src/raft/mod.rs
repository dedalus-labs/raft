//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Raft consensus implementation.
//!
//! A library-style Raft: pure state machine, caller handles I/O.
//! Based on Diego Ongaro's dissertation.
//!
//! # Architecture
//!
//! The implementation follows the "deterministic event-driven automaton" model:
//!
//! ```text
//! step : (State, Event) → (State', Effects)
//! ```
//!
//! Where:
//! - `State = (Core, RoleState)` - shared state + role-specific state
//! - `Event` - tick or message
//! - `Effects` - messages to send, persistence required
//!
//! The state machine is factored into three role-specific sub-automata:
//! - `Follower` - responds to RPCs, times out to Candidate
//! - `Candidate` - runs elections, wins to Leader
//! - `Leader` - replicates log, sends heartbeats
//!
//! All roles share `Core` (term, `voted_for`, log, `commit_index`, config).
//!
//! # Timing (§3.9, §9.4)
//!
//! The library tracks logical ticks; the caller maps ticks to real time.
//! Default configuration assumes **1 tick = 1 millisecond**.
//!
//! From the dissertation:
//! - **Timing requirement (§3.9):** `broadcastTime ≪ electionTimeout ≪ MTBF`
//! - **Election timeout (§9.4):** 150–300ms recommended ("conservative")
//! - **Heartbeat interval (§9.4):** half of minimum election timeout
//!
//! # Usage
//!
//! The caller owns all I/O. This drives three nodes over an in-memory network: elect a
//! leader, replicate one command, and apply it on every node.
//!
//! ```
//! use dedalus_raft::raft::{Config, Effects, EntryPayload, Message};
//! use dedalus_raft::{Command, NodeId, RaftNode};
//!
//! /// Persist, then send: a vote or an ack must never leave before its write (§3.8).
//! /// A leader may send first and report the write afterwards (§10.2.1).
//! fn handle(node: &mut RaftNode, mut effects: Effects, network: &mut Vec<Message>) {
//!     if effects.persist && node.is_leader() {
//!         network.append(&mut effects.messages);
//!         let written = node.persistent().log.last_index();
//!         effects = node.disk_write_complete(written);
//!     }
//!     network.append(&mut effects.messages);
//! }
//!
//! fn round(nodes: &mut [RaftNode], network: &mut Vec<Message>) {
//!     for node in nodes.iter_mut() {
//!         let effects = node.tick();
//!         handle(node, effects, network);
//!     }
//!     for message in std::mem::take(network) {
//!         let node = nodes.iter_mut().find(|node| node.id() == message.to).unwrap();
//!         let effects = node.step(message);
//!         handle(node, effects, network);
//!     }
//! }
//!
//! let ids = [NodeId(1), NodeId(2), NodeId(3)];
//! let mut nodes: Vec<RaftNode> =
//!     ids.iter().map(|&id| RaftNode::new(Config::new(id), &ids)).collect();
//! let mut network = Vec::new();
//!
//! // One tick is one millisecond; an election starts within 150-300 ticks (§9.4).
//! while !nodes.iter().any(RaftNode::is_leader) {
//!     round(&mut nodes, &mut network);
//! }
//! let leader = nodes.iter().position(RaftNode::is_leader).unwrap();
//! let (index, effects) = nodes[leader].propose(Command(b"x=1".to_vec())).unwrap();
//! handle(&mut nodes[leader], effects, &mut network);
//!
//! // Followers learn the commit index from the leader's next append or heartbeat.
//! while nodes.iter().any(|node| node.commit_index() < index) {
//!     round(&mut nodes, &mut network);
//! }
//!
//! // Apply the committed suffix in log order, then record how far this node applied.
//! for node in &mut nodes {
//!     let committed = node.persistent().log.slice(node.last_applied() + 1, node.commit_index());
//!     let commands: Vec<&[u8]> = committed
//!         .iter()
//!         .filter_map(|entry| match &entry.payload {
//!             EntryPayload::Command(command) => Some(command.0.as_slice()),
//!             _ => None,
//!         })
//!         .collect();
//!     assert_eq!(commands, [b"x=1"]);
//!     let applied = node.commit_index();
//!     node.advance(applied);
//! }
//! ```

mod candidate;
mod core;
mod event;
mod follower;
mod leader;
mod log;
mod membership;
mod precandidate;
mod progress;

pub use candidate::Candidate;
pub use core::{CommitRule, Config, Core, Persistent, ReadOnly};
pub use event::{
    AppendRequest, AppendResponse, Effects, Event, InstallSnapshotRequest, InstallSnapshotResponse,
    Message, Payload, PreVoteRequest, PreVoteResponse, ReadIndexRequest, ReadIndexResponse,
    SendSnapshot, SnapshotMeta, SnapshotOutcome, VoteRequest, VoteResponse,
};
pub use follower::Follower;
pub use leader::Leader;
pub use log::{Entry, EntryPayload, Log};
pub use membership::{ConfigChange, ConfigChangeError, Configuration, Members};
pub use precandidate::PreCandidate;

use crate::{
    Command, CommittedEntry, CompactError, LogIndex, NodeId, ProposeError, ReadIndex,
    ReadIndexError, TransferError,
};

/// Role transition result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transition {
    Stay,
    ToFollower(Option<NodeId>),
    ToFollowerAfterContact(Option<NodeId>),
    ToPreCandidate,
    ToCandidate,
    /// Campaign on the leader's `TimeoutNow` (§3.10).
    ToTransferCandidate,
    ToLeader,
}

/// Result of a role state machine step.
#[derive(Debug)]
pub struct StepResult {
    pub transition: Transition,
    pub effects: Effects,
}

impl StepResult {
    pub fn none() -> Self {
        Self::stay(Effects::none())
    }

    pub fn stay(effects: Effects) -> Self {
        Self { transition: Transition::Stay, effects }
    }

    pub fn to_follower(leader: Option<NodeId>, effects: Effects) -> Self {
        Self { transition: Transition::ToFollower(leader), effects }
    }

    pub fn to_follower_after_contact(leader: Option<NodeId>, effects: Effects) -> Self {
        Self { transition: Transition::ToFollowerAfterContact(leader), effects }
    }

    pub fn to_precandidate(effects: Effects) -> Self {
        Self { transition: Transition::ToPreCandidate, effects }
    }

    pub fn to_candidate(effects: Effects) -> Self {
        Self { transition: Transition::ToCandidate, effects }
    }

    pub fn to_transfer_candidate(effects: Effects) -> Self {
        Self { transition: Transition::ToTransferCandidate, effects }
    }

    pub fn to_leader(effects: Effects) -> Self {
        Self { transition: Transition::ToLeader, effects }
    }
}

/// The current role and its associated state.
#[derive(Debug)]
pub enum RoleState {
    Follower(Follower),
    PreCandidate(PreCandidate),
    Candidate(Candidate),
    // Boxed: a leader carries per-peer progress, far larger than the other roles.
    Leader(Box<Leader>),
}

impl RoleState {
    pub fn is_leader(&self) -> bool {
        matches!(self, RoleState::Leader(_))
    }

    pub fn is_candidate(&self) -> bool {
        matches!(self, RoleState::Candidate(_))
    }

    pub fn is_precandidate(&self) -> bool {
        matches!(self, RoleState::PreCandidate(_))
    }

    pub fn is_follower(&self) -> bool {
        matches!(self, RoleState::Follower(_))
    }
}

/// A Raft consensus node.
///
/// This is the main entry point. It orchestrates the role-specific automata
/// and provides a clean API for the caller.
pub struct RaftNode {
    core: Core,
    role: RoleState,
}

impl RaftNode {
    /// Create a new Raft node starting as a follower.
    ///
    /// `voters` is the initial cluster membership (bootstrap configuration).
    pub fn new(config: Config, voters: &[NodeId]) -> Self {
        let mut core = Core::new(config, voters);
        let follower = Follower::new(&mut core, None);
        Self { core, role: RoleState::Follower(follower) }
    }

    /// Restore a node from persisted state (§3.8: term, vote and log survive
    /// the restart; the rest is rebuilt).
    pub fn restore(config: Config, persistent: Persistent) -> Self {
        let mut core = Core::restore(config, persistent);
        let follower = Follower::restored(&mut core);
        Self { core, role: RoleState::Follower(follower) }
    }

    /// This node's ID.
    #[inline]
    pub fn id(&self) -> NodeId {
        self.core.id()
    }

    /// Current term.
    #[inline]
    pub fn term(&self) -> u64 {
        self.core.term()
    }

    /// Whether this node is the leader.
    #[inline]
    pub fn is_leader(&self) -> bool {
        self.role.is_leader()
    }

    /// Whether this node is a follower.
    #[inline]
    pub fn is_follower(&self) -> bool {
        self.role.is_follower()
    }

    /// Whether this node is a candidate.
    #[inline]
    pub fn is_candidate(&self) -> bool {
        self.role.is_candidate()
    }

    /// Whether this node is a pre-candidate (`PreVote` phase).
    #[inline]
    pub fn is_precandidate(&self) -> bool {
        self.role.is_precandidate()
    }

    /// Current leader, if known (§6.2: the hint for redirecting clients;
    /// candidates discard it).
    pub fn leader(&self) -> Option<NodeId> {
        match &self.role {
            RoleState::Leader(_) => Some(self.core.id()),
            RoleState::Follower(f) => f.leader,
            RoleState::PreCandidate(_) | RoleState::Candidate(_) => None,
        }
    }

    /// The configuration in effect: the latest one in the log (§4.1).
    pub fn configuration(&self) -> Configuration {
        self.core.effective_config()
    }

    /// The commit rule in effect: the latest configuration's, or
    /// `Config::commit_rule` if none in the log fixes one. A rule switches on
    /// append, so an entry commits under the rule in effect where it sits.
    pub fn commit_rule(&self) -> CommitRule {
        self.core.commit_rule()
    }

    /// The commit rule in effect at `index`, the one an entry there commits under.
    pub fn commit_rule_at(&self, index: LogIndex) -> CommitRule {
        self.core.commit_rule_at(index)
    }

    /// Highest index known to be replicated on `id`, while this node leads.
    pub fn match_index(&self, id: NodeId) -> Option<LogIndex> {
        match &self.role {
            RoleState::Leader(leader) => {
                leader.progress.get(&id).map(|progress| progress.match_index)
            }
            _ => None,
        }
    }

    /// Current commit index.
    #[inline]
    pub fn commit_index(&self) -> LogIndex {
        self.core.commit_index
    }

    /// Highest committed index a quorum of voters holds on disk.
    ///
    /// Under `CommitRule::Durable` this is the commit index. Under
    /// `CommitRule::Received` only a leader learns it, from its followers'
    /// durable acknowledgments; another node reports what it last learned
    /// while leading. Entries above it are committed but
    /// could be lost if the leader's disk and enough followers' unwritten
    /// entries were lost together.
    #[inline]
    pub fn durable_commit_index(&self) -> LogIndex {
        self.core.finalized_index()
    }

    /// Highest index the caller has acknowledged as applied.
    #[inline]
    pub fn last_applied(&self) -> LogIndex {
        self.core.last_applied
    }

    /// What the log's snapshot covers: the caller writes the state machine
    /// as of `compact`'s index under this metadata.
    pub fn snapshot_meta(&self) -> SnapshotMeta {
        self.core.snapshot_meta()
    }

    /// What `snapshot_meta` will be once the log is compacted through `index`,
    /// so the caller can write the snapshot before it compacts.
    pub fn snapshot_meta_at(&self, index: LogIndex) -> SnapshotMeta {
        SnapshotMeta {
            index,
            term: self.core.log().term_at(index),
            configuration: self.core.config_at(index),
        }
    }

    /// Discard the log through `index`, which the caller has applied and
    /// saved in a snapshot (§5.1).
    pub fn compact(&mut self, index: LogIndex) -> Result<Effects, CompactError> {
        let last_applied = self.core.last_applied;
        // §5.1: a snapshot covers only committed entries the state machine has applied.
        if index > last_applied {
            return Err(CompactError::NotApplied { index, last_applied });
        }
        let snapshot_index = self.core.log().snapshot_index();
        if index <= snapshot_index {
            return Err(CompactError::AlreadyCompacted { index, snapshot_index });
        }
        let term = self.core.log().term_at(index);
        self.core.log_mut().truncate_prefix(index, term);
        Ok(Effects::none().with_persist())
    }

    /// Get the persistent state for saving.
    #[inline]
    pub fn persistent(&self) -> &Persistent {
        &self.core.persistent
    }

    /// Ticks until next deadline.
    ///
    /// The caller should sleep for this many ticks, then call `tick()`.
    /// This enables efficient event loops without spinning.
    pub fn ticks_until_deadline(&self) -> u64 {
        match &self.role {
            RoleState::Follower(f) => f.ticks_until_deadline(self.core.ticks),
            RoleState::PreCandidate(p) => p.ticks_until_deadline(self.core.ticks),
            RoleState::Candidate(c) => c.ticks_until_deadline(self.core.ticks),
            RoleState::Leader(l) => l.ticks_until_deadline(self.core.ticks),
        }
    }

    /// Advance logical time by one tick.
    ///
    /// Call this when the deadline from `ticks_until_deadline()` expires.
    pub fn tick(&mut self) -> Effects {
        self.step_event(Event::Tick)
    }

    /// Process a received message.
    pub fn step(&mut self, msg: Message) -> Effects {
        // A candidate or leader steps down on a leader's message or a vote request unhandled; the
        // follower it became handles it, as etcd's Step votes after becomeFollower.
        // Figure 3.1, Candidates: AppendEntries from a new leader converts to follower (§3.4).
        let replayed = matches!(
            msg.payload,
            Payload::AppendRequest(_)
                | Payload::InstallSnapshotRequest(_)
                | Payload::Heartbeat { .. }
                | Payload::VoteRequest(_)
        );
        let replay = (replayed && !self.is_follower()).then(|| msg.clone());
        let effects = self.step_event(Event::Message(msg));
        match replay {
            Some(msg) if self.is_follower() => effects.merge(self.step_event(Event::Message(msg))),
            _ => effects,
        }
    }

    /// Signal completion of a disk write (§10.2.1 parallel disk write).
    ///
    /// When `parallel_disk_write` is enabled, the IO layer must call this
    /// after durably writing entries up to `index`. This allows the leader
    /// to count its own disk as a "vote" for commit quorum.
    pub fn disk_write_complete(&mut self, index: LogIndex) -> Effects {
        let written = index.min(self.core.log().last_index());
        self.core.written = self.core.written.max(written);
        self.step_event(Event::DiskWriteComplete(index))
    }

    /// Propose a command for replication (leader only).
    pub fn propose(&mut self, cmd: Command) -> Result<(LogIndex, Effects), ProposeError> {
        self.propose_batch(vec![cmd])
    }

    /// Propose commands as one batch (leader only, §10.2.2): admission is
    /// checked once for the whole batch, which is appended in order and
    /// replicated together. Returns the index of the first command.
    pub fn propose_batch(
        &mut self,
        commands: Vec<Command>,
    ) -> Result<(LogIndex, Effects), ProposeError> {
        self.propose_commands(commands, false)
    }

    /// Propose a command that commits only once a quorum holds it on disk,
    /// even under `CommitRule::Received`: one whose loss after commitment the
    /// caller cannot tolerate, such as a handoff to another system. Entries
    /// after it wait for it. Under `CommitRule::Durable` it is `propose`.
    pub fn propose_durable(&mut self, cmd: Command) -> Result<(LogIndex, Effects), ProposeError> {
        self.propose_commands(vec![cmd], true)
    }

    fn propose_commands(
        &mut self,
        commands: Vec<Command>,
        durable: bool,
    ) -> Result<(LogIndex, Effects), ProposeError> {
        match &mut self.role {
            RoleState::Leader(leader) => {
                if leader.transferring() {
                    return Err(ProposeError::TransferInProgress);
                }
                if self.core.proposal_limit_exceeded(&commands) {
                    return Err(ProposeError::Throttled);
                }
                let (index, effects, should_step_down) =
                    leader.propose_commands(&mut self.core, commands, durable);

                // Handle step-down if config change removed us
                if should_step_down {
                    let follower = Follower::new(&mut self.core, None);
                    self.role = RoleState::Follower(follower);
                }

                Ok((index, effects))
            }
            // Figure 6.1, ClientRequest step 1: NOT_LEADER with a hint (§6.2).
            _ => Err(ProposeError::NotLeader { leader_hint: self.leader() }),
        }
    }

    /// Start a linearizable read-index quorum round (leader only, §6.4).
    pub fn request_read_index(&mut self) -> Result<(ReadIndex, Effects), ReadIndexError> {
        match &mut self.role {
            RoleState::Leader(leader) => leader.request_read_index(&self.core),
            _ => Err(ReadIndexError::NotLeader { leader_hint: self.leader() }),
        }
    }

    /// Whether a read this leader accepted is confirmed and applied.
    pub fn read_index_ready(&self, read: ReadIndex) -> bool {
        match &self.role {
            RoleState::Leader(leader) => leader.read_index_ready(&self.core, read),
            _ => false,
        }
    }

    /// Propose a configuration change (leader only).
    ///
    /// Per §4.1, the new configuration takes effect immediately when appended.
    pub fn propose_config_change(
        &mut self,
        change: &ConfigChange,
    ) -> Result<(LogIndex, Effects), ConfigChangeError> {
        match &mut self.role {
            RoleState::Leader(leader) => {
                let (index, effects, should_step_down) =
                    leader.propose_config_change(&mut self.core, change)?;

                // Handle step-down if config change removed us
                if should_step_down {
                    let follower = Follower::new(&mut self.core, None);
                    self.role = RoleState::Follower(follower);
                }

                Ok((index, effects))
            }
            // Figure 4.1, AddServer and RemoveServer step 1: NOT_LEADER (§6.2).
            _ => Err(ConfigChangeError::NotLeader),
        }
    }

    /// Report how a `SendSnapshot` transfer to `to` ended; only this, or the
    /// follower's answer, takes the follower out of snapshot state.
    pub fn report_snapshot(&mut self, to: NodeId, outcome: SnapshotOutcome) {
        if let RoleState::Leader(leader) = &mut self.role {
            leader.report_snapshot(to, outcome);
        }
    }

    /// Transfer leadership to the target voter (§3.10).
    ///
    /// The leader stops accepting proposals, brings the target's log up to
    /// date, then sends it `TimeoutNow` so it campaigns at once. The leader
    /// steps down when it sees the target's higher term, or resumes taking
    /// proposals if the target has not won within an election timeout.
    pub fn transfer_leadership(&mut self, target: NodeId) -> Result<Effects, TransferError> {
        match &mut self.role {
            RoleState::Leader(leader) => leader.transfer_leadership(&self.core, target),
            _ => Err(TransferError::NotLeader),
        }
    }

    /// Get committed entries ready to be applied.
    ///
    /// Returns command entries in log order from `last_applied + 1` to `commit_index`
    /// (Figure 3.1, All Servers: apply `log[lastApplied]` while `commitIndex >
    /// lastApplied`, §3.5).
    /// Config entries are not returned (they take effect on append, not commit).
    /// Call `advance()` after applying to acknowledge.
    pub fn committed(&self) -> impl Iterator<Item = CommittedEntry> + '_ {
        let start = self.core.last_applied + 1;
        let end = self.core.commit_index + 1;
        (start..end).filter_map(|idx| {
            self.core.log().get(idx).and_then(|entry| match &entry.payload {
                EntryPayload::Command(cmd) => Some(CommittedEntry {
                    index: entry.index,
                    term: entry.term,
                    command: cmd.clone(),
                }),
                EntryPayload::Config(_) | EntryPayload::Noop => None,
            })
        })
    }

    /// Acknowledge that entries have been applied up to this index.
    pub fn advance(&mut self, applied_to: LogIndex) {
        self.core.last_applied = self.core.last_applied.max(applied_to);
    }

    fn step_event(&mut self, event: Event) -> Effects {
        let result = match &mut self.role {
            RoleState::Follower(f) => f.step(&mut self.core, event),
            RoleState::PreCandidate(p) => p.step(&mut self.core, event),
            RoleState::Candidate(c) => c.step(&mut self.core, event),
            RoleState::Leader(l) => l.step(&mut self.core, event),
        };

        match result.transition {
            Transition::Stay => result.effects,
            transition => {
                let transition_effects = self.apply_transition(transition);
                result.effects.merge(transition_effects)
            }
        }
    }

    fn apply_transition(&mut self, transition: Transition) -> Effects {
        match transition {
            Transition::Stay => Effects::none(),
            Transition::ToFollower(leader) => {
                let follower = Follower::new(&mut self.core, leader);
                self.role = RoleState::Follower(follower);
                Effects::none()
            }
            Transition::ToFollowerAfterContact(leader) => {
                let follower = Follower::after_leader_contact(&mut self.core, leader);
                self.role = RoleState::Follower(follower);
                Effects::none()
            }
            Transition::ToPreCandidate => {
                let (precandidate, effects) = PreCandidate::new(&mut self.core);
                // Check for immediate win (single-node cluster)
                if precandidate.has_quorum(&self.core) {
                    // Skip to real candidate immediately
                    let (candidate, candidate_effects) = Candidate::new(&mut self.core, false);
                    if candidate.has_quorum(&self.core) {
                        let (leader, leader_effects) = Leader::new(&mut self.core);
                        self.role = RoleState::Leader(Box::new(leader));
                        effects.merge(candidate_effects).merge(leader_effects)
                    } else {
                        self.role = RoleState::Candidate(candidate);
                        effects.merge(candidate_effects)
                    }
                } else {
                    self.role = RoleState::PreCandidate(precandidate);
                    effects
                }
            }
            Transition::ToCandidate | Transition::ToTransferCandidate => {
                let transfer = transition == Transition::ToTransferCandidate;
                let (candidate, effects) = Candidate::new(&mut self.core, transfer);
                // Check for immediate win (single-node cluster or joint consensus)
                if candidate.has_quorum(&self.core) {
                    let (leader, leader_effects) = Leader::new(&mut self.core);
                    self.role = RoleState::Leader(Box::new(leader));
                    effects.merge(leader_effects)
                } else {
                    self.role = RoleState::Candidate(candidate);
                    effects
                }
            }
            Transition::ToLeader => {
                let (leader, effects) = Leader::new(&mut self.core);
                self.role = RoleState::Leader(Box::new(leader));
                effects
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const THREE_VOTERS: &[NodeId] = &[NodeId(0), NodeId(1), NodeId(2)];

    /// Create a config with prevote disabled for existing tests.
    /// New PreVote-specific tests should use `Config::new()` which has prevote enabled.
    fn test_config(id: NodeId) -> Config {
        Config::new(id)
            .with_prevote(false)
            // Disable optimizations for backward-compatible tests
            .with_parallel_disk_write(false)
            .with_pipelining(false)
    }

    fn three_node_cluster() -> RaftNode {
        let config = test_config(NodeId(0));
        RaftNode::new(config, THREE_VOTERS)
    }

    /// Commit the new leader's no-op with an ack from `NodeId(1)`, so
    /// membership changes are admitted (§6.4 step 1's no-op; Ongaro's July
    /// 2015 raft-dev fix to single-server changes).
    fn commit_noop(node: &mut RaftNode) {
        let noop_index = node.core.log().last_index();
        node.step(Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: noop_index,
                durable: true,
            }),
        });
        assert_eq!(node.commit_index(), noop_index);
    }

    // --- Dissertation safety properties ----------------------------------------

    /// Figure 3.2: Election Safety - at most one leader per term (§3.4)
    /// §3.6.2: Only commit current-term entries by counting
    /// §3.3: Terms increase monotonically
    /// §3.10: `TimeoutNow` triggers immediate election
    #[test]
    fn timeout_now() {
        let mut node = three_node_cluster();

        let initial_term = node.term();
        node.step(Message {
            from: NodeId(1),
            to: NodeId(0),
            term: initial_term,
            payload: Payload::AppendRequest(AppendRequest {
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            }),
        });
        let msg = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: initial_term,
            payload: Payload::TimeoutNow,
        };

        node.step(msg);

        assert!(node.role.is_candidate());
        assert!(node.term() > initial_term);
    }

    // --- Membership change tests (Chapter 4) ------------------------------------

    /// §4.1: Single-server add voter
    #[test]
    fn single_server_add_voter() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0)]);

        // Become leader
        while !node.is_leader() {
            node.tick();
        }

        // Add a new voter
        // Step 1: add learner
        let res = node.propose_config_change(&ConfigChange::AddLearner(NodeId(1))).unwrap();
        // Simulate learner catching up by acknowledging the config entry
        let ack = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: res.0,
                durable: true,
            }),
        };
        node.step(ack);

        // Step 2: promote to voter (requires learner to be caught up)
        let result = node.propose_config_change(&ConfigChange::AddVoter(NodeId(1)));
        assert!(result.is_ok());

        let (index, effects) = result.unwrap();
        assert_eq!(index, 3); // second config entry (first was learner, after the no-op)
        assert!(effects.persist);

        // New voter should be in the cluster
        assert!(node.core.effective_config().is_voter(NodeId(1)));
    }

    /// §4.1: Single-server remove voter
    #[test]
    fn single_server_remove_voter() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);
        assert!(node.is_leader());
        commit_noop(&mut node);

        // Remove a voter
        let result = node.propose_config_change(&ConfigChange::RemoveVoter(NodeId(2)));
        assert!(result.is_ok());

        // Removed voter should not be in the cluster
        assert!(!node.core.effective_config().is_voter(NodeId(2)));
    }

    /// §4.1: Only one config change at a time
    #[test]
    fn rejects_concurrent_config_changes() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0)]);

        // Become leader
        while !node.is_leader() {
            node.tick();
        }

        // Start a config change of one voter (applies as a simple config)
        let members = Members::new([NodeId(0), NodeId(1)], []).unwrap();
        let result = node.propose_config_change(&ConfigChange::SetMembers(members));
        assert!(result.is_ok());

        // Second change should fail while first is pending
        let members = Members::new([NodeId(0), NodeId(2)], []).unwrap();
        let result = node.propose_config_change(&ConfigChange::SetMembers(members));
        assert!(matches!(result, Err(ConfigChangeError::ChangeInProgress)));
    }

    /// §4.2.2: Leader steps down when removed from config
    #[test]
    fn leader_steps_down_when_removed() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);
        assert!(node.is_leader());
        commit_noop(&mut node);

        // Remove self from config - new config is [1, 2]
        let _ = node.propose_config_change(&ConfigChange::RemoveVoter(NodeId(0)));
        let config_index = node.core.log().last_index();

        // After removing self, quorum is calculated with new config [1, 2]
        // Need majority (2/2) from the new config to commit
        // NodeId(0) is no longer a voter, so its match_index doesn't count
        let ack1 = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: config_index,
                durable: true,
            }),
        };
        node.step(ack1);

        // Not committed yet - need NodeId(2) to ack too
        assert!(node.is_leader());

        let ack2 = Message {
            from: NodeId(2),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: config_index,
                durable: true,
            }),
        };
        node.step(ack2);

        // Now committed, leader should step down
        assert!(node.role.is_follower());
    }

    /// §4.3: Joint consensus requires majorities from both configs
    #[test]
    fn joint_consensus_requires_both_majorities() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);
        assert!(node.is_leader());
        commit_noop(&mut node);

        // Change to a completely different set of voters (joint consensus)
        let members = Members::new([NodeId(0), NodeId(3), NodeId(4)], []).unwrap();
        let result = node.propose_config_change(&ConfigChange::SetMembers(members));
        assert!(result.is_ok());

        // The config should now be Joint
        assert!(node.core.effective_config().is_joint());

        // Entry should NOT be committed yet (only leader has it)
        let config_index = node.core.log().last_index();
        assert!(node.commit_index() < config_index);

        // Ack from old cluster peer (NodeId(1)) alone shouldn't commit
        // because we need majority from NEW config too
        let ack1 = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: config_index,
                durable: true,
            }),
        };
        node.step(ack1);

        // Still not committed (have old majority 2/3, but new majority needs 2/3)
        // Leader counts as part of new config, so need one more from new
        assert!(node.commit_index() < config_index);
    }

    /// §4.3: Joint consensus auto-completes to `C_new`
    #[test]
    fn joint_consensus_auto_completes() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);
        assert!(node.is_leader());
        commit_noop(&mut node);

        // Replace NodeId(2) with NodeId(3): [0,1,2] → [0,1,3]
        // Two voters change, so this creates Joint{[0,1,2], [0,1,3]}
        let members = Members::new([NodeId(0), NodeId(1), NodeId(3)], []).unwrap();
        let result = node.propose_config_change(&ConfigChange::SetMembers(members));
        assert!(result.is_ok());
        assert!(node.core.effective_config().is_joint());

        let joint_index = node.core.log().last_index();

        // For joint to commit: need 2/3 from [0,1,2] AND 2/3 from [0,1,3]
        // Leader (0) counts in both. NodeId(1) ack satisfies both majorities.
        let ack = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: joint_index,
                durable: true,
            }),
        };
        node.step(ack);

        // Joint config should have committed and auto-completed to Simple{[0,1,3]}
        // Log should now have: entry 1 = no-op, entry 2 = Joint, entry 3 = Simple (auto-appended)
        assert_eq!(node.core.log().last_index(), 3);

        // Config should be Simple after auto-completion
        // (but may still be Joint if C_new hasn't committed yet)
        // Let's check that C_new was appended
        let final_config = node.core.log().config_at(3);
        assert!(final_config.is_some());
        assert!(!final_config.unwrap().is_joint());
    }

    // =========================================================================
    // Efficiency / Non-Redundancy Tests
    //
    // These tests verify the implementation does no unnecessary work:
    // no duplicate messages, no wasted elections, no redundant persistence.
    // =========================================================================

    // --- Dissertation Invariants & Efficiency Tests --------------------------
    //
    // Tests derived from Ongaro's dissertation to verify safety properties
    // and ensure no redundant work occurs.

    /// §3.6.1: Election restriction - candidates with stale logs are rejected quickly.
    /// Voters should reject candidates whose logs are less up-to-date.
    /// §3.6.1: Up-to-date candidates win votes efficiently (single RPC).
    /// §4.2.3 (disruptive servers): Candidate also respects leader contact.
    /// Randomized election timeouts produce different deadlines (prevents synchronized elections).
    /// After successful replication, leader doesn't re-send entries.
    /// After rejection with hint, leader jumps directly (no one-by-one decrement).
    /// Term doesn't inflate from messages we choose to ignore.
    /// Persistence flag not set for read-only operations.
    #[test]
    fn no_persist_for_readonly_operations() {
        let config = test_config(NodeId(0)).with_heartbeat_interval(5);
        let mut core = Core::new(config, &[NodeId(0), NodeId(1)]);
        let (mut leader, _) = Leader::new(&mut core);

        // Tick (read-only operation for leader)
        let result = leader.step(&mut core, Event::Tick);
        assert!(!result.effects.persist, "tick alone should not require persist");

        // Receiving an ack (updates volatile state only)
        let ack = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: core.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: 0,
                durable: true,
            }),
        };
        let result = leader.step(&mut core, Event::Message(ack));
        assert!(!result.effects.persist, "ack updates volatile state only");
    }

    /// Vote granted resets election timeout (prevents unnecessary re-elections).
    /// Log entries are stable once written - new leader extends, doesn't conflict.
    /// (Conflicts at committed indices can't happen due to election restriction.)
    /// Leader broadcasts to all peers exactly once per heartbeat interval.
    /// No response generated for unknown message types at same term.
    /// Joint consensus requires majorities from BOTH configs (§4.3).
    #[test]
    fn joint_consensus_requires_dual_majorities() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);
        assert!(node.is_leader());
        commit_noop(&mut node);

        // Start joint config: old=[0,1,2], new=[0,3,4]
        let members = Members::new([NodeId(0), NodeId(3), NodeId(4)], []).unwrap();
        node.propose_config_change(&ConfigChange::SetMembers(members)).unwrap();
        let config_index = node.core.log().last_index();

        // Ack from old config member only
        let old_ack = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: config_index,
                durable: true,
            }),
        };
        node.step(old_ack);

        // Should NOT be committed (need new config majority too)
        assert!(
            node.commit_index() < config_index,
            "joint config needs majorities from both old AND new configs"
        );

        // Ack from new config member
        let new_ack = Message {
            from: NodeId(3),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: config_index,
                durable: true,
            }),
        };
        node.step(new_ack);

        // Now should be committed (have 2/3 from old, 2/3 from new)
        assert!(node.commit_index() >= config_index, "should commit once both majorities achieved");
    }

    // --- Leadership Transfer Tests (§3.10) --------------------------------------

    /// §3.10: Leadership transfer sends `TimeoutNow` to caught-up target.
    #[test]
    fn leadership_transfer_to_caught_up_peer() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);
        assert!(node.is_leader());

        // Simulate follower catching up (log holds only the no-op at index 1)
        let ack = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: 1,
                durable: true,
            }),
        };
        node.step(ack);

        // Transfer to caught-up peer
        let result = node.transfer_leadership(NodeId(1));
        assert!(result.is_ok());

        let effects = result.unwrap();
        assert_eq!(effects.messages.len(), 1);
        assert_eq!(effects.messages[0].to, NodeId(1));
        assert!(matches!(effects.messages[0].payload, Payload::TimeoutNow));
    }

    /// §3.10: Transfer to a lagging target catches it up before `TimeoutNow`.
    #[test]
    fn leadership_transfer_waits_for_lagging_target() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);
        assert!(node.is_leader());

        // Propose some entries (target hasn't acked them)
        node.propose(Command(vec![1])).unwrap();
        node.propose(Command(vec![2])).unwrap();

        // The target is lagging: the leader replicates to it, not TimeoutNow
        let effects = node.transfer_leadership(NodeId(1)).unwrap();
        assert!(
            effects
                .messages
                .iter()
                .all(|msg| msg.to == NodeId(1) && matches!(msg.payload, Payload::AppendRequest(_)))
        );
        assert!(!effects.messages.is_empty());

        // Once the target holds the whole log, the leader sends TimeoutNow
        let effects = node.step(Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: 3,
                durable: true,
            }),
        });
        assert!(
            effects
                .messages
                .iter()
                .any(|msg| msg.to == NodeId(1) && matches!(msg.payload, Payload::TimeoutNow))
        );
    }

    /// §3.10: Transfer fails if target is not a voter.
    #[test]
    fn leadership_transfer_fails_for_non_voter() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);

        // Try to transfer to non-existent node
        let result = node.transfer_leadership(NodeId(99));
        assert!(matches!(result, Err(TransferError::TargetNotVoter)));
    }

    /// §3.10: Transfer fails if target is self.
    #[test]
    fn leadership_transfer_fails_to_self() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node.step(vote);

        let result = node.transfer_leadership(NodeId(0));
        assert!(matches!(result, Err(TransferError::TargetIsSelf)));
    }

    /// §3.10: Transfer fails if not leader.
    #[test]
    fn leadership_transfer_fails_if_not_leader() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, &[NodeId(0), NodeId(1), NodeId(2)]);

        // Still a follower
        assert!(node.role.is_follower());

        let result = node.transfer_leadership(NodeId(1));
        assert!(matches!(result, Err(TransferError::NotLeader)));
    }

    /// §3.10: Full transfer flow - target receives `TimeoutNow` and wins election.
    #[test]
    fn leadership_transfer_full_flow() {
        let config0 = test_config(NodeId(0));
        let config1 = test_config(NodeId(1));
        let voters = &[NodeId(0), NodeId(1), NodeId(2)];

        let mut node0 = RaftNode::new(config0, voters);
        let mut node1 = RaftNode::new(config1, voters);

        // Node 0 becomes leader
        while node0.role.is_follower() {
            node0.tick();
        }
        let vote = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node0.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node0.step(vote);
        assert!(node0.is_leader());
        let leader_term = node0.term();

        // Node 1 hears from its leader
        node1.step(Message {
            from: NodeId(0),
            to: NodeId(1),
            term: leader_term,
            payload: Payload::AppendRequest(AppendRequest {
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            }),
        });

        // Node 1 acknowledges the no-op (catches up)
        let ack = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: leader_term,
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: 1,
                durable: true,
            }),
        };
        node0.step(ack);

        // Transfer leadership to node 1
        let effects = node0.transfer_leadership(NodeId(1)).unwrap();
        assert_eq!(effects.messages.len(), 1);

        // Deliver TimeoutNow to node 1
        node1.step(effects.messages[0].clone());

        // Node 1 should now be a candidate with incremented term
        assert!(node1.role.is_candidate());
        assert!(node1.term() > leader_term);

        // Node 1 wins election (gets vote from node 0)
        let vote_for_1 = Message {
            from: NodeId(0),
            to: NodeId(1),
            term: node1.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        };
        node1.step(vote_for_1);

        // Node 1 is now leader
        assert!(node1.is_leader());

        // When node 0 hears from new leader, it steps down
        let heartbeat = Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node1.term(),
            payload: Payload::AppendRequest(AppendRequest {
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![],
                leader_commit: 0,
            }),
        };
        node0.step(heartbeat);

        // Node 0 is now follower
        assert!(node0.role.is_follower());
        assert_eq!(node0.leader(), Some(NodeId(1)));
    }

    // --- Automatic leadership transfer tests (§4.2.2) --------------------------

    /// §4.2.2: When leader is removed from config, it transfers leadership.
    #[test]
    fn auto_transfer_on_removal() {
        let config = test_config(NodeId(0));
        let mut node = RaftNode::new(config, THREE_VOTERS);

        // Become leader
        while node.role.is_follower() {
            node.tick();
        }
        let effects = node.step(Message {
            from: NodeId(1),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::VoteResponse(VoteResponse { granted: true }),
        });
        assert!(node.is_leader());

        // Propagate heartbeats and get acks from all peers (make them caught up)
        for msg in &effects.messages {
            if let Payload::AppendRequest(_) = &msg.payload {
                node.step(Message {
                    from: msg.to,
                    to: msg.from,
                    term: node.term(),
                    payload: Payload::AppendResponse(AppendResponse {
                        success: true,
                        last_log_index: 0,
                        durable: true,
                    }),
                });
            }
        }

        // Add node 3 as learner then voter (to have someone to transfer to)
        let _ = node.propose_config_change(&ConfigChange::AddLearner(NodeId(3)));

        // Get node 3 caught up
        node.step(Message {
            from: NodeId(3),
            to: NodeId(0),
            term: node.term(),
            payload: Payload::AppendResponse(AppendResponse {
                success: true,
                last_log_index: node.core.log().last_index(),
                durable: true,
            }),
        });

        let _ = node.propose_config_change(&ConfigChange::AddVoter(NodeId(3)));

        // Update everyone's match index again
        for peer in [NodeId(1), NodeId(2), NodeId(3)] {
            node.step(Message {
                from: peer,
                to: NodeId(0),
                term: node.term(),
                payload: Payload::AppendResponse(AppendResponse {
                    success: true,
                    last_log_index: node.core.log().last_index(),
                    durable: true,
                }),
            });
        }

        // Now remove ourselves (node 0)
        let result = node.propose_config_change(&ConfigChange::RemoveVoter(NodeId(0)));

        // The config change should succeed
        let (_, _effects) = result.expect("config change should succeed");

        // Get acknowledgment to commit the change
        for peer in [NodeId(1), NodeId(2), NodeId(3)] {
            let eff = node.step(Message {
                from: peer,
                to: NodeId(0),
                term: node.term(),
                payload: Payload::AppendResponse(AppendResponse {
                    success: true,
                    last_log_index: node.core.log().last_index(),
                    durable: true,
                }),
            });

            // Check if TimeoutNow was sent
            for msg in &eff.messages {
                if matches!(msg.payload, Payload::TimeoutNow) {
                    // Leadership transfer was initiated
                    assert!(node.role.is_follower());
                    return;
                }
            }
        }

        // Should have stepped down by now
        assert!(node.role.is_follower());
    }
}
