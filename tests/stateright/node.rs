//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Replay-backed wrapper around [`RaftNode`] for Stateright model checking.
//!
//! `RaftNode` does not implement `Clone`, `PartialEq`, `Eq`, `Hash`, or `Debug`
//! and this suite modifies no library code. Each [`NodeBox`] therefore stores a
//! persistent chain of inputs (`OpHistory`) from genesis or the most recent
//! `RaftNode::restore`, replaying them onto a real `RaftNode` on every
//! transition, alongside an exact canonical [`NodeKey`] used for hashing,
//! equality, and property inspection.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use dedalus_raft::raft::{
    AppendRequest, AppendResponse, Config, ConfigChange, Configuration, Effects, Entry,
    EntryPayload, InstallSnapshotRequest, InstallSnapshotResponse, Log, Members, Message, Payload,
    Persistent, PreVoteRequest, PreVoteResponse, RaftNode, ReadIndexRequest, ReadIndexResponse,
    ReadOnly, SnapshotMeta, SnapshotOutcome, VoteRequest, VoteResponse,
};
use dedalus_raft::{
    Command, CompactError, ConfigChangeError, LogIndex, NodeId, ProposeError, ReadIndex,
    ReadIndexError, Term, TransferError,
};

/// Lease clock-drift divisor mirrored from `src/raft/leader/read.rs` (§6.4.1).
pub(crate) const LEASE_DRIFT_FACTOR: u64 = 2;

// ---------------------------------------------------------------------------
// Hashable, comparable wrappers around dedalus-raft's public data types
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum ConfigKey {
    Simple { voters: BTreeSet<NodeId>, learners: BTreeSet<NodeId> },
    Joint { old: BTreeSet<NodeId>, new: BTreeSet<NodeId>, learners: BTreeSet<NodeId> },
}

impl ConfigKey {
    pub(crate) fn from_config(cfg: &Configuration) -> Self {
        match cfg {
            Configuration::Simple { voters, learners } => {
                Self::Simple { voters: voters.clone(), learners: learners.clone() }
            }
            Configuration::Joint { old, new, learners } => {
                Self::Joint { old: old.clone(), new: new.clone(), learners: learners.clone() }
            }
        }
    }

    pub(crate) fn to_config(&self) -> Configuration {
        match self {
            Self::Simple { voters, learners } => {
                Configuration::Simple { voters: voters.clone(), learners: learners.clone() }
            }
            Self::Joint { old, new, learners } => Configuration::Joint {
                old: old.clone(),
                new: new.clone(),
                learners: learners.clone(),
            },
        }
    }

    pub(crate) fn is_voter(&self, id: NodeId) -> bool {
        match self {
            Self::Simple { voters, .. } => voters.contains(&id),
            Self::Joint { old, new, .. } => old.contains(&id) || new.contains(&id),
        }
    }

    pub(crate) fn is_learner(&self, id: NodeId) -> bool {
        match self {
            Self::Simple { learners, .. } | Self::Joint { learners, .. } => learners.contains(&id),
        }
    }

    pub(crate) fn is_member(&self, id: NodeId) -> bool {
        self.is_voter(id) || self.is_learner(id)
    }

    pub(crate) fn is_joint(&self) -> bool {
        matches!(self, Self::Joint { .. })
    }

    pub(crate) fn has_quorum(&self, has_vote: impl Fn(NodeId) -> bool) -> bool {
        match self {
            Self::Simple { voters, .. } => {
                voters.iter().filter(|&&id| has_vote(id)).count() > voters.len() / 2
            }
            Self::Joint { old, new, .. } => {
                let o = old.iter().filter(|&&id| has_vote(id)).count();
                let n = new.iter().filter(|&&id| has_vote(id)).count();
                o > old.len() / 2 && n > new.len() / 2
            }
        }
    }

    pub(crate) fn all_nodes(&self) -> BTreeSet<NodeId> {
        let mut out = BTreeSet::new();
        match self {
            Self::Simple { voters, learners } => {
                out.extend(voters.iter().copied());
                out.extend(learners.iter().copied());
            }
            Self::Joint { old, new, learners } => {
                out.extend(old.iter().copied());
                out.extend(new.iter().copied());
                out.extend(learners.iter().copied());
            }
        }
        out
    }

    pub(crate) fn voters(&self) -> BTreeSet<NodeId> {
        let mut out = BTreeSet::new();
        match self {
            Self::Simple { voters, .. } => out.extend(voters.iter().copied()),
            Self::Joint { old, new, .. } => {
                out.extend(old.iter().copied());
                out.extend(new.iter().copied());
            }
        }
        out
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum EntryPayloadKey {
    Command(Vec<u8>),
    Config(ConfigKey),
    Noop,
}

impl EntryPayloadKey {
    pub(crate) fn from_payload(payload: &EntryPayload) -> Self {
        match payload {
            EntryPayload::Command(cmd) => Self::Command(cmd.0.clone()),
            EntryPayload::Config(cfg) => Self::Config(ConfigKey::from_config(cfg)),
            EntryPayload::Noop => Self::Noop,
        }
    }

    pub(crate) fn to_payload(&self) -> EntryPayload {
        match self {
            Self::Command(bytes) => EntryPayload::Command(Command(bytes.clone())),
            Self::Config(cfg) => EntryPayload::Config(cfg.to_config()),
            Self::Noop => EntryPayload::Noop,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct EntryKey {
    pub(crate) term: Term,
    pub(crate) index: LogIndex,
    pub(crate) payload: EntryPayloadKey,
}

impl EntryKey {
    pub(crate) fn from_entry(entry: &Entry) -> Self {
        Self {
            term: entry.term,
            index: entry.index,
            payload: EntryPayloadKey::from_payload(&entry.payload),
        }
    }

    pub(crate) fn to_entry(&self) -> Entry {
        Entry { term: self.term, index: self.index, payload: self.payload.to_payload() }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SnapshotMetaKey {
    pub(crate) index: LogIndex,
    pub(crate) term: Term,
    pub(crate) configuration: ConfigKey,
}

impl SnapshotMetaKey {
    pub(crate) fn from_meta(meta: &SnapshotMeta) -> Self {
        Self {
            index: meta.index,
            term: meta.term,
            configuration: ConfigKey::from_config(&meta.configuration),
        }
    }

    pub(crate) fn to_meta(&self) -> SnapshotMeta {
        SnapshotMeta {
            index: self.index,
            term: self.term,
            configuration: self.configuration.to_config(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct LogKey {
    pub(crate) entries: Vec<EntryKey>,
    pub(crate) snapshot_index: LogIndex,
    pub(crate) snapshot_term: Term,
    pub(crate) snapshot_config: Option<ConfigKey>,
}

impl LogKey {
    pub(crate) fn from_log(log: &Log) -> Self {
        let snapshot_index = log.snapshot_index();
        let snapshot_term = log.snapshot_term();
        let snapshot_config = log.config_at(snapshot_index).map(ConfigKey::from_config);
        let entries = log
            .slice(log.first_index(), log.last_index())
            .iter()
            .map(EntryKey::from_entry)
            .collect();
        Self { entries, snapshot_index, snapshot_term, snapshot_config }
    }

    pub(crate) fn first_index(&self) -> LogIndex {
        self.snapshot_index + 1
    }

    pub(crate) fn last_index(&self) -> LogIndex {
        self.entries.last().map_or(self.snapshot_index, |e| e.index)
    }

    pub(crate) fn term_at(&self, index: LogIndex) -> Term {
        if index == 0 || index < self.snapshot_index {
            0
        } else if index == self.snapshot_index {
            self.snapshot_term
        } else {
            self.get(index).map_or(0, |e| e.term)
        }
    }

    pub(crate) fn get(&self, index: LogIndex) -> Option<&EntryKey> {
        if index == 0 || index <= self.snapshot_index {
            return None;
        }
        let offset = usize::try_from(index - self.snapshot_index - 1).ok()?;
        self.entries.get(offset)
    }

    pub(crate) fn config_at(&self, index: LogIndex) -> Option<&ConfigKey> {
        if index <= self.snapshot_index {
            return self.snapshot_config.as_ref();
        }
        let end = usize::try_from(index - self.snapshot_index)
            .map_or(self.entries.len(), |n| n.min(self.entries.len()));
        self.entries[..end]
            .iter()
            .rev()
            .find_map(|e| match &e.payload {
                EntryPayloadKey::Config(c) => Some(c),
                EntryPayloadKey::Command(_) | EntryPayloadKey::Noop => None,
            })
            .or(self.snapshot_config.as_ref())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct PersistentKey {
    pub(crate) term: Term,
    pub(crate) voted_for: Option<NodeId>,
    pub(crate) log: LogKey,
    pub(crate) bootstrap_config: ConfigKey,
}

impl PersistentKey {
    pub(crate) fn from_persistent(p: &Persistent) -> Self {
        Self {
            term: p.term,
            voted_for: p.voted_for,
            log: LogKey::from_log(&p.log),
            bootstrap_config: ConfigKey::from_config(&p.bootstrap_config),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum PayloadKey {
    PreVoteRequest {
        next_term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    PreVoteResponse {
        term: Term,
        granted: bool,
    },
    VoteRequest {
        last_log_index: LogIndex,
        last_log_term: Term,
        transfer: bool,
    },
    VoteResponse {
        granted: bool,
    },
    AppendRequest {
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<EntryKey>,
        leader_commit: LogIndex,
    },
    AppendResponse {
        success: bool,
        last_log_index: LogIndex,
    },
    InstallSnapshotRequest {
        meta: SnapshotMetaKey,
    },
    InstallSnapshotResponse {
        success: bool,
        last_included_index: LogIndex,
    },
    Heartbeat {
        commit: LogIndex,
    },
    HeartbeatResponse,
    ReadIndexRequest {
        id: u64,
        read_index: LogIndex,
    },
    ReadIndexResponse {
        id: u64,
        read_index: LogIndex,
    },
    TimeoutNow,
}

impl PayloadKey {
    pub(crate) fn from_payload(payload: &Payload) -> Self {
        match payload {
            Payload::PreVoteRequest(r) => Self::PreVoteRequest {
                next_term: r.next_term,
                last_log_index: r.last_log_index,
                last_log_term: r.last_log_term,
            },
            Payload::PreVoteResponse(r) => {
                Self::PreVoteResponse { term: r.term, granted: r.granted }
            }
            Payload::VoteRequest(r) => Self::VoteRequest {
                last_log_index: r.last_log_index,
                last_log_term: r.last_log_term,
                transfer: r.transfer,
            },
            Payload::VoteResponse(r) => Self::VoteResponse { granted: r.granted },
            Payload::AppendRequest(r) => Self::AppendRequest {
                prev_log_index: r.prev_log_index,
                prev_log_term: r.prev_log_term,
                entries: r.entries.iter().map(EntryKey::from_entry).collect(),
                leader_commit: r.leader_commit,
            },
            Payload::AppendResponse(r) => {
                Self::AppendResponse { success: r.success, last_log_index: r.last_log_index }
            }
            Payload::InstallSnapshotRequest(r) => {
                Self::InstallSnapshotRequest { meta: SnapshotMetaKey::from_meta(&r.meta) }
            }
            Payload::InstallSnapshotResponse(r) => Self::InstallSnapshotResponse {
                success: r.success,
                last_included_index: r.last_included_index,
            },
            Payload::Heartbeat { commit } => Self::Heartbeat { commit: *commit },
            Payload::HeartbeatResponse => Self::HeartbeatResponse,
            Payload::ReadIndexRequest(r) => {
                Self::ReadIndexRequest { id: r.id, read_index: r.read_index }
            }
            Payload::ReadIndexResponse(r) => {
                Self::ReadIndexResponse { id: r.id, read_index: r.read_index }
            }
            Payload::TimeoutNow => Self::TimeoutNow,
        }
    }

    pub(crate) fn to_payload(&self) -> Payload {
        match self {
            Self::PreVoteRequest { next_term, last_log_index, last_log_term } => {
                Payload::PreVoteRequest(PreVoteRequest {
                    next_term: *next_term,
                    last_log_index: *last_log_index,
                    last_log_term: *last_log_term,
                })
            }
            Self::PreVoteResponse { term, granted } => {
                Payload::PreVoteResponse(PreVoteResponse { term: *term, granted: *granted })
            }
            Self::VoteRequest { last_log_index, last_log_term, transfer } => {
                Payload::VoteRequest(VoteRequest {
                    last_log_index: *last_log_index,
                    last_log_term: *last_log_term,
                    transfer: *transfer,
                })
            }
            Self::VoteResponse { granted } => {
                Payload::VoteResponse(VoteResponse { granted: *granted })
            }
            Self::AppendRequest { prev_log_index, prev_log_term, entries, leader_commit } => {
                Payload::AppendRequest(AppendRequest {
                    prev_log_index: *prev_log_index,
                    prev_log_term: *prev_log_term,
                    entries: entries.iter().map(EntryKey::to_entry).collect(),
                    leader_commit: *leader_commit,
                })
            }
            Self::AppendResponse { success, last_log_index } => {
                Payload::AppendResponse(AppendResponse {
                    success: *success,
                    last_log_index: *last_log_index,
                })
            }
            Self::InstallSnapshotRequest { meta } => {
                Payload::InstallSnapshotRequest(InstallSnapshotRequest { meta: meta.to_meta() })
            }
            Self::InstallSnapshotResponse { success, last_included_index } => {
                Payload::InstallSnapshotResponse(InstallSnapshotResponse {
                    success: *success,
                    last_included_index: *last_included_index,
                })
            }
            Self::Heartbeat { commit } => Payload::Heartbeat { commit: *commit },
            Self::HeartbeatResponse => Payload::HeartbeatResponse,
            Self::ReadIndexRequest { id, read_index } => {
                Payload::ReadIndexRequest(ReadIndexRequest { id: *id, read_index: *read_index })
            }
            Self::ReadIndexResponse { id, read_index } => {
                Payload::ReadIndexResponse(ReadIndexResponse { id: *id, read_index: *read_index })
            }
            Self::TimeoutNow => Payload::TimeoutNow,
        }
    }
}

/// Canonical, hashable, totally ordered wrapper around `dedalus_raft::raft::Message`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ModelMsg {
    pub(crate) from: NodeId,
    pub(crate) to: NodeId,
    pub(crate) term: Term,
    pub(crate) payload: PayloadKey,
}

impl ModelMsg {
    pub(crate) fn from_message(msg: &Message) -> Self {
        Self {
            from: msg.from,
            to: msg.to,
            term: msg.term,
            payload: PayloadKey::from_payload(&msg.payload),
        }
    }

    pub(crate) fn to_message(&self) -> Message {
        Message {
            from: self.from,
            to: self.to,
            term: self.term,
            payload: self.payload.to_payload(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum ConfigChangeKey {
    AddVoter(NodeId),
    RemoveVoter(NodeId),
    AddLearner(NodeId),
    SetMembers { voters: Vec<NodeId>, learners: Vec<NodeId> },
}

impl ConfigChangeKey {
    pub(crate) fn to_config_change(&self) -> Option<ConfigChange> {
        match self {
            Self::AddVoter(id) => Some(ConfigChange::AddVoter(*id)),
            Self::RemoveVoter(id) => Some(ConfigChange::RemoveVoter(*id)),
            Self::AddLearner(id) => Some(ConfigChange::AddLearner(*id)),
            Self::SetMembers { voters, learners } => {
                Members::new(voters.iter().copied(), learners.iter().copied())
                    .ok()
                    .map(ConfigChange::SetMembers)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ReadIndexKey {
    pub(crate) index: LogIndex,
    pub(crate) term: Term,
    pub(crate) round: u64,
}

impl ReadIndexKey {
    pub(crate) fn from_read(read: ReadIndex) -> Self {
        Self { index: read.index, term: read.term, round: read.round }
    }

    pub(crate) fn to_read(self) -> ReadIndex {
        ReadIndex { index: self.index, term: self.term, round: self.round }
    }
}

// ---------------------------------------------------------------------------
// Exact canonical role state mirror (for sound Hash / PartialEq deduplication)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ProgressStateKey {
    Probe { paused: bool },
    Replicate { inflight: VecDeque<LogIndex> },
    Snapshot { index: LogIndex },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ProgressKey {
    pub(crate) match_index: LogIndex,
    pub(crate) next_index: LogIndex,
    pub(crate) state: ProgressStateKey,
}

impl ProgressKey {
    fn new(next_index: LogIndex) -> Self {
        Self { match_index: 0, next_index, state: ProgressStateKey::Probe { paused: false } }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PendingReadShadow {
    pub(crate) id: u64,
    pub(crate) read_index: LogIndex,
    pub(crate) configuration: ConfigKey,
    pub(crate) acks: BTreeSet<NodeId>,
    /// Ticks elapsed since `sent_at`, capped at `min_timeout / LEASE_DRIFT_FACTOR + 1`.
    pub(crate) age: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct TransferShadow {
    pub(crate) target: NodeId,
    pub(crate) remaining: u64,
    pub(crate) timeout_now_sent: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct LeaderKey {
    pub(crate) progress: BTreeMap<NodeId, ProgressKey>,
    pub(crate) heartbeat_remaining: u64,
    pub(crate) next_read_id: u64,
    pub(crate) pending_read_index: Option<PendingReadShadow>,
    pub(crate) confirmed_round: u64,
    pub(crate) lease_remaining: u64,
    pub(crate) lease_fenced: bool,
    pub(crate) active: BTreeSet<NodeId>,
    pub(crate) quorum_remaining: u64,
    pub(crate) transfer: Option<TransferShadow>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum RoleKey {
    Follower {
        leader: Option<NodeId>,
        deadline_remaining: u64,
        /// Ticks since last leader contact, capped at `election_timeout.0`.
        /// Equal to `election_timeout.0` when `last_contact_tick` is `None` or expired.
        contact_age: u64,
    },
    PreCandidate {
        pre_votes: BTreeSet<NodeId>,
        deadline_remaining: u64,
    },
    Candidate {
        votes: BTreeSet<NodeId>,
        deadline_remaining: u64,
        /// `core.ticks.saturating_sub(last_contact_tick).min(min_timeout)`.
        /// Normally equals `min_timeout`, except when `TimeoutNow` starts a
        /// candidate while `core.ticks < min_timeout` (e.g. shortly after restore).
        contact_age: u64,
    },
    Leader(Box<LeaderKey>),
}

/// Complete, canonical state of one `RaftNode` (excluding only dead `rng` when
/// `election_timeout.1 == election_timeout.0 + 1` and dead absolute `ticks`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct NodeKey {
    pub(crate) persistent: PersistentKey,
    pub(crate) commit_index: LogIndex,
    pub(crate) last_applied: LogIndex,
    pub(crate) role: RoleKey,
    /// Complete, canonical state of one `RaftNode` (excluding only dead `rng` when
    /// `election_timeout.1 == election_timeout.0 + 1` and dead ticks past `min_timeout`).
    pub(crate) ticks_capped: u64,
    /// Tracked only when `election_timeout.1 > election_timeout.0 + 1` so RNG
    /// differences are never collapsed when timeouts are randomized.
    pub(crate) rng: Option<u64>,
}

impl NodeKey {
    pub(crate) fn term(&self) -> Term {
        self.persistent.term
    }

    pub(crate) fn is_leader(&self) -> bool {
        matches!(self.role, RoleKey::Leader { .. })
    }

    pub(crate) fn is_follower(&self) -> bool {
        matches!(self.role, RoleKey::Follower { .. })
    }

    pub(crate) fn is_candidate(&self) -> bool {
        matches!(self.role, RoleKey::Candidate { .. })
    }

    pub(crate) fn is_precandidate(&self) -> bool {
        matches!(self.role, RoleKey::PreCandidate { .. })
    }

    pub(crate) fn effective_config(&self) -> &ConfigKey {
        self.persistent
            .log
            .config_at(self.persistent.log.last_index())
            .unwrap_or(&self.persistent.bootstrap_config)
    }

    pub(crate) fn ticks_until_deadline(&self) -> u64 {
        match &self.role {
            RoleKey::Follower { deadline_remaining, .. }
            | RoleKey::PreCandidate { deadline_remaining, .. }
            | RoleKey::Candidate { deadline_remaining, .. } => *deadline_remaining,
            RoleKey::Leader(l) => l.heartbeat_remaining,
        }
    }

    pub(crate) fn has_current_term_commit(&self) -> bool {
        let term = self.persistent.term;
        let log = &self.persistent.log;
        for idx in (1..=self.commit_index).rev() {
            let t = log.term_at(idx);
            if t == term {
                return true;
            }
            if t < term {
                break;
            }
        }
        false
    }

    pub(crate) fn leader_transferring(&self) -> bool {
        matches!(&self.role, RoleKey::Leader(l) if l.transfer.is_some())
    }

    pub(crate) fn leader_pending_read(&self) -> bool {
        matches!(&self.role, RoleKey::Leader(l) if l.pending_read_index.is_some())
    }

    pub(crate) fn leader_has_active_lease(&self, read_only: ReadOnly) -> bool {
        read_only == ReadOnly::LeaseBased
            && matches!(&self.role, RoleKey::Leader(l) if !l.lease_fenced && l.lease_remaining > 0)
            && self.has_current_term_commit()
    }

    pub(crate) fn match_index(&self, id: NodeId) -> Option<LogIndex> {
        match &self.role {
            RoleKey::Leader(l) => l.progress.get(&id).map(|p| p.match_index),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Persistent op log for exact replay onto a real RaftNode
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) enum NodeOp {
    Tick,
    Step(ModelMsg),
    Propose(Vec<u8>),
    ProposeConfigChange(ConfigChangeKey),
    RequestReadIndex,
    TransferLeadership(NodeId),
    DiskWriteComplete(LogIndex),
    Compact(LogIndex),
    Advance(LogIndex),
    ReportSnapshot(NodeId, SnapshotOutcome),
}

#[derive(Clone)]
enum OpHistory {
    Genesis { voters: Arc<Vec<NodeId>> },
    Restore { persistent: Arc<Persistent> },
    Apply { prev: Arc<OpHistory>, op: NodeOp },
}

/// A deterministic, `Clone + Hash + PartialEq + Debug` handle to a real `RaftNode`.
#[derive(Clone)]
pub(crate) struct NodeBox {
    history: Arc<OpHistory>,
    pub(crate) key: NodeKey,
}

impl fmt::Debug for NodeBox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.key.fmt(f)
    }
}

impl PartialEq for NodeBox {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for NodeBox {}

impl Hash for NodeBox {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key.hash(state);
    }
}

fn initial_rng(id: NodeId) -> u64 {
    id.0.wrapping_mul(0x0005_DEEC_E66D).wrapping_add(0xB)
}

fn step_rng(rng: u64) -> u64 {
    let mut x = rng;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    x
}

fn track_rng(cfg: &Config) -> bool {
    cfg.election_timeout.1 > cfg.election_timeout.0 + 1
}

/// Output of applying one operation to a `NodeBox` via the real `RaftNode`.
pub(crate) struct StepOutput {
    pub(crate) next_box: NodeBox,
    pub(crate) effects: Effects,
    pub(crate) persistent: Persistent,
    pub(crate) persistent_changed: bool,
    pub(crate) read_ready_checks: Vec<(ReadIndexKey, bool)>,
    pub(crate) probe_lease_served: bool,
}

impl NodeBox {
    /// Construct a fresh follower `NodeBox` backed by `RaftNode::new`.
    pub(crate) fn new(cfg: &Config, voters: &[NodeId]) -> (Self, Persistent) {
        let node = RaftNode::new(cfg.clone(), voters);
        let persistent = node.persistent().clone();
        let rng = track_rng(cfg).then(|| step_rng(initial_rng(cfg.id)));
        let key = NodeKey {
            persistent: PersistentKey::from_persistent(&persistent),
            commit_index: node.commit_index(),
            last_applied: node.last_applied(),
            role: RoleKey::Follower {
                leader: node.leader(),
                deadline_remaining: node.ticks_until_deadline(),
                contact_age: cfg.election_timeout.0,
            },
            ticks_capped: 0,
            rng,
        };
        let boxed = Self {
            history: Arc::new(OpHistory::Genesis { voters: Arc::new(voters.to_vec()) }),
            key,
        };
        (boxed, persistent)
    }

    /// Restore a `NodeBox` from durable storage via `RaftNode::restore`.
    pub(crate) fn restore(cfg: &Config, persistent: Arc<Persistent>) -> Self {
        let node = RaftNode::restore(cfg.clone(), (*persistent).clone());
        let rng = track_rng(cfg).then(|| step_rng(initial_rng(cfg.id)));
        let key = NodeKey {
            persistent: PersistentKey::from_persistent(node.persistent()),
            commit_index: node.commit_index(),
            last_applied: node.last_applied(),
            role: RoleKey::Follower {
                leader: node.leader(),
                deadline_remaining: node.ticks_until_deadline(),
                // `Follower::restored` records tick 0 as leader contact (§6.4.1).
                contact_age: 0,
            },
            ticks_capped: 0,
            rng,
        };
        Self { history: Arc::new(OpHistory::Restore { persistent }), key }
    }

    /// Reconstruct the live `RaftNode` by replaying `history` from genesis or
    /// the latest `Restore` checkpoint.
    pub(crate) fn materialize(&self, cfg: &Config) -> RaftNode {
        let mut ops: Vec<&NodeOp> = Vec::new();
        let mut cursor = &self.history;
        let mut node = loop {
            match cursor.as_ref() {
                OpHistory::Genesis { voters } => break RaftNode::new(cfg.clone(), voters),
                OpHistory::Restore { persistent } => {
                    break RaftNode::restore(cfg.clone(), (**persistent).clone());
                }
                OpHistory::Apply { prev, op } => {
                    ops.push(op);
                    cursor = prev;
                }
            }
        };
        for op in ops.into_iter().rev() {
            apply_raw_op(&mut node, op);
        }
        node
    }

    /// Execute `NodeOp::Tick` once on the real `RaftNode`, then advance applied
    /// entries to `commit_index` if `auto_advance` is set.
    pub(crate) fn apply_tick(
        &self,
        cfg: &Config,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> StepOutput {
        self.apply_op(cfg, NodeOp::Tick, auto_advance, reads_to_check)
    }

    /// Execute `NodeOp::Step(msg)` on the real `RaftNode`.
    pub(crate) fn apply_step(
        &self,
        cfg: &Config,
        msg: ModelMsg,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> StepOutput {
        self.apply_op(cfg, NodeOp::Step(msg), auto_advance, reads_to_check)
    }

    /// Execute `NodeOp::DiskWriteComplete(index)` on the real `RaftNode`.
    pub(crate) fn apply_disk_write_complete(
        &self,
        cfg: &Config,
        index: LogIndex,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> StepOutput {
        self.apply_op(cfg, NodeOp::DiskWriteComplete(index), auto_advance, reads_to_check)
    }

    /// Execute `NodeOp::ReportSnapshot` on the real `RaftNode`.
    pub(crate) fn apply_report_snapshot(
        &self,
        cfg: &Config,
        to: NodeId,
        outcome: SnapshotOutcome,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> StepOutput {
        self.apply_op(cfg, NodeOp::ReportSnapshot(to, outcome), auto_advance, reads_to_check)
    }

    /// Execute `NodeOp::Propose` on the real `RaftNode`.
    pub(crate) fn apply_propose(
        &self,
        cfg: &Config,
        cmd: Vec<u8>,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> Result<(LogIndex, StepOutput), ProposeError> {
        let mut node = self.materialize(cfg);
        let prev_key = &self.key;
        let (index, effects) = node.propose(Command(cmd.clone()))?;
        let history = Arc::new(OpHistory::Apply {
            prev: Arc::clone(&self.history),
            op: NodeOp::Propose(cmd),
        });
        let out = finish_step(
            cfg,
            &mut node,
            prev_key,
            history,
            &OpKind::Propose,
            effects,
            auto_advance,
            reads_to_check,
        );
        Ok((index, out))
    }

    /// Execute `NodeOp::ProposeConfigChange` on the real `RaftNode`.
    pub(crate) fn apply_propose_config_change(
        &self,
        cfg: &Config,
        change_key: ConfigChangeKey,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> Result<(LogIndex, StepOutput), ConfigChangeError> {
        let mut node = self.materialize(cfg);
        let prev_key = &self.key;
        let change = change_key.to_config_change().ok_or(ConfigChangeError::NoChange)?;
        let (index, effects) = node.propose_config_change(&change)?;
        let history = Arc::new(OpHistory::Apply {
            prev: Arc::clone(&self.history),
            op: NodeOp::ProposeConfigChange(change_key),
        });
        let out = finish_step(
            cfg,
            &mut node,
            prev_key,
            history,
            &OpKind::ProposeConfigChange,
            effects,
            auto_advance,
            reads_to_check,
        );
        Ok((index, out))
    }

    /// Execute `NodeOp::RequestReadIndex` on the real `RaftNode`.
    pub(crate) fn apply_request_read_index(
        &self,
        cfg: &Config,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> Result<(ReadIndexKey, StepOutput), ReadIndexError> {
        let mut node = self.materialize(cfg);
        let prev_key = &self.key;
        let (read, effects) = node.request_read_index()?;
        let read_key = ReadIndexKey::from_read(read);
        let history = Arc::new(OpHistory::Apply {
            prev: Arc::clone(&self.history),
            op: NodeOp::RequestReadIndex,
        });
        let out = finish_step(
            cfg,
            &mut node,
            prev_key,
            history,
            &OpKind::RequestReadIndex(read_key),
            effects,
            auto_advance,
            reads_to_check,
        );
        Ok((read_key, out))
    }

    /// Execute `NodeOp::TransferLeadership` on the real `RaftNode`.
    pub(crate) fn apply_transfer_leadership(
        &self,
        cfg: &Config,
        target: NodeId,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> Result<StepOutput, TransferError> {
        let mut node = self.materialize(cfg);
        let prev_key = &self.key;
        let effects = node.transfer_leadership(target)?;
        let history = Arc::new(OpHistory::Apply {
            prev: Arc::clone(&self.history),
            op: NodeOp::TransferLeadership(target),
        });
        let out = finish_step(
            cfg,
            &mut node,
            prev_key,
            history,
            &OpKind::TransferLeadership(target),
            effects,
            auto_advance,
            reads_to_check,
        );
        Ok(out)
    }

    /// Execute `NodeOp::Compact` on the real `RaftNode`.
    pub(crate) fn apply_compact(
        &self,
        cfg: &Config,
        index: LogIndex,
        reads_to_check: &[ReadIndexKey],
    ) -> Result<StepOutput, CompactError> {
        let mut node = self.materialize(cfg);
        let prev_key = &self.key;
        let effects = node.compact(index)?;
        let history = Arc::new(OpHistory::Apply {
            prev: Arc::clone(&self.history),
            op: NodeOp::Compact(index),
        });
        let out = finish_step(
            cfg,
            &mut node,
            prev_key,
            history,
            &OpKind::Compact,
            effects,
            false,
            reads_to_check,
        );
        Ok(out)
    }

    /// Probe whether this leader can currently serve a 0-message lease read
    /// without mutating `self` (mirrors `tests/simulation/checks.rs::check_leases`).
    pub(crate) fn probe_lease_read_ready(&self, cfg: &Config) -> bool {
        if cfg.read_only != ReadOnly::LeaseBased || !self.key.is_leader() {
            return false;
        }
        let mut node = self.materialize(cfg);
        let Ok((read, effects)) = node.request_read_index() else {
            return false;
        };
        effects.messages.is_empty() && node.read_index_ready(read)
    }

    fn apply_op(
        &self,
        cfg: &Config,
        op: NodeOp,
        auto_advance: bool,
        reads_to_check: &[ReadIndexKey],
    ) -> StepOutput {
        let mut node = self.materialize(cfg);
        let prev_key = &self.key;
        let kind = match &op {
            NodeOp::Tick => OpKind::Tick,
            NodeOp::Step(m) => OpKind::Step(m.clone()),
            NodeOp::DiskWriteComplete(_) => OpKind::DiskWriteComplete,
            NodeOp::ReportSnapshot(to, outcome) => OpKind::ReportSnapshot(*to, *outcome),
            _ => OpKind::Other,
        };
        let effects = apply_raw_op(&mut node, &op);
        let history = Arc::new(OpHistory::Apply { prev: Arc::clone(&self.history), op });
        finish_step(cfg, &mut node, prev_key, history, &kind, effects, auto_advance, reads_to_check)
    }
}

fn apply_raw_op(node: &mut RaftNode, op: &NodeOp) -> Effects {
    match op {
        NodeOp::Tick => node.tick(),
        NodeOp::Step(msg) => node.step(msg.to_message()),
        NodeOp::Propose(cmd) => {
            node.propose(Command(cmd.clone())).map_or_else(|_| Effects::none(), |(_, e)| e)
        }
        NodeOp::ProposeConfigChange(change) => change
            .to_config_change()
            .and_then(|c| node.propose_config_change(&c).ok())
            .map_or_else(Effects::none, |(_, e)| e),
        NodeOp::RequestReadIndex => {
            node.request_read_index().map_or_else(|_| Effects::none(), |(_, e)| e)
        }
        NodeOp::TransferLeadership(target) => {
            node.transfer_leadership(*target).unwrap_or_else(|_| Effects::none())
        }
        NodeOp::DiskWriteComplete(index) => node.disk_write_complete(*index),
        NodeOp::Compact(index) => node.compact(*index).unwrap_or_else(|_| Effects::none()),
        NodeOp::Advance(index) => {
            node.advance(*index);
            Effects::none()
        }
        NodeOp::ReportSnapshot(to, outcome) => {
            node.report_snapshot(*to, *outcome);
            Effects::none()
        }
    }
}

enum OpKind {
    Tick,
    Step(ModelMsg),
    Propose,
    ProposeConfigChange,
    RequestReadIndex(ReadIndexKey),
    TransferLeadership(NodeId),
    DiskWriteComplete,
    Compact,
    ReportSnapshot(NodeId, SnapshotOutcome),
    Other,
}

#[allow(clippy::too_many_arguments)]
fn finish_step(
    cfg: &Config,
    node: &mut RaftNode,
    prev_key: &NodeKey,
    mut history: Arc<OpHistory>,
    kind: &OpKind,
    effects: Effects,
    auto_advance: bool,
    reads_to_check: &[ReadIndexKey],
) -> StepOutput {
    if auto_advance {
        let commit = node.commit_index();
        if commit > node.last_applied() {
            node.advance(commit);
            history = Arc::new(OpHistory::Apply { prev: history, op: NodeOp::Advance(commit) });
        }
    }

    let persistent = node.persistent().clone();
    let new_persistent_key = PersistentKey::from_persistent(&persistent);
    let persistent_changed = new_persistent_key != prev_key.persistent;

    let read_ready_checks =
        reads_to_check.iter().map(|&r| (r, node.read_index_ready(r.to_read()))).collect();

    let (role, rng) =
        compute_role_and_rng(cfg, node, prev_key, &new_persistent_key, kind, &effects);
    let ticks_capped = match kind {
        OpKind::Tick => (prev_key.ticks_capped + 1).min(cfg.election_timeout.0),
        _ => prev_key.ticks_capped,
    };
    let key = NodeKey {
        persistent: new_persistent_key,
        commit_index: node.commit_index(),
        last_applied: node.last_applied(),
        role,
        ticks_capped,
        rng,
    };

    // Probe lease read readiness if LeaseBased and node is a leader.
    let probe_lease_served = if cfg.read_only == ReadOnly::LeaseBased && key.is_leader() {
        let probe_box = NodeBox { history: Arc::clone(&history), key: key.clone() };
        probe_box.probe_lease_read_ready(cfg)
    } else {
        false
    };

    StepOutput {
        next_box: NodeBox { history, key },
        effects,
        persistent,
        persistent_changed,
        read_ready_checks,
        probe_lease_served,
    }
}

/// Derive the exact next `RoleKey` (and `rng` when tracked) from `prev_key`,
/// `kind`, `effects`, and direct getters on the live `RaftNode`.
fn compute_role_and_rng(
    cfg: &Config,
    node: &RaftNode,
    prev: &NodeKey,
    new_persistent: &PersistentKey,
    kind: &OpKind,
    effects: &Effects,
) -> (RoleKey, Option<u64>) {
    let min_timeout = cfg.election_timeout.0;
    let lease_len = min_timeout / LEASE_DRIFT_FACTOR;
    let id = cfg.id;
    let eff_cfg = ConfigKey::from_config(&node.configuration());

    // Helper: advance RNG by `n` xorshift calls when randomized timeouts are active.
    let adv_rng = |n: u32| -> Option<u64> {
        let mut r = prev.rng?;
        for _ in 0..n {
            r = step_rng(r);
        }
        Some(r)
    };

    if node.is_follower() {
        let deadline_remaining = node.ticks_until_deadline();
        let leader = node.leader();
        let mut rng_calls = 0_u32;

        let contact_age = match (&prev.role, kind) {
            (RoleKey::Follower { contact_age, .. }, OpKind::Tick) => {
                (contact_age + 1).min(min_timeout)
            }
            (RoleKey::Follower { contact_age, .. }, OpKind::Step(msg)) => {
                // Did term update? Follower::step calls reset_deadline on higher term.
                if msg.term > prev.term()
                    && !matches!(msg.payload, PayloadKey::PreVoteRequest { .. })
                    && !(matches!(msg.payload, PayloadKey::VoteRequest { transfer: false, .. })
                        && *contact_age < min_timeout)
                {
                    rng_calls += 1;
                }
                // Did Follower process a leader-contacting RPC at >= current term?
                let is_leader_rpc = matches!(
                    msg.payload,
                    PayloadKey::AppendRequest { .. }
                        | PayloadKey::Heartbeat { .. }
                        | PayloadKey::ReadIndexRequest { .. }
                        | PayloadKey::InstallSnapshotRequest { .. }
                );
                if is_leader_rpc && msg.term >= prev.term() {
                    rng_calls += 1; // handle_* calls reset_deadline
                    0
                } else {
                    if matches!(msg.payload, PayloadKey::VoteRequest { .. })
                        && effects.messages.iter().any(|m| {
                            matches!(
                                m.payload,
                                Payload::VoteResponse(VoteResponse { granted: true })
                            )
                        })
                    {
                        rng_calls += 1; // handle_vote_request calls reset_deadline on grant
                    }
                    *contact_age
                }
            }
            (RoleKey::Follower { contact_age, .. }, _) => *contact_age,
            // Transitioned into Follower from PreCandidate / Candidate / Leader.
            (_, OpKind::Step(msg)) => {
                rng_calls += 1; // Follower::new / after_leader_contact
                let is_replayed_leader_rpc = matches!(
                    msg.payload,
                    PayloadKey::AppendRequest { .. }
                        | PayloadKey::InstallSnapshotRequest { .. }
                        | PayloadKey::Heartbeat { .. }
                );
                if is_replayed_leader_rpc {
                    rng_calls += 1; // replayed message resets deadline again
                    0
                } else {
                    if matches!(msg.payload, PayloadKey::VoteRequest { .. })
                        && effects.messages.iter().any(|m| {
                            matches!(
                                m.payload,
                                Payload::VoteResponse(VoteResponse { granted: true })
                            )
                        })
                    {
                        rng_calls += 1;
                    }
                    min_timeout
                }
            }
            (_, _) => {
                // Check-quorum stepdown or removed-leader stepdown -> Follower::new.
                rng_calls += 1;
                min_timeout
            }
        };

        return (RoleKey::Follower { leader, deadline_remaining, contact_age }, adv_rng(rng_calls));
    }

    if node.is_precandidate() {
        let deadline_remaining = node.ticks_until_deadline();
        let (pre_votes, rng_calls) = match (&prev.role, kind) {
            (RoleKey::PreCandidate { pre_votes, deadline_remaining: prev_rem }, OpKind::Tick) => {
                if *prev_rem <= 1 {
                    // Restarted pre-election -> fresh PreCandidate::new.
                    let mut set = BTreeSet::new();
                    if eff_cfg.is_voter(id) {
                        set.insert(id);
                    }
                    (set, 1)
                } else {
                    (pre_votes.clone(), 0)
                }
            }
            (RoleKey::PreCandidate { pre_votes, .. }, OpKind::Step(msg)) => {
                let mut set = pre_votes.clone();
                if let PayloadKey::PreVoteResponse { term, granted: true } = msg.payload
                    && msg.term <= prev.term()
                    && term == prev.term()
                {
                    set.insert(msg.from);
                }
                (set, 0)
            }
            (RoleKey::PreCandidate { pre_votes, .. }, _) => (pre_votes.clone(), 0),
            (_, _) => {
                let mut set = BTreeSet::new();
                if eff_cfg.is_voter(id) {
                    set.insert(id);
                }
                (set, 1)
            }
        };
        return (RoleKey::PreCandidate { pre_votes, deadline_remaining }, adv_rng(rng_calls));
    }

    if node.is_candidate() {
        let deadline_remaining = node.ticks_until_deadline();
        let next_ticks_capped = match kind {
            OpKind::Tick => (prev.ticks_capped + 1).min(min_timeout),
            _ => prev.ticks_capped,
        };
        let (votes, contact_age, rng_calls) = match (&prev.role, kind) {
            (
                RoleKey::Candidate { votes, deadline_remaining: prev_rem, contact_age },
                OpKind::Tick,
            ) => {
                let next_age = (contact_age + 1).min(min_timeout);
                if next_age < min_timeout {
                    // `Candidate::handle_tick` defers restart while recently_heard_from_leader.
                    (votes.clone(), next_age, 1)
                } else if *prev_rem <= 1 {
                    let mut set = BTreeSet::new();
                    if eff_cfg.is_voter(id) {
                        set.insert(id);
                    }
                    (set, next_ticks_capped, 1)
                } else {
                    (votes.clone(), next_age, 0)
                }
            }
            (RoleKey::Candidate { votes, contact_age, .. }, OpKind::Step(msg)) => {
                let mut set = votes.clone();
                if let PayloadKey::VoteResponse { granted: true } = msg.payload
                    && msg.term == prev.term()
                {
                    set.insert(msg.from);
                }
                (set, *contact_age, 0)
            }
            (RoleKey::Candidate { votes, contact_age, .. }, _) => (votes.clone(), *contact_age, 0),
            (RoleKey::Follower { .. }, OpKind::Tick) if cfg.prevote => {
                let mut set = BTreeSet::new();
                if eff_cfg.is_voter(id) {
                    set.insert(id);
                }
                (set, next_ticks_capped, 2)
            }
            (_, _) => {
                let mut set = BTreeSet::new();
                if eff_cfg.is_voter(id) {
                    set.insert(id);
                }
                (set, next_ticks_capped, 1)
            }
        };
        return (RoleKey::Candidate { votes, deadline_remaining, contact_age }, adv_rng(rng_calls));
    }

    // Leader role.
    let heartbeat_remaining = node.ticks_until_deadline();
    let has_timeout_now = effects.messages.iter().any(|m| matches!(m.payload, Payload::TimeoutNow));

    if let RoleKey::Leader(prev_leader) = &prev.role {
        let mut progress = prev_leader.progress.clone();
        let prev_hb_rem = &prev_leader.heartbeat_remaining;
        let mut next_read_id = prev_leader.next_read_id;
        let mut pending_read_index = prev_leader.pending_read_index.clone();
        let mut confirmed_round = prev_leader.confirmed_round;
        let mut lease_remaining = prev_leader.lease_remaining;
        let mut lease_fenced = prev_leader.lease_fenced || has_timeout_now;
        let mut active = prev_leader.active.clone();
        let mut quorum_remaining = prev_leader.quorum_remaining;
        let mut transfer = prev_leader.transfer.clone();

        // Ensure all members of the current effective config exist in progress.
        let last_index = new_persistent.log.last_index();
        for member in eff_cfg.all_nodes() {
            progress.entry(member).or_insert_with(|| ProgressKey::new(last_index + 1));
        }

        // Apply op-specific transitions BEFORE applying outgoing effects.
        match kind {
            OpKind::Tick => {
                lease_remaining = lease_remaining.saturating_sub(1);
                if let Some(pending) = &mut pending_read_index {
                    pending.age = (pending.age + 1).min(lease_len + 1);
                }
                if let Some(tr) = &mut transfer {
                    tr.remaining = tr.remaining.saturating_sub(1);
                    if tr.remaining == 0 {
                        transfer = None;
                    }
                }
                if cfg.check_quorum {
                    quorum_remaining = quorum_remaining.saturating_sub(1);
                    if quorum_remaining == 0 {
                        active.clear();
                        quorum_remaining = min_timeout;
                    }
                }
                // Heartbeat deadline elapsed -> unpause all Probe peers.
                if *prev_hb_rem <= 1 {
                    for p in progress.values_mut() {
                        if let ProgressStateKey::Probe { paused } = &mut p.state {
                            *paused = false;
                        }
                    }
                    // Single-voter LeaseBased heartbeat_reads confirms immediately with 0 msgs.
                    if pending_read_index.is_none()
                        && cfg.read_only == ReadOnly::LeaseBased
                        && eff_cfg.has_quorum(|v| v == id)
                        && !effects
                            .messages
                            .iter()
                            .any(|m| matches!(m.payload, Payload::ReadIndexRequest(_)))
                        && node_has_current_term_commit(new_persistent, node.commit_index())
                    {
                        confirmed_round = confirmed_round.max(next_read_id);
                        next_read_id += 1;
                        lease_remaining = lease_len;
                    }
                }
            }
            OpKind::Step(msg) => {
                if msg.term == prev.term()
                    && !matches!(msg.payload, PayloadKey::PreVoteRequest { .. })
                {
                    active.insert(msg.from);
                }
                if msg.term == prev.term() {
                    match &msg.payload {
                        PayloadKey::AppendResponse { success, last_log_index }
                            if eff_cfg.is_member(msg.from) =>
                        {
                            if let Some(p) = progress.get_mut(&msg.from) {
                                if *success {
                                    p.match_index = p.match_index.max(*last_log_index);
                                    p.next_index = p.next_index.max(p.match_index + 1);
                                    match &mut p.state {
                                        ProgressStateKey::Replicate { inflight } => {
                                            let mi = p.match_index;
                                            inflight.retain(|&last| last > mi);
                                        }
                                        ProgressStateKey::Probe { .. } if cfg.pipelining => {
                                            p.state = ProgressStateKey::Replicate {
                                                inflight: VecDeque::new(),
                                            };
                                        }
                                        ProgressStateKey::Probe { .. } => {
                                            p.state = ProgressStateKey::Probe { paused: false };
                                        }
                                        ProgressStateKey::Snapshot { index }
                                            if p.match_index >= *index =>
                                        {
                                            p.state = ProgressStateKey::Probe { paused: false };
                                        }
                                        ProgressStateKey::Snapshot { .. } => {}
                                    }
                                } else if !matches!(p.state, ProgressStateKey::Snapshot { .. }) {
                                    p.next_index = (*last_log_index + 1).max(p.match_index + 1);
                                    p.state = ProgressStateKey::Probe { paused: false };
                                }
                            }
                        }
                        PayloadKey::InstallSnapshotResponse { success, last_included_index }
                            if eff_cfg.is_member(msg.from) =>
                        {
                            if let Some(p) = progress.get_mut(&msg.from) {
                                if *success {
                                    p.match_index = p.match_index.max(*last_included_index);
                                }
                                p.next_index = p.match_index + 1;
                                p.state = ProgressStateKey::Probe { paused: false };
                            }
                        }
                        PayloadKey::ReadIndexResponse { id: rid, read_index } => {
                            if let Some(pending) = &mut pending_read_index
                                && pending.configuration.is_voter(msg.from)
                                && pending.id == *rid
                                && pending.read_index == *read_index
                            {
                                pending.acks.insert(msg.from);
                                if pending.configuration.has_quorum(|v| pending.acks.contains(&v)) {
                                    let done_id = pending.id;
                                    let done_age = pending.age;
                                    pending_read_index = None;
                                    confirmed_round = confirmed_round.max(done_id);
                                    lease_remaining = lease_len.saturating_sub(done_age);
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            OpKind::RequestReadIndex(read_key) => {
                if effects.messages.is_empty() && read_key.round > confirmed_round {
                    // Single-voter immediate quorum confirmation.
                    confirmed_round = read_key.round;
                    next_read_id = next_read_id.max(read_key.round + 1);
                    lease_remaining = lease_len;
                }
            }
            OpKind::TransferLeadership(target) => {
                transfer = Some(TransferShadow {
                    target: *target,
                    remaining: cfg.election_timeout.1,
                    timeout_now_sent: has_timeout_now,
                });
            }
            OpKind::ReportSnapshot(to, outcome) => {
                if let Some(p) = progress.get_mut(to)
                    && let ProgressStateKey::Snapshot { index } = p.state
                {
                    if *outcome == SnapshotOutcome::Delivered {
                        p.next_index = p.next_index.max(p.match_index + 1).max(index + 1);
                    }
                    p.state = ProgressStateKey::Probe { paused: true };
                }
            }
            OpKind::Propose
            | OpKind::ProposeConfigChange
            | OpKind::DiskWriteComplete
            | OpKind::Compact
            | OpKind::Other => {}
        }

        // Apply outgoing effects from `send_append_to`, `start_read_index`, `timeout_now`.
        apply_leader_effects(
            id,
            &eff_cfg,
            effects,
            &mut progress,
            &mut next_read_id,
            &mut pending_read_index,
            &mut lease_fenced,
            &mut transfer,
        );

        // Always synchronize `match_index` directly from the live `RaftNode`.
        for (&member, p) in &mut progress {
            if let Some(mi) = node.match_index(member) {
                p.match_index = mi;
            }
        }

        (
            RoleKey::Leader(Box::new(LeaderKey {
                progress,
                heartbeat_remaining,
                next_read_id,
                pending_read_index,
                confirmed_round,
                lease_remaining,
                lease_fenced,
                active,
                quorum_remaining,
                transfer,
            })),
            prev.rng,
        )
    } else {
        // Newly transitioned to Leader via `Leader::new`.
        let last_index = new_persistent.log.last_index();
        let mut progress: BTreeMap<NodeId, ProgressKey> = eff_cfg
            .all_nodes()
            .into_iter()
            .map(|member| {
                let mut p = ProgressKey::new(last_index);
                if let Some(mi) = node.match_index(member) {
                    p.match_index = mi;
                }
                (member, p)
            })
            .collect();
        let mut next_read_id = 1_u64;
        let mut pending_read_index = None;
        let mut lease_fenced = has_timeout_now;
        let mut transfer = None;
        apply_leader_effects(
            id,
            &eff_cfg,
            effects,
            &mut progress,
            &mut next_read_id,
            &mut pending_read_index,
            &mut lease_fenced,
            &mut transfer,
        );

        // Single-node election may have consumed RNG inside PreCandidate/Candidate::new.
        let rng_calls = match (&prev.role, kind) {
            (RoleKey::Follower { .. }, OpKind::Tick) if cfg.prevote => 2,
            (RoleKey::Follower { .. }, OpKind::Tick) | (RoleKey::PreCandidate { .. }, _) => 1,
            _ => 0,
        };
        (
            RoleKey::Leader(Box::new(LeaderKey {
                progress,
                heartbeat_remaining,
                next_read_id,
                pending_read_index,
                confirmed_round: 0,
                lease_remaining: 0,
                lease_fenced,
                active: BTreeSet::new(),
                quorum_remaining: min_timeout,
                transfer,
            })),
            adv_rng(rng_calls),
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_leader_effects(
    id: NodeId,
    eff_cfg: &ConfigKey,
    effects: &Effects,
    progress: &mut BTreeMap<NodeId, ProgressKey>,
    next_read_id: &mut u64,
    pending_read_index: &mut Option<PendingReadShadow>,
    lease_fenced: &mut bool,
    transfer: &mut Option<TransferShadow>,
) {
    for snap in &effects.send_snapshots {
        if let Some(p) = progress.get_mut(&snap.to) {
            p.state = ProgressStateKey::Snapshot { index: snap.meta.index };
        }
    }
    for msg in &effects.messages {
        match &msg.payload {
            Payload::AppendRequest(req) => {
                if let Some(p) = progress.get_mut(&msg.to) {
                    match &mut p.state {
                        ProgressStateKey::Probe { paused } => *paused = true,
                        ProgressStateKey::Replicate { inflight } => {
                            if let Some(last) = req.entries.last() {
                                inflight.push_back(last.index);
                                p.next_index = last.index + 1;
                            }
                        }
                        ProgressStateKey::Snapshot { .. } => {}
                    }
                }
            }
            Payload::ReadIndexRequest(req) => {
                let is_new = pending_read_index.as_ref().is_none_or(|p| p.id != req.id);
                if is_new {
                    *pending_read_index = Some(PendingReadShadow {
                        id: req.id,
                        read_index: req.read_index,
                        configuration: eff_cfg.clone(),
                        acks: BTreeSet::from([id]),
                        age: 0,
                    });
                    *next_read_id = (*next_read_id).max(req.id + 1);
                }
            }
            Payload::TimeoutNow => {
                *lease_fenced = true;
                if let Some(tr) = transfer {
                    tr.timeout_now_sent = true;
                }
            }
            _ => {}
        }
    }
}

fn node_has_current_term_commit(persistent: &PersistentKey, commit_index: LogIndex) -> bool {
    let term = persistent.term;
    for idx in (1..=commit_index).rev() {
        let t = persistent.log.term_at(idx);
        if t == term {
            return true;
        }
        if t < term {
            break;
        }
    }
    false
}
