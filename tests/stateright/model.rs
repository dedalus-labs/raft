//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Stateright [`Model`] wrapping the real [`dedalus_raft::RaftNode`] state machine.
//!
//! Every transition delegates directly to `RaftNode`'s public API (`tick`, `step`,
//! `propose`, `propose_config_change`, `request_read_index`, `read_index_ready`,
//! `transfer_leadership`, `disk_write_complete`, `compact`, `report_snapshot`,
//! `advance`, `RaftNode::restore`) — no protocol logic is reimplemented here.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use dedalus_raft::raft::{
    Config, InstallSnapshotRequest, Message, Payload, Persistent, ReadOnly, SnapshotOutcome,
};
use dedalus_raft::{
    CompactError, ConfigChangeError, LogIndex, NodeId, ProposeError, ReadIndexError, Term,
};
use stateright::semantics::register::{Register, RegisterOp, RegisterRet};
use stateright::semantics::{ConsistencyTester, LinearizabilityTester};
use stateright::{Model, Property};

use super::node::{
    ConfigChangeKey, ConfigKey, EntryKey, EntryPayloadKey, ModelMsg, NodeBox, PayloadKey,
    PersistentKey, ProgressStateKey, ReadIndexKey, RoleKey, StepOutput,
};

// ---------------------------------------------------------------------------
// Configuration types
// ---------------------------------------------------------------------------

/// How clocks advance across nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClockMode {
    /// Each node can independently jump straight to its next deadline
    /// (`ticks_until_deadline().max(1)` ticks in one action). Models arbitrary
    /// asynchronous timeouts without wasting search depth on idle ticks.
    AsyncTimeout,
    /// All live nodes advance by 1 tick simultaneously (1:1 synchronized
    /// clocks, as assumed by `tests/simulation.rs::raft_lease_safety`).
    Lockstep,
    /// Each global time step advances every live node by 1 or 2 ticks
    /// simultaneously, modeling the `LEASE_DRIFT_FACTOR = 2` bound of §6.4.1.
    BoundedDrift2x,
}

/// Which membership changes actions may propose.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MembershipMode {
    None,
    /// Single-server changes (`AddLearner`, `AddVoter`, `RemoveVoter`) over 4 nodes.
    SingleServer,
    /// Multi-voter `SetMembers` entering joint consensus `C_{old,new}` -> `C_new`.
    JointConsensus,
    /// Both single-server and joint-consensus membership changes.
    Both,
}

/// Selects feature-specific `sometimes` witnesses expected to be reachable in a
/// configuration. All applicable `always` safety properties are always checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PropertyProfile {
    CoreExhaustive,
    Core,
    CoreNoPreVote,
    LinearizableSafe,
    LeaseLockstep,
    LeaseBoundedDrift,
    LeaseUnboundedDrift,
    Transfer,
    MembershipSingle,
    MembershipJoint,
    MembershipLease,
    Snapshots,
    PreVoteCheckQuorum,
    SplitVote,
}

/// Complete, explicit bounds and flags for one model-checking configuration.
#[derive(Clone, Debug)]
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct ModelCfg {
    pub(crate) name: &'static str,
    pub(crate) num_nodes: usize,
    /// Initial voters (subset of `1..=num_nodes`).
    pub(crate) initial_voters: Vec<NodeId>,
    pub(crate) election_timeout: (u64, u64),
    pub(crate) heartbeat_interval: u64,
    pub(crate) prevote: bool,
    pub(crate) check_quorum: bool,
    pub(crate) parallel_disk_write: bool,
    pub(crate) pipelining: bool,
    pub(crate) read_only: ReadOnly,
    pub(crate) clock_mode: ClockMode,
    /// Maximum number of explicit message duplications (`Action::Duplicate`).
    /// Message reordering and loss are always modeled exhaustively via the
    /// unordered bag network (any message can be delivered in any order or
    /// left undelivered).
    pub(crate) max_dups: u8,
    pub(crate) max_term: Term,
    pub(crate) max_ticks: u64,
    pub(crate) max_network_msgs: usize,
    pub(crate) max_proposals: u8,
    pub(crate) max_reads: u8,
    pub(crate) max_crashes: u8,
    pub(crate) max_concurrent_crashes: usize,
    pub(crate) enable_transfers: bool,
    pub(crate) max_transfers: u8,
    pub(crate) enable_snapshots: bool,
    pub(crate) max_compacts: u8,
    pub(crate) membership_mode: MembershipMode,
    pub(crate) max_config_changes: u8,
    pub(crate) enable_partitions: bool,
    pub(crate) max_partitions: u8,
    pub(crate) linearizability_clients: bool,
    pub(crate) profile: PropertyProfile,
}

impl ModelCfg {
    pub(crate) fn node_config(&self, id: NodeId) -> Config {
        Config::new(id)
            .with_election_timeout(self.election_timeout.0, self.election_timeout.1)
            .with_heartbeat_interval(self.heartbeat_interval)
            .with_prevote(self.prevote)
            .with_check_quorum(self.check_quorum)
            .with_parallel_disk_write(self.parallel_disk_write)
            .with_pipelining(self.pipelining)
            .with_read_only(self.read_only)
    }

    pub(crate) fn node_id(index: usize) -> NodeId {
        NodeId(index as u64 + 1)
    }

    pub(crate) fn node_index(id: NodeId) -> usize {
        usize::try_from(id.0.saturating_sub(1)).unwrap_or(0)
    }

    /// Return all named configurations covered by the verification suite.
    pub(crate) fn all_configs() -> Vec<Self> {
        vec![
            Self::core_3node_exhaustive(),
            Self::core_3node(),
            Self::core_3node_deep(),
            Self::core_3node_no_prevote(),
            Self::linearizable_safe(),
            Self::lease_lockstep(),
            Self::lease_bounded_drift(),
            Self::lease_unbounded_drift(),
            Self::transfer_3node(),
            Self::membership_4node_single(),
            Self::membership_4node_joint(),
            Self::membership_lease_4node(),
            Self::snapshots_3node(),
            Self::prevote_check_quorum(),
            Self::split_vote_3node(),
        ]
    }

    pub(crate) fn by_name(name: &str) -> Option<Self> {
        Self::all_configs().into_iter().find(|c| c.name == name)
    }

    /// Tightly bounded 3-node Raft configuration sized for 100% exhaustive BFS
    /// (`exhausted = true`): 2 terms, 2 timeouts, 1 proposal, 5-message network
    /// budget, and linearizability checking across all message reorderings and losses.
    pub(crate) fn core_3node_exhaustive() -> Self {
        Self {
            name: "core_3node_exhaustive",
            num_nodes: 3,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: false,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::Safe,
            clock_mode: ClockMode::AsyncTimeout,
            max_dups: 0,
            max_term: 2,
            max_ticks: 2,
            max_network_msgs: 5,
            max_proposals: 1,
            max_reads: 0,
            max_crashes: 0,
            max_concurrent_crashes: 0,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::None,
            max_config_changes: 0,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: true,
            profile: PropertyProfile::CoreExhaustive,
        }
    }

    /// Core 3-node safety & liveness with `PreVote`, check-quorum, parallel disk
    /// write, pipelining, crashes, restarts, proposals, and Safe reads.
    pub(crate) fn core_3node() -> Self {
        Self {
            name: "core_3node",
            num_nodes: 3,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: true,
            pipelining: true,
            read_only: ReadOnly::Safe,
            clock_mode: ClockMode::AsyncTimeout,
            max_dups: 1,
            max_term: 2,
            max_ticks: 4,
            max_network_msgs: 12,
            max_proposals: 2,
            max_reads: 1,
            max_crashes: 1,
            max_concurrent_crashes: 1,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::None,
            max_config_changes: 0,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: true,
            profile: PropertyProfile::Core,
        }
    }

    /// Deeper 3-node search (3 terms, 2 crashes, 2 proposals, 1 read, 1 dup).
    pub(crate) fn core_3node_deep() -> Self {
        Self {
            name: "core_3node_deep",
            max_term: 3,
            max_ticks: 6,
            max_network_msgs: 16,
            max_crashes: 2,
            ..Self::core_3node()
        }
    }

    /// 3-node Raft with `PreVote`, parallel disk write, and pipelining disabled.
    pub(crate) fn core_3node_no_prevote() -> Self {
        Self {
            name: "core_3node_no_prevote",
            prevote: false,
            parallel_disk_write: false,
            pipelining: false,
            max_dups: 1,
            max_term: 2,
            max_ticks: 4,
            max_proposals: 2,
            max_reads: 1,
            max_crashes: 1,
            profile: PropertyProfile::CoreNoPreVote,
            ..Self::core_3node()
        }
    }

    /// 3-node linearizable register under `ReadOnly::Safe` with 2 concurrent
    /// client writes and 2 linearizable reads across failovers and crashes.
    pub(crate) fn linearizable_safe() -> Self {
        Self {
            name: "linearizable_safe",
            num_nodes: 3,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::Safe,
            clock_mode: ClockMode::AsyncTimeout,
            max_dups: 1,
            max_term: 2,
            max_ticks: 4,
            max_network_msgs: 12,
            max_proposals: 2,
            max_reads: 2,
            max_crashes: 1,
            max_concurrent_crashes: 1,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::None,
            max_config_changes: 0,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: true,
            profile: PropertyProfile::LinearizableSafe,
        }
    }

    /// 3-node `ReadOnly::LeaseBased` under lockstep clocks with crashes/restarts
    /// inside a lease, leadership transfer, delayed `TimeoutNow`, and `LinearizabilityTester`.
    pub(crate) fn lease_lockstep() -> Self {
        Self {
            name: "lease_lockstep",
            num_nodes: 3,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::LeaseBased,
            clock_mode: ClockMode::Lockstep,
            max_dups: 0,
            max_term: 2,
            max_ticks: 7,
            max_network_msgs: 12,
            max_proposals: 1,
            max_reads: 2,
            max_crashes: 1,
            max_concurrent_crashes: 1,
            enable_transfers: true,
            max_transfers: 1,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::None,
            max_config_changes: 0,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: true,
            profile: PropertyProfile::LeaseLockstep,
        }
    }

    /// 3-node `ReadOnly::LeaseBased` under bounded 2:1 clock drift (matching
    /// `LEASE_DRIFT_FACTOR = 2` in `src/raft/leader/read.rs`).
    pub(crate) fn lease_bounded_drift() -> Self {
        Self {
            name: "lease_bounded_drift",
            election_timeout: (4, 5),
            heartbeat_interval: 2,
            clock_mode: ClockMode::BoundedDrift2x,
            max_dups: 0,
            max_ticks: 8,
            max_network_msgs: 14,
            max_reads: 2,
            max_crashes: 1,
            enable_transfers: true,
            max_transfers: 1,
            profile: PropertyProfile::LeaseBoundedDrift,
            ..Self::lease_lockstep()
        }
    }

    /// 3-node `ReadOnly::LeaseBased` with UNBOUNDED independent clock advancement.
    /// Deliberately violates the documented bounded-drift assumption (§6.4.1)
    /// to verify Stateright produces the expected stale-lease counterexample.
    pub(crate) fn lease_unbounded_drift() -> Self {
        Self {
            name: "lease_unbounded_drift",
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: false,
            clock_mode: ClockMode::AsyncTimeout,
            max_dups: 0,
            max_term: 2,
            max_ticks: 2,
            max_network_msgs: 6,
            max_proposals: 0,
            max_reads: 2,
            max_crashes: 0,
            max_concurrent_crashes: 0,
            enable_transfers: false,
            max_transfers: 0,
            profile: PropertyProfile::LeaseUnboundedDrift,
            ..Self::lease_lockstep()
        }
    }

    /// 3-node leadership transfer (`§3.10`): transfer initiation, rejection of
    /// proposals during transfer, catch-up before `TimeoutNow`, delayed replay
    /// of `TimeoutNow`, transfer timeout abort, and lease fencing.
    pub(crate) fn transfer_3node() -> Self {
        Self {
            name: "transfer_3node",
            num_nodes: 3,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::LeaseBased,
            clock_mode: ClockMode::Lockstep,
            max_dups: 1,
            max_term: 2,
            max_ticks: 8,
            max_network_msgs: 8,
            max_proposals: 2,
            max_reads: 1,
            max_crashes: 0,
            max_concurrent_crashes: 0,
            enable_transfers: true,
            max_transfers: 1,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::None,
            max_config_changes: 0,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: true,
            profile: PropertyProfile::Transfer,
        }
    }

    /// 4-node single-server membership changes (`§4.1`, `§4.2`, Ongaro July
    /// 2015 disjoint-quorum fix): starts with voters `{1, 2, 3}` and node 4
    /// outside the cluster, allowing `AddLearner(4)`, `AddVoter(4)`, and
    /// `RemoveVoter` (including removing the leader).
    pub(crate) fn membership_4node_single() -> Self {
        Self {
            name: "membership_4node_single",
            num_nodes: 4,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::Safe,
            clock_mode: ClockMode::AsyncTimeout,
            max_dups: 0,
            max_term: 2,
            max_ticks: 4,
            max_network_msgs: 14,
            max_proposals: 1,
            max_reads: 0,
            max_crashes: 1,
            max_concurrent_crashes: 1,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::SingleServer,
            max_config_changes: 2,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: false,
            profile: PropertyProfile::MembershipSingle,
        }
    }

    /// 4-node joint consensus (`§4.3`): starts with voters `{1, 2, 3}`, allows
    /// `SetMembers` to `{2, 3, 4}` or `{1, 3, 4}` (entering `C_{old,new}` and
    /// auto-appending `C_new`), with concurrent proposals, reads, and elections.
    pub(crate) fn membership_4node_joint() -> Self {
        Self {
            name: "membership_4node_joint",
            num_nodes: 4,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::Safe,
            clock_mode: ClockMode::AsyncTimeout,
            max_dups: 0,
            max_term: 2,
            max_ticks: 4,
            max_network_msgs: 14,
            max_proposals: 1,
            max_reads: 1,
            max_crashes: 0,
            max_concurrent_crashes: 0,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::JointConsensus,
            max_config_changes: 1,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: false,
            profile: PropertyProfile::MembershipJoint,
        }
    }

    /// 4-node membership changes combined with `ReadOnly::LeaseBased` under
    /// lockstep clocks: probes interaction between `PendingReadIndex.configuration`,
    /// leases, and reconfiguration.
    pub(crate) fn membership_lease_4node() -> Self {
        Self {
            name: "membership_lease_4node",
            num_nodes: 4,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (4, 5),
            heartbeat_interval: 2,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::LeaseBased,
            clock_mode: ClockMode::Lockstep,
            max_dups: 0,
            max_term: 2,
            max_ticks: 10,
            max_network_msgs: 14,
            max_proposals: 1,
            max_reads: 2,
            max_crashes: 0,
            max_concurrent_crashes: 0,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::Both,
            max_config_changes: 2,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: true,
            profile: PropertyProfile::MembershipLease,
        }
    }

    /// 3-node log compaction and snapshot installation (`Chapter 5`, Fig. 5.3):
    /// `compact`, `SendSnapshot`, `InstallSnapshotRequest`, `SnapshotOutcome::Failed`,
    /// slow-snapshot heartbeats, and crash/restart from compacted disk.
    pub(crate) fn snapshots_3node() -> Self {
        Self {
            name: "snapshots_3node",
            num_nodes: 3,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::Safe,
            clock_mode: ClockMode::AsyncTimeout,
            max_dups: 0,
            max_term: 2,
            max_ticks: 5,
            max_network_msgs: 12,
            max_proposals: 2,
            max_reads: 0,
            max_crashes: 1,
            max_concurrent_crashes: 1,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: true,
            max_compacts: 2,
            membership_mode: MembershipMode::None,
            max_config_changes: 0,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: false,
            profile: PropertyProfile::Snapshots,
        }
    }

    /// 3-node partition model for `PreVote` (§9.6, §4.2.3) and check-quorum (§6.2).
    pub(crate) fn prevote_check_quorum() -> Self {
        Self {
            name: "prevote_check_quorum",
            num_nodes: 3,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 3),
            heartbeat_interval: 1,
            prevote: true,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: true,
            read_only: ReadOnly::Safe,
            clock_mode: ClockMode::Lockstep,
            max_dups: 0,
            max_term: 2,
            max_ticks: 6,
            max_network_msgs: 10,
            max_proposals: 0,
            max_reads: 0,
            max_crashes: 0,
            max_concurrent_crashes: 0,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::None,
            max_config_changes: 0,
            enable_partitions: true,
            max_partitions: 1,
            linearizability_clients: false,
            profile: PropertyProfile::PreVoteCheckQuorum,
        }
    }

    /// 3-node split-vote recovery with randomized election timeout range `(2, 4)` (§3.4).
    pub(crate) fn split_vote_3node() -> Self {
        Self {
            name: "split_vote_3node",
            num_nodes: 3,
            initial_voters: vec![NodeId(1), NodeId(2), NodeId(3)],
            election_timeout: (2, 4),
            heartbeat_interval: 1,
            prevote: false,
            check_quorum: true,
            parallel_disk_write: false,
            pipelining: false,
            read_only: ReadOnly::Safe,
            clock_mode: ClockMode::Lockstep,
            max_dups: 0,
            max_term: 2,
            max_ticks: 6,
            max_network_msgs: 8,
            max_proposals: 0,
            max_reads: 0,
            max_crashes: 0,
            max_concurrent_crashes: 0,
            enable_transfers: false,
            max_transfers: 0,
            enable_snapshots: false,
            max_compacts: 0,
            membership_mode: MembershipMode::None,
            max_config_changes: 0,
            enable_partitions: false,
            max_partitions: 0,
            linearizability_clients: false,
            profile: PropertyProfile::SplitVote,
        }
    }
}

// ---------------------------------------------------------------------------
// Cluster state & compact auxiliary ghost state
// ---------------------------------------------------------------------------

/// Wrapper around durable `Persistent` storage whose `Hash`/`Eq` compares `PersistentKey`.
#[derive(Clone)]
pub(crate) struct DiskState {
    pub(crate) raw: Arc<Persistent>,
    pub(crate) key: PersistentKey,
}

impl std::fmt::Debug for DiskState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.key.fmt(f)
    }
}

impl PartialEq for DiskState {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for DiskState {}

impl Hash for DiskState {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key.hash(state);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct CommittedRecord {
    pub(crate) observed_in: Term,
    pub(crate) entry: EntryKey,
    pub(crate) config_at_index: ConfigKey,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PendingRead {
    pub(crate) node: usize,
    pub(crate) read: ReadIndexKey,
    pub(crate) floor: LogIndex,
    pub(crate) client: Option<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PendingWrite {
    pub(crate) client: u8,
    pub(crate) node: usize,
    pub(crate) term: Term,
    pub(crate) index: LogIndex,
    pub(crate) value: u8,
}

/// Compact bitset of latched safety-violation flags checked on every transition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct Violations(pub(crate) u32);

impl Violations {
    const ELECTION_SAFETY: u32 = 1 << 0;
    const LEADER_APPEND_ONLY: u32 = 1 << 1;
    const STATE_MACHINE_SAFETY: u32 = 1 << 2;
    const TERM_MONOTONICITY: u32 = 1 << 3;
    const SINGLE_VOTE_PER_TERM: u32 = 1 << 4;
    const COMMIT_BOUND: u32 = 1 << 5;
    const CURRENT_TERM_COMMIT_ONLY: u32 = 1 << 6;
    const PERSIST_FLAG: u32 = 1 << 7;
    const PARALLEL_DISK_WRITE: u32 = 1 << 8;
    const MSG_TO_SELF: u32 = 1 << 9;
    const MATCH_INDEX_MONOTONIC: u32 = 1 << 10;
    const SNAPSHOT_SAFETY: u32 = 1 << 11;
    const READ_INDEX_SAFETY: u32 = 1 << 12;
    const READ_BEFORE_TERM_COMMIT: u32 = 1 << 13;
    const LEASE_SAFETY: u32 = 1 << 14;
    const PREVOTE_TERM_INFLATION: u32 = 1 << 15;
    const LEADER_GRANTED_PREVOTE: u32 = 1 << 16;
    const RECENT_LEADER_GUARD: u32 = 1 << 17;
    const CHECK_QUORUM_STEPDOWN: u32 = 1 << 18;
    const CHECK_QUORUM_VOTE_GUARD: u32 = 1 << 19;
    const TRANSFER_RULES: u32 = 1 << 20;
    const CONFIG_BEFORE_TERM_COMMIT: u32 = 1 << 21;
    const LEARNER_PROMOTED_UNCAUGHT_UP: u32 = 1 << 22;
    const LEARNER_VOTED: u32 = 1 << 23;
    const REMOVED_LEADER_STAYED: u32 = 1 << 24;
    const COMPACT_UNAPPLIED: u32 = 1 << 25;
    const PREVOTE_CANDIDATE_TIMEOUT: u32 = 1 << 26;
    const STALE_LEADER_HINT_ON_NEW_TERM: u32 = 1 << 27;
    const PREVOTE_REQUEST_UPDATES_TERM: u32 = 1 << 28;

    fn set(&mut self, bit: u32) {
        self.0 |= bit;
    }

    fn has(self, bit: u32) -> bool {
        (self.0 & bit) != 0
    }
}

/// Compact bitset of latched liveness / coverage witnesses (`sometimes` properties).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct Witnesses(pub(crate) u32);

impl Witnesses {
    const LEADER_ELECTED: u32 = 1 << 0;
    const COMMAND_COMMITTED_ALL_VOTERS: u32 = 1 << 1;
    const FAILOVER_COMMITTED_NEW_TERM: u32 = 1 << 2;
    const SAFE_READ_COMPLETED: u32 = 1 << 3;
    const LINEARIZABLE_READ_SAW_WRITE: u32 = 1 << 4;
    const LEASE_READ_SERVED_WITHOUT_ROUND: u32 = 1 << 5;
    const RESTARTED_FOLLOWER_INSIDE_LEASE: u32 = 1 << 6;
    const TRANSFER_FENCED_LEASE: u32 = 1 << 7;
    const TRANSFER_COMPLETED: u32 = 1 << 8;
    const TRANSFER_ABORTED_AND_RESUMED: u32 = 1 << 9;
    const LEARNER_PROMOTED: u32 = 1 << 10;
    const VOTER_REMOVED: u32 = 1 << 11;
    const REMOVED_LEADER_STEPPED_DOWN: u32 = 1 << 12;
    const JOINT_CONSENSUS_ENTERED: u32 = 1 << 13;
    const JOINT_CONSENSUS_COMPLETED: u32 = 1 << 14;
    const LEADER_ELECTED_IN_JOINT: u32 = 1 << 15;
    const SNAPSHOT_INSTALLED: u32 = 1 << 16;
    const FAILED_SNAPSHOT_RETRIED: u32 = 1 << 17;
    const SLOW_SNAPSHOT_HEARTBEAT_SENT: u32 = 1 << 18;
    const ISOLATED_LEADER_STEPPED_DOWN: u32 = 1 << 19;
    const PARTITIONED_FOLLOWER_REJOINED_CLEANLY: u32 = 1 << 20;
    const PARALLEL_DISK_COMMITTED_BEFORE_SELF: u32 = 1 << 21;
    const RESTARTED_NODE_RECOVERED: u32 = 1 << 22;
    const SPLIT_VOTE_OBSERVED: u32 = 1 << 23;
    const SPLIT_VOTE_RECOVERED: u32 = 1 << 24;

    fn set(&mut self, bit: u32) {
        self.0 |= bit;
    }

    fn has(self, bit: u32) -> bool {
        (self.0 & bit) != 0
    }
}

#[derive(Clone, Debug, PartialEq, Hash)]
pub(crate) struct ClusterState {
    pub(crate) nodes: Vec<Option<NodeBox>>,
    pub(crate) disks: Vec<DiskState>,
    pub(crate) leading: Vec<bool>,
    pub(crate) unsynced: BTreeSet<usize>,
    /// Unordered network multiset (delivery removes one copy; bounded `Duplicate`
    /// adds a copy; loss is modeled by leaving a message undelivered).
    pub(crate) network: BTreeMap<ModelMsg, u8>,
    pub(crate) snapshots: BTreeSet<ModelMsg>,
    /// Partitioned minority node (all links to/from this node are cut).
    pub(crate) isolated: Option<usize>,
    pub(crate) isolated_term_at_cut: Term,
    pub(crate) isolated_leader_ticks: u64,
    pub(crate) isolated_was_leader: bool,
    pub(crate) leaders: BTreeMap<Term, NodeId>,
    pub(crate) committed: BTreeMap<LogIndex, CommittedRecord>,
    pub(crate) voted_in_term: Vec<BTreeMap<Term, NodeId>>,
    pub(crate) pending_reads: Vec<PendingRead>,
    pub(crate) pending_writes: Vec<PendingWrite>,
    /// Current state-machine register value per node (last applied Command byte).
    pub(crate) applied_value: Vec<u8>,
    pub(crate) linearizability: LinearizabilityTester<u8, Register<u8>>,
    /// Active transfer target, if a transfer is currently underway.
    pub(crate) transfer_started_term: Option<(usize, NodeId, Term)>,
    pub(crate) had_failed_snapshot: bool,
    pub(crate) ticks_taken: u64,
    pub(crate) dups_made: u8,
    pub(crate) proposals_made: u8,
    pub(crate) reads_made: u8,
    pub(crate) crashes_made: u8,
    pub(crate) transfers_made: u8,
    pub(crate) compacts_made: u8,
    pub(crate) config_changes_made: u8,
    pub(crate) partitions_made: u8,
    pub(crate) violations: Violations,
    pub(crate) witnesses: Witnesses,
}

// ---------------------------------------------------------------------------
// Actions
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Action {
    /// Jump node `0` straight to its next deadline (`ClockMode::AsyncTimeout`).
    Timeout(usize),
    /// Advance all live nodes by 1 tick simultaneously (`ClockMode::Lockstep`).
    TickAll,
    /// Advance all live nodes simultaneously: nodes whose bit in `fast_mask` is
    /// set tick twice, others tick once (`ClockMode::BoundedDrift2x`).
    TickDrift { fast_mask: u8 },
    /// Deliver one copy of an in-flight network message.
    Deliver(ModelMsg),
    /// Duplicate an in-flight network message (bounded by `max_dups`).
    Duplicate(ModelMsg),
    /// Complete a leader's pending parallel disk write (§10.2.1).
    CompleteDiskWrite(usize),
    /// Propose a register write `value` to a live leader.
    Propose { node: usize, value: u8 },
    /// Issue a linearizable read request to a live leader.
    RequestRead { node: usize },
    /// Crash a live node, discarding volatile state and unsynced leader writes.
    Crash(usize),
    /// Restart a crashed node from its durable `DiskState`.
    Restart(usize),
    /// Request leadership transfer from `node` to `target`.
    TransferLeadership { node: usize, target: NodeId },
    /// Propose a configuration change on `node`.
    ProposeConfigChange { node: usize, change: ConfigChangeKey },
    /// Compact a live node's log through `through` (applied index).
    Compact { node: usize, through: LogIndex },
    /// Deliver an in-flight snapshot transfer to its target follower and report `Delivered`.
    DeliverSnapshot(ModelMsg),
    /// Fail an in-flight snapshot transfer and report `Failed` to the leader.
    FailSnapshot(ModelMsg),
    /// Partition a single node from the rest of the cluster.
    Isolate(usize),
    /// Heal an active partition.
    HealPartition,
}

// ---------------------------------------------------------------------------
// Stateright Model implementation
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(crate) struct RaftModel {
    pub(crate) cfg: ModelCfg,
    node_configs: Vec<Config>,
}

impl RaftModel {
    pub(crate) fn new(cfg: ModelCfg) -> Self {
        let node_configs =
            (0..cfg.num_nodes).map(|i| cfg.node_config(ModelCfg::node_id(i))).collect();
        Self { cfg, node_configs }
    }

    fn node_cfg(&self, idx: usize) -> &Config {
        &self.node_configs[idx]
    }

    fn is_cut(state: &ClusterState, from: NodeId, to: NodeId) -> bool {
        let Some(iso) = state.isolated else { return false };
        let iso_id = ModelCfg::node_id(iso);
        from == iso_id || to == iso_id
    }

    fn network_push(&self, network: &mut BTreeMap<ModelMsg, u8>, msg: ModelMsg) {
        let total: usize = network.values().map(|&c| usize::from(c)).sum();
        if total >= self.cfg.max_network_msgs {
            return;
        }
        let entry = network.entry(msg).or_insert(0);
        if *entry < 2 {
            *entry += 1;
        }
    }

    fn network_pop(network: &mut BTreeMap<ModelMsg, u8>, msg: &ModelMsg) -> bool {
        let Some(count) = network.get_mut(msg) else {
            return false;
        };
        if *count <= 1 {
            network.remove(msg);
        } else {
            *count -= 1;
        }
        true
    }

    /// Record outgoing effects, persist durable state according to the sans-IO
    /// contract (persist-before-send, with leader parallel disk write), advance
    /// applied entries, update register state machine, and run all safety checks.
    #[allow(clippy::too_many_lines)]
    fn absorb(&self, state: &mut ClusterState, idx: usize, out: StepOutput, prev_box: &NodeBox) {
        let StepOutput {
            next_box,
            effects,
            persistent,
            persistent_changed,
            read_ready_checks,
            probe_lease_served,
        } = out;

        let prev_key = &prev_box.key;
        let prev_was_leader = prev_key.is_leader();

        // Persistence flag soundness: any mutation to `Persistent` MUST set `effects.persist`.
        if persistent_changed && !effects.persist {
            state.violations.set(Violations::PERSIST_FLAG);
        }

        let is_leader_now = next_box.key.is_leader();
        let node_id = ModelCfg::node_id(idx);
        let term = next_box.key.term();

        // 1-step inductive invariants comparing `prev_key` to `next_box.key`:
        // 1. Term monotonicity.
        if term < prev_key.term() {
            state.violations.set(Violations::TERM_MONOTONICITY);
        }
        // 2. Commit monotonicity, commit bound, and applied bound.
        let commit = next_box.key.commit_index;
        let prev_commit = prev_key.commit_index;
        if commit < prev_commit
            || commit > next_box.key.persistent.log.last_index()
            || next_box.key.last_applied > commit
        {
            state.violations.set(Violations::COMMIT_BOUND);
        }
        // 3. Snapshot index monotonicity.
        if next_box.key.persistent.log.snapshot_index < prev_key.persistent.log.snapshot_index {
            state.violations.set(Violations::SNAPSHOT_SAFETY);
        }
        // 4. Current-term commit rule (§3.6.2): leader advances commit only to current-term entry.
        if is_leader_now
            && commit > prev_commit
            && next_box.key.persistent.log.term_at(commit) != term
        {
            state.violations.set(Violations::CURRENT_TERM_COMMIT_ONLY);
        }
        // 5. Leader Append-Only (§3.5): within one term, leader never rewrites/deletes its log.
        if prev_was_leader && is_leader_now && prev_key.term() == term {
            let new_log = &next_box.key.persistent.log;
            for entry in
                prev_key.persistent.log.entries.iter().filter(|e| e.index > new_log.snapshot_index)
            {
                if new_log.get(entry.index) != Some(entry) {
                    state.violations.set(Violations::LEADER_APPEND_ONLY);
                }
            }
            // 6. Match-index monotonicity within leader's term.
            if let (RoleKey::Leader(prev_l), RoleKey::Leader(next_l)) =
                (&prev_key.role, &next_box.key.role)
            {
                for (&peer, prev_p) in &prev_l.progress {
                    let next_m = next_l.progress.get(&peer).map_or(0, |p| p.match_index);
                    if next_m < prev_p.match_index {
                        state.violations.set(Violations::MATCH_INDEX_MONOTONIC);
                    }
                }
            }
        }

        // Check `no_messages_to_self` and `TimeoutNow` preconditions.
        for msg in &effects.messages {
            if msg.from == msg.to {
                state.violations.set(Violations::MSG_TO_SELF);
            }
            if matches!(msg.payload, Payload::TimeoutNow) {
                if let Some(target_match) = next_box.key.match_index(msg.to)
                    && target_match < next_box.key.persistent.log.last_index()
                {
                    state.violations.set(Violations::TRANSFER_RULES);
                }
                if matches!(&next_box.key.role, RoleKey::Leader(l) if !l.lease_fenced) {
                    state.violations.set(Violations::TRANSFER_RULES);
                }
                if self.cfg.read_only == ReadOnly::LeaseBased {
                    state.witnesses.set(Witnesses::TRANSFER_FENCED_LEASE);
                }
            }
            if matches!(msg.payload, Payload::Heartbeat { .. })
                && let RoleKey::Leader(l) = &next_box.key.role
                && matches!(
                    l.progress.get(&msg.to).map(|p| &p.state),
                    Some(ProgressStateKey::Snapshot { .. })
                )
            {
                state.witnesses.set(Witnesses::SLOW_SNAPSHOT_HEARTBEAT_SENT);
            }
        }

        // Persist-before-send, except leader parallel disk write (§10.2.1).
        let parallel = self.cfg.parallel_disk_write && prev_was_leader && is_leader_now;
        state.leading[idx] = is_leader_now;
        if effects.persist && !parallel {
            state.disks[idx] =
                DiskState { raw: Arc::new(persistent), key: next_box.key.persistent.clone() };
        }
        if effects.persist && is_leader_now && self.cfg.parallel_disk_write {
            state.unsynced.insert(idx);
        }

        // Queue snapshot transfers.
        for snap in effects.send_snapshots {
            let msg = ModelMsg::from_message(&Message {
                from: node_id,
                to: snap.to,
                term,
                payload: Payload::InstallSnapshotRequest(InstallSnapshotRequest {
                    meta: snap.meta,
                }),
            });
            state.snapshots.insert(msg);
        }

        // Enqueue outgoing messages (dropping messages crossing an active partition).
        for msg in effects.messages {
            if Self::is_cut(state, msg.from, msg.to) {
                continue;
            }
            self.network_push(&mut state.network, ModelMsg::from_message(&msg));
        }

        // Update applied state-machine value from newly applied entries.
        let prev_applied = prev_key.last_applied;
        let new_applied = next_box.key.last_applied;
        if new_applied > prev_applied {
            if let Some(snap_meta) = effects.install_snapshot {
                state.applied_value[idx] =
                    committed_register_value(&state.committed, snap_meta.index);
                state.witnesses.set(Witnesses::SNAPSHOT_INSTALLED);
                if state.had_failed_snapshot {
                    state.witnesses.set(Witnesses::FAILED_SNAPSHOT_RETRIED);
                }
            }
            let start = prev_applied.max(next_box.key.persistent.log.snapshot_index) + 1;
            for at in start..=new_applied {
                if let Some(entry) = next_box.key.persistent.log.get(at)
                    && let EntryPayloadKey::Command(bytes) = &entry.payload
                    && let Some(&v) = bytes.first()
                {
                    state.applied_value[idx] = v;
                }
            }
        }

        // Install updated node box.
        state.nodes[idx] = Some(next_box);

        // Check `read_index_ready` completions for pending reads on `idx`.
        self.resolve_pending_reads(state, idx, &read_ready_checks);

        // Complete any pending linearizable writes that are now committed & applied on their leader.
        self.resolve_pending_writes(state);

        // Run per-node & cluster safety checks and witness updates.
        self.check_after_step(state, idx, prev_commit, probe_lease_served);
    }

    fn resolve_pending_reads(
        &self,
        state: &mut ClusterState,
        idx: usize,
        ready_map: &[(ReadIndexKey, bool)],
    ) {
        let Some(node) = state.nodes[idx].as_ref() else { return };
        let is_leader = node.key.is_leader();
        let node_term = node.key.term();
        let last_applied = node.key.last_applied;
        let current_val = state.applied_value[idx];

        let mut remaining = Vec::with_capacity(state.pending_reads.len());
        for pending in std::mem::take(&mut state.pending_reads) {
            if pending.node != idx {
                remaining.push(pending);
                continue;
            }
            if !is_leader || node_term != pending.read.term {
                continue;
            }
            let is_ready =
                ready_map.iter().find(|(r, _)| *r == pending.read).is_some_and(|(_, ok)| *ok);
            if !is_ready {
                remaining.push(pending);
                continue;
            }
            if pending.read.index < pending.floor || last_applied < pending.read.index {
                state.violations.set(Violations::READ_INDEX_SAFETY);
            }
            state.witnesses.set(Witnesses::SAFE_READ_COMPLETED);
            if let Some(client) = pending.client
                && self.cfg.linearizability_clients
            {
                let _ = state.linearizability.on_return(client, RegisterRet::ReadOk(current_val));
                if current_val != 0 {
                    state.witnesses.set(Witnesses::LINEARIZABLE_READ_SAW_WRITE);
                }
            }
        }
        state.pending_reads = remaining;
    }

    fn resolve_pending_writes(&self, state: &mut ClusterState) {
        if !self.cfg.linearizability_clients || state.pending_writes.is_empty() {
            return;
        }
        let mut remaining = Vec::with_capacity(state.pending_writes.len());
        for pw in std::mem::take(&mut state.pending_writes) {
            let Some(node) = state.nodes[pw.node].as_ref() else {
                continue;
            };
            if !node.key.is_leader() || node.key.term() != pw.term {
                continue;
            }
            if node.key.last_applied >= pw.index {
                let _ = state.linearizability.on_return(pw.client, RegisterRet::WriteOk);
            } else {
                remaining.push(pw);
            }
        }
        state.pending_writes = remaining;
    }

    /// Run cluster-level safety checks and witness updates after `idx` stepped.
    #[allow(clippy::too_many_lines)]
    fn check_after_step(
        &self,
        state: &mut ClusterState,
        idx: usize,
        prev_commit: LogIndex,
        probe_lease_served: bool,
    ) {
        let Some(node) = state.nodes[idx].as_ref() else { return };
        let key = &node.key;
        let id = ModelCfg::node_id(idx);
        let term = key.term();
        let log = &key.persistent.log;

        // Single vote per term (across process lifetime and restarts).
        if let Some(voted) = key.persistent.voted_for {
            match state.voted_in_term[idx].get(&term) {
                Some(&prev) if prev != voted => {
                    state.violations.set(Violations::SINGLE_VOTE_PER_TERM);
                }
                None => {
                    state.voted_in_term[idx].insert(term, voted);
                }
                Some(_) => {}
            }
        }

        // Learners must never vote for themselves as Candidate or PreCandidate.
        if (key.is_candidate() || key.is_precandidate()) && !key.effective_config().is_voter(id) {
            match &key.role {
                RoleKey::Candidate { votes, .. } if votes.contains(&id) => {
                    state.violations.set(Violations::LEARNER_VOTED);
                }
                RoleKey::PreCandidate { pre_votes, .. } if pre_votes.contains(&id) => {
                    state.violations.set(Violations::LEARNER_VOTED);
                }
                _ => {}
            }
        }

        // State Machine Safety: record every newly committed entry and check agreement.
        let commit = key.commit_index;
        let start = prev_commit.max(log.snapshot_index) + 1;
        for at in start..=commit {
            if let Some(entry) = log.get(at) {
                let cfg_at = log.config_at(at).unwrap_or(&key.persistent.bootstrap_config).clone();
                match state.committed.get(&at) {
                    Some(seen) => {
                        if seen.entry != *entry {
                            state.violations.set(Violations::STATE_MACHINE_SAFETY);
                        }
                    }
                    None => {
                        state.committed.insert(
                            at,
                            CommittedRecord {
                                observed_in: term,
                                entry: entry.clone(),
                                config_at_index: cfg_at,
                            },
                        );
                    }
                }
                if let EntryPayloadKey::Config(ref cfg) = entry.payload {
                    if cfg.is_joint() {
                        state.witnesses.set(Witnesses::JOINT_CONSENSUS_ENTERED);
                    } else if state.witnesses.has(Witnesses::JOINT_CONSENSUS_ENTERED) {
                        state.witnesses.set(Witnesses::JOINT_CONSENSUS_COMPLETED);
                    }
                    if cfg.is_voter(NodeId(4)) && !self.cfg.initial_voters.contains(&NodeId(4)) {
                        state.witnesses.set(Witnesses::LEARNER_PROMOTED);
                    }
                    if !cfg.is_joint() && cfg.voters().len() < self.cfg.initial_voters.len() {
                        state.witnesses.set(Witnesses::VOTER_REMOVED);
                    }
                }
            }
        }

        // Snapshot Safety: snapshot ends at a committed index with matching term & config.
        if log.snapshot_index > 0 {
            let valid = state.committed.get(&log.snapshot_index).is_some_and(|seen| {
                seen.entry.term == log.snapshot_term
                    && log.snapshot_config.as_ref().is_none_or(|sc| *sc == seen.config_at_index)
            });
            if !valid {
                state.violations.set(Violations::SNAPSHOT_SAFETY);
            }
        }

        // Removed leader steps down immediately upon committing a config excluding it (§4.2.2).
        if key.is_leader() && commit > prev_commit {
            for at in (prev_commit + 1)..=commit {
                if let Some(entry) = log.get(at)
                    && let EntryPayloadKey::Config(ref cfg) = entry.payload
                    && !cfg.is_voter(id)
                {
                    state.violations.set(Violations::REMOVED_LEADER_STAYED);
                }
            }
        }

        if key.is_leader() {
            state.witnesses.set(Witnesses::LEADER_ELECTED);
            if key.effective_config().is_joint() {
                state.witnesses.set(Witnesses::LEADER_ELECTED_IN_JOINT);
            }
            if term > 1 && key.has_current_term_commit() && state.leaders.len() >= 2 {
                state.witnesses.set(Witnesses::FAILOVER_COMMITTED_NEW_TERM);
            }
            if let Some((_, target, from_term)) = state.transfer_started_term
                && id == target
                && term > from_term
            {
                state.witnesses.set(Witnesses::TRANSFER_COMPLETED);
            }

            // Election Safety: at most one leader per term.
            match state.leaders.get(&term) {
                Some(&first) if first != id => state.violations.set(Violations::ELECTION_SAFETY),
                None => {
                    state.leaders.insert(term, id);
                }
                Some(_) => {}
            }

            // Parallel disk write safety (§10.2.1).
            if self.cfg.parallel_disk_write
                && let RoleKey::Leader(leader_key) = &key.role
            {
                let own_match = leader_key.progress.get(&id).map_or(0, |p| p.match_index);
                let disk_last = state.disks[idx].key.log.last_index();
                if own_match > disk_last {
                    state.violations.set(Violations::PARALLEL_DISK_WRITE);
                }
                if commit > disk_last && key.has_current_term_commit() {
                    state.witnesses.set(Witnesses::PARALLEL_DISK_COMMITTED_BEFORE_SELF);
                }
            }

            // Lease Safety (§6.4.1): if a newer term has a leader, no earlier leader
            // may serve a 0-message lease read.
            if self.cfg.read_only == ReadOnly::LeaseBased {
                let newest_leader_term = state.leaders.keys().next_back().copied().unwrap_or(0);
                if term < newest_leader_term && probe_lease_served {
                    state.violations.set(Violations::LEASE_SAFETY);
                }
                if term == newest_leader_term {
                    for (other_idx, other) in state.nodes.iter().enumerate() {
                        if other_idx == idx {
                            continue;
                        }
                        if let Some(other_box) = other
                            && other_box.key.is_leader()
                            && other_box.key.term() < newest_leader_term
                            && other_box.probe_lease_read_ready(self.node_cfg(other_idx))
                        {
                            state.violations.set(Violations::LEASE_SAFETY);
                        }
                    }
                }
            }
        }

        // Check `command_committed_all_voters` witness.
        if let Some((&cmd_idx, _)) = state
            .committed
            .iter()
            .find(|(_, c)| matches!(c.entry.payload, EntryPayloadKey::Command(_)))
        {
            let all_live_voters_have_it = (0..self.cfg.num_nodes).all(|i| {
                let nid = ModelCfg::node_id(i);
                let Some(n) = state.nodes[i].as_ref() else { return false };
                !n.key.effective_config().is_voter(nid) || n.key.commit_index >= cmd_idx
            });
            if all_live_voters_have_it {
                state.witnesses.set(Witnesses::COMMAND_COMMITTED_ALL_VOTERS);
            }
        }

        // Check split-vote witness only in SplitVote profile so witness bits don't
        // split otherwise identical states in other configs.
        if self.cfg.profile == PropertyProfile::SplitVote {
            let mut cand_terms: BTreeMap<Term, usize> = BTreeMap::new();
            for n in state.nodes.iter().flatten() {
                if n.key.is_candidate() {
                    *cand_terms.entry(n.key.term()).or_default() += 1;
                }
            }
            if cand_terms.values().any(|&c| c >= 2) {
                state.witnesses.set(Witnesses::SPLIT_VOTE_OBSERVED);
            }
            if state.witnesses.has(Witnesses::SPLIT_VOTE_OBSERVED)
                && state.witnesses.has(Witnesses::LEADER_ELECTED)
            {
                state.witnesses.set(Witnesses::SPLIT_VOTE_RECOVERED);
            }
        }
    }

    fn execute_tick_node(&self, state: &mut ClusterState, idx: usize, count: u64) {
        for _ in 0..count {
            let Some(node_box) = state.nodes[idx].clone() else { break };
            let prev_was_leader = node_box.key.is_leader();
            let prev_role_follower = node_box.key.is_follower();
            let prev_role_precand = node_box.key.is_precandidate();
            let prev_role_cand = node_box.key.is_candidate();
            let prev_term = node_box.key.term();
            let reads: Vec<ReadIndexKey> =
                state.pending_reads.iter().filter(|r| r.node == idx).map(|r| r.read).collect();

            let out = node_box.apply_tick(self.node_cfg(idx), true, &reads);
            let now_precand = out.next_box.key.is_precandidate();
            let now_cand = out.next_box.key.is_candidate();
            let now_term = out.next_box.key.term();
            let now_leader = out.next_box.key.is_leader();

            if self.cfg.prevote
                && (prev_role_follower || prev_role_precand)
                && now_precand
                && now_term != prev_term
            {
                state.violations.set(Violations::PREVOTE_TERM_INFLATION);
            }
            // §9.6 / `Config::prevote`: with PreVote enabled, an election timeout
            // must not increment term without first winning a PreVote quorum.
            if self.cfg.prevote && prev_role_cand && now_cand && now_term > prev_term {
                state.violations.set(Violations::PREVOTE_CANDIDATE_TIMEOUT);
            }

            if state.isolated == Some(idx) {
                if self.cfg.prevote
                    && !state.isolated_was_leader
                    && now_term > state.isolated_term_at_cut
                {
                    state.violations.set(Violations::PREVOTE_TERM_INFLATION);
                }
                if state.isolated_was_leader {
                    state.isolated_leader_ticks += 1;
                    if self.cfg.check_quorum
                        && state.isolated_leader_ticks >= 2 * self.cfg.election_timeout.0
                        && now_leader
                    {
                        state.violations.set(Violations::CHECK_QUORUM_STEPDOWN);
                    }
                    if prev_was_leader && !now_leader {
                        state.witnesses.set(Witnesses::ISOLATED_LEADER_STEPPED_DOWN);
                    }
                }
            }

            self.absorb(state, idx, out, &node_box);
        }
    }

    fn check_step_protocol_invariants(
        &self,
        state: &mut ClusterState,
        idx: usize,
        prev_box: &NodeBox,
        msg: &ModelMsg,
        out: &StepOutput,
    ) {
        let prev_key = &prev_box.key;
        // §9.6: PreVoteRequest must never force the receiver to update its term.
        if self.cfg.prevote
            && matches!(msg.payload, PayloadKey::PreVoteRequest { .. })
            && out.next_box.key.term() != prev_key.term()
        {
            state.violations.set(Violations::PREVOTE_REQUEST_UPDATES_TERM);
        }

        if prev_key.is_leader() && matches!(msg.payload, PayloadKey::PreVoteRequest { .. }) {
            let granted_any = out
                .effects
                .messages
                .iter()
                .any(|m| matches!(m.payload, Payload::PreVoteResponse(r) if r.granted));
            if granted_any || out.next_box.key.term() != prev_key.term() {
                state.violations.set(Violations::LEADER_GRANTED_PREVOTE);
            }
        }

        if let RoleKey::Follower { contact_age, .. } = prev_key.role
            && contact_age < self.cfg.election_timeout.0
            && matches!(
                msg.payload,
                PayloadKey::PreVoteRequest { .. } | PayloadKey::VoteRequest { transfer: false, .. }
            )
        {
            let granted = out.effects.messages.iter().any(|m| {
                matches!(m.payload, Payload::VoteResponse(r) if r.granted)
                    || matches!(m.payload, Payload::PreVoteResponse(r) if r.granted)
            });
            if granted || out.next_box.key.term() != prev_key.term() {
                state.violations.set(Violations::RECENT_LEADER_GUARD);
            }
        }

        if self.cfg.check_quorum
            && prev_key.is_leader()
            && msg.term > prev_key.term()
            && matches!(msg.payload, PayloadKey::VoteRequest { transfer: false, .. })
            && (!out.next_box.key.is_leader() || out.next_box.key.term() != prev_key.term())
        {
            state.violations.set(Violations::CHECK_QUORUM_VOTE_GUARD);
        }

        // §6.2 (`DISSERTATION_CHECKLIST.md`): followers discard the leader's
        // identity on a new term (unless the message itself is from the new
        // term's leader, i.e. AppendRequest/Heartbeat/ReadIndexRequest/InstallSnapshot).
        if out.next_box.key.term() > prev_key.term()
            && !matches!(
                msg.payload,
                PayloadKey::AppendRequest { .. }
                    | PayloadKey::Heartbeat { .. }
                    | PayloadKey::ReadIndexRequest { .. }
                    | PayloadKey::InstallSnapshotRequest { .. }
            )
            && let RoleKey::Follower { leader: Some(_), .. } = out.next_box.key.role
        {
            state.violations.set(Violations::STALE_LEADER_HINT_ON_NEW_TERM);
        }

        if prev_key.is_leader()
            && !out.next_box.key.is_leader()
            && !out.next_box.key.effective_config().is_voter(ModelCfg::node_id(idx))
        {
            state.witnesses.set(Witnesses::REMOVED_LEADER_STEPPED_DOWN);
        }
    }
}

fn committed_register_value(
    committed: &BTreeMap<LogIndex, CommittedRecord>,
    through: LogIndex,
) -> u8 {
    committed
        .range(..=through)
        .rev()
        .find_map(|(_, rec)| match &rec.entry.payload {
            EntryPayloadKey::Command(bytes) => bytes.first().copied(),
            EntryPayloadKey::Config(_) | EntryPayloadKey::Noop => None,
        })
        .unwrap_or(0)
}

impl Model for RaftModel {
    type State = ClusterState;
    type Action = Action;

    fn init_states(&self) -> Vec<Self::State> {
        let mut nodes = Vec::with_capacity(self.cfg.num_nodes);
        let mut disks = Vec::with_capacity(self.cfg.num_nodes);
        for i in 0..self.cfg.num_nodes {
            let (node_box, persistent) = NodeBox::new(self.node_cfg(i), &self.cfg.initial_voters);
            let disk =
                DiskState { key: node_box.key.persistent.clone(), raw: Arc::new(persistent) };
            nodes.push(Some(node_box));
            disks.push(disk);
        }
        vec![ClusterState {
            nodes,
            disks,
            leading: vec![false; self.cfg.num_nodes],
            unsynced: BTreeSet::new(),
            network: BTreeMap::new(),
            snapshots: BTreeSet::new(),
            isolated: None,
            isolated_term_at_cut: 0,
            isolated_leader_ticks: 0,
            isolated_was_leader: false,
            leaders: BTreeMap::new(),
            committed: BTreeMap::new(),
            voted_in_term: vec![BTreeMap::new(); self.cfg.num_nodes],
            pending_reads: Vec::new(),
            pending_writes: Vec::new(),
            applied_value: vec![0; self.cfg.num_nodes],
            linearizability: LinearizabilityTester::new(Register(0)),
            transfer_started_term: None,
            had_failed_snapshot: false,
            ticks_taken: 0,
            dups_made: 0,
            proposals_made: 0,
            reads_made: 0,
            crashes_made: 0,
            transfers_made: 0,
            compacts_made: 0,
            config_changes_made: 0,
            partitions_made: 0,
            violations: Violations::default(),
            witnesses: Witnesses::default(),
        }]
    }

    #[allow(clippy::too_many_lines)]
    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        let n = self.cfg.num_nodes;

        // 1. Crash and restart (§3.8, §6.4.1) and bounded message duplication.
        // Placed first so LIFO DFS prioritizes forward progress (elections,
        // leases, transfers, snapshots) before spending fault budgets early.
        let crashed_now = state.nodes.iter().filter(|n| n.is_none()).count();
        if state.crashes_made < self.cfg.max_crashes
            && crashed_now < self.cfg.max_concurrent_crashes
            && state.ticks_taken > 0
        {
            for (i, slot) in state.nodes.iter().enumerate() {
                if slot.is_some() {
                    actions.push(Action::Crash(i));
                }
            }
        }
        for (i, slot) in state.nodes.iter().enumerate() {
            if slot.is_none() {
                actions.push(Action::Restart(i));
            }
        }
        if state.dups_made < self.cfg.max_dups {
            for (msg, &count) in &state.network {
                if count < 2 {
                    actions.push(Action::Duplicate(msg.clone()));
                }
            }
        }

        // 2. Clock / timeout actions (before message delivery so LIFO DFS
        //    drains network traffic before spending the tick budget).
        if state.ticks_taken < self.cfg.max_ticks {
            // Exact symmetry break on the initial state: when every voter starts
            // identical (fixed timeout range and ticks_taken == 0), Node 0 timing
            // out first is isomorphic to Node 1 or Node 2 timing out first.
            let initial_symmetric = state.ticks_taken == 0
                && state.network.is_empty()
                && self.cfg.election_timeout.1 == self.cfg.election_timeout.0 + 1
                && self.cfg.initial_voters.len() == n;
            match self.cfg.clock_mode {
                ClockMode::AsyncTimeout => {
                    for (i, slot) in state.nodes.iter().enumerate() {
                        if initial_symmetric && i > 0 {
                            continue;
                        }
                        if let Some(node) = slot.as_ref() {
                            let would_exceed_term = !self.cfg.prevote
                                && (node.key.is_follower() || node.key.is_candidate())
                                && node.key.term() >= self.cfg.max_term;
                            let cand_exceed =
                                node.key.is_candidate() && node.key.term() >= self.cfg.max_term;
                            let precand_exceed =
                                node.key.is_precandidate() && node.key.term() >= self.cfg.max_term;
                            if !would_exceed_term && !cand_exceed && !precand_exceed {
                                actions.push(Action::Timeout(i));
                            }
                        }
                    }
                }
                ClockMode::Lockstep => {
                    actions.push(Action::TickAll);
                }
                ClockMode::BoundedDrift2x => {
                    let mask_limit = 1_u8 << n;
                    for fast_mask in 0..mask_limit {
                        actions.push(Action::TickDrift { fast_mask });
                    }
                }
            }
        }

        // 3. Network delivery.
        for msg in state.network.keys() {
            let dst = ModelCfg::node_index(msg.to);
            if dst < n && state.nodes[dst].is_some() && !Self::is_cut(state, msg.from, msg.to) {
                actions.push(Action::Deliver(msg.clone()));
            }
        }

        // 4. Parallel disk write completion (§10.2.1).
        if self.cfg.parallel_disk_write {
            for &idx in &state.unsynced {
                if state.nodes[idx].is_some() {
                    actions.push(Action::CompleteDiskWrite(idx));
                }
            }
        }

        // 5. Snapshot transfers (Chapter 5).
        if self.cfg.enable_snapshots {
            for snap in &state.snapshots {
                actions.push(Action::DeliverSnapshot(snap.clone()));
                actions.push(Action::FailSnapshot(snap.clone()));
            }
        }

        // 5. Client proposals (register writes).
        if state.proposals_made < self.cfg.max_proposals {
            let next_val = state.proposals_made + 1;
            for (i, slot) in state.nodes.iter().enumerate() {
                if let Some(node) = slot.as_ref()
                    && node.key.is_leader()
                {
                    actions.push(Action::Propose { node: i, value: next_val });
                }
            }
        }

        // 6. Linearizable reads (`ReadOnly::Safe` and `ReadOnly::LeaseBased`).
        if state.reads_made < self.cfg.max_reads {
            for (i, slot) in state.nodes.iter().enumerate() {
                if let Some(node) = slot.as_ref()
                    && node.key.is_leader()
                    && !node.key.leader_pending_read()
                {
                    actions.push(Action::RequestRead { node: i });
                }
            }
        }

        // 7. Leadership transfers (§3.10).
        if self.cfg.enable_transfers && state.transfers_made < self.cfg.max_transfers {
            for (i, slot) in state.nodes.iter().enumerate() {
                if let Some(node) = slot.as_ref()
                    && node.key.is_leader()
                    && !node.key.leader_transferring()
                {
                    let my_id = ModelCfg::node_id(i);
                    for voter in node.key.effective_config().voters() {
                        if voter != my_id {
                            actions.push(Action::TransferLeadership { node: i, target: voter });
                        }
                    }
                }
            }
        }

        // 8. Membership changes (Chapter 4).
        if self.cfg.membership_mode != MembershipMode::None
            && state.config_changes_made < self.cfg.max_config_changes
        {
            for (i, slot) in state.nodes.iter().enumerate() {
                if let Some(node) = slot.as_ref()
                    && node.key.is_leader()
                    && !node.key.leader_transferring()
                {
                    let eff = node.key.effective_config();
                    if eff.is_joint() {
                        continue;
                    }
                    let voters = eff.voters();
                    match self.cfg.membership_mode {
                        MembershipMode::SingleServer | MembershipMode::Both => {
                            let n4 = NodeId(4);
                            if !eff.is_member(n4) && n >= 4 {
                                actions.push(Action::ProposeConfigChange {
                                    node: i,
                                    change: ConfigChangeKey::AddLearner(n4),
                                });
                            } else if eff.is_learner(n4) {
                                actions.push(Action::ProposeConfigChange {
                                    node: i,
                                    change: ConfigChangeKey::AddVoter(n4),
                                });
                            }
                            if voters.len() >= 3 {
                                let my_id = ModelCfg::node_id(i);
                                if voters.contains(&my_id) {
                                    actions.push(Action::ProposeConfigChange {
                                        node: i,
                                        change: ConfigChangeKey::RemoveVoter(my_id),
                                    });
                                }
                                if let Some(&other) = voters.iter().find(|&&v| v != my_id) {
                                    actions.push(Action::ProposeConfigChange {
                                        node: i,
                                        change: ConfigChangeKey::RemoveVoter(other),
                                    });
                                }
                            }
                        }
                        MembershipMode::None | MembershipMode::JointConsensus => {}
                    }
                    if matches!(
                        self.cfg.membership_mode,
                        MembershipMode::JointConsensus | MembershipMode::Both
                    ) && n >= 4
                    {
                        let target_a = vec![NodeId(2), NodeId(3), NodeId(4)];
                        let target_b = vec![NodeId(1), NodeId(3), NodeId(4)];
                        let current_vec: Vec<NodeId> = voters.into_iter().collect();
                        if current_vec != target_a {
                            actions.push(Action::ProposeConfigChange {
                                node: i,
                                change: ConfigChangeKey::SetMembers {
                                    voters: target_a,
                                    learners: Vec::new(),
                                },
                            });
                        }
                        if current_vec != target_b {
                            actions.push(Action::ProposeConfigChange {
                                node: i,
                                change: ConfigChangeKey::SetMembers {
                                    voters: target_b,
                                    learners: Vec::new(),
                                },
                            });
                        }
                    }
                }
            }
        }

        // 9. Log compaction (Chapter 5).
        if self.cfg.enable_snapshots && state.compacts_made < self.cfg.max_compacts {
            for (i, slot) in state.nodes.iter().enumerate() {
                if let Some(node) = slot.as_ref() {
                    let snap_idx = node.key.persistent.log.snapshot_index;
                    let applied = node.key.last_applied;
                    if applied > snap_idx {
                        actions.push(Action::Compact { node: i, through: applied });
                    }
                }
            }
        }

        // 10. Partitions (`PreVote` & check-quorum model).
        if self.cfg.enable_partitions {
            if state.isolated.is_none() && state.partitions_made < self.cfg.max_partitions {
                if state.nodes.iter().flatten().any(|n| n.key.is_leader() || n.key.is_candidate()) {
                    for i in 0..n {
                        actions.push(Action::Isolate(i));
                    }
                }
            } else if state.isolated.is_some() {
                actions.push(Action::HealPartition);
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn next_state(&self, last_state: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last_state.clone();

        match action {
            Action::Timeout(idx) => {
                let node_box = next.nodes[idx].as_ref()?;
                let steps = node_box.key.ticks_until_deadline().max(1);
                next.ticks_taken += 1;
                self.execute_tick_node(&mut next, idx, steps);
            }
            Action::TickAll => {
                next.ticks_taken += 1;
                for i in 0..self.cfg.num_nodes {
                    if next.nodes[i].is_some() {
                        self.execute_tick_node(&mut next, i, 1);
                    }
                }
            }
            Action::TickDrift { fast_mask } => {
                next.ticks_taken += 1;
                for i in 0..self.cfg.num_nodes {
                    if next.nodes[i].is_some() {
                        let ticks = if (fast_mask & (1_u8 << i)) != 0 { 2 } else { 1 };
                        self.execute_tick_node(&mut next, i, ticks);
                    }
                }
            }
            Action::Deliver(msg) => {
                let dst = ModelCfg::node_index(msg.to);
                let prev_box = next.nodes[dst].clone()?;
                if Self::is_cut(&next, msg.from, msg.to) {
                    return None;
                }
                if !Self::network_pop(&mut next.network, &msg) {
                    return None;
                }
                let reads: Vec<ReadIndexKey> =
                    next.pending_reads.iter().filter(|r| r.node == dst).map(|r| r.read).collect();

                let out = prev_box.apply_step(self.node_cfg(dst), msg.clone(), true, &reads);
                self.check_step_protocol_invariants(&mut next, dst, &prev_box, &msg, &out);
                self.absorb(&mut next, dst, out, &prev_box);
            }
            Action::Duplicate(msg) => {
                if next.dups_made >= self.cfg.max_dups {
                    return None;
                }
                let count = next.network.get_mut(&msg)?;
                if *count >= 2 {
                    return None;
                }
                *count += 1;
                next.dups_made += 1;
            }
            Action::CompleteDiskWrite(idx) => {
                if !next.unsynced.remove(&idx) {
                    return None;
                }
                let node_box = next.nodes[idx].clone()?;
                let node_live = node_box.materialize(self.node_cfg(idx));
                let persistent = node_live.persistent().clone();
                let written = persistent.log.last_index();
                next.disks[idx] =
                    DiskState { raw: Arc::new(persistent), key: node_box.key.persistent.clone() };
                let reads: Vec<ReadIndexKey> =
                    next.pending_reads.iter().filter(|r| r.node == idx).map(|r| r.read).collect();
                let out =
                    node_box.apply_disk_write_complete(self.node_cfg(idx), written, true, &reads);
                self.absorb(&mut next, idx, out, &node_box);
            }
            Action::Propose { node: idx, value } => {
                let node_box = next.nodes[idx].clone()?;
                let was_transferring = node_box.key.leader_transferring();
                let reads: Vec<ReadIndexKey> =
                    next.pending_reads.iter().filter(|r| r.node == idx).map(|r| r.read).collect();
                match node_box.apply_propose(self.node_cfg(idx), vec![value], true, &reads) {
                    Ok((index, out)) => {
                        if was_transferring {
                            next.violations.set(Violations::TRANSFER_RULES);
                        }
                        if next
                            .transfer_started_term
                            .is_some_and(|(n, _, t)| n == idx && t == node_box.key.term())
                            && !was_transferring
                        {
                            next.witnesses.set(Witnesses::TRANSFER_ABORTED_AND_RESUMED);
                        }
                        next.proposals_made += 1;
                        if self.cfg.linearizability_clients {
                            let client_id = next.proposals_made;
                            let _ =
                                next.linearizability.on_invoke(client_id, RegisterOp::Write(value));
                            next.pending_writes.push(PendingWrite {
                                client: client_id,
                                node: idx,
                                term: node_box.key.term(),
                                index,
                                value,
                            });
                        }
                        self.absorb(&mut next, idx, out, &node_box);
                    }
                    Err(ProposeError::TransferInProgress) => {
                        if !was_transferring {
                            next.violations.set(Violations::TRANSFER_RULES);
                            return Some(next);
                        }
                        return None;
                    }
                    Err(_) => return None,
                }
            }
            Action::RequestRead { node: idx } => {
                let node_box = next.nodes[idx].clone()?;
                let has_term_commit = node_box.key.has_current_term_commit();
                let lease_was_active = node_box.key.leader_has_active_lease(self.cfg.read_only);
                let reads: Vec<ReadIndexKey> =
                    next.pending_reads.iter().filter(|r| r.node == idx).map(|r| r.read).collect();
                match node_box.apply_request_read_index(self.node_cfg(idx), true, &reads) {
                    Ok((read_key, out)) => {
                        if !has_term_commit {
                            next.violations.set(Violations::READ_BEFORE_TERM_COMMIT);
                        }
                        let floor = next.committed.keys().max().copied().unwrap_or(0);
                        let zero_msgs = out.effects.messages.is_empty();
                        next.reads_made += 1;
                        let client = if self.cfg.linearizability_clients {
                            let cid = 100 + next.reads_made;
                            let _ = next.linearizability.on_invoke(cid, RegisterOp::Read);
                            Some(cid)
                        } else {
                            None
                        };
                        let read_ready_now = {
                            let check_node = out.next_box.materialize(self.node_cfg(idx));
                            check_node.read_index_ready(read_key.to_read())
                        };
                        if self.cfg.read_only == ReadOnly::LeaseBased
                            && zero_msgs
                            && read_ready_now
                            && lease_was_active
                        {
                            next.witnesses.set(Witnesses::LEASE_READ_SERVED_WITHOUT_ROUND);
                        }
                        let mut read_checks = out.read_ready_checks.clone();
                        read_checks.push((read_key, read_ready_now));
                        next.pending_reads.push(PendingRead {
                            node: idx,
                            read: read_key,
                            floor,
                            client,
                        });
                        let out = StepOutput { read_ready_checks: read_checks, ..out };
                        self.absorb(&mut next, idx, out, &node_box);
                    }
                    Err(ReadIndexError::CurrentTermNotCommitted) => {
                        if has_term_commit {
                            next.violations.set(Violations::READ_BEFORE_TERM_COMMIT);
                            return Some(next);
                        }
                        return None;
                    }
                    Err(_) => return None,
                }
            }
            Action::TransferLeadership { node: idx, target } => {
                let node_box = next.nodes[idx].clone()?;
                let term = node_box.key.term();
                let reads: Vec<ReadIndexKey> =
                    next.pending_reads.iter().filter(|r| r.node == idx).map(|r| r.read).collect();
                match node_box.apply_transfer_leadership(self.node_cfg(idx), target, true, &reads) {
                    Ok(out) => {
                        next.transfers_made += 1;
                        next.transfer_started_term = Some((idx, target, term));
                        self.absorb(&mut next, idx, out, &node_box);
                    }
                    Err(_) => return None,
                }
            }
            Action::ProposeConfigChange { node: idx, change } => {
                let node_box = next.nodes[idx].clone()?;
                let has_term_commit = node_box.key.has_current_term_commit();
                let learner_uncaught_up = match change {
                    ConfigChangeKey::AddVoter(target)
                        if node_box.key.effective_config().is_learner(target) =>
                    {
                        node_box.key.match_index(target).unwrap_or(0)
                            < node_box.key.persistent.log.last_index()
                    }
                    _ => false,
                };
                let reads: Vec<ReadIndexKey> =
                    next.pending_reads.iter().filter(|r| r.node == idx).map(|r| r.read).collect();
                match node_box.apply_propose_config_change(self.node_cfg(idx), change, true, &reads)
                {
                    Ok((_index, out)) => {
                        if !has_term_commit {
                            next.violations.set(Violations::CONFIG_BEFORE_TERM_COMMIT);
                        }
                        if learner_uncaught_up {
                            next.violations.set(Violations::LEARNER_PROMOTED_UNCAUGHT_UP);
                        }
                        next.config_changes_made += 1;
                        self.absorb(&mut next, idx, out, &node_box);
                    }
                    Err(ConfigChangeError::CurrentTermNotCommitted) => {
                        if has_term_commit {
                            next.violations.set(Violations::CONFIG_BEFORE_TERM_COMMIT);
                            return Some(next);
                        }
                        return None;
                    }
                    Err(_) => return None,
                }
            }
            Action::Compact { node: idx, through } => {
                let node_box = next.nodes[idx].clone()?;
                let applied = node_box.key.last_applied;
                let reads: Vec<ReadIndexKey> =
                    next.pending_reads.iter().filter(|r| r.node == idx).map(|r| r.read).collect();
                match node_box.apply_compact(self.node_cfg(idx), through, &reads) {
                    Ok(out) => {
                        if through > applied {
                            next.violations.set(Violations::COMPACT_UNAPPLIED);
                        }
                        next.compacts_made += 1;
                        self.absorb(&mut next, idx, out, &node_box);
                    }
                    Err(
                        CompactError::NotApplied { .. } | CompactError::AlreadyCompacted { .. },
                    ) => {
                        return None;
                    }
                }
            }
            Action::DeliverSnapshot(snap_msg) => {
                if !next.snapshots.remove(&snap_msg) {
                    return None;
                }
                let from_idx = ModelCfg::node_index(snap_msg.from);
                let to_idx = ModelCfg::node_index(snap_msg.to);
                let reachable = !Self::is_cut(&next, snap_msg.from, snap_msg.to)
                    && next.nodes[to_idx].is_some();
                if reachable && let Some(recv_box) = next.nodes[to_idx].clone() {
                    let reads: Vec<ReadIndexKey> = next
                        .pending_reads
                        .iter()
                        .filter(|r| r.node == to_idx)
                        .map(|r| r.read)
                        .collect();
                    let out =
                        recv_box.apply_step(self.node_cfg(to_idx), snap_msg.clone(), true, &reads);
                    self.absorb(&mut next, to_idx, out, &recv_box);
                }
                let outcome =
                    if reachable { SnapshotOutcome::Delivered } else { SnapshotOutcome::Failed };
                if let Some(sender_box) = next.nodes[from_idx].clone() {
                    let reads: Vec<ReadIndexKey> = next
                        .pending_reads
                        .iter()
                        .filter(|r| r.node == from_idx)
                        .map(|r| r.read)
                        .collect();
                    let out = sender_box.apply_report_snapshot(
                        self.node_cfg(from_idx),
                        snap_msg.to,
                        outcome,
                        true,
                        &reads,
                    );
                    self.absorb(&mut next, from_idx, out, &sender_box);
                }
            }
            Action::FailSnapshot(snap_msg) => {
                if !next.snapshots.remove(&snap_msg) {
                    return None;
                }
                next.had_failed_snapshot = true;
                let from_idx = ModelCfg::node_index(snap_msg.from);
                if let Some(sender_box) = next.nodes[from_idx].clone() {
                    let reads: Vec<ReadIndexKey> = next
                        .pending_reads
                        .iter()
                        .filter(|r| r.node == from_idx)
                        .map(|r| r.read)
                        .collect();
                    let out = sender_box.apply_report_snapshot(
                        self.node_cfg(from_idx),
                        snap_msg.to,
                        SnapshotOutcome::Failed,
                        true,
                        &reads,
                    );
                    self.absorb(&mut next, from_idx, out, &sender_box);
                }
            }
            Action::Crash(idx) => {
                next.nodes[idx].as_ref()?;
                let crashed_id = ModelCfg::node_id(idx);
                next.snapshots.retain(|m| m.from != crashed_id);
                next.pending_reads.retain(|r| r.node != idx);
                next.pending_writes.retain(|w| w.node != idx);
                next.nodes[idx] = None;
                next.leading[idx] = false;
                next.unsynced.remove(&idx);
                next.crashes_made += 1;
            }
            Action::Restart(idx) => {
                if next.nodes[idx].is_some() {
                    return None;
                }
                let restored =
                    NodeBox::restore(self.node_cfg(idx), Arc::clone(&next.disks[idx].raw));
                let snap_idx = restored.key.persistent.log.snapshot_index;
                next.applied_value[idx] = committed_register_value(&next.committed, snap_idx);

                let any_active_lease = next
                    .nodes
                    .iter()
                    .flatten()
                    .any(|n| n.key.leader_has_active_lease(self.cfg.read_only));
                if any_active_lease {
                    next.witnesses.set(Witnesses::RESTARTED_FOLLOWER_INSIDE_LEASE);
                }
                next.witnesses.set(Witnesses::RESTARTED_NODE_RECOVERED);
                next.nodes[idx] = Some(restored);
                self.check_after_step(&mut next, idx, snap_idx, false);
            }
            Action::Isolate(idx) => {
                if next.isolated.is_some() {
                    return None;
                }
                let node_box = next.nodes[idx].as_ref()?;
                next.isolated = Some(idx);
                next.isolated_term_at_cut = node_box.key.term();
                next.isolated_leader_ticks = 0;
                next.isolated_was_leader = node_box.key.is_leader();
                next.partitions_made += 1;
            }
            Action::HealPartition => {
                let iso = next.isolated.take()?;
                if !next.isolated_was_leader
                    && let Some(node) = next.nodes[iso].as_ref()
                    && node.key.term() == next.isolated_term_at_cut
                    && next.nodes.iter().flatten().any(|n| n.key.is_leader())
                {
                    next.witnesses.set(Witnesses::PARTITIONED_FOLLOWER_REJOINED_CLEANLY);
                }
                next.isolated_leader_ticks = 0;
                next.isolated_was_leader = false;
            }
        }

        if next == *last_state {
            return None;
        }
        Some(next)
    }

    fn within_boundary(&self, state: &Self::State) -> bool {
        let max_node_term = state.nodes.iter().flatten().map(|n| n.key.term()).max().unwrap_or(0);
        max_node_term <= self.cfg.max_term
    }

    #[allow(clippy::too_many_lines)]
    fn properties(&self) -> Vec<Property<Self>> {
        let mut props = vec![
            Property::<Self>::always("election_safety", |_, s| {
                !s.violations.has(Violations::ELECTION_SAFETY)
            }),
            Property::<Self>::always("leader_append_only", |_, s| {
                !s.violations.has(Violations::LEADER_APPEND_ONLY)
            }),
            Property::<Self>::always("log_matching", |_, s| check_log_matching(s)),
            Property::<Self>::always("leader_completeness", |_, s| check_leader_completeness(s)),
            Property::<Self>::always("state_machine_safety", |_, s| {
                !s.violations.has(Violations::STATE_MACHINE_SAFETY)
            }),
            Property::<Self>::always("term_monotonicity", |_, s| {
                !s.violations.has(Violations::TERM_MONOTONICITY)
            }),
            Property::<Self>::always("single_vote_per_term", |_, s| {
                !s.violations.has(Violations::SINGLE_VOTE_PER_TERM)
            }),
            Property::<Self>::always("commit_monotonicity_and_bound", |_, s| {
                !s.violations.has(Violations::COMMIT_BOUND)
            }),
            Property::<Self>::always("current_term_commit_only", |_, s| {
                !s.violations.has(Violations::CURRENT_TERM_COMMIT_ONLY)
            }),
            Property::<Self>::always("log_continuity", |_, s| check_log_continuity(s)),
            Property::<Self>::always("persist_flag_soundness", |_, s| {
                !s.violations.has(Violations::PERSIST_FLAG)
            }),
            Property::<Self>::always("no_messages_to_self", |_, s| {
                !s.violations.has(Violations::MSG_TO_SELF)
            }),
            Property::<Self>::always("match_index_monotonic", |_, s| {
                !s.violations.has(Violations::MATCH_INDEX_MONOTONIC)
            }),
            Property::<Self>::always("learners_never_vote", |_, s| {
                !s.violations.has(Violations::LEARNER_VOTED)
            }),
            Property::<Self>::always("single_pending_config", |_, s| {
                check_single_pending_config(s)
            }),
            Property::<Self>::always("recent_leader_guard", |_, s| {
                !s.violations.has(Violations::RECENT_LEADER_GUARD)
            }),
            Property::<Self>::always("follower_discards_leader_on_new_term", |_, s| {
                !s.violations.has(Violations::STALE_LEADER_HINT_ON_NEW_TERM)
            }),
        ];

        if self.cfg.parallel_disk_write {
            props.push(Property::<Self>::always("parallel_disk_write_safety", |_, s| {
                !s.violations.has(Violations::PARALLEL_DISK_WRITE)
            }));
        }

        if self.cfg.prevote {
            props.push(Property::<Self>::always("prevote_no_term_inflation", |_, s| {
                !s.violations.has(Violations::PREVOTE_TERM_INFLATION)
            }));
            props.push(Property::<Self>::always(
                "prevote_candidate_timeout_uses_prevote",
                |_, s| !s.violations.has(Violations::PREVOTE_CANDIDATE_TIMEOUT),
            ));
            props.push(Property::<Self>::always("prevote_request_does_not_update_term", |_, s| {
                !s.violations.has(Violations::PREVOTE_REQUEST_UPDATES_TERM)
            }));
            props.push(Property::<Self>::always("leader_denies_prevote", |_, s| {
                !s.violations.has(Violations::LEADER_GRANTED_PREVOTE)
            }));
        }

        if self.cfg.check_quorum {
            props.push(Property::<Self>::always("check_quorum_vote_guard", |_, s| {
                !s.violations.has(Violations::CHECK_QUORUM_VOTE_GUARD)
            }));
            if self.cfg.enable_partitions {
                props.push(Property::<Self>::always("check_quorum_stepdown", |_, s| {
                    !s.violations.has(Violations::CHECK_QUORUM_STEPDOWN)
                }));
            }
        }

        if self.cfg.max_reads > 0 {
            props.push(Property::<Self>::always("read_index_safety", |_, s| {
                !s.violations.has(Violations::READ_INDEX_SAFETY)
            }));
            props.push(Property::<Self>::always("read_requires_current_term_commit", |_, s| {
                !s.violations.has(Violations::READ_BEFORE_TERM_COMMIT)
            }));
        }

        if self.cfg.linearizability_clients {
            props.push(Property::<Self>::always("linearizable_register", |_, s| {
                s.linearizability.serialized_history().is_some()
            }));
        }

        if self.cfg.read_only == ReadOnly::LeaseBased {
            props.push(Property::<Self>::always("lease_safety", |_, s| {
                !s.violations.has(Violations::LEASE_SAFETY)
            }));
        }

        if self.cfg.enable_transfers {
            props.push(Property::<Self>::always("transfer_protocol_rules", |_, s| {
                !s.violations.has(Violations::TRANSFER_RULES)
            }));
        }

        if self.cfg.membership_mode != MembershipMode::None {
            props.push(Property::<Self>::always(
                "config_change_requires_current_term_commit",
                |_, s| !s.violations.has(Violations::CONFIG_BEFORE_TERM_COMMIT),
            ));
            props.push(Property::<Self>::always("learner_promotion_requires_caught_up", |_, s| {
                !s.violations.has(Violations::LEARNER_PROMOTED_UNCAUGHT_UP)
            }));
            props.push(Property::<Self>::always("removed_leader_steps_down_on_commit", |_, s| {
                !s.violations.has(Violations::REMOVED_LEADER_STAYED)
            }));
        }

        if self.cfg.enable_snapshots {
            props.push(Property::<Self>::always("snapshot_safety", |_, s| {
                !s.violations.has(Violations::SNAPSHOT_SAFETY)
            }));
            props.push(Property::<Self>::always("compact_rejects_unapplied", |_, s| {
                !s.violations.has(Violations::COMPACT_UNAPPLIED)
            }));
        }

        // --- Liveness reachability properties (`sometimes`) per profile ---
        props.push(Property::<Self>::sometimes("leader_elected", |_, s| {
            s.witnesses.has(Witnesses::LEADER_ELECTED)
        }));

        match self.cfg.profile {
            PropertyProfile::CoreExhaustive => {
                props.push(Property::<Self>::sometimes(
                    "command_committed_on_all_voters",
                    |_, s| s.witnesses.has(Witnesses::COMMAND_COMMITTED_ALL_VOTERS),
                ));
                props.push(Property::<Self>::sometimes("failover_commits_in_new_term", |_, s| {
                    s.witnesses.has(Witnesses::FAILOVER_COMMITTED_NEW_TERM)
                }));
            }
            PropertyProfile::Core => {
                props.push(Property::<Self>::sometimes(
                    "command_committed_on_all_voters",
                    |_, s| s.witnesses.has(Witnesses::COMMAND_COMMITTED_ALL_VOTERS),
                ));
                props.push(Property::<Self>::sometimes("failover_commits_in_new_term", |_, s| {
                    s.witnesses.has(Witnesses::FAILOVER_COMMITTED_NEW_TERM)
                }));
                props.push(Property::<Self>::sometimes("safe_read_completes", |_, s| {
                    s.witnesses.has(Witnesses::SAFE_READ_COMPLETED)
                }));
                props.push(Property::<Self>::sometimes(
                    "parallel_disk_write_commits_before_leader_disk",
                    |_, s| s.witnesses.has(Witnesses::PARALLEL_DISK_COMMITTED_BEFORE_SELF),
                ));
                props.push(Property::<Self>::sometimes("restarted_node_recovers", |_, s| {
                    s.witnesses.has(Witnesses::RESTARTED_NODE_RECOVERED)
                }));
            }
            PropertyProfile::CoreNoPreVote => {
                props.push(Property::<Self>::sometimes(
                    "command_committed_on_all_voters",
                    |_, s| s.witnesses.has(Witnesses::COMMAND_COMMITTED_ALL_VOTERS),
                ));
                props.push(Property::<Self>::sometimes("failover_commits_in_new_term", |_, s| {
                    s.witnesses.has(Witnesses::FAILOVER_COMMITTED_NEW_TERM)
                }));
                props.push(Property::<Self>::sometimes("safe_read_completes", |_, s| {
                    s.witnesses.has(Witnesses::SAFE_READ_COMPLETED)
                }));
            }
            PropertyProfile::LinearizableSafe => {
                props.push(Property::<Self>::sometimes(
                    "command_committed_on_all_voters",
                    |_, s| s.witnesses.has(Witnesses::COMMAND_COMMITTED_ALL_VOTERS),
                ));
                props.push(Property::<Self>::sometimes("safe_read_completes", |_, s| {
                    s.witnesses.has(Witnesses::SAFE_READ_COMPLETED)
                }));
                props.push(Property::<Self>::sometimes(
                    "linearizable_read_observes_write",
                    |_, s| s.witnesses.has(Witnesses::LINEARIZABLE_READ_SAW_WRITE),
                ));
            }
            PropertyProfile::LeaseLockstep | PropertyProfile::LeaseBoundedDrift => {
                props.push(Property::<Self>::sometimes(
                    "lease_read_served_without_round",
                    |_, s| s.witnesses.has(Witnesses::LEASE_READ_SERVED_WITHOUT_ROUND),
                ));
                props.push(Property::<Self>::sometimes(
                    "restarted_follower_inside_lease",
                    |_, s| s.witnesses.has(Witnesses::RESTARTED_FOLLOWER_INSIDE_LEASE),
                ));
                props.push(Property::<Self>::sometimes("transfer_fences_lease", |_, s| {
                    s.witnesses.has(Witnesses::TRANSFER_FENCED_LEASE)
                }));
                props.push(Property::<Self>::sometimes(
                    "linearizable_read_observes_write",
                    |_, s| s.witnesses.has(Witnesses::LINEARIZABLE_READ_SAW_WRITE),
                ));
            }
            PropertyProfile::LeaseUnboundedDrift => {
                props.push(Property::<Self>::sometimes(
                    "lease_read_served_without_round",
                    |_, s| s.witnesses.has(Witnesses::LEASE_READ_SERVED_WITHOUT_ROUND),
                ));
            }
            PropertyProfile::Transfer => {
                props.push(Property::<Self>::sometimes("leadership_transfer_completes", |_, s| {
                    s.witnesses.has(Witnesses::TRANSFER_COMPLETED)
                }));
                props.push(Property::<Self>::sometimes("transfer_fences_lease", |_, s| {
                    s.witnesses.has(Witnesses::TRANSFER_FENCED_LEASE)
                }));
                props.push(Property::<Self>::sometimes(
                    "leadership_transfer_aborts_and_resumes",
                    |_, s| s.witnesses.has(Witnesses::TRANSFER_ABORTED_AND_RESUMED),
                ));
            }
            PropertyProfile::MembershipSingle => {
                props.push(Property::<Self>::sometimes("learner_added_and_promoted", |_, s| {
                    s.witnesses.has(Witnesses::LEARNER_PROMOTED)
                }));
                props.push(Property::<Self>::sometimes("voter_removed", |_, s| {
                    s.witnesses.has(Witnesses::VOTER_REMOVED)
                }));
                props.push(Property::<Self>::sometimes("removed_leader_steps_down", |_, s| {
                    s.witnesses.has(Witnesses::REMOVED_LEADER_STEPPED_DOWN)
                }));
            }
            PropertyProfile::MembershipJoint => {
                props.push(Property::<Self>::sometimes("joint_consensus_entered", |_, s| {
                    s.witnesses.has(Witnesses::JOINT_CONSENSUS_ENTERED)
                }));
                props.push(Property::<Self>::sometimes("joint_consensus_completes", |_, s| {
                    s.witnesses.has(Witnesses::JOINT_CONSENSUS_COMPLETED)
                }));
                props
                    .push(Property::<Self>::sometimes("leader_elected_in_joint_config", |_, s| {
                        s.witnesses.has(Witnesses::LEADER_ELECTED_IN_JOINT)
                    }));
            }
            PropertyProfile::MembershipLease => {
                props.push(Property::<Self>::sometimes(
                    "lease_read_served_without_round",
                    |_, s| s.witnesses.has(Witnesses::LEASE_READ_SERVED_WITHOUT_ROUND),
                ));
                props.push(Property::<Self>::sometimes("joint_consensus_completes", |_, s| {
                    s.witnesses.has(Witnesses::JOINT_CONSENSUS_COMPLETED)
                }));
            }
            PropertyProfile::Snapshots => {
                props.push(Property::<Self>::sometimes(
                    "snapshot_installed_on_lagging_follower",
                    |_, s| s.witnesses.has(Witnesses::SNAPSHOT_INSTALLED),
                ));
                props.push(Property::<Self>::sometimes(
                    "failed_snapshot_retried_and_installed",
                    |_, s| s.witnesses.has(Witnesses::FAILED_SNAPSHOT_RETRIED),
                ));
                props.push(Property::<Self>::sometimes("slow_snapshot_heartbeat_sent", |_, s| {
                    s.witnesses.has(Witnesses::SLOW_SNAPSHOT_HEARTBEAT_SENT)
                }));
            }
            PropertyProfile::PreVoteCheckQuorum => {
                props.push(Property::<Self>::sometimes("isolated_leader_steps_down", |_, s| {
                    s.witnesses.has(Witnesses::ISOLATED_LEADER_STEPPED_DOWN)
                }));
                props.push(Property::<Self>::sometimes(
                    "partitioned_follower_rejoins_without_disrupting_leader",
                    |_, s| s.witnesses.has(Witnesses::PARTITIONED_FOLLOWER_REJOINED_CLEANLY),
                ));
            }
            PropertyProfile::SplitVote => {
                props.push(Property::<Self>::sometimes("split_vote_recovers", |_, s| {
                    s.witnesses.has(Witnesses::SPLIT_VOTE_RECOVERED)
                }));
            }
        }

        props
    }
}

// ---------------------------------------------------------------------------
// State-level invariant predicates
// ---------------------------------------------------------------------------

/// Log Matching (§3.5): across all live nodes AND durable disks, two logs that
/// agree on an index's term agree on every uncompacted entry up to that index.
fn check_log_matching(state: &ClusterState) -> bool {
    let mut logs = Vec::with_capacity(state.nodes.len() * 2);
    for node in state.nodes.iter().flatten() {
        logs.push(&node.key.persistent.log);
    }
    for disk in &state.disks {
        logs.push(&disk.key.log);
    }
    for (i, a) in logs.iter().enumerate() {
        for b in &logs[i + 1..] {
            let first = a.first_index().max(b.first_index());
            let shared = a.last_index().min(b.last_index());
            if first > shared {
                continue;
            }
            let Some(agreed) = (first..=shared).rev().find(|&at| a.term_at(at) == b.term_at(at))
            else {
                continue;
            };
            for at in first..=agreed {
                if a.get(at) != b.get(at) {
                    return false;
                }
            }
        }
    }
    true
}

/// Leader Completeness (§3.6): every live leader holds every entry committed in
/// an earlier term, either in its log or covered by its snapshot.
fn check_leader_completeness(state: &ClusterState) -> bool {
    for node in state.nodes.iter().flatten() {
        if !node.key.is_leader() {
            continue;
        }
        let term = node.key.term();
        let log = &node.key.persistent.log;
        for (&at, seen) in &state.committed {
            if seen.observed_in < term
                && at > log.snapshot_index
                && log.get(at) != Some(&seen.entry)
            {
                return false;
            }
        }
    }
    true
}

/// Log continuity (`src/raft/log.rs`): entries are contiguous starting at
/// `snapshot_index + 1` with `entry.index == i`.
fn check_log_continuity(state: &ClusterState) -> bool {
    let check = |log: &super::node::LogKey| {
        for (offset, entry) in log.entries.iter().enumerate() {
            let expected = log.snapshot_index + 1 + offset as u64;
            if entry.index != expected {
                return false;
            }
        }
        true
    };
    state.nodes.iter().flatten().all(|n| check(&n.key.persistent.log))
        && state.disks.iter().all(|d| check(&d.key.log))
}

/// Single pending config (§4.1): no leader has more than one uncommitted
/// configuration entry above its `commit_index`.
fn check_single_pending_config(state: &ClusterState) -> bool {
    for node in state.nodes.iter().flatten() {
        if !node.key.is_leader() {
            continue;
        }
        let uncommitted_configs = node
            .key
            .persistent
            .log
            .entries
            .iter()
            .filter(|e| {
                e.index > node.key.commit_index && matches!(e.payload, EntryPayloadKey::Config(_))
            })
            .count();
        if uncommitted_configs > 1 {
            return false;
        }
    }
    true
}
