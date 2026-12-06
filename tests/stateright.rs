//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Stateright model-checking suite for `dedalus-raft`.
//!
//! Wraps the real `RaftNode` state machine directly as a Stateright `Model`
//! checking documented protocol safety and liveness claims. Fast bounded checks
//! and deterministic counterexample replays run under `cargo test`; full
//! exhaustive/deep configurations are `#[ignore]`d and can be run with
//! `--release -- --ignored` or via `examples/stateright_explorer.rs`.

#![allow(clippy::cast_possible_truncation)]

use stateright::{Checker, Model};

#[path = "stateright/model.rs"]
mod model;
#[path = "stateright/node.rs"]
mod node;
#[path = "stateright/replays.rs"]
mod replays;

use model::{ModelCfg, RaftModel};

fn run_bfs(cfg: ModelCfg, max_states: Option<usize>) {
    let mut builder = RaftModel::new(cfg).checker().threads(num_threads());
    if let Some(cap) = max_states {
        builder = builder.target_state_count(cap);
    }
    let checker = builder.spawn_bfs().join();
    checker.assert_properties();
}

fn num_threads() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

/// Replay a Stateright Explorer `#/steps/...` action-index path against `model`
/// and return the final state, verifying every step is legal and deterministic.
fn replay_explorer_path(model: &RaftModel, encoded: &str) -> model::ClusterState {
    let mut parts = encoded.split('/');
    let init_idx = parts.next().and_then(|s| s.parse::<usize>().ok());
    assert!(init_idx.is_some(), "invalid init index in path {encoded}");
    let init_states = model.init_states();
    let mut state = init_states[init_idx.unwrap_or(0)].clone();

    for (step, raw) in parts.enumerate() {
        let action_idx = raw.parse::<usize>().ok();
        assert!(action_idx.is_some(), "invalid action index at step {step} in {encoded}");
        let mut actions = Vec::new();
        model.actions(&state, &mut actions);
        let idx = action_idx.unwrap_or(usize::MAX);
        assert!(
            idx < actions.len(),
            "action index {idx} out of bounds (len={}) at step {step} in {encoded}",
            actions.len()
        );
        if let Some(next) = model.next_state(&state, actions[idx].clone()) {
            state = next;
        }
    }
    state
}

#[test]
fn stateright_configs_are_named_and_lookupable() {
    for cfg in ModelCfg::all_configs() {
        assert!(ModelCfg::by_name(cfg.name).is_some(), "missing lookup for {}", cfg.name);
    }
}

/// Fast bounded BFS check over the exhaustive 3-node Raft model: confirms all
/// core Figure 3.2 safety properties and linearizability hold cleanly.
#[test]
fn stateright_core_3node_bounded_safety() {
    let checker = RaftModel::new(ModelCfg::core_3node_exhaustive())
        .checker()
        .threads(num_threads())
        .target_state_count(10_000)
        .spawn_bfs()
        .join();
    for prop in [
        "election_safety",
        "leader_append_only",
        "log_matching",
        "leader_completeness",
        "state_machine_safety",
        "term_monotonicity",
        "single_vote_per_term",
        "commit_monotonicity_and_bound",
        "current_term_commit_only",
        "log_continuity",
        "persist_flag_soundness",
        "no_messages_to_self",
        "match_index_monotonic",
        "linearizable_register",
    ] {
        assert!(
            checker.discovery(prop).is_none(),
            "unexpected counterexample for `{prop}` in bounded core_3node_exhaustive"
        );
    }
}

/// Bounded BFS regression check for `Candidate::handle_tick` under `PreVote`:
/// confirms neither `prevote_candidate_timeout_uses_prevote` nor
/// `prevote_no_term_inflation` is violated.
#[test]
fn stateright_prevote_candidate_timeout_bounded() {
    let checker = RaftModel::new(ModelCfg::prevote_check_quorum())
        .checker()
        .threads(num_threads())
        .target_state_count(20_000)
        .spawn_bfs()
        .join();
    for prop in [
        "election_safety",
        "prevote_candidate_timeout_uses_prevote",
        "prevote_no_term_inflation",
        "leader_denies_prevote",
        "check_quorum_vote_guard",
        "check_quorum_stepdown",
    ] {
        assert!(
            checker.discovery(prop).is_none(),
            "unexpected counterexample for `{prop}` in bounded prevote_check_quorum"
        );
    }
}

/// Fast bounded BFS check on randomized split-vote recovery config.
#[test]
fn stateright_split_vote_3node_bounded() {
    let checker = RaftModel::new(ModelCfg::split_vote_3node())
        .checker()
        .threads(num_threads())
        .target_state_count(10_000)
        .spawn_bfs()
        .join();
    for prop in ["election_safety", "log_matching", "state_machine_safety", "single_vote_per_term"]
    {
        assert!(
            checker.discovery(prop).is_none(),
            "unexpected counterexample for `{prop}` in bounded split_vote_3node"
        );
    }
}

/// Verifies the documented §6.4.1 unbounded-clock-drift Explorer counterexample
/// replays deterministically and violates `lease_safety`, confirming the model's
/// lease-safety property is non-vacuous.
#[test]
fn stateright_unbounded_drift_explorer_path_violates_lease_safety() {
    let cases = [
        ("read_index_safety", "0/0/4/4/5/5/5/6/2/3/3/3/0/1/3/4/3/4/3/4/1/1/0/1"),
        ("lease_safety", "0/0/4/4/5/5/5/6/2/3/3/3/0/0/3/4/3/4/3/5/4/0/0/1/1/2/2"),
    ];
    let model = RaftModel::new(ModelCfg::lease_unbounded_drift());
    for (prop_name, encoded) in cases {
        let final_state = replay_explorer_path(&model, encoded);
        let props = model.properties();
        let prop = props.iter().find(|p| p.name == prop_name);
        assert!(prop.is_some(), "missing property `{prop_name}`");
        if let Some(prop) = prop {
            assert!(
                !(prop.condition)(&model, &final_state),
                "unbounded drift path `{encoded}` must violate `{prop_name}`"
            );
        }
    }
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_core_3node_exhaustive() {
    run_bfs(ModelCfg::core_3node_exhaustive(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_core_3node_full() {
    run_bfs(ModelCfg::core_3node(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_core_3node_deep_exhaustive() {
    run_bfs(ModelCfg::core_3node_deep(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_core_3node_no_prevote_exhaustive() {
    run_bfs(ModelCfg::core_3node_no_prevote(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_linearizable_safe_exhaustive() {
    run_bfs(ModelCfg::linearizable_safe(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_lease_lockstep_exhaustive() {
    run_bfs(ModelCfg::lease_lockstep(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_lease_bounded_drift_exhaustive() {
    run_bfs(ModelCfg::lease_bounded_drift(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_lease_unbounded_drift_exhaustive() {
    let checker = RaftModel::new(ModelCfg::lease_unbounded_drift())
        .checker()
        .threads(num_threads())
        .spawn_bfs()
        .join();
    assert!(checker.discovery("lease_safety").is_some());
    assert!(checker.discovery("read_index_safety").is_some());
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_transfer_3node_exhaustive() {
    run_bfs(ModelCfg::transfer_3node(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_membership_4node_single_exhaustive() {
    run_bfs(ModelCfg::membership_4node_single(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_membership_4node_joint_exhaustive() {
    run_bfs(ModelCfg::membership_4node_joint(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_membership_lease_4node_exhaustive() {
    run_bfs(ModelCfg::membership_lease_4node(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_snapshots_3node_exhaustive() {
    run_bfs(ModelCfg::snapshots_3node(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_prevote_check_quorum_exhaustive() {
    run_bfs(ModelCfg::prevote_check_quorum(), None);
}

#[test]
#[ignore = "exhaustive search intended for a many-core host via --release -- --ignored"]
fn stateright_split_vote_3node_exhaustive() {
    run_bfs(ModelCfg::split_vote_3node(), None);
}
