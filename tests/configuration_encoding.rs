//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//
//! A configuration's commit rule must not change how configurations written
//! before rules existed encode, including in formats that are not
//! self-describing.
#![allow(clippy::expect_used)]

use dedalus_raft::NodeId;
use dedalus_raft::raft::{CommitRule, Configuration};
use serde::{Deserialize, Serialize};

/// The encoding of a configuration before rules existed.
#[derive(Serialize, Deserialize)]
enum Unruled {
    Simple { voters: Vec<NodeId>, learners: Vec<NodeId> },
    Joint { old: Vec<NodeId>, new: Vec<NodeId>, learners: Vec<NodeId> },
}

#[test]
fn configuration_without_a_rule_encodes_as_before() {
    let simple = Configuration::simple_with_learners([NodeId(0), NodeId(1)], [NodeId(2)]);
    let joint =
        Configuration::joint_with_learners([NodeId(0)], [NodeId(1), NodeId(2)], [NodeId(3)]);
    let old_simple =
        Unruled::Simple { voters: vec![NodeId(0), NodeId(1)], learners: vec![NodeId(2)] };
    let old_joint = Unruled::Joint {
        old: vec![NodeId(0)],
        new: vec![NodeId(1), NodeId(2)],
        learners: vec![NodeId(3)],
    };
    for (config, old) in [(simple, old_simple), (joint, old_joint)] {
        let bytes = postcard::to_stdvec(&old).expect("encodes");
        assert_eq!(postcard::to_stdvec(&config).expect("encodes"), bytes);
        assert_eq!(postcard::from_bytes::<Configuration>(&bytes).expect("decodes"), config);
        let json = serde_json::to_string(&old).expect("encodes");
        assert_eq!(serde_json::to_string(&config).expect("encodes"), json);
        assert_eq!(serde_json::from_str::<Configuration>(&json).expect("decodes"), config);
    }
}

#[test]
fn configuration_with_a_rule_round_trips() {
    let configs = [
        Configuration::simple([NodeId(0)]).with_commit_rule(CommitRule::Received),
        Configuration::joint([NodeId(0)], [NodeId(1), NodeId(2)])
            .with_commit_rule(CommitRule::Durable),
    ];
    for config in configs {
        let bytes = postcard::to_stdvec(&config).expect("encodes");
        assert_eq!(postcard::from_bytes::<Configuration>(&bytes).expect("decodes"), config);
        let json = serde_json::to_string(&config).expect("encodes");
        assert_eq!(serde_json::from_str::<Configuration>(&json).expect("decodes"), config);
    }
}
