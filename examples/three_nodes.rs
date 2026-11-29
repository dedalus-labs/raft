//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Three nodes over an in-memory network: elect a leader, replicate one
//! command, and apply it on every node.

// An example's output is the point of running it.
#![allow(clippy::print_stdout)]

use dedalus_raft::raft::{Config, Effects, EntryPayload, Message};
use dedalus_raft::{Command, NodeId, RaftNode};

/// Persist, then send: a vote or an ack must never leave before its write.
/// A leader may send first and report the write afterwards.
fn handle(node: &mut RaftNode, mut effects: Effects, network: &mut Vec<Message>) {
    if effects.persist && node.is_leader() {
        network.append(&mut effects.messages);
        let written = node.persistent().log.last_index();
        effects = node.disk_write_complete(written);
    }
    network.append(&mut effects.messages);
}

/// Tick every node once, then deliver every message in flight.
fn round(nodes: &mut [RaftNode], network: &mut Vec<Message>) {
    for node in nodes.iter_mut() {
        let effects = node.tick();
        handle(node, effects, network);
    }
    for message in std::mem::take(network) {
        let Some(node) = nodes.iter_mut().find(|node| node.id() == message.to) else {
            continue;
        };
        let effects = node.step(message);
        handle(node, effects, network);
    }
}

fn main() {
    let ids = [NodeId(1), NodeId(2), NodeId(3)];
    let mut nodes: Vec<RaftNode> =
        ids.iter().map(|&id| RaftNode::new(Config::new(id), &ids)).collect();
    let mut network = Vec::new();

    let mut ticks = 0;
    let leader = loop {
        round(&mut nodes, &mut network);
        ticks += 1;
        if let Some(leader) = nodes.iter().position(RaftNode::is_leader) {
            break leader;
        }
    };
    println!(
        "node {} leads term {} after {ticks} ticks",
        nodes[leader].id().0,
        nodes[leader].term()
    );

    let Ok((index, effects)) = nodes[leader].propose(Command(b"x=1".to_vec())) else {
        println!("the leader refused the proposal");
        return;
    };
    handle(&mut nodes[leader], effects, &mut network);
    while nodes.iter().any(|node| node.commit_index() < index) {
        round(&mut nodes, &mut network);
    }

    for node in &mut nodes {
        let committed = node.persistent().log.slice(node.last_applied() + 1, node.commit_index());
        for entry in committed {
            if let EntryPayload::Command(command) = &entry.payload {
                println!(
                    "node {} applies {} at index {}",
                    node.id().0,
                    String::from_utf8_lossy(&command.0),
                    entry.index
                );
            }
        }
        let applied = node.commit_index();
        node.advance(applied);
    }
}
