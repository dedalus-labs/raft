# raft

Raft consensus you drive yourself.

`dedalus-raft` is a Raft state machine with no threads, sockets, disks or clocks inside.
You feed it ticks and messages. It tells you what to persist, what to send and what has
committed. That keeps it deterministic, so the same inputs always give the same outputs,
and it fits whatever runtime, transport and storage you already have.

It started from Diego Ongaro's dissertation,
[Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation), and
grows from there. [DISSERTATION_CHECKLIST.md](DISSERTATION_CHECKLIST.md) maps each rule
of the dissertation to the code that implements it.

## What's in it

- Leader election with PreVote and check-quorum
- Log replication with pipelining and batching
- Membership changes, one server at a time or by joint consensus, plus learners
- Log compaction and snapshot install
- Leadership transfer
- Linearizable reads by read index or by lease

## Using it

```toml
[dependencies]
dedalus-raft = { git = "https://github.com/dedalus-labs/raft" }
```

The crate docs walk through a three-node cluster in memory: electing a leader,
replicating a command and applying it. The short version:

```rust
let mut node = RaftNode::new(Config::new(NodeId(1)), &[NodeId(1), NodeId(2), NodeId(3)]);

let effects = node.tick();          // or node.step(message), or node.propose(command)
// 1. Write the persistent state if `effects.persist`.
// 2. Send `effects.messages`.
// 3. Apply entries up to `node.commit_index()`, then call `node.advance(index)`.
```

[BasisDB](https://github.com/dedalus-labs/basisdb) is built on it.

## License

MIT
