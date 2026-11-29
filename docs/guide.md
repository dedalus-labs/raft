---
description: What a node asks of you, call by call.
---

# Driving a node

A node changes only when you call it. Call `tick` when your timer fires,
`step` when a peer's message arrives, and `propose` to replicate a command.

```rust
let effects = node.tick();
let effects = node.step(message);
let (index, effects) = node.propose(command)?;
```

Every call returns `Effects`. When `effects.persist` is set, write
`node.persistent()` to stable storage before anything else leaves the
process. Then send `effects.messages`, start a snapshot transfer to each
follower in `effects.send_snapshots`, and load the snapshot named by
`effects.install_snapshot` if there is one.

A leader is the one exception to persist-first. It may send its own
appends while the write is in flight, then report the write so its own log
counts toward commit:

```rust
let effects = node.disk_write_complete(node.persistent().log.last_index());
```

## Apply

Entries up to `commit_index` are committed. Apply the ones you have not
applied yet, in log order, then tell the node how far you got:

```rust
let committed = node.persistent().log.slice(node.last_applied() + 1, node.commit_index());
node.advance(node.commit_index());
```

## Time

The node never reads a clock. One tick is whatever unit you choose, and the
default timeouts expect one millisecond. To sleep only as long as needed,
ask for the next deadline:

```rust
let ticks = node.ticks_until_deadline();
```

## Snapshots

The library never holds snapshot bytes. Once your state machine has saved
its state at an applied index, compact the log up to it:

```rust
node.compact(applied_index)?;
```

When a follower needs a snapshot, the leader names it in
`effects.send_snapshots`. Move the bytes however you like, then report how
the transfer ended. `Failed` makes the leader try again.

```rust
node.report_snapshot(follower, SnapshotOutcome::Delivered);
```

## Membership

Add a server as a learner first, so it catches up without voting, then
promote it:

```rust
node.propose_config_change(ConfigChange::AddLearner(NodeId(4)))?;
node.propose_config_change(ConfigChange::AddVoter(NodeId(4)))?;
```

`ConfigChange::SetMembers` replaces several voters at once through joint
consensus.

## Reads

A linearizable read starts a round. Keep stepping the node as usual, and
serve the read once `read_index_ready` returns true and you have applied
past `read.index`.

```rust
let (read, effects) = node.request_read_index()?;
let ready = node.read_index_ready(read);
```

Built with `Config::new(id).with_read_only(ReadOnly::LeaseBased)`, a leader
serves reads without a round while its lease holds. Leases assume bounded
clock drift.

## Leadership transfer

```rust
let effects = node.transfer_leadership(NodeId(2))?;
```

The leader catches the target up, then tells it to start an election that
the other members will not refuse.
