---
description: What a node asks of you, call by call.
---

# Driving a node

Every call returns `Effects`. Act on them in this order.

```rust
let effects = node.tick();               // a timer fired
let effects = node.step(message);        // a peer's message arrived
let (index, effects) = node.propose(cmd)?;

if effects.persist { /* write node.persistent() */ }
for message in effects.messages { /* send */ }
for request in effects.send_snapshots { /* send a snapshot to request.to */ }
if let Some(meta) = effects.install_snapshot { /* load the snapshot */ }
```

A leader may send its own appends before the write finishes, then report
it:

```rust
let effects = node.disk_write_complete(node.persistent().log.last_index());
```

## Apply

```rust
let committed = node.persistent().log.slice(node.last_applied() + 1, node.commit_index());
// apply each entry's command, in order
node.advance(node.commit_index());
```

## Time

One tick is whatever you choose. The defaults expect one millisecond.

```rust
let ticks = node.ticks_until_deadline();  // sleep this long, then tick
```

## Snapshots

The library never holds snapshot bytes.

```rust
node.compact(applied_index)?;                         // after you saved state at that index
node.report_snapshot(follower, SnapshotOutcome::Delivered); // or Failed
```

## Membership

```rust
node.propose_config_change(ConfigChange::AddLearner(NodeId(4)))?;
node.propose_config_change(ConfigChange::AddVoter(NodeId(4)))?;
```

`SetMembers` changes several voters at once through joint consensus.

## Reads

```rust
let (read, effects) = node.request_read_index()?;
// send effects.messages, keep stepping
if node.read_index_ready(read) { /* serve the read once applied past read.index */ }
```

With `Config::new(id).with_read_only(ReadOnly::LeaseBased)`, a leader serves
reads without a round while its lease holds. Leases assume bounded clock drift.

## Leadership transfer

```rust
let effects = node.transfer_leadership(NodeId(2))?;
```
