---
description: Run three nodes in memory.
---

# Quick start

```sh
cargo run --example three_nodes
```

Three nodes share one in-memory network. `round` ticks every node once and
delivers every message in flight. The loop runs rounds until a leader
emerges, proposes one command, runs rounds until every node has committed
it, then applies it everywhere.

`handle` carries the one rule you must get right: persist before you send.
A vote or an acknowledgment that leaves before its write can let two
leaders win the same term. A leader may send its own appends first and
report the write afterwards with `disk_write_complete`.

```rust
--8<-- "examples/three_nodes.rs:example"
```
