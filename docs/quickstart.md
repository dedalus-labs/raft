---
description: Run three nodes in memory, then embed one in your program.
---

# Quick start

```sh
cargo run --example three_nodes
```

The whole example: three nodes, one in-memory network, one command.

```rust
--8<-- "examples/three_nodes.rs"
```

`handle` is the only rule you must get right: persist before you send. A
vote or an acknowledgment that leaves before its write can let two leaders
win the same term.
