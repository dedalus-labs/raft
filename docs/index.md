---
description: Sans-IO Raft for Rust. You bring the I/O.
---

# dedalus-raft

Sans-IO Raft for Rust. You bring the I/O.

No threads, sockets, disks or clocks inside. You feed it ticks and
messages. It tells you what to persist, what to send and what has
committed. Same inputs, same outputs, so every run can be replayed and
every bug reproduced.

```toml
[dependencies]
dedalus-raft = { git = "https://github.com/dedalus-labs/raft" }
```

```sh
git clone https://github.com/dedalus-labs/raft && cd raft
cargo run --example three_nodes
```

```text
node 3 leads term 1 after 187 ticks
node 1 applies x=1 at index 2
node 2 applies x=1 at index 2
node 3 applies x=1 at index 2
```

Index 1 is the no-op every new leader commits.

Inspired by Diego Ongaro's dissertation,
[Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation).

For agents: [llms.txt](https://oss.dedaluslabs.ai/raft/llms.txt) and
[llms-full.txt](https://oss.dedaluslabs.ai/raft/llms-full.txt).
