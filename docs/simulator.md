---
description: Run the cluster simulator and the property suite.
---

# Simulator

Four nodes under message loss, duplication, reordering, partitions and
crashes, checked after every step.

```sh
cargo test --test simulation
HEGEL_TEST_CASES=5000 cargo test --test simulation
HEGEL_STATISTICS=1 cargo test --test simulation -- --nocapture
```

The last one prints how many terms, elections and commits each case
reached.

```sh
cargo test --test property      # one node, arbitrary events
cargo test                      # everything
```
