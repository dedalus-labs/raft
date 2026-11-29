---
description: Run the cluster simulator and the property suite.
---

# Simulator

The simulator runs four nodes under message loss, duplication, reordering,
partitions and crashes, and checks the safety properties after every step.

```sh
cargo test --test simulation
```

Search longer by raising the case count:

```sh
HEGEL_TEST_CASES=5000 cargo test --test simulation
```

See how many terms, elections and commits each case reached:

```sh
HEGEL_STATISTICS=1 cargo test --test simulation -- --nocapture
```

The property suite feeds a single node arbitrary events:

```sh
cargo test --test property
```
