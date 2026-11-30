---
description: Run the cluster simulator and the property suite.
---

# Simulator

The simulator runs four nodes under message loss, duplication, reordering,
partitions and crashes, and checks the safety properties after every step.

```sh
cargo test --test simulation
```

To search longer, raise the case count first:

```sh
export HEGEL_TEST_CASES=5000
```

```sh
cargo test --test simulation
```

To see how many terms, elections and commits each case reached, turn on
statistics:

```sh
export HEGEL_STATISTICS=1
```

```sh
cargo test --test simulation -- --nocapture
```

The property suite feeds a single node arbitrary events:

```sh
cargo test --test property
```
