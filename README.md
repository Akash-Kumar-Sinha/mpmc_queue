# Bounded MPMC Queue

This repository contains a bounded multi-producer multi-consumer queue implemented in Rust using only the standard library for the queue itself.

## Implementation

The queue implementation is in [src/bounded_queue/mod.rs](/home/aks/vs_stuff/Development/production/mpmc_queue/src/bounded_queue/mod.rs) and implements the trait defined in [src/bounded_queue/lib.rs](/home/aks/vs_stuff/Development/production/mpmc_queue/src/bounded_queue/lib.rs).

Synchronization approach:

- `Arc<Mutex<Inner<T>>>` stores the shared queue state so the queue can be safely used across threads
- `Condvar` `not_full` blocks producers when the queue is full
- `Condvar` `not_empty` blocks consumers when the queue is empty
- The queue is backed by a linked-list structure

This implementation uses:

- No external dependencies for the queue implementation
- No `unsafe`
- Blocking and non-blocking APIs: `push`, `pop`, `try_push`, `try_pop`

## Tests

The test suite covers:

- Single-threaded FIFO behavior
- Non-blocking push/pop behavior
- Multi-producer multi-consumer contention
- Blocking behavior when full/empty
- A simple stress test under contention

Run tests with:

```bash
cargo test
```

## Benchmarks

Benchmark code is in [src/bounded_queue/benchmark.rs](/home/aks/vs_stuff/Development/production/mpmc_queue/src/bounded_queue/benchmark.rs).

The benchmark measures throughput across:

- Producer/consumer pairs: `1, 2, 4, 8, 16`
- Queue capacities: `64, 256, 1024`
- Asymmetric workloads: `8 producers / 2 consumers` and `2 producers / 8 consumers`

Run benchmarks with:

```bash
cargo test -- --ignored --nocapture
```

### Benchmark Results

Recorded on this codebase with `ops = 10_000` per producer:

```text
P=1 C=1 cap=64 -> 970872.09 ops/sec
P=2 C=2 cap=64 -> 876653.71 ops/sec
P=4 C=4 cap=64 -> 848036.96 ops/sec
P=8 C=8 cap=64 -> 714478.26 ops/sec
P=16 C=16 cap=64 -> 838905.75 ops/sec

P=1 C=1 cap=256 -> 1294296.82 ops/sec
P=2 C=2 cap=256 -> 1085609.57 ops/sec
P=4 C=4 cap=256 -> 931013.19 ops/sec
P=8 C=8 cap=256 -> 893584.29 ops/sec
P=16 C=16 cap=256 -> 903661.24 ops/sec

P=1 C=1 cap=1024 -> 1273503.54 ops/sec
P=2 C=2 cap=1024 -> 1164171.29 ops/sec
P=4 C=4 cap=1024 -> 968799.61 ops/sec
P=8 C=8 cap=1024 -> 918542.75 ops/sec
P=16 C=16 cap=1024 -> 966420.62 ops/sec

P=8 C=2 cap=256 -> 347389.53 ops/sec
P=2 C=8 cap=256 -> 1455957.77 ops/sec
```
