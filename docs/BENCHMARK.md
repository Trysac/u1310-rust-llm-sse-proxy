# Benchmark

`tests/benchmark.rs` measures sustained throughput of the full proxy path (built-in HTTP client → parser → quota charge → forwarding) against a local mock upstream that serves 4096 recorded-style events (about 4 MiB) from memory.

Run it with:

```sh
cargo test --test benchmark -- --nocapture
```

It prints the measured bytes per second and asserts a conservative floor of 200,000 bytes/s so slow CI machines stay green. Numbers are machine-dependent, so none are recorded here: treat the printed measurement, not the floor, as the result.
