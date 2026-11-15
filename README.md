# Market-Data Recorder & Deterministic Order-Book Replay (`market-data-recorder`)

A deterministic **Binance Spot + Kraken Spot** raw market-data recorder, streaming versioned binary raw tape (`MDRTAPE1` v2 + LZ4 + rolling segments), zero-allocation fixed-point order-book reducer, live WebSocket/REST collector, crash/checkpoint recovery engine, and `as-of` cross-venue audit CLI written in **Rust**.

Designed as **Project B** in a matched trading infrastructure stack alongside [`execution-workstation`](https://github.com/shrivats2/execution-workstation) (**Project A · TypeScript/React/DuckDB**). See [`docs/COMPANION_CONTRACT.md`](docs/COMPANION_CONTRACT.md) for direct dataset export and SHA-256 verification across both systems.

---

## Key Engineering Guarantees

| Component | Module | Guarantee |
|---|---|---|
| **Zero-Alloc Fixed-Point & Tokens** | [`src/types.rs`](src/types.rs) | Register-parsed `FixedPoint(i64)` (`10^8` scale, zero floats) + `Copy` 32B `CompactToken` stack strings with zero-alloc streaming `hash_kraken_token` for Kraken CRC32 checks. |
| **Streaming Raw Tape & Segments** | [`src/tape.rs`](src/tape.rs) | `MDRTAPE1` (v1 & v2 LZ4-compressed) binary frames with `TapeStream` `O(1)`-memory iterator, `O(tail)` tail-seek restart recovery, torn EOF truncation, and `SegmentedTapeWriter` rolling files. |
| **Borrowed Adapters & Trades** | [`src/adapter.rs`](src/adapter.rs) | Zero-copy `RawValue` string extraction decoding snapshots, diffs, Kraken v2 book messages, and Binance/Kraken public market trades. |
| **Isolated Per-Venue Queues** | [`src/capture.rs`](src/capture.rs) | Separate bounded `tokio::sync::mpsc::channel` queues per exchange multiplexed via `tokio::select!` so burst drops on one venue isolate `IngestionOverflow` without invalidating healthy peer books. |
| **Live Public Exchange Collector** | [`src/live.rs`](src/live.rs) | Concurrent `tokio-tungstenite` (`native-tls`) + `reqwest` collector stitching Binance Spot WS diffs + REST snapshots and Kraken Spot WS v2 depth & trade streams with reconnect backoff. |
| **Independent Reducers & Oracle** | [`src/reducer.rs`](src/reducer.rs), [`src/oracle.rs`](src/oracle.rs) | Binance buffered bridge (`[99, 101]` -> snapshot `100`), duplicate skip, `[103, 103]` gap isolation, and forward recovery; Kraken post-message CRC32 (`3310070434`); parity verified vs `SlowReferenceOracle`. |
| **Cross-Venue `As-Of` Audit** | [`src/query.rs`](src/query.rs) | Per-venue independent validity and staleness gating (`SpreadStatus::Unusable` when stale/damaged) plus explicit passive-queue non-claim. |

---

## Quick Start

### Build, Lint, and Run Full Verification Suite

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --locked
cargo run --locked --release -- demo
```

### Observed Demo Output (`cargo run --locked --release -- demo`)

```text
Market-Data Recorder Demo Suite (Binance + Kraken, MDRTAPE1 v2)
  Clock policy                    : Sampled via SystemTime::now() UTC nanoseconds at ingress frame receipt prior to per-venue bounded mpsc channel enqueue; total cross-restart observation order uses persisted monotonic capture_ordinal.
  Sessions across restart         : [1, 2]
  Fast O(1) tail-seek recovery    : true
  Torn trailing bytes truncated   : 11 bytes
  Corrupt interior rejected       : true
  Checkpoint v2 rejected          : true
  Full vs checkpoint hash match   : true (79f68e188b57fc33)
  Binance gap detected & restored : true
  Stale cross-venue edge blocked  : true
  Per-venue bounded queue isolation: drained_lost=0 | binance_lost=20 | kraken_lost=0
  Workstation export              : 3 quotes, 1 trades (sha256=6f668a8d83113266)
```

### Live Public Exchange Capture & CLI Commands

```bash
# Record live public Binance Spot + Kraken WebSocket v2 feeds into an LZ4 raw tape
cargo run --release -- live --duration-secs 10 --tape live_capture.tape

# Streamingly verify tape header, CRCs, compression ratio, and ordinal monotonicity in O(1) memory
cargo run --release -- verify --tape live_capture.tape

# Replay tape & save/resume verified checkpoint v1
cargo run --release -- replay --tape live_capture.tape --save-checkpoint ckpt.json
cargo run --release -- replay --tape live_capture.tape --checkpoint ckpt.json

# Query deterministic as-of state & stale-spread gating
cargo run --release -- as-of --tape live_capture.tape --ordinal 6 --staleness-ms 500
cargo run --release -- as-of --tape live_capture.tape --receipt-ns 1731000002520000000 --staleness-ms 500

# Export validated quotes, trades & L2 snapshots for Project A (execution-workstation)
cargo run --release -- export-workstation --tape live_capture.tape --out-dir ./export --dataset-id recorded-mdr-demo-v1

# Run separated release benchmarks
cargo run --locked --release -- bench --events 10000 --runs 7 --warmup 2 --out benchmarks/results/latest.json
```

---

## Release Benchmark Highlights

Measured in `--release` on Windows `x86_64` (16 logical cores, `rustc 1.89.0`, `7` measured runs x `10,000` events after `2` warmups, Peak RSS `12.90 MiB` — see [`docs/BENCHMARK.md`](docs/BENCHMARK.md)):

- **Isolated in-memory mutation** (zero-alloc `Copy` `BookLevel` `BTreeMap` `apply_side_slice` + streaming Kraken CRC32 + `TopOfBook`): **2,065,415 events/sec** | **`p50 = 475 ns`**, `p99 = 657 ns`
- **Full parse-to-publish** (borrowed `RawValue` JSON -> `FixedPoint` -> `BTreeMap` + Kraken CRC32 -> `TopOfBook`): **737,525 events/sec** | **`p50 = 1,334 ns`**, `p99 = 1,973 ns`
- **Streaming LZ4 v2 disk replay** (`O(1)` `TapeStream` read + CRC32 + LZ4 decompress + decode + reduce): **607,024 events/sec** | **`p50 = 1,672 ns`**, `p99 = 1,686 ns`

---

## Documentation Index

- [`docs/DESIGN.md`](docs/DESIGN.md): Zero-allocation stack tokens, `O(1)` streaming tape & tail-seek recovery, rolling segments, live collector, and per-venue queue isolation.
- [`docs/INCIDENT_REPORT.md`](docs/INCIDENT_REPORT.md): Gap/stale-spread audit walkthrough + verified 4s live Binance Spot & Kraken v2 capture trace.
- [`docs/BENCHMARK.md`](docs/BENCHMARK.md): Separated microbenchmarks, optimization delta (`4.43x` mutation speedup), and LZ4 replay throughput.
- [`docs/COMPANION_CONTRACT.md`](docs/COMPANION_CONTRACT.md): Dataset schema & SHA-256 compatibility with Project A (`execution-workstation`).
