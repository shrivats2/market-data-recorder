# Market-Data Recorder & Deterministic Order-Book Replay (`market-data-recorder`)

A deterministic **Binance Spot + Kraken Spot** raw market-data recorder, versioned append-only binary raw tape (`MDRTAPE1`), fixed-point order-book reducer, crash/checkpoint recovery engine, bounded async capture pipeline, and `as-of` cross-venue audit CLI written in **Rust**.

Designed as **Project B** in a matched low-latency trading infrastructure stack alongside [`execution-workstation`](https://github.com/shrivats2/execution-workstation) (**Project A · TypeScript/React/DuckDB**). See [`docs/COMPANION_CONTRACT.md`](docs/COMPANION_CONTRACT.md) for direct dataset export and SHA-256 verification across both systems.

---

## Key Engineering Guarantees

| Component | Module | Guarantee |
|---|---|---|
| **Fixed-Point & Tokens** | [`src/types.rs`](src/types.rs) | Prices/quantities stored as `FixedPoint(i64)` (`10^8` scale); zero `f32`/`f64` arithmetic; original decimal strings preserved for Kraken CRC32 checksums. |
| **Append-Only Raw Tape** | [`src/tape.rs`](src/tape.rs) | Versioned `MDRTAPE1` (v1) binary records with `session_id`, strictly monotonic `capture_ordinal`, ingress `receipt_ns`, optional `venue_time_ns`, raw bytes, and per-frame CRC32. |
| **Crash & Corrupt Detection** | [`src/tape.rs`](src/tape.rs), [`src/checkpoint.rs`](src/checkpoint.rs) | Incomplete EOF tail bytes truncated cleanly on restart across new session IDs; corrupt interior bytes raise `CorruptInteriorRecord`; checkpoint schema mismatches raise `CheckpointVersionMismatch`. |
| **Bounded Ingress Pipeline** | [`src/capture.rs`](src/capture.rs) | Bounded `tokio::sync::mpsc::channel` with `try_submit` overflow protection (`DroppedOverflow`) emitting explicit `Channel::IngestionLoss` intervals onto tape instead of blocking or unbounded allocation. |
| **Venue Book Reducers** | [`src/reducer.rs`](src/reducer.rs) | Binance buffered snapshot+bridge (`[99, 101]` -> snapshot `100`), duplicate suppression, `[103, 103]` gap detection, and forward snapshot+bridge recovery; Kraken post-message top-10 CRC32 check (exact official worked example `3310070434`). |
| **Slow Oracle Cross-Check** | [`src/oracle.rs`](src/oracle.rs) | Independent sorted-`Vec` `SlowReferenceOracle` cross-validated against `BTreeMap` `DualVenueReducer` over 60 seeded deterministic updates (including zero-quantity deletions and digest parity). |
| **Cross-Venue `As-Of` Audit** | [`src/query.rs`](src/query.rs) | Per-venue independent validity and age gating against `staleness_threshold_ms`; suppresses false arbitrage spreads when one venue is invalid or stale (`SpreadStatus::Unusable`). |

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
Market-Data Recorder Demo Suite (Binance + Kraken)
  Clock policy                    : Sampled via SystemTime::now() UTC nanoseconds at ingress frame receipt prior to bounded mpsc channel enqueue; total cross-restart observation order uses persisted monotonic capture_ordinal.
  Sessions across restart         : [1, 2]
  Torn trailing bytes truncated   : 11 bytes
  Corrupt interior rejected       : true
  Checkpoint v2 rejected          : true
  Full vs checkpoint hash match   : true (651ecd2055a5c216)
  Binance gap detected & restored : true
  Stale cross-venue edge blocked  : true
  Bounded queue drained/slow-lost : drained_lost=0 | overflow_lost=22
  Workstation export              : 3 quotes (sha256=cb61a9c72ab36f28)
```

### CLI Commands

```bash
# Verify tape header, CRCs, and ordinal monotonicity
cargo run --release -- verify --tape path/to/capture.tape

# Replay tape & save/resume verified checkpoint v1
cargo run --release -- replay --tape path/to/capture.tape --save-checkpoint ckpt.json
cargo run --release -- replay --tape path/to/capture.tape --checkpoint ckpt.json

# Query deterministic as-of state & stale-spread gating
cargo run --release -- as-of --tape path/to/capture.tape --ordinal 5 --staleness-ms 500
cargo run --release -- as-of --tape path/to/capture.tape --receipt-ns 1731000002520000000 --staleness-ms 500

# Export validated quotes & L2 snapshots for Project A (execution-workstation)
cargo run --release -- export-workstation --tape path/to/capture.tape --out-dir ./export --dataset-id recorded-mdr-demo-v1

# Run release benchmarks (full parse-to-publish vs in-memory mutation)
cargo run --locked --release -- bench --events 10000 --runs 7 --warmup 2 --out benchmarks/results/latest.json
```

---

## Release Benchmark Highlights

Measured in `--release` on Windows `x86_64` (16 logical cores, `rustc 1.89.0`, `7` measured runs x `10,000` events after `2` warmup runs, `12.49 MiB` Peak RSS — see [`docs/BENCHMARK.md`](docs/BENCHMARK.md)):

- **Full parse-to-publish** (`RawValue` JSON decode -> `FixedPoint` -> `BTreeMap` + Kraken CRC32 -> `TopOfBook`): **338,138 events/sec** | `p50 = 2,929 ns`, `p99 = 3,701 ns`
- **Isolated in-memory mutation** (pre-parsed updates -> `BTreeMap` + Kraken CRC32 -> `TopOfBook`): **466,173 events/sec** | `p50 = 2,104 ns`, `p99 = 3,512 ns`

---

## Documentation Index

- [`docs/DESIGN.md`](docs/DESIGN.md): Tape wire format, Binance/Kraken state machines, clock policy, mutation-test verification, and passive queue non-claim.
- [`docs/INCIDENT_REPORT.md`](docs/INCIDENT_REPORT.md): Walk-through of Binance sequence gap `[103, 103]` and apparent `+10.3` cross-venue edge rejected due to stale Kraken book.
- [`docs/BENCHMARK.md`](docs/BENCHMARK.md): Separated benchmark methodology and complete percentile distributions.
- [`docs/COMPANION_CONTRACT.md`](docs/COMPANION_CONTRACT.md): Dataset schema & SHA-256 compatibility with Project A (`execution-workstation`).
