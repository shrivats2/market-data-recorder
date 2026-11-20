# Market-Data Recorder & Deterministic Order-Book Replay (`market-data-recorder`)

A deterministic **Binance Spot + Kraken Spot** raw market-data recorder, rolling-segment versioned binary raw tape (`MDRTAPE1` v2 + LZ4 + sparse `.idx`), zero-allocation stack-token order-book reducer, self-healing multi-pair WebSocket/REST collector, crash/checkpoint recovery engine, and `as-of` cross-venue audit CLI written in **Rust**.

Designed as **Project B** alongside [`execution-workstation`](https://github.com/shrivats2/execution-workstation) (**Project A · TypeScript/React/DuckDB**). See [`docs/COMPANION_CONTRACT.md`](docs/COMPANION_CONTRACT.md) for direct JSONL + SHA-256 dataset interoperability.

---

## Architecture & Verified Guarantees

| Component | Module | Guarantee |
|---|---|---|
| **Zero-Alloc Tokens & Time** | [`src/types.rs`](src/types.rs) | Register-parsed `FixedPoint(i64)` (`10^8` scale), `Copy` 32B `CompactToken` stack strings, zero-alloc `hash_kraken_token`, `CrossedBook` error type, and `parse_rfc3339_ns`. |
| **Zero-Alloc Rolling Tape** | [`src/tape.rs`](src/tape.rs) | Scratch-reusing `append_fast` (`MDRTAPE1` v1 & v2 LZ4), sparse `.idx` sidecars queried via `locate_sparse_index_entry` (`scan-raw`), single-run `session_id` preserved across rolling `segment_XXXXXX.tape` splits, `UnifiedTapeStream::open_at` `O(1)` memory + multi-segment checkpoint recovery (`ReplayCheckpoint.segment_name`), and `O(tail)` crash restart. |
| **Borrowed Adapters & Batches** | [`src/adapter.rs`](src/adapter.rs) | Borrowed `RawValue` decoding iterating every item in batched Kraken `data[]` envelopes, extracting RFC3339 trade timestamps and Binance ms clocks. |
| **Depth & Crossed-Book Guards** | [`src/reducer.rs`](src/reducer.rs), [`src/oracle.rs`](src/oracle.rs) | Binance buffered bridging (`[99, 101]` -> `100`), gap detection/recovery, Kraken top-10 CRC32 (`3310070434`), single-venue `best_bid < best_ask` enforcement, `MAX_BOOK_LEVELS_PER_SIDE = 4096`, and `SlowReferenceOracle` parity. |
| **Group-Commit & Isolated Queues** | [`src/capture.rs`](src/capture.rs) | Separate per-venue bounded Tokio `mpsc` channels (`tokio::select!`) isolating overflow per venue + periodic `500 ms`/`256`-frame group-commit manifest/disk flushes. |
| **Self-Healing Multi-Pair Live Collector** | [`src/live.rs`](src/live.rs) | Exact-quote multi-pair subscriptions (`BTC-USDT` -> `btcusdt` + `BTC/USDT`, plus explicit `INST=binance:kraken` overrides), single-pass `CombinedOrDirect` WS envelope decode, WS idle read timeouts, REST retry loops, and `500 ms` `resync_cooldown` watchdogs healing initial or repeated snapshot/gap/checksum failures cleanly. |

---

## Quick Start

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --locked
cargo run --locked --release -- demo
```

### Live Multi-Pair Capture & Rolling Segment CLI

```bash
# Record live public Binance Spot + Kraken WS v2 feeds across multiple pairs into rolling 32 KiB LZ4 segments
# (supports explicit venue overrides like --pairs BTC-USD=btcusdt:BTC/USD)
cargo run --release -- live --pairs BTC-USDT,ETH-USDT --max-segment-bytes 32768 --duration-secs 10 --tape ./live_segments

# Streamingly verify single files or multi-segment directories in O(1) memory
cargo run --release -- verify --tape ./live_segments

# Seek and inspect raw recorded frames via binary search over sparse .idx sidecars
cargo run --release -- scan-raw --tape ./live_segments --ordinal 50 --limit 3

# Replay individual instruments & inspect historical point-in-time state
cargo run --release -- replay --tape ./live_segments --instrument BTC-USDT
cargo run --release -- as-of --tape ./live_segments --instrument BTC-USDT --ordinal 100 --staleness-ms 500

# Export validated quotes, trades (with real venue timestamps), & L2 depth for Project A
cargo run --release -- export-workstation --tape ./live_segments --instrument BTC-USDT --out-dir ./export --dataset-id live-btc-v1

# Run full separated benchmarks (light 2-level, heavy 50-level on 1000-deep book, zero-alloc append, LZ4 stream replay)
cargo run --locked --release -- bench --events 10000 --runs 7 --warmup 2 --out benchmarks/results/latest.json
```

---

## Observed Release Benchmark Summary

Windows `x86_64`, 16 logical cores, `rustc 1.89.0`, `--release`, Peak RSS `18.40 MiB` — full breakdown in [`docs/BENCHMARK.md`](docs/BENCHMARK.md):

- **`in_memory_book_mutation`** (2-level light updates): **2,221,193 events/s** (`p50 = 440 ns`, `p99 = 626 ns`)
- **`full_parse_to_publish`** (JSON decode -> book -> Kraken CRC32 -> BBO): **742,416 events/s** (`p50 = 1,328 ns`, `p99 = 1,814 ns`)
- **`heavy_50level_on_1000deep`** (50-level batch on **1,000-level deep book**): **540,254 events/s** (`p50 = 1,775 ns`, `p99 = 2,718 ns`)
- **`zero_alloc_tape_append`** (LZ4 v2 + CRC32 + sparse `.idx` + flush): **923,657 events/s** (`p50 = 975 ns`, `p99 = 1,171 ns`)
- **`streaming_lz4_tape_replay`** (`O(1)` file read + decode + reduce): **603,278 events/s** (`p50 = 1,644 ns`, `p99 = 1,684 ns`)

---

## Documentation Index

- [`docs/DESIGN.md`](docs/DESIGN.md): Zero-alloc `append_fast`, rolling segments, sparse `.idx` binary search, multi-segment checkpoints, crossed-book rejection, and self-healing live watchdog design.
- [`docs/INCIDENT_REPORT.md`](docs/INCIDENT_REPORT.md): Gap/crossed-book/stale-spread audits plus verified same-quote `197`-frame multi-pair live capture (`BTC-USDT` & `ETH-USDT`) and indexed `scan-raw` output.
- [`docs/BENCHMARK.md`](docs/BENCHMARK.md): Light 2-level, heavy 50-level 1,000-deep book, write-path, and streaming replay benchmarks with bottleneck analysis.
- [`docs/COMPANION_CONTRACT.md`](docs/COMPANION_CONTRACT.md): Dataset schema & SHA-256 compatibility with Project A (`execution-workstation`).
