# Market-Data Recorder & Deterministic Order-Book Replay (`market-data-recorder`)

A deterministic **Binance Spot + Kraken Spot** raw market-data recorder, rolling-segment versioned binary raw tape (`MDRTAPE1` v3 + LZ4 + sparse `.idx`, backward-compatible with v1/v2), zero-allocation streaming JSON decoder & stack-token order-book reducer, dedicated non-Tokio OS disk persistence thread, self-healing multi-pair WebSocket/REST collector, crash/checkpoint recovery engine, and `as-of` cross-venue audit CLI written in **Rust**.

Designed as **Project B** alongside [`execution-workstation`](https://github.com/shrivats2/execution-workstation) (**Project A · TypeScript/React/DuckDB**). See [`docs/COMPANION_CONTRACT.md`](docs/COMPANION_CONTRACT.md) for direct JSONL + SHA-256 dataset interoperability.

---

## Architecture & Verified Guarantees

| Component | Module | Guarantee |
|---|---|---|
| **Zero-Alloc Tokens & Time** | [`src/types.rs`](src/types.rs) | Register-parsed `FixedPoint(i64)` (`10^8` scale), `Copy` 32B `CompactToken` stack strings, zero-alloc `hash_kraken_token`, `CrossedBook` error type, and `parse_rfc3339_ns`. |
| **Zero-Alloc Rolling Tape** | [`src/tape.rs`](src/tape.rs) | `MDRTAPE1` v3 (`<=64B` symbols, reads v1/v2/v3), `read_next_borrowed` / `for_each_borrowed` with reusable LZ4 decompression scratch, `O(log S + log K)` direct file-seek binary search over sparse `INDEX_STRIDE = 64` `.idx` sidecars (monotonic high-water `receipt_ns`), crash-safe `active_segment` roll accounting, single-run `session_id` preservation, and `ReplayCheckpoint.segment_name` resume. |
| **Zero-Alloc Seed Adapters** | [`src/adapter.rs`](src/adapter.rs) | Custom Serde `DeserializeSeed` streaming JSON arrays (`AdapterScratch` `bids`/`asks`/`trade_id_buf`) with zero per-message heap `Vec`/`String` churn + per-item `symbol` preservation on Kraken batches. |
| **Depth & Crossed-Book Guards** | [`src/reducer.rs`](src/reducer.rs), [`src/oracle.rs`](src/oracle.rs) | Binance buffered bridging (`[99, 101]` -> `100`), gap detection/recovery, Kraken top-10 CRC32 (`3310070434`), single-venue `best_bid < best_ask` enforcement, `MAX_BOOK_LEVELS_PER_SIDE = 4096`, `apply_borrowed_event`, and `SlowReferenceOracle` parity. |
| **OS Writer Thread & Isolated Queues** | [`src/capture.rs`](src/capture.rs) | Per-venue bounded queues drained by a dedicated non-Tokio OS persistence thread (`mdr-tape-writer`) so synchronous `sync_data()` (`fsync`) and atomic manifest renames never stall Tokio scheduler workers. |
| **Self-Healing Multi-Pair Live Collector** | [`src/live.rs`](src/live.rs) | Fail-fast `--pairs` validation, strict symbol attribution rejecting unknown pairs (`unknown_sym` counter — never `unwrap_or(0)` poisoning), mixed Kraken `data[]` splitting, configurable `--kraken-depth 100`, single-pass `CombinedOrDirect` decode, WS idle read timeouts, REST retries, and `500 ms` `resync_cooldown` watchdogs healing initial/repeated failures cleanly. |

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
# Record live public Binance Spot + Kraken WS v2 feeds (`depth=100`) into rolling 32 KiB LZ4 segments
# (supports explicit venue overrides like --pairs BTC-USD=btcusdt:BTC/USD)
cargo run --release -- live --pairs BTC-USDT,ETH-USDT --max-segment-bytes 32768 --kraken-depth 100 --duration-secs 10 --tape ./live_segments

# Streamingly verify single files or multi-segment directories in O(1) memory & zero per-record heap alloc
cargo run --release -- verify --tape ./live_segments

# Seek and inspect raw recorded frames via O(log S + log K) direct file seeks on sparse .idx sidecars
cargo run --release -- scan-raw --tape ./live_segments --ordinal 65 --limit 3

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

Windows `x86_64`, 16 logical cores, `rustc 1.89.0`, `--release`, Peak RSS `18.42 MiB` — honest high-sample breakdown in [`docs/BENCHMARK.md`](docs/BENCHMARK.md):

- **`in_memory_book_mutation`** (64-tick spread + deletes): **1,960,274 events/s** (`p50 = 493 ns`, `p99 = 745 ns`, `samples = 1,099`)
- **`full_parse_to_publish`** (Zero-alloc `DeserializeSeed` -> book -> Kraken CRC32 -> BBO): **675,032 events/s** (`p50 = 1,357 ns`, `p99 = 2,903 ns`, `samples = 1,099`)
- **`heavy_50level_on_1000deep`** (50-level batch w/ deletes on **1,000-level deep book**): **214,842 events/s** (`p50 = 4,281 ns`, `p99 = 7,756 ns`, `samples = 315`)
- **`zero_alloc_tape_append`** (LZ4 v3 + CRC32 + sparse `.idx`): **916,277 events/s** (`p50 = 473 ns`, `p99 = 5,510 ns`, `samples = 1,099`)
- **`durable_group_commit_256`** (`append_fast` + real `sync_data()` `fsync` & manifest rename every 256 frames): **90,227 events/s** (`p50 = 782 ns`, `p99 = 48,868 ns`, `samples = 96`)
- **`streaming_lz4_tape_replay`** (Zero-alloc `read_next_borrowed` + CRC32 + LZ4 + `DeserializeSeed`): **529,753 events/s** (`p50 = 1,712 ns`, `p99 = 3,559 ns`, `samples = 1,092`)

---

## Documentation Index

- [`docs/DESIGN.md`](docs/DESIGN.md): `MDRTAPE1` v3 layout, non-Tokio OS persistence thread, `O(log S + log K)` `.idx` direct seek, crash-safe segment rolls, and live symbol isolation.
- [`docs/INCIDENT_REPORT.md`](docs/INCIDENT_REPORT.md): Gap/crossed-book/stale-spread audits plus verified `828`-frame v3 multi-pair live capture (`BTC-USDT` & `ETH-USDT`) and direct `.idx` seek at ordinal `65`.
- [`docs/BENCHMARK.md`](docs/BENCHMARK.md): Light 2-level, heavy 50-level 1,000-deep book, write-path, and streaming replay benchmarks with bottleneck analysis.
- [`docs/COMPANION_CONTRACT.md`](docs/COMPANION_CONTRACT.md): Dataset schema & SHA-256 compatibility with Project A (`execution-workstation`).
