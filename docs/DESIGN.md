# Architecture & Design Specification (`market-data-recorder`)

## 1. System Purpose & Trust Boundaries

`market-data-recorder` is a deterministic raw market-data recorder, streaming rolling-segment binary tape store (`MDRTAPE1` v3 + LZ4 + sparse `.idx`, backward-compatible with v1/v2), zero-allocation streaming JSON decoder & stack-token order-book reducer (Binance Spot + Kraken Spot), dedicated non-Tokio OS persistence writer, self-healing multi-pair WebSocket/REST collector, crash/checkpoint recovery engine, and `as-of` cross-venue audit CLI written in Rust.

Core design boundaries:
- **Zero-allocation stack book levels (`src/types.rs`)**: Prices and quantities parse into `FixedPoint(i64)` (`10^8` scale) via register-based byte accumulation without intermediate `format!` strings. `BookLevel` derives `Copy` using a stack-resident 32-byte ASCII `CompactToken` (`hash_kraken_token`), eliminating heap `String` allocations on order-book updates and Kraken CRC32 checks.
- **Zero-allocation `DeserializeSeed` JSON decoding & batched Kraken routing (`src/adapter.rs`)**: Hot-path JSON decoding uses custom `DeserializeSeed` visitors streaming Binance `[p, q]` arrays and Kraken `{price, qty}` arrays directly into reusable `AdapterScratch` (`bids`/`asks`/`trade_id_buf`) buffers (`decode_record_with_scratch`), avoiding per-message `Vec`/`String` allocations while preserving per-item `symbol` routing.
- **Crossed single-venue BBO rejection & bounded depth (`src/reducer.rs`)**: Every Binance or Kraken book mutation enforces `best_bid < best_ask` (flagging any crossed single-venue top-of-book with `InvalidReason::CrossedBook`) and trims outer ticks beyond `MAX_BOOK_LEVELS_PER_SIDE = 4096` to bound memory on multi-day sessions.
- **Explicit non-claim on passive fills (`PASSIVE_QUEUE_NON_CLAIM`)**: Aggregated L2 price-level books track total visible size at each price level only; passive queue position and fill probability for resting orders cannot be claimed from tape replay alone.

## 2. Streaming Rolling-Segment Raw Tape & Dedicated OS Disk Thread (`src/tape.rs`, `src/capture.rs`)

### Binary Layout (`MDRTAPE1`, Format v1, v2 & v3)

| Region | Offset / Size | Contents |
|---|---|---|
| File Header | `0..32` (`TAPE_HEADER_LEN = 32`) | Magic `b"MDRTAPE1"` (8B), `format_version: u16` LE (`1` raw, `2` 16B-symbol LZ4, `3` variable `<=64B` symbol LZ4), reserved (2B), `created_utc_ns: u64` LE, trailing reserve (12B) |
| Record Frame | Variable | `body_len: u32` LE + `body` (`55B` v1 / `56B` v2 / `41B+inst_len` v3 + payload) + `crc32: u32` LE |
| Sparse Sidecar Index | `.idx` (`24B` / entry) | `(capture_ordinal: u64 LE, prior_high_water_receipt_ns: u64 LE, raw_offset: u64 LE)` written on writer start and every `INDEX_STRIDE = 64` aligned ordinals |

- **Zero-allocation hot-path write & read (`TapeWriter::append_fast`, `TapeStream::read_next_borrowed`, `UnifiedTapeStream::for_each_borrowed`)**: Writers reuse `body_scratch`/`lz4_scratch`; streaming verification and replay decompress LZ4 payloads directly into `decomp_scratch` (`lz4_flex::block::decompress_into` with `MAX_RECORD_RAW_BYTES` bounds checks), keeping disk replay and `verify` heap-allocation-free per record.
- **Crash-safe rolling segments, single-run `session_id`, & multi-segment checkpoints (`TapeSink` + `UnifiedTapeStream`)**: When rolling past `--max-segment-bytes`, `SegmentedTapeWriter::append_fast` flushes the active file, carries `RollCarry` state (`session_id`, `next_ordinal`, `total_records`, `high_water_receipt_ns`), creates & `sync_all()`s `segment_{n+1}.tape` **before** atomically switching `manifest.active_segment`, preventing double-counting on mid-roll crashes. `ReplayCheckpoint` records `segment_name` + `raw_offset` (paired cleanly with `stats.last_segment_name` even when `records_replayed == 0`).
- **True `O(log S + log K)` direct file-seek `.idx` binary search (`locate_sparse_index_entry`)**: Probing only `read_idx_entry_at(..., 0)` across segments (`O(log S)`) and bisecting 24-byte slices directly on disk inside the chosen `.idx` file (`O(log K)`), using monotonic `prior_high_water_receipt_ns` so `ReceiptNs` seeks never miss out-of-order cross-venue frames.
- **Dedicated non-Tokio OS writer thread (`src/capture.rs`)**: `CaptureIngress::try_submit` enqueues into separate per-venue bounded in-memory `VecDeque`s guarded by a short `Mutex` + `Condvar` (never waiting on disk). All `sync_data()` (`fsync`) calls and atomic manifest renames execute on the dedicated `mdr-tape-writer` OS thread so Tokio async workers are never stalled.

## 3. Strict Symbol Routing & Self-Healing Multi-Pair Collector (`src/live.rs`)

- **Fail-fast config & strict symbol attribution**: `LiveCaptureConfig::public_pairs` returns `Result<Self, RecorderError>` (failing fast on malformed specs). Both Binance (`CombinedOrDirect` + `RawValue`) and Kraken (`process_kraken_frame`) reject unmapped symbols (`unknown_symbol_frames` telemetry — never falling back to `unwrap_or(0)`) and automatically split heterogeneous multi-symbol Kraken `data[]` batches cleanly into per-instrument frames.
- **Self-healing watchdogs**: Configurable Kraken depth (`--kraken-depth 100` default; validated against `[10, 25, 100, 500, 1000]`), WS idle timeouts, REST `/api/v3/depth` retries, and `500 ms` `resync_cooldown` watchdogs recovering initial or repeated `Uninitialized`/`SequenceGap`/`CrossedBook`/`ChecksumMismatch` states cleanly.

## 4. Oracle Cross-Checks & Regression Verification (`src/oracle.rs`)

- Independent `SlowReferenceOracle` mirrors exact Binance bridging/gap rules, Kraken CRC32 verification, and `CrossedBook` checks across 60 seeded deterministic updates (`levels_match` and `canonical_books_digest` parity).
- 23 unit/integration/benchmark/local-mock WS+HTTP regression tests guard v2/v3 compatibility, crash/roll manifest recovery, out-of-order `.idx` seeks, empty-instrument checkpoints, mixed Kraken batches, unknown-symbol drops, and watchdog self-healing in CI.
