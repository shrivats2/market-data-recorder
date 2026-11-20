# Architecture & Design Specification (`market-data-recorder`)

## 1. System Purpose & Trust Boundaries

`market-data-recorder` is a deterministic raw market-data recorder, streaming rolling-segment binary tape store (`MDRTAPE1` v2 + LZ4 + sparse `.idx`), zero-allocation fixed-point order-book reducer (Binance Spot + Kraken Spot), self-healing multi-pair WebSocket/REST collector, crash/checkpoint recovery engine, and `as-of` cross-venue audit CLI written in Rust.

Core design boundaries:
- **Zero-allocation stack book levels (`src/types.rs`)**: Prices and quantities parse into `FixedPoint(i64)` (`10^8` scale) via register-based byte accumulation without intermediate `format!` strings. `BookLevel` derives `Copy` using a stack-resident 32-byte ASCII `CompactToken` (`hash_kraken_token`), eliminating heap `String` allocations on order-book updates and Kraken CRC32 checks.
- **Borrowed JSON token extraction & multi-item batching (`src/adapter.rs`)**: Exchange JSON frames decode via `serde_json::value::RawValue` slices directly from the frame buffer. `decode_record_events` iterates every item in batched Kraken `data[]` payloads and parses UTC RFC3339 strings (`parse_rfc3339_ns`) alongside millisecond integer timestamps.
- **Crossed single-venue BBO rejection & bounded depth (`src/reducer.rs`)**: Every Binance or Kraken book mutation enforces `best_bid < best_ask` (flagging any crossed single-venue top-of-book with `InvalidReason::CrossedBook`) and trims outer ticks beyond `MAX_BOOK_LEVELS_PER_SIDE = 4096` to bound memory on multi-day sessions.
- **Explicit non-claim on passive fills (`PASSIVE_QUEUE_NON_CLAIM`)**: Aggregated L2 price-level books track total visible size at each price level only; passive queue position and fill probability for resting orders cannot be claimed from tape replay alone.

## 2. Streaming Rolling-Segment Raw Tape & Periodic Group Flush (`src/tape.rs`, `src/capture.rs`)

### Binary Layout (`MDRTAPE1`, Format v1 & v2)

| Region | Offset / Size | Contents |
|---|---|---|
| File Header | `0..32` (`TAPE_HEADER_LEN = 32`) | Magic `b"MDRTAPE1"` (8B), `format_version: u16` LE (`1` raw, `2` LZ4-capable), reserved (2B), `created_utc_ns: u64` LE, trailing reserve (12B) |
| Record Frame | Variable | `body_len: u32` LE + `body` (`55B` v1 / `56B` v2 + payload) + `crc32: u32` LE |
| Sparse Sidecar Index | `.idx` (`24B` / entry) | `(capture_ordinal: u64 LE, receipt_ns: u64 LE, raw_offset: u64 LE)` written every `INDEX_STRIDE = 1024` records |

- **Zero-allocation hot-path write (`TapeWriter::append_fast`)**: Reuses internal `body_scratch` and `lz4_scratch` buffers (`lz4_flex::block::compress_into`) and returns `Copy` `AppendedMeta` without cloning payloads or allocating per-frame `Vec`s.
- **Rolling segments, single-run `session_id`, & multi-segment checkpoints (`TapeSink` + `UnifiedTapeStream`)**: When `--max-segment-bytes` is configured, `TapeSink::Segmented` rolls `segment_000001.tape`, `segment_000002.tape`, ... under `segments_manifest.json` while passing `session_override` so `session_id` remains constant for the entire run rather than bumping on file rolls. `ReplayCheckpoint` records `segment_name: Option<String>` alongside `raw_offset`, allowing `UnifiedTapeStream::open_at` to resume deterministically mid-directory without scanning prior segments.
- **Runtime `.idx` binary-search seek (`locate_sparse_index_entry` & `scan_raw_from_index`)**: `locate_sparse_index_entry` runs `partition_point` binary search across `.idx` entries (by `capture_ordinal` or `receipt_ns`) so CLI `scan-raw` and indexed queries jump directly to the preceding checkpoint offset without linear full-tape scans.
- **Periodic group-commit flushing (`src/capture.rs`)**: Bounded ingestion flushes OS write buffers, `.idx` sidecars, and `manifest.json` (`durable_offset`) every `256` frames or `500 ms` (whichever fires first), ensuring unclean mid-run crashes preserve bounded tail windows and valid `O(tail)` restart seekability (`is_full_file_hash` tracks whether `sha256_prefix` reflects genesis-to-EOF vs tail-only scan).

## 3. Isolated Per-Venue Queues & Self-Healing Multi-Pair Collector (`src/capture.rs`, `src/live.rs`)

- **Separate per-venue bounded channels**: `CaptureIngress::try_submit` routes Binance and Kraken frames into independent bounded `tokio::sync::mpsc::channel` queues multiplexed via `tokio::select!`. Overflow on Binance emits `Channel::IngestionLoss` tagged `Venue::Binance` and invalidates ONLY Binance while healthy Kraken updates continue uninterrupted.
- **Self-healing live collector (`src/live.rs`)**:
  - Preserves exact quote currency across venues (`LivePair::parse_spec` maps `BTC-USDT` -> Binance `btcusdt` + Kraken `BTC/USDT` without silent `USDT` -> `USD` conflation, while supporting explicit `INST=binance:kraken` overrides) and decodes Binance combined/direct frames in a single pass via `CombinedOrDirect` + `RawValue`.
  - Enforces WebSocket idle read timeouts (`idle_read_timeout`) and exponential-backoff reconnects.
  - Runs REST `/api/v3/depth` retry loops on transient HTTP errors plus edge- and state-driven `DualVenueReducer` watchdogs with a `500 ms` `resync_cooldown` (`snap_in_flight` guarded): both initial uninitialized errors and repeated `SequenceGap`/`CrossedBook`/`ChecksumMismatch` failures trigger automatic Binance REST re-snapshots or Kraken WS `unsubscribe` + `subscribe` recovery cleanly.
  - Populates ingress `venue_time_ns` from Binance (`E`/`T`) and Kraken (`timestamp` RFC3339 / `timestamp_ms`) payloads cleanly.

## 4. Oracle Cross-Checks & Mutation Verification (`src/oracle.rs`)

- Independent `SlowReferenceOracle` mirrors exact Binance bridging/gap rules, Kraken CRC32 verification, and `CrossedBook` checks using sorted `Vec` scans across 60 seeded deterministic updates (`levels_match` and `canonical_books_digest` parity).
- Intentional mutation verification + mock WS/HTTP watchdog + 18 unit/integration tests guard against regressions cleanly in CI.
