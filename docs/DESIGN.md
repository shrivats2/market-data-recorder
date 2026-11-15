# Architecture & Design Specification (`market-data-recorder`)

## 1. System Purpose & Trust Boundaries

`market-data-recorder` is a deterministic raw market-data recorder, streaming versioned binary raw-tape store (`MDRTAPE1` v2 + LZ4), zero-allocation fixed-point order-book reducer (Binance Spot + Kraken Spot), live WebSocket/REST collector, crash/checkpoint recovery engine, and `as-of` cross-venue audit CLI written in Rust.

Core design boundaries:
- **Zero-allocation stack book levels (`src/types.rs`)**: Prices and quantities parse into `FixedPoint(i64)` (`10^8` scale) via register-based byte accumulation without intermediate `format!` strings. `BookLevel` derives `Copy` using a stack-resident 32-byte ASCII `CompactToken` (`hash_kraken_token`), eliminating heap `String` allocations on order-book updates and Kraken CRC32 checks.
- **Borrowed JSON token extraction (`src/adapter.rs`)**: Exchange JSON frames decode via `serde_json::value::RawValue` slices directly from the frame buffer so exact string decimal tokens stay intact without temporary heap strings.
- **Explicit non-claim on passive fills (`PASSIVE_QUEUE_NON_CLAIM`)**: Aggregated L2 price-level books track total visible size at each price level only; passive queue position and fill probability for resting orders cannot be claimed from tape replay alone.

## 2. Streaming Versioned Raw Tape & Fast Recovery (`src/tape.rs`)

### Binary Layout (`MDRTAPE1`, Format v1 & v2)

| Region | Offset / Size | Contents |
|---|---|---|
| File Header | `0..32` (`TAPE_HEADER_LEN = 32`) | Magic `b"MDRTAPE1"` (8B), `format_version: u16` LE (`1` raw, `2` LZ4-capable), reserved (2B), `created_utc_ns: u64` LE, trailing reserve (12B) |
| Record Frame | Variable | `body_len: u32` LE + `body` (`55B` v1 / `56B` v2 + payload) + `crc32: u32` LE |

Version 2 frames include a 1-byte compression flag (`0 = raw`, `1 = lz4_flex::block` when `compressed.len() < raw_bytes.len()`). `SegmentedTapeWriter` rolls multi-file captures cleanly (`segment_000001.tape`, `segment_000002.tape`, ...) under a shared persistent `SessionManifest`.

### `O(1)` Streaming Replay & Tail-Seek Restart

- **`TapeStream`**: Implements `Iterator<Item = Result<TapeRecord, RecorderError>>` reusing a single scratch buffer rather than loading records into RAM (`Vec<TapeRecord>`). Replay, verification, `as-of` evaluation, and workstation exports execute in constant `O(1)` memory regardless of file size.
- **Fast `O(tail)` crash restart**: When `manifest.json` exists with a valid `durable_offset`, `TapeWriter::open_or_create` verifies the 32-byte header and seeks directly to `manifest.durable_offset` to inspect only un-manifested trailing frames or EOF torn bytes—avoiding `O(file_size)` startup scans on multi-gigabyte captures.
- **Checkpointing (`src/checkpoint.rs`)**: `ReplayCheckpoint` atomically persists both order books, validity statuses, `awaiting_bridge_for_snapshot` recovery state, incidents, `raw_offset`, `last_capture_ordinal`, `canonical_hash`, and `CHECKPOINT_VERSION = 1`.

## 3. Isolated Per-Venue Queues & Live Collection (`src/capture.rs`, `src/live.rs`)

- **Separate per-venue bounded channels**: `CaptureIngress::try_submit` routes Binance and Kraken frames into independent bounded `tokio::sync::mpsc::channel` queues multiplexed via `tokio::select!`. Overflow on Binance drops excess Binance frames (`Channel::IngestionLoss` with `Venue::Binance`) and marks ONLY Binance invalid—preserving healthy peer Kraken updates untouched.
- **Live Binance + Kraken Collector (`src/live.rs`)**: Connects concurrently over `tokio-tungstenite` (`native-tls`) to `wss://stream.binance.com:9443/ws/<sym>@depth@100ms` (+ `@trade` + REST depth snapshot stitching via `reqwest`) and `wss://ws.kraken.com/v2` (`book` + `trade`) with ping/pong heartbeats and exponential backoff reconnects.

## 4. Per-Venue Reducers & Oracle Parity (`src/reducer.rs`, `src/oracle.rs`)

- **Binance Spot (`BinanceBookState`)**: Buffers pre-snapshot diffs (capped at `MAX_BINANCE_BUFFER = 4096`), drains overlapping updates on snapshot (`final_update_id <= snapshot_id`), bridges `first_update_id <= snapshot_id + 1 && final_update_id > snapshot_id`, detects `[103, 103]` sequence gaps (`expected_next = 102`), and requires a fresh snapshot + bridging update for forward recovery while preserving historical gap windows as `Invalid`.
- **Kraken Spot (`KrakenBookState`)**: Applies all `bids` and `asks` deltas per message before running zero-allocation streaming top-10 CRC32 verification (`hash_kraken_token`).
- **Verification**: Cross-validated against independent `SlowReferenceOracle` across 60 seeded deterministic updates (including zero-quantity deletions) plus intentional mutation verification (`first_u > expected_next` -> `first_u > expected_next + 1` breaks `binance_buffered_bridge_repeat_gap_and_snapshot_restore`) and end-to-end live mock WS/HTTP capture tests.
