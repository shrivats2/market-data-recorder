# Architecture & Design Specification (`market-data-recorder`)

## 1. System Purpose & Trust Boundaries

`market-data-recorder` is a deterministic raw market-data recorder, versioned binary raw-tape store, dual-venue order-book reducer (Binance Spot + Kraken Spot), crash/checkpoint recovery engine, and `as-of` cross-venue audit CLI written in Rust.

Core design boundaries:
- **Deterministic fixed-point representation (`src/types.rs`)**: Prices and quantities parse into `FixedPoint(i64)` scaled by `10^8` (`FIXED_SCALE = 100_000_000`, `FIXED_DECIMALS = 8`). Floating-point types (`f32`/`f64`) are forbidden on book state, price ordering, zero-quantity level deletion checks, and cross-venue spread differences.
- **Raw decimal token preservation (`src/adapter.rs`)**: Exchange JSON frames decode with `serde_json::value::RawValue` borrowing (`decode_record_payload`) so exact string tokens (e.g., `"0.10000000"`, `"45285.2"`) remain intact alongside `FixedPoint` integers for Kraken WebSocket v2 top-10 CRC32 verification.
- **Explicit non-claim on passive fills (`PASSIVE_QUEUE_NON_CLAIM`)**: Aggregated L2 price-level books track total visible size at each price level only; passive queue position and fill probability for resting orders cannot be claimed from captured L2 frames alone.

## 2. Append-Only Versioned Raw Tape (`src/tape.rs`)

### Binary Layout (`MDRTAPE1`, Format v1)

| Region | Offset / Size | Contents |
|---|---|---|
| File Header | `0..32` (`TAPE_HEADER_LEN = 32`) | Magic `b"MDRTAPE1"` (8B), `format_version: u16` LE (`1`), reserved (2B), `created_utc_ns: u64` LE, trailing zero reserve (12B) |
| Record Frame | Variable | `body_len: u32` LE + `body` (`FIXED_BODY_PREFIX_LEN = 55` bytes + `raw_bytes`) + `crc32: u32` LE |

Each `body` stores:
1. `session_id: u64` LE (monotonic across process restarts via `SessionManifest`)
2. `capture_ordinal: u64` LE (strictly monotonic cross-restart total observation order)
3. `receipt_ns: u64` LE (sampled at ingress via `SystemTime::now()` prior to bounded enqueue — see `CLOCK_SAMPLING_POLICY`)
4. `has_venue_ts: u8` + `venue_time_ns: u64` LE
5. `venue: u8` (`1 = Binance`, `2 = Kraken`), `channel: u8` (`1 = BinanceSnapshot`, `2 = BinanceDiff`, `3 = KrakenBook`, `4 = IngestionLoss`)
6. `instrument: [u8; 16]` ASCII symbol padded with `0x00`
7. `raw_len: u32` LE + `raw_bytes: [u8; raw_len]`

### Failure & Restart Recovery Semantics

- **Crash with torn trailing bytes**: If EOF interrupts a final write (`remaining < 4` or `pos + frame_bytes > file_len`), `read_tape_from_offset` returns all complete prior records and reports `torn_tail_bytes > 0`. On restart, `TapeWriter::open_or_create` calls `set_len(summary.durable_end_offset)` + `sync_all()` before appending session `N+1` so the tape never splits a frame across sessions.
- **Interior corruption / ordinal regression**: Any CRC32 mismatch, invalid enum byte, or out-of-range `body_len` with following bytes fails immediately with `RecorderError::CorruptInteriorRecord`. Any non-increasing ordinal fails with `RecorderError::OrdinalMonotonicityViolation`.
- **Checkpointing (`src/checkpoint.rs`)**: `ReplayCheckpoint` persists both order books, validity statuses, open/restored incidents, `raw_offset`, `last_capture_ordinal`, `canonical_hash`, and `CHECKPOINT_VERSION = 1` via write-to-temp + `std::fs::rename`. Opening a mismatched version (e.g., v2) fails with `RecorderError::CheckpointVersionMismatch`.

## 3. Bounded Async Ingress & Backpressure (`src/capture.rs`)

Inbound frames enter via `CaptureIngress::try_submit` backed by a bounded `tokio::sync::mpsc::channel` (`queue_capacity >= 1`).

- If the consumer writer task keeps up, `try_submit` returns `EnqueueOutcome::Enqueued`.
- If a slow consumer fills the bounded queue, `try_submit` **never blocks** the feed task or allocates unbounded backlog buffers. Instead it drops the excess frame (`EnqueueOutcome::DroppedOverflow`) and updates an O(1) `PendingLossWindow` (`count`, `first_ingress_seq`, `last_ingress_seq`).
- Before writing subsequent queued frames (and before close flush), the consumer drains `PendingLossWindow` and writes an explicit `Channel::IngestionLoss` marker record onto the tape so replay marks books `InvalidReason::IngestionOverflow`.

## 4. Per-Venue Independent Book Reducers (`src/reducer.rs`)

### Binance Spot (`BinanceBookState`)
- Buffered pre-snapshot diffs (capped at `MAX_BINANCE_BUFFER = 4096`) arrive in `Case 1`.
- When a snapshot (`last_update_id`) arrives, buffered diffs with `final_update_id <= snapshot_id` are ignored (`duplicates_ignored += 1`); the first update satisfying `first_update_id <= snapshot_id + 1 && final_update_id > snapshot_id` bridges the snapshot to `BookValidity::Valid`.
- Continuous diffs check duplicate repeats (`final_update_id <= local_u`) and strict continuity (`first_update_id <= local_u + 1`). Any gap transitions Binance to `BookValidity::Invalid` with `InvalidReason::SequenceGap { expected_next, got_first }` and opens a tracked `Incident`.
- Only a subsequent fresh snapshot paired with a valid bridging update transitions Binance back to `Valid` forward (`restored_ordinal = Some(...)`), leaving historical `as-of` queries inside the gap window strictly marked `Invalid`.

### Kraken Spot (`KrakenBookState`)
- Snapshots reset both sides and validate top-10 CRC32 immediately.
- Incremental updates apply **all** `bids` and `asks` changes present in the JSON message before computing `OrderBook::kraken_top10_crc32()` over top-10 asks (lowest to highest price) followed by top-10 bids (highest to lowest price), normalizing each decimal token via `kraken_checksum_token` (`strip '.'`, `trim_start_matches('0')`, `"0"` fallback).
- Mismatches transition Kraken to `InvalidReason::ChecksumMismatch` until a subsequent clean snapshot restores it.

### Cross-Venue Validity & `AsOfReport` (`src/query.rs`)
- Each venue holds independent validity. If Kraken fails CRC32, Binance keeps updating cleanly (and vice versa).
- `evaluate_as_of` evaluates both venue validities AND staleness against `staleness_threshold_ms` (`age_ms = (eval_receipt_ns - venue_last_receipt_ns) / 1_000_000`). If an apparent crossed top-of-book exists only because one peer is stale or invalid, `apparent_cross_venue_edge` records what a naive reader would see, `usable_cross_venue_edge` is `None`, and `spread_status` is `SpreadStatus::Unusable { reason }`.

## 5. Verification Strategy & Mutation Testing

- **Independent slow oracle (`src/oracle.rs`)**: `SlowReferenceOracle` rebuilds bids and asks with plain sorted `Vec<BookLevel>` scans rather than `BTreeMap` indexing and cross-checks `canonical_books_digest()` and `levels_match()` across 60 seeded deterministic updates including zero-quantity deletions.
- **Intentional mutation verification**: Temporarily changing Binance's continuous gap check (`if first_u > expected_next` -> `if first_u > expected_next + 1`) caused `binance_buffered_bridge_repeat_gap_and_snapshot_restore` to fail immediately (`expected InvalidReason::SequenceGap { expected_next: 102, got_first: 103 }`); reverting restored 8/8 passing tests in `0.05s`.
