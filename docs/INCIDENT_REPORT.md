# Incident & Stale Cross-Venue Spread Audit Report

Reproduced via:

```bash
cargo run --locked --release -- demo --out-dir target/demo-artifacts --json
```

## Summary of Dual-Venue Audit Trace (`BTC-USDT`)

- **Tape Format**: `MDRTAPE1` v2 (LZ4-capable), 8 durable records after recovering **11 truncated tail bytes** via `O(1)` tail-seek recovery across restart (`used_fast_tail_recovery = true`, **Session 1 -> Session 2**)
- **Tape SHA-256 Digest**: `fe4d9be875529fef12a0da3899feb038fc6ab0bae551bf0f2858b11945702804`
- **Final Canonical Hash (Full Streaming Replay == Checkpoint v1 Resume)**: `79f68e188b57fc3339871a7f185ef440570c6da43a572bdc329a441da6dbb9b5`

## Detected Venue Validity Incidents

| ID | Venue | Reason | Detected Ordinal | Detected Byte Offset | Restored Ordinal | Restored Byte Offset |
|---:|:---|:---|---:|---:|---:|---:|
| 1 | binance | `sequence_gap(expected=102, got=103)` | 6 | 1165 | 8 | 1479 |

Incident #1 captures Binance Spot diff `[103, 103]` exposing missing update `102` after buffered bridge `[99, 101]` (`snapshot lastUpdateId=100`, followed by trade ordinal 5). Binance stays `Invalid` through snapshot `200` (ordinal 7) until bridging diff `[200, 202]` closes Incident #1 at ordinal 8. Historical `as-of --ordinal 6` preserves Binance `Invalid` permanently.

## Cross-Venue `As-Of` Spread Evaluations (`max_age = 500 ms`)

### 1. Mid-Incident Query (`ordinal <= 6` at `1731000000100000000 ns`)

| Metric | Binance | Kraken |
|---|---|---|
| Individual Validity | `Invalid` (`sequence_gap(expected=102, got=103)`) | `Valid` (`checksum=3310070434`) |
| Stale? | `false` (`age_ms = 70`) | `false` (`age_ms = 80`) |
| Usable? | **`false`** | **`true`** |
| Top of Book | `45283.6 / 45285.1` (pre-gap) | `45283.5 / 45285.2` |

- **Usable Cross-Venue Edge**: `none (blocked)`
- **Spread Status**: `unusable` (`binance invalid: sequence_gap(expected=102, got=103)`)

### 2. Apparent Arbitrage Caused by Stale Peer (`full_tape` at `1731000002520000000 ns`)

| Metric | Binance | Kraken |
|---|---|---|
| Individual Validity | `Valid` (`update_id=202`) | `Valid` (`checksum=3310070434`) |
| Stale? | `false` (`age_ms = 0`) | **`true`** (`age_ms = 2500 > 500`) |
| Usable? | **`true`** | **`false`** |
| Top of Book | `45295.5 / 45296.5` | `45283.5 / 45285.2` |

- **Apparent Cross-Venue Edge (un-gated)**: `+10.3 (Binance bid 45295.5 > Kraken ask 45285.2)`
- **Usable Cross-Venue Edge**: `none (blocked)`
- **Spread Status**: `unusable` (`kraken stale (age 2500ms > threshold 500ms)`)

## Live Public Feed Capture Sanity Verification

Executed against live public Binance Spot (`wss://stream.binance.com:9443/ws/btcusdt@depth@100ms` + `api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000`) and Kraken Spot WebSocket v2 (`wss://ws.kraken.com/v2`):

- **Duration**: `4s` (`submitted=464`, `persisted=464`, `dropped=0`, `reconnects=0`, `LZ4 ratio=1.46x`, `143,368` bytes)
- **Deterministic replay verification**: Binance synced 1,017 bid / 1,002 ask levels (`duplicates_ignored=5`, `last_update_id=104002891107`), Kraken verified 437 book/trade frames (`checksum=1488448003`, 30 bid / 31 ask levels), **`incidents=[]`** (0 sequence gaps, 0 CRC32 mismatches), exported `452` quotes, `6` trades, and `452` L2 snapshots to Project A JSONL format (`sha256=e55cd7a039321521...`).

## Non-Claim Boundary

> Aggregated L2 depth captures price-level totals only; passive queue position and fill probability for resting orders cannot be claimed from tape replay alone.
