# Incident & Multi-Pair Live Audit Report

## 1. Deterministic Incident Demo (`demo`)

Reproduced via:

```bash
cargo run --locked --release -- demo --out-dir target/demo-artifacts --json
```

- **Tape Format**: `MDRTAPE1` v2 (LZ4-capable), `8` durable records after recovering **11 truncated tail bytes** via `O(1)` tail-seek recovery across restart (`used_fast_tail_recovery = true`, Sessions `[1, 2]`)
- **Final Canonical Hash (Full Streaming Replay == Checkpoint v1 Resume)**: `79f68e188b57fc3339871a7f185ef440570c6da43a572bdc329a441da6dbb9b5`
- **Additional verified safety gates**: `crossed_book_rejected = true` (single-venue `best_bid >= best_ask` rejected), `rolling segment stream verified = 8 records`, `per-venue queue isolation = drained_lost=0 | binance_lost=20 | kraken_lost=0`, and Project A export `3 quotes, 1 trades`.

### Detected Incident & `As-Of` Spread Evaluations (`max_age = 500 ms`)

- **Incident #1**: `binance | sequence_gap(expected=102, got=103)` opened at ordinal `6` (offset `1165`), healed via snapshot `200` + bridging diff `[200, 202]` at ordinal `8` (offset `1479`).
- **Mid-incident (`ordinal <= 6`)**: Binance `usable = false`, Kraken `usable = true` (`checksum = 3310070434`), Spread `unusable (binance invalid: sequence_gap)`.
- **Stale peer (`full_tape`)**: Binance rallies to `45295.5 / 45296.5` (`age = 0 ms`), Kraken last updated at `age = 2500 ms > 500 ms`. Naive un-gated spread shows **`+10.3 (Binance bid 45295.5 > Kraken ask 45285.2)`**, while `as-of` outputs `usable_cross_venue_edge = None` and `spread_status = unusable (kraken stale)`.

---

## 2. Verified Live Multi-Pair Rolling-Segment Capture (`BTC-USDT` & `ETH-USDT`)

Executed against live public Binance Spot combined streams (`btcusdt`/`ethusdt` `@depth@100ms` + `@trade` + REST `/api/v3/depth?limit=1000`) and Kraken WebSocket v2 (`BTC/USD`, `ETH/USD`):

```bash
cargo run --locked --release -- live --pairs BTC-USDT,ETH-USDT --max-segment-bytes 32768 --duration-secs 4 --tape live_multi_seg --json
```

| Metric | Observed Value |
|---|---|
| Pairs Captured Concurrently | `BTC-USDT`, `ETH-USDT` |
| Frames Captured / Persisted | `801` / `801` (`dropped = 0`, `reconnects = 0`, `idle_timeouts = 0`, `last_error = null`) |
| Rolling Segments Written (`32 KiB` cap) | `segment_000001.tape` .. `segment_000008.tape` + `.idx` sidecars (`periodic_flushes = 6`) |
| Compression Ratio (v2 LZ4) | `1.54x` (`334` compressed frames out of `801`) |
| `verify --tape live_multi_seg` | `version=2 records=801 full_hash=true sha256=e6f50052c6ae7a72...` |
| `replay --instrument BTC-USDT` | `records=237` \| Binance `Valid` & Kraken `Valid` \| **`Incidents: 0`** |
| `replay --instrument ETH-USDT` | `records=564` \| Binance `Valid` & Kraken `Valid` \| **`Incidents: 0`** |
| `export-workstation` (`BTC-USDT`) | `229` quotes, `2` public trades (`eventTimeMs` populated), `229` L2 snapshots (`sha256=fd687ff14f2c308f...`) |

---

## Non-Claim Boundary

> Aggregated L2 depth captures price-level totals only; passive queue position and fill probability for resting orders cannot be claimed from tape replay alone.
