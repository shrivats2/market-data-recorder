# Incident & Multi-Pair Live Audit Report

## 1. Deterministic Incident Demo (`demo`)

Reproduced via:

```bash
cargo run --locked --release -- demo --out-dir target/demo-artifacts --json
```

- **Tape Format**: `MDRTAPE1` v3 (LZ4-capable, variable `<=64B` instrument symbols), `8` durable records after recovering **11 truncated tail bytes** via `O(1)` tail-seek recovery across restart (`used_fast_tail_recovery = true`, Sessions `[1, 2]`)
- **Final Canonical Hash (Full Streaming Replay == Checkpoint v1 Resume)**: `79f68e188b57fc3339871a7f185ef440570c6da43a572bdc329a441da6dbb9b5`
- **Additional verified safety gates**: `crossed_book_rejected = true` (single-venue `best_bid >= best_ask` rejected), `rolling segment stream verified = 8 records`, `per-venue queue isolation = drained_lost=0 | binance_lost=20 | kraken_lost=0`, and Project A export `3 quotes, 1 trades`.

### Detected Incident & `As-Of` Spread Evaluations (`max_age = 500 ms`)

- **Incident #1**: `binance | sequence_gap(expected=102, got=103)` opened at ordinal `6` (offset `1165`), healed via snapshot `200` + bridging diff `[200, 202]` at ordinal `8` (offset `1479`).
- **Mid-incident (`ordinal <= 6`)**: Binance `usable = false`, Kraken `usable = true` (`checksum = 3310070434`), Spread `unusable (binance invalid: sequence_gap)`.
- **Stale peer (`full_tape`)**: Binance rallies to `45295.5 / 45296.5` (`age = 0 ms`), Kraken last updated at `age = 2500 ms > 500 ms`. Naive un-gated spread shows **`+10.3 (Binance bid 45295.5 > Kraken ask 45285.2)`**, while `as-of` outputs `usable_cross_venue_edge = None` and `spread_status = unusable (kraken stale)`.

---

## 2. Verified Same-Quote Live Multi-Pair v3 Rolling Capture (`BTC-USDT` & `ETH-USDT`)

Executed against live public Binance Spot combined streams (`btcusdt`/`ethusdt` `@depth@100ms` + `@trade` + REST `/api/v3/depth?limit=1000`) and Kraken WebSocket v2 exact-quote pairs (`BTC/USDT`, `ETH/USDT`) at `depth=100`:

```bash
cargo run --locked --release -- live --pairs BTC-USDT,ETH-USDT --max-segment-bytes 32768 --kraken-depth 100 --duration-secs 4 --tape target/demo-artifacts/live_v3_audit
cargo run --locked --release -- verify --tape target/demo-artifacts/live_v3_audit
cargo run --locked --release -- replay --tape target/demo-artifacts/live_v3_audit --instrument BTC-USDT
cargo run --locked --release -- scan-raw --tape target/demo-artifacts/live_v3_audit --ordinal 65 --limit 3
```

| Metric | Observed Value |
|---|---|
| Pair Symbols Preserved | `BTC-USDT[binance:btcusdt,kraken:BTC/USDT]`, `ETH-USDT[binance:ethusdt,kraken:ETH/USDT]` |
| Session & Durability | `session = 1`, `flushes = 6`, `durable_offset = 11367` (`dropped = 0`, `reconnects = 0`, `idle_timeouts = 0`) |
| Venue Messages & Watchdog Self-Heal | `binance: messages=331, snapshots=3, resnapshots=1, unknown_sym=0`; `kraken: messages=494, resubscribes=0, unknown_sym=0` |
| `verify` (`O(1)` Zero-Alloc Stream) | `version = 3`, `records = 828`, `compressed = 533`, **`ratio = 1.71x`**, `torn_tail_bytes = 0`, `full_hash = true`, `sha256 = 294dec2aaaf7eb7a...` |
| `replay --instrument BTC-USDT` | `records = 497`, `last_ordinal = 828`, Binance `usable=true (Valid)` & Kraken `usable=true (Valid)`, `Incidents recorded: 0`, `hash = 94ca02efaec07c05...` |
| `scan-raw --ordinal 65 --limit 3` | Direct `.idx` file-seek hit `segment_000001.tape`, `seek_offset = 21232`, `seek_ordinal = 65`, returned `ord = 65..=67` |

---

## Non-Claim Boundary

> Aggregated L2 depth captures price-level totals only; passive queue position and fill probability for resting orders cannot be claimed from tape replay alone.
