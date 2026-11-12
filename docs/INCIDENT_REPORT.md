# Incident & Stale Cross-Venue Spread Audit Report

Reproduced via:

```bash
cargo run --locked --release -- demo --out-dir target/demo-artifacts --json
```

## Summary of Dual-Venue Audit Trace (`BTC-USDT`)

- **Tape Format**: `MDRTAPE1` (v1), 7 surviving durable records after recovering **11 truncated tail bytes** across process restart (**Session 1 -> Session 2**)
- **Tape SHA-256 Digest**: `4de56704455d64f29ec43fd8aba4c9bcc7ae5a384fd5b026508bc654c6bd3865`
- **Final Canonical Hash (Full Replay == Checkpoint v1 Resume)**: `651ecd2055a5c216b6f2cf510dd958be4879570506d3265e3e5cf704413f1fff`

## Detected Venue Validity Incidents

| ID | Venue | Reason | Detected Ordinal | Detected Byte Offset | Restored Ordinal | Restored Byte Offset |
|---:|:---|:---|---:|---:|---:|---:|
| 1 | binance | `sequence_gap(expected=102, got=103)` | 5 | 1851 | 7 | 2212 |

Note that Incident #1 reflects Binance Spot diff `[103, 103]` exposing missing update `102` after buffered bridge `[99, 101]` (`snapshot lastUpdateId=100`). Binance stayed `Invalid` at snapshot `200` (ordinal 6) until bridging diff `[200, 202]` closed Incident #1 at ordinal 7. Throughout ordinals 5–7, historical `as-of --ordinal 5` preserves Binance `Invalid` permanently in audit replays.

## Cross-Venue `As-Of` Spread Evaluations (`max_age = 500 ms`)

### 1. Mid-Incident Query (`ordinal <= 5` at `1731000000100000000 ns`)

| Metric | Binance | Kraken |
|---|---|---|
| Individual Validity | `Invalid` (`sequence_gap(expected=102, got=103)`) | `Valid` (`checksum=3310070434`) |
| Stale? | `false` (`age_ms = 70`) | `false` (`age_ms = 80`) |
| Usable? | **`false`** | **`true`** |
| Top of Book | `45283.6 / 45285.1` (pre-gap) | `45283.5 / 45285.2` |

- **Usable Cross-Venue Edge**: `none (blocked)`
- **Spread Status**: `unusable` (`binance invalid: sequence_gap(expected=102, got=103)`)

### 2. Apparent Arbitrage Caused by Stale Peer (`full_tape` at `1731000002520000000 ns`)

After Binance restores and rallies to `45295.5 / 45296.5`, Kraken has not emitted an update for `2500 ms` (`> 500 ms` threshold):

| Metric | Binance | Kraken |
|---|---|---|
| Individual Validity | `Valid` (`update_id=202`) | `Valid` (`checksum=3310070434`) |
| Stale? | `false` (`age_ms = 0`) | **`true`** (`age_ms = 2500 > 500`) |
| Usable? | **`true`** | **`false`** |
| Top of Book | `45295.5 / 45296.5` | `45283.5 / 45285.2` |

- **Apparent Cross-Venue Edge (un-gated)**: `+10.3 (Binance bid 45295.5 > Kraken ask 45285.2)`
- **Usable Cross-Venue Edge**: `none (blocked)`
- **Spread Status**: `unusable` (`kraken stale (age 2500ms > threshold 500ms)`)

A naive desk consumer looking solely at valid individual CRC/sequence state without cross-venue age gating would emit a false `+10.3` cross-exchange arbitrage opportunity; `as-of` strictly suppresses it.

## Non-Claim Boundary

> Aggregated L2 depth captures price-level totals only; passive queue position and fill probability for resting orders cannot be claimed from tape replay alone.
