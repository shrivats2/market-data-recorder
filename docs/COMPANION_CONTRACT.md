# Companion Contract: Integration with Execution-Quality Workstation (Project A)

`market-data-recorder` (`Project B`) captures raw dual-venue exchange feeds into deterministic `MDRTAPE1` raw tapes and reduces valid book states into L1 top-of-book quotes and Level-2 depth snapshots consumable directly by [`execution-workstation`](https://github.com/shrivats2/execution-workstation) (`Project A`).

## Export Command

```bash
cargo run --locked --release -- export-workstation \
  --tape <PATH_TO_TAPE> \
  --out-dir <EXPORT_DATASET_DIR> \
  --dataset-id recorded-mdr-demo-v1 \
  --instrument BTC-USDT \
  --max-quote-age-ms 500
```

## File & Digest Guarantees (`src/export.rs`)

1. **Invalid states gated out**: Records during `BookValidity::Invalid` windows (`SequenceGap`, `ChecksumMismatch`, `IngestionOverflow`, `Uninitialized`) are excluded from `quotes.jsonl` and `l2_snapshots.jsonl` so downstream transaction-cost analysis never benchmarks against damaged books.
2. **Matching schema files**: Emits `manifest.json` (`schemaVersion: "1.0"`, `clockBasis: "LOCAL_RECEIPT_UTC_MS"`, `timestampPrecision: "MILLISECOND"`), `orders.jsonl`, `fills.jsonl`, `quotes.jsonl`, `market_trades.jsonl`, and `l2_snapshots.jsonl` (top 15 levels per side).
3. **Deterministic SHA-256 dataset digest**: Computes SHA-256 over LF-normalized file sections (`FILE:<filename>\n<contents>\n`) matching `execution-workstation`'s `computeDatasetDigest` boundary verification.
