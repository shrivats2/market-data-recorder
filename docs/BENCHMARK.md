# Performance Benchmark Report (`market-data-recorder`)

Raw results captured in [`benchmarks/results/latest.json`](../benchmarks/results/latest.json).

## Command & Measurement Policy

```bash
cargo run --locked --release -- bench --events 10000 --runs 7 --warmup 2 --out benchmarks/results/latest.json
```

All measurements follow the separation rule:
1. **`full_parse_to_publish`**: Timed end-to-end across `RawValue` JSON deserialization (`decode_record_payload`), `FixedPoint(i64)` parsing, `DualVenueReducer::apply_event` (`BTreeMap` reduction + Kraken WebSocket v2 top-10 CRC32 verification), and `TopOfBook` read-out (`black_box`).
2. **`in_memory_book_mutation`**: Pre-parses `BookLevel` vectors outside timed regions and measures pure `OrderBook::apply_side_updates`, `kraken_top10_crc32()`, and `TopOfBook` publication without JSON deserialization or disk I/O.

Latency distribution samples measure contiguous 64-event micro-batches (`sample_batch_size = 64`, `1,099` total percentile samples across `70,000` measured events per phase) to avoid high-frequency `Instant::now()` timer call overhead masking sub-microsecond tree mutations.

## Environment & Workload Assumptions

| Field | Value |
|---|---|
| OS / Architecture | `windows` / `x86_64` |
| Logical CPU Threads | `16` |
| Compiler | `rustc 1.89.0 (29483883e 2025-08-04)` |
| Cargo Profile | `release (--release)` |
| Peak RSS Memory | `12.49 MiB` (`13,099,008` bytes via `K32GetProcessMemoryInfo`) |
| Workload Mix | 50% Binance diff (2 levels) + 50% Kraken book update (2 levels + top-10 CRC32) on seeded dual book |
| Workload SHA-256 Prefix | `07feacee4da7ff03` |
| Runs / Warmup | `7` measured runs (`10,000` events/run = `70,000` events) after `2` unmeasured warmup runs |

## Observed Throughput & Latency Distributions

| Phase | Throughput (events/sec) | Elapsed (70k events) | Min (ns/event) | p50 (ns/event) | p95 (ns/event) | p99 (ns/event) | Max (ns/event) | Final Book Hash Match |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|
| `full_parse_to_publish` | **338,138** | `207.02 ms` | `2,865 ns` | **`2,929 ns`** | `3,026 ns` | **`3,701 ns`** | `5,150 ns` | `5b96e10f27adc46b...` |
| `in_memory_book_mutation` | **466,173** | `150.16 ms` | `1,950 ns` | **`2,104 ns`** | `2,248 ns` | **`3,512 ns`** | `4,195 ns` | `5b96e10f27adc46b...` |

## Interpretation

- JSON deserialization and decimal parsing (`full_parse_to_publish` vs `in_memory_book_mutation`) account for ~`825 ns/event` median (`2,929 ns` vs `2,104 ns`), representing ~28% of total CPU time.
- Top-10 Kraken string-token CRC32 recomputation runs inside `in_memory_book_mutation` (via cached `price_token` / `qty_token` formatting strings) alongside `BTreeMap` updates; keeping both inside ~`2.10 us` p50 and `12.49 MiB` Peak RSS leaves large headroom for real-time dual-exchange capture before disk flush batching.
