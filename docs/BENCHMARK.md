# Performance Benchmark Report (`market-data-recorder`)

Raw results captured in [`benchmarks/results/latest.json`](../benchmarks/results/latest.json).

## Command & Measurement Policy

```bash
cargo run --locked --release -- bench --events 10000 --runs 7 --warmup 2 --out benchmarks/results/latest.json
```

All measurements separate compute, deserialization, and streaming storage IO:
1. **`in_memory_book_mutation`**: Pre-parses `Copy` `BookLevel` (`CompactToken` + `FixedPoint`) vectors outside timed regions and executes zero-allocation `OrderBook::apply_side_slice`, streaming `kraken_top10_crc32()`, and `TopOfBook` reads (`black_box`).
2. **`full_parse_to_publish`**: Timed end-to-end across borrowed `RawValue` JSON deserialization (`decode_record_payload`), register-based byte `FixedPoint` parsing, `DualVenueReducer::apply_event`, zero-alloc Kraken top-10 CRC32, and `TopOfBook` publication.
3. **`streaming_lz4_tape_replay`**: Benchmarks `O(1)` memory `TapeStream::open` iteration from an LZ4-compressed `MDRTAPE1` v2 file on disk through CRC32 validation, LZ4 decompression, JSON decode, and book reduction.

## Environment & Workload Assumptions

| Field | Value |
|---|---|
| OS / Architecture | `windows` / `x86_64` |
| Logical CPU Threads | `16` |
| Compiler | `rustc 1.89.0 (29483883e 2025-08-04)` |
| Cargo Profile | `release (--release)` |
| Peak RSS Memory | `12.90 MiB` (`13,529,088` bytes via `K32GetProcessMemoryInfo`) |
| Workload Mix | 50% Binance diff (2 levels) + 50% Kraken book update (2 levels + top-10 CRC32) on seeded dual book |
| Workload SHA-256 Prefix | `07feacee4da7ff03` |
| LZ4 Compression Ratio (2-level bench frames / full live stream) | `1.21x` (`bench`) / `1.46x` (`464`-frame live BTC-USDT capture) |
| Runs / Warmup | `7` measured runs (`10,000` events/run = `70,000` events) after `2` unmeasured warmup runs |

## Observed Throughput & Latency Distributions

| Phase | Throughput (events/sec) | Elapsed (70k events) | Min (ns/event) | p50 (ns/event) | p95 (ns/event) | p99 (ns/event) | Max (ns/event) | Final Book Digest |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|
| **`in_memory_book_mutation`** | **2,065,415** | `33.89 ms` | `440 ns` | **`475 ns`** | `537 ns` | **`657 ns`** | `814 ns` | `5b96e10f27adc46b...` |
| **`full_parse_to_publish`** | **737,525** | `94.91 ms` | `1,282 ns` | **`1,334 ns`** | `1,443 ns` | **`1,973 ns`** | `2,725 ns` | `5b96e10f27adc46b...` |
| **`streaming_lz4_tape_replay`** | **607,024** | `115.32 ms` | `1,571 ns` | **`1,672 ns`** | `1,686 ns` | **`1,686 ns`** | `1,721 ns` | `5b96e10f27adc46b...` |

## Optimization Impact (Before vs After Eliminating Hot-Path Allocations)

- Replacing `String` fields inside `BookLevel` with `Copy` stack `CompactToken([u8; 32])`, eliminating per-call `String` allocations in `kraken_top10_crc32()`, and parsing `FixedPoint` integers without `format!` increased **`in_memory_book_mutation` by 4.43x** (`466k -> 2.065M events/s`, **`2,104 ns -> 475 ns` p50**) and **`full_parse_to_publish` by 2.18x** (`338k -> 737k events/s`, **`2,929 ns -> 1,334 ns` p50**).
- Streaming `TapeStream` + LZ4 v2 block decompression sustains **607,024 events/s** (`1.67 us` per event) off disk in `O(1)` memory.
