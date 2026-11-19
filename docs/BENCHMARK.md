# Performance Benchmark Report (`market-data-recorder`)

Raw results captured in [`benchmarks/results/latest.json`](../benchmarks/results/latest.json).

## Command & Measurement Policy

```bash
cargo run --locked --release -- bench --events 10000 --runs 7 --warmup 2 --out benchmarks/results/latest.json
```

All measurements separate light 2-level top-of-book ticks, full JSON parse-to-publish, **realistic 50-level heavy bursts across a 1,000-level deep book**, zero-alloc LZ4 tape appends, and `O(1)` streaming disk replay:
1. **`in_memory_book_mutation`**: Pre-parsed `Copy` `BookLevel` (`CompactToken` + `FixedPoint`) slices -> `OrderBook::apply_side_slice` + streaming Kraken top-10 CRC32 + `TopOfBook` on seeded 2-level incremental ticks.
2. **`full_parse_to_publish`**: Borrowed `RawValue` JSON deserialization (`decode_record_payload`) -> register `FixedPoint` -> `DualVenueReducer::apply_event` -> Kraken CRC32 -> `TopOfBook`.
3. **`heavy_50level_on_1000deep`**: Pre-seeded **1,000 bids + 1,000 asks** (`2,000` active tree entries), mutating **50 price levels per event** (25 bids + 25 asks + Kraken top-10 CRC32 + `TopOfBook`).
4. **`zero_alloc_tape_append`**: Scratch-reusing `TapeWriter::append_fast` writing LZ4 v2 frames + per-record CRC32 + sparse `.idx` entries + flush per 10,000-event run.
5. **`streaming_lz4_tape_replay`**: `O(1)` memory `TapeStream::open` reading LZ4 v2 frames from disk -> CRC32 validate -> decompress -> JSON decode -> `DualVenueReducer`.

## Environment & Workload Assumptions

| Field | Value |
|---|---|
| OS / Architecture | `windows` / `x86_64` |
| Logical CPU Threads | `16` |
| Compiler | `rustc 1.89.0 (29483883e 2025-08-04)` |
| Cargo Profile | `release (--release)` |
| Peak RSS Memory | `18.40 MiB` (`19,296,256` bytes via `K32GetProcessMemoryInfo`) |
| Workload SHA-256 Prefix | `07feacee4da7ff03` |
| LZ4 Compression Ratio | `1.21x` (tiny 2-level bench frames) / `1.54x` (`801`-frame multi-pair live stream) |

## Observed Throughput & Latency Distributions

| Phase | Events Measured | Throughput (events/sec) | Elapsed | Min (ns/event) | p50 (ns/event) | p95 (ns/event) | p99 (ns/event) | Max (ns/event) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`in_memory_book_mutation`** (2-lvl light) | `70,000` (7×10k) | **2,221,193** | `31.51 ms` | `406 ns` | **`440 ns`** | `523 ns` | **`626 ns`** | `1,282 ns` |
| **`full_parse_to_publish`** (JSON + 2-lvl) | `70,000` (7×10k) | **742,416** | `94.29 ms` | `1,278 ns` | **`1,328 ns`** | `1,415 ns` | **`1,814 ns`** | `2,243 ns` |
| **`heavy_50level_on_1000deep`** (50-lvl on 1k-deep) | `5,000` (5×1k) | **540,254** | `9.25 ms` | `1,662 ns` | **`1,775 ns`** | `2,281 ns` | **`2,718 ns`** | `4,812 ns` |
| **`zero_alloc_tape_append`** (LZ4 + CRC + idx) | `70,000` (7×10k) | **923,657** | `75.79 ms` | `826 ns` | **`975 ns`** | `1,171 ns` | **`1,171 ns`** | `1,893 ns` |
| **`streaming_lz4_tape_replay`** (`O(1)` file stream) | `70,000` (7×10k) | **603,278** | `116.03 ms` | `1,632 ns` | **`1,644 ns`** | `1,684 ns` | **`1,684 ns`** | `1,709 ns` |

## Honest Bottleneck Breakdown

- Removing heap `String` fields/tokens cut 2-level book mutation from `2,104 ns -> 440 ns` p50 (**4.78x** speedup overall vs initial baseline).
- On a **realistic 1,000-level deep book with 50-level batch mutations**, `BTreeMap` updates + Kraken CRC32 sustain **540k events/s** (`1.77 us` p50, `2.72 us` p99).
- JSON deserialization + `Vec<BookLevel>` allocation (`1,328 ns - 440 ns = 888 ns`) remains **67% of live parse-to-publish CPU cost**; replacing exchange JSON feeds with binary wire protocols (e.g. SBE/ITCH) would drop that step substantially if sub-microsecond parse-to-publish is required.
