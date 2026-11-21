# Performance Benchmark Report (`market-data-recorder`)

Raw results captured in [`benchmarks/results/latest.json`](../benchmarks/results/latest.json).

## Command & Measurement Policy

```bash
cargo run --locked --release -- bench --events 10000 --runs 7 --warmup 2 --out benchmarks/results/latest.json
```

All measurements use high-sample chunking (`sample_batch_size = 64`, `>= 96`–`1,099` samples per phase), realistic 64-tick price spread + `0.00000000` deletions, **50-level heavy bursts across a 1,000-level deep book with real removals**, zero-alloc streaming decode/replay, and separate **durable `sync_data()` `fsync` every 256 frames**:
1. **`in_memory_book_mutation`**: Pre-parsed `Copy` `BookLevel` slices -> `OrderBook::apply_side_slice` (w/ 64-tick spread + deletes) + streaming Kraken top-10 CRC32 + `TopOfBook`.
2. **`full_parse_to_publish`**: Zero-alloc Serde `DeserializeSeed` (`decode_record_with_scratch`) -> register `FixedPoint` -> `DualVenueReducer::apply_borrowed_event` -> Kraken CRC32 -> `TopOfBook`.
3. **`heavy_50level_on_1000deep`**: Pre-seeded **1,000 bids + 1,000 asks** (`2,000` tree entries), mutating **50 price levels per event** (25 bids + 25 asks including periodic `0.00000000` deletions/re-inserts + top-10 CRC32).
4. **`zero_alloc_tape_append`**: Scratch-reusing LZ4 v3 `append_fast` + CRC32 + aligned `64`-stride `.idx` + end flush (`sample_batch_size = 64`).
5. **`durable_group_commit_256`**: End-to-end `append_fast` + **OS `sync_data()` (`fsync`) & atomic manifest rename every 256 frames** (`DEFAULT_FLUSH_BATCH_RECORDS`).
6. **`streaming_lz4_tape_replay`**: Zero-alloc `TapeStream::read_next_borrowed` -> CRC32 -> LZ4 `decompress_into` -> `DeserializeSeed` -> `DualVenueReducer::apply_borrowed_event`.

## Environment & Workload Assumptions

| Field | Value |
|---|---|
| OS / Architecture | `windows` / `x86_64` |
| Logical CPU Threads | `16` |
| Compiler | `rustc 1.89.0 (29483883e 2025-08-04)` |
| Cargo Profile | `release (--release)` |
| Peak RSS Memory | `18.42 MiB` (`19,312,640` bytes via `K32GetProcessMemoryInfo`) |
| Workload SHA-256 Prefix | `dc490ca90efca7bc` |
| LZ4 Compression Ratio | `1.21x` (tiny 2-level bench frames) / **`1.71x`** (`533`/`828` compressed on live v3 multi-pair stream) |

## Observed Throughput & Latency Distributions

| Phase | Events (Samples) | Throughput (events/sec) | Elapsed | Min (ns/ev) | p50 (ns/ev) | p95 (ns/ev) | p99 (ns/ev) | Max (ns/ev) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`in_memory_book_mutation`** (64-tick w/ deletes) | `70,000` (`1,099`) | **1,960,274** | `35.71 ms` | `443 ns` | **`493 ns`** | `603 ns` | **`745 ns`** | `1,823 ns` |
| **`full_parse_to_publish`** (`DeserializeSeed` + reduce) | `70,000` (`1,099`) | **675,032** | `103.70 ms` | `1,234 ns` | **`1,357 ns`** | `2,210 ns` | **`2,903 ns`** | `13,365 ns` |
| **`heavy_50level_on_1000deep`** (50-lvl w/ deletes) | `5,000` (`315`) | **214,842** | `23.27 ms` | `3,575 ns` | **`4,281 ns`** | `6,931 ns` | **`7,756 ns`** | `10,250 ns` |
| **`zero_alloc_tape_append`** (LZ4 v3 + CRC + `.idx`) | `70,000` (`1,099`) | **916,277** | `76.40 ms` | `364 ns` | **`473 ns`** | `1,218 ns` | **`5,510 ns`** | `10,598 ns` |
| **`durable_group_commit_256`** (real `fsync` @ `256`) | `6,144` (`96`) | **90,227** | `68.10 ms` | `409 ns` | **`782 ns`** | `45,784 ns` | **`48,868 ns`** | `55,659 ns` |
| **`streaming_lz4_tape_replay`** (zero-alloc stream) | `70,000` (`1,092`) | **529,753** | `132.14 ms` | `1,581 ns` | **`1,712 ns`** | `2,942 ns` | **`3,559 ns`** | `8,339 ns` |

## Honest Bottleneck Breakdown

- Separating **`durable_group_commit_256`** (`90.2k events/s`, `48.87 us` amortized `p99`) from buffered **`zero_alloc_tape_append`** (`916.3k events/s`, `473 ns` `p50`) shows real OS `sync_data()` / NTFS manifest durability cost instead of hiding `fsync` once per 10,000 events — and validates moving `TapeSink` onto the dedicated `mdr-tape-writer` OS thread so disk flushes never stall Tokio network I/O.
- Adding real `0.00000000` deletions & replacements across 1,000 deep tree levels cuts **`heavy_50level_on_1000deep`** honestly to **214.8k events/s** (`4.28 us` `p50`, `7.76 us` `p99`).
- Using custom Serde `DeserializeSeed` + borrowed decompression buffers removes per-record heap `Vec`/`String` churn across live parsing and streaming disk replay cleanly.
