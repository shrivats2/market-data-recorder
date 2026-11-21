use std::hint::black_box;
use std::process::Command;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::adapter::{
    AdapterScratch, BorrowedVenueEvent, VenueEvent, decode_record_payload,
    decode_record_with_scratch,
};
use crate::capture::DEFAULT_FLUSH_BATCH_RECORDS;
use crate::error::RecorderError;
use crate::query::kraken_official_worked_example_json;
use crate::reducer::{DualVenueReducer, OrderBook};
use crate::tape::{BorrowedTapeRecord, TapeRecord, TapeStream, TapeWriter, now_utc_ns};
use crate::types::{BookLevel, Channel, CompactToken, FixedPoint, Venue};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchEnvironment {
    pub os: String,
    pub arch: String,
    pub cpu_logical_cores: usize,
    pub rustc_version: String,
    pub build_profile: &'static str,
    pub crate_version: &'static str,
    pub timestamp_utc_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencyDistribution {
    pub unit: &'static str,
    pub sample_count: usize,
    pub sample_batch_size: usize,
    pub min_ns_per_event: u64,
    pub p50_ns_per_event: u64,
    pub p95_ns_per_event: u64,
    pub p99_ns_per_event: u64,
    pub max_ns_per_event: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchPhaseReport {
    pub phase_name: &'static str,
    pub description: &'static str,
    pub runs: usize,
    pub warmup_runs: usize,
    pub events_per_run: usize,
    pub total_measured_events: usize,
    pub total_elapsed_ms: f64,
    pub throughput_events_per_sec: f64,
    pub latency: LatencyDistribution,
    pub final_book_digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkSuiteReport {
    pub environment: BenchEnvironment,
    pub fixture_sha256_prefix: String,
    pub workload_mix: &'static str,
    pub peak_rss_bytes: Option<u64>,
    pub peak_rss_mib: Option<f64>,
    pub lz4_tape_compression_ratio: f64,
    pub full_parse_to_publish: BenchPhaseReport,
    pub in_memory_book_mutation: BenchPhaseReport,
    pub heavy_50level_on_1000deep: BenchPhaseReport,
    pub zero_alloc_tape_append: BenchPhaseReport,
    pub durable_group_commit_256: BenchPhaseReport,
    pub streaming_lz4_tape_replay: BenchPhaseReport,
}

struct PreparedEvent {
    record: TapeRecord,
    preparsed: VenueEvent,
}

pub fn detect_environment() -> BenchEnvironment {
    let rustc_version = Command::new("rustc")
        .arg("--version")
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                Some(String::from_utf8_lossy(&o.stdout).trim().to_string())
            } else {
                None
            }
        })
        .unwrap_or_else(|| "rustc (unknown)".to_string());

    let cpu_logical_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    let build_profile = if cfg!(debug_assertions) {
        "debug (unoptimized)"
    } else {
        "release (--release)"
    };

    BenchEnvironment {
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        cpu_logical_cores,
        rustc_version,
        build_profile,
        crate_version: env!("CARGO_PKG_VERSION"),
        timestamp_utc_ns: now_utc_ns(),
    }
}

#[cfg(target_os = "windows")]
pub fn read_peak_rss_bytes() -> Option<u64> {
    #[repr(C)]
    #[allow(non_snake_case)]
    struct ProcessMemoryCounters {
        cb: u32,
        PageFaultCount: u32,
        PeakWorkingSetSize: usize,
        WorkingSetSize: usize,
        QuotaPeakPagedPoolUsage: usize,
        QuotaPagedPoolUsage: usize,
        QuotaPeakNonPagedPoolUsage: usize,
        QuotaNonPagedPoolUsage: usize,
        PagefileUsage: usize,
        PeakPagefileUsage: usize,
    }

    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut core::ffi::c_void;
        fn K32GetProcessMemoryInfo(
            process: *mut core::ffi::c_void,
            ppsmemcounters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }

    let mut counters = ProcessMemoryCounters {
        cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
        PageFaultCount: 0,
        PeakWorkingSetSize: 0,
        WorkingSetSize: 0,
        QuotaPeakPagedPoolUsage: 0,
        QuotaPagedPoolUsage: 0,
        QuotaPeakNonPagedPoolUsage: 0,
        QuotaNonPagedPoolUsage: 0,
        PagefileUsage: 0,
        PeakPagefileUsage: 0,
    };

    // SAFETY: GetCurrentProcess returns a pseudo-handle to the calling process and
    // K32GetProcessMemoryInfo writes into our properly sized #[repr(C)] struct.
    let ok = unsafe {
        K32GetProcessMemoryInfo(
            GetCurrentProcess(),
            &mut counters as *mut ProcessMemoryCounters,
            counters.cb,
        )
    };
    if ok != 0 {
        Some(counters.PeakWorkingSetSize as u64)
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
pub fn read_peak_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kb: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|num| num.parse().ok())?;
            return Some(kb * 1024);
        }
    }
    None
}

#[cfg(not(any(target_os = "windows", target_os = "linux")))]
pub fn read_peak_rss_bytes() -> Option<u64> {
    None
}

fn percentile_sorted(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) * pct) / 100;
    sorted[idx]
}

fn build_latency_distribution(
    mut samples_ns_per_event: Vec<u64>,
    sample_batch_size: usize,
) -> LatencyDistribution {
    samples_ns_per_event.sort_unstable();
    let sample_count = samples_ns_per_event.len();
    LatencyDistribution {
        unit: "ns_per_event",
        sample_count,
        sample_batch_size,
        min_ns_per_event: samples_ns_per_event.first().copied().unwrap_or(0),
        p50_ns_per_event: percentile_sorted(&samples_ns_per_event, 50),
        p95_ns_per_event: percentile_sorted(&samples_ns_per_event, 95),
        p99_ns_per_event: percentile_sorted(&samples_ns_per_event, 99),
        max_ns_per_event: samples_ns_per_event.last().copied().unwrap_or(0),
    }
}

fn kraken_update_payload_with_top10_checksum(
    book: &mut OrderBook,
    bid_price: &str,
    bid_qty: &str,
    ask_price: &str,
    ask_qty: &str,
) -> Result<Vec<u8>, RecorderError> {
    let pre_json = format!(
        r#"{{"channel":"book","type":"update","data":[{{"symbol":"BTC/USD","bids":[{{"price":"{bid_price}","qty":"{bid_qty}"}}],"asks":[{{"price":"{ask_price}","qty":"{ask_qty}"}}],"checksum":0}}]}}"#
    );
    let evt = decode_record_payload(Venue::Kraken, Channel::KrakenBook, pre_json.as_bytes())?;
    if let VenueEvent::KrakenBook { bids, asks, .. } = evt {
        book.apply_side_updates(true, bids);
        book.apply_side_updates(false, asks);
    }
    let crc = book.kraken_top10_crc32();
    Ok(format!(
        r#"{{"channel":"book","type":"update","data":[{{"symbol":"BTC/USD","bids":[{{"price":"{bid_price}","qty":"{bid_qty}"}}],"asks":[{{"price":"{ask_price}","qty":"{ask_qty}"}}],"checksum":{crc}}}]}}"#
    )
    .into_bytes())
}

fn build_seeded_workload(
    events_per_run: usize,
) -> Result<(DualVenueReducer, Vec<PreparedEvent>, String), RecorderError> {
    let mut base_reducer = DualVenueReducer::new("BTC-USDT");

    // Seed Binance initial snapshot (id 1000) + initial bridge (1001)
    let binance_snap_bytes = br#"{"lastUpdateId":1000,"bids":[["45283.5","0.50000000"],["45283.0","1.20000000"],["45282.5","2.00000000"],["45282.0","3.10000000"],["45281.5","4.00000000"]],"asks":[["45285.2","0.40000000"],["45285.8","1.10000000"],["45286.4","2.20000000"],["45287.0","3.30000000"],["45287.5","4.40000000"]]}"#.to_vec();
    let rec1 = TapeRecord {
        raw_offset: 32,
        next_offset: 200,
        session_id: 1,
        capture_ordinal: 1,
        receipt_ns: 1_700_000_000_000_000_000,
        venue_time_ns: None,
        venue: Venue::Binance,
        channel: Channel::BinanceSnapshot,
        instrument: "BTC-USDT".into(),
        raw_bytes: binance_snap_bytes,
    };
    let ev1 = decode_record_payload(rec1.venue, rec1.channel, &rec1.raw_bytes)?;
    base_reducer.apply_event(&rec1, ev1);

    let binance_bridge_bytes =
        br#"{"E":1700000000010,"U":1001,"u":1001,"b":[["45283.6","0.75000000"]],"a":[["45285.1","0.35000000"]]}"#
            .to_vec();
    let rec2 = TapeRecord {
        raw_offset: 200,
        next_offset: 350,
        session_id: 1,
        capture_ordinal: 2,
        receipt_ns: 1_700_000_000_001_000_000,
        venue_time_ns: Some(1_700_000_000_010_000_000),
        venue: Venue::Binance,
        channel: Channel::BinanceDiff,
        instrument: "BTC-USDT".into(),
        raw_bytes: binance_bridge_bytes,
    };
    let ev2 = decode_record_payload(rec2.venue, rec2.channel, &rec2.raw_bytes)?;
    base_reducer.apply_event(&rec2, ev2);

    // Seed Kraken official 10x10 snapshot
    let kraken_snap_bytes = kraken_official_worked_example_json();
    let rec3 = TapeRecord {
        raw_offset: 350,
        next_offset: 900,
        session_id: 1,
        capture_ordinal: 3,
        receipt_ns: 1_700_000_000_002_000_000,
        venue_time_ns: None,
        venue: Venue::Kraken,
        channel: Channel::KrakenBook,
        instrument: "BTC-USDT".into(),
        raw_bytes: kraken_snap_bytes,
    };
    let ev3 = decode_record_payload(rec3.venue, rec3.channel, &rec3.raw_bytes)?;
    base_reducer.apply_event(&rec3, ev3);

    // Pre-generate deterministic continuous stream of valid alternating Binance diffs & Kraken updates
    let mut shadow_kraken_book = base_reducer.kraken.book.clone();
    let mut prepared = Vec::with_capacity(events_per_run);
    let mut hasher = Sha256::new();
    let mut next_b_uid = 1002u64;
    let mut offset = 900u64;

    for i in 0..events_per_run {
        let ordinal = 4 + i as u64;
        let receipt_ns = 1_700_000_000_003_000_000 + (i as u64) * 100_000;
        let price_step = ((i * 17) % 64) as u64;
        let delete_tick = i % 14 == 0;
        let qty_frac = if delete_tick {
            0u64
        } else {
            1000_0000u64 + ((i % 97) as u64) * 10_000
        };
        let qty_str = if delete_tick {
            "0.00000000".to_string()
        } else {
            format!("0.{qty_frac:08}")
        };
        let kraken_qty_frac = 1000_0000u64 + ((i % 97) as u64) * 10_000;
        let kraken_qty_str = format!("0.{kraken_qty_frac:08}");

        let (venue, channel, raw_bytes, venue_time_ns) = if i % 2 == 0 {
            let bp = format!("45283.{price_step:02}");
            let ap = format!("45285.{:02}", 10 + price_step);
            let uid = next_b_uid;
            next_b_uid += 1;
            let raw = format!(
                r#"{{"E":1700000001000,"U":{uid},"u":{uid},"b":[["{bp}","{qty_str}"]],"a":[["{ap}","{qty_str}"]]}}"#
            )
            .into_bytes();
            (
                Venue::Binance,
                Channel::BinanceDiff,
                raw,
                Some(1_700_000_001_000_000_000),
            )
        } else {
            // Keep mutations strictly within valid top-10 range so Kraken checksum stays Valid
            let bp = match i % 4 {
                1 => "45283.5",
                _ => "45283.4",
            };
            let ap = match i % 4 {
                1 => "45285.2",
                _ => "45286.4",
            };
            let raw = kraken_update_payload_with_top10_checksum(
                &mut shadow_kraken_book,
                bp,
                &kraken_qty_str,
                ap,
                &kraken_qty_str,
            )?;
            (Venue::Kraken, Channel::KrakenBook, raw, None)
        };

        hasher.update(&raw_bytes);
        let len = raw_bytes.len() as u64;
        let record = TapeRecord {
            raw_offset: offset,
            next_offset: offset + 63 + len,
            session_id: 1,
            capture_ordinal: ordinal,
            receipt_ns,
            venue_time_ns,
            venue,
            channel,
            instrument: "BTC-USDT".into(),
            raw_bytes,
        };
        offset = record.next_offset;
        let preparsed = decode_record_payload(record.venue, record.channel, &record.raw_bytes)?;
        prepared.push(PreparedEvent { record, preparsed });
    }

    let full_hex = format!("{:x}", hasher.finalize());
    Ok((base_reducer, prepared, full_hex[..16].to_string()))
}

pub fn run_benchmark_suite(
    events_per_run: usize,
    runs: usize,
    warmup_runs: usize,
) -> Result<BenchmarkSuiteReport, RecorderError> {
    if events_per_run < 64 || runs == 0 {
        return Err(RecorderError::InvalidArgument(
            "bench requires events_per_run >= 64 and runs >= 1".into(),
        ));
    }

    let env = detect_environment();
    let (base_reducer, prepared, fixture_sha256_prefix) = build_seeded_workload(events_per_run)?;
    let sample_batch_size = 64usize.min(events_per_run);

    // Phase 1: Zero-alloc parse-to-publish (DeserializeSeed JSON decode + fixed-point + BTreeMap reduce + top_of_book)
    let mut scratch = AdapterScratch::new();
    for _ in 0..warmup_runs {
        let mut r = base_reducer.clone();
        for item in &prepared {
            let brec = BorrowedTapeRecord {
                raw_offset: item.record.raw_offset,
                next_offset: item.record.next_offset,
                session_id: item.record.session_id,
                capture_ordinal: item.record.capture_ordinal,
                receipt_ns: item.record.receipt_ns,
                venue_time_ns: item.record.venue_time_ns,
                venue: item.record.venue,
                channel: item.record.channel,
                instrument: &item.record.instrument,
                raw_bytes: &item.record.raw_bytes,
            };
            decode_record_with_scratch(
                item.record.venue,
                item.record.channel,
                &item.record.raw_bytes,
                &mut scratch,
                |evt: BorrowedVenueEvent<'_>| r.apply_borrowed_event(&brec, evt),
            )?;
            black_box(r.binance.book.top_of_book());
            black_box(r.kraken.book.top_of_book());
        }
    }

    let mut full_samples = Vec::with_capacity((events_per_run / sample_batch_size) * runs + runs);
    let mut full_total_ns = 0u128;
    let mut final_full_digest = String::new();

    for _ in 0..runs {
        let mut r = base_reducer.clone();
        let run_start = Instant::now();
        for chunk in prepared.chunks(sample_batch_size) {
            let t0 = Instant::now();
            for item in chunk {
                let brec = BorrowedTapeRecord {
                    raw_offset: item.record.raw_offset,
                    next_offset: item.record.next_offset,
                    session_id: item.record.session_id,
                    capture_ordinal: item.record.capture_ordinal,
                    receipt_ns: item.record.receipt_ns,
                    venue_time_ns: item.record.venue_time_ns,
                    venue: item.record.venue,
                    channel: item.record.channel,
                    instrument: &item.record.instrument,
                    raw_bytes: &item.record.raw_bytes,
                };
                decode_record_with_scratch(
                    item.record.venue,
                    item.record.channel,
                    &item.record.raw_bytes,
                    &mut scratch,
                    |evt| r.apply_borrowed_event(&brec, evt),
                )?;
                black_box(r.binance.book.top_of_book());
                black_box(r.kraken.book.top_of_book());
            }
            let ns = t0.elapsed().as_nanos();
            full_samples.push((ns / chunk.len() as u128) as u64);
        }
        full_total_ns += run_start.elapsed().as_nanos();
        final_full_digest = r.canonical_hash();
    }

    let total_measured_events = events_per_run * runs;
    let full_elapsed_sec = full_total_ns as f64 / 1_000_000_000.0;
    let full_parse_to_publish = BenchPhaseReport {
        phase_name: "full_parse_to_publish",
        description: "Decode RawValue JSON payload + FixedPoint parse + DualVenueReducer BTreeMap update + Kraken CRC32 + TopOfBook publish",
        runs,
        warmup_runs,
        events_per_run,
        total_measured_events,
        total_elapsed_ms: full_total_ns as f64 / 1_000_000.0,
        throughput_events_per_sec: (total_measured_events as f64) / full_elapsed_sec.max(1e-9),
        latency: build_latency_distribution(full_samples, sample_batch_size),
        final_book_digest: final_full_digest,
    };

    // Phase 2: Isolated in-memory BTreeMap mutation + Kraken CRC32 + TopOfBook (excludes JSON parsing)
    for _ in 0..warmup_runs {
        let mut r = base_reducer.clone();
        for item in &prepared {
            apply_preparsed_mutation(&mut r, &item.preparsed);
            black_box(r.binance.book.top_of_book());
            black_box(r.kraken.book.top_of_book());
        }
    }

    let mut mut_samples = Vec::with_capacity((events_per_run / sample_batch_size) * runs + runs);
    let mut mut_total_ns = 0u128;
    let mut final_mut_digest = String::new();

    for _ in 0..runs {
        let mut r = base_reducer.clone();
        let run_start = Instant::now();
        for chunk in prepared.chunks(sample_batch_size) {
            let t0 = Instant::now();
            for item in chunk {
                apply_preparsed_mutation(&mut r, &item.preparsed);
                black_box(r.binance.book.top_of_book());
                black_box(r.kraken.book.top_of_book());
            }
            let ns = t0.elapsed().as_nanos();
            mut_samples.push((ns / chunk.len() as u128) as u64);
        }
        mut_total_ns += run_start.elapsed().as_nanos();
        final_mut_digest = r.canonical_hash();
    }

    let mut_elapsed_sec = mut_total_ns as f64 / 1_000_000_000.0;
    let in_memory_book_mutation = BenchPhaseReport {
        phase_name: "in_memory_book_mutation",
        description: "Zero-alloc Copy BookLevel BTreeMap apply_side_slice + streaming Kraken top-10 CRC32 + TopOfBook publish (no JSON parse/IO)",
        runs,
        warmup_runs,
        events_per_run,
        total_measured_events,
        total_elapsed_ms: mut_total_ns as f64 / 1_000_000.0,
        throughput_events_per_sec: (total_measured_events as f64) / mut_elapsed_sec.max(1e-9),
        latency: build_latency_distribution(mut_samples, sample_batch_size),
        final_book_digest: final_mut_digest,
    };

    // Phase 3: Zero-allocation scratch-buffer append_fast to LZ4 v2 tape, then O(1) streaming replay
    let bench_dir = std::env::temp_dir().join(format!("mdr-bench-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&bench_dir);
    let tape_path = bench_dir.join("bench.tape");
    let manifest_path = bench_dir.join("bench_manifest.json");
    let _ = std::fs::remove_file(&tape_path);
    let _ = std::fs::remove_file(&manifest_path);

    let mut append_samples = Vec::with_capacity((events_per_run / sample_batch_size) * runs + runs);
    let mut append_total_ns = 0u128;
    for run_idx in 0..(1 + runs) {
        let _ = std::fs::remove_file(&tape_path);
        let _ = std::fs::remove_file(&manifest_path);
        let mut writer = TapeWriter::open_or_create(&tape_path, &manifest_path)?;
        let run_start = Instant::now();
        for chunk in prepared.chunks(sample_batch_size) {
            let t0 = Instant::now();
            for item in chunk {
                writer.append_fast(
                    item.record.venue,
                    item.record.channel,
                    &item.record.instrument,
                    item.record.receipt_ns,
                    item.record.venue_time_ns,
                    &item.record.raw_bytes,
                )?;
            }
            let ns = t0.elapsed().as_nanos();
            if run_idx >= 1 {
                append_samples.push((ns / chunk.len() as u128) as u64);
            }
        }
        writer.flush()?;
        let elapsed_ns = run_start.elapsed().as_nanos();
        if run_idx >= 1 {
            append_total_ns += elapsed_ns;
        }
    }

    let append_elapsed_sec = append_total_ns as f64 / 1_000_000_000.0;
    let zero_alloc_tape_append = BenchPhaseReport {
        phase_name: "zero_alloc_tape_append",
        description: "Scratch-reusing LZ4 v3 append_fast + CRC32 + sparse .idx + final run flush",
        runs,
        warmup_runs: 1,
        events_per_run,
        total_measured_events,
        total_elapsed_ms: append_total_ns as f64 / 1_000_000.0,
        throughput_events_per_sec: (total_measured_events as f64) / append_elapsed_sec.max(1e-9),
        latency: build_latency_distribution(append_samples, sample_batch_size),
        final_book_digest: full_parse_to_publish.final_book_digest.clone(),
    };

    // Phase 3b: Production durable group-commit path (sync_data + manifest atomic rename every 256 records)
    let dur_runs = runs.clamp(1, 3);
    let dur_events = events_per_run.clamp(DEFAULT_FLUSH_BATCH_RECORDS, 2048);
    let dur_slice = &prepared[..dur_events];
    let mut dur_samples =
        Vec::with_capacity((dur_events / sample_batch_size) * dur_runs + dur_runs);
    let mut dur_total_ns = 0u128;
    let dur_tape = bench_dir.join("bench_durable.tape");
    let dur_manifest = bench_dir.join("bench_durable_manifest.json");
    for run_idx in 0..(1 + dur_runs) {
        let _ = std::fs::remove_file(&dur_tape);
        let _ = std::fs::remove_file(&dur_manifest);
        let mut writer = TapeWriter::open_or_create(&dur_tape, &dur_manifest)?;
        let mut written_since_flush = 0usize;
        let run_start = Instant::now();
        for chunk in dur_slice.chunks(sample_batch_size) {
            let t0 = Instant::now();
            for item in chunk {
                writer.append_fast(
                    item.record.venue,
                    item.record.channel,
                    &item.record.instrument,
                    item.record.receipt_ns,
                    item.record.venue_time_ns,
                    &item.record.raw_bytes,
                )?;
                written_since_flush += 1;
                if written_since_flush >= DEFAULT_FLUSH_BATCH_RECORDS {
                    writer.flush()?;
                    written_since_flush = 0;
                }
            }
            if run_idx >= 1 {
                dur_samples.push((t0.elapsed().as_nanos() / chunk.len() as u128) as u64);
            }
        }
        writer.flush()?;
        if run_idx >= 1 {
            dur_total_ns += run_start.elapsed().as_nanos();
        }
    }
    let dur_measured = dur_runs * dur_events;
    let dur_elapsed_sec = dur_total_ns as f64 / 1_000_000_000.0;
    let durable_group_commit_256 = BenchPhaseReport {
        phase_name: "durable_group_commit_256",
        description: "End-to-end append_fast + OS sync_data() fsync & atomic manifest rename every 256 frames",
        runs: dur_runs,
        warmup_runs: 1,
        events_per_run: dur_events,
        total_measured_events: dur_measured,
        total_elapsed_ms: dur_total_ns as f64 / 1_000_000.0,
        throughput_events_per_sec: (dur_measured as f64) / dur_elapsed_sec.max(1e-9),
        latency: build_latency_distribution(dur_samples, sample_batch_size),
        final_book_digest: full_parse_to_publish.final_book_digest.clone(),
    };

    let mut tape_samples = Vec::with_capacity((events_per_run / sample_batch_size) * runs + runs);
    let mut tape_total_ns = 0u128;
    let mut final_tape_digest = String::new();
    let mut compression_ratio = 1.0f64;

    for run_idx in 0..(warmup_runs + runs) {
        let mut r = base_reducer.clone();
        let mut t0 = Instant::now();
        let mut chunk_count = 0usize;
        let run_start = Instant::now();
        let mut stream = TapeStream::open(&tape_path, 0)?;
        while let Some(rec) = stream.read_next_borrowed()? {
            decode_record_with_scratch(
                rec.venue,
                rec.channel,
                rec.raw_bytes,
                &mut scratch,
                |evt| r.apply_borrowed_event(&rec, evt),
            )?;
            black_box(r.binance.book.top_of_book());
            chunk_count += 1;
            if chunk_count >= sample_batch_size {
                if run_idx >= warmup_runs {
                    tape_samples.push((t0.elapsed().as_nanos() / chunk_count as u128) as u64);
                }
                chunk_count = 0;
                t0 = Instant::now();
            }
        }
        let elapsed_ns = run_start.elapsed().as_nanos();
        let s_stats = stream.finish_stats();
        if s_stats.stored_payload_bytes > 0 {
            compression_ratio =
                s_stats.raw_payload_bytes as f64 / s_stats.stored_payload_bytes as f64;
        }
        if run_idx >= warmup_runs {
            tape_total_ns += elapsed_ns;
            final_tape_digest = r.canonical_hash();
        }
    }
    let _ = std::fs::remove_dir_all(&bench_dir);

    let tape_elapsed_sec = tape_total_ns as f64 / 1_000_000_000.0;
    let streaming_lz4_tape_replay = BenchPhaseReport {
        phase_name: "streaming_lz4_tape_replay",
        description: "Zero-alloc TapeStream read_next_borrowed + CRC32 + LZ4 + DeserializeSeed decode + book reduce",
        runs,
        warmup_runs,
        events_per_run,
        total_measured_events,
        total_elapsed_ms: tape_total_ns as f64 / 1_000_000.0,
        throughput_events_per_sec: (total_measured_events as f64) / tape_elapsed_sec.max(1e-9),
        latency: build_latency_distribution(tape_samples, sample_batch_size),
        final_book_digest: final_tape_digest,
    };

    // Phase 4: Heavy realistic burst: 50-level batch mutations (25 bid + 25 ask) across a 1000-level deep book
    let heavy_events = (events_per_run / 10).max(200);
    let (heavy_base_book, heavy_batches) = build_heavy_1000deep_workload(heavy_events)?;
    let heavy_runs = runs.clamp(1, 5);
    let mut heavy_samples = Vec::with_capacity(heavy_runs * heavy_events);
    let mut heavy_total_ns = 0u128;
    let mut heavy_digest = String::new();
    let heavy_batch_sample = 16usize.min(heavy_events);

    for run_idx in 0..(1 + heavy_runs) {
        let mut book = heavy_base_book.clone();
        let t0_run = Instant::now();
        for chunk in heavy_batches.chunks(heavy_batch_sample) {
            let t0 = Instant::now();
            for (bids, asks) in chunk {
                book.apply_side_slice(true, bids);
                book.apply_side_slice(false, asks);
                black_box(book.kraken_top10_crc32());
                black_box(book.top_of_book());
            }
            if run_idx >= 1 {
                heavy_samples.push((t0.elapsed().as_nanos() / chunk.len() as u128) as u64);
            }
        }
        if run_idx >= 1 {
            heavy_total_ns += t0_run.elapsed().as_nanos();
            heavy_digest = format!("{:08x}", book.kraken_top10_crc32());
        }
    }

    let heavy_total_events = heavy_runs * heavy_events;
    let heavy_elapsed_sec = heavy_total_ns as f64 / 1_000_000_000.0;
    let heavy_50level_on_1000deep = BenchPhaseReport {
        phase_name: "heavy_50level_on_1000deep",
        description: "50-level BTreeMap batch mutation (25 bids + 25 asks + top-10 CRC32) on 1,000-level deep book",
        runs: heavy_runs,
        warmup_runs: 1,
        events_per_run: heavy_events,
        total_measured_events: heavy_total_events,
        total_elapsed_ms: heavy_total_ns as f64 / 1_000_000.0,
        throughput_events_per_sec: (heavy_total_events as f64) / heavy_elapsed_sec.max(1e-9),
        latency: build_latency_distribution(heavy_samples, heavy_batch_sample),
        final_book_digest: heavy_digest,
    };

    let peak_rss_bytes = read_peak_rss_bytes();
    let peak_rss_mib = peak_rss_bytes.map(|b| (b as f64) / (1024.0 * 1024.0));

    Ok(BenchmarkSuiteReport {
        environment: env,
        fixture_sha256_prefix,
        workload_mix: "50% Binance diff (64-tick spread + 0-qty deletes) + 50% Kraken update + 50-lvl 1000-deep w/ deletes + durable fsync@256",
        peak_rss_bytes,
        peak_rss_mib,
        lz4_tape_compression_ratio: compression_ratio,
        full_parse_to_publish,
        in_memory_book_mutation,
        heavy_50level_on_1000deep,
        zero_alloc_tape_append,
        durable_group_commit_256,
        streaming_lz4_tape_replay,
    })
}

type HeavyWorkload = (OrderBook, Vec<(Vec<BookLevel>, Vec<BookLevel>)>);

fn build_heavy_1000deep_workload(event_count: usize) -> Result<HeavyWorkload, RecorderError> {
    let mut book = OrderBook::new();
    let mut seed_bids = Vec::with_capacity(1000);
    let mut seed_asks = Vec::with_capacity(1000);
    for lvl in 0..1000usize {
        let bp_s = format!("{}.00", 50_000 - lvl);
        let ap_s = format!("{}.00", 50_001 + lvl);
        let q_s = "1.00000000";
        seed_bids.push(BookLevel {
            price: FixedPoint::parse(&bp_s)?,
            price_token: CompactToken::from_str_token(&bp_s)?,
            qty: FixedPoint::parse(q_s)?,
            qty_token: CompactToken::from_str_token(q_s)?,
        });
        seed_asks.push(BookLevel {
            price: FixedPoint::parse(&ap_s)?,
            price_token: CompactToken::from_str_token(&ap_s)?,
            qty: FixedPoint::parse(q_s)?,
            qty_token: CompactToken::from_str_token(q_s)?,
        });
    }
    book.apply_side_updates(true, seed_bids);
    book.apply_side_updates(false, seed_asks);

    let mut batches = Vec::with_capacity(event_count);
    for i in 0..event_count {
        let mut b = Vec::with_capacity(25);
        let mut a = Vec::with_capacity(25);
        for j in 0..25usize {
            let offset = (i * 7 + j * 13) % 900;
            let bp_s = format!("{}.00", 50_000 - offset);
            let ap_s = format!("{}.00", 50_001 + offset);
            // Alternate 0-quantity deletes with fresh insertions so BTreeMap exercises real removals & splits
            let q_s = if (i + j) % 7 == 0 {
                "0.00000000".to_string()
            } else {
                format!("1.{:08}", ((i + j) % 900) + 1)
            };
            b.push(BookLevel {
                price: FixedPoint::parse(&bp_s)?,
                price_token: CompactToken::from_str_token(&bp_s)?,
                qty: FixedPoint::parse(&q_s)?,
                qty_token: CompactToken::from_str_token(&q_s)?,
            });
            a.push(BookLevel {
                price: FixedPoint::parse(&ap_s)?,
                price_token: CompactToken::from_str_token(&ap_s)?,
                qty: FixedPoint::parse(&q_s)?,
                qty_token: CompactToken::from_str_token(&q_s)?,
            });
        }
        batches.push((b, a));
    }
    Ok((book, batches))
}

fn apply_preparsed_mutation(reducer: &mut DualVenueReducer, event: &VenueEvent) {
    match event {
        VenueEvent::BinanceDiff { bids, asks, .. } => {
            apply_zero_alloc_levels(&mut reducer.binance.book, bids, asks);
        }
        VenueEvent::KrakenBook { bids, asks, .. } => {
            apply_zero_alloc_levels(&mut reducer.kraken.book, bids, asks);
            black_box(reducer.kraken.book.kraken_top10_crc32());
        }
        VenueEvent::BinanceSnapshot { bids, asks, .. } => {
            reducer.binance.book.clear();
            apply_zero_alloc_levels(&mut reducer.binance.book, bids, asks);
        }
        VenueEvent::MarketTrade { .. } | VenueEvent::IngestionLoss { .. } => {}
    }
}

fn apply_zero_alloc_levels(book: &mut OrderBook, bids: &[BookLevel], asks: &[BookLevel]) {
    book.apply_side_slice(true, bids);
    book.apply_side_slice(false, asks);
}
