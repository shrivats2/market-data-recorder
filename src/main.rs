use std::fs::OpenOptions;
use std::io::Write;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use serde::Serialize;

use market_data_recorder::bench::run_benchmark_suite;
use market_data_recorder::capture::{InboundFrame, run_bounded_burst_with_delays};
use market_data_recorder::checkpoint::ReplayCheckpoint;
use market_data_recorder::error::RecorderError;
use market_data_recorder::export::{
    ExportOptions, export_for_workstation, export_for_workstation_with_options,
};
use market_data_recorder::live::{LiveCaptureConfig, run_live_capture};
use market_data_recorder::query::{
    AsOfTarget, DEFAULT_STALENESS_THRESHOLD_MS, build_incident_report,
    kraken_official_worked_example_json, render_incident_markdown, replay_tape,
    scan_raw_from_index,
};
use market_data_recorder::tape::{TapeSink, TapeWriter, UnifiedTapeStream, now_utc_ns};
use market_data_recorder::types::{CLOCK_SAMPLING_POLICY, Channel, Venue};

#[derive(Debug, Parser)]
#[command(
    name = "market-data-recorder",
    version,
    about = "Deterministic dual-venue (Binance + Kraken) market-data recorder, raw tape verifier, book reducer, self-healing multi-pair WS/REST collector, and as-of audit CLI."
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Streamingly verify single `.tape` files or rolling segment directories in O(1) memory.
    Verify(VerifyArgs),
    /// Replay a tape or segment directory in O(1) memory from genesis or a verified checkpoint.
    Replay(ReplayArgs),
    /// Query dual-venue top-of-book and cross-venue spread usability as of an ordinal or receipt_ns.
    AsOf(AsOfArgs),
    /// Binary-search `.idx` sidecars in O(log K) and inspect raw captured frames starting at an ordinal or timestamp.
    ScanRaw(ScanRawArgs),
    /// Produce a structured incident & stale-spread audit report for a recorded tape.
    Incident(IncidentArgs),
    /// Export valid reduced quotes, L2 snapshots, and public trades in Project A JSONL format.
    ExportWorkstation(ExportArgs),
    /// Connect concurrently to live Binance Spot & Kraken WebSocket v2 feeds across 1+ pairs with optional rolling segments.
    Live(LiveArgs),
    /// Run separated release-mode throughput and latency benchmarks (including 1000-deep heavy bursts and zero-alloc appends).
    Bench(BenchArgs),
    /// Execute end-to-end deterministic verification suite covering sync, gaps, stale spreads, fast tail recovery, and isolated queue backpressure.
    Demo(DemoArgs),
}

#[derive(Debug, Args)]
struct VerifyArgs {
    #[arg(long)]
    tape: PathBuf,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct ReplayArgs {
    #[arg(long)]
    tape: PathBuf,
    #[arg(long, default_value = "BTC-USDT")]
    instrument: String,
    #[arg(long)]
    checkpoint: Option<PathBuf>,
    #[arg(long)]
    save_checkpoint: Option<PathBuf>,
    #[arg(long, default_value_t = DEFAULT_STALENESS_THRESHOLD_MS)]
    staleness_ms: u64,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct AsOfArgs {
    #[arg(long)]
    tape: PathBuf,
    #[arg(long, default_value = "BTC-USDT")]
    instrument: String,
    #[arg(long, group = "target", required = true)]
    ordinal: Option<u64>,
    #[arg(long, group = "target", required = true)]
    receipt_ns: Option<u64>,
    #[arg(long)]
    checkpoint: Option<PathBuf>,
    #[arg(long, default_value_t = DEFAULT_STALENESS_THRESHOLD_MS)]
    staleness_ms: u64,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct ScanRawArgs {
    #[arg(long)]
    tape: PathBuf,
    #[arg(long, group = "target", required = true)]
    ordinal: Option<u64>,
    #[arg(long, group = "target", required = true)]
    receipt_ns: Option<u64>,
    #[arg(long, default_value_t = 10)]
    limit: usize,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct IncidentArgs {
    #[arg(long)]
    tape: PathBuf,
    #[arg(long, default_value = "BTC-USDT")]
    instrument: String,
    #[arg(long)]
    receipt_ns: Option<u64>,
    #[arg(long, default_value_t = DEFAULT_STALENESS_THRESHOLD_MS)]
    staleness_ms: u64,
    #[arg(long)]
    markdown: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct ExportArgs {
    #[arg(long)]
    tape: PathBuf,
    #[arg(long)]
    out_dir: PathBuf,
    #[arg(long, default_value = "recorded-dual-venue-v1")]
    dataset_id: String,
    #[arg(long, default_value = "BTC-USDT")]
    instrument: String,
    #[arg(long, default_value_t = DEFAULT_STALENESS_THRESHOLD_MS)]
    max_quote_age_ms: u64,
    #[arg(long)]
    tick_size: Option<String>,
    #[arg(long)]
    lot_size: Option<String>,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct LiveArgs {
    /// Path to single `.tape` file or segment output directory (when --max-segment-bytes is set).
    #[arg(long)]
    tape: PathBuf,
    #[arg(long)]
    manifest: Option<PathBuf>,
    /// Comma-separated instrument list (e.g. BTC-USDT or BTC-USDT,ETH-USDT or BTC-USDT=btcusdt:BTC/USDT).
    #[arg(long, default_value = "BTC-USDT")]
    pairs: String,
    /// Optional rolling segment threshold in bytes (wires SegmentedTapeWriter).
    #[arg(long)]
    max_segment_bytes: Option<u64>,
    #[arg(long, default_value_t = 15)]
    duration_secs: u64,
    #[arg(long, default_value_t = 15)]
    idle_timeout_secs: u64,
    /// Kraken WS v2 book channel depth (valid: 10, 25, 100, 500, 1000).
    #[arg(long, default_value_t = 100)]
    kraken_depth: u32,
    #[arg(long, default_value_t = 4096)]
    queue_capacity: usize,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct BenchArgs {
    #[arg(long, default_value_t = 10_000)]
    events: usize,
    #[arg(long, default_value_t = 7)]
    runs: usize,
    #[arg(long, default_value_t = 2)]
    warmup: usize,
    #[arg(long)]
    out: Option<PathBuf>,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct DemoArgs {
    #[arg(long)]
    out_dir: Option<PathBuf>,
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Serialize)]
struct VerifySummary {
    tape_path: String,
    format_version: u16,
    created_utc_ns: u64,
    record_count: u64,
    compressed_records: u64,
    compression_ratio: f64,
    durable_end_offset: u64,
    file_len: u64,
    torn_tail_bytes: u64,
    is_full_file_hash: bool,
    sha256_prefix: String,
    last_session_id: Option<u64>,
    last_capture_ordinal: Option<u64>,
}

#[derive(Debug, Serialize)]
struct DemoSummary {
    clock_policy: &'static str,
    tape_format_version: u16,
    session_ids_seen: Vec<u64>,
    used_fast_tail_recovery: bool,
    torn_tail_recovered_bytes: u64,
    corrupt_interior_rejected: bool,
    checkpoint_v2_rejected: bool,
    checkpoint_resume_hash_match: bool,
    full_replay_hash: String,
    checkpoint_replay_hash: String,
    binance_gap_detected_and_restored: bool,
    stale_spread_blocked: bool,
    crossed_book_rejected: bool,
    queue_drained_lost: u64,
    queue_isolated_binance_lost: u64,
    queue_isolated_kraken_lost: u64,
    segmented_records_verified: u64,
    workstation_export_quotes: usize,
    workstation_export_trades: usize,
    workstation_export_digest: String,
    incident_report_markdown_path: Option<String>,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(2)
        }
    }
}

async fn run(cli: Cli) -> Result<(), RecorderError> {
    match cli.command {
        Commands::Verify(args) => {
            let mut stream = UnifiedTapeStream::open(&args.tape, 0)?;
            stream.for_each_borrowed(|_, _| Ok(ControlFlow::Continue(())))?;
            let s = stream.finish_stats();
            let ratio = if s.stored_payload_bytes > 0 {
                s.raw_payload_bytes as f64 / s.stored_payload_bytes as f64
            } else {
                1.0
            };
            let out = VerifySummary {
                tape_path: args.tape.display().to_string(),
                format_version: s.format_version,
                created_utc_ns: s.created_utc_ns,
                record_count: s.records_read,
                compressed_records: s.compressed_records,
                compression_ratio: ratio,
                durable_end_offset: s.durable_end_offset,
                file_len: s.file_len,
                torn_tail_bytes: s.torn_tail_bytes,
                is_full_file_hash: s.is_full_file_hash,
                sha256_prefix: s.sha256_prefix,
                last_session_id: s.last_session_id,
                last_capture_ordinal: s.last_capture_ordinal,
            };
            if args.json {
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!(
                    "Verified raw tape/segments (O(1) stream): {}",
                    out.tape_path
                );
                println!(
                    "  version={} records={} compressed={} ratio={:.2}x durable_offset={}/{} torn_tail_bytes={} full_hash={} sha256={}",
                    out.format_version,
                    out.record_count,
                    out.compressed_records,
                    out.compression_ratio,
                    out.durable_end_offset,
                    out.file_len,
                    out.torn_tail_bytes,
                    out.is_full_file_hash,
                    out.sha256_prefix
                );
            }
        }
        Commands::Replay(args) => {
            let (outcome, _as_of, _reducer) = replay_tape(
                &args.tape,
                &args.instrument,
                args.checkpoint.as_deref(),
                args.save_checkpoint.as_deref(),
                None,
                args.staleness_ms,
            )?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&outcome)?);
            } else {
                println!(
                    "Replay complete: records={} last_ordinal={} hash={}",
                    outcome.records_replayed, outcome.last_capture_ordinal, outcome.canonical_hash
                );
                println!(
                    "  Binance usable={} validity={:?}",
                    outcome.binance.usable, outcome.binance.validity
                );
                println!(
                    "  Kraken  usable={} validity={:?}",
                    outcome.kraken.usable, outcome.kraken.validity
                );
                println!("  Incidents recorded: {}", outcome.incidents.len());
            }
        }
        Commands::AsOf(args) => {
            let target = match (args.ordinal, args.receipt_ns) {
                (Some(ord), None) => AsOfTarget::Ordinal(ord),
                (None, Some(ts)) => AsOfTarget::ReceiptNs(ts),
                _ => {
                    return Err(RecorderError::InvalidArgument(
                        "provide exactly one of --ordinal or --receipt-ns".into(),
                    ));
                }
            };
            let (_outcome, as_of, _reducer) = replay_tape(
                &args.tape,
                &args.instrument,
                args.checkpoint.as_deref(),
                None,
                Some(target),
                args.staleness_ms,
            )?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&as_of)?);
            } else {
                println!("As-Of Query [{}] ({})", as_of.query, as_of.instrument);
                println!(
                    "  Binance: usable={} stale={} age_ms={:?} bid={:?} ask={:?}",
                    as_of.binance.usable,
                    as_of.binance.stale,
                    as_of.binance.age_ms,
                    as_of.binance.top.bid_price.map(|p| p.format_canonical()),
                    as_of.binance.top.ask_price.map(|p| p.format_canonical())
                );
                println!(
                    "  Kraken : usable={} stale={} age_ms={:?} bid={:?} ask={:?}",
                    as_of.kraken.usable,
                    as_of.kraken.stale,
                    as_of.kraken.age_ms,
                    as_of.kraken.top.bid_price.map(|p| p.format_canonical()),
                    as_of.kraken.top.ask_price.map(|p| p.format_canonical())
                );
                println!(
                    "  Apparent cross edge: {:?}",
                    as_of.apparent_cross_venue_edge
                );
                println!("  Usable cross edge  : {:?}", as_of.usable_cross_venue_edge);
                println!("  Spread status      : {:?}", as_of.spread_status);
                println!("  Boundary note      : {}", as_of.passive_queue_note);
            }
        }
        Commands::ScanRaw(args) => {
            let target = match (args.ordinal, args.receipt_ns) {
                (Some(ord), None) => AsOfTarget::Ordinal(ord),
                (None, Some(ts)) => AsOfTarget::ReceiptNs(ts),
                _ => {
                    return Err(RecorderError::InvalidArgument(
                        "provide exactly one of --ordinal or --receipt-ns".into(),
                    ));
                }
            };
            let window = scan_raw_from_index(&args.tape, target, args.limit)?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&window)?);
            } else {
                println!(
                    "Indexed scan (segment={:?}, seek_offset={}, seek_ordinal={}, returned={})",
                    window.index_hit_segment,
                    window.index_seek_offset,
                    window.index_seek_ordinal,
                    window.records_returned
                );
                for rec in &window.records {
                    println!(
                        "  ord={} session={} receipt_ns={} venue={} inst={} payload_bytes={}",
                        rec.capture_ordinal,
                        rec.session_id,
                        rec.receipt_ns,
                        rec.venue,
                        rec.instrument,
                        rec.payload_utf8.len()
                    );
                }
            }
        }
        Commands::Incident(args) => {
            let (full_outcome, full_as_of, _reducer) = replay_tape(
                &args.tape,
                &args.instrument,
                None,
                None,
                None,
                args.staleness_ms,
            )?;
            let mut checks = vec![full_as_of];
            if let Some(ts) = args.receipt_ns {
                let (_o, ts_as_of, _r) = replay_tape(
                    &args.tape,
                    &args.instrument,
                    None,
                    None,
                    Some(AsOfTarget::ReceiptNs(ts)),
                    args.staleness_ms,
                )?;
                checks.push(ts_as_of);
            }
            let report = build_incident_report(full_outcome, checks);
            if args.markdown {
                print!("{}", render_incident_markdown(&report));
            } else if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print!("{}", render_incident_markdown(&report));
            }
        }
        Commands::ExportWorkstation(args) => {
            let summary = export_for_workstation_with_options(
                &args.tape,
                &args.out_dir,
                &args.dataset_id,
                &args.instrument,
                args.max_quote_age_ms,
                ExportOptions {
                    tick_size: args.tick_size.as_deref(),
                    lot_size: args.lot_size.as_deref(),
                },
            )?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                println!(
                    "Exported dataset '{}' to {} (quotes={}, trades={}, l2_snapshots={}, sha256={})",
                    summary.dataset_id,
                    summary.output_dir,
                    summary.quote_count,
                    summary.trade_count,
                    summary.l2_snapshot_count,
                    summary.sha256_digest
                );
            }
        }
        Commands::Live(args) => {
            let manifest = args
                .manifest
                .unwrap_or_else(|| args.tape.with_extension("manifest.json"));
            let pair_list: Vec<String> = args
                .pairs
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            let mut cfg = LiveCaptureConfig::public_pairs(
                args.tape,
                manifest,
                args.max_segment_bytes,
                pair_list,
                args.duration_secs,
            )?;
            cfg.queue_capacity_per_venue = args.queue_capacity;
            cfg.idle_read_timeout = Duration::from_secs(args.idle_timeout_secs.max(1));
            cfg.kraken_book_depth = args.kraken_depth;

            let report = run_live_capture(cfg).await?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "Live Capture Complete (pairs={:?}, session={}, flushes={}, durable_offset={})",
                    report.pairs,
                    report.stats.session_id,
                    report.stats.periodic_flushes,
                    report.stats.final_durable_offset
                );
                println!(
                    "  Binance: messages={} snapshots={} resnapshots={} reconnects={} idle_timeouts={} dropped={} unknown_sym={}",
                    report.binance_messages,
                    report.binance_snapshots,
                    report.binance_resnapshots_triggered,
                    report.binance_reconnects,
                    report.binance_idle_timeouts,
                    report.stats.binance_dropped_frames,
                    report.binance_unknown_symbol_frames
                );
                println!(
                    "  Kraken : messages={} resubscribes={} reconnects={} idle_timeouts={} dropped={} unknown_sym={}",
                    report.kraken_messages,
                    report.kraken_resubscribes_triggered,
                    report.kraken_reconnects,
                    report.kraken_idle_timeouts,
                    report.stats.kraken_dropped_frames,
                    report.kraken_unknown_symbol_frames
                );
                if let Some(err) = report.last_error {
                    println!("  Note / last transport error: {err}");
                }
            }
        }
        Commands::Bench(args) => {
            let report = run_benchmark_suite(args.events, args.runs, args.warmup)?;
            let json = serde_json::to_string_pretty(&report)?;
            if let Some(out_path) = args.out {
                if let Some(parent) = out_path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(&out_path, &json)?;
            }
            if args.json {
                println!("{json}");
            } else {
                println!(
                    "Benchmark [{} | {} | {} threads | rustc: {}]",
                    report.environment.build_profile,
                    report.environment.os,
                    report.environment.cpu_logical_cores,
                    report.environment.rustc_version
                );
                println!(
                    "  Workload digest: {} | LZ4 ratio: {:.2}x | Peak RSS: {:.2} MiB",
                    report.fixture_sha256_prefix,
                    report.lz4_tape_compression_ratio,
                    report.peak_rss_mib.unwrap_or(0.0)
                );
                for phase in [
                    &report.in_memory_book_mutation,
                    &report.full_parse_to_publish,
                    &report.heavy_50level_on_1000deep,
                    &report.zero_alloc_tape_append,
                    &report.durable_group_commit_256,
                    &report.streaming_lz4_tape_replay,
                ] {
                    println!(
                        "  [{}] {:.0} events/s | p50={} ns p95={} ns p99={} ns (runs={}, events/run={})",
                        phase.phase_name,
                        phase.throughput_events_per_sec,
                        phase.latency.p50_ns_per_event,
                        phase.latency.p95_ns_per_event,
                        phase.latency.p99_ns_per_event,
                        phase.runs,
                        phase.events_per_run
                    );
                }
            }
        }
        Commands::Demo(args) => {
            struct TempDirGuard(Option<PathBuf>);
            impl Drop for TempDirGuard {
                fn drop(&mut self) {
                    if let Some(ref p) = self.0 {
                        let _ = std::fs::remove_dir_all(p);
                    }
                }
            }
            let _guard;
            let root = match args.out_dir {
                Some(dir) => {
                    std::fs::create_dir_all(&dir)?;
                    _guard = TempDirGuard(None);
                    dir
                }
                None => {
                    let dir = std::env::temp_dir().join(format!(
                        "mdr-demo-{}-{}",
                        std::process::id(),
                        now_utc_ns()
                    ));
                    std::fs::create_dir_all(&dir)?;
                    _guard = TempDirGuard(Some(dir.clone()));
                    dir
                }
            };
            let demo_out = run_demo_suite(&root).await?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&demo_out)?);
            } else {
                print_human_demo(&demo_out);
            }
        }
    }
    Ok(())
}

async fn run_demo_suite(root: &Path) -> Result<DemoSummary, RecorderError> {
    let tape_path = root.join("demo_incident.tape");
    let manifest_path = root.join("demo_manifest.json");
    let ckpt_path = root.join("demo_checkpoint.ckpt.json");
    let corrupt_tape_path = root.join("demo_corrupt_interior.tape");
    let crossed_tape_path = root.join("demo_crossed.tape");
    let crossed_manifest = root.join("demo_crossed.manifest.json");
    let burst_drained_tape = root.join("demo_burst_drained.tape");
    let burst_drained_manifest = root.join("demo_burst_drained.manifest.json");
    let burst_lost_tape = root.join("demo_burst_lost.tape");
    let burst_lost_manifest = root.join("demo_burst_lost.manifest.json");
    let seg_dir = root.join("demo_segments");
    let export_dir = root.join("workstation_export");
    let incident_md_path = root.join("incident_report.md");

    for p in [
        &tape_path,
        &manifest_path,
        &ckpt_path,
        &corrupt_tape_path,
        &crossed_tape_path,
        &crossed_manifest,
        &burst_drained_tape,
        &burst_drained_manifest,
        &burst_lost_tape,
        &burst_lost_manifest,
    ] {
        if p.exists() {
            let _ = std::fs::remove_file(p);
        }
    }
    if seg_dir.exists() {
        let _ = std::fs::remove_dir_all(&seg_dir);
    }

    let base_ns: u64 = 1_731_000_000_000_000_000;
    let ms = |m: u64| base_ns + m * 1_000_000;

    let mut writer = TapeWriter::open_or_create(&tape_path, &manifest_path)?;
    let tape_format_version = writer.format_version();

    writer.append_fast(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        ms(10),
        Some(1_731_000_000_010_000_000),
        br#"{"E":1731000000010,"U":99,"u":101,"b":[["45283.6","0.40000000"]],"a":[["45285.1","0.25000000"]]}"#,
    )?;
    writer.append_fast(
        Venue::Kraken,
        Channel::KrakenBook,
        "BTC-USDT",
        ms(20),
        None,
        &kraken_official_worked_example_json(),
    )?;
    writer.append_fast(
        Venue::Binance,
        Channel::BinanceSnapshot,
        "BTC-USDT",
        ms(30),
        None,
        br#"{"lastUpdateId":100,"bids":[["45283.5","0.10000000"],["45282.0","1.00000000"]],"asks":[["45285.2","0.20000000"],["45286.0","1.00000000"]]}"#,
    )?;
    writer.append_fast(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        ms(40),
        Some(1_731_000_000_040_000_000),
        br#"{"E":1731000000040,"U":100,"u":101,"b":[["45280.0","9.00000000"]],"a":[]}"#,
    )?;
    writer.append_fast(
        Venue::Binance,
        Channel::BinanceTrade,
        "BTC-USDT",
        ms(45),
        Some(1_731_000_000_045_000_000),
        br#"{"t":88101,"T":1731000000045,"p":"45285.1","q":"0.15000000","m":false}"#,
    )?;
    writer.flush()?;
    drop(writer);

    let (_pre_out, _pre_asof, _pre_red) =
        replay_tape(&tape_path, "BTC-USDT", None, Some(&ckpt_path), None, 500)?;

    let v2_ckpt_path = root.join("ckpt_v2_invalid.json");
    let mut bad_ckpt = ReplayCheckpoint::load_checked(&ckpt_path)?;
    bad_ckpt.checkpoint_version = 2;
    bad_ckpt.save_atomic(&v2_ckpt_path)?;
    let checkpoint_v2_rejected = matches!(
        ReplayCheckpoint::load_checked(&v2_ckpt_path),
        Err(RecorderError::CheckpointVersionMismatch {
            expected: 1,
            found: 2
        })
    );

    {
        let mut f = OpenOptions::new().append(true).open(&tape_path)?;
        f.write_all(&[
            0x48, 0x00, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03,
        ])?;
        f.sync_all()?;
    }

    let mut writer2 = TapeWriter::open_or_create(&tape_path, &manifest_path)?;
    let torn_tail_recovered_bytes = writer2.recovered_torn_bytes();
    let used_fast_tail_recovery = writer2.used_fast_tail_recovery();

    writer2.append_fast(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        ms(100),
        Some(1_731_000_000_100_000_000),
        br#"{"E":1731000000100,"U":103,"u":103,"b":[["45295.0","0.50000000"]],"a":[["45296.0","0.50000000"]]}"#,
    )?;
    writer2.append_fast(
        Venue::Binance,
        Channel::BinanceSnapshot,
        "BTC-USDT",
        ms(2_400),
        None,
        br#"{"lastUpdateId":200,"bids":[["45295.0","0.60000000"],["45294.0","1.00000000"]],"asks":[["45296.5","0.40000000"],["45297.0","1.00000000"]]}"#,
    )?;
    writer2.append_fast(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        ms(2_520),
        Some(1_731_000_002_520_000_000),
        br#"{"E":1731000002520,"U":200,"u":202,"b":[["45295.5","0.50000000"]],"a":[["45296.5","0.40000000"]]}"#,
    )?;
    writer2.flush()?;
    drop(writer2);

    std::fs::copy(&tape_path, &corrupt_tape_path)?;
    {
        let mut bytes = std::fs::read(&corrupt_tape_path)?;
        if bytes.len() > 80 {
            bytes[64] ^= 0xFF;
            std::fs::write(&corrupt_tape_path, bytes)?;
        }
    }
    let mut corrupt_stream = UnifiedTapeStream::open(&corrupt_tape_path, 0)?;
    let corrupt_interior_rejected = matches!(
        corrupt_stream.next(),
        Some(Err(RecorderError::CorruptInteriorRecord { .. }))
    );

    let mut session_ids_seen = Vec::new();
    let mut stream = UnifiedTapeStream::open(&tape_path, 0)?;
    for item in &mut stream {
        let r = item?;
        if session_ids_seen.last().copied() != Some(r.session_id) {
            session_ids_seen.push(r.session_id);
        }
    }

    let (full_out, stale_end_asof, _) = replay_tape(&tape_path, "BTC-USDT", None, None, None, 500)?;
    let (ckpt_out, _, _) = replay_tape(&tape_path, "BTC-USDT", Some(&ckpt_path), None, None, 500)?;
    let (_, at_gap_asof, _) = replay_tape(
        &tape_path,
        "BTC-USDT",
        None,
        None,
        Some(AsOfTarget::Ordinal(6)),
        500,
    )?;

    let report = build_incident_report(full_out.clone(), vec![at_gap_asof, stale_end_asof.clone()]);
    std::fs::write(&incident_md_path, render_incident_markdown(&report))?;

    // Crossed single-venue book sanity check
    let mut cw = TapeWriter::open_or_create(&crossed_tape_path, &crossed_manifest)?;
    cw.append_fast(
        Venue::Binance,
        Channel::BinanceSnapshot,
        "BTC-USDT",
        ms(10),
        None,
        br#"{"lastUpdateId":10,"bids":[["45300.0","1.0"]],"asks":[["45285.0","1.0"]]}"#,
    )?;
    cw.flush()?;
    drop(cw);
    let (crossed_out, _, _) = replay_tape(&crossed_tape_path, "BTC-USDT", None, None, None, 500)?;
    let crossed_book_rejected = matches!(
        crossed_out.binance.validity,
        market_data_recorder::types::BookValidity::Invalid {
            reason: market_data_recorder::types::InvalidReason::CrossedBook { .. },
            ..
        }
    );

    // Multi-segment rolling directory capture & streaming verify check
    let mut sink = TapeSink::open(&seg_dir, seg_dir.join("m.json"), Some(1024))?;
    let sample_kraken = kraken_official_worked_example_json();
    for i in 0..8u64 {
        sink.append_fast(
            Venue::Kraken,
            Channel::KrakenBook,
            "BTC-USDT",
            ms(500 + i),
            None,
            &sample_kraken,
        )?;
    }
    sink.flush()?;
    drop(sink);
    let mut seg_stream = UnifiedTapeStream::open(&seg_dir, 0)?;
    for item in &mut seg_stream {
        let _ = item?;
    }
    let seg_stats = seg_stream.finish_stats();

    let mut mixed_frames: Vec<InboundFrame> = Vec::new();
    for i in 0..24u64 {
        mixed_frames.push(InboundFrame::with_receipt_ns(
            Venue::Binance,
            Channel::BinanceDiff,
            "BTC-USDT",
            ms(3000 + i),
            None,
            format!(
                r#"{{"E":1731000003000,"U":{},"u":{},"b":[],"a":[]}}"#,
                300 + i,
                300 + i
            )
            .into_bytes(),
        ));
    }
    for i in 0..4u64 {
        mixed_frames.push(InboundFrame::with_receipt_ns(
            Venue::Kraken,
            Channel::KrakenBook,
            "BTC-USDT",
            ms(3100 + i),
            None,
            kraken_official_worked_example_json(),
        ));
    }

    let drained_stats = run_bounded_burst_with_delays(
        &burst_drained_tape,
        &burst_drained_manifest,
        32,
        mixed_frames.clone(),
        None,
        None,
    )
    .await?;
    let lost_stats = run_bounded_burst_with_delays(
        &burst_lost_tape,
        &burst_lost_manifest,
        4,
        mixed_frames,
        Some(Duration::from_millis(8)),
        None,
    )
    .await?;

    let export = export_for_workstation(
        &tape_path,
        &export_dir,
        "recorded-mdr-demo-v1",
        "BTC-USDT",
        500,
    )?;

    Ok(DemoSummary {
        clock_policy: CLOCK_SAMPLING_POLICY,
        tape_format_version,
        session_ids_seen,
        used_fast_tail_recovery,
        torn_tail_recovered_bytes,
        corrupt_interior_rejected,
        checkpoint_v2_rejected,
        checkpoint_resume_hash_match: full_out.canonical_hash == ckpt_out.canonical_hash,
        full_replay_hash: full_out.canonical_hash.clone(),
        checkpoint_replay_hash: ckpt_out.canonical_hash.clone(),
        binance_gap_detected_and_restored: full_out
            .incidents
            .iter()
            .any(|inc| inc.venue == Venue::Binance && inc.restored_ordinal == Some(8)),
        stale_spread_blocked: !matches!(
            stale_end_asof.spread_status,
            market_data_recorder::query::SpreadStatus::Usable
        ) && stale_end_asof.usable_cross_venue_edge.is_none()
            && stale_end_asof.apparent_cross_venue_edge.is_some(),
        crossed_book_rejected,
        queue_drained_lost: drained_stats.dropped_frames,
        queue_isolated_binance_lost: lost_stats.binance_dropped_frames,
        queue_isolated_kraken_lost: lost_stats.kraken_dropped_frames,
        segmented_records_verified: seg_stats.records_read,
        workstation_export_quotes: export.quote_count,
        workstation_export_trades: export.trade_count,
        workstation_export_digest: export.sha256_digest,
        incident_report_markdown_path: Some(incident_md_path.display().to_string()),
    })
}

fn print_human_demo(d: &DemoSummary) {
    println!(
        "Market-Data Recorder Demo Suite (Binance + Kraken, MDRTAPE1 v{})",
        d.tape_format_version
    );
    println!("  Clock policy                    : {}", d.clock_policy);
    println!(
        "  Sessions across restart         : {:?}",
        d.session_ids_seen
    );
    println!(
        "  Fast O(1) tail-seek recovery    : {}",
        d.used_fast_tail_recovery
    );
    println!(
        "  Torn trailing bytes truncated   : {} bytes",
        d.torn_tail_recovered_bytes
    );
    println!(
        "  Corrupt interior rejected       : {}",
        d.corrupt_interior_rejected
    );
    println!(
        "  Checkpoint v2 rejected          : {}",
        d.checkpoint_v2_rejected
    );
    println!(
        "  Crossed single-venue rejected   : {}",
        d.crossed_book_rejected
    );
    println!(
        "  Full vs checkpoint hash match   : {} ({})",
        d.checkpoint_resume_hash_match,
        &d.full_replay_hash[..16]
    );
    println!(
        "  Binance gap detected & restored : {}",
        d.binance_gap_detected_and_restored
    );
    println!(
        "  Stale cross-venue edge blocked  : {}",
        d.stale_spread_blocked
    );
    println!(
        "  Rolling segment stream verified : {} records",
        d.segmented_records_verified
    );
    println!(
        "  Per-venue bounded queue isolation: drained_lost={} | binance_lost={} | kraken_lost={}",
        d.queue_drained_lost, d.queue_isolated_binance_lost, d.queue_isolated_kraken_lost
    );
    println!(
        "  Workstation export              : {} quotes, {} trades (sha256={})",
        d.workstation_export_quotes,
        d.workstation_export_trades,
        &d.workstation_export_digest[..16]
    );
}
