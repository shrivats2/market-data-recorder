use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use serde::Serialize;

use market_data_recorder::bench::run_benchmark_suite;
use market_data_recorder::capture::{InboundFrame, run_bounded_burst};
use market_data_recorder::checkpoint::ReplayCheckpoint;
use market_data_recorder::error::RecorderError;
use market_data_recorder::export::export_for_workstation;
use market_data_recorder::query::{
    AsOfTarget, DEFAULT_STALENESS_THRESHOLD_MS, build_incident_report,
    kraken_official_worked_example_json, render_incident_markdown, replay_tape,
};
use market_data_recorder::tape::{TapeWriter, now_utc_ns, read_tape_from_offset};
use market_data_recorder::types::{CLOCK_SAMPLING_POLICY, Channel, Venue};

#[derive(Debug, Parser)]
#[command(
    name = "market-data-recorder",
    version,
    about = "Deterministic dual-venue (Binance + Kraken) market-data recorder, raw tape verifier, book reducer, and as-of audit CLI."
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Verify raw binary tape headers, interior CRC32s, and capture ordinal monotonicity.
    Verify(VerifyArgs),
    /// Replay a tape from genesis or a verified checkpoint and emit canonical state hashes.
    Replay(ReplayArgs),
    /// Query dual-venue top-of-book and cross-venue spread usability as of an ordinal or receipt_ns.
    AsOf(AsOfArgs),
    /// Produce a structured incident & stale-spread audit report for a recorded tape.
    Incident(IncidentArgs),
    /// Export valid reduced quotes and L2 snapshots in Project A (execution-workstation) JSONL format.
    ExportWorkstation(ExportArgs),
    /// Run separated release-mode throughput and latency benchmarks.
    Bench(BenchArgs),
    /// Execute end-to-end deterministic demonstration covering sync, gaps, stale spreads, crash recovery, and burst overflow.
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
    /// Directory where reproducible demo artifacts (tape, checkpoint, export, incident report) are written.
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
    record_count: usize,
    durable_end_offset: u64,
    file_len: u64,
    torn_tail_bytes: u64,
    sha256_prefix: String,
    last_session_id: Option<u64>,
    last_capture_ordinal: Option<u64>,
}

#[derive(Debug, Serialize)]
struct DemoSummary {
    clock_policy: &'static str,
    session_ids_seen: Vec<u64>,
    torn_tail_recovered_bytes: u64,
    corrupt_interior_rejected: bool,
    checkpoint_v2_rejected: bool,
    checkpoint_resume_hash_match: bool,
    full_replay_hash: String,
    checkpoint_replay_hash: String,
    binance_gap_detected_and_restored: bool,
    stale_spread_blocked: bool,
    queue_drained_lost: u64,
    queue_slow_consumer_lost: u64,
    workstation_export_quotes: usize,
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
            let summary = read_tape_from_offset(&args.tape, 0)?;
            let out = VerifySummary {
                tape_path: args.tape.display().to_string(),
                format_version: summary.format_version,
                created_utc_ns: summary.created_utc_ns,
                record_count: summary.records.len(),
                durable_end_offset: summary.durable_end_offset,
                file_len: summary.file_len,
                torn_tail_bytes: summary.torn_tail_bytes,
                sha256_prefix: summary.sha256_prefix,
                last_session_id: summary.records.last().map(|r| r.session_id),
                last_capture_ordinal: summary.records.last().map(|r| r.capture_ordinal),
            };
            if args.json {
                println!("{}", serde_json::to_string_pretty(&out)?);
            } else {
                println!("Verified raw tape: {}", out.tape_path);
                println!(
                    "  version={} records={} durable_offset={}/{} torn_tail_bytes={} sha256_prefix={}",
                    out.format_version,
                    out.record_count,
                    out.durable_end_offset,
                    out.file_len,
                    out.torn_tail_bytes,
                    out.sha256_prefix
                );
            }
        }
        Commands::Replay(args) => {
            let (outcome, _as_of, _reducer, _applied) = replay_tape(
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
            let (_outcome, as_of, _reducer, _applied) = replay_tape(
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
        Commands::Incident(args) => {
            let (full_outcome, full_as_of, _reducer, _recs) = replay_tape(
                &args.tape,
                &args.instrument,
                None,
                None,
                None,
                args.staleness_ms,
            )?;
            let mut checks = vec![full_as_of];
            if let Some(ts) = args.receipt_ns {
                let (_o, ts_as_of, _r, _a) = replay_tape(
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
            let summary = export_for_workstation(
                &args.tape,
                &args.out_dir,
                &args.dataset_id,
                &args.instrument,
                args.max_quote_age_ms,
            )?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                println!(
                    "Exported dataset '{}' to {} (quotes={}, l2_snapshots={}, sha256={})",
                    summary.dataset_id,
                    summary.output_dir,
                    summary.quote_count,
                    summary.l2_snapshot_count,
                    summary.sha256_digest
                );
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
                    "  Workload digest: {} | Peak RSS: {:.2} MiB",
                    report.fixture_sha256_prefix,
                    report.peak_rss_mib.unwrap_or(0.0)
                );
                for phase in [
                    &report.full_parse_to_publish,
                    &report.in_memory_book_mutation,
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
    let burst_drained_tape = root.join("demo_burst_drained.tape");
    let burst_drained_manifest = root.join("demo_burst_drained.manifest.json");
    let burst_lost_tape = root.join("demo_burst_lost.tape");
    let burst_lost_manifest = root.join("demo_burst_lost.manifest.json");
    let export_dir = root.join("workstation_export");
    let incident_md_path = root.join("incident_report.md");

    for p in [
        &tape_path,
        &manifest_path,
        &ckpt_path,
        &corrupt_tape_path,
        &burst_drained_tape,
        &burst_drained_manifest,
        &burst_lost_tape,
        &burst_lost_manifest,
    ] {
        if p.exists() {
            let _ = std::fs::remove_file(p);
        }
    }

    let base_ns: u64 = 1_731_000_000_000_000_000;
    let ms = |m: u64| base_ns + m * 1_000_000;

    // Session 1: Binance buffered bridge [99, 101] + Snapshot 100 + Repeat [100,101] + Kraken Official Example (3310070434)
    let mut writer = TapeWriter::open_or_create(&tape_path, &manifest_path)?;
    // Ordinal 1: buffered diff [99, 101] arriving before snapshot 100
    writer.append(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        ms(10),
        Some(1_731_000_000_010_000_000),
        br#"{"E":1731000000010,"U":99,"u":101,"b":[["45283.6","0.40000000"]],"a":[["45285.1","0.25000000"]]}"#,
    )?;
    // Ordinal 2: Kraken official worked snapshot (CRC32 = 3310070434)
    writer.append(
        Venue::Kraken,
        Channel::KrakenBook,
        "BTC-USDT",
        ms(20),
        None,
        &kraken_official_worked_example_json(),
    )?;
    // Ordinal 3: Binance snapshot lastUpdateId = 100
    writer.append(
        Venue::Binance,
        Channel::BinanceSnapshot,
        "BTC-USDT",
        ms(30),
        None,
        br#"{"lastUpdateId":100,"bids":[["45283.5","0.10000000"],["45282.0","1.00000000"]],"asks":[["45285.2","0.20000000"],["45286.0","1.00000000"]]}"#,
    )?;
    // Ordinal 4: Repeat Binance diff [100, 101] ignored idempotently
    writer.append(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        ms(40),
        Some(1_731_000_000_040_000_000),
        br#"{"E":1731000000040,"U":100,"u":101,"b":[["45280.0","9.00000000"]],"a":[]}"#,
    )?;
    writer.flush()?;
    drop(writer);

    // Save checkpoint at ordinal 4 before crash/restart & gap injection
    let (_pre_out, _pre_asof, _pre_red, _) =
        replay_tape(&tape_path, "BTC-USDT", None, Some(&ckpt_path), None, 500)?;

    // Negative check 1: checkpoint version v2 mismatch must be rejected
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

    // Simulate torn final record at EOF from crash prior to flush
    {
        let mut f = OpenOptions::new().append(true).open(&tape_path)?;
        f.write_all(&[
            0x40, 0x00, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03,
        ])?;
        f.sync_all()?;
    }

    // Session 2 after restart: TapeWriter recovers torn tail & increments session ID cleanly
    let mut writer2 = TapeWriter::open_or_create(&tape_path, &manifest_path)?;
    let torn_tail_recovered_bytes = writer2.recovered_torn_bytes();

    // Ordinal 5: Binance gap [103, 103] skips 102 and rallies above Kraken ask -> apparent crossed spread while Binance is invalid!
    writer2.append(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        ms(100),
        Some(1_731_000_000_100_000_000),
        br#"{"E":1731000000100,"U":103,"u":103,"b":[["45295.0","0.50000000"]],"a":[["45296.0","0.50000000"]]}"#,
    )?;
    // Ordinal 6: Binance new snapshot (id=200) + Ordinal 7 bridge [200, 202] rallies Binance to 45295.0 while Kraken stays Valid but OLD (ms(20))!
    writer2.append(
        Venue::Binance,
        Channel::BinanceSnapshot,
        "BTC-USDT",
        ms(2_400),
        None,
        br#"{"lastUpdateId":200,"bids":[["45295.0","0.60000000"],["45294.0","1.00000000"]],"asks":[["45296.5","0.40000000"],["45297.0","1.00000000"]]}"#,
    )?;
    writer2.append(
        Venue::Binance,
        Channel::BinanceDiff,
        "BTC-USDT",
        ms(2_520),
        Some(1_731_000_002_520_000_000),
        br#"{"E":1731000002520,"U":200,"u":202,"b":[["45295.5","0.50000000"]],"a":[["45296.5","0.40000000"]]}"#,
    )?;
    writer2.flush()?;
    drop(writer2);

    // Negative check 2: corrupt interior byte -> must fail verification with CorruptInteriorRecord
    std::fs::copy(&tape_path, &corrupt_tape_path)?;
    {
        let mut bytes = std::fs::read(&corrupt_tape_path)?;
        if bytes.len() > 80 {
            bytes[64] ^= 0xFF;
            std::fs::write(&corrupt_tape_path, bytes)?;
        }
    }
    let corrupt_interior_rejected = matches!(
        read_tape_from_offset(&corrupt_tape_path, 0),
        Err(RecorderError::CorruptInteriorRecord { .. })
    );

    let full_summary = read_tape_from_offset(&tape_path, 0)?;
    let mut session_ids_seen: Vec<u64> =
        full_summary.records.iter().map(|r| r.session_id).collect();
    session_ids_seen.dedup();

    // Replay full tape vs resume from checkpoint with staleness threshold 500ms:
    let (full_out, stale_end_asof, _, _) =
        replay_tape(&tape_path, "BTC-USDT", None, None, None, 500)?;
    let (ckpt_out, _, _, _) =
        replay_tape(&tape_path, "BTC-USDT", Some(&ckpt_path), None, None, 500)?;
    let (_, at_gap_asof, _, _) = replay_tape(
        &tape_path,
        "BTC-USDT",
        None,
        None,
        Some(AsOfTarget::Ordinal(5)),
        500,
    )?;

    let report = build_incident_report(
        full_out.clone(),
        vec![at_gap_asof.clone(), stale_end_asof.clone()],
    );
    std::fs::write(&incident_md_path, render_incident_markdown(&report))?;

    // Bounded queue stress: Drained vs Lost
    let sample_frames: Vec<InboundFrame> = (0..24u64)
        .map(|i| {
            InboundFrame::with_receipt_ns(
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
            )
        })
        .collect();
    let drained_stats = run_bounded_burst(
        &burst_drained_tape,
        &burst_drained_manifest,
        32,
        sample_frames.clone(),
        None,
    )
    .await?;
    let lost_stats = run_bounded_burst(
        &burst_lost_tape,
        &burst_lost_manifest,
        2,
        sample_frames,
        Some(Duration::from_millis(8)),
    )
    .await?;

    // Export compatible Project A dataset
    let export = export_for_workstation(
        &tape_path,
        &export_dir,
        "recorded-mdr-demo-v1",
        "BTC-USDT",
        500,
    )?;

    Ok(DemoSummary {
        clock_policy: CLOCK_SAMPLING_POLICY,
        session_ids_seen,
        torn_tail_recovered_bytes,
        corrupt_interior_rejected,
        checkpoint_v2_rejected,
        checkpoint_resume_hash_match: full_out.canonical_hash == ckpt_out.canonical_hash,
        full_replay_hash: full_out.canonical_hash.clone(),
        checkpoint_replay_hash: ckpt_out.canonical_hash.clone(),
        binance_gap_detected_and_restored: full_out
            .incidents
            .iter()
            .any(|inc| inc.venue == Venue::Binance && inc.restored_ordinal == Some(7)),
        stale_spread_blocked: !matches!(
            stale_end_asof.spread_status,
            market_data_recorder::query::SpreadStatus::Usable
        ) && stale_end_asof.usable_cross_venue_edge.is_none()
            && stale_end_asof.apparent_cross_venue_edge.is_some(),
        queue_drained_lost: drained_stats.dropped_frames,
        queue_slow_consumer_lost: lost_stats.dropped_frames,
        workstation_export_quotes: export.quote_count,
        workstation_export_digest: export.sha256_digest,
        incident_report_markdown_path: Some(incident_md_path.display().to_string()),
    })
}

fn print_human_demo(d: &DemoSummary) {
    println!("Market-Data Recorder Demo Suite (Binance + Kraken)");
    println!("  Clock policy                    : {}", d.clock_policy);
    println!(
        "  Sessions across restart         : {:?}",
        d.session_ids_seen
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
        "  Bounded queue drained/slow-lost : drained_lost={} | overflow_lost={}",
        d.queue_drained_lost, d.queue_slow_consumer_lost
    );
    println!(
        "  Workstation export              : {} quotes (sha256={})",
        d.workstation_export_quotes,
        &d.workstation_export_digest[..16]
    );
}
