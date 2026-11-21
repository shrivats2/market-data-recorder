use std::io::{BufWriter, Write};
use std::ops::ControlFlow;
use std::path::Path;

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::adapter::{AdapterScratch, BorrowedVenueEvent, decode_record_with_scratch};
use crate::error::RecorderError;
use crate::reducer::{DualVenueReducer, OrderBook};
use crate::tape::UnifiedTapeStream;
use crate::types::{BookValidity, Venue};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExportManifest<'a> {
    schema_version: &'a str,
    dataset_id: &'a str,
    title: &'a str,
    description: &'a str,
    provenance: &'a str,
    source: &'a str,
    source_license: &'a str,
    session: &'a str,
    venue: &'a str,
    instrument: ExportInstrument<'a>,
    timestamp_precision: &'a str,
    clock_basis: &'a str,
    max_quote_age_ms: u64,
    digest: ExportDigest,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExportInstrument<'a> {
    symbol: &'a str,
    base_asset: &'a str,
    quote_currency: &'a str,
    units: &'a str,
    multiplier: &'a str,
    tick_size: &'a str,
    lot_size: &'a str,
}

#[derive(Debug, Serialize)]
struct ExportDigest {
    algorithm: &'static str,
    value: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkstationQuote {
    quote_id: String,
    venue: &'static str,
    instrument: String,
    bid_price: String,
    bid_size: String,
    ask_price: String,
    ask_size: String,
    event_time_ms: u64,
    receipt_time_ms: u64,
    ingestion_seq: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkstationMarketTrade {
    trade_id: String,
    venue: &'static str,
    instrument: String,
    price: String,
    quantity: String,
    aggressor_side: &'static str,
    event_time_ms: u64,
    receipt_time_ms: u64,
    ingestion_seq: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkstationLevel {
    price: String,
    size: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkstationL2Snapshot {
    snapshot_id: String,
    venue: &'static str,
    instrument: String,
    event_time_ms: u64,
    receipt_time_ms: u64,
    ingestion_seq: u64,
    bids: Vec<WorkstationLevel>,
    asks: Vec<WorkstationLevel>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ExportSummary {
    pub output_dir: String,
    pub dataset_id: String,
    pub quote_count: usize,
    pub trade_count: usize,
    pub l2_snapshot_count: usize,
    pub sha256_digest: String,
}

fn export_venue_name(venue: Venue) -> &'static str {
    match venue {
        Venue::Binance => "BINANCE_SPOT",
        Venue::Kraken => "KRAKEN_SPOT",
    }
}

fn format_book_l2(
    book: &OrderBook,
    depth_limit: usize,
) -> (Vec<WorkstationLevel>, Vec<WorkstationLevel>) {
    let bids = book
        .bids
        .values()
        .take(depth_limit)
        .map(|l| WorkstationLevel {
            price: l.price.format_canonical(),
            size: l.qty.format_canonical(),
        })
        .collect();
    let asks = book
        .asks
        .values()
        .take(depth_limit)
        .map(|l| WorkstationLevel {
            price: l.price.format_canonical(),
            size: l.qty.format_canonical(),
        })
        .collect();
    (bids, asks)
}

fn compute_workstation_digest_from_files(dir: &Path) -> Result<String, RecorderError> {
    let mut hasher = Sha256::new();
    for name in [
        "orders.jsonl",
        "fills.jsonl",
        "quotes.jsonl",
        "market_trades.jsonl",
        "l2_snapshots.jsonl",
    ] {
        let body = std::fs::read_to_string(dir.join(name))?;
        let normalized = body.replace("\r\n", "\n");
        hasher.update(format!("FILE:{name}\n").as_bytes());
        hasher.update(normalized.as_bytes());
        if !normalized.ends_with('\n') {
            hasher.update(b"\n");
        }
    }
    Ok(format!("{:x}", hasher.finalize()))
}

#[derive(Debug, Clone, Default)]
pub struct ExportOptions<'a> {
    pub tick_size: Option<&'a str>,
    pub lot_size: Option<&'a str>,
}

fn split_base_quote(instrument: &str) -> (&str, &str) {
    if let Some((b, q)) = instrument
        .split_once('-')
        .or_else(|| instrument.split_once('/'))
    {
        return (b, q);
    }
    for quote in [
        "FDUSD", "USDT", "USDC", "TUSD", "BUSD", "USD", "EUR", "BTC", "ETH",
    ] {
        if let Some(base) = instrument.strip_suffix(quote)
            && !base.is_empty()
        {
            return (base, quote);
        }
    }
    (instrument, "UNKNOWN")
}

/// Streams a raw tape in O(1) memory with zero-alloc decode and exports valid quotes,
/// L2 snapshots, and public trades matching Project A's execution-workstation JSONL + SHA-256 contract.
pub fn export_for_workstation(
    tape_path: impl AsRef<Path>,
    output_dir: impl AsRef<Path>,
    dataset_id: &str,
    instrument: &str,
    max_quote_age_ms: u64,
) -> Result<ExportSummary, RecorderError> {
    export_for_workstation_with_options(
        tape_path,
        output_dir,
        dataset_id,
        instrument,
        max_quote_age_ms,
        ExportOptions::default(),
    )
}

pub fn export_for_workstation_with_options(
    tape_path: impl AsRef<Path>,
    output_dir: impl AsRef<Path>,
    dataset_id: &str,
    instrument: &str,
    max_quote_age_ms: u64,
    options: ExportOptions<'_>,
) -> Result<ExportSummary, RecorderError> {
    let out = output_dir.as_ref();
    std::fs::create_dir_all(out)?;
    std::fs::write(out.join("orders.jsonl"), "")?;
    std::fs::write(out.join("fills.jsonl"), "")?;

    let mut quotes_writer = BufWriter::new(std::fs::File::create(out.join("quotes.jsonl"))?);
    let mut trades_writer = BufWriter::new(std::fs::File::create(out.join("market_trades.jsonl"))?);
    let mut l2_writer = BufWriter::new(std::fs::File::create(out.join("l2_snapshots.jsonl"))?);

    let mut stream = UnifiedTapeStream::open(tape_path, 0)?;
    let mut scratch = AdapterScratch::new();
    let mut reducer = DualVenueReducer::new(instrument);

    let mut q_idx = 0usize;
    let mut t_idx = 0usize;
    let mut l2_idx = 0usize;

    stream.for_each_borrowed(|rec, _seg| {
        if rec.instrument != instrument {
            return Ok(ControlFlow::Continue(()));
        }

        let receipt_ms = rec.receipt_ns / 1_000_000;
        let event_ms = rec.venue_time_ns.map_or(receipt_ms, |ns| ns / 1_000_000);

        let mut handled_book_update = false;
        let mut io_err: Option<RecorderError> = None;

        decode_record_with_scratch(
            rec.venue,
            rec.channel,
            rec.raw_bytes,
            &mut scratch,
            |event| {
                if io_err.is_some() {
                    return;
                }
                if let BorrowedVenueEvent::MarketTrade {
                    trade_id,
                    price,
                    qty,
                    aggressor_sell,
                    event_time_ms,
                } = event
                {
                    t_idx += 1;
                    let tr = WorkstationMarketTrade {
                        trade_id: trade_id.to_string(),
                        venue: export_venue_name(rec.venue),
                        instrument: instrument.to_string(),
                        price: price.format_canonical(),
                        quantity: qty.format_canonical(),
                        aggressor_side: if aggressor_sell { "SELL" } else { "BUY" },
                        event_time_ms: if event_time_ms > 0 {
                            event_time_ms
                        } else {
                            event_ms
                        },
                        receipt_time_ms: receipt_ms,
                        ingestion_seq: rec.capture_ordinal,
                    };
                    if let Err(e) = serde_json::to_writer(&mut trades_writer, &tr)
                        .map_err(RecorderError::from)
                        .and_then(|()| trades_writer.write_all(b"\n").map_err(RecorderError::from))
                    {
                        io_err = Some(e);
                        return;
                    }
                    reducer.apply_borrowed_event(&rec, event);
                } else {
                    handled_book_update = true;
                    reducer.apply_borrowed_event(&rec, event);
                }
            },
        )?;
        if let Some(e) = io_err {
            return Err(e);
        }

        if !handled_book_update {
            return Ok(ControlFlow::Continue(()));
        }

        let (book, valid, updated_ord) = match rec.venue {
            Venue::Binance => (
                &reducer.binance.book,
                matches!(reducer.binance.validity, BookValidity::Valid),
                reducer.binance.last_ordinal == Some(rec.capture_ordinal),
            ),
            Venue::Kraken => (
                &reducer.kraken.book,
                matches!(reducer.kraken.validity, BookValidity::Valid),
                reducer.kraken.last_ordinal == Some(rec.capture_ordinal),
            ),
        };

        if !valid || !updated_ord {
            return Ok(ControlFlow::Continue(()));
        }

        let top = book.top_of_book();
        if let (Some(bp), Some(bq), Some(ap), Some(aq)) =
            (top.bid_price, top.bid_qty, top.ask_price, top.ask_qty)
        {
            q_idx += 1;
            let quote = WorkstationQuote {
                quote_id: format!("MDR-Q-{q_idx:04}"),
                venue: export_venue_name(rec.venue),
                instrument: instrument.to_string(),
                bid_price: bp.format_canonical(),
                bid_size: bq.format_canonical(),
                ask_price: ap.format_canonical(),
                ask_size: aq.format_canonical(),
                event_time_ms: event_ms,
                receipt_time_ms: receipt_ms,
                ingestion_seq: rec.capture_ordinal,
            };
            serde_json::to_writer(&mut quotes_writer, &quote)?;
            quotes_writer.write_all(b"\n")?;

            l2_idx += 1;
            let (bids, asks) = format_book_l2(book, 15);
            let snap = WorkstationL2Snapshot {
                snapshot_id: format!("MDR-L2-{l2_idx:04}"),
                venue: export_venue_name(rec.venue),
                instrument: instrument.to_string(),
                event_time_ms: event_ms,
                receipt_time_ms: receipt_ms,
                ingestion_seq: rec.capture_ordinal,
                bids,
                asks,
            };
            serde_json::to_writer(&mut l2_writer, &snap)?;
            l2_writer.write_all(b"\n")?;
        }
        Ok(ControlFlow::Continue(()))
    })?;

    quotes_writer.flush()?;
    trades_writer.flush()?;
    l2_writer.flush()?;
    let stream_stats = stream.finish_stats();

    let digest_value = compute_workstation_digest_from_files(out)?;
    let (base_asset, quote_currency) = split_base_quote(instrument);

    let manifest = ExportManifest {
        schema_version: "1.0",
        dataset_id,
        title: "Dual-Venue Market-Data Recorder Export",
        description: "Deterministic Binance + Kraken top-of-book quotes, Level-2 snapshots, and public trades replayed in O(1) memory from MDRTAPE1 tape (invalid/gapped states omitted).",
        provenance: "RECORDED_CAPTURE",
        source: "Exported by market-data-recorder (Project B) conforming to Project A COMPANION_CONTRACT.md",
        source_license: "MIT",
        session: &stream_stats.sha256_prefix,
        venue: "BINANCE_KRAKEN_DUAL",
        instrument: ExportInstrument {
            symbol: instrument,
            base_asset,
            quote_currency,
            units: "BASE_UNITS",
            multiplier: "1",
            tick_size: options.tick_size.unwrap_or("0.00000001"),
            lot_size: options.lot_size.unwrap_or("0.00000001"),
        },
        timestamp_precision: "MILLISECOND",
        clock_basis: "LOCAL_RECEIPT_UTC_MS",
        max_quote_age_ms,
        digest: ExportDigest {
            algorithm: "SHA-256",
            value: digest_value.clone(),
        },
    };

    std::fs::write(
        out.join("manifest.json"),
        serde_json::to_string_pretty(&manifest)?,
    )?;

    Ok(ExportSummary {
        output_dir: out.display().to_string(),
        dataset_id: dataset_id.to_string(),
        quote_count: q_idx,
        trade_count: t_idx,
        l2_snapshot_count: l2_idx,
        sha256_digest: digest_value,
    })
}
