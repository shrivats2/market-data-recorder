use std::ops::ControlFlow;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::adapter::{AdapterScratch, BorrowedVenueEvent, decode_record_with_scratch};
use crate::checkpoint::ReplayCheckpoint;
use crate::error::RecorderError;
use crate::reducer::{BinanceBookState, DualVenueReducer, KrakenBookState};
use crate::tape::{UnifiedTapeStream, locate_sparse_index_entry};
use crate::types::{BookValidity, FIXED_SCALE, Incident, InvalidReason, TopOfBook, Venue};

pub const DEFAULT_STALENESS_THRESHOLD_MS: u64 = 1_000;
pub const PASSIVE_QUEUE_NON_CLAIM: &str = "Aggregated L2 depth captures price-level totals only; passive queue position and fill probability for resting orders cannot be claimed from tape replay alone.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsOfTarget {
    Ordinal(u64),
    ReceiptNs(u64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SpreadStatus {
    Usable,
    Unusable { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueAsOfSnapshot {
    pub venue: Venue,
    pub validity: BookValidity,
    pub stale: bool,
    pub age_ms: Option<u64>,
    #[serde(default)]
    pub venue_age_ms: Option<u64>,
    pub usable: bool,
    pub last_ordinal: Option<u64>,
    pub last_receipt_ns: Option<u64>,
    #[serde(default)]
    pub last_venue_time_ns: Option<u64>,
    pub last_update_id: Option<u64>,
    pub last_checksum: Option<u32>,
    pub duplicates_ignored: u64,
    pub top: TopOfBook,
    pub bid_depth: usize,
    pub ask_depth: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsOfReport {
    pub instrument: String,
    pub query: String,
    pub evaluated_at_receipt_ns: u64,
    pub staleness_threshold_ms: u64,
    pub target_ordinal_reached: u64,
    pub binance: VenueAsOfSnapshot,
    pub kraken: VenueAsOfSnapshot,
    pub spread_status: SpreadStatus,
    pub apparent_cross_venue_edge: Option<String>,
    pub usable_cross_venue_edge: Option<String>,
    pub canonical_hash: String,
    pub passive_queue_note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayOutcome {
    pub tape_path: String,
    pub checkpoint_used: Option<String>,
    pub records_replayed: usize,
    pub torn_tail_bytes: u64,
    pub tape_sha256_prefix: String,
    pub last_capture_ordinal: u64,
    pub last_raw_offset: u64,
    pub canonical_hash: String,
    pub binance: VenueAsOfSnapshot,
    pub kraken: VenueAsOfSnapshot,
    pub incidents: Vec<Incident>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentReport {
    pub instrument: String,
    pub replay: ReplayOutcome,
    pub as_of_checks: Vec<AsOfReport>,
    pub incidents: Vec<Incident>,
    pub passive_queue_non_claim: String,
}

pub fn format_signed_fixed(raw_scaled: i64) -> String {
    let sign = if raw_scaled < 0 { "-" } else { "+" };
    let abs = raw_scaled.unsigned_abs();
    let scale = FIXED_SCALE as u64;
    let int_part = abs / scale;
    let frac_part = abs % scale;
    if frac_part == 0 {
        format!("{sign}{int_part}.0")
    } else {
        let frac_str = format!("{frac_part:08}");
        let trimmed = frac_str.trim_end_matches('0');
        format!("{sign}{int_part}.{trimmed}")
    }
}

fn format_invalid_reason(reason: &InvalidReason) -> String {
    match reason {
        InvalidReason::Uninitialized => "uninitialized".to_string(),
        InvalidReason::SequenceGap {
            expected_next,
            got_first,
        } => format!("sequence_gap(expected={expected_next}, got={got_first})"),
        InvalidReason::ChecksumMismatch { expected, actual } => {
            format!("checksum_mismatch(expected={expected}, actual={actual})")
        }
        InvalidReason::IngestionOverflow {
            dropped_count,
            first_ordinal,
            last_ordinal,
        } => {
            format!(
                "ingestion_overflow(dropped={dropped_count}, seq={first_ordinal}..={last_ordinal})"
            )
        }
        InvalidReason::StaleBook {
            age_ms,
            threshold_ms,
        } => format!("stale_book(age={age_ms}ms > {threshold_ms}ms)"),
        InvalidReason::CrossedBook { best_bid, best_ask } => {
            format!("crossed_book(bid={best_bid} >= ask={best_ask})")
        }
    }
}

fn snapshot_binance(
    state: &BinanceBookState,
    eval_receipt_ns: u64,
    staleness_threshold_ms: u64,
) -> VenueAsOfSnapshot {
    let age_ms = state
        .last_receipt_ns
        .map(|ts| eval_receipt_ns.saturating_sub(ts) / 1_000_000);
    let venue_age_ms = state
        .last_venue_time_ns
        .map(|vt| eval_receipt_ns.saturating_sub(vt) / 1_000_000);
    let stale = age_ms.is_some_and(|age| age > staleness_threshold_ms);
    let usable = matches!(state.validity, BookValidity::Valid) && !stale;
    VenueAsOfSnapshot {
        venue: Venue::Binance,
        validity: state.validity.clone(),
        stale,
        age_ms,
        venue_age_ms,
        usable,
        last_ordinal: state.last_ordinal,
        last_receipt_ns: state.last_receipt_ns,
        last_venue_time_ns: state.last_venue_time_ns,
        last_update_id: state.last_update_id,
        last_checksum: None,
        duplicates_ignored: state.duplicates_ignored,
        top: state.book.top_of_book(),
        bid_depth: state.book.bids.len(),
        ask_depth: state.book.asks.len(),
    }
}

fn snapshot_kraken(
    state: &KrakenBookState,
    eval_receipt_ns: u64,
    staleness_threshold_ms: u64,
) -> VenueAsOfSnapshot {
    let age_ms = state
        .last_receipt_ns
        .map(|ts| eval_receipt_ns.saturating_sub(ts) / 1_000_000);
    let venue_age_ms = state
        .last_venue_time_ns
        .map(|vt| eval_receipt_ns.saturating_sub(vt) / 1_000_000);
    let stale = age_ms.is_some_and(|age| age > staleness_threshold_ms);
    let usable = matches!(state.validity, BookValidity::Valid) && !stale;
    VenueAsOfSnapshot {
        venue: Venue::Kraken,
        validity: state.validity.clone(),
        stale,
        age_ms,
        venue_age_ms,
        usable,
        last_ordinal: state.last_ordinal,
        last_receipt_ns: state.last_receipt_ns,
        last_venue_time_ns: state.last_venue_time_ns,
        last_update_id: None,
        last_checksum: state.last_checksum,
        duplicates_ignored: state.duplicates_ignored,
        top: state.book.top_of_book(),
        bid_depth: state.book.bids.len(),
        ask_depth: state.book.asks.len(),
    }
}

fn detect_cross_edge(b: &TopOfBook, k: &TopOfBook) -> Option<String> {
    if let (Some(b_bid), Some(k_ask)) = (b.bid_price, k.ask_price) {
        let diff = b_bid.raw_scaled() - k_ask.raw_scaled();
        if diff > 0 {
            return Some(format!(
                "{} (Binance bid {} > Kraken ask {})",
                format_signed_fixed(diff),
                b_bid,
                k_ask
            ));
        }
    }
    if let (Some(k_bid), Some(b_ask)) = (k.bid_price, b.ask_price) {
        let diff = k_bid.raw_scaled() - b_ask.raw_scaled();
        if diff > 0 {
            return Some(format!(
                "{} (Kraken bid {} > Binance ask {})",
                format_signed_fixed(diff),
                k_bid,
                b_ask
            ));
        }
    }
    None
}

pub fn evaluate_as_of(
    reducer: &DualVenueReducer,
    query_label: impl Into<String>,
    eval_receipt_ns: u64,
    staleness_threshold_ms: u64,
) -> AsOfReport {
    let binance = snapshot_binance(&reducer.binance, eval_receipt_ns, staleness_threshold_ms);
    let kraken = snapshot_kraken(&reducer.kraken, eval_receipt_ns, staleness_threshold_ms);

    let mut reasons = Vec::new();
    for snap in [&binance, &kraken] {
        match &snap.validity {
            BookValidity::Invalid { reason, .. } => {
                reasons.push(format!(
                    "{} invalid: {}",
                    snap.venue,
                    format_invalid_reason(reason)
                ));
            }
            BookValidity::Valid => {
                if snap.stale {
                    let age = snap.age_ms.unwrap_or(0);
                    reasons.push(format!(
                        "{} stale (age {}ms > threshold {}ms)",
                        snap.venue, age, staleness_threshold_ms
                    ));
                }
            }
        }
    }

    let apparent_cross_venue_edge = detect_cross_edge(&binance.top, &kraken.top);
    let (spread_status, usable_cross_venue_edge) = if reasons.is_empty() {
        (SpreadStatus::Usable, apparent_cross_venue_edge.clone())
    } else {
        (
            SpreadStatus::Unusable {
                reason: reasons.join("; "),
            },
            None,
        )
    };

    AsOfReport {
        instrument: reducer.instrument.clone(),
        query: query_label.into(),
        evaluated_at_receipt_ns: eval_receipt_ns,
        staleness_threshold_ms,
        target_ordinal_reached: reducer.last_capture_ordinal,
        binance,
        kraken,
        spread_status,
        apparent_cross_venue_edge,
        usable_cross_venue_edge,
        canonical_hash: reducer.canonical_hash(),
        passive_queue_note: PASSIVE_QUEUE_NON_CLAIM.to_string(),
    }
}

pub fn replay_tape(
    tape_path: impl AsRef<Path>,
    instrument: &str,
    checkpoint_path: Option<&Path>,
    save_checkpoint_path: Option<&Path>,
    stop_at: Option<AsOfTarget>,
    staleness_threshold_ms: u64,
) -> Result<(ReplayOutcome, AsOfReport, DualVenueReducer), RecorderError> {
    let (mut reducer, start_segment, start_offset, ckpt_label) = match checkpoint_path {
        Some(path) => {
            let ckpt = ReplayCheckpoint::load_checked(path)?;
            if let Some(target) = stop_at {
                match target {
                    AsOfTarget::Ordinal(ord) if ord < ckpt.last_capture_ordinal => {
                        return Err(RecorderError::InvalidArgument(format!(
                            "as-of ordinal {ord} precedes checkpoint ordinal {}",
                            ckpt.last_capture_ordinal
                        )));
                    }
                    AsOfTarget::ReceiptNs(ts) if ts < ckpt.last_receipt_ns => {
                        return Err(RecorderError::InvalidArgument(format!(
                            "as-of receipt_ns {ts} precedes checkpoint receipt_ns {}",
                            ckpt.last_receipt_ns
                        )));
                    }
                    _ => {}
                }
            }
            let seg = ckpt.segment_name.clone();
            let offset = ckpt.raw_offset;
            (
                DualVenueReducer::from_checkpoint(ckpt),
                seg,
                offset,
                Some(path.display().to_string()),
            )
        }
        None => (DualVenueReducer::new(instrument), None, 0, None),
    };

    let mut stream =
        UnifiedTapeStream::open_at(&tape_path, start_segment.as_deref(), start_offset)?;
    let mut scratch = AdapterScratch::new();
    let mut records_replayed = 0usize;
    let mut last_segment_name = stream.active_segment_name().or(start_segment);

    stream.for_each_borrowed(|rec, seg_name| {
        if let Some(target) = stop_at {
            match target {
                AsOfTarget::Ordinal(max_ord) if rec.capture_ordinal > max_ord => {
                    return Ok(ControlFlow::Break(()));
                }
                AsOfTarget::ReceiptNs(max_ns) if rec.receipt_ns > max_ns => {
                    return Ok(ControlFlow::Break(()));
                }
                _ => {}
            }
        }
        if rec.instrument != instrument {
            return Ok(ControlFlow::Continue(()));
        }
        if let Some(seg) = seg_name
            && last_segment_name.as_deref() != Some(seg)
        {
            last_segment_name = Some(seg.to_string());
        }
        decode_record_with_scratch(
            rec.venue,
            rec.channel,
            rec.raw_bytes,
            &mut scratch,
            |event: BorrowedVenueEvent<'_>| {
                reducer.apply_borrowed_event(&rec, event);
            },
        )?;
        records_replayed += 1;
        Ok(ControlFlow::Continue(()))
    })?;
    let stats = stream.finish_stats();

    if let Some(save_path) = save_checkpoint_path {
        if stop_at.is_some() {
            return Err(RecorderError::InvalidArgument(
                "cannot combine --save-checkpoint with bounded --as-of replay".into(),
            ));
        }
        let (ckpt_segment, offset) = if records_replayed == 0 {
            (
                stats.last_segment_name.clone().or(last_segment_name),
                stats.durable_end_offset,
            )
        } else {
            (last_segment_name, reducer.last_raw_offset)
        };
        let ckpt = reducer.to_checkpoint_with_segment(ckpt_segment, offset);
        ckpt.save_atomic(save_path)?;
    }

    let (query_label, eval_ns) = match stop_at {
        Some(AsOfTarget::Ordinal(ord)) => (format!("ordinal<={ord}"), reducer.last_receipt_ns),
        Some(AsOfTarget::ReceiptNs(ts)) => (format!("receipt_ns<={ts}"), ts),
        None => ("full_tape".to_string(), reducer.last_receipt_ns),
    };

    let as_of = evaluate_as_of(&reducer, query_label, eval_ns, staleness_threshold_ms);
    let outcome = ReplayOutcome {
        tape_path: tape_path.as_ref().display().to_string(),
        checkpoint_used: ckpt_label,
        records_replayed,
        torn_tail_bytes: stats.torn_tail_bytes,
        tape_sha256_prefix: stats.sha256_prefix,
        last_capture_ordinal: reducer.last_capture_ordinal,
        last_raw_offset: reducer.last_raw_offset,
        canonical_hash: reducer.canonical_hash(),
        binance: as_of.binance.clone(),
        kraken: as_of.kraken.clone(),
        incidents: reducer.incidents.clone(),
    };

    Ok((outcome, as_of, reducer))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexedRawWindow {
    pub index_hit_segment: Option<String>,
    pub index_seek_offset: u64,
    pub index_seek_ordinal: u64,
    pub records_returned: usize,
    pub first_matching_ordinal: Option<u64>,
    pub last_matching_ordinal: Option<u64>,
    pub records: Vec<RawFramePreview>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawFramePreview {
    pub capture_ordinal: u64,
    pub session_id: u64,
    pub receipt_ns: u64,
    pub venue_time_ns: Option<u64>,
    pub venue: Venue,
    pub channel: crate::types::Channel,
    pub instrument: String,
    pub raw_offset: u64,
    pub payload_utf8: String,
}

/// Binary-searches `.idx` sidecars via `locate_sparse_index_entry` in O(log K) and streams
/// matching raw frames starting from the indexed offset without reading earlier tape segments.
pub fn scan_raw_from_index(
    tape_or_dir: impl AsRef<Path>,
    target: AsOfTarget,
    limit: usize,
) -> Result<IndexedRawWindow, RecorderError> {
    let (target_ord, target_ns) = match target {
        AsOfTarget::Ordinal(o) => (Some(o), None),
        AsOfTarget::ReceiptNs(ts) => (None, Some(ts)),
    };

    let hit = locate_sparse_index_entry(&tape_or_dir, target_ord, target_ns)?;
    let (seg, offset, idx_ord) = match hit {
        Some(h) => (h.segment_name, h.entry.raw_offset, h.entry.capture_ordinal),
        None => (None, 0, 1),
    };

    let mut stream = UnifiedTapeStream::open_at(&tape_or_dir, seg.as_deref(), offset)?;
    let mut records = Vec::with_capacity(limit.min(256));
    let mut first_ord = None;
    let mut last_ord = None;

    if limit > 0 {
        stream.for_each_borrowed(|rec, _seg_name| {
            let matches = match target {
                AsOfTarget::Ordinal(o) => rec.capture_ordinal >= o,
                AsOfTarget::ReceiptNs(ts) => rec.receipt_ns >= ts,
            };
            if !matches {
                return Ok(ControlFlow::Continue(()));
            }
            if first_ord.is_none() {
                first_ord = Some(rec.capture_ordinal);
            }
            last_ord = Some(rec.capture_ordinal);
            records.push(RawFramePreview {
                capture_ordinal: rec.capture_ordinal,
                session_id: rec.session_id,
                receipt_ns: rec.receipt_ns,
                venue_time_ns: rec.venue_time_ns,
                venue: rec.venue,
                channel: rec.channel,
                instrument: rec.instrument.to_string(),
                raw_offset: rec.raw_offset,
                payload_utf8: String::from_utf8_lossy(rec.raw_bytes).into_owned(),
            });
            if records.len() >= limit {
                return Ok(ControlFlow::Break(()));
            }
            Ok(ControlFlow::Continue(()))
        })?;
    }

    Ok(IndexedRawWindow {
        index_hit_segment: seg,
        index_seek_offset: offset,
        index_seek_ordinal: idx_ord,
        records_returned: records.len(),
        first_matching_ordinal: first_ord,
        last_matching_ordinal: last_ord,
        records,
    })
}

pub fn build_incident_report(
    replay: ReplayOutcome,
    as_of_checks: Vec<AsOfReport>,
) -> IncidentReport {
    let incidents = replay.incidents.clone();
    let instrument = as_of_checks
        .first()
        .map(|a| a.instrument.clone())
        .unwrap_or_else(|| "BTC-USDT".to_string());
    IncidentReport {
        instrument,
        replay,
        as_of_checks,
        incidents,
        passive_queue_non_claim: PASSIVE_QUEUE_NON_CLAIM.to_string(),
    }
}

pub fn render_incident_markdown(report: &IncidentReport) -> String {
    let mut md = String::new();
    md.push_str(&format!(
        "# Incident & As-Of Audit Report ({})\n\n",
        report.instrument
    ));
    md.push_str(&format!(
        "- Tape: `{}` (SHA-256 prefix `{}`)\n",
        report.replay.tape_path, report.replay.tape_sha256_prefix
    ));
    md.push_str(&format!(
        "- Records replayed: `{}` | Last capture ordinal: `{}` | Torn tail bytes truncated: `{}`\n",
        report.replay.records_replayed,
        report.replay.last_capture_ordinal,
        report.replay.torn_tail_bytes
    ));
    md.push_str(&format!(
        "- Final canonical book hash: `{}`\n\n",
        report.replay.canonical_hash
    ));

    md.push_str("## Detected Venue Validity Incidents\n\n");
    if report.incidents.is_empty() {
        md.push_str("No incidents recorded.\n\n");
    } else {
        md.push_str("| ID | Venue | Reason | Detected Ordinal | Detected Offset | Restored Ordinal | Restored Offset |\n");
        md.push_str("|---:|:---|:---|---:|---:|---:|---:|\n");
        for inc in &report.incidents {
            let restored_ord = inc
                .restored_ordinal
                .map_or_else(|| "open".to_string(), |v| v.to_string());
            let restored_off = inc
                .restored_raw_offset
                .map_or_else(|| "-".to_string(), |v| v.to_string());
            md.push_str(&format!(
                "| {} | {} | `{}` | {} | {} | {} | {} |\n",
                inc.id,
                inc.venue,
                format_invalid_reason(&inc.reason),
                inc.detected_ordinal,
                inc.detected_raw_offset,
                restored_ord,
                restored_off
            ));
        }
        md.push('\n');
    }

    md.push_str("## Cross-Venue As-Of Audits\n\n");
    for check in &report.as_of_checks {
        md.push_str(&format!(
            "### Query `{}` (evaluated at `{} ns`, max age `{} ms`)\n\n",
            check.query, check.evaluated_at_receipt_ns, check.staleness_threshold_ms
        ));
        md.push_str(&format!(
            "- **Binance**: usable=`{}`, stale=`{}`, age_ms=`{:?}`, last_ordinal=`{:?}`, update_id=`{:?}`, top_bid=`{:?}`, top_ask=`{:?}`\n",
            check.binance.usable,
            check.binance.stale,
            check.binance.age_ms,
            check.binance.last_ordinal,
            check.binance.last_update_id,
            check.binance.top.bid_price.map(|p| p.format_canonical()),
            check.binance.top.ask_price.map(|p| p.format_canonical()),
        ));
        md.push_str(&format!(
            "- **Kraken**: usable=`{}`, stale=`{}`, age_ms=`{:?}`, last_ordinal=`{:?}`, checksum=`{:?}`, top_bid=`{:?}`, top_ask=`{:?}`\n",
            check.kraken.usable,
            check.kraken.stale,
            check.kraken.age_ms,
            check.kraken.last_ordinal,
            check.kraken.last_checksum,
            check.kraken.top.bid_price.map(|p| p.format_canonical()),
            check.kraken.top.ask_price.map(|p| p.format_canonical()),
        ));
        md.push_str(&format!(
            "- **Apparent cross-venue edge**: `{}`\n",
            check.apparent_cross_venue_edge.as_deref().unwrap_or("none")
        ));
        md.push_str(&format!(
            "- **Usable cross-venue edge**: `{}`\n",
            check
                .usable_cross_venue_edge
                .as_deref()
                .unwrap_or("none (blocked)")
        ));
        match &check.spread_status {
            SpreadStatus::Usable => md.push_str("- **Spread status**: `usable`\n\n"),
            SpreadStatus::Unusable { reason } => {
                md.push_str(&format!("- **Spread status**: `unusable` (`{reason}`)\n\n"));
            }
        }
    }

    md.push_str(&format!(
        "## Boundary Note\n\n> {}\n",
        report.passive_queue_non_claim
    ));
    md
}

/// Official Kraken WebSocket v2 book checksum worked example yielding CRC32 `3310070434`.
pub fn kraken_official_worked_example_json() -> Vec<u8> {
    br#"{
      "channel": "book",
      "type": "snapshot",
      "data": [{
        "symbol": "BTC/USD",
        "bids": [
          {"price": "45283.5", "qty": "0.10000000"},
          {"price": "45283.4", "qty": "1.54582015"},
          {"price": "45282.1", "qty": "0.10000000"},
          {"price": "45281.0", "qty": "0.10000000"},
          {"price": "45280.3", "qty": "1.54592586"},
          {"price": "45279.0", "qty": "0.07990000"},
          {"price": "45277.6", "qty": "0.03310103"},
          {"price": "45277.5", "qty": "0.30000000"},
          {"price": "45277.3", "qty": "1.54602737"},
          {"price": "45276.6", "qty": "0.15445238"}
        ],
        "asks": [
          {"price": "45285.2", "qty": "0.00100000"},
          {"price": "45286.4", "qty": "1.54571953"},
          {"price": "45286.6", "qty": "1.54571109"},
          {"price": "45289.6", "qty": "1.54560911"},
          {"price": "45290.2", "qty": "0.15890660"},
          {"price": "45291.8", "qty": "1.54553491"},
          {"price": "45294.7", "qty": "0.04454749"},
          {"price": "45296.1", "qty": "0.35380000"},
          {"price": "45297.5", "qty": "0.09945542"},
          {"price": "45299.5", "qty": "0.18772827"}
        ],
        "checksum": 3310070434
      }]
    }"#
    .to_vec()
}
