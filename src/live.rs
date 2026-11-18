use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::adapter::decode_record_events;
use crate::capture::{
    CaptureStats, DEFAULT_FLUSH_BATCH_RECORDS, DEFAULT_FLUSH_INTERVAL_MS, InboundFrame,
    start_bounded_capture_with_options,
};
use crate::error::RecorderError;
use crate::reducer::DualVenueReducer;
use crate::tape::{TapeRecord, now_utc_ns};
use crate::types::{BookValidity, Channel, Venue, parse_rfc3339_ns};

#[derive(Debug, Clone)]
pub struct LivePair {
    pub instrument: String,
    pub binance_symbol: String,
    pub kraken_pair: String,
    pub binance_rest_url: Option<String>,
}

impl LivePair {
    pub fn resolve_rest_url(&self, base_template: &str) -> String {
        if let Some(ref custom) = self.binance_rest_url {
            return custom.clone();
        }
        format!(
            "{}?symbol={}&limit=1000",
            base_template.trim_end_matches('/'),
            self.binance_symbol.to_ascii_uppercase()
        )
    }
}

#[derive(Debug, Clone)]
pub struct LiveCaptureConfig {
    pub tape_or_dir: PathBuf,
    pub manifest_path: PathBuf,
    pub max_segment_bytes: Option<u64>,
    pub pairs: Vec<LivePair>,
    pub binance_ws_url: Option<String>,
    pub binance_rest_base_url: String,
    pub kraken_ws_url: String,
    pub queue_capacity_per_venue: usize,
    pub duration: Duration,
    pub idle_read_timeout: Duration,
    pub include_trades: bool,
}

impl LiveCaptureConfig {
    pub fn public_btc(tape_path: PathBuf, manifest_path: PathBuf, duration_secs: u64) -> Self {
        Self::public_pairs(
            tape_path,
            manifest_path,
            None,
            vec!["BTC-USDT".to_string()],
            duration_secs,
        )
    }

    pub fn public_pairs(
        tape_or_dir: PathBuf,
        manifest_path: PathBuf,
        max_segment_bytes: Option<u64>,
        instruments: Vec<String>,
        duration_secs: u64,
    ) -> Self {
        let pairs = instruments
            .into_iter()
            .map(|inst| {
                let b_sym = inst.replace('-', "").to_ascii_lowercase();
                let k_pair = inst.replace("-USDT", "/USD").replace('-', "/");
                LivePair {
                    instrument: inst,
                    binance_symbol: b_sym,
                    kraken_pair: k_pair,
                    binance_rest_url: None,
                }
            })
            .collect();

        Self {
            tape_or_dir,
            manifest_path,
            max_segment_bytes,
            pairs,
            binance_ws_url: None,
            binance_rest_base_url: "https://api.binance.com/api/v3/depth".into(),
            kraken_ws_url: "wss://ws.kraken.com/v2".into(),
            queue_capacity_per_venue: 4096,
            duration: Duration::from_secs(duration_secs),
            idle_read_timeout: Duration::from_secs(15),
            include_trades: true,
        }
    }

    fn effective_binance_ws_url(&self) -> String {
        if let Some(ref custom) = self.binance_ws_url {
            return custom.clone();
        }
        let mut streams = Vec::with_capacity(self.pairs.len() * 2);
        for p in &self.pairs {
            streams.push(format!(
                "{}@depth@100ms",
                p.binance_symbol.to_ascii_lowercase()
            ));
            if self.include_trades {
                streams.push(format!("{}@trade", p.binance_symbol.to_ascii_lowercase()));
            }
        }
        format!(
            "wss://stream.binance.com:9443/stream?streams={}",
            streams.join("/")
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveCaptureReport {
    pub stats: CaptureStats,
    pub pairs: Vec<String>,
    pub binance_messages: u64,
    pub binance_snapshots: u64,
    pub binance_resnapshots_triggered: u64,
    pub binance_reconnects: u64,
    pub binance_idle_timeouts: u64,
    pub kraken_messages: u64,
    pub kraken_resubscribes_triggered: u64,
    pub kraken_reconnects: u64,
    pub kraken_idle_timeouts: u64,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct VenueFeedStats {
    messages: u64,
    snapshots: u64,
    resyncs: u64,
    reconnects: u64,
    idle_timeouts: u64,
    last_error: Option<String>,
}

/// Concurrent self-healing multi-pair collector with idle WS read timeouts, REST snapshot
/// retries, inline book validity watchdogs (auto re-snapshot / resubscribe on gap/CRC failure),
/// venue timestamp extraction, and periodic group-commit flushes.
pub async fn run_live_capture(
    config: LiveCaptureConfig,
) -> Result<LiveCaptureReport, RecorderError> {
    if config.pairs.is_empty() {
        return Err(RecorderError::InvalidArgument(
            "LiveCaptureConfig requires at least one pair".into(),
        ));
    }

    let (ingress, handle) = start_bounded_capture_with_options(
        &config.tape_or_dir,
        &config.manifest_path,
        config.queue_capacity_per_venue,
        None,
        None,
        config.max_segment_bytes,
        DEFAULT_FLUSH_BATCH_RECORDS,
        Duration::from_millis(DEFAULT_FLUSH_INTERVAL_MS),
    )?;

    let (stop_tx, stop_rx) = watch::channel(false);

    let b_ingress = ingress.clone();
    let b_cfg = config.clone();
    let b_stop = stop_rx.clone();
    let binance_task =
        tokio::spawn(async move { run_binance_worker(b_cfg, b_ingress, b_stop).await });

    let k_ingress = ingress.clone();
    let k_cfg = config.clone();
    let k_stop = stop_rx;
    let kraken_task =
        tokio::spawn(async move { run_kraken_worker(k_cfg, k_ingress, k_stop).await });

    tokio::select! {
        _ = tokio::time::sleep(config.duration) => {}
        _ = tokio::signal::ctrl_c() => {}
    }

    let _ = stop_tx.send(true);
    let b_stats = binance_task.await.unwrap_or_default();
    let k_stats = kraken_task.await.unwrap_or_default();

    let stats = handle.finish(ingress).await?;
    let last_error = b_stats.last_error.or(k_stats.last_error);

    Ok(LiveCaptureReport {
        stats,
        pairs: config.pairs.iter().map(|p| p.instrument.clone()).collect(),
        binance_messages: b_stats.messages,
        binance_snapshots: b_stats.snapshots,
        binance_resnapshots_triggered: b_stats.resyncs,
        binance_reconnects: b_stats.reconnects,
        binance_idle_timeouts: b_stats.idle_timeouts,
        kraken_messages: k_stats.messages,
        kraken_resubscribes_triggered: k_stats.resyncs,
        kraken_reconnects: k_stats.reconnects,
        kraken_idle_timeouts: k_stats.idle_timeouts,
        last_error,
    })
}

async fn run_binance_worker(
    cfg: LiveCaptureConfig,
    ingress: crate::capture::CaptureIngress,
    mut stop_rx: watch::Receiver<bool>,
) -> VenueFeedStats {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let mut stats = VenueFeedStats::default();
    let mut backoff_ms = 250u64;
    let ws_url = cfg.effective_binance_ws_url();

    // Lookup maps & inline watchdogs keyed by instrument and upper/lower Binance symbol
    let mut sym_to_pair: HashMap<String, usize> = HashMap::new();
    let mut watchdogs: Vec<DualVenueReducer> = Vec::with_capacity(cfg.pairs.len());
    let mut last_resnap: Vec<Instant> = Vec::with_capacity(cfg.pairs.len());
    for (idx, p) in cfg.pairs.iter().enumerate() {
        sym_to_pair.insert(p.binance_symbol.to_ascii_lowercase(), idx);
        watchdogs.push(DualVenueReducer::new(&p.instrument));
        last_resnap.push(Instant::now() - Duration::from_secs(10));
    }
    let mut synthetic_ord = 1u64;

    loop {
        if *stop_rx.borrow() {
            break;
        }
        match connect_async(&ws_url).await {
            Ok((mut ws, _)) => {
                backoff_ms = 250;

                // Spawn async REST snapshot fetcher with retries and on-demand resync requests
                let (snap_req_tx, mut snap_req_rx) = mpsc::channel::<usize>(32);
                let (snap_done_tx, mut snap_done_rx) =
                    mpsc::channel::<(usize, Result<Vec<u8>, String>)>(32);

                // Enqueue initial snapshot for every configured pair cleanly
                for idx in 0..cfg.pairs.len() {
                    let _ = snap_req_tx.try_send(idx);
                }

                let pairs_clone = cfg.pairs.clone();
                let rest_base = cfg.binance_rest_base_url.clone();
                let http_c = http.clone();
                let mut fetcher_stop = stop_rx.clone();
                let fetcher_task = tokio::spawn(async move {
                    // Slight delay so WS diff stream begins delivering updates prior to REST snapshot
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    while let Some(pair_idx) = tokio::select! {
                        _ = fetcher_stop.changed() => None,
                        idx = snap_req_rx.recv() => idx,
                    } {
                        let url = pairs_clone[pair_idx].resolve_rest_url(&rest_base);
                        let mut attempt = 0u32;
                        let mut res: Result<Vec<u8>, String> =
                            Err("unattempted snapshot".to_string());
                        while attempt < 4 {
                            match http_c.get(&url).send().await {
                                Ok(resp) if resp.status().is_success() => {
                                    match resp.bytes().await {
                                        Ok(b) => {
                                            res = Ok(b.to_vec());
                                            break;
                                        }
                                        Err(e) => res = Err(format!("snapshot read: {e}")),
                                    }
                                }
                                Ok(resp) => {
                                    res = Err(format!("Binance REST HTTP {}", resp.status()));
                                }
                                Err(e) => {
                                    res = Err(format!("Binance REST err: {e}"));
                                }
                            }
                            attempt += 1;
                            tokio::time::sleep(Duration::from_millis(150 * u64::from(attempt)))
                                .await;
                        }
                        if snap_done_tx.send((pair_idx, res)).await.is_err() {
                            break;
                        }
                    }
                });

                loop {
                    tokio::select! {
                        _ = stop_rx.changed() => {
                            let _ = ws.close(None).await;
                            fetcher_task.abort();
                            return stats;
                        }
                        Some((pair_idx, res)) = snap_done_rx.recv() => {
                            match res {
                                Ok(snap_bytes) => {
                                    let inst = &cfg.pairs[pair_idx].instrument;
                                    let receipt_ns = now_utc_ns();
                                    let frame = InboundFrame::with_receipt_ns(
                                        Venue::Binance,
                                        Channel::BinanceSnapshot,
                                        inst,
                                        receipt_ns,
                                        None,
                                        snap_bytes.clone(),
                                    );
                                    let _ = ingress.try_submit(frame);
                                    stats.snapshots += 1;

                                    if let Ok(evts) = decode_record_events(Venue::Binance, Channel::BinanceSnapshot, &snap_bytes) {
                                        let rec = mk_inline_rec(synthetic_ord, receipt_ns, None, Venue::Binance, Channel::BinanceSnapshot, inst);
                                        synthetic_ord += 1;
                                        for e in evts {
                                            watchdogs[pair_idx].apply_event(&rec, e);
                                        }
                                    }
                                }
                                Err(e) => {
                                    stats.last_error = Some(e);
                                }
                            }
                        }
                        timed = tokio::time::timeout(cfg.idle_read_timeout, ws.next()) => {
                            match timed {
                                Err(_) => {
                                    stats.idle_timeouts += 1;
                                    stats.reconnects += 1;
                                    stats.last_error = Some("Binance WS idle read timeout".into());
                                    break;
                                }
                                Ok(Some(Ok(Message::Text(txt)))) => {
                                    process_binance_frame(
                                        txt.as_bytes(),
                                        &cfg,
                                        &sym_to_pair,
                                        &mut watchdogs,
                                        &mut last_resnap,
                                        &snap_req_tx,
                                        &ingress,
                                        &mut synthetic_ord,
                                        &mut stats,
                                    );
                                }
                                Ok(Some(Ok(Message::Binary(bin)))) => {
                                    process_binance_frame(
                                        &bin,
                                        &cfg,
                                        &sym_to_pair,
                                        &mut watchdogs,
                                        &mut last_resnap,
                                        &snap_req_tx,
                                        &ingress,
                                        &mut synthetic_ord,
                                        &mut stats,
                                    );
                                }
                                Ok(Some(Ok(Message::Ping(p)))) => {
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Ok(Some(Ok(Message::Close(_)))) | Ok(None) => {
                                    stats.reconnects += 1;
                                    break;
                                }
                                Ok(Some(Err(e))) => {
                                    stats.last_error = Some(format!("Binance WS read: {e}"));
                                    stats.reconnects += 1;
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }
                fetcher_task.abort();
            }
            Err(e) => {
                stats.last_error = Some(format!("Binance WS connect: {e}"));
                stats.reconnects += 1;
            }
        }

        tokio::select! {
            _ = stop_rx.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {
                backoff_ms = (backoff_ms * 2).min(15_000);
            }
        }
    }

    stats
}

#[allow(clippy::too_many_arguments)]
fn process_binance_frame(
    bytes: &[u8],
    cfg: &LiveCaptureConfig,
    sym_to_pair: &HashMap<String, usize>,
    watchdogs: &mut [DualVenueReducer],
    last_resnap: &mut [Instant],
    snap_req_tx: &mpsc::Sender<usize>,
    ingress: &crate::capture::CaptureIngress,
    synthetic_ord: &mut u64,
    stats: &mut VenueFeedStats,
) {
    #[derive(Deserialize)]
    struct Peek<'a> {
        #[serde(rename = "e")]
        event_type: Option<&'a str>,
        #[serde(rename = "s")]
        symbol: Option<&'a str>,
        #[serde(rename = "E")]
        event_ms: Option<u64>,
        #[serde(rename = "T")]
        trade_ms: Option<u64>,
        #[serde(borrow)]
        data: Option<&'a serde_json::value::RawValue>,
    }

    let Ok(outer) = serde_json::from_slice::<Peek<'_>>(bytes) else {
        return;
    };
    let (payload_bytes, parsed_inner) = if let Some(inner_raw) = outer.data {
        let b = inner_raw.get().as_bytes();
        let Ok(p) = serde_json::from_slice::<Peek<'_>>(b) else {
            return;
        };
        (b, p)
    } else {
        (bytes, outer)
    };

    let channel = match parsed_inner.event_type {
        Some("depthUpdate") => Channel::BinanceDiff,
        Some("trade") => Channel::BinanceTrade,
        _ => return,
    };

    let pair_idx = parsed_inner
        .symbol
        .and_then(|s| sym_to_pair.get(&s.to_ascii_lowercase()).copied())
        .unwrap_or(0);
    let inst = &cfg.pairs[pair_idx].instrument;
    let venue_time_ns = parsed_inner
        .trade_ms
        .or(parsed_inner.event_ms)
        .map(|ms| ms.saturating_mul(1_000_000));

    let receipt_ns = now_utc_ns();
    let frame = InboundFrame::with_receipt_ns(
        Venue::Binance,
        channel,
        inst,
        receipt_ns,
        venue_time_ns,
        payload_bytes.to_vec(),
    );
    let _ = ingress.try_submit(frame);
    stats.messages += 1;

    if channel == Channel::BinanceDiff
        && let Ok(events) =
            decode_record_events(Venue::Binance, Channel::BinanceDiff, payload_bytes)
    {
        let was_valid = matches!(watchdogs[pair_idx].binance.validity, BookValidity::Valid);
        let rec = mk_inline_rec(
            *synthetic_ord,
            receipt_ns,
            venue_time_ns,
            Venue::Binance,
            Channel::BinanceDiff,
            inst,
        );
        *synthetic_ord += 1;
        for e in events {
            watchdogs[pair_idx].apply_event(&rec, e);
        }
        let now_invalid = matches!(
            watchdogs[pair_idx].binance.validity,
            BookValidity::Invalid { .. }
        );
        if was_valid && now_invalid && last_resnap[pair_idx].elapsed() >= Duration::from_millis(400)
        {
            last_resnap[pair_idx] = Instant::now();
            if snap_req_tx.try_send(pair_idx).is_ok() {
                stats.resyncs += 1;
            }
        }
    }
}

async fn run_kraken_worker(
    cfg: LiveCaptureConfig,
    ingress: crate::capture::CaptureIngress,
    mut stop_rx: watch::Receiver<bool>,
) -> VenueFeedStats {
    let mut stats = VenueFeedStats::default();
    let mut backoff_ms = 250u64;

    let mut pair_to_idx: HashMap<String, usize> = HashMap::new();
    let mut watchdogs: Vec<DualVenueReducer> = Vec::with_capacity(cfg.pairs.len());
    let mut last_resub: Vec<Instant> = Vec::with_capacity(cfg.pairs.len());
    for (idx, p) in cfg.pairs.iter().enumerate() {
        pair_to_idx.insert(p.kraken_pair.to_ascii_uppercase(), idx);
        watchdogs.push(DualVenueReducer::new(&p.instrument));
        last_resub.push(Instant::now() - Duration::from_secs(10));
    }
    let kraken_symbols: Vec<&str> = cfg.pairs.iter().map(|p| p.kraken_pair.as_str()).collect();
    let mut synthetic_ord = 1u64;

    loop {
        if *stop_rx.borrow() {
            break;
        }
        match connect_async(&cfg.kraken_ws_url).await {
            Ok((mut ws, _)) => {
                backoff_ms = 250;
                let sub_book = serde_json::json!({
                    "method": "subscribe",
                    "params": {
                        "channel": "book",
                        "symbol": kraken_symbols,
                        "depth": 25
                    }
                });
                let _ = ws.send(Message::Text(sub_book.to_string().into())).await;

                if cfg.include_trades {
                    let sub_trade = serde_json::json!({
                        "method": "subscribe",
                        "params": {
                            "channel": "trade",
                            "symbol": kraken_symbols
                        }
                    });
                    let _ = ws.send(Message::Text(sub_trade.to_string().into())).await;
                }

                loop {
                    tokio::select! {
                        _ = stop_rx.changed() => {
                            let _ = ws.close(None).await;
                            return stats;
                        }
                        timed = tokio::time::timeout(cfg.idle_read_timeout, ws.next()) => {
                            match timed {
                                Err(_) => {
                                    stats.idle_timeouts += 1;
                                    stats.reconnects += 1;
                                    stats.last_error = Some("Kraken WS idle read timeout".into());
                                    break;
                                }
                                Ok(Some(Ok(Message::Text(txt)))) => {
                                    if let Some(resub_idx) = process_kraken_frame(
                                        txt.as_bytes(),
                                        &cfg,
                                        &pair_to_idx,
                                        &mut watchdogs,
                                        &mut last_resub,
                                        &ingress,
                                        &mut synthetic_ord,
                                        &mut stats,
                                    ) {
                                        let sym = &cfg.pairs[resub_idx].kraken_pair;
                                        let unsub = serde_json::json!({
                                            "method": "unsubscribe",
                                            "params": { "channel": "book", "symbol": [sym] }
                                        });
                                        let resub = serde_json::json!({
                                            "method": "subscribe",
                                            "params": { "channel": "book", "symbol": [sym], "depth": 25 }
                                        });
                                        let _ = ws.send(Message::Text(unsub.to_string().into())).await;
                                        let _ = ws.send(Message::Text(resub.to_string().into())).await;
                                        stats.resyncs += 1;
                                    }
                                }
                                Ok(Some(Ok(Message::Binary(bin)))) => {
                                    let _ = process_kraken_frame(
                                        &bin,
                                        &cfg,
                                        &pair_to_idx,
                                        &mut watchdogs,
                                        &mut last_resub,
                                        &ingress,
                                        &mut synthetic_ord,
                                        &mut stats,
                                    );
                                }
                                Ok(Some(Ok(Message::Ping(p)))) => {
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Ok(Some(Ok(Message::Close(_)))) | Ok(None) => {
                                    stats.reconnects += 1;
                                    break;
                                }
                                Ok(Some(Err(e))) => {
                                    stats.last_error = Some(format!("Kraken WS read: {e}"));
                                    stats.reconnects += 1;
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            Err(e) => {
                stats.last_error = Some(format!("Kraken WS connect: {e}"));
                stats.reconnects += 1;
            }
        }

        tokio::select! {
            _ = stop_rx.changed() => break,
            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {
                backoff_ms = (backoff_ms * 2).min(15_000);
            }
        }
    }

    stats
}

#[allow(clippy::too_many_arguments)]
fn process_kraken_frame(
    bytes: &[u8],
    cfg: &LiveCaptureConfig,
    pair_to_idx: &HashMap<String, usize>,
    watchdogs: &mut [DualVenueReducer],
    last_resub: &mut [Instant],
    ingress: &crate::capture::CaptureIngress,
    synthetic_ord: &mut u64,
    stats: &mut VenueFeedStats,
) -> Option<usize> {
    #[derive(Deserialize)]
    struct PeekItem<'a> {
        symbol: Option<&'a str>,
        timestamp: Option<&'a str>,
        timestamp_ms: Option<u64>,
    }
    #[derive(Deserialize)]
    struct Peek<'a> {
        channel: Option<&'a str>,
        #[serde(rename = "type")]
        msg_type: Option<&'a str>,
        #[serde(borrow)]
        data: Option<Vec<PeekItem<'a>>>,
    }

    let Ok(peek) = serde_json::from_slice::<Peek<'_>>(bytes) else {
        return None;
    };
    if !matches!(peek.msg_type, Some("snapshot") | Some("update")) {
        return None;
    }
    let channel = match peek.channel {
        Some("book") => Channel::KrakenBook,
        Some("trade") => Channel::KrakenTrade,
        _ => return None,
    };

    let first_item = peek.data.as_ref().and_then(|d| d.first());
    let pair_idx = first_item
        .and_then(|it| it.symbol)
        .and_then(|s| pair_to_idx.get(&s.to_ascii_uppercase()).copied())
        .unwrap_or(0);
    let inst = &cfg.pairs[pair_idx].instrument;
    let venue_time_ns = first_item.and_then(|it| {
        it.timestamp_ms
            .map(|ms| ms.saturating_mul(1_000_000))
            .or_else(|| it.timestamp.and_then(parse_rfc3339_ns))
    });

    let receipt_ns = now_utc_ns();
    let frame = InboundFrame::with_receipt_ns(
        Venue::Kraken,
        channel,
        inst,
        receipt_ns,
        venue_time_ns,
        bytes.to_vec(),
    );
    let _ = ingress.try_submit(frame);
    stats.messages += 1;

    if channel == Channel::KrakenBook
        && let Ok(events) = decode_record_events(Venue::Kraken, Channel::KrakenBook, bytes)
    {
        let was_valid = matches!(watchdogs[pair_idx].kraken.validity, BookValidity::Valid);
        let rec = mk_inline_rec(
            *synthetic_ord,
            receipt_ns,
            venue_time_ns,
            Venue::Kraken,
            Channel::KrakenBook,
            inst,
        );
        *synthetic_ord += 1;
        for e in events {
            watchdogs[pair_idx].apply_event(&rec, e);
        }
        let now_invalid = matches!(
            watchdogs[pair_idx].kraken.validity,
            BookValidity::Invalid { .. }
        );
        if was_valid && now_invalid && last_resub[pair_idx].elapsed() >= Duration::from_millis(400)
        {
            last_resub[pair_idx] = Instant::now();
            return Some(pair_idx);
        }
    }

    None
}

fn mk_inline_rec(
    ordinal: u64,
    receipt_ns: u64,
    venue_time_ns: Option<u64>,
    venue: Venue,
    channel: Channel,
    instrument: &str,
) -> TapeRecord {
    TapeRecord {
        raw_offset: 0,
        next_offset: 0,
        session_id: 1,
        capture_ordinal: ordinal,
        receipt_ns,
        venue_time_ns,
        venue,
        channel,
        instrument: instrument.to_string(),
        raw_bytes: Vec::new(),
    }
}
