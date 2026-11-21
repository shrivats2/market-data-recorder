use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::adapter::{AdapterScratch, decode_record_with_scratch};
use crate::capture::{
    CaptureStats, DEFAULT_FLUSH_BATCH_RECORDS, DEFAULT_FLUSH_INTERVAL_MS, InboundFrame,
    start_bounded_capture_with_options,
};
use crate::error::RecorderError;
use crate::reducer::DualVenueReducer;
use crate::tape::{BorrowedTapeRecord, now_utc_ns};
use crate::types::{BookValidity, Channel, InvalidReason, Venue, parse_rfc3339_ns};

#[derive(Debug, Clone)]
pub struct LivePair {
    pub instrument: String,
    pub binance_symbol: String,
    pub kraken_pair: String,
    pub binance_rest_url: Option<String>,
}

impl LivePair {
    pub fn parse_spec(spec: &str) -> Result<Self, RecorderError> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err(RecorderError::InvalidArgument(
                "empty live pair specification".into(),
            ));
        }
        // Optional explicit mapping syntax: "BTC-USDT=btcusdt:BTC/USDT"
        if let Some((inst, rhs)) = trimmed.split_once('=') {
            let (b_sym, k_pair) = rhs.split_once(':').ok_or_else(|| {
                RecorderError::InvalidArgument(format!(
                    "expected INST=binance_sym:kraken_pair in '{spec}'"
                ))
            })?;
            let inst_t = inst.trim();
            let b_t = b_sym.trim();
            let k_t = k_pair.trim();
            if inst_t.is_empty() || b_t.is_empty() || k_t.is_empty() {
                return Err(RecorderError::InvalidArgument(format!(
                    "empty component in pair override '{spec}'"
                )));
            }
            return Ok(Self {
                instrument: inst_t.to_string(),
                binance_symbol: b_t.to_ascii_lowercase(),
                kraken_pair: k_t.to_string(),
                binance_rest_url: None,
            });
        }
        // Preserve exact quote currency ("BTC-USDT" -> "btcusdt" + "BTC/USDT"; never conflate USDT with fiat USD)
        let inst = trimmed.to_string();
        let b_sym = inst.replace('-', "").to_ascii_lowercase();
        let k_pair = inst.replace('-', "/");
        Ok(Self {
            instrument: inst,
            binance_symbol: b_sym,
            kraken_pair: k_pair,
            binance_rest_url: None,
        })
    }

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
    pub kraken_book_depth: u32,
    pub queue_capacity_per_venue: usize,
    pub duration: Duration,
    pub idle_read_timeout: Duration,
    pub resync_cooldown: Duration,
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
        .expect("static BTC-USDT spec is valid")
    }

    pub fn public_pairs(
        tape_or_dir: PathBuf,
        manifest_path: PathBuf,
        max_segment_bytes: Option<u64>,
        specs: Vec<String>,
        duration_secs: u64,
    ) -> Result<Self, RecorderError> {
        let mut pairs = Vec::with_capacity(specs.len());
        for s in specs {
            pairs.push(LivePair::parse_spec(&s)?);
        }
        if pairs.is_empty() {
            return Err(RecorderError::InvalidArgument(
                "LiveCaptureConfig requires at least one valid pair".into(),
            ));
        }

        Ok(Self {
            tape_or_dir,
            manifest_path,
            max_segment_bytes,
            pairs,
            binance_ws_url: None,
            binance_rest_base_url: "https://api.binance.com/api/v3/depth".into(),
            kraken_ws_url: "wss://ws.kraken.com/v2".into(),
            kraken_book_depth: 100,
            queue_capacity_per_venue: 4096,
            duration: Duration::from_secs(duration_secs),
            idle_read_timeout: Duration::from_secs(15),
            resync_cooldown: Duration::from_millis(500),
            include_trades: true,
        })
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
    pub binance_unknown_symbol_frames: u64,
    pub kraken_messages: u64,
    pub kraken_resubscribes_triggered: u64,
    pub kraken_reconnects: u64,
    pub kraken_idle_timeouts: u64,
    pub kraken_unknown_symbol_frames: u64,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct VenueFeedStats {
    messages: u64,
    snapshots: u64,
    resyncs: u64,
    reconnects: u64,
    idle_timeouts: u64,
    unknown_symbol_frames: u64,
    last_error: Option<String>,
}

/// Concurrent self-healing multi-pair collector with strict symbol matching (zero `unwrap_or(0)`
/// cross-pair poisoning), multi-item Kraken batch routing, non-blocking disk writer offloading,
/// idle WS read timeouts, REST snapshot retries, inline book watchdogs, and `venue_time_ns` capture.
pub async fn run_live_capture(
    config: LiveCaptureConfig,
) -> Result<LiveCaptureReport, RecorderError> {
    if config.pairs.is_empty() {
        return Err(RecorderError::InvalidArgument(
            "LiveCaptureConfig requires at least one valid pair".into(),
        ));
    }
    if ![10u32, 25, 100, 500, 1000].contains(&config.kraken_book_depth) {
        return Err(RecorderError::InvalidArgument(format!(
            "kraken_book_depth '{}' must be one of [10, 25, 100, 500, 1000]",
            config.kraken_book_depth
        )));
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
        pairs: config
            .pairs
            .iter()
            .map(|p| {
                format!(
                    "{}[binance:{},kraken:{}]",
                    p.instrument, p.binance_symbol, p.kraken_pair
                )
            })
            .collect(),
        binance_messages: b_stats.messages,
        binance_snapshots: b_stats.snapshots,
        binance_resnapshots_triggered: b_stats.resyncs,
        binance_reconnects: b_stats.reconnects,
        binance_idle_timeouts: b_stats.idle_timeouts,
        binance_unknown_symbol_frames: b_stats.unknown_symbol_frames,
        kraken_messages: k_stats.messages,
        kraken_resubscribes_triggered: k_stats.resyncs,
        kraken_reconnects: k_stats.reconnects,
        kraken_idle_timeouts: k_stats.idle_timeouts,
        kraken_unknown_symbol_frames: k_stats.unknown_symbol_frames,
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

    let mut sym_to_pair: HashMap<String, usize> = HashMap::new();
    let mut watchdogs: Vec<DualVenueReducer> = Vec::with_capacity(cfg.pairs.len());
    let mut last_resnap: Vec<Instant> = Vec::with_capacity(cfg.pairs.len());
    let mut snap_in_flight: Vec<bool> = Vec::with_capacity(cfg.pairs.len());
    let mut connect_time: Instant;

    for (idx, p) in cfg.pairs.iter().enumerate() {
        sym_to_pair.insert(p.binance_symbol.to_ascii_lowercase(), idx);
        watchdogs.push(DualVenueReducer::new(&p.instrument));
        last_resnap.push(Instant::now() - Duration::from_secs(10));
        snap_in_flight.push(false);
    }
    let mut synthetic_ord = 1u64;
    let mut scratch = AdapterScratch::new();

    loop {
        if *stop_rx.borrow() {
            break;
        }
        match connect_async(&ws_url).await {
            Ok((mut ws, _)) => {
                backoff_ms = 250;
                connect_time = Instant::now();

                let (snap_req_tx, mut snap_req_rx) = mpsc::channel::<usize>(32);
                let (snap_done_tx, mut snap_done_rx) =
                    mpsc::channel::<(usize, Result<Vec<u8>, String>)>(32);

                for (idx, in_flight) in snap_in_flight.iter_mut().enumerate() {
                    *in_flight = true;
                    let _ = snap_req_tx.try_send(idx);
                }

                let pairs_clone = cfg.pairs.clone();
                let rest_base = cfg.binance_rest_base_url.clone();
                let http_c = http.clone();
                let mut fetcher_stop = stop_rx.clone();
                let fetcher_task = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    while let Some(pair_idx) = tokio::select! {
                        _ = fetcher_stop.changed() => None,
                        idx = snap_req_rx.recv() => idx,
                    } {
                        let url = pairs_clone[pair_idx].resolve_rest_url(&rest_base);
                        let mut attempt = 0u32;
                        let mut res: Result<Vec<u8>, String> =
                            Err("unattempted snapshot".to_string());
                        while attempt < 3 {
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
                            if attempt < 3 {
                                tokio::time::sleep(Duration::from_millis(120 * u64::from(attempt)))
                                    .await;
                            }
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
                            snap_in_flight[pair_idx] = false;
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

                                    let rec = mk_inline_rec(synthetic_ord, receipt_ns, None, Venue::Binance, Channel::BinanceSnapshot, inst);
                                    synthetic_ord += 1;
                                    let _ = decode_record_with_scratch(
                                        Venue::Binance,
                                        Channel::BinanceSnapshot,
                                        &snap_bytes,
                                        &mut scratch,
                                        |e| watchdogs[pair_idx].apply_borrowed_event(&rec, e),
                                    );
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
                                        &mut snap_in_flight,
                                        connect_time,
                                        &snap_req_tx,
                                        &ingress,
                                        &mut synthetic_ord,
                                        &mut scratch,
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
                                        &mut snap_in_flight,
                                        connect_time,
                                        &snap_req_tx,
                                        &ingress,
                                        &mut synthetic_ord,
                                        &mut scratch,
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
    snap_in_flight: &mut [bool],
    connect_time: Instant,
    snap_req_tx: &mpsc::Sender<usize>,
    ingress: &crate::capture::CaptureIngress,
    synthetic_ord: &mut u64,
    scratch: &mut AdapterScratch,
    stats: &mut VenueFeedStats,
) {
    // Single-pass deserialize for either combined stream wrapper (`{"stream":...,"data":{...}}`)
    // or raw direct stream (`{"e":"depthUpdate",...}`) without double-parsing outer+inner JSON.
    #[derive(Deserialize)]
    struct Inner<'a> {
        #[serde(rename = "e")]
        event_type: Option<&'a str>,
        #[serde(rename = "s")]
        symbol: Option<&'a str>,
        #[serde(rename = "E")]
        event_ms: Option<u64>,
        #[serde(rename = "T")]
        trade_ms: Option<u64>,
    }

    #[derive(Deserialize)]
    struct CombinedOrDirect<'a> {
        #[serde(rename = "e")]
        event_type: Option<&'a str>,
        #[serde(rename = "s")]
        symbol: Option<&'a str>,
        #[serde(rename = "E")]
        event_ms: Option<u64>,
        #[serde(rename = "T")]
        trade_ms: Option<u64>,
        #[serde(borrow)]
        data: Option<&'a RawValue>,
    }

    let Ok(outer) = serde_json::from_slice::<CombinedOrDirect<'_>>(bytes) else {
        return;
    };

    let (payload_bytes, event_type, symbol, event_ms, trade_ms) =
        if let Some(inner_raw) = outer.data {
            let b = inner_raw.get().as_bytes();
            let Ok(p) = serde_json::from_slice::<Inner<'_>>(b) else {
                return;
            };
            (b, p.event_type, p.symbol, p.event_ms, p.trade_ms)
        } else {
            (
                bytes,
                outer.event_type,
                outer.symbol,
                outer.event_ms,
                outer.trade_ms,
            )
        };

    let channel = match event_type {
        Some("depthUpdate") => Channel::BinanceDiff,
        Some("trade") => Channel::BinanceTrade,
        _ => return,
    };

    let pair_idx = match symbol {
        Some(sym) => match sym_to_pair.get(&sym.to_ascii_lowercase()).copied() {
            Some(idx) => idx,
            None => {
                stats.unknown_symbol_frames += 1;
                stats.last_error = Some(format!("unmapped Binance symbol '{sym}'"));
                return;
            }
        },
        None => {
            if cfg.pairs.len() == 1 {
                0
            } else {
                stats.unknown_symbol_frames += 1;
                stats.last_error = Some("missing Binance symbol on multi-pair stream".into());
                return;
            }
        }
    };
    let inst = &cfg.pairs[pair_idx].instrument;
    let venue_time_ns = trade_ms.or(event_ms).map(|ms| ms.saturating_mul(1_000_000));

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

    if channel == Channel::BinanceDiff {
        let rec = mk_inline_rec(
            *synthetic_ord,
            receipt_ns,
            venue_time_ns,
            Venue::Binance,
            Channel::BinanceDiff,
            inst,
        );
        *synthetic_ord += 1;
        if decode_record_with_scratch(
            Venue::Binance,
            Channel::BinanceDiff,
            payload_bytes,
            scratch,
            |e| watchdogs[pair_idx].apply_borrowed_event(&rec, e),
        )
        .is_err()
        {
            return;
        }

        // Recover BOTH transitions into SequenceGap/CrossedBook AND cases where initial
        // sync failed / missed bridge (`was_valid == false` -> still invalid past grace window).
        let needs_heal = match &watchdogs[pair_idx].binance.validity {
            BookValidity::Valid => false,
            BookValidity::Invalid {
                reason: InvalidReason::Uninitialized,
                ..
            } => connect_time.elapsed() >= cfg.resync_cooldown,
            BookValidity::Invalid { .. } => true,
        };
        if needs_heal
            && !snap_in_flight[pair_idx]
            && last_resnap[pair_idx].elapsed() >= cfg.resync_cooldown
        {
            last_resnap[pair_idx] = Instant::now();
            snap_in_flight[pair_idx] = true;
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
    let mut scratch = AdapterScratch::new();
    let mut resub_buf: Vec<usize> = Vec::with_capacity(cfg.pairs.len());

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
                        "depth": cfg.kraken_book_depth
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
                            let frame_bytes: &[u8] = match timed {
                                Err(_) => {
                                    stats.idle_timeouts += 1;
                                    stats.reconnects += 1;
                                    stats.last_error = Some("Kraken WS idle read timeout".into());
                                    break;
                                }
                                Ok(Some(Ok(Message::Text(ref txt)))) => txt.as_bytes(),
                                Ok(Some(Ok(Message::Binary(ref bin)))) => bin,
                                Ok(Some(Ok(Message::Ping(p)))) => {
                                    let _ = ws.send(Message::Pong(p)).await;
                                    continue;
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
                                _ => continue,
                            };

                            resub_buf.clear();
                            process_kraken_frame(
                                frame_bytes,
                                &cfg,
                                &pair_to_idx,
                                &mut watchdogs,
                                &mut last_resub,
                                &ingress,
                                &mut synthetic_ord,
                                &mut scratch,
                                &mut stats,
                                &mut resub_buf,
                            );
                            for &resub_idx in &resub_buf {
                                let sym = &cfg.pairs[resub_idx].kraken_pair;
                                let unsub = serde_json::json!({
                                    "method": "unsubscribe",
                                    "params": { "channel": "book", "symbol": [sym] }
                                });
                                let resub = serde_json::json!({
                                    "method": "subscribe",
                                    "params": { "channel": "book", "symbol": [sym], "depth": cfg.kraken_book_depth }
                                });
                                let _ = ws.send(Message::Text(unsub.to_string().into())).await;
                                let _ = ws.send(Message::Text(resub.to_string().into())).await;
                                stats.resyncs += 1;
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
    scratch: &mut AdapterScratch,
    stats: &mut VenueFeedStats,
    resub_out: &mut Vec<usize>,
) {
    #[derive(Deserialize)]
    struct PeekMeta<'a> {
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
        data: Option<Vec<&'a RawValue>>,
    }

    let Ok(peek) = serde_json::from_slice::<Peek<'_>>(bytes) else {
        return;
    };
    let Some(msg_type) = peek.msg_type else {
        return;
    };
    if msg_type != "snapshot" && msg_type != "update" {
        return;
    }
    let Some(channel_name) = peek.channel else {
        return;
    };
    let channel = match channel_name {
        "book" => Channel::KrakenBook,
        "trade" => Channel::KrakenTrade,
        _ => return,
    };
    let Some(raw_items) = peek.data else {
        return;
    };
    if raw_items.is_empty() {
        return;
    }

    let resolve_item = |meta: &PeekMeta<'_>, st: &mut VenueFeedStats| -> Option<usize> {
        match meta.symbol {
            Some(sym) => match pair_to_idx.get(&sym.to_ascii_uppercase()).copied() {
                Some(idx) => Some(idx),
                None => {
                    st.unknown_symbol_frames += 1;
                    st.last_error = Some(format!("unmapped Kraken symbol '{sym}'"));
                    None
                }
            },
            None => {
                if cfg.pairs.len() == 1 {
                    Some(0)
                } else {
                    st.unknown_symbol_frames += 1;
                    st.last_error = Some("missing Kraken symbol on multi-pair stream".into());
                    None
                }
            }
        }
    };

    let receipt_ns = now_utc_ns();
    if raw_items.len() == 1 {
        let Ok(meta) = serde_json::from_str::<PeekMeta<'_>>(raw_items[0].get()) else {
            return;
        };
        let Some(pair_idx) = resolve_item(&meta, stats) else {
            return;
        };
        let venue_time_ns = meta
            .timestamp_ms
            .map(|ms| ms.saturating_mul(1_000_000))
            .or_else(|| meta.timestamp.and_then(parse_rfc3339_ns));
        let inst = &cfg.pairs[pair_idx].instrument;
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

        if channel == Channel::KrakenBook {
            let rec = mk_inline_rec(
                *synthetic_ord,
                receipt_ns,
                venue_time_ns,
                Venue::Kraken,
                Channel::KrakenBook,
                inst,
            );
            *synthetic_ord += 1;
            let _ = decode_record_with_scratch(
                Venue::Kraken,
                Channel::KrakenBook,
                bytes,
                scratch,
                |e| watchdogs[pair_idx].apply_borrowed_event(&rec, e),
            );
            check_kraken_resub(pair_idx, cfg, watchdogs, last_resub, resub_out);
        }
        return;
    }

    // Multi-item batch: check if all items belong to the same pair or split cleanly per item so
    // distinct symbols never cross-contaminate one pair's tape or watchdog reducer.
    let mut same_pair: Option<usize> = None;
    let mut mixed = false;
    let mut first_vtime = None;
    for (i, raw_item) in raw_items.iter().enumerate() {
        let Ok(meta) = serde_json::from_str::<PeekMeta<'_>>(raw_item.get()) else {
            return;
        };
        let Some(idx) = resolve_item(&meta, stats) else {
            mixed = true;
            continue;
        };
        if i == 0 {
            same_pair = Some(idx);
            first_vtime = meta
                .timestamp_ms
                .map(|ms| ms.saturating_mul(1_000_000))
                .or_else(|| meta.timestamp.and_then(parse_rfc3339_ns));
        } else if same_pair != Some(idx) {
            mixed = true;
        }
    }

    if !mixed && let Some(pair_idx) = same_pair {
        let inst = &cfg.pairs[pair_idx].instrument;
        let frame = InboundFrame::with_receipt_ns(
            Venue::Kraken,
            channel,
            inst,
            receipt_ns,
            first_vtime,
            bytes.to_vec(),
        );
        let _ = ingress.try_submit(frame);
        stats.messages += 1;
        if channel == Channel::KrakenBook {
            let rec = mk_inline_rec(
                *synthetic_ord,
                receipt_ns,
                first_vtime,
                Venue::Kraken,
                Channel::KrakenBook,
                inst,
            );
            *synthetic_ord += 1;
            let _ = decode_record_with_scratch(
                Venue::Kraken,
                Channel::KrakenBook,
                bytes,
                scratch,
                |e| watchdogs[pair_idx].apply_borrowed_event(&rec, e),
            );
            check_kraken_resub(pair_idx, cfg, watchdogs, last_resub, resub_out);
        }
        return;
    }

    // Split heterogeneous batched envelope cleanly per resolved item
    for raw_item in raw_items {
        let Ok(meta) = serde_json::from_str::<PeekMeta<'_>>(raw_item.get()) else {
            continue;
        };
        let Some(pair_idx) = resolve_item(&meta, stats) else {
            continue;
        };
        let venue_time_ns = meta
            .timestamp_ms
            .map(|ms| ms.saturating_mul(1_000_000))
            .or_else(|| meta.timestamp.and_then(parse_rfc3339_ns));
        let single_bytes = format!(
            r#"{{"channel":"{channel_name}","type":"{msg_type}","data":[{}]}}"#,
            raw_item.get()
        )
        .into_bytes();
        let inst = &cfg.pairs[pair_idx].instrument;
        let frame = InboundFrame::with_receipt_ns(
            Venue::Kraken,
            channel,
            inst,
            receipt_ns,
            venue_time_ns,
            single_bytes.clone(),
        );
        let _ = ingress.try_submit(frame);
        stats.messages += 1;
        if channel == Channel::KrakenBook {
            let rec = mk_inline_rec(
                *synthetic_ord,
                receipt_ns,
                venue_time_ns,
                Venue::Kraken,
                Channel::KrakenBook,
                inst,
            );
            *synthetic_ord += 1;
            let _ = decode_record_with_scratch(
                Venue::Kraken,
                Channel::KrakenBook,
                &single_bytes,
                scratch,
                |e| watchdogs[pair_idx].apply_borrowed_event(&rec, e),
            );
            check_kraken_resub(pair_idx, cfg, watchdogs, last_resub, resub_out);
        }
    }
}

fn check_kraken_resub(
    pair_idx: usize,
    cfg: &LiveCaptureConfig,
    watchdogs: &[DualVenueReducer],
    last_resub: &mut [Instant],
    resub_out: &mut Vec<usize>,
) {
    let needs_resub = matches!(
        watchdogs[pair_idx].kraken.validity,
        BookValidity::Invalid { ref reason, .. } if !matches!(reason, InvalidReason::Uninitialized)
    );
    if needs_resub
        && last_resub[pair_idx].elapsed() >= cfg.resync_cooldown
        && !resub_out.contains(&pair_idx)
    {
        last_resub[pair_idx] = Instant::now();
        resub_out.push(pair_idx);
    }
}

fn mk_inline_rec<'a>(
    ordinal: u64,
    receipt_ns: u64,
    venue_time_ns: Option<u64>,
    venue: Venue,
    channel: Channel,
    instrument: &'a str,
) -> BorrowedTapeRecord<'a> {
    BorrowedTapeRecord {
        raw_offset: 0,
        next_offset: 0,
        session_id: 1,
        capture_ordinal: ordinal,
        receipt_ns,
        venue_time_ns,
        venue,
        channel,
        instrument,
        raw_bytes: &[],
    }
}
