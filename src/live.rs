use std::path::PathBuf;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::capture::{CaptureStats, InboundFrame, start_bounded_capture};
use crate::error::RecorderError;
use crate::types::{Channel, Venue};

#[derive(Debug, Clone)]
pub struct LiveCaptureConfig {
    pub tape_path: PathBuf,
    pub manifest_path: PathBuf,
    pub instrument: String,
    pub binance_symbol: String,
    pub binance_ws_url: String,
    pub binance_rest_url: String,
    pub kraken_pair: String,
    pub kraken_ws_url: String,
    pub queue_capacity_per_venue: usize,
    pub duration: Duration,
    pub include_trades: bool,
}

impl LiveCaptureConfig {
    pub fn public_btc(tape_path: PathBuf, manifest_path: PathBuf, duration_secs: u64) -> Self {
        Self {
            tape_path,
            manifest_path,
            instrument: "BTC-USDT".into(),
            binance_symbol: "btcusdt".into(),
            binance_ws_url: "wss://stream.binance.com:9443/ws/btcusdt@depth@100ms".into(),
            binance_rest_url: "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000"
                .into(),
            kraken_pair: "BTC/USD".into(),
            kraken_ws_url: "wss://ws.kraken.com/v2".into(),
            queue_capacity_per_venue: 4096,
            duration: Duration::from_secs(duration_secs),
            include_trades: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveCaptureReport {
    pub stats: CaptureStats,
    pub binance_messages: u64,
    pub binance_snapshots: u64,
    pub binance_reconnects: u64,
    pub kraken_messages: u64,
    pub kraken_reconnects: u64,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct VenueFeedStats {
    messages: u64,
    snapshots: u64,
    reconnects: u64,
    last_error: Option<String>,
}

/// Runs concurrent live Binance Spot (WS diff + REST depth snapshot stitching) and
/// Kraken WebSocket v2 capture into independent bounded queues and an `MDRTAPE1` v2 raw tape.
pub async fn run_live_capture(
    config: LiveCaptureConfig,
) -> Result<LiveCaptureReport, RecorderError> {
    let (ingress, handle) = start_bounded_capture(
        &config.tape_path,
        &config.manifest_path,
        config.queue_capacity_per_venue,
        None,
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
        binance_messages: b_stats.messages,
        binance_snapshots: b_stats.snapshots,
        binance_reconnects: b_stats.reconnects,
        kraken_messages: k_stats.messages,
        kraken_reconnects: k_stats.reconnects,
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

    loop {
        if *stop_rx.borrow() {
            break;
        }
        match connect_async(&cfg.binance_ws_url).await {
            Ok((mut ws, _)) => {
                backoff_ms = 250;
                if cfg.include_trades {
                    let sub = serde_json::json!({
                        "method": "SUBSCRIBE",
                        "params": [format!("{}@trade", cfg.binance_symbol.to_ascii_lowercase())],
                        "id": 1
                    });
                    let _ = ws.send(Message::Text(sub.to_string().into())).await;
                }

                // Fetch fresh REST depth snapshot AFTER WS stream begins delivering diffs so
                // BufferedDiff + Snapshot stitching bridges cleanly.
                let http_client = http.clone();
                let rest_url = cfg.binance_rest_url.clone();
                let snap_ingress = ingress.clone();
                let inst = cfg.instrument.clone();
                let snap_task = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    match http_client.get(&rest_url).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            if let Ok(bytes) = resp.bytes().await {
                                let frame = InboundFrame::at_ingress(
                                    Venue::Binance,
                                    Channel::BinanceSnapshot,
                                    inst,
                                    None,
                                    bytes.to_vec(),
                                );
                                let _ = snap_ingress.try_submit(frame);
                                return Ok(());
                            }
                            Err("failed reading Binance REST snapshot body".to_string())
                        }
                        Ok(resp) => Err(format!("Binance REST HTTP {}", resp.status())),
                        Err(e) => Err(format!("Binance REST error: {e}")),
                    }
                });

                let mut snap_done = false;
                let mut snap_join = Some(snap_task);

                loop {
                    tokio::select! {
                        _ = stop_rx.changed() => {
                            let _ = ws.close(None).await;
                            return stats;
                        }
                        snap_res = async {
                            match &mut snap_join {
                                Some(h) => h.await,
                                None => std::future::pending().await,
                            }
                        }, if !snap_done => {
                            snap_done = true;
                            snap_join = None;
                            match snap_res {
                                Ok(Ok(())) => stats.snapshots += 1,
                                Ok(Err(e)) => stats.last_error = Some(e),
                                Err(e) => stats.last_error = Some(e.to_string()),
                            }
                        }
                        msg = ws.next() => {
                            match msg {
                                Some(Ok(Message::Text(txt))) => {
                                    handle_binance_text(
                                        txt.as_bytes(),
                                        &cfg.instrument,
                                        &ingress,
                                        &mut stats,
                                    );
                                }
                                Some(Ok(Message::Binary(bin))) => {
                                    handle_binance_text(&bin, &cfg.instrument, &ingress, &mut stats);
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Some(Ok(Message::Close(_))) | None => {
                                    stats.reconnects += 1;
                                    break;
                                }
                                Some(Err(e)) => {
                                    stats.last_error = Some(format!("Binance WS read: {e}"));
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

fn handle_binance_text(
    bytes: &[u8],
    instrument: &str,
    ingress: &crate::capture::CaptureIngress,
    stats: &mut VenueFeedStats,
) {
    #[derive(Deserialize)]
    struct Peek<'a> {
        #[serde(rename = "e")]
        event_type: Option<&'a str>,
        #[serde(borrow)]
        data: Option<&'a serde_json::value::RawValue>,
    }

    let Ok(peek) = serde_json::from_slice::<Peek<'_>>(bytes) else {
        return;
    };

    let (payload_bytes, event_tag): (&[u8], Option<&str>) = if let Some(inner) = peek.data {
        let inner_bytes = inner.get().as_bytes();
        let tag = serde_json::from_slice::<Peek<'_>>(inner_bytes)
            .ok()
            .and_then(|p| p.event_type);
        (inner_bytes, tag)
    } else {
        (bytes, peek.event_type)
    };

    let channel = match event_tag {
        Some("depthUpdate") => Channel::BinanceDiff,
        Some("trade") => Channel::BinanceTrade,
        _ => return,
    };

    let frame = InboundFrame::at_ingress(
        Venue::Binance,
        channel,
        instrument,
        None,
        payload_bytes.to_vec(),
    );
    let _ = ingress.try_submit(frame);
    stats.messages += 1;
}

async fn run_kraken_worker(
    cfg: LiveCaptureConfig,
    ingress: crate::capture::CaptureIngress,
    mut stop_rx: watch::Receiver<bool>,
) -> VenueFeedStats {
    let mut stats = VenueFeedStats::default();
    let mut backoff_ms = 250u64;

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
                        "symbol": [cfg.kraken_pair],
                        "depth": 25
                    }
                });
                let _ = ws.send(Message::Text(sub_book.to_string().into())).await;

                if cfg.include_trades {
                    let sub_trade = serde_json::json!({
                        "method": "subscribe",
                        "params": {
                            "channel": "trade",
                            "symbol": [cfg.kraken_pair]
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
                        msg = ws.next() => {
                            match msg {
                                Some(Ok(Message::Text(txt))) => {
                                    handle_kraken_text(
                                        txt.as_bytes(),
                                        &cfg.instrument,
                                        &ingress,
                                        &mut stats,
                                    );
                                }
                                Some(Ok(Message::Binary(bin))) => {
                                    handle_kraken_text(&bin, &cfg.instrument, &ingress, &mut stats);
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Some(Ok(Message::Close(_))) | None => {
                                    stats.reconnects += 1;
                                    break;
                                }
                                Some(Err(e)) => {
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

fn handle_kraken_text(
    bytes: &[u8],
    instrument: &str,
    ingress: &crate::capture::CaptureIngress,
    stats: &mut VenueFeedStats,
) {
    #[derive(Deserialize)]
    struct Peek<'a> {
        channel: Option<&'a str>,
        #[serde(rename = "type")]
        msg_type: Option<&'a str>,
    }
    let Ok(peek) = serde_json::from_slice::<Peek<'_>>(bytes) else {
        return;
    };
    let is_data = matches!(peek.msg_type, Some("snapshot") | Some("update"));
    if !is_data {
        return;
    }
    let channel = match peek.channel {
        Some("book") => Channel::KrakenBook,
        Some("trade") => Channel::KrakenTrade,
        _ => return,
    };
    let frame = InboundFrame::at_ingress(Venue::Kraken, channel, instrument, None, bytes.to_vec());
    let _ = ingress.try_submit(frame);
    stats.messages += 1;
}
