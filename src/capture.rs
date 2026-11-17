use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinHandle;

use crate::error::RecorderError;
use crate::tape::{TapeSink, now_utc_ns};
use crate::types::{Channel, Venue};

pub const DEFAULT_FLUSH_BATCH_RECORDS: usize = 256;
pub const DEFAULT_FLUSH_INTERVAL_MS: u64 = 500;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboundFrame {
    pub venue: Venue,
    pub channel: Channel,
    pub instrument: String,
    /// UTC nanoseconds sampled at ingress prior to bounded channel enqueue.
    pub receipt_ns: u64,
    pub venue_time_ns: Option<u64>,
    pub raw_bytes: Vec<u8>,
}

impl InboundFrame {
    /// Constructs a captured frame and samples the local ingress clock immediately.
    pub fn at_ingress(
        venue: Venue,
        channel: Channel,
        instrument: impl Into<String>,
        venue_time_ns: Option<u64>,
        raw_bytes: Vec<u8>,
    ) -> Self {
        Self {
            venue,
            channel,
            instrument: instrument.into(),
            receipt_ns: now_utc_ns(),
            venue_time_ns,
            raw_bytes,
        }
    }

    pub fn with_receipt_ns(
        venue: Venue,
        channel: Channel,
        instrument: impl Into<String>,
        receipt_ns: u64,
        venue_time_ns: Option<u64>,
        raw_bytes: Vec<u8>,
    ) -> Self {
        Self {
            venue,
            channel,
            instrument: instrument.into(),
            receipt_ns,
            venue_time_ns,
            raw_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EnqueueOutcome {
    Enqueued {
        ingress_seq: u64,
    },
    DroppedOverflow {
        venue: Venue,
        ingress_seq: u64,
        queue_capacity: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureStats {
    pub session_id: u64,
    pub queue_capacity_per_venue: usize,
    pub submitted_frames: u64,
    pub persisted_frames: u64,
    pub persisted_loss_markers: u64,
    pub periodic_flushes: u64,
    pub dropped_frames: u64,
    pub binance_dropped_frames: u64,
    pub kraken_dropped_frames: u64,
    pub dropped_intervals: Vec<(Venue, u64, u64)>,
    pub recovered_torn_bytes: u64,
    pub used_fast_tail_recovery: bool,
    pub final_durable_offset: u64,
    pub last_capture_ordinal: u64,
}

#[derive(Debug, Default)]
struct PendingLossWindow {
    count: u64,
    first_ingress_seq: u64,
    last_ingress_seq: u64,
    instrument: String,
}

impl PendingLossWindow {
    fn record_drop(&mut self, ingress_seq: u64, instrument: &str) {
        if self.count == 0 {
            self.first_ingress_seq = ingress_seq;
        }
        self.count += 1;
        self.last_ingress_seq = ingress_seq;
        self.instrument.clear();
        self.instrument.push_str(instrument);
    }

    fn take(&mut self) -> Option<(u64, u64, u64, String)> {
        if self.count == 0 {
            return None;
        }
        let count = self.count;
        let first = self.first_ingress_seq;
        let last = self.last_ingress_seq;
        let inst = std::mem::take(&mut self.instrument);
        self.count = 0;
        self.first_ingress_seq = 0;
        self.last_ingress_seq = 0;
        Some((count, first, last, inst))
    }
}

/// Thread-safe cloneable ingress handle routing Binance and Kraken frames into separate bounded queues.
#[derive(Clone)]
pub struct CaptureIngress {
    binance_tx: mpsc::Sender<InboundFrame>,
    kraken_tx: mpsc::Sender<InboundFrame>,
    queue_capacity_per_venue: usize,
    binance_seq: Arc<AtomicU64>,
    kraken_seq: Arc<AtomicU64>,
    binance_loss: Arc<Mutex<PendingLossWindow>>,
    kraken_loss: Arc<Mutex<PendingLossWindow>>,
}

impl CaptureIngress {
    pub fn try_submit(&self, frame: InboundFrame) -> EnqueueOutcome {
        let venue = frame.venue;
        let (tx, seq_counter, loss_slot) = match venue {
            Venue::Binance => (&self.binance_tx, &self.binance_seq, &self.binance_loss),
            Venue::Kraken => (&self.kraken_tx, &self.kraken_seq, &self.kraken_loss),
        };
        let seq = seq_counter.fetch_add(1, Ordering::Relaxed) + 1;
        match tx.try_send(frame) {
            Ok(()) => EnqueueOutcome::Enqueued { ingress_seq: seq },
            Err(TrySendError::Full(dropped)) | Err(TrySendError::Closed(dropped)) => {
                if let Ok(mut guard) = loss_slot.lock() {
                    guard.record_drop(seq, &dropped.instrument);
                }
                EnqueueOutcome::DroppedOverflow {
                    venue,
                    ingress_seq: seq,
                    queue_capacity: self.queue_capacity_per_venue,
                }
            }
        }
    }

    pub fn submitted_count(&self) -> u64 {
        self.binance_seq.load(Ordering::Relaxed) + self.kraken_seq.load(Ordering::Relaxed)
    }
}

pub struct CaptureHandle {
    join: JoinHandle<Result<CaptureStats, RecorderError>>,
    binance_seq: Arc<AtomicU64>,
    kraken_seq: Arc<AtomicU64>,
}

impl CaptureHandle {
    pub async fn finish(self, ingress: CaptureIngress) -> Result<CaptureStats, RecorderError> {
        drop(ingress);
        let mut stats = self
            .join
            .await
            .map_err(|e| RecorderError::Io(std::io::Error::other(e.to_string())))??;
        stats.submitted_frames =
            self.binance_seq.load(Ordering::Relaxed) + self.kraken_seq.load(Ordering::Relaxed);
        Ok(stats)
    }
}

pub fn start_bounded_capture(
    tape_path: impl AsRef<Path>,
    manifest_path: impl AsRef<Path>,
    queue_capacity_per_venue: usize,
    consumer_step_delay: Option<Duration>,
) -> Result<(CaptureIngress, CaptureHandle), RecorderError> {
    start_bounded_capture_with_options(
        tape_path,
        manifest_path,
        queue_capacity_per_venue,
        consumer_step_delay,
        consumer_step_delay,
        None,
        DEFAULT_FLUSH_BATCH_RECORDS,
        Duration::from_millis(DEFAULT_FLUSH_INTERVAL_MS),
    )
}

pub fn start_bounded_capture_with_delays(
    tape_path: impl AsRef<Path>,
    manifest_path: impl AsRef<Path>,
    queue_capacity_per_venue: usize,
    binance_step_delay: Option<Duration>,
    kraken_step_delay: Option<Duration>,
) -> Result<(CaptureIngress, CaptureHandle), RecorderError> {
    start_bounded_capture_with_options(
        tape_path,
        manifest_path,
        queue_capacity_per_venue,
        binance_step_delay,
        kraken_step_delay,
        None,
        DEFAULT_FLUSH_BATCH_RECORDS,
        Duration::from_millis(DEFAULT_FLUSH_INTERVAL_MS),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn start_bounded_capture_with_options(
    tape_or_dir: impl AsRef<Path>,
    manifest_path: impl AsRef<Path>,
    queue_capacity_per_venue: usize,
    binance_step_delay: Option<Duration>,
    kraken_step_delay: Option<Duration>,
    max_segment_bytes: Option<u64>,
    flush_batch_records: usize,
    flush_interval: Duration,
) -> Result<(CaptureIngress, CaptureHandle), RecorderError> {
    if queue_capacity_per_venue == 0 {
        return Err(RecorderError::InvalidArgument(
            "bounded capture queue_capacity_per_venue must be >= 1".into(),
        ));
    }

    let mut sink = TapeSink::open(tape_or_dir, manifest_path, max_segment_bytes)?;
    let session_id = sink.session_id();
    let recovered_torn_bytes = sink.recovered_torn_bytes();
    let used_fast_tail_recovery = sink.used_fast_tail_recovery();

    let (binance_tx, mut binance_rx) = mpsc::channel::<InboundFrame>(queue_capacity_per_venue);
    let (kraken_tx, mut kraken_rx) = mpsc::channel::<InboundFrame>(queue_capacity_per_venue);
    let binance_seq = Arc::new(AtomicU64::new(0));
    let kraken_seq = Arc::new(AtomicU64::new(0));
    let binance_loss = Arc::new(Mutex::new(PendingLossWindow::default()));
    let kraken_loss = Arc::new(Mutex::new(PendingLossWindow::default()));

    let b_loss_reader = Arc::clone(&binance_loss);
    let k_loss_reader = Arc::clone(&kraken_loss);
    let flush_batch = flush_batch_records.max(1);

    let join = tokio::spawn(async move {
        let mut persisted_frames = 0u64;
        let mut persisted_loss_markers = 0u64;
        let mut periodic_flushes = 0u64;
        let mut unflushed = 0usize;
        let mut binance_dropped = 0u64;
        let mut kraken_dropped = 0u64;
        let mut dropped_intervals = Vec::new();
        let mut binance_open = true;
        let mut kraken_open = true;
        let mut tick = tokio::time::interval(flush_interval.max(Duration::from_millis(20)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        while binance_open || kraken_open {
            tokio::select! {
                _ = tick.tick() => {
                    if unflushed > 0 {
                        sink.flush()?;
                        unflushed = 0;
                        periodic_flushes += 1;
                    }
                }
                maybe_b = recv_if_open(binance_open, &mut binance_rx) => {
                    match maybe_b {
                        Some(frame) => {
                            if let Some(delay) = binance_step_delay {
                                tokio::time::sleep(delay).await;
                            }
                            if let Some(loss) = drain_pending_loss(&b_loss_reader) {
                                write_loss_record(&mut sink, Venue::Binance, &loss)?;
                                persisted_loss_markers += 1;
                                binance_dropped += loss.0;
                                dropped_intervals.push((Venue::Binance, loss.1, loss.2));
                                unflushed += 1;
                            }
                            sink.append_fast(
                                frame.venue,
                                frame.channel,
                                &frame.instrument,
                                frame.receipt_ns,
                                frame.venue_time_ns,
                                &frame.raw_bytes,
                            )?;
                            persisted_frames += 1;
                            unflushed += 1;
                            if unflushed >= flush_batch {
                                sink.flush()?;
                                unflushed = 0;
                                periodic_flushes += 1;
                            }
                        }
                        None => {
                            binance_open = false;
                            if let Some(loss) = drain_pending_loss(&b_loss_reader) {
                                write_loss_record(&mut sink, Venue::Binance, &loss)?;
                                persisted_loss_markers += 1;
                                binance_dropped += loss.0;
                                dropped_intervals.push((Venue::Binance, loss.1, loss.2));
                            }
                        }
                    }
                }
                maybe_k = recv_if_open(kraken_open, &mut kraken_rx) => {
                    match maybe_k {
                        Some(frame) => {
                            if let Some(delay) = kraken_step_delay {
                                tokio::time::sleep(delay).await;
                            }
                            if let Some(loss) = drain_pending_loss(&k_loss_reader) {
                                write_loss_record(&mut sink, Venue::Kraken, &loss)?;
                                persisted_loss_markers += 1;
                                kraken_dropped += loss.0;
                                dropped_intervals.push((Venue::Kraken, loss.1, loss.2));
                                unflushed += 1;
                            }
                            sink.append_fast(
                                frame.venue,
                                frame.channel,
                                &frame.instrument,
                                frame.receipt_ns,
                                frame.venue_time_ns,
                                &frame.raw_bytes,
                            )?;
                            persisted_frames += 1;
                            unflushed += 1;
                            if unflushed >= flush_batch {
                                sink.flush()?;
                                unflushed = 0;
                                periodic_flushes += 1;
                            }
                        }
                        None => {
                            kraken_open = false;
                            if let Some(loss) = drain_pending_loss(&k_loss_reader) {
                                write_loss_record(&mut sink, Venue::Kraken, &loss)?;
                                persisted_loss_markers += 1;
                                kraken_dropped += loss.0;
                                dropped_intervals.push((Venue::Kraken, loss.1, loss.2));
                            }
                        }
                    }
                }
            }
        }

        sink.flush()?;
        let last_capture_ordinal = sink.next_capture_ordinal().saturating_sub(1);

        Ok(CaptureStats {
            session_id,
            queue_capacity_per_venue,
            submitted_frames: 0,
            persisted_frames,
            persisted_loss_markers,
            periodic_flushes,
            dropped_frames: binance_dropped + kraken_dropped,
            binance_dropped_frames: binance_dropped,
            kraken_dropped_frames: kraken_dropped,
            dropped_intervals,
            recovered_torn_bytes,
            used_fast_tail_recovery,
            final_durable_offset: sink.durable_offset(),
            last_capture_ordinal,
        })
    });

    Ok((
        CaptureIngress {
            binance_tx,
            kraken_tx,
            queue_capacity_per_venue,
            binance_seq: Arc::clone(&binance_seq),
            kraken_seq: Arc::clone(&kraken_seq),
            binance_loss,
            kraken_loss,
        },
        CaptureHandle {
            join,
            binance_seq,
            kraken_seq,
        },
    ))
}

async fn recv_if_open(open: bool, rx: &mut mpsc::Receiver<InboundFrame>) -> Option<InboundFrame> {
    if !open {
        std::future::pending().await
    } else {
        rx.recv().await
    }
}

fn drain_pending_loss(pending: &Arc<Mutex<PendingLossWindow>>) -> Option<(u64, u64, u64, String)> {
    match pending.lock() {
        Ok(mut guard) => guard.take(),
        Err(poisoned) => poisoned.into_inner().take(),
    }
}

fn write_loss_record(
    sink: &mut TapeSink,
    venue: Venue,
    loss: &(u64, u64, u64, String),
) -> Result<(), RecorderError> {
    let (dropped_count, first_ordinal, last_ordinal, instrument) = loss;
    let payload = serde_json::json!({
        "dropped_count": *dropped_count,
        "first_ordinal": *first_ordinal,
        "last_ordinal": *last_ordinal,
    });
    let bytes = serde_json::to_vec(&payload)?;
    let inst = if instrument.is_empty() {
        "BTC-USDT"
    } else {
        instrument.as_str()
    };
    sink.append_fast(
        venue,
        Channel::IngestionLoss,
        inst,
        now_utc_ns(),
        None,
        &bytes,
    )?;
    Ok(())
}

/// Runs a burst of frames through the per-venue bounded Tokio queues and returns durable capture statistics.
pub async fn run_bounded_burst(
    tape_path: impl AsRef<Path>,
    manifest_path: impl AsRef<Path>,
    queue_capacity_per_venue: usize,
    frames: Vec<InboundFrame>,
    consumer_step_delay: Option<Duration>,
) -> Result<CaptureStats, RecorderError> {
    run_bounded_burst_with_delays(
        tape_path,
        manifest_path,
        queue_capacity_per_venue,
        frames,
        consumer_step_delay,
        consumer_step_delay,
    )
    .await
}

pub async fn run_bounded_burst_with_delays(
    tape_path: impl AsRef<Path>,
    manifest_path: impl AsRef<Path>,
    queue_capacity_per_venue: usize,
    frames: Vec<InboundFrame>,
    binance_step_delay: Option<Duration>,
    kraken_step_delay: Option<Duration>,
) -> Result<CaptureStats, RecorderError> {
    let (ingress, handle) = start_bounded_capture_with_delays(
        tape_path,
        manifest_path,
        queue_capacity_per_venue,
        binance_step_delay,
        kraken_step_delay,
    )?;
    for frame in frames {
        let _ = ingress.try_submit(frame);
    }
    handle.finish(ingress).await
}
