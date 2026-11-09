use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::task::JoinHandle;

use crate::error::RecorderError;
use crate::tape::{TapeWriter, now_utc_ns};
use crate::types::{Channel, Venue};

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
    /// Constructs a captured frame and samples the local monotonic-policy ingress clock immediately.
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
        ingress_seq: u64,
        queue_capacity: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureStats {
    pub session_id: u64,
    pub queue_capacity: usize,
    pub submitted_frames: u64,
    pub persisted_frames: u64,
    pub persisted_loss_markers: u64,
    pub dropped_frames: u64,
    pub dropped_intervals: Vec<(u64, u64)>,
    pub recovered_torn_bytes: u64,
    pub final_durable_offset: u64,
    pub last_capture_ordinal: u64,
}

#[derive(Debug, Default)]
struct PendingLossWindow {
    count: u64,
    first_ingress_seq: u64,
    last_ingress_seq: u64,
    last_venue: Option<Venue>,
    last_instrument: String,
}

impl PendingLossWindow {
    fn record_drop(&mut self, ingress_seq: u64, venue: Venue, instrument: &str) {
        if self.count == 0 {
            self.first_ingress_seq = ingress_seq;
        }
        self.count += 1;
        self.last_ingress_seq = ingress_seq;
        self.last_venue = Some(venue);
        self.last_instrument.clear();
        self.last_instrument.push_str(instrument);
    }

    fn take(&mut self) -> Option<(u64, u64, u64, Venue, String)> {
        if self.count == 0 {
            return None;
        }
        let count = self.count;
        let first = self.first_ingress_seq;
        let last = self.last_ingress_seq;
        let venue = self.last_venue.unwrap_or(Venue::Binance);
        let inst = std::mem::take(&mut self.last_instrument);
        self.count = 0;
        self.first_ingress_seq = 0;
        self.last_ingress_seq = 0;
        self.last_venue = None;
        Some((count, first, last, venue, inst))
    }
}

#[derive(Clone)]
pub struct CaptureIngress {
    tx: mpsc::Sender<InboundFrame>,
    queue_capacity: usize,
    ingress_seq: Arc<AtomicU64>,
    pending_loss: Arc<Mutex<PendingLossWindow>>,
}

impl CaptureIngress {
    /// Non-blocking ingress submission into the bounded Tokio queue.
    /// Overflow drops the incoming frame immediately and records a bounded loss interval.
    pub fn try_submit(&self, frame: InboundFrame) -> EnqueueOutcome {
        let seq = self.ingress_seq.fetch_add(1, Ordering::Relaxed) + 1;
        match self.tx.try_send(frame) {
            Ok(()) => EnqueueOutcome::Enqueued { ingress_seq: seq },
            Err(TrySendError::Full(dropped)) | Err(TrySendError::Closed(dropped)) => {
                if let Ok(mut guard) = self.pending_loss.lock() {
                    guard.record_drop(seq, dropped.venue, &dropped.instrument);
                }
                EnqueueOutcome::DroppedOverflow {
                    ingress_seq: seq,
                    queue_capacity: self.queue_capacity,
                }
            }
        }
    }

    pub fn submitted_count(&self) -> u64 {
        self.ingress_seq.load(Ordering::Relaxed)
    }
}

pub struct CaptureHandle {
    join: JoinHandle<Result<CaptureStats, RecorderError>>,
    ingress_seq: Arc<AtomicU64>,
}

impl CaptureHandle {
    pub async fn finish(self, ingress: CaptureIngress) -> Result<CaptureStats, RecorderError> {
        drop(ingress);
        let mut stats = self
            .join
            .await
            .map_err(|e| RecorderError::Io(std::io::Error::other(e.to_string())))??;
        stats.submitted_frames = self.ingress_seq.load(Ordering::Relaxed);
        Ok(stats)
    }
}

pub fn start_bounded_capture(
    tape_path: impl AsRef<Path>,
    manifest_path: impl AsRef<Path>,
    queue_capacity: usize,
    consumer_step_delay: Option<Duration>,
) -> Result<(CaptureIngress, CaptureHandle), RecorderError> {
    if queue_capacity == 0 {
        return Err(RecorderError::InvalidArgument(
            "bounded capture queue_capacity must be >= 1".into(),
        ));
    }

    let mut writer = TapeWriter::open_or_create(tape_path, manifest_path)?;
    let session_id = writer.session_id();
    let recovered_torn_bytes = writer.recovered_torn_bytes();

    let (tx, mut rx) = mpsc::channel::<InboundFrame>(queue_capacity);
    let ingress_seq = Arc::new(AtomicU64::new(0));
    let pending_loss = Arc::new(Mutex::new(PendingLossWindow::default()));

    let writer_loss = Arc::clone(&pending_loss);
    let join = tokio::spawn(async move {
        let mut persisted_frames = 0u64;
        let mut persisted_loss_markers = 0u64;
        let mut dropped_frames = 0u64;
        let mut dropped_intervals = Vec::new();

        while let Some(frame) = rx.recv().await {
            if let Some(delay) = consumer_step_delay {
                tokio::time::sleep(delay).await;
            }

            if let Some(loss) = drain_pending_loss(&writer_loss) {
                write_loss_record(&mut writer, &loss)?;
                persisted_loss_markers += 1;
                dropped_frames += loss.0;
                dropped_intervals.push((loss.1, loss.2));
            }

            writer.append(
                frame.venue,
                frame.channel,
                &frame.instrument,
                frame.receipt_ns,
                frame.venue_time_ns,
                &frame.raw_bytes,
            )?;
            persisted_frames += 1;
        }

        if let Some(loss) = drain_pending_loss(&writer_loss) {
            write_loss_record(&mut writer, &loss)?;
            persisted_loss_markers += 1;
            dropped_frames += loss.0;
            dropped_intervals.push((loss.1, loss.2));
        }

        writer.flush()?;
        let last_capture_ordinal = writer.next_capture_ordinal().saturating_sub(1);

        Ok(CaptureStats {
            session_id,
            queue_capacity,
            submitted_frames: 0,
            persisted_frames,
            persisted_loss_markers,
            dropped_frames,
            dropped_intervals,
            recovered_torn_bytes,
            final_durable_offset: writer.durable_offset(),
            last_capture_ordinal,
        })
    });

    Ok((
        CaptureIngress {
            tx,
            queue_capacity,
            ingress_seq: Arc::clone(&ingress_seq),
            pending_loss,
        },
        CaptureHandle { join, ingress_seq },
    ))
}

fn drain_pending_loss(
    pending: &Arc<Mutex<PendingLossWindow>>,
) -> Option<(u64, u64, u64, Venue, String)> {
    match pending.lock() {
        Ok(mut guard) => guard.take(),
        Err(poisoned) => poisoned.into_inner().take(),
    }
}

fn write_loss_record(
    writer: &mut TapeWriter,
    loss: &(u64, u64, u64, Venue, String),
) -> Result<(), RecorderError> {
    let (dropped_count, first_ordinal, last_ordinal, venue, instrument) = loss;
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
    writer.append(
        *venue,
        Channel::IngestionLoss,
        inst,
        now_utc_ns(),
        None,
        &bytes,
    )?;
    Ok(())
}

/// Runs a burst of frames through the bounded Tokio queue and returns durable capture statistics.
pub async fn run_bounded_burst(
    tape_path: impl AsRef<Path>,
    manifest_path: impl AsRef<Path>,
    queue_capacity: usize,
    frames: Vec<InboundFrame>,
    consumer_step_delay: Option<Duration>,
) -> Result<CaptureStats, RecorderError> {
    let (ingress, handle) = start_bounded_capture(
        tape_path,
        manifest_path,
        queue_capacity,
        consumer_step_delay,
    )?;
    for frame in frames {
        let _ = ingress.try_submit(frame);
    }
    handle.finish(ingress).await
}
