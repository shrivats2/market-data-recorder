use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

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

#[derive(Debug)]
struct SharedWriterState {
    capacity_per_venue: usize,
    binance_queue: VecDeque<InboundFrame>,
    kraken_queue: VecDeque<InboundFrame>,
    binance_loss: PendingLossWindow,
    kraken_loss: PendingLossWindow,
    closed: bool,
}

/// Thread-safe cloneable ingress handle routing Binance and Kraken frames into isolated per-venue
/// bounded queues drained asynchronously by a dedicated non-Tokio OS disk writer thread.
#[derive(Clone)]
pub struct CaptureIngress {
    shared: Arc<(Mutex<SharedWriterState>, Condvar)>,
    queue_capacity_per_venue: usize,
    binance_seq: Arc<AtomicU64>,
    kraken_seq: Arc<AtomicU64>,
}

impl CaptureIngress {
    pub fn try_submit(&self, frame: InboundFrame) -> EnqueueOutcome {
        let venue = frame.venue;
        let seq_counter = match venue {
            Venue::Binance => &self.binance_seq,
            Venue::Kraken => &self.kraken_seq,
        };
        let seq = seq_counter.fetch_add(1, Ordering::Relaxed) + 1;

        let (lock, cv) = &*self.shared;
        let mut guard = match lock.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if guard.closed {
            match venue {
                Venue::Binance => guard.binance_loss.record_drop(seq, &frame.instrument),
                Venue::Kraken => guard.kraken_loss.record_drop(seq, &frame.instrument),
            }
            cv.notify_one();
            return EnqueueOutcome::DroppedOverflow {
                venue,
                ingress_seq: seq,
                queue_capacity: self.queue_capacity_per_venue,
            };
        }

        let state = &mut *guard;
        let cap = state.capacity_per_venue;
        let (queue, loss) = match venue {
            Venue::Binance => (&mut state.binance_queue, &mut state.binance_loss),
            Venue::Kraken => (&mut state.kraken_queue, &mut state.kraken_loss),
        };
        if queue.len() >= cap {
            loss.record_drop(seq, &frame.instrument);
            cv.notify_one();
            EnqueueOutcome::DroppedOverflow {
                venue,
                ingress_seq: seq,
                queue_capacity: self.queue_capacity_per_venue,
            }
        } else {
            queue.push_back(frame);
            cv.notify_one();
            EnqueueOutcome::Enqueued { ingress_seq: seq }
        }
    }

    pub fn submitted_count(&self) -> u64 {
        self.binance_seq.load(Ordering::Relaxed) + self.kraken_seq.load(Ordering::Relaxed)
    }
}

pub struct CaptureHandle {
    shared: Arc<(Mutex<SharedWriterState>, Condvar)>,
    thread: std::thread::JoinHandle<Result<CaptureStats, RecorderError>>,
    binance_seq: Arc<AtomicU64>,
    kraken_seq: Arc<AtomicU64>,
}

impl CaptureHandle {
    pub async fn finish(self, ingress: CaptureIngress) -> Result<CaptureStats, RecorderError> {
        {
            let (lock, cv) = &*self.shared;
            let mut guard = match lock.lock() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            guard.closed = true;
            cv.notify_all();
        }
        drop(ingress);
        let thread = self.thread;
        let mut stats = tokio::task::spawn_blocking(move || {
            thread
                .join()
                .map_err(|_| RecorderError::Io(std::io::Error::other("writer thread panicked")))?
        })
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

    let shared = Arc::new((
        Mutex::new(SharedWriterState {
            capacity_per_venue: queue_capacity_per_venue,
            binance_queue: VecDeque::with_capacity(queue_capacity_per_venue.min(1024)),
            kraken_queue: VecDeque::with_capacity(queue_capacity_per_venue.min(1024)),
            binance_loss: PendingLossWindow::default(),
            kraken_loss: PendingLossWindow::default(),
            closed: false,
        }),
        Condvar::new(),
    ));
    let binance_seq = Arc::new(AtomicU64::new(0));
    let kraken_seq = Arc::new(AtomicU64::new(0));
    let flush_batch = flush_batch_records.max(1);
    let flush_interval = flush_interval.max(Duration::from_millis(20));

    let shared_worker = Arc::clone(&shared);
    let thread = std::thread::Builder::new()
        .name("mdr-tape-writer".into())
        .spawn(move || -> Result<CaptureStats, RecorderError> {
            let mut persisted_frames = 0u64;
            let mut persisted_loss_markers = 0u64;
            let mut periodic_flushes = 0u64;
            let mut unflushed = 0usize;
            let mut binance_dropped = 0u64;
            let mut kraken_dropped = 0u64;
            let mut dropped_intervals = Vec::new();
            let mut prefer_kraken = false;
            let mut last_flush = Instant::now();

            let (lock, cv) = &*shared_worker;
            loop {
                let (frame_opt, b_loss, k_loss, done) = {
                    let mut guard = match lock.lock() {
                        Ok(g) => g,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    while guard.binance_queue.is_empty()
                        && guard.kraken_queue.is_empty()
                        && guard.binance_loss.count == 0
                        && guard.kraken_loss.count == 0
                        && !guard.closed
                    {
                        let wait_dur = flush_interval.saturating_sub(last_flush.elapsed());
                        if wait_dur.is_zero() {
                            break;
                        }
                        let (g, res) = match cv.wait_timeout(guard, wait_dur) {
                            Ok(pair) => pair,
                            Err(poisoned) => poisoned.into_inner(),
                        };
                        guard = g;
                        if res.timed_out() {
                            break;
                        }
                    }

                    let b_loss = guard.binance_loss.take();
                    let k_loss = guard.kraken_loss.take();
                    let frame_opt = if prefer_kraken {
                        guard
                            .kraken_queue
                            .pop_front()
                            .or_else(|| guard.binance_queue.pop_front())
                    } else {
                        guard
                            .binance_queue
                            .pop_front()
                            .or_else(|| guard.kraken_queue.pop_front())
                    };
                    prefer_kraken = !prefer_kraken;
                    let done = guard.closed
                        && guard.binance_queue.is_empty()
                        && guard.kraken_queue.is_empty()
                        && guard.binance_loss.count == 0
                        && guard.kraken_loss.count == 0
                        && frame_opt.is_none()
                        && b_loss.is_none()
                        && k_loss.is_none();
                    (frame_opt, b_loss, k_loss, done)
                };

                if let Some(loss) = b_loss {
                    write_loss_record(&mut sink, Venue::Binance, &loss)?;
                    persisted_loss_markers += 1;
                    binance_dropped += loss.0;
                    dropped_intervals.push((Venue::Binance, loss.1, loss.2));
                    unflushed += 1;
                }
                if let Some(loss) = k_loss {
                    write_loss_record(&mut sink, Venue::Kraken, &loss)?;
                    persisted_loss_markers += 1;
                    kraken_dropped += loss.0;
                    dropped_intervals.push((Venue::Kraken, loss.1, loss.2));
                    unflushed += 1;
                }

                if let Some(frame) = frame_opt {
                    let delay = match frame.venue {
                        Venue::Binance => binance_step_delay,
                        Venue::Kraken => kraken_step_delay,
                    };
                    if let Some(d) = delay {
                        std::thread::sleep(d);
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
                }

                if unflushed >= flush_batch
                    || (unflushed > 0 && last_flush.elapsed() >= flush_interval)
                {
                    sink.flush()?;
                    unflushed = 0;
                    last_flush = Instant::now();
                    periodic_flushes += 1;
                }

                if done {
                    break;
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
        })
        .map_err(RecorderError::Io)?;

    Ok((
        CaptureIngress {
            shared: Arc::clone(&shared),
            queue_capacity_per_venue,
            binance_seq: Arc::clone(&binance_seq),
            kraken_seq: Arc::clone(&kraken_seq),
        },
        CaptureHandle {
            shared,
            thread,
            binance_seq,
            kraken_seq,
        },
    ))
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
