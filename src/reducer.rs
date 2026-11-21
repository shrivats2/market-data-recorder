use std::cmp::Reverse;
use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use crate::adapter::{BorrowedVenueEvent, VenueEvent};
use crate::checkpoint::{CHECKPOINT_VERSION, ReplayCheckpoint, VenueBookCheckpoint};
use crate::tape::{BorrowedTapeRecord, TapeRecord};
use crate::types::{
    BookLevel, BookValidity, FixedPoint, Incident, InvalidReason, TopOfBook, Venue,
    hash_kraken_token,
};

const MAX_BINANCE_BUFFER: usize = 4096;
pub const MAX_BOOK_LEVELS_PER_SIDE: usize = 4096;

#[derive(Debug, Clone)]
pub struct OrderBook {
    pub bids: BTreeMap<Reverse<FixedPoint>, BookLevel>,
    pub asks: BTreeMap<FixedPoint, BookLevel>,
}

impl Default for OrderBook {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderBook {
    pub fn new() -> Self {
        Self {
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    pub fn apply_side_slice(&mut self, is_bid: bool, levels: &[BookLevel]) {
        for &lvl in levels {
            if lvl.qty.is_zero() {
                if is_bid {
                    self.bids.remove(&Reverse(lvl.price));
                } else {
                    self.asks.remove(&lvl.price);
                }
            } else if is_bid {
                self.bids.insert(Reverse(lvl.price), lvl);
            } else {
                self.asks.insert(lvl.price, lvl);
            }
        }
        self.trim_outer_levels();
    }

    pub fn trim_outer_levels(&mut self) {
        while self.bids.len() > MAX_BOOK_LEVELS_PER_SIDE {
            let _ = self.bids.pop_last();
        }
        while self.asks.len() > MAX_BOOK_LEVELS_PER_SIDE {
            let _ = self.asks.pop_last();
        }
    }

    pub fn apply_side_updates(&mut self, is_bid: bool, levels: Vec<BookLevel>) {
        self.apply_side_slice(is_bid, &levels);
    }

    pub fn top_of_book(&self) -> TopOfBook {
        let best_bid = self.bids.values().next();
        let best_ask = self.asks.values().next();
        TopOfBook {
            bid_price: best_bid.map(|l| l.price),
            bid_qty: best_bid.map(|l| l.qty),
            ask_price: best_ask.map(|l| l.price),
            ask_qty: best_ask.map(|l| l.qty),
        }
    }

    /// Zero-allocation Kraken WebSocket v2 CRC32 over top 10 asks (low->high) + top 10 bids (high->low).
    pub fn kraken_top10_crc32(&self) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        for lvl in self.asks.values().take(10) {
            hash_kraken_token(&mut hasher, lvl.price_token.as_bytes());
            hash_kraken_token(&mut hasher, lvl.qty_token.as_bytes());
        }
        for lvl in self.bids.values().take(10) {
            hash_kraken_token(&mut hasher, lvl.price_token.as_bytes());
            hash_kraken_token(&mut hasher, lvl.qty_token.as_bytes());
        }
        hasher.finalize()
    }

    pub fn to_vec_pair(&self) -> (Vec<BookLevel>, Vec<BookLevel>) {
        (
            self.bids.values().copied().collect(),
            self.asks.values().copied().collect(),
        )
    }

    pub fn from_vecs(bids: Vec<BookLevel>, asks: Vec<BookLevel>) -> Self {
        let mut book = Self::new();
        book.apply_side_updates(true, bids);
        book.apply_side_updates(false, asks);
        book
    }
}

#[derive(Clone, Copy)]
struct RecordMeta {
    capture_ordinal: u64,
    receipt_ns: u64,
    venue_time_ns: Option<u64>,
    raw_offset: u64,
    next_offset: u64,
    venue: Venue,
}

#[derive(Debug, Clone)]
struct BufferedDiff {
    first_update_id: u64,
    final_update_id: u64,
    bids: Vec<BookLevel>,
    asks: Vec<BookLevel>,
}

#[derive(Debug, Clone)]
pub struct BinanceBookState {
    pub book: OrderBook,
    pub validity: BookValidity,
    pub last_update_id: Option<u64>,
    pub awaiting_bridge_for_snapshot: Option<u64>,
    pub last_receipt_ns: Option<u64>,
    pub last_venue_time_ns: Option<u64>,
    pub last_ordinal: Option<u64>,
    pub duplicates_ignored: u64,
    buffered: Vec<BufferedDiff>,
    active_incident_idx: Option<usize>,
}

impl Default for BinanceBookState {
    fn default() -> Self {
        Self::new()
    }
}

impl BinanceBookState {
    pub fn new() -> Self {
        Self {
            book: OrderBook::new(),
            validity: BookValidity::Invalid {
                reason: InvalidReason::Uninitialized,
                since_ordinal: 0,
                raw_offset: 0,
            },
            last_update_id: None,
            awaiting_bridge_for_snapshot: None,
            last_receipt_ns: None,
            last_venue_time_ns: None,
            last_ordinal: None,
            duplicates_ignored: 0,
            buffered: Vec::new(),
            active_incident_idx: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct KrakenBookState {
    pub book: OrderBook,
    pub validity: BookValidity,
    pub last_checksum: Option<u32>,
    pub last_receipt_ns: Option<u64>,
    pub last_venue_time_ns: Option<u64>,
    pub last_ordinal: Option<u64>,
    pub duplicates_ignored: u64,
    active_incident_idx: Option<usize>,
}

impl Default for KrakenBookState {
    fn default() -> Self {
        Self::new()
    }
}

impl KrakenBookState {
    pub fn new() -> Self {
        Self {
            book: OrderBook::new(),
            validity: BookValidity::Invalid {
                reason: InvalidReason::Uninitialized,
                since_ordinal: 0,
                raw_offset: 0,
            },
            last_checksum: None,
            last_receipt_ns: None,
            last_venue_time_ns: None,
            last_ordinal: None,
            duplicates_ignored: 0,
            active_incident_idx: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DualVenueReducer {
    pub instrument: String,
    pub binance: BinanceBookState,
    pub kraken: KrakenBookState,
    pub incidents: Vec<Incident>,
    pub next_incident_id: u64,
    pub last_capture_ordinal: u64,
    pub last_receipt_ns: u64,
    pub last_raw_offset: u64,
}

impl DualVenueReducer {
    pub fn new(instrument: impl Into<String>) -> Self {
        Self {
            instrument: instrument.into(),
            binance: BinanceBookState::new(),
            kraken: KrakenBookState::new(),
            incidents: Vec::new(),
            next_incident_id: 1,
            last_capture_ordinal: 0,
            last_receipt_ns: 0,
            last_raw_offset: 0,
        }
    }

    pub fn from_checkpoint(ckpt: ReplayCheckpoint) -> Self {
        let mut r = Self::new(ckpt.instrument);
        r.last_capture_ordinal = ckpt.last_capture_ordinal;
        r.last_receipt_ns = ckpt.last_receipt_ns;
        r.last_raw_offset = ckpt.raw_offset;
        r.next_incident_id = ckpt.next_incident_id;
        r.incidents = ckpt.incidents;

        r.binance.book = OrderBook::from_vecs(ckpt.binance.bids, ckpt.binance.asks);
        r.binance.validity = ckpt.binance.validity;
        r.binance.last_update_id = ckpt.binance.last_update_id;
        r.binance.awaiting_bridge_for_snapshot = ckpt.binance.awaiting_bridge_for_snapshot;
        r.binance.last_receipt_ns = ckpt.binance.last_receipt_ns;
        r.binance.last_ordinal = ckpt.binance.last_ordinal;
        r.binance.duplicates_ignored = ckpt.binance.duplicates_ignored;
        r.binance.active_incident_idx = r
            .incidents
            .iter()
            .rposition(|i| i.venue == Venue::Binance && i.restored_ordinal.is_none());

        r.kraken.book = OrderBook::from_vecs(ckpt.kraken.bids, ckpt.kraken.asks);
        r.kraken.validity = ckpt.kraken.validity;
        r.kraken.last_checksum = ckpt.kraken.last_checksum;
        r.kraken.last_receipt_ns = ckpt.kraken.last_receipt_ns;
        r.kraken.last_ordinal = ckpt.kraken.last_ordinal;
        r.kraken.duplicates_ignored = ckpt.kraken.duplicates_ignored;
        r.kraken.active_incident_idx = r
            .incidents
            .iter()
            .rposition(|i| i.venue == Venue::Kraken && i.restored_ordinal.is_none());

        r
    }

    pub fn to_checkpoint(&self, raw_offset: u64) -> ReplayCheckpoint {
        self.to_checkpoint_with_segment(None, raw_offset)
    }

    pub fn to_checkpoint_with_segment(
        &self,
        segment_name: Option<String>,
        raw_offset: u64,
    ) -> ReplayCheckpoint {
        let (b_bids, b_asks) = self.binance.book.to_vec_pair();
        let (k_bids, k_asks) = self.kraken.book.to_vec_pair();
        ReplayCheckpoint {
            checkpoint_version: CHECKPOINT_VERSION,
            instrument: self.instrument.clone(),
            segment_name,
            raw_offset,
            last_capture_ordinal: self.last_capture_ordinal,
            last_receipt_ns: self.last_receipt_ns,
            canonical_hash: self.canonical_hash(),
            binance: VenueBookCheckpoint {
                bids: b_bids,
                asks: b_asks,
                validity: self.binance.validity.clone(),
                last_update_id: self.binance.last_update_id,
                awaiting_bridge_for_snapshot: self.binance.awaiting_bridge_for_snapshot,
                last_checksum: None,
                last_receipt_ns: self.binance.last_receipt_ns,
                last_ordinal: self.binance.last_ordinal,
                duplicates_ignored: self.binance.duplicates_ignored,
            },
            kraken: VenueBookCheckpoint {
                bids: k_bids,
                asks: k_asks,
                validity: self.kraken.validity.clone(),
                last_update_id: None,
                awaiting_bridge_for_snapshot: None,
                last_checksum: self.kraken.last_checksum,
                last_receipt_ns: self.kraken.last_receipt_ns,
                last_ordinal: self.kraken.last_ordinal,
                duplicates_ignored: self.kraken.duplicates_ignored,
            },
            incidents: self.incidents.clone(),
            next_incident_id: self.next_incident_id,
        }
    }

    #[inline]
    fn touch_record(&mut self, meta: &RecordMeta) {
        self.last_capture_ordinal = meta.capture_ordinal;
        self.last_receipt_ns = meta.receipt_ns;
        self.last_raw_offset = meta.next_offset;
    }

    pub fn apply_event(&mut self, record: &TapeRecord, event: VenueEvent) {
        let meta = RecordMeta {
            capture_ordinal: record.capture_ordinal,
            receipt_ns: record.receipt_ns,
            venue_time_ns: record.venue_time_ns,
            raw_offset: record.raw_offset,
            next_offset: record.next_offset,
            venue: record.venue,
        };
        self.touch_record(&meta);
        match event {
            VenueEvent::BinanceSnapshot {
                last_update_id,
                bids,
                asks,
            } => {
                self.apply_binance_snapshot(&meta, last_update_id, &bids, &asks);
            }
            VenueEvent::BinanceDiff {
                first_update_id,
                final_update_id,
                bids,
                asks,
                ..
            } => {
                self.apply_binance_diff(&meta, first_update_id, final_update_id, &bids, &asks);
            }
            VenueEvent::KrakenBook {
                is_snapshot,
                bids,
                asks,
                checksum,
            } => {
                self.apply_kraken_book(&meta, is_snapshot, &bids, &asks, checksum);
            }
            VenueEvent::MarketTrade { .. } => {}
            VenueEvent::IngestionLoss {
                dropped_count,
                first_ordinal,
                last_ordinal,
            } => {
                self.apply_ingestion_loss(&meta, dropped_count, first_ordinal, last_ordinal);
            }
        }
    }

    /// Zero-allocation apply operating directly on borrowed slices from `decode_record_with_scratch`.
    pub fn apply_borrowed_event(
        &mut self,
        record: &BorrowedTapeRecord<'_>,
        event: BorrowedVenueEvent<'_>,
    ) {
        let meta = RecordMeta {
            capture_ordinal: record.capture_ordinal,
            receipt_ns: record.receipt_ns,
            venue_time_ns: record.venue_time_ns,
            raw_offset: record.raw_offset,
            next_offset: record.next_offset,
            venue: record.venue,
        };
        self.touch_record(&meta);
        match event {
            BorrowedVenueEvent::BinanceSnapshot {
                last_update_id,
                bids,
                asks,
            } => {
                self.apply_binance_snapshot(&meta, last_update_id, bids, asks);
            }
            BorrowedVenueEvent::BinanceDiff {
                first_update_id,
                final_update_id,
                bids,
                asks,
                ..
            } => {
                self.apply_binance_diff(&meta, first_update_id, final_update_id, bids, asks);
            }
            BorrowedVenueEvent::KrakenBook {
                is_snapshot,
                bids,
                asks,
                checksum,
                ..
            } => {
                self.apply_kraken_book(&meta, is_snapshot, bids, asks, checksum);
            }
            BorrowedVenueEvent::MarketTrade { .. } => {}
            BorrowedVenueEvent::IngestionLoss {
                dropped_count,
                first_ordinal,
                last_ordinal,
            } => {
                self.apply_ingestion_loss(&meta, dropped_count, first_ordinal, last_ordinal);
            }
        }
    }

    fn apply_ingestion_loss(
        &mut self,
        meta: &RecordMeta,
        dropped_count: u64,
        first_ordinal: u64,
        last_ordinal: u64,
    ) {
        let reason = InvalidReason::IngestionOverflow {
            dropped_count,
            first_ordinal,
            last_ordinal,
        };
        match meta.venue {
            Venue::Binance => self.mark_binance_invalid(meta, reason),
            Venue::Kraken => self.mark_kraken_invalid(meta, reason),
        }
    }

    fn mark_binance_invalid(&mut self, record: &RecordMeta, reason: InvalidReason) {
        self.binance.validity = BookValidity::Invalid {
            reason: reason.clone(),
            since_ordinal: record.capture_ordinal,
            raw_offset: record.raw_offset,
        };
        if self.binance.active_incident_idx.is_none() {
            let id = self.next_incident_id;
            self.next_incident_id += 1;
            self.incidents.push(Incident {
                id,
                venue: Venue::Binance,
                instrument: self.instrument.clone(),
                reason,
                detected_ordinal: record.capture_ordinal,
                detected_receipt_ns: record.receipt_ns,
                detected_raw_offset: record.raw_offset,
                restored_ordinal: None,
                restored_receipt_ns: None,
                restored_raw_offset: None,
            });
            self.binance.active_incident_idx = Some(self.incidents.len() - 1);
        }
    }

    fn close_binance_incident(&mut self, record: &RecordMeta) {
        if let Some(idx) = self.binance.active_incident_idx.take()
            && let Some(inc) = self.incidents.get_mut(idx)
        {
            inc.restored_ordinal = Some(record.capture_ordinal);
            inc.restored_receipt_ns = Some(record.receipt_ns);
            inc.restored_raw_offset = Some(record.raw_offset);
        }
    }

    fn mark_kraken_invalid(&mut self, record: &RecordMeta, reason: InvalidReason) {
        self.kraken.validity = BookValidity::Invalid {
            reason: reason.clone(),
            since_ordinal: record.capture_ordinal,
            raw_offset: record.raw_offset,
        };
        if self.kraken.active_incident_idx.is_none() {
            let id = self.next_incident_id;
            self.next_incident_id += 1;
            self.incidents.push(Incident {
                id,
                venue: Venue::Kraken,
                instrument: self.instrument.clone(),
                reason,
                detected_ordinal: record.capture_ordinal,
                detected_receipt_ns: record.receipt_ns,
                detected_raw_offset: record.raw_offset,
                restored_ordinal: None,
                restored_receipt_ns: None,
                restored_raw_offset: None,
            });
            self.kraken.active_incident_idx = Some(self.incidents.len() - 1);
        }
    }

    fn close_kraken_incident(&mut self, record: &RecordMeta) {
        if let Some(idx) = self.kraken.active_incident_idx.take()
            && let Some(inc) = self.incidents.get_mut(idx)
        {
            inc.restored_ordinal = Some(record.capture_ordinal);
            inc.restored_receipt_ns = Some(record.receipt_ns);
            inc.restored_raw_offset = Some(record.raw_offset);
        }
    }

    fn apply_binance_snapshot(
        &mut self,
        record: &RecordMeta,
        snapshot_id: u64,
        bids: &[BookLevel],
        asks: &[BookLevel],
    ) {
        self.binance.book.clear();
        self.binance.book.apply_side_slice(true, bids);
        self.binance.book.apply_side_slice(false, asks);
        self.binance.last_update_id = Some(snapshot_id);
        self.binance.last_receipt_ns = Some(record.receipt_ns);
        if let Some(vt) = record.venue_time_ns {
            self.binance.last_venue_time_ns = Some(vt);
        }
        self.binance.last_ordinal = Some(record.capture_ordinal);
        self.binance.awaiting_bridge_for_snapshot = Some(snapshot_id);

        // Drain buffered updates according to Binance Spot bridging rule:
        // drop u <= snapshot_id; first bridge must satisfy U <= snapshot_id + 1 <= u.
        let buffered = std::mem::take(&mut self.binance.buffered);
        if buffered.is_empty() {
            if self.binance.active_incident_idx.is_none() {
                self.binance.validity = BookValidity::Valid;
                self.check_binance_not_crossed(record);
            }
            return;
        }

        let mut bridged = false;
        for diff in buffered {
            if !bridged {
                if diff.final_update_id <= snapshot_id {
                    self.binance.duplicates_ignored += 1;
                    continue;
                }
                if diff.first_update_id <= snapshot_id + 1 && diff.final_update_id > snapshot_id {
                    bridged = true;
                    self.binance.awaiting_bridge_for_snapshot = None;
                    self.binance.book.apply_side_slice(true, &diff.bids);
                    self.binance.book.apply_side_slice(false, &diff.asks);
                    self.binance.last_update_id = Some(diff.final_update_id);
                    self.binance.last_receipt_ns = Some(record.receipt_ns);
                    self.binance.last_ordinal = Some(record.capture_ordinal);
                    self.binance.validity = BookValidity::Valid;
                    self.close_binance_incident(record);
                    self.check_binance_not_crossed(record);
                } else {
                    self.binance.awaiting_bridge_for_snapshot = None;
                    self.mark_binance_invalid(
                        record,
                        InvalidReason::SequenceGap {
                            expected_next: snapshot_id + 1,
                            got_first: diff.first_update_id,
                        },
                    );
                    break;
                }
            } else {
                self.apply_continuous_binance_diff(
                    record,
                    diff.first_update_id,
                    diff.final_update_id,
                    &diff.bids,
                    &diff.asks,
                );
                if matches!(self.binance.validity, BookValidity::Invalid { .. }) {
                    break;
                }
            }
        }
    }

    fn apply_binance_diff(
        &mut self,
        record: &RecordMeta,
        first_u: u64,
        final_u: u64,
        bids: &[BookLevel],
        asks: &[BookLevel],
    ) {
        // Case 1: waiting for initial snapshot or fresh recovery snapshot
        if self.binance.last_update_id.is_none()
            || (matches!(self.binance.validity, BookValidity::Invalid { .. })
                && self.binance.awaiting_bridge_for_snapshot.is_none())
        {
            if self.binance.buffered.len() < MAX_BINANCE_BUFFER {
                self.binance.buffered.push(BufferedDiff {
                    first_update_id: first_u,
                    final_update_id: final_u,
                    bids: bids.to_vec(),
                    asks: asks.to_vec(),
                });
            }
            return;
        }

        // Case 2: snapshot loaded and waiting for bridging diff (U <= snap + 1 <= u)
        if let Some(snap_id) = self.binance.awaiting_bridge_for_snapshot {
            if final_u <= snap_id {
                self.binance.duplicates_ignored += 1;
                return;
            }
            if first_u <= snap_id + 1 && final_u > snap_id {
                self.binance.awaiting_bridge_for_snapshot = None;
                self.binance.book.apply_side_slice(true, bids);
                self.binance.book.apply_side_slice(false, asks);
                self.binance.last_update_id = Some(final_u);
                self.binance.last_receipt_ns = Some(record.receipt_ns);
                if let Some(vt) = record.venue_time_ns {
                    self.binance.last_venue_time_ns = Some(vt);
                }
                self.binance.last_ordinal = Some(record.capture_ordinal);
                self.binance.validity = BookValidity::Valid;
                self.close_binance_incident(record);
                self.check_binance_not_crossed(record);
                return;
            } else {
                self.binance.awaiting_bridge_for_snapshot = None;
                self.mark_binance_invalid(
                    record,
                    InvalidReason::SequenceGap {
                        expected_next: snap_id + 1,
                        got_first: first_u,
                    },
                );
                return;
            }
        }

        // Case 3: normal synchronized continuous stream
        self.apply_continuous_binance_diff(record, first_u, final_u, bids, asks);
    }

    fn apply_continuous_binance_diff(
        &mut self,
        record: &RecordMeta,
        first_u: u64,
        final_u: u64,
        bids: &[BookLevel],
        asks: &[BookLevel],
    ) {
        let local_u = self.binance.last_update_id.unwrap_or(0);
        if final_u <= local_u {
            self.binance.duplicates_ignored += 1;
            return;
        }
        let expected_next = local_u + 1;
        if first_u > expected_next {
            self.mark_binance_invalid(
                record,
                InvalidReason::SequenceGap {
                    expected_next,
                    got_first: first_u,
                },
            );
            return;
        }

        self.binance.book.apply_side_slice(true, bids);
        self.binance.book.apply_side_slice(false, asks);
        self.binance.last_update_id = Some(final_u);
        self.binance.last_receipt_ns = Some(record.receipt_ns);
        if let Some(vt) = record.venue_time_ns {
            self.binance.last_venue_time_ns = Some(vt);
        }
        self.binance.last_ordinal = Some(record.capture_ordinal);
        self.check_binance_not_crossed(record);
    }

    fn apply_kraken_book(
        &mut self,
        record: &RecordMeta,
        is_snapshot: bool,
        bids: &[BookLevel],
        asks: &[BookLevel],
        checksum: u32,
    ) {
        if is_snapshot {
            self.kraken.book.clear();
            self.kraken.book.apply_side_slice(true, bids);
            self.kraken.book.apply_side_slice(false, asks);
            let actual = self.kraken.book.kraken_top10_crc32();
            self.kraken.last_checksum = Some(checksum);
            self.kraken.last_receipt_ns = Some(record.receipt_ns);
            if let Some(vt) = record.venue_time_ns {
                self.kraken.last_venue_time_ns = Some(vt);
            }
            self.kraken.last_ordinal = Some(record.capture_ordinal);
            if actual == checksum {
                self.kraken.validity = BookValidity::Valid;
                self.close_kraken_incident(record);
                self.check_kraken_not_crossed(record);
            } else {
                self.mark_kraken_invalid(
                    record,
                    InvalidReason::ChecksumMismatch {
                        expected: checksum,
                        actual,
                    },
                );
            }
            return;
        }

        // Incremental Kraken update: ignore if currently invalid until fresh snapshot restores book
        if matches!(self.kraken.validity, BookValidity::Invalid { .. }) {
            return;
        }

        // Apply ALL updates in the message before validating CRC32
        self.kraken.book.apply_side_slice(true, bids);
        self.kraken.book.apply_side_slice(false, asks);
        let actual = self.kraken.book.kraken_top10_crc32();
        self.kraken.last_checksum = Some(checksum);
        self.kraken.last_receipt_ns = Some(record.receipt_ns);
        if let Some(vt) = record.venue_time_ns {
            self.kraken.last_venue_time_ns = Some(vt);
        }
        self.kraken.last_ordinal = Some(record.capture_ordinal);

        if actual != checksum {
            self.mark_kraken_invalid(
                record,
                InvalidReason::ChecksumMismatch {
                    expected: checksum,
                    actual,
                },
            );
        } else {
            self.check_kraken_not_crossed(record);
        }
    }

    fn check_binance_not_crossed(&mut self, record: &RecordMeta) {
        let top = self.binance.book.top_of_book();
        if let (Some(bid), Some(ask)) = (top.bid_price, top.ask_price)
            && bid >= ask
        {
            self.mark_binance_invalid(
                record,
                InvalidReason::CrossedBook {
                    best_bid: bid,
                    best_ask: ask,
                },
            );
        }
    }

    fn check_kraken_not_crossed(&mut self, record: &RecordMeta) {
        let top = self.kraken.book.top_of_book();
        if let (Some(bid), Some(ask)) = (top.bid_price, top.ask_price)
            && bid >= ask
        {
            self.mark_kraken_invalid(
                record,
                InvalidReason::CrossedBook {
                    best_bid: bid,
                    best_ask: ask,
                },
            );
        }
    }

    pub fn canonical_hash(&self) -> String {
        let mut h = Sha256::new();
        h.update(self.instrument.as_bytes());
        hash_venue_book(
            &mut h,
            Venue::Binance,
            &self.binance.book,
            &self.binance.validity,
        );
        hash_venue_book(
            &mut h,
            Venue::Kraken,
            &self.kraken.book,
            &self.kraken.validity,
        );
        for inc in &self.incidents {
            h.update(inc.id.to_le_bytes());
            h.update([inc.venue as u8]);
            h.update(inc.detected_ordinal.to_le_bytes());
            if let Some(r) = inc.restored_ordinal {
                h.update(r.to_le_bytes());
            }
        }
        format!("{:x}", h.finalize())
    }

    pub fn canonical_books_digest(&self) -> String {
        let mut h = Sha256::new();
        hash_venue_book(
            &mut h,
            Venue::Binance,
            &self.binance.book,
            &self.binance.validity,
        );
        hash_venue_book(
            &mut h,
            Venue::Kraken,
            &self.kraken.book,
            &self.kraken.validity,
        );
        format!("{:x}", h.finalize())
    }
}

fn hash_venue_book(h: &mut Sha256, venue: Venue, book: &OrderBook, validity: &BookValidity) {
    h.update([venue as u8]);
    let valid_flag = matches!(validity, BookValidity::Valid) as u8;
    h.update([valid_flag]);
    for lvl in book.bids.values() {
        h.update(b"B");
        h.update(lvl.price.raw_scaled().to_le_bytes());
        h.update(lvl.qty.raw_scaled().to_le_bytes());
    }
    for lvl in book.asks.values() {
        h.update(b"A");
        h.update(lvl.price.raw_scaled().to_le_bytes());
        h.update(lvl.qty.raw_scaled().to_le_bytes());
    }
}
