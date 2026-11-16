use sha2::{Digest, Sha256};

use crate::adapter::VenueEvent;
use crate::types::{BookLevel, FixedPoint, TopOfBook, Venue};

/// Independent, deliberately simple sorted-Vec reference book builder for cross-checking
/// the production BTreeMap reducer at trusted checkpoints.
#[derive(Debug, Default)]
pub struct SlowReferenceBook {
    pub bids: Vec<BookLevel>, // kept sorted descending by FixedPoint price
    pub asks: Vec<BookLevel>, // kept sorted ascending by FixedPoint price
    pub last_update_id: Option<u64>,
    pub awaiting_bridge: Option<u64>,
    pub valid: bool,
    buffered: Vec<(u64, u64, Vec<BookLevel>, Vec<BookLevel>)>,
}

impl SlowReferenceBook {
    fn apply_updates(&mut self, is_bid: bool, updates: Vec<BookLevel>) {
        let target = if is_bid {
            &mut self.bids
        } else {
            &mut self.asks
        };
        for u in updates {
            target.retain(|x| x.price != u.price);
            if !u.qty.is_zero() {
                target.push(u);
            }
        }
        if is_bid {
            target.sort_by_key(|a| std::cmp::Reverse(a.price));
        } else {
            target.sort_by_key(|a| a.price);
        }
    }

    pub fn top_of_book(&self) -> TopOfBook {
        TopOfBook {
            bid_price: self.bids.first().map(|l| l.price),
            bid_qty: self.bids.first().map(|l| l.qty),
            ask_price: self.asks.first().map(|l| l.price),
            ask_qty: self.asks.first().map(|l| l.qty),
        }
    }
}

#[derive(Debug, Default)]
pub struct SlowReferenceOracle {
    pub binance: SlowReferenceBook,
    pub kraken: SlowReferenceBook,
}

impl SlowReferenceOracle {
    pub fn apply(&mut self, event: VenueEvent) {
        match event {
            VenueEvent::BinanceSnapshot {
                last_update_id,
                bids,
                asks,
            } => {
                self.binance.bids.clear();
                self.binance.asks.clear();
                self.binance.apply_updates(true, bids);
                self.binance.apply_updates(false, asks);
                self.binance.last_update_id = Some(last_update_id);
                self.binance.awaiting_bridge = Some(last_update_id);
                let buffered = std::mem::take(&mut self.binance.buffered);
                if buffered.is_empty() {
                    if !self.binance.valid {
                        // Initial clean snapshot
                        self.binance.valid = true;
                    }
                    return;
                }
                let mut bridged = false;
                for (u_first, u_final, b, a) in buffered {
                    if !bridged {
                        if u_final <= last_update_id {
                            continue;
                        }
                        if u_first <= last_update_id + 1 && u_final > last_update_id {
                            bridged = true;
                            self.binance.awaiting_bridge = None;
                            self.binance.apply_updates(true, b);
                            self.binance.apply_updates(false, a);
                            self.binance.last_update_id = Some(u_final);
                            self.binance.valid = true;
                        } else {
                            self.binance.awaiting_bridge = None;
                            self.binance.valid = false;
                            break;
                        }
                    } else {
                        let cur = self.binance.last_update_id.unwrap_or(0);
                        if u_final <= cur {
                            continue;
                        }
                        if u_first > cur + 1 {
                            self.binance.valid = false;
                            break;
                        }
                        self.binance.apply_updates(true, b);
                        self.binance.apply_updates(false, a);
                        self.binance.last_update_id = Some(u_final);
                    }
                }
            }
            VenueEvent::BinanceDiff {
                first_update_id,
                final_update_id,
                bids,
                asks,
                ..
            } => {
                if self.binance.last_update_id.is_none()
                    || (!self.binance.valid && self.binance.awaiting_bridge.is_none())
                {
                    self.binance
                        .buffered
                        .push((first_update_id, final_update_id, bids, asks));
                    return;
                }
                if let Some(snap_id) = self.binance.awaiting_bridge {
                    if final_update_id <= snap_id {
                        return;
                    }
                    if first_update_id <= snap_id + 1 && final_update_id > snap_id {
                        self.binance.awaiting_bridge = None;
                        self.binance.apply_updates(true, bids);
                        self.binance.apply_updates(false, asks);
                        self.binance.last_update_id = Some(final_update_id);
                        self.binance.valid = true;
                    } else {
                        self.binance.awaiting_bridge = None;
                        self.binance.valid = false;
                    }
                    return;
                }
                let cur = self.binance.last_update_id.unwrap_or(0);
                if final_update_id <= cur {
                    return;
                }
                if first_update_id > cur + 1 {
                    self.binance.valid = false;
                    return;
                }
                self.binance.apply_updates(true, bids);
                self.binance.apply_updates(false, asks);
                self.binance.last_update_id = Some(final_update_id);
                let top = self.binance.top_of_book();
                if let (Some(b), Some(a)) = (top.bid_price, top.ask_price)
                    && b >= a
                {
                    self.binance.valid = false;
                }
            }
            VenueEvent::KrakenBook {
                is_snapshot,
                bids,
                asks,
                checksum,
            } => {
                if is_snapshot {
                    self.kraken.bids.clear();
                    self.kraken.asks.clear();
                    self.kraken.apply_updates(true, bids);
                    self.kraken.apply_updates(false, asks);
                    self.kraken.valid = compute_slow_kraken_crc32(&self.kraken) == checksum;
                    let top = self.kraken.top_of_book();
                    if let (Some(b), Some(a)) = (top.bid_price, top.ask_price)
                        && b >= a
                    {
                        self.kraken.valid = false;
                    }
                    return;
                }
                if !self.kraken.valid {
                    return;
                }
                self.kraken.apply_updates(true, bids);
                self.kraken.apply_updates(false, asks);
                if compute_slow_kraken_crc32(&self.kraken) != checksum {
                    self.kraken.valid = false;
                } else {
                    let top = self.kraken.top_of_book();
                    if let (Some(b), Some(a)) = (top.bid_price, top.ask_price)
                        && b >= a
                    {
                        self.kraken.valid = false;
                    }
                }
            }
            VenueEvent::MarketTrade { .. } => {}
            VenueEvent::IngestionLoss { .. } => {
                self.binance.valid = false;
                self.kraken.valid = false;
            }
        }
    }

    pub fn apply_for_venue(&mut self, venue: Venue, event: VenueEvent) {
        if let VenueEvent::IngestionLoss { .. } = event {
            match venue {
                Venue::Binance => self.binance.valid = false,
                Venue::Kraken => self.kraken.valid = false,
            }
        } else {
            self.apply(event);
        }
    }

    pub fn canonical_books_digest(&self) -> String {
        let mut h = Sha256::new();
        for (venue, book) in [
            (Venue::Binance, &self.binance),
            (Venue::Kraken, &self.kraken),
        ] {
            h.update([venue as u8, book.valid as u8]);
            for lvl in &book.bids {
                h.update(b"B");
                h.update(lvl.price.raw_scaled().to_le_bytes());
                h.update(lvl.qty.raw_scaled().to_le_bytes());
            }
            for lvl in &book.asks {
                h.update(b"A");
                h.update(lvl.price.raw_scaled().to_le_bytes());
                h.update(lvl.qty.raw_scaled().to_le_bytes());
            }
        }
        format!("{:x}", h.finalize())
    }
}

fn compute_slow_kraken_crc32(book: &SlowReferenceBook) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    for lvl in book.asks.iter().take(10) {
        crate::types::hash_kraken_token(&mut hasher, lvl.price_token.as_bytes());
        crate::types::hash_kraken_token(&mut hasher, lvl.qty_token.as_bytes());
    }
    for lvl in book.bids.iter().take(10) {
        crate::types::hash_kraken_token(&mut hasher, lvl.price_token.as_bytes());
        crate::types::hash_kraken_token(&mut hasher, lvl.qty_token.as_bytes());
    }
    hasher.finalize()
}

pub fn levels_match(a: &[BookLevel], b: &[BookLevel]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .all(|(x, y)| x.price == y.price && x.qty == y.qty)
}

pub fn canonical_price_eq(a: Option<FixedPoint>, b: Option<FixedPoint>) -> bool {
    a == b
}
