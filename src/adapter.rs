use std::fmt;
use std::fmt::Write as _;

use serde::de::{DeserializeSeed, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::error::RecorderError;
use crate::types::{BookLevel, Channel, CompactToken, FixedPoint, Venue, parse_rfc3339_ns};

/// Reusable scratch buffers allowing zero-allocation JSON decoding of order-book updates and trades.
#[derive(Debug, Default)]
pub struct AdapterScratch {
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub trade_id_buf: String,
}

impl AdapterScratch {
    pub fn new() -> Self {
        Self {
            bids: Vec::with_capacity(64),
            asks: Vec::with_capacity(64),
            trade_id_buf: String::with_capacity(32),
        }
    }
}

/// Zero-allocation borrowed decoded event referencing `AdapterScratch` buffers.
#[derive(Debug, Clone, Copy)]
pub enum BorrowedVenueEvent<'a> {
    BinanceSnapshot {
        last_update_id: u64,
        bids: &'a [BookLevel],
        asks: &'a [BookLevel],
    },
    BinanceDiff {
        event_time_ms: Option<u64>,
        first_update_id: u64,
        final_update_id: u64,
        bids: &'a [BookLevel],
        asks: &'a [BookLevel],
    },
    KrakenBook {
        symbol: Option<&'a str>,
        is_snapshot: bool,
        bids: &'a [BookLevel],
        asks: &'a [BookLevel],
        checksum: u32,
    },
    MarketTrade {
        trade_id: &'a str,
        price: FixedPoint,
        qty: FixedPoint,
        aggressor_sell: bool,
        event_time_ms: u64,
    },
    IngestionLoss {
        dropped_count: u64,
        first_ordinal: u64,
        last_ordinal: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VenueEvent {
    BinanceSnapshot {
        last_update_id: u64,
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
    },
    BinanceDiff {
        event_time_ms: Option<u64>,
        first_update_id: u64,
        final_update_id: u64,
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
    },
    KrakenBook {
        is_snapshot: bool,
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
        checksum: u32,
    },
    MarketTrade {
        trade_id: String,
        price: FixedPoint,
        qty: FixedPoint,
        aggressor_sell: bool,
        event_time_ms: u64,
    },
    IngestionLoss {
        dropped_count: u64,
        first_ordinal: u64,
        last_ordinal: u64,
    },
}

#[derive(Debug, Deserialize)]
struct RawBinanceSnapshot<'a> {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    #[serde(borrow)]
    bids: Vec<[&'a RawValue; 2]>,
    #[serde(borrow)]
    asks: Vec<[&'a RawValue; 2]>,
}

#[derive(Debug, Deserialize)]
struct RawBinanceDiff<'a> {
    #[serde(rename = "E")]
    event_time_ms: Option<u64>,
    #[serde(rename = "U")]
    first_update_id: u64,
    #[serde(rename = "u")]
    final_update_id: u64,
    #[serde(borrow)]
    b: Vec<[&'a RawValue; 2]>,
    #[serde(borrow)]
    a: Vec<[&'a RawValue; 2]>,
}

#[derive(Debug, Deserialize)]
struct RawBinanceTrade<'a> {
    #[serde(rename = "t")]
    trade_id: u64,
    #[serde(rename = "T")]
    trade_time_ms: Option<u64>,
    #[serde(rename = "E")]
    event_time_ms: Option<u64>,
    #[serde(borrow, rename = "p")]
    price: &'a RawValue,
    #[serde(borrow, rename = "q")]
    qty: &'a RawValue,
    #[serde(rename = "m")]
    is_buyer_maker: bool,
}

#[derive(Debug, Deserialize)]
struct RawKrakenEnvelope<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow, rename = "type")]
    msg_type: &'a str,
    #[serde(borrow)]
    data: Vec<RawKrakenBookData<'a>>,
}

#[derive(Debug, Deserialize)]
struct RawKrakenBookData<'a> {
    #[serde(borrow, default)]
    symbol: Option<&'a str>,
    #[serde(borrow)]
    bids: Option<Vec<RawKrakenLevel<'a>>>,
    #[serde(borrow)]
    asks: Option<Vec<RawKrakenLevel<'a>>>,
    checksum: u32,
}

#[derive(Debug, Deserialize)]
struct RawKrakenLevel<'a> {
    #[serde(borrow)]
    price: &'a RawValue,
    #[serde(borrow)]
    qty: &'a RawValue,
}

#[derive(Debug, Deserialize)]
struct RawKrakenTradeEnvelope<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow)]
    data: Vec<RawKrakenTradeItem<'a>>,
}

#[derive(Debug, Deserialize)]
struct RawKrakenTradeItem<'a> {
    #[serde(borrow, default)]
    symbol: Option<&'a str>,
    #[serde(borrow)]
    price: &'a RawValue,
    #[serde(borrow)]
    qty: &'a RawValue,
    #[serde(borrow)]
    side: &'a str,
    trade_id: u64,
    timestamp_ms: Option<u64>,
    #[serde(borrow)]
    timestamp: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
struct RawIngestionLoss {
    dropped_count: u64,
    first_ordinal: u64,
    last_ordinal: u64,
}

#[inline]
fn extract_token_slice<'a>(
    raw: &'a RawValue,
    venue: &'static str,
) -> Result<&'a str, RecorderError> {
    let s = raw.get().trim();
    let unquoted = if s.starts_with('"') && s.ends_with('"') && s.len() >= 2 {
        &s[1..s.len() - 1]
    } else {
        s
    };
    if unquoted.is_empty() {
        return Err(RecorderError::AdapterParse {
            venue,
            message: "empty decimal token".into(),
        });
    }
    Ok(unquoted)
}

fn parse_pair_levels(
    raw_levels: &[[&RawValue; 2]],
    venue: &'static str,
) -> Result<Vec<BookLevel>, RecorderError> {
    let mut out = Vec::with_capacity(raw_levels.len());
    for pair in raw_levels {
        let p_slice = extract_token_slice(pair[0], venue)?;
        let q_slice = extract_token_slice(pair[1], venue)?;
        let price_token = CompactToken::from_str_token(p_slice)?;
        let qty_token = CompactToken::from_str_token(q_slice)?;
        let price = FixedPoint::parse(p_slice)?;
        let qty = FixedPoint::parse(q_slice)?;
        out.push(BookLevel {
            price,
            price_token,
            qty,
            qty_token,
        });
    }
    Ok(out)
}

fn parse_kraken_levels(raw_levels: &[RawKrakenLevel<'_>]) -> Result<Vec<BookLevel>, RecorderError> {
    let mut out = Vec::with_capacity(raw_levels.len());
    for lvl in raw_levels {
        let p_slice = extract_token_slice(lvl.price, "kraken")?;
        let q_slice = extract_token_slice(lvl.qty, "kraken")?;
        let price_token = CompactToken::from_str_token(p_slice)?;
        let qty_token = CompactToken::from_str_token(q_slice)?;
        let price = FixedPoint::parse(p_slice)?;
        let qty = FixedPoint::parse(q_slice)?;
        out.push(BookLevel {
            price,
            price_token,
            qty,
            qty_token,
        });
    }
    Ok(out)
}

/// Decodes all events contained in a captured payload (supports batched Kraken `data[]` items
/// and extracts RFC3339 trade timestamps when `timestamp_ms` is absent).
pub fn decode_record_events(
    venue: Venue,
    channel: Channel,
    raw_bytes: &[u8],
) -> Result<Vec<VenueEvent>, RecorderError> {
    match (venue, channel) {
        (Venue::Binance, Channel::BinanceSnapshot) => {
            let parsed: RawBinanceSnapshot<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "binance",
                    message: e.to_string(),
                })?;
            Ok(vec![VenueEvent::BinanceSnapshot {
                last_update_id: parsed.last_update_id,
                bids: parse_pair_levels(&parsed.bids, "binance")?,
                asks: parse_pair_levels(&parsed.asks, "binance")?,
            }])
        }
        (Venue::Binance, Channel::BinanceDiff) => {
            let parsed: RawBinanceDiff<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "binance",
                    message: e.to_string(),
                })?;
            if parsed.final_update_id < parsed.first_update_id {
                return Err(RecorderError::AdapterParse {
                    venue: "binance",
                    message: format!(
                        "diff u ({}) < U ({})",
                        parsed.final_update_id, parsed.first_update_id
                    ),
                });
            }
            Ok(vec![VenueEvent::BinanceDiff {
                event_time_ms: parsed.event_time_ms,
                first_update_id: parsed.first_update_id,
                final_update_id: parsed.final_update_id,
                bids: parse_pair_levels(&parsed.b, "binance")?,
                asks: parse_pair_levels(&parsed.a, "binance")?,
            }])
        }
        (Venue::Binance, Channel::BinanceTrade) => {
            let parsed: RawBinanceTrade<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "binance",
                    message: e.to_string(),
                })?;
            let price = FixedPoint::parse(extract_token_slice(parsed.price, "binance")?)?;
            let qty = FixedPoint::parse(extract_token_slice(parsed.qty, "binance")?)?;
            Ok(vec![VenueEvent::MarketTrade {
                trade_id: format!("BN-TRD-{}", parsed.trade_id),
                price,
                qty,
                aggressor_sell: parsed.is_buyer_maker,
                event_time_ms: parsed.trade_time_ms.or(parsed.event_time_ms).unwrap_or(0),
            }])
        }
        (Venue::Kraken, Channel::KrakenBook) => {
            let parsed: RawKrakenEnvelope<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "kraken",
                    message: e.to_string(),
                })?;
            if parsed.channel != "book" {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: format!("unexpected channel '{}'", parsed.channel),
                });
            }
            if parsed.data.is_empty() {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: "missing book data item".into(),
                });
            }
            if parsed.msg_type != "snapshot" && parsed.msg_type != "update" {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: format!("unexpected book message type '{}'", parsed.msg_type),
                });
            }
            let is_snapshot = parsed.msg_type == "snapshot";
            let mut out = Vec::with_capacity(parsed.data.len());
            for data in parsed.data {
                let _ = data.symbol;
                out.push(VenueEvent::KrakenBook {
                    is_snapshot,
                    bids: parse_kraken_levels(data.bids.as_deref().unwrap_or(&[]))?,
                    asks: parse_kraken_levels(data.asks.as_deref().unwrap_or(&[]))?,
                    checksum: data.checksum,
                });
            }
            Ok(out)
        }
        (Venue::Kraken, Channel::KrakenTrade) => {
            let parsed: RawKrakenTradeEnvelope<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "kraken",
                    message: e.to_string(),
                })?;
            if parsed.channel != "trade" {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: format!("unexpected channel '{}'", parsed.channel),
                });
            }
            if parsed.data.is_empty() {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: "missing trade item".into(),
                });
            }
            let mut out = Vec::with_capacity(parsed.data.len());
            for data in parsed.data {
                let price = FixedPoint::parse(extract_token_slice(data.price, "kraken")?)?;
                let qty = FixedPoint::parse(extract_token_slice(data.qty, "kraken")?)?;
                let event_time_ms = data
                    .timestamp_ms
                    .or_else(|| {
                        data.timestamp
                            .and_then(parse_rfc3339_ns)
                            .map(|ns| ns / 1_000_000)
                    })
                    .unwrap_or(0);
                let _ = data.symbol;
                out.push(VenueEvent::MarketTrade {
                    trade_id: format!("KR-TRD-{}", data.trade_id),
                    price,
                    qty,
                    aggressor_sell: data.side == "sell",
                    event_time_ms,
                });
            }
            Ok(out)
        }
        (_, Channel::IngestionLoss) => {
            let loss: RawIngestionLoss = serde_json::from_slice(raw_bytes)?;
            Ok(vec![VenueEvent::IngestionLoss {
                dropped_count: loss.dropped_count,
                first_ordinal: loss.first_ordinal,
                last_ordinal: loss.last_ordinal,
            }])
        }
        (v, c) => Err(RecorderError::AdapterParse {
            venue: v.as_str(),
            message: format!("channel {c:?} is invalid for venue {v}"),
        }),
    }
}

pub fn decode_record_payload(
    venue: Venue,
    channel: Channel,
    raw_bytes: &[u8],
) -> Result<VenueEvent, RecorderError> {
    decode_record_events(venue, channel, raw_bytes)?
        .into_iter()
        .next()
        .ok_or_else(|| RecorderError::AdapterParse {
            venue: venue.as_str(),
            message: "empty decoded event payload".into(),
        })
}

#[inline]
fn decode_book_level_pair(
    raw_p: &RawValue,
    raw_q: &RawValue,
    venue: &'static str,
) -> Result<BookLevel, RecorderError> {
    let p_slice = extract_token_slice(raw_p, venue)?;
    let q_slice = extract_token_slice(raw_q, venue)?;
    let price_token = CompactToken::from_str_token(p_slice)?;
    let qty_token = CompactToken::from_str_token(q_slice)?;
    let price = FixedPoint::parse(p_slice)?;
    let qty = FixedPoint::parse(q_slice)?;
    Ok(BookLevel {
        price,
        price_token,
        qty,
        qty_token,
    })
}

struct PairLevelsSeed<'a> {
    out: &'a mut Vec<BookLevel>,
    venue: &'static str,
}

impl<'de, 'a> DeserializeSeed<'de> for PairLevelsSeed<'a> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        struct PairVisitor<'a> {
            out: &'a mut Vec<BookLevel>,
            venue: &'static str,
        }
        impl<'de, 'a> Visitor<'de> for PairVisitor<'a> {
            type Value = ();
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("array of [price, qty] tuples")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while let Some(pair) = seq.next_element::<[&'de RawValue; 2]>()? {
                    let lvl = decode_book_level_pair(pair[0], pair[1], self.venue)
                        .map_err(serde::de::Error::custom)?;
                    self.out.push(lvl);
                }
                Ok(())
            }
        }
        self.out.clear();
        deserializer.deserialize_seq(PairVisitor {
            out: self.out,
            venue: self.venue,
        })
    }
}

struct KrakenLevelsSeed<'a>(&'a mut Vec<BookLevel>);

impl<'de, 'a> DeserializeSeed<'de> for KrakenLevelsSeed<'a> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        struct KVisitor<'a>(&'a mut Vec<BookLevel>);
        impl<'de, 'a> Visitor<'de> for KVisitor<'a> {
            type Value = ();
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("array of {price, qty} levels")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                while let Some(lvl) = seq.next_element::<RawKrakenLevel<'de>>()? {
                    let item = decode_book_level_pair(lvl.price, lvl.qty, "kraken")
                        .map_err(serde::de::Error::custom)?;
                    self.0.push(item);
                }
                Ok(())
            }
        }
        self.0.clear();
        deserializer.deserialize_seq(KVisitor(self.0))
    }
}

fn parse_pair_levels_into(
    raw_json: &str,
    venue: &'static str,
    out: &mut Vec<BookLevel>,
) -> Result<(), RecorderError> {
    let mut de = serde_json::Deserializer::from_str(raw_json);
    PairLevelsSeed { out, venue }
        .deserialize(&mut de)
        .map_err(|e| RecorderError::AdapterParse {
            venue,
            message: e.to_string(),
        })
}

fn parse_kraken_levels_into(raw_json: &str, out: &mut Vec<BookLevel>) -> Result<(), RecorderError> {
    let mut de = serde_json::Deserializer::from_str(raw_json);
    KrakenLevelsSeed(out)
        .deserialize(&mut de)
        .map_err(|e| RecorderError::AdapterParse {
            venue: "kraken",
            message: e.to_string(),
        })
}

#[derive(Debug, Deserialize)]
struct RawBinanceSnapshotRef<'a> {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    #[serde(borrow)]
    bids: &'a RawValue,
    #[serde(borrow)]
    asks: &'a RawValue,
}

#[derive(Debug, Deserialize)]
struct RawBinanceDiffRef<'a> {
    #[serde(rename = "E")]
    event_time_ms: Option<u64>,
    #[serde(rename = "U")]
    first_update_id: u64,
    #[serde(rename = "u")]
    final_update_id: u64,
    #[serde(borrow)]
    b: &'a RawValue,
    #[serde(borrow)]
    a: &'a RawValue,
}

#[derive(Debug, Deserialize)]
struct RawKrakenEnvelopeRef<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow, rename = "type")]
    msg_type: &'a str,
    #[serde(borrow)]
    data: &'a RawValue,
}

#[derive(Debug, Deserialize)]
struct RawKrakenBookDataRef<'a> {
    #[serde(borrow, default)]
    symbol: Option<&'a str>,
    #[serde(borrow, default)]
    bids: Option<&'a RawValue>,
    #[serde(borrow, default)]
    asks: Option<&'a RawValue>,
    checksum: u32,
}

#[derive(Debug, Deserialize)]
struct RawKrakenTradeEnvelopeRef<'a> {
    #[serde(borrow)]
    channel: &'a str,
    #[serde(borrow)]
    data: &'a RawValue,
}

/// Zero-allocation streaming decoder reusing caller-owned `AdapterScratch` buffers and invoking
/// `on_event` per decoded item (preserving per-item Kraken `symbol` cleanly).
pub fn decode_record_with_scratch<F>(
    venue: Venue,
    channel: Channel,
    raw_bytes: &[u8],
    scratch: &mut AdapterScratch,
    mut on_event: F,
) -> Result<(), RecorderError>
where
    F: FnMut(BorrowedVenueEvent<'_>),
{
    match (venue, channel) {
        (Venue::Binance, Channel::BinanceSnapshot) => {
            let parsed: RawBinanceSnapshotRef<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "binance",
                    message: e.to_string(),
                })?;
            parse_pair_levels_into(parsed.bids.get(), "binance", &mut scratch.bids)?;
            parse_pair_levels_into(parsed.asks.get(), "binance", &mut scratch.asks)?;
            on_event(BorrowedVenueEvent::BinanceSnapshot {
                last_update_id: parsed.last_update_id,
                bids: &scratch.bids,
                asks: &scratch.asks,
            });
            Ok(())
        }
        (Venue::Binance, Channel::BinanceDiff) => {
            let parsed: RawBinanceDiffRef<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "binance",
                    message: e.to_string(),
                })?;
            if parsed.final_update_id < parsed.first_update_id {
                return Err(RecorderError::AdapterParse {
                    venue: "binance",
                    message: format!(
                        "diff u ({}) < U ({})",
                        parsed.final_update_id, parsed.first_update_id
                    ),
                });
            }
            parse_pair_levels_into(parsed.b.get(), "binance", &mut scratch.bids)?;
            parse_pair_levels_into(parsed.a.get(), "binance", &mut scratch.asks)?;
            on_event(BorrowedVenueEvent::BinanceDiff {
                event_time_ms: parsed.event_time_ms,
                first_update_id: parsed.first_update_id,
                final_update_id: parsed.final_update_id,
                bids: &scratch.bids,
                asks: &scratch.asks,
            });
            Ok(())
        }
        (Venue::Binance, Channel::BinanceTrade) => {
            let parsed: RawBinanceTrade<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "binance",
                    message: e.to_string(),
                })?;
            let price = FixedPoint::parse(extract_token_slice(parsed.price, "binance")?)?;
            let qty = FixedPoint::parse(extract_token_slice(parsed.qty, "binance")?)?;
            scratch.trade_id_buf.clear();
            let _ = write!(&mut scratch.trade_id_buf, "BN-TRD-{}", parsed.trade_id);
            on_event(BorrowedVenueEvent::MarketTrade {
                trade_id: &scratch.trade_id_buf,
                price,
                qty,
                aggressor_sell: parsed.is_buyer_maker,
                event_time_ms: parsed.trade_time_ms.or(parsed.event_time_ms).unwrap_or(0),
            });
            Ok(())
        }
        (Venue::Kraken, Channel::KrakenBook) => {
            let parsed: RawKrakenEnvelopeRef<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "kraken",
                    message: e.to_string(),
                })?;
            if parsed.channel != "book" {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: format!("unexpected channel '{}'", parsed.channel),
                });
            }
            if parsed.msg_type != "snapshot" && parsed.msg_type != "update" {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: format!("unexpected book message type '{}'", parsed.msg_type),
                });
            }
            let is_snapshot = parsed.msg_type == "snapshot";

            struct KrakenBookDataSeqSeed<'a, F> {
                is_snapshot: bool,
                scratch: &'a mut AdapterScratch,
                on_event: F,
                count: usize,
            }
            impl<'de, 'a, F: FnMut(BorrowedVenueEvent<'_>)> DeserializeSeed<'de>
                for &mut KrakenBookDataSeqSeed<'a, F>
            {
                type Value = ();
                fn deserialize<D: Deserializer<'de>>(
                    self,
                    deserializer: D,
                ) -> Result<(), D::Error> {
                    struct SeqV<'s, 'a, F>(&'s mut KrakenBookDataSeqSeed<'a, F>);
                    impl<'de, 's, 'a, F: FnMut(BorrowedVenueEvent<'_>)> Visitor<'de> for SeqV<'s, 'a, F> {
                        type Value = ();
                        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                            f.write_str("Kraken book data array")
                        }
                        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                            while let Some(item) =
                                seq.next_element::<RawKrakenBookDataRef<'de>>()?
                            {
                                self.0.count += 1;
                                if let Some(b_raw) = item.bids {
                                    parse_kraken_levels_into(b_raw.get(), &mut self.0.scratch.bids)
                                        .map_err(serde::de::Error::custom)?;
                                } else {
                                    self.0.scratch.bids.clear();
                                }
                                if let Some(a_raw) = item.asks {
                                    parse_kraken_levels_into(a_raw.get(), &mut self.0.scratch.asks)
                                        .map_err(serde::de::Error::custom)?;
                                } else {
                                    self.0.scratch.asks.clear();
                                }
                                (self.0.on_event)(BorrowedVenueEvent::KrakenBook {
                                    symbol: item.symbol,
                                    is_snapshot: self.0.is_snapshot,
                                    bids: &self.0.scratch.bids,
                                    asks: &self.0.scratch.asks,
                                    checksum: item.checksum,
                                });
                            }
                            Ok(())
                        }
                    }
                    deserializer.deserialize_seq(SeqV(self))
                }
            }

            let mut seed = KrakenBookDataSeqSeed {
                is_snapshot,
                scratch,
                on_event: &mut on_event,
                count: 0,
            };
            let mut de = serde_json::Deserializer::from_str(parsed.data.get());
            seed.deserialize(&mut de)
                .map_err(|e| RecorderError::AdapterParse {
                    venue: "kraken",
                    message: e.to_string(),
                })?;
            if seed.count == 0 {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: "missing book data item".into(),
                });
            }
            Ok(())
        }
        (Venue::Kraken, Channel::KrakenTrade) => {
            let parsed: RawKrakenTradeEnvelopeRef<'_> =
                serde_json::from_slice(raw_bytes).map_err(|e| RecorderError::AdapterParse {
                    venue: "kraken",
                    message: e.to_string(),
                })?;
            if parsed.channel != "trade" {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: format!("unexpected channel '{}'", parsed.channel),
                });
            }

            struct KrakenTradeDataSeqSeed<'a, F> {
                scratch: &'a mut AdapterScratch,
                on_event: F,
                count: usize,
            }
            impl<'de, 'a, F: FnMut(BorrowedVenueEvent<'_>)> DeserializeSeed<'de>
                for &mut KrakenTradeDataSeqSeed<'a, F>
            {
                type Value = ();
                fn deserialize<D: Deserializer<'de>>(
                    self,
                    deserializer: D,
                ) -> Result<(), D::Error> {
                    struct SeqV<'s, 'a, F>(&'s mut KrakenTradeDataSeqSeed<'a, F>);
                    impl<'de, 's, 'a, F: FnMut(BorrowedVenueEvent<'_>)> Visitor<'de> for SeqV<'s, 'a, F> {
                        type Value = ();
                        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                            f.write_str("Kraken trade data array")
                        }
                        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                            while let Some(item) = seq.next_element::<RawKrakenTradeItem<'de>>()? {
                                let _ = item.symbol;
                                self.0.count += 1;
                                let price_s = extract_token_slice(item.price, "kraken")
                                    .map_err(serde::de::Error::custom)?;
                                let qty_s = extract_token_slice(item.qty, "kraken")
                                    .map_err(serde::de::Error::custom)?;
                                let price =
                                    FixedPoint::parse(price_s).map_err(serde::de::Error::custom)?;
                                let qty =
                                    FixedPoint::parse(qty_s).map_err(serde::de::Error::custom)?;
                                let event_time_ms = item
                                    .timestamp_ms
                                    .or_else(|| {
                                        item.timestamp
                                            .and_then(parse_rfc3339_ns)
                                            .map(|ns| ns / 1_000_000)
                                    })
                                    .unwrap_or(0);
                                self.0.scratch.trade_id_buf.clear();
                                let _ = write!(
                                    &mut self.0.scratch.trade_id_buf,
                                    "KR-TRD-{}",
                                    item.trade_id
                                );
                                (self.0.on_event)(BorrowedVenueEvent::MarketTrade {
                                    trade_id: &self.0.scratch.trade_id_buf,
                                    price,
                                    qty,
                                    aggressor_sell: item.side == "sell",
                                    event_time_ms,
                                });
                            }
                            Ok(())
                        }
                    }
                    deserializer.deserialize_seq(SeqV(self))
                }
            }

            let mut seed = KrakenTradeDataSeqSeed {
                scratch,
                on_event: &mut on_event,
                count: 0,
            };
            let mut de = serde_json::Deserializer::from_str(parsed.data.get());
            seed.deserialize(&mut de)
                .map_err(|e| RecorderError::AdapterParse {
                    venue: "kraken",
                    message: e.to_string(),
                })?;
            if seed.count == 0 {
                return Err(RecorderError::AdapterParse {
                    venue: "kraken",
                    message: "missing trade item".into(),
                });
            }
            Ok(())
        }
        (_, Channel::IngestionLoss) => {
            let loss: RawIngestionLoss = serde_json::from_slice(raw_bytes)?;
            on_event(BorrowedVenueEvent::IngestionLoss {
                dropped_count: loss.dropped_count,
                first_ordinal: loss.first_ordinal,
                last_ordinal: loss.last_ordinal,
            });
            Ok(())
        }
        (v, c) => Err(RecorderError::AdapterParse {
            venue: v.as_str(),
            message: format!("channel {c:?} is invalid for venue {v}"),
        }),
    }
}
