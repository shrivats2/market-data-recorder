use serde::Deserialize;
use serde_json::value::RawValue;

use crate::error::RecorderError;
use crate::types::{BookLevel, Channel, CompactToken, FixedPoint, Venue, parse_rfc3339_ns};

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
    channel: String,
    #[serde(rename = "type")]
    msg_type: String,
    #[serde(borrow)]
    data: Vec<RawKrakenBookData<'a>>,
}

#[derive(Debug, Deserialize)]
struct RawKrakenBookData<'a> {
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
    channel: String,
    #[serde(borrow)]
    data: Vec<RawKrakenTradeItem<'a>>,
}

#[derive(Debug, Deserialize)]
struct RawKrakenTradeItem<'a> {
    #[serde(borrow)]
    price: &'a RawValue,
    #[serde(borrow)]
    qty: &'a RawValue,
    side: String,
    trade_id: u64,
    timestamp_ms: Option<u64>,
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
            let is_snapshot = match parsed.msg_type.as_str() {
                "snapshot" => true,
                "update" => false,
                other => {
                    return Err(RecorderError::AdapterParse {
                        venue: "kraken",
                        message: format!("unexpected book message type '{other}'"),
                    });
                }
            };
            let mut out = Vec::with_capacity(parsed.data.len());
            for data in parsed.data {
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
