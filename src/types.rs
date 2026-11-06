use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::RecorderError;

/// Fixed-point scaling factor: 10^8 (8 fractional digits, satoshi precision).
pub const FIXED_SCALE: i64 = 100_000_000;
pub const FIXED_DECIMALS: usize = 8;

/// Explicit declaration of where the local receipt clock is sampled on capture.
pub const CLOCK_SAMPLING_POLICY: &str = "Sampled via SystemTime::now() UTC nanoseconds at ingress frame receipt prior to bounded mpsc channel enqueue; total cross-restart observation order uses persisted monotonic capture_ordinal.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum Venue {
    Binance = 1,
    Kraken = 2,
}

impl Venue {
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            1 => Some(Self::Binance),
            2 => Some(Self::Kraken),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::Kraken => "kraken",
        }
    }
}

impl fmt::Display for Venue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum Channel {
    BinanceSnapshot = 1,
    BinanceDiff = 2,
    KrakenBook = 3,
    IngestionLoss = 4,
}

impl Channel {
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            1 => Some(Self::BinanceSnapshot),
            2 => Some(Self::BinanceDiff),
            3 => Some(Self::KrakenBook),
            4 => Some(Self::IngestionLoss),
            _ => None,
        }
    }
}

/// Fixed-point non-negative decimal integer scaled by 10^8.
/// Prevents floating-point representation drift in price ordering, zero checks, and spreads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct FixedPoint(pub i64);

impl FixedPoint {
    pub const ZERO: Self = Self(0);

    pub fn parse(raw: &str) -> Result<Self, RecorderError> {
        let s = raw.trim();
        if s.is_empty() {
            return Err(RecorderError::InvalidDecimal("empty decimal token".into()));
        }
        if s.starts_with('-') {
            return Err(RecorderError::InvalidDecimal(format!(
                "negative value not allowed for price/qty: {s}"
            )));
        }
        let s = s.strip_prefix('+').unwrap_or(s);
        let (int_part, frac_part) = match s.split_once('.') {
            Some((a, b)) => (a, b),
            None => (s, ""),
        };

        if (int_part.is_empty() && frac_part.is_empty())
            || !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(RecorderError::InvalidDecimal(format!(
                "malformed decimal token: {raw}"
            )));
        }
        if frac_part.len() > FIXED_DECIMALS {
            return Err(RecorderError::InvalidDecimal(format!(
                "decimal '{raw}' exceeds {FIXED_DECIMALS} fractional digits"
            )));
        }

        let int_val: i128 = if int_part.is_empty() {
            0
        } else {
            int_part
                .parse::<i128>()
                .map_err(|_| RecorderError::DecimalOverflow(raw.to_string()))?
        };
        let frac_padded = format!("{frac_part:0<width$}", width = FIXED_DECIMALS);
        let frac_val: i128 = frac_padded
            .parse::<i128>()
            .map_err(|_| RecorderError::DecimalOverflow(raw.to_string()))?;

        let scaled = int_val
            .checked_mul(i128::from(FIXED_SCALE))
            .and_then(|v| v.checked_add(frac_val))
            .ok_or_else(|| RecorderError::DecimalOverflow(raw.to_string()))?;

        let val =
            i64::try_from(scaled).map_err(|_| RecorderError::DecimalOverflow(raw.to_string()))?;
        Ok(Self(val))
    }

    pub fn is_zero(self) -> bool {
        self.0 == 0
    }

    pub fn raw_scaled(self) -> i64 {
        self.0
    }

    /// Formats fixed-point value as minimal canonical decimal string (for display and canonical hashing).
    pub fn format_canonical(self) -> String {
        let int_part = self.0 / FIXED_SCALE;
        let frac_part = self.0 % FIXED_SCALE;
        if frac_part == 0 {
            format!("{int_part}.0")
        } else {
            let frac_str = format!("{frac_part:08}");
            let trimmed = frac_str.trim_end_matches('0');
            format!("{int_part}.{trimmed}")
        }
    }
}

impl fmt::Display for FixedPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format_canonical())
    }
}

/// Book level stored in memory: pairs fixed-point quantity with preserved original decimal token
/// required by Kraken's top-10 CRC32 checksum specification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: FixedPoint,
    pub price_token: String,
    pub qty: FixedPoint,
    pub qty_token: String,
}

/// Normalizes a decimal token per Kraken WebSocket v2 book-checksum spec:
/// strip '.', strip leading '0's, fallback to "0" if empty.
pub fn kraken_checksum_token(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch != '.' {
            out.push(ch);
        }
    }
    let trimmed = out.trim_start_matches('0');
    if trimmed.is_empty() {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InvalidReason {
    Uninitialized,
    SequenceGap {
        expected_next: u64,
        got_first: u64,
    },
    ChecksumMismatch {
        expected: u32,
        actual: u32,
    },
    IngestionOverflow {
        dropped_count: u64,
        first_ordinal: u64,
        last_ordinal: u64,
    },
    StaleBook {
        age_ms: u64,
        threshold_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum BookValidity {
    Valid,
    Invalid {
        reason: InvalidReason,
        since_ordinal: u64,
        raw_offset: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Incident {
    pub id: u64,
    pub venue: Venue,
    pub instrument: String,
    pub reason: InvalidReason,
    pub detected_ordinal: u64,
    pub detected_receipt_ns: u64,
    pub detected_raw_offset: u64,
    pub restored_ordinal: Option<u64>,
    pub restored_receipt_ns: Option<u64>,
    pub restored_raw_offset: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopOfBook {
    pub bid_price: Option<FixedPoint>,
    pub bid_qty: Option<FixedPoint>,
    pub ask_price: Option<FixedPoint>,
    pub ask_qty: Option<FixedPoint>,
}
