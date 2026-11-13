use std::fmt;

use serde::de::{Error as DeError, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::RecorderError;

/// Fixed-point scaling factor: 10^8 (8 fractional digits, satoshi precision).
pub const FIXED_SCALE: i64 = 100_000_000;
pub const FIXED_DECIMALS: usize = 8;
pub const COMPACT_TOKEN_CAP: usize = 32;

/// Explicit declaration of where the local receipt clock is sampled on capture.
pub const CLOCK_SAMPLING_POLICY: &str = "Sampled via SystemTime::now() UTC nanoseconds at ingress frame receipt prior to per-venue bounded mpsc channel enqueue; total cross-restart observation order uses persisted monotonic capture_ordinal.";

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
    BinanceTrade = 5,
    KrakenTrade = 6,
}

impl Channel {
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            1 => Some(Self::BinanceSnapshot),
            2 => Some(Self::BinanceDiff),
            3 => Some(Self::KrakenBook),
            4 => Some(Self::IngestionLoss),
            5 => Some(Self::BinanceTrade),
            6 => Some(Self::KrakenTrade),
            _ => None,
        }
    }
}

/// Stack-allocated ASCII decimal token preserving original exchange string formatting
/// without heap allocation per level update.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompactToken {
    len: u8,
    buf: [u8; COMPACT_TOKEN_CAP],
}

impl CompactToken {
    pub fn from_str_token(raw: &str) -> Result<Self, RecorderError> {
        let bytes = raw.as_bytes();
        if bytes.is_empty() || bytes.len() > COMPACT_TOKEN_CAP || !bytes.is_ascii() {
            return Err(RecorderError::InvalidDecimal(format!(
                "token '{raw}' must be 1..={COMPACT_TOKEN_CAP} ASCII bytes"
            )));
        }
        let mut buf = [0u8; COMPACT_TOKEN_CAP];
        buf[..bytes.len()].copy_from_slice(bytes);
        Ok(Self {
            len: bytes.len() as u8,
            buf,
        })
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.buf[..usize::from(self.len)]
    }

    pub fn as_str(&self) -> &str {
        // SAFETY: validated ASCII on construction in from_str_token
        std::str::from_utf8(self.as_bytes()).unwrap_or("")
    }
}

impl fmt::Debug for CompactToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.as_str())
    }
}

impl fmt::Display for CompactToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for CompactToken {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for CompactToken {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct CompactTokenVisitor;
        impl<'de> Visitor<'de> for CompactTokenVisitor {
            type Value = CompactToken;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(
                    f,
                    "ASCII decimal token string (<= {COMPACT_TOKEN_CAP} bytes)"
                )
            }
            fn visit_str<E: DeError>(self, v: &str) -> Result<Self::Value, E> {
                CompactToken::from_str_token(v).map_err(DeError::custom)
            }
        }
        deserializer.deserialize_str(CompactTokenVisitor)
    }
}

/// Fixed-point non-negative decimal integer scaled by 10^8.
/// Zero-allocation byte parser prevents floating-point drift and heap churn.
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

        let mut int_val: i128 = 0;
        for &b in int_part.as_bytes() {
            int_val = int_val
                .checked_mul(10)
                .and_then(|v| v.checked_add(i128::from(b - b'0')))
                .ok_or_else(|| RecorderError::DecimalOverflow(raw.to_string()))?;
        }

        let mut frac_val: i128 = 0;
        for &b in frac_part.as_bytes() {
            frac_val = frac_val * 10 + i128::from(b - b'0');
        }
        let trailing_zeros = FIXED_DECIMALS - frac_part.len();
        frac_val *= 10_i128.pow(trailing_zeros as u32);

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

/// Copyable stack-resident book level pairing fixed-point integers with preserved
/// decimal tokens required by Kraken's top-10 CRC32 checksum specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: FixedPoint,
    pub price_token: CompactToken,
    pub qty: FixedPoint,
    pub qty_token: CompactToken,
}

/// Streams normalized Kraken checksum token bytes into a CRC32 hasher with zero heap allocations:
/// strips '.' and leading '0's, emitting b"0" if all digits are zero.
pub fn hash_kraken_token(hasher: &mut crc32fast::Hasher, raw: &[u8]) {
    let mut stack = [0u8; COMPACT_TOKEN_CAP];
    let mut pos = 0usize;
    let mut leading_zero = true;

    for &b in raw {
        if b == b'.' {
            continue;
        }
        if leading_zero && b == b'0' {
            continue;
        }
        leading_zero = false;
        if pos < stack.len() {
            stack[pos] = b;
            pos += 1;
        } else {
            hasher.update(&stack[..pos]);
            stack[0] = b;
            pos = 1;
        }
    }

    if pos > 0 {
        hasher.update(&stack[..pos]);
    } else {
        hasher.update(b"0");
    }
}

/// Normalizes a decimal token per Kraken WebSocket v2 book-checksum spec into a String.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopOfBook {
    pub bid_price: Option<FixedPoint>,
    pub bid_qty: Option<FixedPoint>,
    pub ask_price: Option<FixedPoint>,
    pub ask_qty: Option<FixedPoint>,
}
