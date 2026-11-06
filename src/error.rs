use thiserror::Error;

/// Stable, machine-readable error codes for tape persistence, adapters, recovery, and queries.
#[derive(Debug, Error)]
pub enum RecorderError {
    #[error(
        "UNSUPPORTED_TAPE_VERSION: tape format version {found} is unsupported (expected {expected})"
    )]
    UnsupportedTapeVersion { expected: u16, found: u16 },

    #[error("INVALID_TAPE_MAGIC: file does not begin with MDRTAPE1 header")]
    InvalidTapeMagic,

    #[error(
        "CORRUPT_INTERIOR_RECORD: record at byte offset {offset} (ordinal {capture_ordinal:?}) failed CRC32 check (expected 0x{expected_crc:08x}, actual 0x{actual_crc:08x})"
    )]
    CorruptInteriorRecord {
        offset: u64,
        capture_ordinal: Option<u64>,
        expected_crc: u32,
        actual_crc: u32,
    },

    #[error(
        "CHECKPOINT_VERSION_MISMATCH: checkpoint version {found} does not match supported version {expected}"
    )]
    CheckpointVersionMismatch { expected: u32, found: u32 },

    #[error(
        "CHECKPOINT_OFFSET_MISMATCH: checkpoint raw offset {checkpoint_offset} exceeds durable tape length {tape_len}"
    )]
    CheckpointOffsetOutOfBounds {
        checkpoint_offset: u64,
        tape_len: u64,
    },

    #[error(
        "ORDINAL_MONOTONICITY_VIOLATION: expected capture ordinal > {previous}, got {current} at offset {offset}"
    )]
    OrdinalMonotonicityViolation {
        previous: u64,
        current: u64,
        offset: u64,
    },

    #[error("INVALID_DECIMAL: {0}")]
    InvalidDecimal(String),

    #[error("DECIMAL_OVERFLOW: {0}")]
    DecimalOverflow(String),

    #[error("ADAPTER_PARSE_ERROR ({venue}): {message}")]
    AdapterParse {
        venue: &'static str,
        message: String,
    },

    #[error("INVALID_ARGUMENT: {0}")]
    InvalidArgument(String),

    #[error("IO_ERROR: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON_ERROR: {0}")]
    Json(#[from] serde_json::Error),
}
