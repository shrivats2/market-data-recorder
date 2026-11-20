use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::RecorderError;
use crate::types::{BookLevel, BookValidity, Incident};

pub const CHECKPOINT_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueBookCheckpoint {
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub validity: BookValidity,
    pub last_update_id: Option<u64>,
    #[serde(default)]
    pub awaiting_bridge_for_snapshot: Option<u64>,
    pub last_checksum: Option<u32>,
    pub last_receipt_ns: Option<u64>,
    pub last_ordinal: Option<u64>,
    pub duplicates_ignored: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayCheckpoint {
    pub checkpoint_version: u32,
    pub instrument: String,
    #[serde(default)]
    pub segment_name: Option<String>,
    pub raw_offset: u64,
    pub last_capture_ordinal: u64,
    pub last_receipt_ns: u64,
    pub canonical_hash: String,
    pub binance: VenueBookCheckpoint,
    pub kraken: VenueBookCheckpoint,
    pub incidents: Vec<Incident>,
    pub next_incident_id: u64,
}

impl ReplayCheckpoint {
    pub fn save_atomic(&self, path: impl AsRef<Path>) -> Result<(), RecorderError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("ckpt.tmp");
        let payload = serde_json::to_string_pretty(self)?;
        std::fs::write(&tmp, payload)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    pub fn load_checked(path: impl AsRef<Path>) -> Result<Self, RecorderError> {
        let raw = std::fs::read_to_string(path)?;
        let ckpt: Self = serde_json::from_str(&raw)?;
        if ckpt.checkpoint_version != CHECKPOINT_VERSION {
            return Err(RecorderError::CheckpointVersionMismatch {
                expected: CHECKPOINT_VERSION,
                found: ckpt.checkpoint_version,
            });
        }
        Ok(ckpt)
    }
}
