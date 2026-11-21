use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::RecorderError;
use crate::types::{Channel, Venue};

pub const TAPE_MAGIC: &[u8; 8] = b"MDRTAPE1";
pub const TAPE_FORMAT_VERSION_V1: u16 = 1;
pub const TAPE_FORMAT_VERSION_V2: u16 = 2;
pub const TAPE_FORMAT_VERSION: u16 = 3;
pub const TAPE_HEADER_LEN: u64 = 32;
pub const FIXED_BODY_PREFIX_LEN_V1: usize = 8 + 8 + 8 + 1 + 8 + 1 + 1 + 16 + 4; // 55 bytes
pub const FIXED_BODY_PREFIX_LEN_V2: usize = FIXED_BODY_PREFIX_LEN_V1 + 1; // + 1B compression flag
pub const MIN_BODY_PREFIX_LEN_V3: usize = 8 + 8 + 8 + 1 + 8 + 1 + 1 + 1 + 1 + 4; // 41 bytes (+ variable instrument)
pub const MAX_INSTRUMENT_LEN: usize = 64;
pub const MAX_RECORD_RAW_BYTES: usize = 16 * 1024 * 1024;
pub const INDEX_STRIDE: u64 = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendedMeta {
    pub raw_offset: u64,
    pub next_offset: u64,
    pub session_id: u64,
    pub capture_ordinal: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SparseIndexEntry {
    pub capture_ordinal: u64,
    pub receipt_ns: u64,
    pub raw_offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TapeRecord {
    pub raw_offset: u64,
    pub next_offset: u64,
    pub session_id: u64,
    pub capture_ordinal: u64,
    pub receipt_ns: u64,
    pub venue_time_ns: Option<u64>,
    pub venue: Venue,
    pub channel: Channel,
    pub instrument: String,
    pub raw_bytes: Vec<u8>,
}

/// Zero-allocation borrowed view of a streamed/decompressed tape record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BorrowedTapeRecord<'a> {
    pub raw_offset: u64,
    pub next_offset: u64,
    pub session_id: u64,
    pub capture_ordinal: u64,
    pub receipt_ns: u64,
    pub venue_time_ns: Option<u64>,
    pub venue: Venue,
    pub channel: Channel,
    pub instrument: &'a str,
    pub raw_bytes: &'a [u8],
}

impl<'a> BorrowedTapeRecord<'a> {
    pub fn to_owned_record(&self) -> TapeRecord {
        TapeRecord {
            raw_offset: self.raw_offset,
            next_offset: self.next_offset,
            session_id: self.session_id,
            capture_ordinal: self.capture_ordinal,
            receipt_ns: self.receipt_ns,
            venue_time_ns: self.venue_time_ns,
            venue: self.venue,
            channel: self.channel,
            instrument: self.instrument.to_string(),
            raw_bytes: self.raw_bytes.to_vec(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TapeStreamStats {
    pub format_version: u16,
    pub created_utc_ns: u64,
    pub durable_end_offset: u64,
    pub file_len: u64,
    pub torn_tail_bytes: u64,
    pub records_read: u64,
    pub compressed_records: u64,
    pub raw_payload_bytes: u64,
    pub stored_payload_bytes: u64,
    pub last_session_id: Option<u64>,
    pub last_capture_ordinal: Option<u64>,
    #[serde(default)]
    pub last_segment_name: Option<String>,
    pub is_full_file_hash: bool,
    pub sha256_prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TapeReadSummary {
    pub format_version: u16,
    pub created_utc_ns: u64,
    pub durable_end_offset: u64,
    pub file_len: u64,
    pub torn_tail_bytes: u64,
    pub records: Vec<TapeRecord>,
    pub sha256_prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionManifest {
    pub format_version: u16,
    pub next_session_id: u64,
    pub next_capture_ordinal: u64,
    pub durable_offset: u64,
    pub total_records: u64,
    #[serde(default)]
    pub active_segment: Option<String>,
    #[serde(default)]
    pub high_water_receipt_ns: u64,
    #[serde(default)]
    pub segments: Vec<String>,
}

impl Default for SessionManifest {
    fn default() -> Self {
        Self {
            format_version: TAPE_FORMAT_VERSION,
            next_session_id: 1,
            next_capture_ordinal: 1,
            durable_offset: TAPE_HEADER_LEN,
            total_records: 0,
            active_segment: None,
            high_water_receipt_ns: 0,
            segments: Vec::new(),
        }
    }
}

pub fn now_utc_ns() -> u64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

fn validate_v3_instrument(sym: &str) -> Result<&[u8], RecorderError> {
    let bytes = sym.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_INSTRUMENT_LEN || !bytes.is_ascii() {
        return Err(RecorderError::InvalidArgument(format!(
            "instrument symbol '{sym}' must be 1..={MAX_INSTRUMENT_LEN} ASCII bytes"
        )));
    }
    Ok(bytes)
}

fn encode_legacy_instrument(sym: &str) -> Result<[u8; 16], RecorderError> {
    let bytes = sym.as_bytes();
    if bytes.is_empty() || bytes.len() > 16 || !bytes.is_ascii() {
        return Err(RecorderError::InvalidArgument(format!(
            "v1/v2 instrument symbol '{sym}' must be 1..=16 ASCII bytes"
        )));
    }
    let mut buf = [0u8; 16];
    buf[..bytes.len()].copy_from_slice(bytes);
    Ok(buf)
}

fn decode_legacy_instrument(buf: &[u8; 16]) -> &str {
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    std::str::from_utf8(&buf[..end]).unwrap_or("")
}

pub(crate) struct RollCarry {
    session_id: u64,
    next_ordinal: u64,
    total_records: u64,
    high_water_receipt_ns: u64,
    segments: Vec<String>,
}

pub struct TapeWriter {
    tape_path: PathBuf,
    file: BufWriter<File>,
    idx_file: BufWriter<File>,
    manifest_path: PathBuf,
    manifest: SessionManifest,
    format_version: u16,
    compress_payloads: bool,
    current_session_id: u64,
    next_ordinal: u64,
    current_offset: u64,
    high_water_receipt_ns: u64,
    recovered_torn_bytes: u64,
    fast_tail_recovery: bool,
    body_scratch: Vec<u8>,
    lz4_scratch: Vec<u8>,
    records_in_writer: u64,
}

impl TapeWriter {
    pub fn open_or_create(
        tape_path: impl AsRef<Path>,
        manifest_path: impl AsRef<Path>,
    ) -> Result<Self, RecorderError> {
        Self::open_or_create_with_options(tape_path, manifest_path, TAPE_FORMAT_VERSION, true)
    }

    pub fn open_or_create_with_options(
        tape_path: impl AsRef<Path>,
        manifest_path: impl AsRef<Path>,
        requested_version: u16,
        compress_payloads: bool,
    ) -> Result<Self, RecorderError> {
        Self::open_or_create_internal(
            tape_path,
            manifest_path,
            requested_version,
            compress_payloads,
            None,
        )
    }

    pub(crate) fn open_or_create_internal(
        tape_path: impl AsRef<Path>,
        manifest_path: impl AsRef<Path>,
        requested_version: u16,
        compress_payloads: bool,
        roll: Option<RollCarry>,
    ) -> Result<Self, RecorderError> {
        if requested_version != TAPE_FORMAT_VERSION_V1
            && requested_version != TAPE_FORMAT_VERSION_V2
            && requested_version != TAPE_FORMAT_VERSION
        {
            return Err(RecorderError::UnsupportedTapeVersion {
                expected: TAPE_FORMAT_VERSION,
                found: requested_version,
            });
        }

        let tape_path = tape_path.as_ref().to_path_buf();
        let manifest_path = manifest_path.as_ref().to_path_buf();

        if let Some(parent) = tape_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if let Some(parent) = manifest_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let file_name = tape_path
            .file_name()
            .and_then(|s| s.to_str())
            .map(ToString::to_string);

        let has_manifest = manifest_path.exists();
        let rolled_session_id = roll.as_ref().map(|c| c.session_id);
        let mut manifest = if let Some(carry) = roll {
            SessionManifest {
                format_version: requested_version,
                next_session_id: carry.session_id + 1,
                next_capture_ordinal: carry.next_ordinal,
                durable_offset: TAPE_HEADER_LEN,
                total_records: carry.total_records,
                active_segment: file_name.clone(),
                high_water_receipt_ns: carry.high_water_receipt_ns,
                segments: carry.segments,
            }
        } else if has_manifest {
            let raw = std::fs::read_to_string(&manifest_path)?;
            serde_json::from_str::<SessionManifest>(&raw)?
        } else {
            SessionManifest {
                format_version: requested_version,
                ..SessionManifest::default()
            }
        };

        let mut recovered_torn_bytes = 0u64;
        let mut max_seen_ordinal = manifest.next_capture_ordinal.saturating_sub(1);
        let mut max_seen_session = manifest.next_session_id.saturating_sub(1);
        let mut count_existing = manifest.total_records;
        let mut high_water_receipt_ns = manifest.high_water_receipt_ns;
        let mut fast_tail_recovery = false;
        let active_version: u16;

        if tape_path.exists() && rolled_session_id.is_none() {
            let file_len = std::fs::metadata(&tape_path)?.len();
            let same_segment = manifest.active_segment.is_none()
                || manifest.active_segment.as_deref() == file_name.as_deref();
            let can_tail_seek = has_manifest
                && same_segment
                && manifest.durable_offset >= TAPE_HEADER_LEN
                && manifest.durable_offset <= file_len;

            let (start_offset, prev_ord) = if can_tail_seek {
                fast_tail_recovery = true;
                (
                    manifest.durable_offset,
                    (manifest.next_capture_ordinal > 1)
                        .then_some(manifest.next_capture_ordinal - 1),
                )
            } else {
                max_seen_ordinal = 0;
                max_seen_session = 0;
                count_existing = 0;
                high_water_receipt_ns = 0;
                (TAPE_HEADER_LEN, None)
            };

            let mut stream = TapeStream::open_with_prev(&tape_path, start_offset, prev_ord)?;
            active_version = stream.format_version();

            while let Some(rec) = stream.read_next_borrowed()? {
                max_seen_ordinal = max_seen_ordinal.max(rec.capture_ordinal);
                max_seen_session = max_seen_session.max(rec.session_id);
                high_water_receipt_ns = high_water_receipt_ns.max(rec.receipt_ns);
                count_existing += 1;
            }

            let stats = stream.finish_stats();
            recovered_torn_bytes = stats.torn_tail_bytes;
            if recovered_torn_bytes > 0 {
                let f = OpenOptions::new().write(true).open(&tape_path)?;
                f.set_len(stats.durable_end_offset)?;
                f.sync_all()?;
            }
            manifest.durable_offset = stats.durable_end_offset;
        } else {
            active_version = requested_version;
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tape_path)?;
            let mut header = [0u8; TAPE_HEADER_LEN as usize];
            header[0..8].copy_from_slice(TAPE_MAGIC);
            header[8..10].copy_from_slice(&active_version.to_le_bytes());
            header[10..12].copy_from_slice(&0u16.to_le_bytes());
            header[12..20].copy_from_slice(&now_utc_ns().to_le_bytes());
            f.write_all(&header)?;
            f.sync_all()?;
            manifest.durable_offset = TAPE_HEADER_LEN;
        }

        let current_session_id =
            rolled_session_id.unwrap_or_else(|| manifest.next_session_id.max(max_seen_session + 1));
        let next_ordinal = manifest.next_capture_ordinal.max(max_seen_ordinal + 1);
        manifest.format_version = active_version;
        manifest.next_session_id = current_session_id + 1;
        manifest.next_capture_ordinal = next_ordinal;
        manifest.total_records = count_existing;
        manifest.high_water_receipt_ns = high_water_receipt_ns;
        manifest.active_segment = file_name.clone();

        if let Some(name) = file_name
            && !manifest.segments.iter().any(|s| s == &name)
        {
            manifest.segments.push(name);
        }

        let idx_path = tape_path.with_extension("idx");
        let idx_raw = OpenOptions::new()
            .create(true)
            .append(true)
            .open(idx_path)?;

        let file = OpenOptions::new().append(true).open(&tape_path)?;
        let current_offset = std::fs::metadata(&tape_path)?.len();
        let writer = Self {
            tape_path,
            file: BufWriter::with_capacity(64 * 1024, file),
            idx_file: BufWriter::with_capacity(8 * 1024, idx_raw),
            manifest_path,
            manifest,
            format_version: active_version,
            compress_payloads,
            current_session_id,
            next_ordinal,
            current_offset,
            high_water_receipt_ns,
            recovered_torn_bytes,
            fast_tail_recovery,
            body_scratch: Vec::with_capacity(8192),
            lz4_scratch: Vec::with_capacity(8192),
            records_in_writer: 0,
        };
        writer.persist_manifest()?;
        Ok(writer)
    }

    pub fn tape_path(&self) -> &Path {
        &self.tape_path
    }

    pub fn format_version(&self) -> u16 {
        self.format_version
    }

    pub fn session_id(&self) -> u64 {
        self.current_session_id
    }

    pub fn next_capture_ordinal(&self) -> u64 {
        self.next_ordinal
    }

    pub fn durable_offset(&self) -> u64 {
        self.current_offset
    }

    pub fn recovered_torn_bytes(&self) -> u64 {
        self.recovered_torn_bytes
    }

    pub fn used_fast_tail_recovery(&self) -> bool {
        self.fast_tail_recovery
    }

    /// Zero-allocation hot-path append reusing internal scratch buffers and returning Copy metadata.
    pub fn append_fast(
        &mut self,
        venue: Venue,
        channel: Channel,
        instrument: &str,
        receipt_ns: u64,
        venue_time_ns: Option<u64>,
        raw_bytes: &[u8],
    ) -> Result<AppendedMeta, RecorderError> {
        if raw_bytes.len() > MAX_RECORD_RAW_BYTES {
            return Err(RecorderError::InvalidArgument(format!(
                "record size {} exceeds max {}",
                raw_bytes.len(),
                MAX_RECORD_RAW_BYTES
            )));
        }
        let inst_v3 = if self.format_version >= TAPE_FORMAT_VERSION {
            Some(validate_v3_instrument(instrument)?)
        } else {
            None
        };
        let inst_legacy = if self.format_version < TAPE_FORMAT_VERSION {
            Some(encode_legacy_instrument(instrument)?)
        } else {
            None
        };
        let ordinal = self.next_ordinal;
        let raw_offset = self.current_offset;

        let mut use_compressed = false;
        let mut stored_len = raw_bytes.len();
        if self.format_version >= TAPE_FORMAT_VERSION_V2
            && self.compress_payloads
            && raw_bytes.len() >= 64
        {
            let max_lz4 = 4 + lz4_flex::block::get_maximum_output_size(raw_bytes.len());
            if self.lz4_scratch.len() < max_lz4 {
                self.lz4_scratch.resize(max_lz4, 0);
            }
            self.lz4_scratch[0..4].copy_from_slice(&(raw_bytes.len() as u32).to_le_bytes());
            if let Ok(written) =
                lz4_flex::block::compress_into(raw_bytes, &mut self.lz4_scratch[4..])
            {
                let total_compressed = 4 + written;
                if total_compressed < raw_bytes.len() {
                    use_compressed = true;
                    stored_len = total_compressed;
                }
            }
        }

        let stored_payload: &[u8] = if use_compressed {
            &self.lz4_scratch[..stored_len]
        } else {
            raw_bytes
        };

        let prefix_len = match self.format_version {
            TAPE_FORMAT_VERSION_V1 => FIXED_BODY_PREFIX_LEN_V1,
            TAPE_FORMAT_VERSION_V2 => FIXED_BODY_PREFIX_LEN_V2,
            _ => MIN_BODY_PREFIX_LEN_V3 + inst_v3.map_or(0, |b| b.len()),
        };
        let body_len = prefix_len + stored_payload.len();
        self.body_scratch.clear();
        if self.body_scratch.capacity() < body_len {
            self.body_scratch
                .reserve(body_len - self.body_scratch.capacity());
        }
        self.body_scratch
            .extend_from_slice(&self.current_session_id.to_le_bytes());
        self.body_scratch.extend_from_slice(&ordinal.to_le_bytes());
        self.body_scratch
            .extend_from_slice(&receipt_ns.to_le_bytes());
        match venue_time_ns {
            Some(ts) => {
                self.body_scratch.push(1);
                self.body_scratch.extend_from_slice(&ts.to_le_bytes());
            }
            None => {
                self.body_scratch.push(0);
                self.body_scratch.extend_from_slice(&0u64.to_le_bytes());
            }
        }
        self.body_scratch.push(venue as u8);
        self.body_scratch.push(channel as u8);
        if let Some(bytes) = inst_v3 {
            self.body_scratch.push(bytes.len() as u8);
            self.body_scratch.extend_from_slice(bytes);
        } else if let Some(buf) = inst_legacy {
            self.body_scratch.extend_from_slice(&buf);
        }
        if self.format_version >= TAPE_FORMAT_VERSION_V2 {
            self.body_scratch.push(u8::from(use_compressed));
        }
        self.body_scratch
            .extend_from_slice(&(stored_payload.len() as u32).to_le_bytes());
        self.body_scratch.extend_from_slice(stored_payload);

        let crc = crc32fast::hash(&self.body_scratch);
        self.file
            .write_all(&(self.body_scratch.len() as u32).to_le_bytes())?;
        self.file.write_all(&self.body_scratch)?;
        self.file.write_all(&crc.to_le_bytes())?;

        // Index first record of writer plus aligned global ordinal stride, storing monotonic high-water receipt_ns
        // of strictly prior records so O(log S + log K) receipt_ns seeks never skip out-of-order cross-venue frames.
        if self.records_in_writer == 0 || ordinal.saturating_sub(1).is_multiple_of(INDEX_STRIDE) {
            self.idx_file.write_all(&ordinal.to_le_bytes())?;
            self.idx_file
                .write_all(&self.high_water_receipt_ns.to_le_bytes())?;
            self.idx_file.write_all(&raw_offset.to_le_bytes())?;
        }
        self.records_in_writer += 1;
        self.high_water_receipt_ns = self.high_water_receipt_ns.max(receipt_ns);

        let frame_bytes = 4 + self.body_scratch.len() as u64 + 4;
        self.current_offset += frame_bytes;
        self.next_ordinal += 1;
        self.manifest.next_capture_ordinal = self.next_ordinal;
        self.manifest.durable_offset = self.current_offset;
        self.manifest.high_water_receipt_ns = self.high_water_receipt_ns;
        self.manifest.total_records += 1;

        Ok(AppendedMeta {
            raw_offset,
            next_offset: self.current_offset,
            session_id: self.current_session_id,
            capture_ordinal: ordinal,
        })
    }

    pub fn append(
        &mut self,
        venue: Venue,
        channel: Channel,
        instrument: &str,
        receipt_ns: u64,
        venue_time_ns: Option<u64>,
        raw_bytes: &[u8],
    ) -> Result<TapeRecord, RecorderError> {
        let meta = self.append_fast(
            venue,
            channel,
            instrument,
            receipt_ns,
            venue_time_ns,
            raw_bytes,
        )?;
        Ok(TapeRecord {
            raw_offset: meta.raw_offset,
            next_offset: meta.next_offset,
            session_id: meta.session_id,
            capture_ordinal: meta.capture_ordinal,
            receipt_ns,
            venue_time_ns,
            venue,
            channel,
            instrument: instrument.to_string(),
            raw_bytes: raw_bytes.to_vec(),
        })
    }

    pub fn flush(&mut self) -> Result<(), RecorderError> {
        self.file.flush()?;
        self.file.get_ref().sync_data()?;
        self.idx_file.flush()?;
        self.idx_file.get_ref().sync_data()?;
        self.persist_manifest()?;
        Ok(())
    }

    fn persist_manifest(&self) -> Result<(), RecorderError> {
        let tmp = self.manifest_path.with_extension("json.tmp");
        let payload = serde_json::to_string_pretty(&self.manifest)?;
        std::fs::write(&tmp, payload)?;
        std::fs::rename(&tmp, &self.manifest_path)?;
        Ok(())
    }
}

/// Rolling multi-segment writer for unbounded 24/7 capture without monolithic single files.
pub struct SegmentedTapeWriter {
    dir: PathBuf,
    manifest_path: PathBuf,
    max_segment_bytes: u64,
    segment_index: usize,
    writer: TapeWriter,
    compress_payloads: bool,
}

impl SegmentedTapeWriter {
    pub fn open_or_create(
        dir: impl AsRef<Path>,
        max_segment_bytes: u64,
        compress_payloads: bool,
    ) -> Result<Self, RecorderError> {
        if max_segment_bytes < 1024 {
            return Err(RecorderError::InvalidArgument(
                "max_segment_bytes must be >= 1024".into(),
            ));
        }
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let manifest_path = dir.join("segments_manifest.json");
        let existing = if manifest_path.exists() {
            let raw = std::fs::read_to_string(&manifest_path)?;
            Some(serde_json::from_str::<SessionManifest>(&raw)?)
        } else {
            None
        };
        let (segment_index, seg_name, requested_ver) = if let Some(ref m) = existing {
            let active = m
                .active_segment
                .clone()
                .or_else(|| m.segments.last().cloned());
            let idx = m.segments.len().max(1);
            let name = active.unwrap_or_else(|| format!("segment_{idx:06}.tape"));
            (idx, name, m.format_version)
        } else {
            (
                1usize,
                "segment_000001.tape".to_string(),
                TAPE_FORMAT_VERSION,
            )
        };
        let writer = TapeWriter::open_or_create_with_options(
            dir.join(seg_name),
            &manifest_path,
            requested_ver,
            compress_payloads,
        )?;
        Ok(Self {
            dir,
            manifest_path,
            max_segment_bytes,
            segment_index,
            writer,
            compress_payloads,
        })
    }

    pub fn append_fast(
        &mut self,
        venue: Venue,
        channel: Channel,
        instrument: &str,
        receipt_ns: u64,
        venue_time_ns: Option<u64>,
        raw_bytes: &[u8],
    ) -> Result<AppendedMeta, RecorderError> {
        if self.writer.durable_offset() > self.max_segment_bytes {
            self.writer.flush()?;
            let carry = RollCarry {
                session_id: self.writer.session_id(),
                next_ordinal: self.writer.next_capture_ordinal(),
                total_records: self.writer.manifest.total_records,
                high_water_receipt_ns: self.writer.high_water_receipt_ns,
                segments: self.writer.manifest.segments.clone(),
            };
            let ver = self.writer.format_version();
            self.segment_index += 1;
            let seg_path = self
                .dir
                .join(format!("segment_{:06}.tape", self.segment_index));
            // Create + header-sync new segment BEFORE atomically switching active_segment in manifest
            self.writer = TapeWriter::open_or_create_internal(
                seg_path,
                &self.manifest_path,
                ver,
                self.compress_payloads,
                Some(carry),
            )?;
        }
        self.writer.append_fast(
            venue,
            channel,
            instrument,
            receipt_ns,
            venue_time_ns,
            raw_bytes,
        )
    }

    pub fn append(
        &mut self,
        venue: Venue,
        channel: Channel,
        instrument: &str,
        receipt_ns: u64,
        venue_time_ns: Option<u64>,
        raw_bytes: &[u8],
    ) -> Result<TapeRecord, RecorderError> {
        let meta = self.append_fast(
            venue,
            channel,
            instrument,
            receipt_ns,
            venue_time_ns,
            raw_bytes,
        )?;
        Ok(TapeRecord {
            raw_offset: meta.raw_offset,
            next_offset: meta.next_offset,
            session_id: meta.session_id,
            capture_ordinal: meta.capture_ordinal,
            receipt_ns,
            venue_time_ns,
            venue,
            channel,
            instrument: instrument.to_string(),
            raw_bytes: raw_bytes.to_vec(),
        })
    }

    pub fn flush(&mut self) -> Result<(), RecorderError> {
        self.writer.flush()
    }

    pub fn segment_paths(&self) -> Vec<PathBuf> {
        self.writer
            .manifest
            .segments
            .iter()
            .map(|name| self.dir.join(name))
            .collect()
    }
}

/// Unified capture writer supporting either a single `.tape` file or a rolling segment directory.
pub enum TapeSink {
    Single(TapeWriter),
    Segmented(SegmentedTapeWriter),
}

impl TapeSink {
    pub fn open(
        tape_or_dir: impl AsRef<Path>,
        manifest_path: impl AsRef<Path>,
        max_segment_bytes: Option<u64>,
    ) -> Result<Self, RecorderError> {
        match max_segment_bytes {
            Some(cap) => Ok(Self::Segmented(SegmentedTapeWriter::open_or_create(
                tape_or_dir,
                cap,
                true,
            )?)),
            None => Ok(Self::Single(TapeWriter::open_or_create(
                tape_or_dir,
                manifest_path,
            )?)),
        }
    }

    pub fn append_fast(
        &mut self,
        venue: Venue,
        channel: Channel,
        instrument: &str,
        receipt_ns: u64,
        venue_time_ns: Option<u64>,
        raw_bytes: &[u8],
    ) -> Result<AppendedMeta, RecorderError> {
        match self {
            Self::Single(w) => w.append_fast(
                venue,
                channel,
                instrument,
                receipt_ns,
                venue_time_ns,
                raw_bytes,
            ),
            Self::Segmented(s) => s.append_fast(
                venue,
                channel,
                instrument,
                receipt_ns,
                venue_time_ns,
                raw_bytes,
            ),
        }
    }

    pub fn flush(&mut self) -> Result<(), RecorderError> {
        match self {
            Self::Single(w) => w.flush(),
            Self::Segmented(s) => s.flush(),
        }
    }

    pub fn session_id(&self) -> u64 {
        match self {
            Self::Single(w) => w.session_id(),
            Self::Segmented(s) => s.writer.session_id(),
        }
    }

    pub fn next_capture_ordinal(&self) -> u64 {
        match self {
            Self::Single(w) => w.next_capture_ordinal(),
            Self::Segmented(s) => s.writer.next_capture_ordinal(),
        }
    }

    pub fn durable_offset(&self) -> u64 {
        match self {
            Self::Single(w) => w.durable_offset(),
            Self::Segmented(s) => s.writer.durable_offset(),
        }
    }

    pub fn recovered_torn_bytes(&self) -> u64 {
        match self {
            Self::Single(w) => w.recovered_torn_bytes(),
            Self::Segmented(s) => s.writer.recovered_torn_bytes(),
        }
    }

    pub fn used_fast_tail_recovery(&self) -> bool {
        match self {
            Self::Single(w) => w.used_fast_tail_recovery(),
            Self::Segmented(s) => s.writer.used_fast_tail_recovery(),
        }
    }

    pub fn manifest_total_records(&self) -> u64 {
        match self {
            Self::Single(w) => w.manifest.total_records,
            Self::Segmented(s) => s.writer.manifest.total_records,
        }
    }
}

pub fn read_sparse_index(
    tape_path: impl AsRef<Path>,
) -> Result<Vec<SparseIndexEntry>, RecorderError> {
    let idx_path = tape_path.as_ref().with_extension("idx");
    if !idx_path.exists() {
        return Ok(Vec::new());
    }
    let bytes = std::fs::read(idx_path)?;
    let (chunks, _) = bytes.as_chunks::<24>();
    let mut entries = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        entries.push(decode_idx_chunk(chunk));
    }
    Ok(entries)
}

#[inline]
fn decode_idx_chunk(chunk: &[u8; 24]) -> SparseIndexEntry {
    SparseIndexEntry {
        capture_ordinal: u64::from_le_bytes(chunk[0..8].try_into().expect("8-byte slice")),
        receipt_ns: u64::from_le_bytes(chunk[8..16].try_into().expect("8-byte slice")),
        raw_offset: u64::from_le_bytes(chunk[16..24].try_into().expect("8-byte slice")),
    }
}

fn read_idx_entry_at(file: &mut File, entry_idx: u64) -> Result<SparseIndexEntry, RecorderError> {
    file.seek(SeekFrom::Start(entry_idx * 24))?;
    let mut buf = [0u8; 24];
    file.read_exact(&mut buf)?;
    Ok(decode_idx_chunk(&buf))
}

fn idx_matches(entry: &SparseIndexEntry, target_ord: Option<u64>, target_ns: Option<u64>) -> bool {
    if let Some(ord) = target_ord {
        entry.capture_ordinal <= ord
    } else if let Some(ts) = target_ns {
        entry.receipt_ns < ts
    } else {
        true
    }
}

fn search_single_idx_file(
    idx_path: &Path,
    target_ord: Option<u64>,
    target_ns: Option<u64>,
) -> Result<Option<SparseIndexEntry>, RecorderError> {
    if !idx_path.exists() {
        return Ok(None);
    }
    let mut f = File::open(idx_path)?;
    let count = f.metadata()?.len() / 24;
    if count == 0 {
        return Ok(None);
    }
    if target_ord.is_none() && target_ns.is_none() {
        return Ok(Some(read_idx_entry_at(&mut f, count - 1)?));
    }
    let mut lo = 0u64;
    let mut hi = count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let entry = read_idx_entry_at(&mut f, mid)?;
        if idx_matches(&entry, target_ord, target_ns) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let chosen = lo.saturating_sub(1);
    Ok(Some(read_idx_entry_at(&mut f, chosen)?))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SparseIndexHit {
    pub segment_name: Option<String>,
    pub entry: SparseIndexEntry,
}

/// Binary-searches `.idx` sidecars across a single `.tape` file or rolling segment directory in
/// O(log S + log K) direct file seeks with O(1) memory (never loading entire `.idx` files into heap).
pub fn locate_sparse_index_entry(
    tape_or_dir: impl AsRef<Path>,
    target_ordinal: Option<u64>,
    target_receipt_ns: Option<u64>,
) -> Result<Option<SparseIndexHit>, RecorderError> {
    let p = tape_or_dir.as_ref();
    if !p.is_dir() {
        return Ok(search_single_idx_file(
            &p.with_extension("idx"),
            target_ordinal,
            target_receipt_ns,
        )?
        .map(|entry| SparseIndexHit {
            segment_name: None,
            entry,
        }));
    }

    let raw = std::fs::read_to_string(p.join("segments_manifest.json"))?;
    let manifest: SessionManifest = serde_json::from_str(&raw)?;
    let candidates: Vec<(String, PathBuf)> = manifest
        .segments
        .into_iter()
        .filter_map(|name| {
            let idx_path = p.join(&name).with_extension("idx");
            let len = std::fs::metadata(&idx_path).ok()?.len();
            (len >= 24).then_some((name, idx_path))
        })
        .collect();

    if candidates.is_empty() {
        return Ok(None);
    }

    let seg_idx = if target_ordinal.is_none() && target_receipt_ns.is_none() {
        candidates.len() - 1
    } else {
        let mut lo = 0usize;
        let mut hi = candidates.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut f = File::open(&candidates[mid].1)?;
            let first = read_idx_entry_at(&mut f, 0)?;
            if idx_matches(&first, target_ordinal, target_receipt_ns) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.saturating_sub(1)
    };

    let (ref seg_name, ref idx_path) = candidates[seg_idx];
    Ok(
        search_single_idx_file(idx_path, target_ordinal, target_receipt_ns)?.map(|entry| {
            SparseIndexHit {
                segment_name: Some(seg_name.clone()),
                entry,
            }
        }),
    )
}

/// Constant-memory (`O(1)`) streaming tape reader yielding zero-alloc borrowed slices or owned `TapeRecord`s.
pub struct TapeStream {
    reader: BufReader<File>,
    format_version: u16,
    created_utc_ns: u64,
    file_len: u64,
    is_full_file_hash: bool,
    pos: u64,
    torn_tail_bytes: u64,
    records_read: u64,
    compressed_records: u64,
    raw_payload_bytes: u64,
    stored_payload_bytes: u64,
    last_session_id: Option<u64>,
    last_capture_ordinal: Option<u64>,
    prev_ordinal: Option<u64>,
    hasher: Sha256,
    body_scratch: Vec<u8>,
    decomp_scratch: Vec<u8>,
    inst_buf: [u8; MAX_INSTRUMENT_LEN],
    finished: bool,
}

impl TapeStream {
    pub fn open(tape_path: impl AsRef<Path>, start_offset: u64) -> Result<Self, RecorderError> {
        Self::open_with_prev(tape_path, start_offset, None)
    }

    pub(crate) fn open_with_prev(
        tape_path: impl AsRef<Path>,
        start_offset: u64,
        prev_ordinal: Option<u64>,
    ) -> Result<Self, RecorderError> {
        let f = File::open(tape_path)?;
        let file_len = f.metadata()?.len();
        if file_len < TAPE_HEADER_LEN {
            return Err(RecorderError::InvalidTapeMagic);
        }

        let mut reader = BufReader::with_capacity(64 * 1024, f);
        let mut header = [0u8; TAPE_HEADER_LEN as usize];
        reader.read_exact(&mut header)?;

        if &header[0..8] != TAPE_MAGIC {
            return Err(RecorderError::InvalidTapeMagic);
        }
        let format_version = u16::from_le_bytes([header[8], header[9]]);
        if format_version != TAPE_FORMAT_VERSION_V1
            && format_version != TAPE_FORMAT_VERSION_V2
            && format_version != TAPE_FORMAT_VERSION
        {
            return Err(RecorderError::UnsupportedTapeVersion {
                expected: TAPE_FORMAT_VERSION,
                found: format_version,
            });
        }
        let created_utc_ns = u64::from_le_bytes(header[12..20].try_into().expect("8-byte slice"));

        let is_full_file_hash = start_offset == 0 || start_offset == TAPE_HEADER_LEN;
        let seek_to = if start_offset == 0 {
            TAPE_HEADER_LEN
        } else {
            if start_offset < TAPE_HEADER_LEN || start_offset > file_len {
                return Err(RecorderError::CheckpointOffsetOutOfBounds {
                    checkpoint_offset: start_offset,
                    tape_len: file_len,
                });
            }
            start_offset
        };

        reader.seek(SeekFrom::Start(seek_to))?;

        let mut hasher = Sha256::new();
        hasher.update(header);

        Ok(Self {
            reader,
            format_version,
            created_utc_ns,
            file_len,
            is_full_file_hash,
            pos: seek_to,
            torn_tail_bytes: 0,
            records_read: 0,
            compressed_records: 0,
            raw_payload_bytes: 0,
            stored_payload_bytes: 0,
            last_session_id: None,
            last_capture_ordinal: None,
            prev_ordinal,
            hasher,
            body_scratch: Vec::with_capacity(4096),
            decomp_scratch: Vec::with_capacity(8192),
            inst_buf: [0u8; MAX_INSTRUMENT_LEN],
            finished: seek_to >= file_len,
        })
    }

    pub fn format_version(&self) -> u16 {
        self.format_version
    }

    pub fn finish_stats(self) -> TapeStreamStats {
        let sha256_prefix = format!("{:x}", self.hasher.finalize());
        TapeStreamStats {
            format_version: self.format_version,
            created_utc_ns: self.created_utc_ns,
            durable_end_offset: self.pos,
            file_len: self.file_len,
            torn_tail_bytes: self.torn_tail_bytes,
            records_read: self.records_read,
            compressed_records: self.compressed_records,
            raw_payload_bytes: self.raw_payload_bytes,
            stored_payload_bytes: self.stored_payload_bytes,
            last_session_id: self.last_session_id,
            last_capture_ordinal: self.last_capture_ordinal,
            last_segment_name: None,
            is_full_file_hash: self.is_full_file_hash,
            sha256_prefix,
        }
    }

    /// Reads and verifies the next record with ZERO per-record heap allocation.
    pub fn read_next_borrowed(&mut self) -> Result<Option<BorrowedTapeRecord<'_>>, RecorderError> {
        if self.finished || self.pos >= self.file_len {
            self.finished = true;
            return Ok(None);
        }

        let remaining = self.file_len - self.pos;
        if remaining < 4 {
            self.torn_tail_bytes = remaining;
            self.finished = true;
            return Ok(None);
        }

        let mut len_buf = [0u8; 4];
        self.reader.read_exact(&mut len_buf)?;
        let body_len = u32::from_le_bytes(len_buf) as usize;

        let min_prefix = match self.format_version {
            TAPE_FORMAT_VERSION_V1 => FIXED_BODY_PREFIX_LEN_V1,
            TAPE_FORMAT_VERSION_V2 => FIXED_BODY_PREFIX_LEN_V2,
            _ => MIN_BODY_PREFIX_LEN_V3 + 1,
        };

        if !(min_prefix..=MAX_RECORD_RAW_BYTES + min_prefix + MAX_INSTRUMENT_LEN + 1024)
            .contains(&body_len)
        {
            return Err(RecorderError::CorruptInteriorRecord {
                offset: self.pos,
                capture_ordinal: None,
                expected_crc: 0,
                actual_crc: 0,
            });
        }

        let needed = 4u64 + body_len as u64 + 4;
        if self.pos + needed > self.file_len {
            self.torn_tail_bytes = remaining;
            self.finished = true;
            return Ok(None);
        }

        self.body_scratch.resize(body_len, 0);
        self.reader.read_exact(&mut self.body_scratch)?;
        let mut crc_buf = [0u8; 4];
        self.reader.read_exact(&mut crc_buf)?;
        let expected_crc = u32::from_le_bytes(crc_buf);
        let actual_crc = crc32fast::hash(&self.body_scratch);

        let capture_ordinal =
            u64::from_le_bytes(self.body_scratch[8..16].try_into().expect("8-byte slice"));

        if actual_crc != expected_crc {
            return Err(RecorderError::CorruptInteriorRecord {
                offset: self.pos,
                capture_ordinal: Some(capture_ordinal),
                expected_crc,
                actual_crc,
            });
        }

        if let Some(prev) = self.prev_ordinal
            && capture_ordinal <= prev
        {
            return Err(RecorderError::OrdinalMonotonicityViolation {
                previous: prev,
                current: capture_ordinal,
                offset: self.pos,
            });
        }
        self.prev_ordinal = Some(capture_ordinal);

        let session_id =
            u64::from_le_bytes(self.body_scratch[0..8].try_into().expect("8-byte slice"));
        let receipt_ns =
            u64::from_le_bytes(self.body_scratch[16..24].try_into().expect("8-byte slice"));
        let has_venue_ts = self.body_scratch[24] != 0;
        let venue_time_raw =
            u64::from_le_bytes(self.body_scratch[25..33].try_into().expect("8-byte slice"));
        let venue =
            Venue::from_u8(self.body_scratch[33]).ok_or(RecorderError::CorruptInteriorRecord {
                offset: self.pos,
                capture_ordinal: Some(capture_ordinal),
                expected_crc,
                actual_crc,
            })?;
        let channel = Channel::from_u8(self.body_scratch[34]).ok_or(
            RecorderError::CorruptInteriorRecord {
                offset: self.pos,
                capture_ordinal: Some(capture_ordinal),
                expected_crc,
                actual_crc,
            },
        )?;

        let (inst_len, comp_flag, prefix_len, stored_len) =
            if self.format_version >= TAPE_FORMAT_VERSION {
                let ilen = usize::from(self.body_scratch[35]);
                let hdr_total = MIN_BODY_PREFIX_LEN_V3 + ilen;
                if ilen == 0 || ilen > MAX_INSTRUMENT_LEN || hdr_total > body_len {
                    return Err(RecorderError::CorruptInteriorRecord {
                        offset: self.pos,
                        capture_ordinal: Some(capture_ordinal),
                        expected_crc,
                        actual_crc,
                    });
                }
                let inst_raw = &self.body_scratch[36..36 + ilen];
                if std::str::from_utf8(inst_raw).is_err() {
                    return Err(RecorderError::CorruptInteriorRecord {
                        offset: self.pos,
                        capture_ordinal: Some(capture_ordinal),
                        expected_crc,
                        actual_crc,
                    });
                }
                self.inst_buf[..ilen].copy_from_slice(inst_raw);
                let cflag = self.body_scratch[36 + ilen];
                let slen = u32::from_le_bytes(
                    self.body_scratch[37 + ilen..41 + ilen]
                        .try_into()
                        .expect("4-byte slice"),
                ) as usize;
                (ilen, cflag, hdr_total, slen)
            } else {
                let raw_16: [u8; 16] = self.body_scratch[35..51].try_into().expect("16-byte slice");
                let s = decode_legacy_instrument(&raw_16);
                let ilen = s.len();
                self.inst_buf[..ilen].copy_from_slice(s.as_bytes());
                let (cflag, raw_len_off, plen) = if self.format_version == TAPE_FORMAT_VERSION_V1 {
                    (0u8, 51usize, FIXED_BODY_PREFIX_LEN_V1)
                } else {
                    (self.body_scratch[51], 52usize, FIXED_BODY_PREFIX_LEN_V2)
                };
                let slen = u32::from_le_bytes(
                    self.body_scratch[raw_len_off..raw_len_off + 4]
                        .try_into()
                        .expect("4-byte slice"),
                ) as usize;
                (ilen, cflag, plen, slen)
            };

        if prefix_len + stored_len != body_len {
            return Err(RecorderError::CorruptInteriorRecord {
                offset: self.pos,
                capture_ordinal: Some(capture_ordinal),
                expected_crc,
                actual_crc,
            });
        }

        self.hasher.update(len_buf);
        self.hasher.update(&self.body_scratch);
        self.hasher.update(crc_buf);

        let raw_len: usize;
        let use_decomp = match comp_flag {
            0 => {
                raw_len = stored_len;
                false
            }
            1 => {
                self.compressed_records += 1;
                let payload = &self.body_scratch[prefix_len..];
                if payload.len() < 4 {
                    return Err(RecorderError::CorruptInteriorRecord {
                        offset: self.pos,
                        capture_ordinal: Some(capture_ordinal),
                        expected_crc,
                        actual_crc,
                    });
                }
                let uncomp_len =
                    u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
                if uncomp_len > MAX_RECORD_RAW_BYTES {
                    return Err(RecorderError::CorruptInteriorRecord {
                        offset: self.pos,
                        capture_ordinal: Some(capture_ordinal),
                        expected_crc,
                        actual_crc,
                    });
                }
                if self.decomp_scratch.len() < uncomp_len {
                    self.decomp_scratch.resize(uncomp_len, 0);
                }
                let written = lz4_flex::block::decompress_into(
                    &payload[4..],
                    &mut self.decomp_scratch[..uncomp_len],
                )
                .map_err(|_| RecorderError::CorruptInteriorRecord {
                    offset: self.pos,
                    capture_ordinal: Some(capture_ordinal),
                    expected_crc,
                    actual_crc,
                })?;
                raw_len = written;
                true
            }
            _ => {
                return Err(RecorderError::CorruptInteriorRecord {
                    offset: self.pos,
                    capture_ordinal: Some(capture_ordinal),
                    expected_crc,
                    actual_crc,
                });
            }
        };

        let raw_offset = self.pos;
        let next_offset = self.pos + needed;
        self.pos = next_offset;
        self.records_read += 1;
        self.stored_payload_bytes += stored_len as u64;
        self.raw_payload_bytes += raw_len as u64;
        self.last_session_id = Some(session_id);
        self.last_capture_ordinal = Some(capture_ordinal);

        let raw_bytes = if use_decomp {
            &self.decomp_scratch[..raw_len]
        } else {
            &self.body_scratch[prefix_len..prefix_len + raw_len]
        };
        let instrument = std::str::from_utf8(&self.inst_buf[..inst_len]).unwrap_or("");

        Ok(Some(BorrowedTapeRecord {
            raw_offset,
            next_offset,
            session_id,
            capture_ordinal,
            receipt_ns,
            venue_time_ns: has_venue_ts.then_some(venue_time_raw),
            venue,
            channel,
            instrument,
            raw_bytes,
        }))
    }
}

impl Iterator for TapeStream {
    type Item = Result<TapeRecord, RecorderError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.read_next_borrowed() {
            Ok(Some(rec)) => Some(Ok(rec.to_owned_record())),
            Ok(None) => None,
            Err(e) => {
                self.finished = true;
                Some(Err(e))
            }
        }
    }
}

/// Streams records in O(1) memory transparently across either a single `.tape` file or a
/// rolling segment directory containing `segments_manifest.json`.
pub struct MultiTapeStream {
    paths: Vec<PathBuf>,
    current_path_idx: usize,
    next_path_idx: usize,
    current: Option<TapeStream>,
    prev_ordinal: Option<u64>,
    records_read: u64,
    compressed_records: u64,
    raw_payload_bytes: u64,
    stored_payload_bytes: u64,
    torn_tail_bytes: u64,
    last_session_id: Option<u64>,
    last_capture_ordinal: Option<u64>,
    last_durable_offset: u64,
    last_file_len: u64,
    last_segment_name: Option<String>,
    format_version: u16,
    created_utc_ns: u64,
    digest_chain: Sha256,
    first_digest: Option<String>,
    is_full_file_hash: bool,
}

impl MultiTapeStream {
    pub fn open(path: impl AsRef<Path>, start_offset: u64) -> Result<Self, RecorderError> {
        Self::open_at(path, None, start_offset)
    }

    pub fn open_at(
        path: impl AsRef<Path>,
        segment_name: Option<&str>,
        start_offset: u64,
    ) -> Result<Self, RecorderError> {
        let p = path.as_ref();
        let paths = if p.is_dir() {
            let manifest_path = p.join("segments_manifest.json");
            let raw = std::fs::read_to_string(manifest_path)?;
            let manifest: SessionManifest = serde_json::from_str(&raw)?;
            manifest
                .segments
                .into_iter()
                .map(|seg| p.join(seg))
                .collect::<Vec<_>>()
        } else {
            vec![p.to_path_buf()]
        };

        if paths.is_empty() {
            return Err(RecorderError::InvalidArgument(
                "segment directory contains zero tape files".into(),
            ));
        }

        let start_idx = match segment_name {
            Some(target) => paths
                .iter()
                .position(|item| item.file_name().and_then(|s| s.to_str()) == Some(target))
                .ok_or_else(|| {
                    RecorderError::InvalidArgument(format!(
                        "checkpoint segment '{target}' not found in tape directory"
                    ))
                })?,
            None => 0,
        };

        let first = TapeStream::open(&paths[start_idx], start_offset)?;
        let format_version = first.format_version();
        let created_utc_ns = first.created_utc_ns;
        let is_full = start_idx == 0 && first.is_full_file_hash;
        let init_seg = paths
            .get(start_idx)
            .and_then(|item| item.file_name())
            .and_then(|s| s.to_str())
            .map(ToString::to_string);

        Ok(Self {
            paths,
            current_path_idx: start_idx,
            next_path_idx: start_idx + 1,
            current: Some(first),
            prev_ordinal: None,
            records_read: 0,
            compressed_records: 0,
            raw_payload_bytes: 0,
            stored_payload_bytes: 0,
            torn_tail_bytes: 0,
            last_session_id: None,
            last_capture_ordinal: None,
            last_durable_offset: 0,
            last_file_len: 0,
            last_segment_name: init_seg,
            format_version,
            created_utc_ns,
            digest_chain: Sha256::new(),
            first_digest: None,
            is_full_file_hash: is_full,
        })
    }

    pub fn active_segment_name(&self) -> Option<String> {
        self.paths
            .get(self.current_path_idx)
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .map(ToString::to_string)
    }

    /// Streams records zero-allocation across all segments, invoking `f` with borrowed bytes and current segment name.
    pub fn for_each_borrowed<F>(&mut self, mut f: F) -> Result<(), RecorderError>
    where
        F: FnMut(BorrowedTapeRecord<'_>, Option<&str>) -> Result<ControlFlow<()>, RecorderError>,
    {
        loop {
            let Some(cur) = self.current.as_mut() else {
                return Ok(());
            };
            let seg_name = self
                .paths
                .get(self.current_path_idx)
                .and_then(|p| p.file_name())
                .and_then(|s| s.to_str());

            let mut stop_early = false;
            loop {
                match cur.read_next_borrowed() {
                    Ok(Some(rec)) => {
                        self.prev_ordinal = Some(rec.capture_ordinal);
                        match f(rec, seg_name)? {
                            ControlFlow::Continue(()) => {}
                            ControlFlow::Break(()) => {
                                stop_early = true;
                                break;
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        self.current = None;
                        return Err(e);
                    }
                }
            }
            if stop_early {
                return Ok(());
            }

            if let Some(finished) = self.current.take() {
                let finished_name = self.active_segment_name();
                let s = finished.finish_stats();
                self.accumulate_segment_stats(s, finished_name);
            }
            if self.next_path_idx >= self.paths.len() {
                return Ok(());
            }
            let idx = self.next_path_idx;
            let path = &self.paths[idx];
            self.current_path_idx = idx;
            self.next_path_idx += 1;
            self.current = Some(TapeStream::open_with_prev(path, 0, self.prev_ordinal)?);
        }
    }

    pub fn finish_stats(mut self) -> TapeStreamStats {
        if let Some(cur) = self.current.take() {
            let active_name = self.active_segment_name();
            let s = cur.finish_stats();
            self.accumulate_segment_stats(s, active_name);
        }
        let sha256_prefix = if self.paths.len() == 1 {
            self.first_digest
                .unwrap_or_else(|| format!("{:x}", self.digest_chain.finalize()))
        } else {
            format!("{:x}", self.digest_chain.finalize())
        };
        TapeStreamStats {
            format_version: self.format_version,
            created_utc_ns: self.created_utc_ns,
            durable_end_offset: self.last_durable_offset,
            file_len: self.last_file_len,
            torn_tail_bytes: self.torn_tail_bytes,
            records_read: self.records_read,
            compressed_records: self.compressed_records,
            raw_payload_bytes: self.raw_payload_bytes,
            stored_payload_bytes: self.stored_payload_bytes,
            last_session_id: self.last_session_id,
            last_capture_ordinal: self.last_capture_ordinal,
            last_segment_name: self.last_segment_name,
            is_full_file_hash: self.is_full_file_hash,
            sha256_prefix,
        }
    }

    fn accumulate_segment_stats(&mut self, s: TapeStreamStats, seg_name: Option<String>) {
        if self.first_digest.is_none() {
            self.first_digest = Some(s.sha256_prefix.clone());
        }
        self.records_read += s.records_read;
        self.compressed_records += s.compressed_records;
        self.raw_payload_bytes += s.raw_payload_bytes;
        self.stored_payload_bytes += s.stored_payload_bytes;
        self.torn_tail_bytes += s.torn_tail_bytes;
        self.last_durable_offset = s.durable_end_offset;
        self.last_file_len = s.file_len;
        if seg_name.is_some() {
            self.last_segment_name = seg_name;
        }
        if s.last_session_id.is_some() {
            self.last_session_id = s.last_session_id;
        }
        if s.last_capture_ordinal.is_some() {
            self.last_capture_ordinal = s.last_capture_ordinal;
            self.prev_ordinal = s.last_capture_ordinal;
        }
        self.digest_chain.update(s.sha256_prefix.as_bytes());
    }
}

impl Iterator for MultiTapeStream {
    type Item = Result<TapeRecord, RecorderError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let cur = self.current.as_mut()?;
            match cur.next() {
                Some(Ok(rec)) => {
                    self.prev_ordinal = Some(rec.capture_ordinal);
                    return Some(Ok(rec));
                }
                Some(Err(e)) => {
                    self.current = None;
                    return Some(Err(e));
                }
                None => {
                    if let Some(finished) = self.current.take() {
                        let finished_name = self.active_segment_name();
                        let s = finished.finish_stats();
                        self.accumulate_segment_stats(s, finished_name);
                    }
                    if self.next_path_idx >= self.paths.len() {
                        return None;
                    }
                    let idx = self.next_path_idx;
                    let path = &self.paths[idx];
                    self.current_path_idx = idx;
                    self.next_path_idx += 1;
                    match TapeStream::open_with_prev(path, 0, self.prev_ordinal) {
                        Ok(next_stream) => self.current = Some(next_stream),
                        Err(e) => return Some(Err(e)),
                    }
                }
            }
        }
    }
}

/// Opens a unified streaming reader cleanly: uses `TapeStream` directly on single files (preserving exact
/// single-file `sha256_prefix`) and `MultiTapeStream` on rolling segment directories.
pub enum UnifiedTapeStream {
    Single(Box<TapeStream>),
    Multi(Box<MultiTapeStream>),
}

impl UnifiedTapeStream {
    pub fn open(path: impl AsRef<Path>, start_offset: u64) -> Result<Self, RecorderError> {
        Self::open_at(path, None, start_offset)
    }

    pub fn open_at(
        path: impl AsRef<Path>,
        segment_name: Option<&str>,
        start_offset: u64,
    ) -> Result<Self, RecorderError> {
        if path.as_ref().is_dir() {
            Ok(Self::Multi(Box::new(MultiTapeStream::open_at(
                path,
                segment_name,
                start_offset,
            )?)))
        } else {
            Ok(Self::Single(Box::new(TapeStream::open(
                path,
                start_offset,
            )?)))
        }
    }

    pub fn active_segment_name(&self) -> Option<String> {
        match self {
            Self::Single(_) => None,
            Self::Multi(m) => m.active_segment_name(),
        }
    }

    /// Streams records zero-allocation across single file or segment directory.
    pub fn for_each_borrowed<F>(&mut self, mut f: F) -> Result<(), RecorderError>
    where
        F: FnMut(BorrowedTapeRecord<'_>, Option<&str>) -> Result<ControlFlow<()>, RecorderError>,
    {
        match self {
            Self::Single(s) => {
                while let Some(rec) = s.read_next_borrowed()? {
                    if let ControlFlow::Break(()) = f(rec, None)? {
                        break;
                    }
                }
                Ok(())
            }
            Self::Multi(m) => m.for_each_borrowed(f),
        }
    }

    pub fn finish_stats(self) -> TapeStreamStats {
        match self {
            Self::Single(s) => s.finish_stats(),
            Self::Multi(m) => m.finish_stats(),
        }
    }
}

impl Iterator for UnifiedTapeStream {
    type Item = Result<TapeRecord, RecorderError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(s) => s.next(),
            Self::Multi(m) => m.next(),
        }
    }
}

/// Convenience helper collecting all records via `TapeStream`. Prefer `UnifiedTapeStream::open` for large tapes.
pub fn read_tape_from_offset(
    tape_path: impl AsRef<Path>,
    start_offset: u64,
) -> Result<TapeReadSummary, RecorderError> {
    let mut stream = TapeStream::open(tape_path, start_offset)?;
    let mut records = Vec::new();
    for item in &mut stream {
        records.push(item?);
    }
    let stats = stream.finish_stats();
    Ok(TapeReadSummary {
        format_version: stats.format_version,
        created_utc_ns: stats.created_utc_ns,
        durable_end_offset: stats.durable_end_offset,
        file_len: stats.file_len,
        torn_tail_bytes: stats.torn_tail_bytes,
        records,
        sha256_prefix: stats.sha256_prefix,
    })
}
