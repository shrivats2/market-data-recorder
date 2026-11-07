use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::RecorderError;
use crate::types::{Channel, Venue};

pub const TAPE_MAGIC: &[u8; 8] = b"MDRTAPE1";
pub const TAPE_FORMAT_VERSION: u16 = 1;
pub const TAPE_HEADER_LEN: u64 = 32;
pub const FIXED_BODY_PREFIX_LEN: usize = 8 + 8 + 8 + 1 + 8 + 1 + 1 + 16 + 4; // 55 bytes
pub const MAX_RECORD_RAW_BYTES: usize = 16 * 1024 * 1024;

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
}

impl Default for SessionManifest {
    fn default() -> Self {
        Self {
            format_version: TAPE_FORMAT_VERSION,
            next_session_id: 1,
            next_capture_ordinal: 1,
            durable_offset: TAPE_HEADER_LEN,
            total_records: 0,
        }
    }
}

pub fn now_utc_ns() -> u64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

fn encode_instrument(sym: &str) -> Result<[u8; 16], RecorderError> {
    let bytes = sym.as_bytes();
    if bytes.is_empty() || bytes.len() > 16 {
        return Err(RecorderError::InvalidArgument(format!(
            "instrument symbol '{sym}' must be 1..=16 ASCII bytes"
        )));
    }
    let mut buf = [0u8; 16];
    buf[..bytes.len()].copy_from_slice(bytes);
    Ok(buf)
}

fn decode_instrument(buf: &[u8; 16]) -> String {
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..end]).into_owned()
}

pub struct TapeWriter {
    file: BufWriter<File>,
    manifest_path: PathBuf,
    manifest: SessionManifest,
    current_session_id: u64,
    next_ordinal: u64,
    current_offset: u64,
    recovered_torn_bytes: u64,
}

impl TapeWriter {
    pub fn open_or_create(
        tape_path: impl AsRef<Path>,
        manifest_path: impl AsRef<Path>,
    ) -> Result<Self, RecorderError> {
        let tape_path = tape_path.as_ref();
        let manifest_path = manifest_path.as_ref().to_path_buf();

        if let Some(parent) = tape_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if let Some(parent) = manifest_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let mut manifest = if manifest_path.exists() {
            let raw = std::fs::read_to_string(&manifest_path)?;
            serde_json::from_str::<SessionManifest>(&raw)?
        } else {
            SessionManifest::default()
        };

        let mut recovered_torn_bytes = 0;
        let mut max_seen_ordinal = 0u64;
        let mut max_seen_session = 0u64;
        let mut count_existing = 0u64;

        if tape_path.exists() {
            let summary = read_tape_from_offset(tape_path, 0)?;
            recovered_torn_bytes = summary.torn_tail_bytes;
            if let Some(last) = summary.records.last() {
                max_seen_ordinal = last.capture_ordinal;
            }
            for rec in &summary.records {
                max_seen_session = max_seen_session.max(rec.session_id);
            }
            count_existing = summary.records.len() as u64;

            if recovered_torn_bytes > 0 {
                // Truncate partial trailing bytes before appending so file remains valid
                let f = OpenOptions::new().write(true).open(tape_path)?;
                f.set_len(summary.durable_end_offset)?;
                f.sync_all()?;
            }
            manifest.durable_offset = summary.durable_end_offset;
        } else {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(tape_path)?;
            let mut header = [0u8; TAPE_HEADER_LEN as usize];
            header[0..8].copy_from_slice(TAPE_MAGIC);
            header[8..10].copy_from_slice(&TAPE_FORMAT_VERSION.to_le_bytes());
            header[10..12].copy_from_slice(&0u16.to_le_bytes());
            header[12..20].copy_from_slice(&now_utc_ns().to_le_bytes());
            f.write_all(&header)?;
            f.sync_all()?;
            manifest.durable_offset = TAPE_HEADER_LEN;
        }

        let current_session_id = manifest.next_session_id.max(max_seen_session + 1);
        let next_ordinal = manifest.next_capture_ordinal.max(max_seen_ordinal + 1);
        manifest.next_session_id = current_session_id + 1;
        manifest.next_capture_ordinal = next_ordinal;
        manifest.total_records = manifest.total_records.max(count_existing);

        let file = OpenOptions::new().append(true).open(tape_path)?;
        let writer = Self {
            file: BufWriter::new(file),
            manifest_path,
            manifest,
            current_session_id,
            next_ordinal,
            current_offset: manifest_path_offset_fix(tape_path)?,
            recovered_torn_bytes,
        };
        writer.persist_manifest()?;
        Ok(writer)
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

    pub fn append(
        &mut self,
        venue: Venue,
        channel: Channel,
        instrument: &str,
        receipt_ns: u64,
        venue_time_ns: Option<u64>,
        raw_bytes: &[u8],
    ) -> Result<TapeRecord, RecorderError> {
        if raw_bytes.len() > MAX_RECORD_RAW_BYTES {
            return Err(RecorderError::InvalidArgument(format!(
                "record size {} exceeds max {}",
                raw_bytes.len(),
                MAX_RECORD_RAW_BYTES
            )));
        }
        let inst = encode_instrument(instrument)?;
        let ordinal = self.next_ordinal;
        let raw_offset = self.current_offset;

        let body_len = FIXED_BODY_PREFIX_LEN + raw_bytes.len();
        let mut body = Vec::with_capacity(body_len);
        body.extend_from_slice(&self.current_session_id.to_le_bytes());
        body.extend_from_slice(&ordinal.to_le_bytes());
        body.extend_from_slice(&receipt_ns.to_le_bytes());
        match venue_time_ns {
            Some(ts) => {
                body.push(1);
                body.extend_from_slice(&ts.to_le_bytes());
            }
            None => {
                body.push(0);
                body.extend_from_slice(&0u64.to_le_bytes());
            }
        }
        body.push(venue as u8);
        body.push(channel as u8);
        body.extend_from_slice(&inst);
        body.extend_from_slice(&(raw_bytes.len() as u32).to_le_bytes());
        body.extend_from_slice(raw_bytes);

        let crc = crc32fast::hash(&body);
        self.file.write_all(&(body.len() as u32).to_le_bytes())?;
        self.file.write_all(&body)?;
        self.file.write_all(&crc.to_le_bytes())?;

        let frame_bytes = 4 + body.len() as u64 + 4;
        self.current_offset += frame_bytes;
        self.next_ordinal += 1;
        self.manifest.next_capture_ordinal = self.next_ordinal;
        self.manifest.durable_offset = self.current_offset;
        self.manifest.total_records += 1;

        Ok(TapeRecord {
            raw_offset,
            next_offset: self.current_offset,
            session_id: self.current_session_id,
            capture_ordinal: ordinal,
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

fn manifest_path_offset_fix(tape_path: &Path) -> Result<u64, RecorderError> {
    Ok(std::fs::metadata(tape_path)?.len())
}

pub fn read_tape_from_offset(
    tape_path: impl AsRef<Path>,
    start_offset: u64,
) -> Result<TapeReadSummary, RecorderError> {
    let f = File::open(tape_path)?;
    let file_len = f.metadata()?.len();
    if file_len < TAPE_HEADER_LEN {
        return Err(RecorderError::InvalidTapeMagic);
    }

    let mut reader = BufReader::new(f);
    let mut header = [0u8; TAPE_HEADER_LEN as usize];
    reader.read_exact(&mut header)?;

    if &header[0..8] != TAPE_MAGIC {
        return Err(RecorderError::InvalidTapeMagic);
    }
    let format_version = u16::from_le_bytes([header[8], header[9]]);
    if format_version != TAPE_FORMAT_VERSION {
        return Err(RecorderError::UnsupportedTapeVersion {
            expected: TAPE_FORMAT_VERSION,
            found: format_version,
        });
    }
    let created_utc_ns = u64::from_le_bytes(header[12..20].try_into().expect("8-byte slice"));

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

    let mut pos = seek_to;
    let mut records = Vec::new();
    let mut prev_ordinal: Option<u64> = None;
    let mut torn_tail_bytes = 0u64;

    while pos < file_len {
        let remaining = file_len - pos;
        if remaining < 4 {
            // Torn length prefix at EOF
            torn_tail_bytes = remaining;
            break;
        }

        let mut len_buf = [0u8; 4];
        reader.read_exact(&mut len_buf)?;
        let body_len = u32::from_le_bytes(len_buf) as usize;

        if !(FIXED_BODY_PREFIX_LEN..=MAX_RECORD_RAW_BYTES + FIXED_BODY_PREFIX_LEN)
            .contains(&body_len)
        {
            // If bytes remain after an invalid frame length, treat as corrupt interior
            return Err(RecorderError::CorruptInteriorRecord {
                offset: pos,
                capture_ordinal: None,
                expected_crc: 0,
                actual_crc: 0,
            });
        }

        let needed = 4u64 + body_len as u64 + 4;
        if pos + needed > file_len {
            // Partial trailing record from crash before flush
            torn_tail_bytes = remaining;
            break;
        }

        let mut body = vec![0u8; body_len];
        reader.read_exact(&mut body)?;
        let mut crc_buf = [0u8; 4];
        reader.read_exact(&mut crc_buf)?;
        let expected_crc = u32::from_le_bytes(crc_buf);
        let actual_crc = crc32fast::hash(&body);

        let capture_ordinal = u64::from_le_bytes(body[8..16].try_into().expect("8-byte slice"));

        if actual_crc != expected_crc {
            return Err(RecorderError::CorruptInteriorRecord {
                offset: pos,
                capture_ordinal: Some(capture_ordinal),
                expected_crc,
                actual_crc,
            });
        }

        if let Some(prev) = prev_ordinal
            && capture_ordinal <= prev
        {
            return Err(RecorderError::OrdinalMonotonicityViolation {
                previous: prev,
                current: capture_ordinal,
                offset: pos,
            });
        }
        prev_ordinal = Some(capture_ordinal);

        let session_id = u64::from_le_bytes(body[0..8].try_into().expect("8-byte slice"));
        let receipt_ns = u64::from_le_bytes(body[16..24].try_into().expect("8-byte slice"));
        let has_venue_ts = body[24] != 0;
        let venue_time_raw = u64::from_le_bytes(body[25..33].try_into().expect("8-byte slice"));
        let venue = Venue::from_u8(body[33]).ok_or(RecorderError::CorruptInteriorRecord {
            offset: pos,
            capture_ordinal: Some(capture_ordinal),
            expected_crc,
            actual_crc,
        })?;
        let channel = Channel::from_u8(body[34]).ok_or(RecorderError::CorruptInteriorRecord {
            offset: pos,
            capture_ordinal: Some(capture_ordinal),
            expected_crc,
            actual_crc,
        })?;
        let inst_buf: [u8; 16] = body[35..51].try_into().expect("16-byte slice");
        let instrument = decode_instrument(&inst_buf);
        let raw_len = u32::from_le_bytes(body[51..55].try_into().expect("4-byte slice")) as usize;
        if FIXED_BODY_PREFIX_LEN + raw_len != body_len {
            return Err(RecorderError::CorruptInteriorRecord {
                offset: pos,
                capture_ordinal: Some(capture_ordinal),
                expected_crc,
                actual_crc,
            });
        }
        let raw_bytes = body[55..].to_vec();

        hasher.update(len_buf);
        hasher.update(&body);
        hasher.update(crc_buf);

        let next_offset = pos + needed;
        records.push(TapeRecord {
            raw_offset: pos,
            next_offset,
            session_id,
            capture_ordinal,
            receipt_ns,
            venue_time_ns: has_venue_ts.then_some(venue_time_raw),
            venue,
            channel,
            instrument,
            raw_bytes,
        });
        pos = next_offset;
    }

    let durable_end_offset = pos;
    let sha256_prefix = format!("{:x}", hasher.finalize());

    Ok(TapeReadSummary {
        format_version,
        created_utc_ns,
        durable_end_offset,
        file_len,
        torn_tail_bytes,
        records,
        sha256_prefix,
    })
}
