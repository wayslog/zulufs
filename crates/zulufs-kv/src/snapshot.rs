//! CF-scoped snapshot record type and `lz4_flex` + Castagnoli `CRC32C` streaming framing.

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};

use bytes::Bytes;
use zulufs_common::{CfId, Result, ZulufsError};

/// Stream header magic bytes (`"ZSNP"`).
pub const SNAPSHOT_STREAM_MAGIC: [u8; 4] = *b"ZSNP";
/// Current snapshot stream framing version.
pub const SNAPSHOT_STREAM_VERSION: u16 = 1;
/// Default uncompressed frame flush threshold (`64 KiB`).
pub const DEFAULT_SNAPSHOT_FRAME_BYTES: usize = 64 * 1024;
/// Hard ceiling on compressed and uncompressed snapshot frame size (`64 MiB`) to prevent OOM
/// from malformed or untrusted frame headers.
pub const MAX_SNAPSHOT_FRAME_BYTES: usize = 64 * 1024 * 1024;

const FRAME_TYPE_EOF: u8 = 0;
const FRAME_TYPE_DATA: u8 = 1;
const STREAM_HEADER_LEN: usize = 8;
const DATA_FRAME_HEADER_LEN: usize = 12;
const EOF_FRAME_BODY_LEN: usize = 12;

/// Single key-value record exported from or imported into a target [`CfId`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRecord {
    pub cf_name: String,
    pub cf_id: CfId,
    pub key: Bytes,
    pub value: Bytes,
}

impl SnapshotRecord {
    /// Appends the binary representation of this record into `buf`.
    fn encode_into(&self, buf: &mut Vec<u8>) -> Result<()> {
        let cf_name_bytes = self.cf_name.as_bytes();
        let cf_name_len = u32::try_from(cf_name_bytes.len()).map_err(|_| {
            ZulufsError::Codec("SnapshotRecord cf_name length overflows u32".to_owned())
        })?;
        let key_len = u32::try_from(self.key.len()).map_err(|_| {
            ZulufsError::Codec("SnapshotRecord key length overflows u32".to_owned())
        })?;
        let value_len = u32::try_from(self.value.len()).map_err(|_| {
            ZulufsError::Codec("SnapshotRecord value length overflows u32".to_owned())
        })?;

        buf.extend_from_slice(&self.cf_id.0.to_le_bytes());
        buf.extend_from_slice(&cf_name_len.to_le_bytes());
        buf.extend_from_slice(cf_name_bytes);
        buf.extend_from_slice(&key_len.to_le_bytes());
        buf.extend_from_slice(&self.key);
        buf.extend_from_slice(&value_len.to_le_bytes());
        buf.extend_from_slice(&self.value);
        Ok(())
    }

    /// Decodes a single record from `slice`, returning `(record, bytes_consumed)`.
    fn decode_from(slice: &[u8]) -> Result<(Self, usize)> {
        let mut pos = 0usize;

        let cf_id_bytes = slice
            .get(pos..pos + 4)
            .ok_or_else(|| ZulufsError::Codec("truncated SnapshotRecord cf_id".to_owned()))?;
        let cf_id = CfId(u32::from_le_bytes(cf_id_bytes.try_into().expect("len 4")));
        pos += 4;

        let cf_name_len_bytes = slice
            .get(pos..pos + 4)
            .ok_or_else(|| ZulufsError::Codec("truncated SnapshotRecord cf_name_len".to_owned()))?;
        let cf_name_len = u32::from_le_bytes(cf_name_len_bytes.try_into().expect("len 4")) as usize;
        pos += 4;

        let cf_name_raw = slice
            .get(pos..pos + cf_name_len)
            .ok_or_else(|| ZulufsError::Codec("truncated SnapshotRecord cf_name".to_owned()))?;
        let cf_name = std::str::from_utf8(cf_name_raw)
            .map_err(|e| ZulufsError::Codec(format!("invalid UTF-8 SnapshotRecord cf_name: {e}")))?
            .to_owned();
        pos += cf_name_len;

        let key_len_bytes = slice
            .get(pos..pos + 4)
            .ok_or_else(|| ZulufsError::Codec("truncated SnapshotRecord key_len".to_owned()))?;
        let key_len = u32::from_le_bytes(key_len_bytes.try_into().expect("len 4")) as usize;
        pos += 4;

        let key_raw = slice
            .get(pos..pos + key_len)
            .ok_or_else(|| ZulufsError::Codec("truncated SnapshotRecord key".to_owned()))?;
        let key = Bytes::copy_from_slice(key_raw);
        pos += key_len;

        let value_len_bytes = slice
            .get(pos..pos + 4)
            .ok_or_else(|| ZulufsError::Codec("truncated SnapshotRecord value_len".to_owned()))?;
        let value_len = u32::from_le_bytes(value_len_bytes.try_into().expect("len 4")) as usize;
        pos += 4;

        let value_raw = slice
            .get(pos..pos + value_len)
            .ok_or_else(|| ZulufsError::Codec("truncated SnapshotRecord value".to_owned()))?;
        let value = Bytes::copy_from_slice(value_raw);
        pos += value_len;

        Ok((
            Self {
                cf_name,
                cf_id,
                key,
                value,
            },
            pos,
        ))
    }
}

/// Streaming LZ4-compressed, Castagnoli `CRC32C`-verified encoder for [`SnapshotRecord`]s.
pub struct SnapshotStreamEncoder<W: Write> {
    writer: W,
    raw_buf: Vec<u8>,
    max_frame_bytes: usize,
    total_records: u64,
    stream_crc: u32,
}

impl<W: Write> SnapshotStreamEncoder<W> {
    /// Creates an encoder with [`DEFAULT_SNAPSHOT_FRAME_BYTES`] frame batching and writes the stream header.
    pub fn new(writer: W) -> Result<Self> {
        Self::with_frame_size(writer, DEFAULT_SNAPSHOT_FRAME_BYTES)
    }

    /// Creates an encoder with a custom uncompressed frame flush threshold.
    pub fn with_frame_size(mut writer: W, max_frame_bytes: usize) -> Result<Self> {
        let max_frame_bytes = max_frame_bytes.clamp(1024, MAX_SNAPSHOT_FRAME_BYTES);
        let mut header = [0u8; STREAM_HEADER_LEN];
        header[0..4].copy_from_slice(&SNAPSHOT_STREAM_MAGIC);
        header[4..6].copy_from_slice(&SNAPSHOT_STREAM_VERSION.to_le_bytes());
        header[6..8].copy_from_slice(&0u16.to_le_bytes());
        writer.write_all(&header)?;
        let stream_crc = crc32c::crc32c(&header);
        Ok(Self {
            writer,
            raw_buf: Vec::with_capacity(max_frame_bytes),
            max_frame_bytes,
            total_records: 0,
            stream_crc,
        })
    }

    /// Appends a [`SnapshotRecord`], flushing an LZ4 frame when the frame buffer reaches capacity.
    pub fn write_record(&mut self, record: &SnapshotRecord) -> Result<()> {
        let estimated_len = 16usize
            .saturating_add(record.cf_name.len())
            .saturating_add(record.key.len())
            .saturating_add(record.value.len());
        if !self.raw_buf.is_empty()
            && self.raw_buf.len().saturating_add(estimated_len) > MAX_SNAPSHOT_FRAME_BYTES
        {
            self.flush_frame()?;
        }
        record.encode_into(&mut self.raw_buf)?;
        self.total_records += 1;
        if self.raw_buf.len() >= self.max_frame_bytes {
            self.flush_frame()?;
        }
        Ok(())
    }

    fn flush_frame(&mut self) -> Result<()> {
        if self.raw_buf.is_empty() {
            return Ok(());
        }
        if self.raw_buf.len() > MAX_SNAPSHOT_FRAME_BYTES {
            return Err(ZulufsError::Codec(format!(
                "snapshot frame uncompressed length {} exceeds limit {MAX_SNAPSHOT_FRAME_BYTES}",
                self.raw_buf.len()
            )));
        }
        let uncompressed_len = u32::try_from(self.raw_buf.len()).map_err(|_| {
            ZulufsError::Codec("snapshot frame uncompressed length overflows u32".to_owned())
        })?;
        let compressed = lz4_flex::block::compress(&self.raw_buf);
        if compressed.len() > MAX_SNAPSHOT_FRAME_BYTES {
            return Err(ZulufsError::Codec(format!(
                "snapshot frame compressed length {} exceeds limit {MAX_SNAPSHOT_FRAME_BYTES}",
                compressed.len()
            )));
        }
        let compressed_len = u32::try_from(compressed.len()).map_err(|_| {
            ZulufsError::Codec("snapshot frame compressed length overflows u32".to_owned())
        })?;
        let compressed_crc = crc32c::crc32c(&compressed);

        let mut frame_hdr = [0u8; 1 + DATA_FRAME_HEADER_LEN];
        frame_hdr[0] = FRAME_TYPE_DATA;
        frame_hdr[1..5].copy_from_slice(&uncompressed_len.to_le_bytes());
        frame_hdr[5..9].copy_from_slice(&compressed_len.to_le_bytes());
        frame_hdr[9..13].copy_from_slice(&compressed_crc.to_le_bytes());

        self.writer.write_all(&frame_hdr)?;
        self.writer.write_all(&compressed)?;

        self.stream_crc = crc32c::crc32c_append(self.stream_crc, &frame_hdr);
        self.raw_buf.clear();
        Ok(())
    }

    /// Flushes remaining buffered records, emits the verified EOF trailer, and returns the inner writer.
    pub fn finish(mut self) -> Result<(W, u64)> {
        self.flush_frame()?;
        let mut eof_frame = [0u8; 1 + EOF_FRAME_BODY_LEN];
        eof_frame[0] = FRAME_TYPE_EOF;
        eof_frame[1..9].copy_from_slice(&self.total_records.to_le_bytes());
        let final_crc = crc32c::crc32c_append(self.stream_crc, &eof_frame[0..9]);
        eof_frame[9..13].copy_from_slice(&final_crc.to_le_bytes());
        self.writer.write_all(&eof_frame)?;
        self.writer.flush()?;
        Ok((self.writer, self.total_records))
    }
}

/// Streaming LZ4-decompressed, Castagnoli `CRC32C`-verified decoder yielding [`SnapshotRecord`]s.
pub struct SnapshotStreamDecoder<R: Read> {
    reader: R,
    decoded_buf: Vec<u8>,
    decoded_pos: usize,
    frame_index: u32,
    records_yielded: u64,
    stream_crc: u32,
    finished: bool,
    failed: bool,
}

impl<R: Read> SnapshotStreamDecoder<R> {
    /// Validates the stream header and returns a streaming decoder.
    pub fn new(mut reader: R) -> Result<Self> {
        let mut header = [0u8; STREAM_HEADER_LEN];
        reader.read_exact(&mut header).map_err(|e| {
            ZulufsError::Codec(format!("failed to read snapshot stream header: {e}"))
        })?;
        if header[0..4] != SNAPSHOT_STREAM_MAGIC {
            return Err(ZulufsError::Codec(format!(
                "invalid snapshot stream magic: {:?}",
                &header[0..4]
            )));
        }
        let version = u16::from_le_bytes(header[4..6].try_into().expect("len 2"));
        if version != SNAPSHOT_STREAM_VERSION {
            return Err(ZulufsError::Codec(format!(
                "unsupported snapshot stream version {version}"
            )));
        }
        let stream_crc = crc32c::crc32c(&header);
        Ok(Self {
            reader,
            decoded_buf: Vec::new(),
            decoded_pos: 0,
            frame_index: 0,
            records_yielded: 0,
            stream_crc,
            finished: false,
            failed: false,
        })
    }

    fn read_next_frame(&mut self) -> Result<bool> {
        let mut frame_type = [0u8; 1];
        self.reader.read_exact(&mut frame_type).map_err(|e| {
            ZulufsError::Codec(format!(
                "truncated snapshot stream (missing EOF frame): {e}"
            ))
        })?;
        match frame_type[0] {
            FRAME_TYPE_DATA => {
                let mut hdr = [0u8; DATA_FRAME_HEADER_LEN];
                self.reader.read_exact(&mut hdr).map_err(|e| {
                    ZulufsError::Codec(format!("truncated snapshot data frame header: {e}"))
                })?;
                let uncompressed_len =
                    u32::from_le_bytes(hdr[0..4].try_into().expect("len 4")) as usize;
                let compressed_len =
                    u32::from_le_bytes(hdr[4..8].try_into().expect("len 4")) as usize;
                let expected_compressed_crc =
                    u32::from_le_bytes(hdr[8..12].try_into().expect("len 4"));

                if uncompressed_len > MAX_SNAPSHOT_FRAME_BYTES {
                    return Err(ZulufsError::Codec(format!(
                        "snapshot frame uncompressed_len {uncompressed_len} exceeds limit {MAX_SNAPSHOT_FRAME_BYTES}"
                    )));
                }
                if compressed_len > MAX_SNAPSHOT_FRAME_BYTES {
                    return Err(ZulufsError::Codec(format!(
                        "snapshot frame compressed_len {compressed_len} exceeds limit {MAX_SNAPSHOT_FRAME_BYTES}"
                    )));
                }

                let mut compressed = vec![0u8; compressed_len];
                self.reader.read_exact(&mut compressed).map_err(|e| {
                    ZulufsError::Codec(format!("truncated snapshot compressed payload: {e}"))
                })?;

                let actual_compressed_crc = crc32c::crc32c(&compressed);
                if actual_compressed_crc != expected_compressed_crc {
                    return Err(ZulufsError::ChecksumMismatch {
                        expected: expected_compressed_crc,
                        actual: actual_compressed_crc,
                        block_index: self.frame_index,
                    });
                }

                let uncompressed = lz4_flex::block::decompress(&compressed, uncompressed_len)
                    .map_err(|e| {
                        ZulufsError::Codec(format!("snapshot LZ4 decompression failed: {e}"))
                    })?;
                if uncompressed.len() != uncompressed_len {
                    return Err(ZulufsError::Codec(format!(
                        "snapshot decompressed size mismatch: expected {uncompressed_len}, got {}",
                        uncompressed.len()
                    )));
                }

                self.stream_crc = crc32c::crc32c_append(self.stream_crc, &frame_type);
                self.stream_crc = crc32c::crc32c_append(self.stream_crc, &hdr);
                self.frame_index = self.frame_index.saturating_add(1);
                self.decoded_buf = uncompressed;
                self.decoded_pos = 0;
                Ok(true)
            }
            FRAME_TYPE_EOF => {
                let mut eof_body = [0u8; EOF_FRAME_BODY_LEN];
                self.reader.read_exact(&mut eof_body).map_err(|e| {
                    ZulufsError::Codec(format!("truncated snapshot EOF frame: {e}"))
                })?;
                let declared_records =
                    u64::from_le_bytes(eof_body[0..8].try_into().expect("len 8"));
                let expected_stream_crc =
                    u32::from_le_bytes(eof_body[8..12].try_into().expect("len 4"));

                let mut crc_input = [0u8; 9];
                crc_input[0] = FRAME_TYPE_EOF;
                crc_input[1..9].copy_from_slice(&eof_body[0..8]);
                let actual_stream_crc = crc32c::crc32c_append(self.stream_crc, &crc_input);
                if actual_stream_crc != expected_stream_crc {
                    return Err(ZulufsError::ChecksumMismatch {
                        expected: expected_stream_crc,
                        actual: actual_stream_crc,
                        block_index: u32::MAX,
                    });
                }
                if declared_records != self.records_yielded {
                    return Err(ZulufsError::Codec(format!(
                        "snapshot record count mismatch: EOF declared {declared_records}, decoded {}",
                        self.records_yielded
                    )));
                }
                self.finished = true;
                Ok(false)
            }
            other => Err(ZulufsError::Codec(format!(
                "unknown snapshot frame type {other}"
            ))),
        }
    }
}

impl<R: Read> Iterator for SnapshotStreamDecoder<R> {
    type Item = Result<SnapshotRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished || self.failed {
            return None;
        }
        while self.decoded_pos >= self.decoded_buf.len() {
            match self.read_next_frame() {
                Ok(true) => continue,
                Ok(false) => return None,
                Err(e) => {
                    self.failed = true;
                    return Some(Err(e));
                }
            }
        }
        match SnapshotRecord::decode_from(&self.decoded_buf[self.decoded_pos..]) {
            Ok((rec, consumed)) => {
                self.decoded_pos += consumed;
                self.records_yielded += 1;
                Some(Ok(rec))
            }
            Err(e) => {
                self.failed = true;
                Some(Err(e))
            }
        }
    }
}

/// Encodes an iterator of [`SnapshotRecord`] results into a compressed, CRC32C-verified stream.
pub fn encode_snapshot_stream<W, I>(records: I, writer: W) -> Result<(W, u64)>
where
    W: Write,
    I: Iterator<Item = Result<SnapshotRecord>>,
{
    let mut encoder = SnapshotStreamEncoder::new(writer)?;
    for item in records {
        let record = item?;
        encoder.write_record(&record)?;
    }
    encoder.finish()
}

/// Validates and stages a snapshot stream strictly into `cfs`, grouped in sorted key order per CF.
pub(crate) fn stage_import_snapshot_stream(
    cfs: &[CfId],
    targets_by_name: &HashMap<String, CfId>,
    stream: &mut dyn Iterator<Item = Result<SnapshotRecord>>,
) -> Result<HashMap<CfId, BTreeMap<Vec<u8>, Bytes>>> {
    let mut staged: HashMap<CfId, BTreeMap<Vec<u8>, Bytes>> = cfs
        .iter()
        .copied()
        .map(|id| (id, BTreeMap::new()))
        .collect();

    for item in stream {
        let rec = item?;
        let target_id = if !rec.cf_name.is_empty() {
            *targets_by_name.get(&rec.cf_name).ok_or_else(|| {
                ZulufsError::InvalidArgument(format!(
                    "snapshot record targets CF '{}' ({:?}) which is outside the import target set",
                    rec.cf_name, rec.cf_id
                ))
            })?
        } else if staged.contains_key(&rec.cf_id) {
            rec.cf_id
        } else {
            return Err(ZulufsError::InvalidArgument(format!(
                "snapshot record targets unknown CF {:?}",
                rec.cf_id
            )));
        };
        staged
            .get_mut(&target_id)
            .expect("target CF pre-populated")
            .insert(rec.key.to_vec(), rec.value);
    }

    Ok(staged)
}
