use crate::MatchRecord;
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::path::Path;

const MAGIC: &[u8; 4] = b"DGRP";
const FORMAT_VERSION: u8 = 1;
const FORMAT_FLAGS: u8 = 0;

const TAG_FILE: u8 = 0x01;
const TAG_MATCH: u8 = 0x02;
const TAG_EOF: u8 = 0xFF;

const IO_BUFFER_SIZE: usize = 64 * 1024;

/// Encode an unsigned 64-bit integer using unsigned LEB128 varint encoding.
fn write_varint<W: Write>(writer: &mut W, mut value: u64) -> io::Result<()> {
    let mut buf = [0u8; 10];
    let mut i = 0;

    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        buf[i] = byte;
        i += 1;
        if value == 0 {
            break;
        }
    }

    writer.write_all(&buf[..i])
}

/// Decode an unsigned LEB128 varint, rejecting overflow or truncated input.
fn read_varint<R: Read>(reader: &mut R) -> io::Result<u64> {
    let mut result = 0u64;
    let mut shift = 0u32;
    let mut byte = [0u8; 1];

    loop {
        reader.read_exact(&mut byte)?;
        let b = byte[0];

        if shift == 63 && b > 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Varint overflow in intermediate stream",
            ));
        }

        result |= u64::from(b & 0x7F) << shift;

        if (b & 0x80) == 0 {
            return Ok(result);
        }

        shift += 7;
        if shift >= 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Varint exceeded 64 bits in intermediate stream",
            ));
        }
    }
}

fn read_str_into<R: Read>(
    reader: &mut R,
    len: usize,
    scratch: &mut Vec<u8>,
    out: &mut String,
) -> io::Result<()> {
    scratch.clear();
    scratch.resize(len, 0);
    reader.read_exact(scratch)?;

    let text = std::str::from_utf8(scratch).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid UTF-8 in intermediate stream: {error}"),
        )
    })?;

    out.clear();
    out.push_str(text);
    Ok(())
}

/// Streaming writer for the grouped compact binary intermediate format (`DGRP` v1).
///
/// Layout:
/// - Header: `"DGRP"` (4 bytes) | version `1` (1 byte) | flags `0` (1 byte)
/// - `TAG_FILE (0x01)`: `filename_len (varint)` | `filename_utf8`
/// - `TAG_MATCH (0x02)`: `line_delta (varint)` | `line_len (varint)` | `line_utf8`
/// - `TAG_EOF (0xFF)`: explicit end-of-stream marker
pub struct BinaryMatchWriter<W: Write> {
    writer: W,
    current_file: String,
    has_current_file: bool,
    prev_line_number: usize,
    finished: bool,
}

impl<W: Write> BinaryMatchWriter<W> {
    /// Create a new writer and emit the stream header immediately.
    pub fn new(mut writer: W) -> io::Result<Self> {
        writer.write_all(MAGIC)?;
        writer.write_all(&[FORMAT_VERSION, FORMAT_FLAGS])?;

        Ok(Self {
            writer,
            current_file: String::new(),
            has_current_file: false,
            prev_line_number: 0,
            finished: false,
        })
    }

    /// Write a single match record. Within a contiguous file block, `line_number`
    /// must be strictly increasing so delta encoding remains lossless and compact.
    pub fn write_match(
        &mut self,
        filename: &str,
        line_number: usize,
        line: &str,
    ) -> io::Result<()> {
        if self.finished {
            return Err(io::Error::other("Cannot write after finish()"));
        }

        if !self.has_current_file || self.current_file != filename {
            self.writer.write_all(&[TAG_FILE])?;
            write_varint(&mut self.writer, filename.len() as u64)?;
            self.writer.write_all(filename.as_bytes())?;

            self.current_file.clear();
            self.current_file.push_str(filename);
            self.has_current_file = true;
            self.prev_line_number = 0;
        }

        if line_number <= self.prev_line_number {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Line numbers within file '{filename}' must be strictly increasing \
                     (got {line_number} after {})",
                    self.prev_line_number
                ),
            ));
        }

        let delta = (line_number - self.prev_line_number) as u64;
        self.prev_line_number = line_number;

        self.writer.write_all(&[TAG_MATCH])?;
        write_varint(&mut self.writer, delta)?;
        write_varint(&mut self.writer, line.len() as u64)?;
        self.writer.write_all(line.as_bytes())?;

        Ok(())
    }

    /// Emit `TAG_EOF`, flush buffered bytes, and return the underlying writer.
    pub fn finish(mut self) -> io::Result<W> {
        self.writer.write_all(&[TAG_EOF])?;
        self.writer.flush()?;
        self.finished = true;
        Ok(self.writer)
    }
}

/// Streaming reader for the grouped compact binary intermediate format (`DGRP` v1).
pub struct BinaryMatchReader<R: Read> {
    reader: R,
    current_file: String,
    has_current_file: bool,
    prev_line_number: usize,
    scratch: Vec<u8>,
    eof: bool,
}

impl<R: Read> BinaryMatchReader<R> {
    /// Open and validate a `DGRP` v1 binary stream header.
    pub fn new(mut reader: R) -> io::Result<Self> {
        let mut header = [0u8; 6];
        reader.read_exact(&mut header)?;

        if &header[0..4] != MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid intermediate file magic header",
            ));
        }

        if header[4] != FORMAT_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unsupported intermediate format version: {}", header[4]),
            ));
        }

        if header[5] != FORMAT_FLAGS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unsupported intermediate format flags: {}", header[5]),
            ));
        }

        Ok(Self {
            reader,
            current_file: String::new(),
            has_current_file: false,
            prev_line_number: 0,
            scratch: Vec::with_capacity(256),
            eof: false,
        })
    }

    /// Read the next match record into `out`, reusing `out`'s existing String capacity.
    /// Returns `Ok(false)` only after reading an explicit `TAG_EOF`.
    pub fn read_into(&mut self, out: &mut MatchRecord) -> io::Result<bool> {
        if self.eof {
            return Ok(false);
        }

        let mut tag = [0u8; 1];

        loop {
            self.reader.read_exact(&mut tag)?;

            match tag[0] {
                TAG_FILE => {
                    let len = usize::try_from(read_varint(&mut self.reader)?).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "Filename length overflow")
                    })?;
                    read_str_into(
                        &mut self.reader,
                        len,
                        &mut self.scratch,
                        &mut self.current_file,
                    )?;
                    self.has_current_file = true;
                    self.prev_line_number = 0;
                }
                TAG_MATCH => {
                    if !self.has_current_file {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "Match record appeared before any file header",
                        ));
                    }

                    let delta = usize::try_from(read_varint(&mut self.reader)?).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "Line delta overflow")
                    })?;

                    if delta == 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "Invalid zero line delta in intermediate stream",
                        ));
                    }

                    let line_number =
                        self.prev_line_number.checked_add(delta).ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData, "Line number overflow")
                        })?;
                    self.prev_line_number = line_number;

                    let line_len =
                        usize::try_from(read_varint(&mut self.reader)?).map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidData, "Line length overflow")
                        })?;

                    out.filename.clear();
                    out.filename.push_str(&self.current_file);
                    out.line_number = line_number;
                    read_str_into(&mut self.reader, line_len, &mut self.scratch, &mut out.line)?;

                    return Ok(true);
                }
                TAG_EOF => {
                    self.eof = true;
                    return Ok(false);
                }
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Unknown record tag 0x{other:02x} in intermediate stream"),
                    ));
                }
            }
        }
    }

    /// Convenience method returning an owned `MatchRecord`.
    pub fn next_record(&mut self) -> io::Result<Option<MatchRecord>> {
        let mut record = MatchRecord::default();
        if self.read_into(&mut record)? {
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }
}

struct MergeEntry {
    record: MatchRecord,
    partition_idx: usize,
}

impl PartialEq for MergeEntry {
    fn eq(&self, other: &Self) -> bool {
        self.record.filename == other.record.filename
            && self.record.line_number == other.record.line_number
            && self.partition_idx == other.partition_idx
    }
}

impl Eq for MergeEntry {}

impl Ord for MergeEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reversed for min-heap behavior inside std::collections::BinaryHeap.
        other
            .record
            .filename
            .cmp(&self.record.filename)
            .then_with(|| other.record.line_number.cmp(&self.record.line_number))
            .then_with(|| other.partition_idx.cmp(&self.partition_idx))
    }
}

impl PartialOrd for MergeEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Input partition for k-way merging, with an optional `line_offset`
/// added to every decoded `line_number` (used when aggregating byte-range chunks).
pub struct MergePartition<P: AsRef<Path>> {
    pub path: P,
    pub line_offset: usize,
}

fn read_next_with_offset(
    reader: &mut BinaryMatchReader<BufReader<File>>,
    line_offset: usize,
    out: &mut MatchRecord,
) -> io::Result<bool> {
    if !reader.read_into(out)? {
        return Ok(false);
    }

    out.line_number = out
        .line_number
        .checked_add(line_offset)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Line number offset overflow"))?;
    Ok(true)
}

/// Stream-merge sorted intermediate binary partitions into deterministic `(filename, line_number)`
/// order using a k-way min-heap with O(K) memory, applying per-partition line offsets on the fly.
pub fn merge_intermediate_partitions<P, F>(
    partitions: &[MergePartition<P>],
    mut on_record: F,
) -> io::Result<u64>
where
    P: AsRef<Path>,
    F: FnMut(&MatchRecord) -> io::Result<()>,
{
    let mut readers = Vec::with_capacity(partitions.len());
    let mut heap = BinaryHeap::with_capacity(partitions.len());

    for (partition_idx, partition) in partitions.iter().enumerate() {
        let file = File::open(&partition.path)?;
        let mut reader = BinaryMatchReader::new(BufReader::with_capacity(IO_BUFFER_SIZE, file))?;
        let mut record = MatchRecord::default();

        if read_next_with_offset(&mut reader, partition.line_offset, &mut record)? {
            heap.push(MergeEntry {
                record,
                partition_idx,
            });
        }

        readers.push((reader, partition.line_offset));
    }

    let mut total_matches = 0u64;

    while let Some(mut entry) = heap.pop() {
        on_record(&entry.record)?;
        total_matches += 1;

        let (reader, line_offset) = &mut readers[entry.partition_idx];
        if read_next_with_offset(reader, *line_offset, &mut entry.record)? {
            heap.push(entry);
        }
    }

    Ok(total_matches)
}

/// Stream-merge sorted intermediate binary files (with zero line offsets) into deterministic
/// `(filename, line_number)` order using a k-way min-heap with O(K) memory.
pub fn merge_intermediate_files<P, F>(paths: &[P], on_record: F) -> io::Result<u64>
where
    P: AsRef<Path>,
    F: FnMut(&MatchRecord) -> io::Result<()>,
{
    let partitions: Vec<MergePartition<&P>> = paths
        .iter()
        .map(|path| MergePartition {
            path,
            line_offset: 0,
        })
        .collect();

    merge_intermediate_partitions(&partitions, on_record)
}
