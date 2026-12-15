pub mod intermediate;

pub use intermediate::{
    BinaryMatchReader, BinaryMatchWriter, MergePartition, merge_intermediate_files,
    merge_intermediate_partitions,
};

use regex::Regex;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

const INPUT_BUFFER_SIZE: usize = 64 * 1024;

#[derive(Debug, Default, PartialEq, Clone, serde::Serialize, serde::Deserialize)]
pub struct MatchRecord {
    pub filename: String,
    pub line_number: usize,
    pub line: String,
}

// Searching one file
// NOTE: We are using Regex library
// Optimisations: IO buffer Read instead of reading line by line
// Tracking Progress for a worker
pub fn search_file(path: impl AsRef<Path>, regex: &Regex) -> io::Result<Vec<MatchRecord>> {
    let mut bytes_processed = 0;
    let mut lines_processed = 0;
    let mut matches_found = 0;
    let mut results = Vec::new();
    let filename = path.as_ref().display().to_string();

    search_file_streaming(
        path,
        regex,
        &mut bytes_processed,
        &mut lines_processed,
        &mut matches_found,
        &mut |_, line_number, line| {
            results.push(MatchRecord {
                filename: filename.clone(),
                line_number,
                line: line.to_string(),
            });
            Ok(())
        },
        &mut |_, _, _| {},
    )?;

    Ok(results)
}

fn scan_reader_range<R, FMatch, FProgress>(
    mut reader: R,
    filename: &str,
    regex: &Regex,
    mut pos: u64,
    end_offset: u64,
    bytes_processed: &mut u64,
    lines_processed: &mut u64,
    matches_found: &mut u64,
    on_match: &mut FMatch,
    on_progress: &mut FProgress,
) -> io::Result<u64>
where
    R: BufRead,
    FMatch: FnMut(&str, usize, &str) -> io::Result<()>,
    FProgress: FnMut(u64, u64, u64),
{
    let mut line = String::new();
    let mut local_lines = 0u64;

    while pos < end_offset {
        line.clear();

        let bytes_read = reader.read_line(&mut line)?;
        if bytes_read == 0 {
            break;
        }

        pos += bytes_read as u64;
        *bytes_processed += bytes_read as u64;
        *lines_processed += 1;
        local_lines += 1;

        let content = line.trim_end_matches(['\r', '\n']);

        if regex.is_match(content) {
            *matches_found += 1;
            on_match(filename, local_lines as usize, content)?;
        }

        on_progress(*bytes_processed, *lines_processed, *matches_found);
    }

    Ok(local_lines)
}

fn search_file_streaming<FMatch, FProgress>(
    path: impl AsRef<Path>,
    regex: &Regex,
    bytes_processed: &mut u64,
    lines_processed: &mut u64,
    matches_found: &mut u64,
    on_match: &mut FMatch,
    on_progress: &mut FProgress,
) -> io::Result<()>
where
    FMatch: FnMut(&str, usize, &str) -> io::Result<()>,
    FProgress: FnMut(u64, u64, u64),
{
    let file = File::open(&path)?;
    let reader = BufReader::with_capacity(INPUT_BUFFER_SIZE, file);
    let filename = path.as_ref().display().to_string();

    scan_reader_range(
        reader,
        &filename,
        regex,
        0,
        u64::MAX,
        bytes_processed,
        lines_processed,
        matches_found,
        on_match,
        on_progress,
    )?;

    Ok(())
}

/// Stream matches for lines whose first byte falls in `[start_offset, end_offset)`.
/// Emits chunk-local line numbers (`1..=lines_scanned`) and returns total `lines_scanned`.
pub fn search_file_range_streaming<FMatch, FProgress>(
    path: impl AsRef<Path>,
    pattern: &str,
    start_offset: u64,
    end_offset: u64,
    mut on_match: FMatch,
    mut on_progress: FProgress,
) -> io::Result<u64>
where
    FMatch: FnMut(&str, usize, &str) -> io::Result<()>,
    FProgress: FnMut(u64, u64, u64),
{
    let regex = Regex::new(pattern).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

    if start_offset >= end_offset {
        return Ok(0);
    }

    let mut file = File::open(&path)?;
    let mut pos = start_offset;
    let mut bytes_processed = 0u64;

    let reader = if start_offset > 0 {
        file.seek(SeekFrom::Start(start_offset - 1))?;
        let mut prev = [0u8; 1];
        file.read_exact(&mut prev)?;

        let mut reader = BufReader::with_capacity(INPUT_BUFFER_SIZE, file);

        // If byte before start_offset isn't '\n', start_offset is inside a line owned by the
        // previous chunk; skip raw bytes until '\n' so we also land on a valid UTF-8 boundary.
        if prev[0] != b'\n' {
            let mut skip_buf = Vec::new();
            let skipped = reader.read_until(b'\n', &mut skip_buf)?;
            pos += skipped as u64;
            bytes_processed += skipped as u64;
        }

        reader
    } else {
        BufReader::with_capacity(INPUT_BUFFER_SIZE, file)
    };

    let filename = path.as_ref().display().to_string();
    let mut lines_processed = 0u64;
    let mut matches_found = 0u64;

    scan_reader_range(
        reader,
        &filename,
        &regex,
        pos,
        end_offset,
        &mut bytes_processed,
        &mut lines_processed,
        &mut matches_found,
        &mut on_match,
        &mut on_progress,
    )
}

// Search multiple files sequentially
pub fn search_files<P: AsRef<Path>>(paths: &[P], pattern: &str) -> io::Result<Vec<MatchRecord>> {
    search_files_with_progress(paths, pattern, |_, _, _| {})
}

// Stream matches across multiple files without buffering all results in memory.
// Returns total lines scanned across all input files.
pub fn search_files_streaming<P, FMatch, FProgress>(
    paths: &[P],
    pattern: &str,
    mut on_match: FMatch,
    mut on_progress: FProgress,
) -> io::Result<u64>
where
    P: AsRef<Path>,
    FMatch: FnMut(&str, usize, &str) -> io::Result<()>,
    FProgress: FnMut(u64, u64, u64),
{
    let regex = Regex::new(pattern).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

    let mut bytes_processed = 0;
    let mut lines_processed = 0;
    let mut matches_found = 0;

    for path in paths {
        search_file_streaming(
            path,
            &regex,
            &mut bytes_processed,
            &mut lines_processed,
            &mut matches_found,
            &mut on_match,
            &mut on_progress,
        )?;
    }

    Ok(lines_processed)
}

// New API with progress reporting.
pub fn search_files_with_progress<P, F>(
    paths: &[P],
    pattern: &str,
    on_progress: F,
) -> io::Result<Vec<MatchRecord>>
where
    P: AsRef<Path>,
    F: FnMut(u64, u64, u64),
{
    let mut results = Vec::new();

    search_files_streaming(
        paths,
        pattern,
        |filename, line_number, line| {
            results.push(MatchRecord {
                filename: filename.to_string(),
                line_number,
                line: line.to_string(),
            });
            Ok(())
        },
        on_progress,
    )?;

    Ok(results)
}

// NOTE: For now map and reduce are just local functions
// TODO! : Refine the functions with other mechanisms
// Map: execute search over one partition of files.
pub fn map_task(paths: &[PathBuf], pattern: &str) -> io::Result<Vec<MatchRecord>> {
    search_files(paths, pattern)
}

// Reduce: combine and deterministically sort partition results.
// Sorting as it is suggested in the original paper (helps in searching and handling duplicates)
pub fn reduce_results(partitions: Vec<Vec<MatchRecord>>) -> Vec<MatchRecord> {
    let mut results: Vec<MatchRecord> = partitions.into_iter().flatten().collect();

    results.sort_by(|a, b| {
        a.filename
            .cmp(&b.filename)
            .then(a.line_number.cmp(&b.line_number))
    });

    results
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn sequential_search_file() {
        let mut file = NamedTempFile::new().unwrap();

        writeln!(file, "hello world").unwrap();
        writeln!(file, "goodbye world").unwrap();
        writeln!(file, "hello rust").unwrap();

        let regex = Regex::new("hello").unwrap();

        let result = search_file(file.path(), &regex).unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].line_number, 1);
        assert_eq!(result[0].line, "hello world");
        assert_eq!(result[1].line_number, 3);
        assert_eq!(result[1].line, "hello rust");
    }

    #[test]
    fn search_with_regex() {
        let mut file = NamedTempFile::new().unwrap();

        writeln!(file, "abc123").unwrap();
        writeln!(file, "hello").unwrap();
        writeln!(file, "xyz456").unwrap();

        let result = search_files(&[file.path()], r"\d+").unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].line_number, 1);
        assert_eq!(result[1].line_number, 3);
    }

    #[test]
    fn no_matches() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "hello world").unwrap();

        let result = search_files(&[file.path()], "missing").unwrap();

        assert!(result.is_empty());
    }

    #[test]
    fn invalid_regex() {
        let result = search_files::<&Path>(&[], "(");

        assert!(result.is_err());
    }

    #[test]
    fn reduce_multiple_partitions() {
        let a = MatchRecord {
            filename: "b.txt".into(),
            line_number: 2,
            line: "second".into(),
        };

        let b = MatchRecord {
            filename: "a.txt".into(),
            line_number: 1,
            line: "first".into(),
        };

        let result = reduce_results(vec![vec![a], vec![b]]);

        assert_eq!(result[0].filename, "a.txt");
        assert_eq!(result[1].filename, "b.txt");
    }

    #[test]
    fn progress_counters() {
        let mut file = NamedTempFile::new().unwrap();

        write!(file, "hello\nworld\nhello rust\n").unwrap();

        let mut final_progress = (0, 0, 0);

        let result =
            search_files_with_progress(&[file.path()], "hello", |bytes, lines, matches| {
                final_progress = (bytes, lines, matches);
            })
            .unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(final_progress, (23, 3, 2));
    }

    #[test]
    fn progress_accumulates_across_files() {
        let mut file1 = NamedTempFile::new().unwrap();
        let mut file2 = NamedTempFile::new().unwrap();

        writeln!(file1, "hello").unwrap();
        writeln!(file2, "hello rust").unwrap();

        let mut final_progress = (0, 0, 0);

        let result = search_files_with_progress(
            &[file1.path(), file2.path()],
            "hello",
            |bytes, lines, matches| {
                final_progress = (bytes, lines, matches);
            },
        )
        .unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].line_number, 1);
        assert_eq!(result[1].line_number, 1);

        assert_eq!(final_progress, (17, 2, 2));
    }

    #[test]
    fn processes_final_line_without_newline() {
        let mut file = NamedTempFile::new().unwrap();

        write!(file, "hello\nhello rust").unwrap();

        let mut final_progress = (0, 0, 0);

        let result =
            search_files_with_progress(&[file.path()], "hello", |bytes, lines, matches| {
                final_progress = (bytes, lines, matches);
            })
            .unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[1].line_number, 2);
        assert_eq!(final_progress, (16, 2, 2));
    }

    #[test]
    fn empty_file_has_zero_progress() {
        let file = NamedTempFile::new().unwrap();

        let mut callback_called = false;

        let result =
            search_files_with_progress(&[file.path()], "hello", |_, _, _| callback_called = true)
                .unwrap();

        assert!(result.is_empty());
        assert!(!callback_called);
    }

    #[test]
    fn binary_intermediate_roundtrip_and_delta_encoding() {
        let temp = NamedTempFile::new().unwrap();
        let path = temp.path().to_path_buf();

        {
            let file = File::create(&path).unwrap();
            let mut writer = BinaryMatchWriter::new(std::io::BufWriter::new(file)).unwrap();
            writer.write_match("a.txt", 1, "first").unwrap();
            writer.write_match("a.txt", 2, "second").unwrap();
            // Gap > 127 tests multi-byte LEB128 varint delta encoding
            writer.write_match("a.txt", 500_000, "far line").unwrap();
            writer.write_match("b.txt", 42, "other file").unwrap();
            writer.finish().unwrap();
        }

        let file = File::open(&path).unwrap();
        let mut reader = BinaryMatchReader::new(BufReader::new(file)).unwrap();
        let mut decoded = Vec::new();
        while let Some(record) = reader.next_record().unwrap() {
            decoded.push(record);
        }

        assert_eq!(
            decoded,
            vec![
                MatchRecord {
                    filename: "a.txt".into(),
                    line_number: 1,
                    line: "first".into(),
                },
                MatchRecord {
                    filename: "a.txt".into(),
                    line_number: 2,
                    line: "second".into(),
                },
                MatchRecord {
                    filename: "a.txt".into(),
                    line_number: 500_000,
                    line: "far line".into(),
                },
                MatchRecord {
                    filename: "b.txt".into(),
                    line_number: 42,
                    line: "other file".into(),
                },
            ]
        );
    }

    #[test]
    fn binary_intermediate_rejects_truncated_stream() {
        let mut buf = Vec::new();
        {
            let mut writer = BinaryMatchWriter::new(&mut buf).unwrap();
            writer.write_match("a.txt", 1, "hello").unwrap();
            writer.finish().unwrap();
        }

        // Drop the trailing TAG_EOF byte to simulate a truncated file.
        buf.pop();

        let mut reader = BinaryMatchReader::new(std::io::Cursor::new(buf)).unwrap();
        let first = reader.next_record().unwrap();
        assert!(first.is_some());
        let err = reader.next_record().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn kway_merge_matches_reduce_results_order() {
        let p1 = NamedTempFile::new().unwrap();
        let p2 = NamedTempFile::new().unwrap();
        let p3 = NamedTempFile::new().unwrap();

        {
            let mut w = BinaryMatchWriter::new(File::create(p1.path()).unwrap()).unwrap();
            w.write_match("a.txt", 10, "a10").unwrap();
            w.write_match("c.txt", 1, "c1").unwrap();
            w.finish().unwrap();
        }
        {
            let mut w = BinaryMatchWriter::new(File::create(p2.path()).unwrap()).unwrap();
            w.write_match("a.txt", 2, "a2").unwrap();
            w.write_match("b.txt", 5, "b5").unwrap();
            w.finish().unwrap();
        }
        {
            // Empty partition (0 matches)
            let w = BinaryMatchWriter::new(File::create(p3.path()).unwrap()).unwrap();
            w.finish().unwrap();
        }

        let mut merged = Vec::new();
        let count = merge_intermediate_files(&[p1.path(), p2.path(), p3.path()], |record| {
            merged.push(record.clone());
            Ok(())
        })
        .unwrap();

        assert_eq!(count, 4);
        assert_eq!(
            merged,
            vec![
                MatchRecord {
                    filename: "a.txt".into(),
                    line_number: 2,
                    line: "a2".into(),
                },
                MatchRecord {
                    filename: "a.txt".into(),
                    line_number: 10,
                    line: "a10".into(),
                },
                MatchRecord {
                    filename: "b.txt".into(),
                    line_number: 5,
                    line: "b5".into(),
                },
                MatchRecord {
                    filename: "c.txt".into(),
                    line_number: 1,
                    line: "c1".into(),
                },
            ]
        );
    }

    #[test]
    fn streaming_search_matches_vec_search() {
        let mut f1 = NamedTempFile::new().unwrap();
        let mut f2 = NamedTempFile::new().unwrap();
        writeln!(f1, "match one").unwrap();
        writeln!(f1, "skip").unwrap();
        writeln!(f2, "match two").unwrap();

        let paths = [f1.path(), f2.path()];
        let expected = search_files(&paths, "match").unwrap();

        let bin = NamedTempFile::new().unwrap();
        {
            let mut writer = BinaryMatchWriter::new(File::create(bin.path()).unwrap()).unwrap();
            search_files_streaming(
                &paths,
                "match",
                |filename, line_number, line| writer.write_match(filename, line_number, line),
                |_, _, _| {},
            )
            .unwrap();
            writer.finish().unwrap();
        }

        let mut actual = Vec::new();
        merge_intermediate_files(&[bin.path()], |r| {
            actual.push(r.clone());
            Ok(())
        })
        .unwrap();

        assert_eq!(actual, expected);
    }

    #[test]
    fn byte_range_chunks_match_sequential_across_arbitrary_splits() {
        let mut file = NamedTempFile::new().unwrap();
        // Mix ASCII, CRLF, multi-byte UTF-8 emojis, non-matching lines, and no trailing newline.
        write!(
            file,
            "match alpha 🦀\r\nskip line\nmatch beta 🚀✨\nno hit\nmatch final line"
        )
        .unwrap();

        let path = file.path().to_path_buf();
        let file_len = std::fs::metadata(&path).unwrap().len();
        let expected = search_files(&[&path], "match").unwrap();

        // Test every possible chunk size from 1 byte (splits mid-UTF8, mid-CRLF, mid-line) up to file_len.
        for chunk_size in [1u64, 2, 3, 5, 7, 13, 32, file_len] {
            let mut offset = 0u64;
            let mut base_line = 0usize;
            let mut actual = Vec::new();

            while offset < file_len {
                let end = (offset + chunk_size).min(file_len);
                let lines_scanned = search_file_range_streaming(
                    &path,
                    "match",
                    offset,
                    end,
                    |filename, local_line, line| {
                        actual.push(MatchRecord {
                            filename: filename.to_string(),
                            line_number: base_line + local_line,
                            line: line.to_string(),
                        });
                        Ok(())
                    },
                    |_, _, _| {},
                )
                .unwrap();

                base_line += lines_scanned as usize;
                offset = end;
            }

            assert_eq!(actual, expected, "mismatch for chunk_size={chunk_size}");
        }
    }

    #[test]
    fn merge_intermediate_partitions_applies_line_offsets() {
        let p1 = NamedTempFile::new().unwrap();
        let p2 = NamedTempFile::new().unwrap();

        {
            let mut w = BinaryMatchWriter::new(File::create(p1.path()).unwrap()).unwrap();
            w.write_match("large.txt", 1, "first chunk match").unwrap();
            w.finish().unwrap();
        }
        {
            let mut w = BinaryMatchWriter::new(File::create(p2.path()).unwrap()).unwrap();
            w.write_match("large.txt", 2, "second chunk match").unwrap();
            w.finish().unwrap();
        }

        let partitions = [
            MergePartition {
                path: p1.path(),
                line_offset: 0,
            },
            MergePartition {
                path: p2.path(),
                line_offset: 100,
            },
        ];

        let mut merged = Vec::new();
        let count = merge_intermediate_partitions(&partitions, |r| {
            merged.push(r.clone());
            Ok(())
        })
        .unwrap();

        assert_eq!(count, 2);
        assert_eq!(merged[0].line_number, 1);
        assert_eq!(merged[1].line_number, 102);
    }
}
