use regex::Regex;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};

#[derive(Debug, PartialEq, Clone, serde::Serialize, serde::Deserialize)]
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

    search_file_tracking(
        path,
        regex,
        &mut bytes_processed,
        &mut lines_processed,
        &mut matches_found,
        &mut |_, _, _| {},
    )
}

fn search_file_tracking<F>(
    path: impl AsRef<Path>,
    regex: &Regex,
    bytes_processed: &mut u64,
    lines_processed: &mut u64,
    matches_found: &mut u64,
    on_progress: &mut F,
) -> io::Result<Vec<MatchRecord>>
where
    F: FnMut(u64, u64, u64),
{
    let file = File::open(&path)?;
    let mut reader = BufReader::new(file);

    let filename = path.as_ref().display().to_string();
    let mut results = Vec::new();
    let mut line = String::new();
    let mut line_number = 0;

    loop {
        line.clear();

        let bytes_read = reader.read_line(&mut line)?;

        if bytes_read == 0 {
            break;
        }

        *bytes_processed += bytes_read as u64;
        *lines_processed += 1;
        line_number += 1;

        let content = line.trim_end_matches(['\r', '\n']);

        if regex.is_match(content) {
            *matches_found += 1;

            results.push(MatchRecord {
                filename: filename.clone(),
                line_number,
                line: content.to_string(),
            });
        }

        on_progress(*bytes_processed, *lines_processed, *matches_found);
    }

    Ok(results)
}

// Search multiple files sequentially
pub fn search_files<P: AsRef<Path>>(paths: &[P], pattern: &str) -> io::Result<Vec<MatchRecord>> {
    search_files_with_progress(paths, pattern, |_, _, _| {})
}

// New API with progress reporting.
pub fn search_files_with_progress<P, F>(
    paths: &[P],
    pattern: &str,
    mut on_progress: F,
) -> io::Result<Vec<MatchRecord>>
where
    P: AsRef<Path>,
    F: FnMut(u64, u64, u64),
{
    let regex = Regex::new(pattern).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

    let mut results = Vec::new();

    let mut bytes_processed = 0;
    let mut lines_processed = 0;
    let mut matches_found = 0;

    for path in paths {
        results.extend(search_file_tracking(
            path,
            &regex,
            &mut bytes_processed,
            &mut lines_processed,
            &mut matches_found,
            &mut on_progress,
        )?);
    }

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
}
