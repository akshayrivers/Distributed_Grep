use regex::Regex;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

#[derive(Debug, PartialEq, Clone)]
pub struct MatchRecord {
    pub filename: String,
    pub line_number: usize,
    pub line: String,
}

// Searching one file
// NOTE: We are using Regex library and have not optimised these functions as of now
pub fn search_file(
    path: impl AsRef<Path>,
    regex: &Regex,
) -> io::Result<Vec<MatchRecord>> {
    let contents = fs::read_to_string(&path)?;
    let filename = path.as_ref().display().to_string();

    let mut results = Vec::new();

    for (index, line) in contents.lines().enumerate() {
        if regex.is_match(line) {
            results.push(MatchRecord {
                filename: filename.clone(),
                line_number: index + 1,
                line: line.to_string(),
            });
        }
    }

    Ok(results)
}

// Search multiple files sequentially
pub fn search_files<P: AsRef<Path>>(
    paths: &[P],
    pattern: &str,
) -> io::Result<Vec<MatchRecord>> {
    let regex = Regex::new(pattern)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

    let mut results = Vec::new();

    for path in paths {
        results.extend(search_file(path, &regex)?);
    }

    Ok(results)
}

// NOTE: For now map and reduce are just local functions
// TODO! : Refine the functions with other mechanisms
// Map: execute search over one partition of files.
pub fn map_task(
    paths: &[PathBuf],
    pattern: &str,
) -> io::Result<Vec<MatchRecord>> {
    search_files(paths, pattern)
}

// Reduce: combine and deterministically sort partition results.
// Sorting as it is suggested in the original paper (helps in searching and handling duplicates)
pub fn reduce_results(
    partitions: Vec<Vec<MatchRecord>>,
) -> Vec<MatchRecord> {
    let mut results: Vec<MatchRecord> =
        partitions.into_iter().flatten().collect();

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
    use tempfile::NamedTempFile;
    use std::io::Write;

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
}
