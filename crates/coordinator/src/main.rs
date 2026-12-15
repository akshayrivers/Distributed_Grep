use grep_engine::{MergePartition, merge_intermediate_partitions};
use protocol::*;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use tokio::{
    io::BufReader,
    net::{TcpListener, TcpStream},
    time::{Duration, interval},
};

use std::time::Instant;

use coordinator::{CompletedPartition, Registry, TaskHealth, TaskPoll, TaskProgress};
type SharedRegistry = Arc<Mutex<Registry>>;

const AGGREGATION_BUFFER_SIZE: usize = 64 * 1024;
const DEFAULT_CHUNK_SIZE_BYTES: u64 = 16 * 1024 * 1024;

fn build_tasks_for_files(
    files: &[String],
    pattern: &str,
    chunk_size_bytes: u64,
) -> io::Result<Vec<Task>> {
    let mut tasks = Vec::new();
    let mut next_task_id = 1u64;

    for file in files {
        let file_len = fs::metadata(file)?.len();

        if chunk_size_bytes == 0 || file_len <= chunk_size_bytes {
            tasks.push(Task {
                task_id: next_task_id,
                attempt_id: 1,
                files: vec![file.clone()],
                pattern: pattern.to_string(),
                byte_range: None,
            });
            next_task_id += 1;
            continue;
        }

        let mut start = 0u64;
        while start < file_len {
            let end = start.saturating_add(chunk_size_bytes).min(file_len);
            tasks.push(Task {
                task_id: next_task_id,
                attempt_id: 1,
                files: vec![file.clone()],
                pattern: pattern.to_string(),
                byte_range: Some(ByteRange { start, end }),
            });
            next_task_id += 1;
            start = end;
        }
    }

    Ok(tasks)
}

fn build_merge_partitions(partitions: Vec<CompletedPartition>) -> Vec<MergePartition<PathBuf>> {
    let mut file_line_offsets: HashMap<String, usize> = HashMap::new();
    let mut merge_inputs = Vec::with_capacity(partitions.len());

    for partition in partitions {
        let line_offset = if partition.byte_range.is_some() && partition.files.len() == 1 {
            let entry = file_line_offsets
                .entry(partition.files[0].clone())
                .or_insert(0);
            let offset = *entry;
            *entry = entry.saturating_add(partition.lines_scanned as usize);
            offset
        } else {
            0
        };

        merge_inputs.push(MergePartition {
            path: PathBuf::from(partition.output_location),
            line_offset,
        });
    }

    merge_inputs
}

fn write_aggregated_json<P: AsRef<Path>>(
    partitions: &[MergePartition<P>],
    final_path: &Path,
) -> io::Result<(u64, u64)> {
    if let Some(parent) = final_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let temp_path = final_path.with_extension("json.tmp");

    let write_result = (|| -> io::Result<(u64, u64)> {
        let file = File::create(&temp_path)?;
        let mut writer = BufWriter::with_capacity(AGGREGATION_BUFFER_SIZE, file);

        writer.write_all(b"[")?;
        let mut first = true;

        let total_matches = merge_intermediate_partitions(partitions, |record| {
            if first {
                writer.write_all(b"\n")?;
                first = false;
            } else {
                writer.write_all(b",\n")?;
            }

            serde_json::to_writer(&mut writer, record)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        })?;

        if !first {
            writer.write_all(b"\n")?;
        }
        writer.write_all(b"]\n")?;

        writer.flush()?;
        writer.get_ref().sync_all()?;
        let bytes_written = writer.get_ref().metadata()?.len();
        drop(writer);

        fs::rename(&temp_path, final_path)?;
        Ok((total_matches, bytes_written))
    })();

    if let Err(error) = write_result {
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }

    write_result
}

fn aggregate_results(partitions: Vec<CompletedPartition>) -> io::Result<()> {
    let started = Instant::now();
    let final_path = Path::new("output/final.json");
    let merge_inputs = build_merge_partitions(partitions);

    let (total_matches, bytes_written) = write_aggregated_json(&merge_inputs, final_path)?;

    println!(
        "Aggregation complete: {total_matches} matches | {bytes_written} bytes | {:?}",
        started.elapsed()
    );

    Ok(())
}

async fn monitor_task_health(registry: SharedRegistry) {
    let mut ticker = interval(Duration::from_secs(3));

    loop {
        ticker.tick().await;

        let (transitions, requeued) = {
            let mut registry = registry.lock().unwrap();
            let requeued = registry.requeue_expired_tasks();
            let transitions = registry.detect_stalled_tasks_at(Instant::now());
            (transitions, requeued)
        };

        match requeued {
            Ok(task_ids) => {
                for task_id in task_ids {
                    eprintln!("Lease expired for task {task_id}; requeued.");
                }
            }
            Err(error) => {
                eprintln!("Failed to requeue expired tasks: {error:?}");
            }
        }

        for (task_id, health) in transitions {
            match health {
                TaskHealth::PotentiallyStalled => {
                    eprintln!(
                        "WARNING: Task {task_id} appears stalled. \
                         Heartbeats are active, but progress has stopped."
                    );
                }
                TaskHealth::Healthy => {
                    println!("Task {task_id} has resumed progress.");
                }
            }
        }
    }
}

async fn handle_worker(stream: TcpStream, next_id: Arc<AtomicU64>, registry: SharedRegistry) {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    // Registration handshake
    let message: Option<WorkerMessage> = match protocol::read_message(&mut reader).await {
        Ok(message) => message,
        Err(error) => {
            eprintln!("Registration read failed: {error}");
            return;
        }
    };

    let worker_id = match message {
        Some(WorkerMessage::RegisterWorker) => {
            let id = next_id.fetch_add(1, Ordering::Relaxed);
            let worker_id = format!("worker-{id}");

            println!("{worker_id} registered");

            let response = CoordinatorMessage::RegisterAccepted {
                worker_id: worker_id.clone(),
            };

            if let Err(error) = protocol::write_message(&mut write_half, &response).await {
                eprintln!("Registration response failed: {error}");
                return;
            }

            worker_id
        }
        None => {
            eprintln!("Worker disconnected before registration");
            return;
        }
        _ => {
            eprintln!("Unexpected registration message");
            return;
        }
    };

    // Handle subsequent worker messages
    loop {
        let message: WorkerMessage = match protocol::read_message(&mut reader).await {
            Ok(Some(message)) => message,
            Ok(None) => {
                println!("{worker_id} disconnected");
                return;
            }
            Err(error) => {
                eprintln!("{worker_id}: read error: {error}");
                return;
            }
        };

        match message {
            WorkerMessage::RequestTask {
                worker_id: request_worker_id,
            } => {
                if request_worker_id != worker_id {
                    eprintln!("Worker ID mismatch");
                    return;
                }

                let response = {
                    let mut registry = registry.lock().unwrap();

                    match registry.poll_task(&worker_id) {
                        Ok(TaskPoll::Assigned(task)) => {
                            println!("Assigned task {} to {}", task.task_id, worker_id);
                            CoordinatorMessage::TaskAssigned { task }
                        }
                        Ok(TaskPoll::Wait) => CoordinatorMessage::Wait,
                        Ok(TaskPoll::Finished) => CoordinatorMessage::JobFinished,
                        Err(error) => {
                            eprintln!("Scheduling error: {error:?}");
                            return;
                        }
                    }
                };

                if let Err(error) = write_message(&mut write_half, &response).await {
                    eprintln!("Failed to send response: {error}");
                    return;
                }
            }

            WorkerMessage::TaskCompleted {
                task_id,
                worker_id: message_worker_id,
                attempt_id,
                output_location,
                lines_scanned,
            } => {
                if message_worker_id != worker_id {
                    eprintln!("Worker ID mismatch");
                    return;
                }

                let snapshot = {
                    let mut registry = registry.lock().unwrap();

                    if registry.complete_task_with_output(
                        task_id,
                        attempt_id,
                        &worker_id,
                        output_location,
                        lines_scanned,
                    ) {
                        registry.aggregation_snapshot()
                    } else {
                        None
                    }
                };

                if let Some(outputs) = snapshot {
                    match tokio::task::spawn_blocking(move || aggregate_results(outputs)).await {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => eprintln!("Aggregation failed: {error}"),
                        Err(error) => eprintln!("Aggregation task failed: {error}"),
                    }
                }
            }

            WorkerMessage::TaskFailed {
                task_id,
                worker_id: failed_by,
                attempt_id,
                reason,
            } if failed_by == worker_id => {
                let result = {
                    let mut registry = registry.lock().unwrap();
                    registry.fail_task(task_id, attempt_id, &worker_id)
                };

                match result {
                    Ok(true) => {
                        println!("Task {task_id} failed: {reason}. Requeued.");
                    }
                    Ok(false) => {
                        println!("Rejected stale failure report for task {task_id}");
                    }
                    Err(error) => {
                        eprintln!("Could not requeue task {task_id}: {error:?}");
                    }
                }
            }
            WorkerMessage::Heartbeat {
                task_id,
                worker_id: message_worker_id,
                attempt_id,
                bytes_processed,
                lines_processed,
                matches_found,
                phase,
            } => {
                if message_worker_id != worker_id {
                    eprintln!("Heartbeat rejected: worker ID mismatch");
                    return;
                }

                let progress = TaskProgress {
                    bytes_processed,
                    lines_processed,
                    matches_found,
                };

                let accepted = {
                    let mut registry = registry.lock().unwrap();
                    registry.record_heartbeat(task_id, attempt_id, &worker_id, progress, phase)
                };

                if accepted {
                    println!(
                        "Heartbeat acknowledged: task {task_id} | \
                         bytes: {bytes_processed} | \
                         lines: {lines_processed} | \
                         matches: {matches_found}"
                    );
                } else {
                    println!("Heartbeat rejected for task {task_id}");
                }
            }
            _ => {
                eprintln!("{worker_id}: unexpected message");
                return;
            }
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);

    let pattern = args.next().unwrap_or_else(|| {
        eprintln!("Usage: coordinator <pattern> <file1> [file2 ...]");
        std::process::exit(1);
    });

    let files: Vec<String> = args.collect();

    if files.is_empty() {
        eprintln!("Provide at least one input file");
        std::process::exit(1);
    }

    let chunk_size_bytes = std::env::var("CHUNK_SIZE_MB")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map(|mb| mb.saturating_mul(1024 * 1024))
        .unwrap_or(DEFAULT_CHUNK_SIZE_BYTES);

    let tasks = build_tasks_for_files(&files, &pattern, chunk_size_bytes)?;
    println!(
        "Planned {} task(s) across {} file(s) (chunk size: {} bytes)",
        tasks.len(),
        files.len(),
        chunk_size_bytes
    );

    let mut registry = Registry::new();

    for task in tasks {
        registry.add_task(task).expect("Failed to add task");
    }

    let registry = Arc::new(Mutex::new(registry));

    let monitor_registry = Arc::clone(&registry);

    tokio::spawn(async move {
        monitor_task_health(monitor_registry).await;
    });

    let next_id = Arc::new(AtomicU64::new(1));

    let listener = TcpListener::bind("127.0.0.1:7878").await?;

    println!("Coordinator listening on 127.0.0.1:7878");

    loop {
        let (stream, address) = listener.accept().await?;
        println!("Connection from {address}");

        let next_id = Arc::clone(&next_id);
        let registry = Arc::clone(&registry);

        tokio::spawn(async move {
            handle_worker(stream, next_id, registry).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use grep_engine::{BinaryMatchWriter, MatchRecord};
    use tempfile::NamedTempFile;

    #[test]
    fn streaming_aggregation_produces_valid_sorted_json() {
        let p1 = NamedTempFile::new().unwrap();
        let p2 = NamedTempFile::new().unwrap();
        let out_dir = tempfile::tempdir().unwrap();
        let out_path = out_dir.path().join("final.json");

        {
            let mut w = BinaryMatchWriter::new(File::create(p1.path()).unwrap()).unwrap();
            w.write_match("b.txt", 3, "b3").unwrap();
            w.finish().unwrap();
        }
        {
            let mut w = BinaryMatchWriter::new(File::create(p2.path()).unwrap()).unwrap();
            w.write_match("a.txt", 1, "a1").unwrap();
            w.finish().unwrap();
        }

        let (count, _) = write_aggregated_json(
            &[
                MergePartition {
                    path: p1.path(),
                    line_offset: 0,
                },
                MergePartition {
                    path: p2.path(),
                    line_offset: 0,
                },
            ],
            &out_path,
        )
        .unwrap();
        assert_eq!(count, 2);

        let parsed: Vec<MatchRecord> =
            serde_json::from_reader(File::open(&out_path).unwrap()).unwrap();
        assert_eq!(
            parsed,
            vec![
                MatchRecord {
                    filename: "a.txt".into(),
                    line_number: 1,
                    line: "a1".into(),
                },
                MatchRecord {
                    filename: "b.txt".into(),
                    line_number: 3,
                    line: "b3".into(),
                },
            ]
        );
    }

    #[test]
    fn streaming_aggregation_handles_zero_matches() {
        let p1 = NamedTempFile::new().unwrap();
        let out_dir = tempfile::tempdir().unwrap();
        let out_path = out_dir.path().join("final.json");

        {
            let w = BinaryMatchWriter::new(File::create(p1.path()).unwrap()).unwrap();
            w.finish().unwrap();
        }

        let (count, _) = write_aggregated_json(
            &[MergePartition {
                path: p1.path(),
                line_offset: 0,
            }],
            &out_path,
        )
        .unwrap();
        assert_eq!(count, 0);

        let parsed: Vec<MatchRecord> =
            serde_json::from_reader(File::open(&out_path).unwrap()).unwrap();
        assert!(parsed.is_empty());
    }

    #[test]
    fn chunking_and_prefix_sum_offsets_match_sequential() {
        let mut f1 = NamedTempFile::new().unwrap();
        writeln!(f1, "error one").unwrap();
        writeln!(f1, "ok line").unwrap();
        writeln!(f1, "error three").unwrap();
        writeln!(f1, "error four").unwrap();

        let path = f1.path().display().to_string();
        let tasks = build_tasks_for_files(std::slice::from_ref(&path), "error", 10).unwrap();
        assert!(tasks.len() > 1);

        let mut completed = Vec::new();
        let dir = tempfile::tempdir().unwrap();

        for task in tasks {
            let range = task.byte_range.unwrap();
            let out_path = dir.path().join(format!("task-{}.bin", task.task_id));
            let mut writer = BinaryMatchWriter::new(File::create(&out_path).unwrap()).unwrap();

            let lines_scanned = grep_engine::search_file_range_streaming(
                &path,
                &task.pattern,
                range.start,
                range.end,
                |filename, local_line, line| writer.write_match(filename, local_line, line),
                |_, _, _| {},
            )
            .unwrap();
            writer.finish().unwrap();

            completed.push(CompletedPartition {
                task_id: task.task_id,
                files: task.files,
                byte_range: Some(range),
                output_location: out_path.display().to_string(),
                lines_scanned,
            });
        }

        let merge_inputs = build_merge_partitions(completed);
        let final_path = dir.path().join("final.json");
        let (count, _) = write_aggregated_json(&merge_inputs, &final_path).unwrap();
        assert_eq!(count, 3);

        let parsed: Vec<MatchRecord> =
            serde_json::from_reader(File::open(&final_path).unwrap()).unwrap();
        let expected = grep_engine::search_files(&[&path], "error").unwrap();
        assert_eq!(parsed, expected);
    }
}
