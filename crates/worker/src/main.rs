use grep_engine::{BinaryMatchWriter, search_file_range_streaming, search_files_streaming};
use protocol::{CoordinatorMessage, Task, TaskPhase, WorkerMessage};
use std::{
    fs::{self, File},
    io::{self, BufWriter},
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::BufReader,
    net::{TcpStream, tcp::OwnedWriteHalf},
    sync::{Mutex, oneshot},
    task::JoinHandle,
    time::{Instant, interval_at},
};

type SharedWriter = Arc<Mutex<OwnedWriteHalf>>;

const PHASE_EXECUTING: u8 = 0;
const PHASE_WRITING_OUTPUT: u8 = 1;
const OUTPUT_BUFFER_SIZE: usize = 64 * 1024;

// Shared progress state for a worker task.
#[derive(Default)]
struct Progress {
    bytes_processed: AtomicU64,
    lines_processed: AtomicU64,
    matches_found: AtomicU64,
}

fn execute_and_write_task(
    task: &Task,
    progress: &Progress,
    phase: &AtomicU8,
) -> io::Result<(String, u64, u64)> {
    fs::create_dir_all("output")?;

    let path = format!(
        "output/task-{}-attempt-{}.bin",
        task.task_id, task.attempt_id
    );
    let temp_path = format!("{path}.tmp");
    let total_started = std::time::Instant::now();

    let mut files = task.files.clone();
    files.sort();

    let write_result = (|| -> io::Result<(u64, u64)> {
        let file = File::create(&temp_path)?;
        let buf_writer = BufWriter::with_capacity(OUTPUT_BUFFER_SIZE, file);
        let mut match_writer = BinaryMatchWriter::new(buf_writer)?;

        let search_started = std::time::Instant::now();
        let mut matches_written = 0u64;

        let on_progress = |bytes, lines, matches| {
            progress.bytes_processed.store(bytes, Ordering::Relaxed);
            progress.lines_processed.store(lines, Ordering::Relaxed);
            progress.matches_found.store(matches, Ordering::Relaxed);
        };

        let lines_scanned = match task.byte_range {
            Some(range) => {
                if files.len() != 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "Byte-range task must specify exactly one file",
                    ));
                }

                search_file_range_streaming(
                    &files[0],
                    &task.pattern,
                    range.start,
                    range.end,
                    |filename, line_number, line| {
                        matches_written += 1;
                        match_writer.write_match(filename, line_number, line)
                    },
                    on_progress,
                )?
            }
            None => search_files_streaming(
                &files,
                &task.pattern,
                |filename, line_number, line| {
                    matches_written += 1;
                    match_writer.write_match(filename, line_number, line)
                },
                on_progress,
            )?,
        };

        let search_duration = search_started.elapsed();
        phase.store(PHASE_WRITING_OUTPUT, Ordering::Relaxed);

        let flush_started = std::time::Instant::now();
        let buf_writer = match_writer.finish()?;
        let bytes_written = buf_writer.get_ref().metadata()?.len();
        // Ensure file contents are synced before atomic publish.
        buf_writer.get_ref().sync_all()?;
        let flush_duration = flush_started.elapsed();

        drop(buf_writer);
        fs::rename(&temp_path, &path)?;

        println!(
            "Task {}: streamed {} matches ({} lines) | {} bytes | search+encode: {:?} | flush+sync: {:?}",
            task.task_id,
            matches_written,
            lines_scanned,
            bytes_written,
            search_duration,
            flush_duration
        );

        Ok((matches_written, lines_scanned))
    })();

    match write_result {
        Ok((matches_written, lines_scanned)) => {
            println!(
                "Task {}: total execution+output time: {:?}",
                task.task_id,
                total_started.elapsed()
            );
            Ok((path, matches_written, lines_scanned))
        }
        Err(error) => {
            let _ = fs::remove_file(&temp_path);
            Err(error)
        }
    }
}

async fn send_message(writer: &SharedWriter, message: &WorkerMessage) -> io::Result<()> {
    let mut writer = writer.lock().await;
    protocol::write_message(&mut *writer, message).await
}

async fn send_heartbeats(
    writer: SharedWriter,
    worker_id: String,
    task_id: u64,
    attempt_id: u64,
    progress: Arc<Progress>,
    phase: Arc<AtomicU8>,
    mut stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    let mut interval = interval_at(
        Instant::now() + Duration::from_secs(3),
        Duration::from_secs(3),
    );

    loop {
        tokio::select! {
            _ = &mut stop => {
                return Ok(());
            }

            _ = interval.tick() => {
                let heartbeat = WorkerMessage::Heartbeat {
                    task_id,
                    worker_id: worker_id.clone(),
                    attempt_id,
                    bytes_processed: progress.bytes_processed.load(Ordering::Relaxed),
                    lines_processed: progress.lines_processed.load(Ordering::Relaxed),
                    matches_found: progress.matches_found.load(Ordering::Relaxed),
                    phase: match phase.load(Ordering::Relaxed) {
                        PHASE_WRITING_OUTPUT => TaskPhase::WritingOutput,
                        _ => TaskPhase::Executing,
                    },
                };

                send_message(&writer, &heartbeat).await?;
                println!("Heartbeat sent for task {task_id}");
            }
        }
    }
}

async fn stop_heartbeats(
    stop: oneshot::Sender<()>,
    handle: JoinHandle<io::Result<()>>,
) -> io::Result<()> {
    let _ = stop.send(());

    match handle.await {
        Ok(result) => result,
        Err(error) => Err(io::Error::new(
            io::ErrorKind::Other,
            format!("Heartbeat task failed: {error}"),
        )),
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let delay_secs = std::env::var("WORKER_DELAY_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);

    let stream = TcpStream::connect("127.0.0.1:7878").await?;
    let (read_half, write_half) = stream.into_split();

    let mut reader = BufReader::new(read_half);
    let writer = Arc::new(Mutex::new(write_half));

    send_message(&writer, &WorkerMessage::RegisterWorker).await?;

    let response: Option<CoordinatorMessage> = protocol::read_message(&mut reader).await?;

    let worker_id = match response {
        Some(CoordinatorMessage::RegisterAccepted { worker_id }) => {
            println!("Registered as {worker_id}");
            worker_id
        }
        _ => {
            eprintln!("Registration failed");
            return Ok(());
        }
    };

    loop {
        send_message(
            &writer,
            &WorkerMessage::RequestTask {
                worker_id: worker_id.clone(),
            },
        )
        .await?;

        let response: Option<CoordinatorMessage> = protocol::read_message(&mut reader).await?;

        let task = match response {
            Some(CoordinatorMessage::TaskAssigned { task }) => task,

            Some(CoordinatorMessage::Wait) => {
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }

            Some(CoordinatorMessage::JobFinished) => {
                println!("All tasks completed. Shutting down.");
                break;
            }

            Some(CoordinatorMessage::Shutdown) => {
                println!("Coordinator requested shutdown.");
                break;
            }

            None => {
                eprintln!("Coordinator closed the connection");
                break;
            }

            Some(message) => {
                eprintln!("Unexpected coordinator response: {message:?}");
                break;
            }
        };

        println!("Executing task {}", task.task_id);

        // Create shared progress state for this task.
        let progress = Arc::new(Progress::default());

        let phase = Arc::new(AtomicU8::new(PHASE_EXECUTING));

        // Start heartbeats for this task.
        let (stop_tx, stop_rx) = oneshot::channel();

        let heartbeat_handle = tokio::spawn(send_heartbeats(
            Arc::clone(&writer),
            worker_id.clone(),
            task.task_id,
            task.attempt_id,
            Arc::clone(&progress),
            Arc::clone(&phase),
            stop_rx,
        ));

        // Optional delay for failure-recovery experiments.
        if delay_secs > 0 {
            println!("Delaying task {} for {delay_secs} seconds", task.task_id);
            tokio::time::sleep(Duration::from_secs(delay_secs)).await;
        }

        // Run streaming grep + grouped binary encoding outside the async runtime.
        let task_for_exec = task.clone();
        let exec_progress = Arc::clone(&progress);
        let exec_phase = Arc::clone(&phase);

        let exec_result = match tokio::task::spawn_blocking(move || {
            execute_and_write_task(&task_for_exec, &exec_progress, &exec_phase)
        })
        .await
        {
            Ok(result) => result,
            Err(error) => Err(io::Error::other(format!(
                "Task execution panicked or was cancelled: {error}"
            ))),
        };

        let (output_location, matches_written, lines_scanned) = match exec_result {
            Ok(result) => result,
            Err(error) => {
                stop_heartbeats(stop_tx, heartbeat_handle).await?;

                let failure = WorkerMessage::TaskFailed {
                    task_id: task.task_id,
                    worker_id: worker_id.clone(),
                    attempt_id: task.attempt_id,
                    reason: error.to_string(),
                };

                send_message(&writer, &failure).await?;
                eprintln!("Task failed: {error}");
                continue;
            }
        };

        println!(
            "Task {} found {} matching lines; saved to {output_location}",
            task.task_id, matches_written
        );

        // Stop heartbeats before reporting completion.
        stop_heartbeats(stop_tx, heartbeat_handle).await?;

        let completion = WorkerMessage::TaskCompleted {
            task_id: task.task_id,
            worker_id: worker_id.clone(),
            attempt_id: task.attempt_id,
            output_location,
            lines_scanned,
        };

        send_message(&writer, &completion).await?;
        println!("Task {} completed", task.task_id);
    }

    println!("{worker_id} finished");
    Ok(())
}
