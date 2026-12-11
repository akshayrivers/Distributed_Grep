use grep_engine::{MatchRecord, reduce_results};
use protocol::*;
use std::fs::{self, File};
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

use coordinator::{Registry, TaskHealth, TaskPoll, TaskProgress};
type SharedRegistry = Arc<Mutex<Registry>>;

fn aggregate_results(output_locations: Vec<String>) -> Result<(), Box<dyn std::error::Error>> {
    let mut partitions: Vec<Vec<MatchRecord>> = Vec::new();

    for location in output_locations {
        let file = File::open(location)?;
        let records: Vec<MatchRecord> = serde_json::from_reader(file)?;
        partitions.push(records);
    }

    let results = reduce_results(partitions);

    fs::create_dir_all("output")?;

    let temp_path = "output/final.json.tmp";
    let final_path = "output/final.json";

    let json = serde_json::to_vec_pretty(&results)?;
    fs::write(temp_path, json)?;
    fs::rename(temp_path, final_path)?;

    println!("Aggregation complete: {} matches", results.len());

    Ok(())
}

async fn monitor_task_health(registry: SharedRegistry) {
    let mut ticker = interval(Duration::from_secs(3));

    loop {
        ticker.tick().await;

        let transitions = {
            let mut registry = registry.lock().unwrap();

            registry.detect_stalled_tasks_at(Instant::now())
        };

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
                    ) {
                        registry.aggregation_snapshot()
                    } else {
                        None
                    }
                };

                if let Some(outputs) = snapshot {
                    if let Err(error) = aggregate_results(outputs) {
                        eprintln!("Aggregation failed: {error}");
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

    let mut registry = Registry::new();

    for (index, file) in files.into_iter().enumerate() {
        let task = Task {
            task_id: (index + 1) as u64,
            attempt_id: 1,
            files: vec![file],
            pattern: pattern.clone(),
        };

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
