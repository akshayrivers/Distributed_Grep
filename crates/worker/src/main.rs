use grep_engine::{MatchRecord, search_files};
use protocol::{CoordinatorMessage, Task, WorkerMessage};
use std::{
    error::Error,
    fs::{self, File},
};
use tokio::{io::BufReader, net::TcpStream};

fn save_results(task: &Task, records: &[MatchRecord]) -> Result<String, Box<dyn Error>> {
    fs::create_dir_all("output")?;

    let path = format!(
        "output/task-{}-attempt-{}.json",
        task.task_id, task.attempt_id
    );

    let file = File::create(&path)?;
    serde_json::to_writer_pretty(file, records)?;

    Ok(path)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let stream = TcpStream::connect("127.0.0.1:7878").await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    // Register worker
    protocol::write_message(&mut write_half, &WorkerMessage::RegisterWorker).await?;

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

    // Keep requesting tasks until none are available
    loop {
        protocol::write_message(
            &mut write_half,
            &WorkerMessage::RequestTask {
                worker_id: worker_id.clone(),
            },
        )
        .await?;

        let response: Option<CoordinatorMessage> = protocol::read_message(&mut reader).await?;

        let task = match response {
            Some(CoordinatorMessage::TaskAssigned { task }) => {
                println!("Received task {}", task.task_id);
                task
            }
            Some(CoordinatorMessage::NoTaskAvailable) => {
                println!("No more tasks available");
                break;
            }
            _ => {
                eprintln!("Unexpected coordinator response");
                break;
            }
        };

        // Execute task
        println!("Executing task {}", task.task_id);

        let records = match search_files(&task.files, &task.pattern) {
            Ok(records) => records,
            Err(error) => {
                let failure = WorkerMessage::TaskFailed {
                    task_id: task.task_id,
                    worker_id: worker_id.clone(),
                    attempt_id: task.attempt_id,
                    reason: error.to_string(),
                };

                protocol::write_message(&mut write_half, &failure).await?;
                eprintln!("Task failed: {error}");
                break;
            }
        };

        println!(
            "Task {} found {} matching lines",
            task.task_id,
            records.len()
        );

        // Save intermediate results
        let output_location = match save_results(&task, &records) {
            Ok(path) => path,
            Err(error) => {
                let failure = WorkerMessage::TaskFailed {
                    task_id: task.task_id,
                    worker_id: worker_id.clone(),
                    attempt_id: task.attempt_id,
                    reason: error.to_string(),
                };

                protocol::write_message(&mut write_half, &failure).await?;
                eprintln!("Could not save results: {error}");
                break;
            }
        };

        println!("Saved results to {output_location}");

        // Report completion
        let completion = WorkerMessage::TaskCompleted {
            task_id: task.task_id,
            worker_id: worker_id.clone(),
            attempt_id: task.attempt_id,
            output_location,
        };

        protocol::write_message(&mut write_half, &completion).await?;

        println!("Task {} completed", task.task_id);
    }

    println!("{worker_id} finished");
    Ok(())
}
