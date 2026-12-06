use protocol::{CoordinatorMessage, WorkerMessage};
use tokio::{io::BufReader, net::TcpStream};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let stream = TcpStream::connect("127.0.0.1:7878").await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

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

    protocol::write_message(
        &mut write_half,
        &WorkerMessage::RequestTask {
            worker_id: worker_id.clone(),
        },
    )
    .await?;

    let response: Option<CoordinatorMessage> = protocol::read_message(&mut reader).await?;

    match response {
        Some(CoordinatorMessage::TaskAssigned { task }) => {
            println!("Received task {}", task.task_id);
            println!("Pattern: {}", task.pattern);
            println!("Files: {:?}", task.files);
        }
        Some(CoordinatorMessage::NoTaskAvailable) => {
            println!("No task available");
            return Ok(());
        }
        _ => {
            eprintln!("Unexpected coordinator response");
            return Ok(());
        }
    }

    // Keep the connection alive until task execution is implemented.
    std::future::pending::<()>().await;

    Ok(())
}
