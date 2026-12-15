use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{self, AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Task {
    pub task_id: u64,
    pub attempt_id: u64,
    pub files: Vec<String>,
    pub pattern: String,
    #[serde(default)]
    pub byte_range: Option<ByteRange>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TaskPhase {
    Executing,
    WritingOutput,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum WorkerMessage {
    RegisterWorker,
    RequestTask {
        worker_id: String,
    },
    TaskCompleted {
        task_id: u64,
        worker_id: String,
        attempt_id: u64,
        output_location: String,
        #[serde(default)]
        lines_scanned: u64,
    },
    TaskFailed {
        task_id: u64,
        worker_id: String,
        attempt_id: u64,
        reason: String,
    },
    Heartbeat {
        task_id: u64,
        worker_id: String,
        attempt_id: u64,
        bytes_processed: u64,
        lines_processed: u64,
        matches_found: u64,
        phase: TaskPhase,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum CoordinatorMessage {
    RegisterAccepted { worker_id: String },
    TaskAssigned { task: Task },
    Wait,
    JobFinished,
    Shutdown,
}

// JSON Framing
// Sending one JSON message followed by a newline
pub async fn write_message<W, T>(writer: &mut W, message: &T) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let mut data =
        serde_json::to_vec(message).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    data.push(b'\n');

    writer.write_all(&data).await?;
    writer.flush().await?;

    Ok(())
}

// Read one \n delimited JSON message
// Returns None when when the connection closes
pub async fn read_message<R, T>(reader: &mut R) -> io::Result<Option<T>>
where
    R: AsyncBufRead + Unpin,
    T: DeserializeOwned,
{
    let mut line = String::new();

    let bytes_read = reader.read_line(&mut line).await?;

    if bytes_read == 0 {
        return Ok(None);
    }

    let message =
        serde_json::from_str(&line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    Ok(Some(message))
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_serialization_roundtrip() {
        let task = Task {
            task_id: 1,
            attempt_id: 2,
            files: vec!["a.txt".into(), "b.txt".into()],
            pattern: "hello".into(),
            byte_range: Some(ByteRange {
                start: 0,
                end: 1024,
            }),
        };

        let json = serde_json::to_string(&task).unwrap();
        let decoded: Task = serde_json::from_str(&json).unwrap();

        assert_eq!(task, decoded);
    }

    #[test]
    fn worker_message_serialization_roundtrip() {
        let messages = vec![
            WorkerMessage::RegisterWorker,
            WorkerMessage::RequestTask {
                worker_id: "worker-1".into(),
            },
            WorkerMessage::TaskCompleted {
                task_id: 1,
                worker_id: "worker-1".into(),
                attempt_id: 2,
                output_location: "output/1.bin".into(),
                lines_scanned: 42,
            },
            WorkerMessage::TaskFailed {
                task_id: 1,
                worker_id: "worker-1".into(),
                attempt_id: 2,
                reason: "File not found".into(),
            },
            WorkerMessage::Heartbeat {
                task_id: 1,
                worker_id: "worker-1".into(),
                attempt_id: 2,
                bytes_processed: 5,
                lines_processed: 1,
                matches_found: 1,
                phase: TaskPhase::Executing,
            },
        ];

        for message in messages {
            let json = serde_json::to_string(&message).unwrap();
            let decoded: WorkerMessage = serde_json::from_str(&json).unwrap();

            assert_eq!(message, decoded);
        }
    }

    #[test]
    fn coordinator_message_serialization_roundtrip() {
        let task = Task {
            task_id: 1,
            attempt_id: 1,
            files: vec!["a.txt".into()],
            pattern: "hello".into(),
            byte_range: None,
        };

        let messages = vec![
            CoordinatorMessage::RegisterAccepted {
                worker_id: "worker-1".into(),
            },
            CoordinatorMessage::TaskAssigned { task },
            CoordinatorMessage::Wait,
            CoordinatorMessage::JobFinished,
            CoordinatorMessage::Shutdown,
        ];

        for message in messages {
            let json = serde_json::to_string(&message).unwrap();
            let decoded: CoordinatorMessage = serde_json::from_str(&json).unwrap();

            assert_eq!(message, decoded);
        }
    }
}

#[cfg(test)]
mod framing_tests {
    use super::*;
    use tokio::io::{BufReader, duplex};

    #[tokio::test]
    async fn message_round_trip() {
        let (mut tx, rx) = duplex(1024);
        let mut reader = BufReader::new(rx);

        let original = WorkerMessage::RegisterWorker;

        write_message(&mut tx, &original).await.unwrap();

        let received: Option<WorkerMessage> = read_message(&mut reader).await.unwrap();

        assert_eq!(received, Some(original));
    }

    #[tokio::test]
    async fn connection_close_returns_none() {
        let (tx, rx) = duplex(1024);
        drop(tx);

        let mut reader = BufReader::new(rx);

        let received: Option<WorkerMessage> = read_message(&mut reader).await.unwrap();

        assert_eq!(received, None);
    }
}
