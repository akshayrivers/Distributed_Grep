use serde::{Serialize,Deserialize};
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq)]
pub struct Task{
    pub task_id:u64,
    pub attempt_id: u64,
    pub files: Vec<String>,
    pub pattern: String,
}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq)]
pub enum WorkerMessage{
    RegisterWorker,
    RequestTask{
        worker_id: String,
    },
    TaskCompleted{
        task_id: u64,
        worker_id:String,
        attempt_id: u64,
        output_location: String,
    },
    TaskFailed{
        task_id:u64,
        worker_id: String,
        attempt_id: u64,
        reason: String,
    },
}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq)]
pub enum CoordinatorMessage{
    RegisterAccepted{
        worker_id: String
    },
    TaskAssigned{
        task: Task,
    },
    NoTaskAvailable,
    Shutdown,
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
                output_location: "output/1.txt".into(),
            },
            WorkerMessage::TaskFailed {
                task_id: 1,
                worker_id: "worker-1".into(),
                attempt_id: 2,
                reason: "File not found".into(),
            },
        ];

        for message in messages {
            let json = serde_json::to_string(&message).unwrap();
            let decoded: WorkerMessage =
                serde_json::from_str(&json).unwrap();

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
        };

        let messages = vec![
            CoordinatorMessage::RegisterAccepted {
                worker_id: "worker-1".into(),
            },
            CoordinatorMessage::TaskAssigned { task },
            CoordinatorMessage::NoTaskAvailable,
            CoordinatorMessage::Shutdown,
        ];

        for message in messages {
            let json = serde_json::to_string(&message).unwrap();
            let decoded: CoordinatorMessage =
                serde_json::from_str(&json).unwrap();

            assert_eq!(message, decoded);
        }
    }
}

