use protocol::*;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tokio::io::{self, AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

const LEASE_DURATION: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq)]
enum TaskState {
    Pending,
    Running,
    Done,
}

#[derive(Debug, PartialEq)]
enum RegistryError {
    DuplicateTaskId,
    AttemptIdExhausted,
}

struct TaskRecord {
    task: Task,
    state: TaskState,
    assigned_worker: Option<String>,
    lease_expiry: Option<Instant>,
}

struct Registry {
    tasks: HashMap<u64, TaskRecord>,
}

impl Registry {
    fn new() -> Self {
        Self {
            tasks: HashMap::new(),
        }
    }

    // Add a task, rejecting duplicate IDs
    fn add_task(&mut self, task: Task) -> Result<(), RegistryError> {
        let task_id = task.task_id;

        if self.tasks.contains_key(&task_id) {
            return Err(RegistryError::DuplicateTaskId);
        }

        self.tasks.insert(
            task_id,
            TaskRecord {
                task,
                state: TaskState::Pending,
                assigned_worker: None,
                lease_expiry: None,
            },
        );

        Ok(())
    }

    // Assign the lowest-ID pending task
    fn assign_task(&mut self, worker_id: &str) -> Result<Option<Task>, RegistryError> {
        let now = Instant::now();

        self.requeue_expired_tasks_at(now)?;

        let task_id = self
            .tasks
            .iter()
            .filter(|(_, record)| record.state == TaskState::Pending)
            .map(|(id, _)| *id)
            .min();

        let Some(task_id) = task_id else {
            return Ok(None);
        };

        let record = self.tasks.get_mut(&task_id).unwrap();

        record.state = TaskState::Running;
        record.assigned_worker = Some(worker_id.to_string());
        record.lease_expiry = Some(now + LEASE_DURATION);

        Ok(Some(record.task.clone()))
    }

    // Complete a task only if the worker and attempt are valid
    fn complete_task(&mut self, task_id: u64, attempt_id: u64, worker_id: &str) -> bool {
        if let Some(record) = self.tasks.get_mut(&task_id) {
            if record.state != TaskState::Running
                || record.task.attempt_id != attempt_id
                || record.assigned_worker.as_deref() != Some(worker_id)
            {
                return false;
            }

            record.state = TaskState::Done;
            record.assigned_worker = None;
            record.lease_expiry = None;

            return true;
        }

        false
    }

    // Requeue a failed task
    fn fail_task(
        &mut self,
        task_id: u64,
        attempt_id: u64,
        worker_id: &str,
    ) -> Result<bool, RegistryError> {
        let Some(record) = self.tasks.get_mut(&task_id) else {
            return Ok(false);
        };

        if record.state != TaskState::Running
            || record.task.attempt_id != attempt_id
            || record.assigned_worker.as_deref() != Some(worker_id)
        {
            return Ok(false);
        }

        let next_attempt = record
            .task
            .attempt_id
            .checked_add(1)
            .ok_or(RegistryError::AttemptIdExhausted)?;

        record.task.attempt_id = next_attempt;
        record.state = TaskState::Pending;
        record.assigned_worker = None;
        record.lease_expiry = None;

        Ok(true)
    }

    // Separate clock input makes lease expiry testable without sleeping
    fn requeue_expired_tasks_at(&mut self, now: Instant) -> Result<(), RegistryError> {
        for record in self.tasks.values_mut() {
            let expired = record.state == TaskState::Running
                && record.lease_expiry.is_some_and(|expiry| expiry <= now);

            if expired {
                let next_attempt = record
                    .task
                    .attempt_id
                    .checked_add(1)
                    .ok_or(RegistryError::AttemptIdExhausted)?;

                record.task.attempt_id = next_attempt;
                record.state = TaskState::Pending;
                record.assigned_worker = None;
                record.lease_expiry = None;
            }
        }

        Ok(())
    }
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

    fn create_task() -> Task {
        Task {
            task_id: 1,
            attempt_id: 1,
            files: vec!["data/input.txt".into()],
            pattern: "hello".into(),
        }
    }

    #[test]
    fn assign_pending_task() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let task = registry.assign_task("worker-A").unwrap().unwrap();

        assert_eq!(task.task_id, 1);
        assert_eq!(task.attempt_id, 1);
        assert_eq!(registry.tasks[&1].state, TaskState::Running);
    }

    #[test]
    fn complete_assigned_task() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let task = registry.assign_task("worker-A").unwrap().unwrap();

        assert!(registry.complete_task(task.task_id, task.attempt_id, "worker-A"));

        assert_eq!(registry.tasks[&1].state, TaskState::Done);
    }

    #[test]
    fn reject_wrong_worker_completion() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let task = registry.assign_task("worker-A").unwrap().unwrap();

        assert!(!registry.complete_task(task.task_id, task.attempt_id, "worker-B"));

        assert_eq!(registry.tasks[&1].state, TaskState::Running);
    }

    #[test]
    fn failed_task_is_requeued() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let task = registry.assign_task("worker-A").unwrap().unwrap();

        assert!(
            registry
                .fail_task(task.task_id, task.attempt_id, "worker-A")
                .unwrap()
        );

        let record = &registry.tasks[&1];

        assert_eq!(record.state, TaskState::Pending);
        assert_eq!(record.task.attempt_id, 2);
        assert!(record.assigned_worker.is_none());
    }

    #[test]
    fn reject_stale_completion_after_reassignment() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let old_task = registry.assign_task("worker-A").unwrap().unwrap();

        registry
            .fail_task(old_task.task_id, old_task.attempt_id, "worker-A")
            .unwrap();

        let new_task = registry.assign_task("worker-B").unwrap().unwrap();

        assert_eq!(new_task.attempt_id, 2);

        assert!(!registry.complete_task(old_task.task_id, old_task.attempt_id, "worker-A"));

        assert_eq!(
            registry.tasks[&1].assigned_worker.as_deref(),
            Some("worker-B")
        );
    }

    #[test]
    fn reject_duplicate_task_id() {
        let mut registry = Registry::new();

        registry.add_task(create_task()).unwrap();

        assert_eq!(
            registry.add_task(create_task()),
            Err(RegistryError::DuplicateTaskId)
        );
    }

    #[test]
    fn expired_lease_requeues_task() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        registry.assign_task("worker-A").unwrap();

        let expired_time = Instant::now() + Duration::from_secs(11);

        registry.requeue_expired_tasks_at(expired_time).unwrap();

        let record = &registry.tasks[&1];

        assert_eq!(record.state, TaskState::Pending);
        assert_eq!(record.task.attempt_id, 2);
        assert!(record.assigned_worker.is_none());
    }

    #[test]
    fn expired_task_can_be_reassigned() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let old_task = registry.assign_task("worker-A").unwrap().unwrap();

        let expired_time = Instant::now() + Duration::from_secs(11);
        registry.requeue_expired_tasks_at(expired_time).unwrap();

        let new_task = registry.assign_task("worker-B").unwrap().unwrap();

        assert_eq!(new_task.attempt_id, 2);

        assert!(!registry.complete_task(old_task.task_id, old_task.attempt_id, "worker-A"));

        assert_eq!(
            registry.tasks[&1].assigned_worker.as_deref(),
            Some("worker-B")
        );
    }

    #[test]
    fn reject_attempt_id_overflow() {
        let mut registry = Registry::new();

        let mut task = create_task();
        task.attempt_id = u64::MAX;

        registry.add_task(task).unwrap();

        registry.assign_task("worker-A").unwrap();

        assert_eq!(
            registry.fail_task(1, u64::MAX, "worker-A"),
            Err(RegistryError::AttemptIdExhausted)
        );

        assert_eq!(registry.tasks[&1].state, TaskState::Running);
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
