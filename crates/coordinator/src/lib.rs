use protocol::Task;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

const LEASE_DURATION: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq)]
enum TaskState {
    Pending,
    Running,
    Done,
}

#[derive(Debug)]
pub enum TaskPoll {
    Assigned(Task),
    Wait,
    Finished,
}

#[derive(Debug, PartialEq)]
pub enum RegistryError {
    DuplicateTaskId,
    AttemptIdExhausted,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TaskProgress {
    pub bytes_processed: u64,
    pub lines_processed: u64,
    pub matches_found: u64,
}

pub struct TaskRecord {
    pub task: Task,
    state: TaskState,
    pub assigned_worker: Option<String>,
    pub lease_expiry: Option<Instant>,
    pub output_location: Option<String>,
    pub progress: TaskProgress,
}

pub struct Registry {
    tasks: HashMap<u64, TaskRecord>,
}

impl Registry {
    pub fn new() -> Self {
        Self {
            tasks: HashMap::new(),
        }
    }

    // Add a task, rejecting duplicate IDs
    pub fn add_task(&mut self, task: Task) -> Result<(), RegistryError> {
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
                output_location: None,
                progress: TaskProgress::default(),
            },
        );

        Ok(())
    }

    // Assign the lowest-ID pending task
    pub fn assign_task(&mut self, worker_id: &str) -> Result<Option<Task>, RegistryError> {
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
    pub fn complete_task(&mut self, task_id: u64, attempt_id: u64, worker_id: &str) -> bool {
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
    pub fn complete_task_with_output(
        &mut self,
        task_id: u64,
        attempt_id: u64,
        worker_id: &str,
        output_location: String,
    ) -> bool {
        let Some(record) = self.tasks.get_mut(&task_id) else {
            return false;
        };

        if record.state != TaskState::Running
            || record.task.attempt_id != attempt_id
            || record.assigned_worker.as_deref() != Some(worker_id)
        {
            return false;
        }

        record.state = TaskState::Done;
        record.assigned_worker = None;
        record.lease_expiry = None;
        record.output_location = Some(output_location);

        true
    }

    pub fn renew_lease(&mut self, task_id: u64, attempt_id: u64, worker_id: &str) -> bool {
        self.renew_lease_at(task_id, attempt_id, worker_id, Instant::now())
    }

    fn renew_lease_at(
        &mut self,
        task_id: u64,
        attempt_id: u64,
        worker_id: &str,
        now: Instant,
    ) -> bool {
        let Some(record) = self.tasks.get_mut(&task_id) else {
            return false;
        };

        if record.state != TaskState::Running
            || record.task.attempt_id != attempt_id
            || record.assigned_worker.as_deref() != Some(worker_id)
            || record.lease_expiry.is_none_or(|expiry| expiry <= now)
        {
            return false;
        }

        record.lease_expiry = Some(now + LEASE_DURATION);

        true
    }
    pub fn record_heartbeat(
        &mut self,
        task_id: u64,
        attempt_id: u64,
        worker_id: &str,
        progress: TaskProgress,
    ) -> bool {
        self.record_heartbeat_at(task_id, attempt_id, worker_id, progress, Instant::now())
    }

    fn record_heartbeat_at(
        &mut self,
        task_id: u64,
        attempt_id: u64,
        worker_id: &str,
        progress: TaskProgress,
        now: Instant,
    ) -> bool {
        let Some(record) = self.tasks.get_mut(&task_id) else {
            return false;
        };

        if record.state != TaskState::Running
            || record.task.attempt_id != attempt_id
            || record.assigned_worker.as_deref() != Some(worker_id)
            || record.lease_expiry.is_none_or(|expiry| expiry <= now)
        {
            return false;
        }

        record.progress = progress;
        record.lease_expiry = Some(now + LEASE_DURATION);

        true
    }
    // Requeue a failed task
    pub fn fail_task(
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
        record.progress = TaskProgress::default();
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
                record.progress = TaskProgress::default();
            }
        }

        Ok(())
    }
    pub fn aggregation_snapshot(&self) -> Option<Vec<String>> {
        if self.tasks.is_empty() || self.tasks.values().any(|r| r.state != TaskState::Done) {
            return None;
        }

        let mut outputs: Vec<_> = self
            .tasks
            .iter()
            .map(|(id, record)| Some((*id, record.output_location.clone()?)))
            .collect::<Option<Vec<_>>>()?;

        outputs.sort_by_key(|(id, _)| *id);

        Some(outputs.into_iter().map(|(_, path)| path).collect())
    }
    pub fn poll_task(&mut self, worker_id: &str) -> Result<TaskPoll, RegistryError> {
        if let Some(task) = self.assign_task(worker_id)? {
            return Ok(TaskPoll::Assigned(task));
        }

        if self
            .tasks
            .values()
            .all(|record| record.state == TaskState::Done)
        {
            return Ok(TaskPoll::Finished);
        }

        Ok(TaskPoll::Wait)
    }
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

    #[test]
    fn valid_heartbeat_renews_lease() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let task = registry.assign_task("worker-A").unwrap().unwrap();

        let old_expiry = registry.tasks[&1].lease_expiry.unwrap();
        let now = Instant::now();

        assert!(registry.renew_lease_at(task.task_id, task.attempt_id, "worker-A", now));

        let new_expiry = registry.tasks[&1].lease_expiry.unwrap();

        assert!(new_expiry > old_expiry);
        assert_eq!(new_expiry, now + LEASE_DURATION);
    }

    #[test]
    fn reject_heartbeat_from_wrong_worker() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        registry.assign_task("worker-A").unwrap();

        assert!(!registry.renew_lease(1, 1, "worker-B"));
    }

    #[test]
    fn reject_stale_attempt_heartbeat() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        registry.assign_task("worker-A").unwrap();

        assert!(!registry.renew_lease(1, 2, "worker-A"));
    }

    #[test]
    fn reject_heartbeat_after_lease_expiry() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        registry.assign_task("worker-A").unwrap();

        let expired_time = Instant::now() + Duration::from_secs(11);

        assert!(!registry.renew_lease_at(1, 1, "worker-A", expired_time));
    }
    #[test]
    fn valid_heartbeat_updates_progress() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let task = registry.assign_task("worker-A").unwrap().unwrap();
        let old_expiry = registry.tasks[&1].lease_expiry.unwrap();

        let progress = TaskProgress {
            bytes_processed: 1024,
            lines_processed: 50,
            matches_found: 5,
        };

        assert!(registry.record_heartbeat(task.task_id, task.attempt_id, "worker-A", progress,));

        let record = &registry.tasks[&1];

        assert_eq!(record.progress, progress);
        assert!(record.lease_expiry.unwrap() > old_expiry);
    }
    #[test]
    fn invalid_heartbeat_does_not_update_progress() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        registry.assign_task("worker-A").unwrap();

        let progress = TaskProgress {
            bytes_processed: 1024,
            lines_processed: 50,
            matches_found: 5,
        };

        assert!(!registry.record_heartbeat(1, 1, "worker-B", progress,));

        assert_eq!(registry.tasks[&1].progress, TaskProgress::default());
    }
    #[test]
    fn progress_resets_after_reassignment() {
        let mut registry = Registry::new();
        registry.add_task(create_task()).unwrap();

        let task = registry.assign_task("worker-A").unwrap().unwrap();

        let progress = TaskProgress {
            bytes_processed: 2048,
            lines_processed: 100,
            matches_found: 10,
        };

        assert!(registry.record_heartbeat(task.task_id, task.attempt_id, "worker-A", progress,));

        assert!(
            registry
                .fail_task(task.task_id, task.attempt_id, "worker-A")
                .unwrap()
        );

        let new_task = registry.assign_task("worker-B").unwrap().unwrap();

        assert_eq!(new_task.attempt_id, 2);
        assert_eq!(registry.tasks[&1].progress, TaskProgress::default());
    }
}
