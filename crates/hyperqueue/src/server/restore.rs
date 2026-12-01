use crate::common::error::HqError;
use crate::common::manager::info::GetManagerInfo;
use crate::server::autoalloc::{AllocationId, QueueId, QueueParameters, select_allocation_queue};
use crate::server::client::{submit_job_desc, validate_submit};
use crate::server::event::journal::JournalReader;
use crate::server::event::payload::EventPayload;
use crate::server::job::{Job, JobTaskState, StartedTaskData, SubmittedJobDescription};
use crate::server::state::State;
use crate::transfer::messages::{JobDescription, SubmitRequest};
use crate::worker::start::RunningTaskContext;
use std::path::Path;
use tako::control::ServerRef;
use tako::gateway::TaskSubmit;
use tako::resources::ResourceDescriptor;
use tako::{InstanceId, ItemId, JobId, JobTaskId, Map, TaskId, WorkerId};

struct RestorerTaskInfo {
    state: JobTaskState,
    instance_id: Option<InstanceId>,
    crash_counter: u32,
}

impl RestorerTaskInfo {
    fn is_completed(&self) -> bool {
        match self.state {
            JobTaskState::Waiting | JobTaskState::Running { .. } => false,
            JobTaskState::Finished { .. }
            | JobTaskState::Failed { .. }
            | JobTaskState::Canceled { .. }
            | JobTaskState::Aborted { .. } => true,
        }
    }
}

struct RestorerJob {
    job_desc: JobDescription,
    submit_descs: Vec<SubmittedJobDescription>,
    tasks: Map<JobTaskId, RestorerTaskInfo>,
    is_open: bool,
    cancel_reason: String,
}

pub struct Queue {
    pub queue_id: QueueId,
    pub params: Box<QueueParameters>,
    pub worker_resources: Option<ResourceDescriptor>,
}

fn is_task_completed(tasks: &Map<JobTaskId, RestorerTaskInfo>, task_id: JobTaskId) -> bool {
    tasks.get(&task_id).is_some_and(|tt| tt.is_completed())
}

impl RestorerJob {
    pub fn restore_job(
        self,
        job_id: JobId,
        state: &mut State,
        server_ref: &ServerRef,
    ) -> crate::Result<Vec<TaskSubmit>> {
        log::debug!("Restoring job {job_id}");
        let job = Job::new(job_id, self.job_desc, self.is_open);
        state.add_job(job);
        let mut result: Vec<TaskSubmit> = Vec::new();
        for submit in self.submit_descs {
            if let Some(e) = validate_submit(state.get_job(job_id), &submit.description().task_desc)
            {
                return Err(HqError::GenericError(format!(
                    "Job validation failed {e:?}"
                )));
            }
            let mut new_tasks = submit_job_desc(
                state,
                server_ref,
                job_id,
                submit.description().clone(),
                submit.submitted_at(),
            );
            let job = state.get_job_mut(job_id).unwrap();
            let submitted_ids: Vec<JobTaskId> =
                new_tasks.tasks.iter().map(|t| t.id.job_task_id()).collect();

            new_tasks.tasks.retain_mut(|t| {
                t.task_deps
                    .retain(|d| !is_task_completed(&self.tasks, d.job_task_id()));
                !is_task_completed(&self.tasks, t.id.job_task_id())
            });

            for task_id in submitted_ids {
                if let (Some(task), Some(job_task)) =
                    (self.tasks.get(&task_id), job.tasks.get_mut(&task_id))
                {
                    if task.crash_counter > 0 || task.instance_id.is_some() {
                        new_tasks.adjust_instance_id_and_crash_counters.insert(
                            TaskId::new(job_id, task_id),
                            (
                                task.instance_id.map(|x| x.as_num() + 1).unwrap_or(0).into(),
                                task.crash_counter,
                            ),
                        );
                    }
                    match &task.state {
                        JobTaskState::Waiting | JobTaskState::Running { .. } => continue,
                        JobTaskState::Finished { .. } => job.counters.n_finished_tasks += 1,
                        JobTaskState::Failed { .. } => job.counters.n_failed_tasks += 1,
                        JobTaskState::Canceled { .. } => job.counters.n_canceled_tasks += 1,
                        JobTaskState::Aborted { .. } => job.counters.n_aborted_tasks += 1,
                    }
                    job_task.state = task.state.clone();
                }
            }
            if !new_tasks.tasks.is_empty() {
                result.push(new_tasks);
            }
        }
        Ok(result)
    }

    pub fn new(job_desc: JobDescription, is_open: bool) -> Self {
        RestorerJob {
            job_desc,
            submit_descs: Vec::new(),
            tasks: Map::new(),
            is_open,
            cancel_reason: String::default(),
        }
    }

    pub fn add_submit(&mut self, submit: SubmittedJobDescription) {
        self.submit_descs.push(submit)
    }

    pub fn increase_crash_counters(&mut self, worker_id: WorkerId) {
        for task in self.tasks.values_mut() {
            match &task.state {
                JobTaskState::Running { started_data }
                    if started_data.worker_ids.contains(&worker_id) =>
                {
                    task.crash_counter += 1;
                }
                _ => {}
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct StateRestorer {
    jobs: Map<JobId, RestorerJob>,
    max_job_id: <JobId as ItemId>::IdType,
    max_worker_id: <WorkerId as ItemId>::IdType,
    queue_to_worker_resources: Map<QueueId, ResourceDescriptor>,
    /// Queues that have submitted an allocation with the given id (see
    /// [`crate::server::autoalloc::AutoAllocState`] for why there can be several).
    allocation_to_queue_id: Map<AllocationId, Vec<QueueId>>,
    truncate_size: Option<u64>,
    queues: Map<QueueId, Box<QueueParameters>>,
    max_queue_id: QueueId,
    server_uid: String,
}

impl StateRestorer {
    pub fn job_id_counter(&self) -> <JobId as ItemId>::IdType {
        self.max_job_id + 1
    }
    pub fn worker_id_counter(&self) -> WorkerId {
        (self.max_worker_id + 1).into()
    }
    pub fn queue_id_counter(&self) -> QueueId {
        self.max_queue_id + 1
    }
    pub fn truncate_size(&self) -> Option<u64> {
        self.truncate_size
    }

    pub fn take_server_uid(&mut self) -> String {
        std::mem::take(&mut self.server_uid)
    }

    pub fn restore_jobs_and_queues(
        mut self,
        state: &mut State,
        server_ref: &ServerRef,
    ) -> crate::Result<(Vec<TaskSubmit>, Vec<Queue>)> {
        let mut jobs = Vec::new();
        for (job_id, job) in self.jobs {
            let mut new_jobs = job.restore_job(job_id, state, server_ref)?;
            jobs.append(&mut new_jobs);
        }
        let queues: Vec<Queue> = self
            .queues
            .into_iter()
            .map(|(queue_id, params)| {
                let worker_resources = self.queue_to_worker_resources.remove(&queue_id);
                Queue {
                    queue_id,
                    params,
                    worker_resources,
                }
            })
            .collect();

        Ok((jobs, queues))
    }

    fn add_job(&mut self, job_id: JobId, job: RestorerJob) {
        self.jobs.insert(job_id, job);
        self.max_job_id = self.max_job_id.max(job_id.as_num());
    }

    fn get_job_mut(&mut self, job_id: JobId) -> Option<&mut RestorerJob> {
        self.jobs.get_mut(&job_id)
    }

    pub fn load_event_file(&mut self, path: &Path) -> crate::Result<()> {
        log::debug!("Loading event file {}", path.display());
        let mut event_reader = JournalReader::open(path)?;
        for event in &mut event_reader {
            let event = event.map_err(|error| {
                crate::Error::DeserializationError(format!(
                    "Journal load error: {error:?}.\nIt appears that the journal file is corrupted."
                ))
            })?;
            match event.payload {
                EventPayload::WorkerConnected(worker_id, config) => {
                    log::debug!("Replaying: WorkerConnected {worker_id}");
                    self.max_worker_id = self.max_worker_id.max(worker_id.as_num());

                    // If we see a worker connected from an allocation, it should have occurred
                    // in the log *after* the corresponding allocation has been submitted from a
                    // queue.
                    if let Some(info) = config.get_manager_info()
                        && let Some(queues) = self.allocation_to_queue_id.get(&info.allocation_id)
                        && let Some(queue_id) = select_allocation_queue(queues, info.queue_id)
                    {
                        self.queue_to_worker_resources
                            .insert(queue_id, config.resources);
                    }
                }
                EventPayload::WorkerLost(worker_id, reason) => {
                    if reason.is_failure() {
                        for job in self.jobs.values_mut() {
                            job.increase_crash_counters(worker_id);
                        }
                    }
                }
                EventPayload::WorkerOverviewReceived(_)
                | EventPayload::WorkerDrainChanged(_, _) => {}
                EventPayload::Submit {
                    job_id,
                    closed_job,
                    serialized_desc,
                } => {
                    log::debug!("Replaying: JobTasksCreated {job_id}");
                    let submit_request: SubmitRequest = serialized_desc.deserialize()?;
                    if closed_job {
                        let mut job = RestorerJob::new(submit_request.job_desc, false);
                        job.add_submit(SubmittedJobDescription::at(
                            event.time,
                            submit_request.submit_desc,
                        ));
                        self.add_job(job_id, job);
                    } else if let Some(job) = self.get_job_mut(job_id) {
                        job.add_submit(SubmittedJobDescription::at(
                            event.time,
                            submit_request.submit_desc,
                        ));
                    } else {
                        log::warn!("Ignoring submit attachment to an non-existing job")
                    }
                }
                EventPayload::JobCompleted(job_id) => {
                    log::debug!("Replaying: JobCompleted {job_id}");
                    self.jobs.remove(&job_id);
                }
                EventPayload::TaskStarted {
                    task_id,
                    instance_id,
                    worker_ids,
                    rv_id,
                } => {
                    log::debug!("Replaying: TaskStarted {task_id} {instance_id} {worker_ids:?}");
                    if let Some(job) = self.jobs.get_mut(&task_id.job_id()) {
                        job.tasks.insert(
                            task_id.job_task_id(),
                            RestorerTaskInfo {
                                state: JobTaskState::Running {
                                    started_data: StartedTaskData {
                                        start_date: event.time,
                                        context: RunningTaskContext { instance_id },
                                        worker_ids,
                                        rv_id,
                                    },
                                },
                                instance_id: Some(instance_id),
                                crash_counter: 0,
                            },
                        );
                    }
                }
                EventPayload::TaskFinished { task_id } => {
                    log::debug!("Replaying: TaskFinished {task_id}");
                    if let Some(job) = self.jobs.get_mut(&task_id.job_id()) {
                        let task = job.tasks.get_mut(&task_id.job_task_id()).unwrap();
                        task.state = match std::mem::replace(&mut task.state, JobTaskState::Waiting)
                        {
                            JobTaskState::Running { started_data } => JobTaskState::Finished {
                                started_data,
                                end_date: event.time,
                            },
                            _ => panic!("Invalid task state"),
                        }
                    }
                }
                EventPayload::TaskFailed { task_id, error } => {
                    log::debug!("Replaying: TaskFailed {task_id}");
                    if let Some(job) = self.jobs.get_mut(&task_id.job_id()) {
                        if let Some(task) = job.tasks.get_mut(&task_id.job_task_id()) {
                            task.state =
                                match std::mem::replace(&mut task.state, JobTaskState::Waiting) {
                                    JobTaskState::Running { started_data } => {
                                        JobTaskState::Failed {
                                            started_data: Some(started_data),
                                            end_date: event.time,
                                            error,
                                        }
                                    }
                                    _ => panic!("Invalid task state"),
                                }
                        } else {
                            // The task failed before it was started
                            job.tasks.insert(
                                task_id.job_task_id(),
                                RestorerTaskInfo {
                                    state: JobTaskState::Failed {
                                        started_data: None,
                                        end_date: event.time,
                                        error,
                                    },
                                    instance_id: None,
                                    crash_counter: 0,
                                },
                            );
                        }
                    }
                }
                EventPayload::TasksCanceled { task_ids } => {
                    log::debug!("Replaying: TasksCanceled {task_ids:?}");
                    for task_id in task_ids {
                        if let Some(job) = self.jobs.get_mut(&task_id.job_id()) {
                            let task = job.tasks.get_mut(&task_id.job_task_id());
                            if let Some(task) = task {
                                task.state =
                                    match std::mem::replace(&mut task.state, JobTaskState::Waiting)
                                    {
                                        JobTaskState::Running { started_data } => {
                                            JobTaskState::Canceled {
                                                started_data: Some(started_data),
                                                cancelled_date: event.time,
                                            }
                                        }
                                        _ => JobTaskState::Canceled {
                                            started_data: None,
                                            cancelled_date: event.time,
                                        },
                                    }
                            } else {
                                job.tasks.insert(
                                    task_id.job_task_id(),
                                    RestorerTaskInfo {
                                        state: JobTaskState::Canceled {
                                            started_data: None,
                                            cancelled_date: event.time,
                                        },
                                        instance_id: None,
                                        crash_counter: 0,
                                    },
                                );
                            }
                        }
                    }
                }
                EventPayload::TasksAborted { task_ids } => {
                    log::debug!("Replaying: TasksAborted {task_ids:?}");
                    for task_id in task_ids {
                        if let Some(job) = self.jobs.get_mut(&task_id.job_id()) {
                            let task = job.tasks.get_mut(&task_id.job_task_id());
                            if let Some(task) = task {
                                task.state =
                                    match std::mem::replace(&mut task.state, JobTaskState::Waiting)
                                    {
                                        JobTaskState::Running { started_data } => {
                                            JobTaskState::Aborted {
                                                started_data: Some(started_data),
                                                cancelled_date: event.time,
                                            }
                                        }
                                        _ => JobTaskState::Aborted {
                                            started_data: None,
                                            cancelled_date: event.time,
                                        },
                                    }
                            } else {
                                job.tasks.insert(
                                    task_id.job_task_id(),
                                    RestorerTaskInfo {
                                        state: JobTaskState::Aborted {
                                            started_data: None,
                                            cancelled_date: event.time,
                                        },
                                        instance_id: None,
                                        crash_counter: 0,
                                    },
                                );
                            }
                        }
                    }
                }
                EventPayload::AllocationQueueCreated(queue_id, params) => {
                    assert!(self.queues.insert(queue_id, params).is_none());
                    self.max_queue_id = self.max_queue_id.max(queue_id);
                }
                EventPayload::AllocationQueueRemoved(queue_id) => {
                    self.queues.remove(&queue_id);
                }
                EventPayload::AllocationQueued {
                    allocation_id,
                    queue_id,
                    ..
                } => {
                    let queues = self
                        .allocation_to_queue_id
                        .entry(allocation_id)
                        .or_default();
                    if !queues.contains(&queue_id) {
                        queues.push(queue_id);
                    }
                }
                EventPayload::AllocationStarted(_, _) => {}
                EventPayload::AllocationFinished(_, _) => {}
                EventPayload::ServerStart { server_uid } => self.server_uid = server_uid,
                EventPayload::ServerStop => { /* Do nothing */ }
                EventPayload::IdCounters {
                    max_job_id,
                    max_worker_id,
                } => {
                    self.max_job_id = self.max_job_id.max(max_job_id.as_num());
                    self.max_worker_id = self.max_worker_id.max(max_worker_id.as_num());
                }
                EventPayload::JobOpen(job_id, job_description) => {
                    let job = RestorerJob::new(job_description, true);
                    self.add_job(job_id, job);
                }
                EventPayload::JobClose(job_id) => {
                    self.jobs.get_mut(&job_id).unwrap().is_open = false;
                }
                EventPayload::JobCancel {
                    job_id,
                    cancel_reason,
                } => {
                    self.jobs.get_mut(&job_id).unwrap().cancel_reason = cancel_reason;
                }
                EventPayload::TaskNotify(_) | EventPayload::JobIdle(_) => {}
            }
        }
        if event_reader.contains_partial_data() {
            self.truncate_size = Some(event_reader.position())
        }
        Ok(())
    }
}
