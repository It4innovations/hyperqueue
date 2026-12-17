use crate::gateway::ResourceRequestVariants as ClientResourceRequestVariants;
use crate::gateway::{CrashLimit, DrainMode, LostWorkerReason};
use crate::internal::common::resources::ResourceRqId;
use crate::internal::common::{Map, Set};
use crate::internal::messages::common::TaskFailInfo;
use crate::internal::messages::worker::{
    NewWorkerMsg, TaskIdsMsg, TaskRunningMsg, TaskUpdates, ToWorkerMessage, WorkerTaskUpdate,
};
use crate::internal::scheduler::SchedulerState;
use crate::internal::server::comm::Comm;
use crate::internal::server::core::{Core, CoreSplitMut};
use crate::internal::server::task::ComputeTasksBuilder;
use crate::internal::server::task::{Task, TaskRuntimeState};
use crate::internal::server::taskmap::TaskMap;
use crate::internal::server::worker::{MnRole, Worker, WorkerAssignment};
use crate::internal::server::workermap::WorkerMap;
use crate::resources::ResourceRqMap;
use crate::{ResourceVariantId, TaskId, WorkerId};

pub(crate) fn on_new_worker(core: &mut Core, comm: &mut impl Comm, worker: Worker) {
    comm.broadcast_worker_message(&ToWorkerMessage::NewWorker(NewWorkerMsg {
        worker_id: worker.id,
        address: worker.configuration.listen_address.clone(),
        resources: worker.resources.to_transport(),
    }));

    comm.client()
        .on_worker_new(worker.id, &worker.configuration);

    comm.ask_for_scheduling();
    core.new_worker(worker);
}

fn process_retracted(
    task_map: &mut TaskMap,
    worker_map: &mut WorkerMap,
    comm: &mut impl Comm,
    retracted: Vec<TaskId>,
) {
    if !retracted.is_empty() {
        log::debug!("Retracting task: {:?}", retracted);
        let mut to_workers: Map<WorkerId, Vec<TaskId>> = Map::new();
        for task_id in retracted {
            let task = task_map.get_task_mut(task_id);
            let worker_id = match &task.state {
                TaskRuntimeState::Prefilled { worker_id } => *worker_id,
                _ => unreachable!(),
            };
            to_workers.entry(worker_id).or_default().push(task_id);
            task.state = TaskRuntimeState::Retracting { worker_id };
            worker_map
                .get_worker_mut(worker_id)
                .remove_prefill_task(task_id);
        }
        for (worker_id, task_ids) in to_workers {
            comm.send_worker_message(
                worker_id,
                &ToWorkerMessage::RetractTasks(TaskIdsMsg { ids: task_ids }),
            );
        }
    }
}

pub(crate) fn on_remove_worker(
    core: &mut Core,
    comm: &mut impl Comm,
    worker_id: WorkerId,
    reason: LostWorkerReason,
) {
    log::debug!("Removing worker {worker_id}");

    let mut running_tasks = Vec::new();

    let worker = core.remove_worker(worker_id);
    let CoreSplitMut {
        task_map,
        task_queues,
        worker_map,
        scheduler_state,
        ..
    } = core.split_mut();
    let mut retracted = Vec::new();
    match worker.assignment() {
        WorkerAssignment::Sn(sn) => {
            // The prefilled tasks have to be processed first. Adding a ready task below may
            // dispose a prefill with a lower priority, and the disposed tasks are retracted,
            // which is not possible for tasks of the removed worker.
            for task_id in &sn.prefilled_tasks {
                let task = task_map.get_task_mut(*task_id);
                task.increment_instance_id();
                task.state = TaskRuntimeState::Waiting { unfinished_deps: 0 };
                task_queues
                    .get_mut(task.resource_rq_id)
                    .move_prefilled_task_to_ready(*task_id);
            }
            for task_id in &sn.assigned_tasks {
                let task = task_map.get_task_mut(*task_id);
                if task.is_sn_running() {
                    running_tasks.push(*task_id);
                    task.state = TaskRuntimeState::Waiting { unfinished_deps: 0 };
                } else if task.is_retracting() {
                    assert!(scheduler_state.redirects.remove(task_id).is_some());
                } else {
                    task.state = TaskRuntimeState::Waiting { unfinished_deps: 0 };
                }
                task.increment_instance_id();
                task_queues.add_ready_task(task, &mut retracted);
            }
        }
        WorkerAssignment::Mn(mn) => {
            let task = task_map.get_task_mut(mn.task_id);
            match &mut task.state {
                TaskRuntimeState::RunningMultiNode(ws) => {
                    if worker_id == ws[0] {
                        // Root
                        for worker_id in &ws[1..] {
                            let worker = worker_map.get_worker_mut(*worker_id);
                            worker.reset_mn_task();
                        }
                        task.state = TaskRuntimeState::Waiting { unfinished_deps: 0 };
                        // Like an assigned single-node task, a multi-node task whose start
                        // was not reported by the root yet is not reported as running.
                        if matches!(mn.role, MnRole::Root { started: true }) {
                            running_tasks.push(mn.task_id);
                        }
                        task.increment_instance_id();
                        task_queues.add_ready_task(task, &mut retracted);
                    } else {
                        // Non-Root
                        ws.retain(|&x| x != worker_id);
                    }
                }
                _ => unreachable!(),
            };
        }
    }

    for task in task_map.tasks_mut() {
        match &task.state {
            TaskRuntimeState::Retracting { worker_id: w_id } if worker_id == *w_id => {
                if let Some((target_id, rv_id)) = scheduler_state.redirects.remove(&task.id) {
                    task.state = TaskRuntimeState::Assigned {
                        worker_id: target_id,
                        rv_id,
                    };
                    comm.send_worker_message(
                        target_id,
                        &ComputeTasksBuilder::single_task(task, rv_id, Vec::new()),
                    );
                } else {
                    task.state = TaskRuntimeState::Waiting { unfinished_deps: 0 };
                }
            }
            _ => {}
        }
    }

    process_retracted(task_map, worker_map, comm, retracted);
    //core.reset_stealing_tasks_on_worker(worker_id);

    log::debug!("Running tasks on lost worker {worker_id}: {running_tasks:?}");

    comm.broadcast_worker_message(&ToWorkerMessage::LostWorker(worker_id));

    // IMPORTANT: We need to announce lost worker before failing the jobs
    // so in journal restoration we can detect what tasks were running
    // without explicit logging
    comm.client()
        .on_worker_lost(worker_id, &running_tasks, reason);

    for task_id in running_tasks {
        let task = core.get_task_mut(task_id);
        if CrashLimit::NeverRestart == task.configuration.crash_limit {
            log::debug!("Task {task_id} with never restart flag crashed");
            let error_info = TaskFailInfo {
                message: "Task was running on a lost worker while never restart flag was set."
                    .to_string(),
            };
            task_failed(core, comm, None, task_id, error_info);
        } else if reason.is_failure() && task.increment_crash_counter() {
            let count = task.crash_counter;
            log::debug!("Task {task_id} reached crash limit {count}");
            let error_info = TaskFailInfo {
                message: format!(
                    "Task was running on a worker that was lost; the task has occurred {count} times in this situation and limit was reached."
                ),
            };
            task_failed(core, comm, None, task_id, error_info);
        }
    }

    // A lost root of a multi-node task frees the other workers of the task
    stop_all_idle_drained_workers(core, comm);
    comm.ask_for_scheduling();
}

pub(crate) fn on_new_tasks(core: &mut Core, comm: &mut impl Comm, new_tasks: Vec<Task>) {
    assert!(!new_tasks.is_empty());
    let mut retracted = Vec::new();
    for mut task in new_tasks.into_iter() {
        let mut count = 0;
        task.task_deps.retain(|t| {
            if let Some(task_dep) = core.find_task_mut(*t) {
                task_dep.add_consumer(task.id);
                if !task_dep.is_finished() {
                    count += 1;
                }
                true
            } else {
                false
            }
        });
        assert!(matches!(
            task.state,
            TaskRuntimeState::Waiting { unfinished_deps: 0 }
        ));
        task.state = TaskRuntimeState::Waiting {
            unfinished_deps: count,
        };
        core.add_task(task, &mut retracted);
    }
    let CoreSplitMut {
        task_map,
        worker_map,
        ..
    } = core.split_mut();
    process_retracted(task_map, worker_map, comm, retracted);
    comm.ask_for_scheduling()
}

pub(crate) fn on_task_update(
    core: &mut Core,
    comm: &mut impl Comm,
    worker_id: WorkerId,
    updates: TaskUpdates,
) {
    log::debug!("Task update for {worker_id}");
    // Only the root of a multi-node task sends updates, but the task occupies all its workers
    let is_mn_update = core
        .split()
        .worker_map
        .get(&worker_id)
        .is_some_and(|worker| worker.mn_assignment().is_some());
    let mut need_scheduling = false;
    // This relies on the fact that when worker switching to prefill, it will send Finish, followed by Start
    // And this cannot happen in any other way
    let is_prefill_update = updates.len() == 2
        && matches!(updates[0], WorkerTaskUpdate::Finished { .. })
        && matches!(updates[1], WorkerTaskUpdate::RunningPrefilled { .. });
    for update in updates {
        match update {
            WorkerTaskUpdate::Finished { task_id } => {
                need_scheduling |= task_finished(core, &mut *comm, worker_id, task_id);
            }
            WorkerTaskUpdate::Failed { task_id, info } => {
                task_failed(core, &mut *comm, Some(worker_id), task_id, info);
                need_scheduling = true;
            }
            WorkerTaskUpdate::Running(msg) | WorkerTaskUpdate::RunningPrefilled(msg) => {
                need_scheduling |= task_running(core, &mut *comm, worker_id, msg);
            }
            WorkerTaskUpdate::RejectRequest { task_id, rv_id } => {
                need_scheduling |= task_reject(core, &mut *comm, worker_id, task_id, rv_id);
            }
            WorkerTaskUpdate::EnableRequest {
                resource_rq_id: rq_id,
                rv_id,
            } => {
                request_enabled(core, &mut *comm, worker_id, rq_id, rv_id);
                need_scheduling = true;
            }
        }
    }
    if need_scheduling && !is_prefill_update {
        comm.ask_for_scheduling();
    }
    if is_mn_update {
        stop_all_idle_drained_workers(core, comm);
        return;
    }
    let CoreSplitMut {
        task_map,
        worker_map,
        ..
    } = core.split_mut();
    if let Some(worker) = worker_map.get_mut(&worker_id) {
        stop_drained_worker_if_idle(task_map, worker, comm);
    }
}

/// Sets the drain mode of the given workers.
/// Workers are handled together because `stop_when_idle` needs a scan over all tasks.
pub(crate) fn on_set_worker_drain(
    core: &mut Core,
    comm: &mut impl Comm,
    worker_ids: &[WorkerId],
    drain: Option<DrainMode>,
) {
    log::debug!("Setting drain mode of workers {worker_ids:?} to {drain:?}");
    let CoreSplitMut {
        task_map,
        task_queues,
        worker_map,
        scheduler_state,
        request_map,
        ..
    } = core.split_mut();
    let worker_ids: Set<WorkerId> = worker_ids.iter().copied().collect();
    let mut retracted: Vec<TaskId> = Vec::new();
    for worker_id in &worker_ids {
        let worker = worker_map.get_worker_mut(*worker_id);
        if worker.drain != drain {
            comm.client().on_worker_drain_changed(*worker_id, drain);
        }
        worker.drain = drain;
        worker.drain_retracting.clear();
        if drain.is_some()
            && let Some(assignment) = worker.sn_assignment()
        {
            // Prefilled tasks would be started by the worker itself, so we have to take them back
            retracted.extend(assignment.prefilled_tasks.iter().copied());
        }
    }
    if drain.is_some() {
        for task_id in &retracted {
            let task = task_map.get_task(*task_id);
            task_queues
                .get_mut(task.resource_rq_id)
                .move_prefilled_task_to_ready(*task_id);
        }
        // A task redirected here would be sent to this worker when its retract finishes.
        // Nothing was sent to this worker yet, so the task just returns to the ready queue.
        let redirected: Vec<TaskId> = scheduler_state
            .redirects
            .iter()
            .filter(|(_, (target_id, _))| worker_ids.contains(target_id))
            .map(|(task_id, _)| *task_id)
            .collect();
        for task_id in redirected {
            let task = task_map.get_task(task_id);
            assert!(try_remove_redirection(
                worker_map,
                scheduler_state,
                request_map,
                task_id,
                task.resource_rq_id,
            ));
            task_queues.add_ready_task(task, &mut retracted);
        }
        process_retracted(task_map, worker_map, comm, retracted);
        if drain.is_some_and(|d| d.stop_when_idle) {
            // Besides the tasks retracted above, the scheduler may have retracts from these
            // workers in flight, and such a task may still start before the worker is stopped.
            for task in task_map.tasks() {
                if let TaskRuntimeState::Retracting { worker_id } = task.state
                    && worker_ids.contains(&worker_id)
                {
                    worker_map
                        .get_worker_mut(worker_id)
                        .drain_retracting
                        .push(task.id);
                }
            }
        }
        for worker_id in &worker_ids {
            stop_drained_worker_if_idle(task_map, worker_map.get_worker_mut(*worker_id), comm);
        }
    }
    comm.ask_for_scheduling();
}

/// Checks all workers. It is for events that may free other workers than the one
/// involved in the event (multi-node tasks, task cancellation).
fn stop_all_idle_drained_workers(core: &mut Core, comm: &mut impl Comm) {
    let CoreSplitMut {
        task_map,
        worker_map,
        ..
    } = core.split_mut();
    for worker in worker_map.get_workers_mut() {
        stop_drained_worker_if_idle(task_map, worker, comm);
    }
}

pub(crate) fn stop_drained_worker_if_idle(
    task_map: &TaskMap,
    worker: &mut Worker,
    comm: &mut impl Comm,
) {
    if worker.should_stop_drained(task_map) {
        log::debug!("Drained worker {} is idle, stopping it", worker.id);
        worker.set_stop(LostWorkerReason::Drained);
        comm.send_worker_message(worker.id, &ToWorkerMessage::Stop);
    }
}

fn task_running(
    core: &mut Core,
    comm: &mut impl Comm,
    worker_id: WorkerId,
    message: TaskRunningMsg,
) -> bool {
    log::debug!("Set task={:?} to running state", message.task_id);
    let TaskRunningMsg {
        task_id,
        rv_id,
        context,
    } = message;

    let CoreSplitMut {
        task_map,
        worker_map,
        request_map,
        task_queues,
        scheduler_state,
        ..
    } = core.split_mut();
    let simple_worker_list = &[worker_id];
    let Some(task) = task_map.find_task_mut(task_id) else {
        return false;
    };
    let (worker_ids, need_scheduling) = match &task.state {
        TaskRuntimeState::Assigned {
            worker_id: w_id,
            rv_id: assigned_rv_id,
        } => {
            assert_eq!(*w_id, worker_id);
            assert_eq!(*assigned_rv_id, rv_id);
            task.state = TaskRuntimeState::Running { worker_id, rv_id };
            (simple_worker_list.as_slice(), false)
        }
        TaskRuntimeState::Prefilled { worker_id: w_id } => {
            assert_eq!(*w_id, worker_id);
            task.state = TaskRuntimeState::Running { worker_id, rv_id };
            let rqv = request_map.get(task.resource_rq_id);
            worker_map
                .get_worker_mut(worker_id)
                .task_from_prefilled_to_started(task_id, rqv.get(rv_id));
            task_queues
                .get_mut(task.resource_rq_id)
                .remove(task.id, task.priority());
            (simple_worker_list.as_slice(), false)
        }
        TaskRuntimeState::Retracting { worker_id: w_id } => {
            assert_eq!(*w_id, worker_id);
            comm.ask_for_scheduling();
            task.state = TaskRuntimeState::Running { worker_id, rv_id };
            // We have to call first try_remove_redirection and then insert_sn_task
            // This cannot be done in reverse order because in rare cases
            // we may be in a process of a dummy redirection (from a worker to the same worker).
            // So the task is already assigned to worker_id, and calling insert_sn_task will
            // fail because we are inserting already inserted task.
            // By removing redirections first, we unassign the task so we can later assign it back
            // In theory, we could optimize this special case by doing nothing, but it should be quite rare
            // So I prefer to keep the code simple.
            if !try_remove_redirection(
                worker_map,
                scheduler_state,
                request_map,
                task_id,
                task.resource_rq_id,
            ) {
                // We have tried to retract the task, but it has already started.
                // Without a redirection, the task is still in the ready queue and it has
                // to be removed, otherwise the queue keeps an id of an already removed task.
                task_queues
                    .get_mut(task.resource_rq_id)
                    .remove_if_queued(task.id, task.priority());
            }
            let rqv = request_map.get(task.resource_rq_id);
            worker_map
                .get_worker_mut(worker_id)
                .insert_sn_task(task_id, rqv.get(rv_id));
            (simple_worker_list.as_slice(), false)
        }
        TaskRuntimeState::RunningMultiNode(ws) => {
            // We have received that multi node task is started,
            // Because we do not distinguish between assigned and running state
            // for multi node tasks.
            // (we are not overbooking multi-node tasks, assigned state is not interesting)
            // we already have this task in running state
            // So we do nothing here
            assert_eq!(ws[0], worker_id);
            worker_map
                .get_worker_mut(worker_id)
                .set_mn_task_started(task_id);
            (ws.as_slice(), false)
        }
        TaskRuntimeState::Running { .. }
        | TaskRuntimeState::Waiting { .. }
        | TaskRuntimeState::Finished => {
            unreachable!()
        }
    };
    comm.client()
        .on_task_started(task_id, task.instance_id, worker_ids, rv_id, context);
    need_scheduling
}

fn reset_mn_task_workers(worker_map: &mut WorkerMap, workers: &[WorkerId], task_id: TaskId) {
    for w in workers {
        let worker = worker_map.get_worker_mut(*w);
        assert_eq!(worker.mn_assignment().unwrap().task_id, task_id);
        worker.reset_mn_task();
    }
}

fn task_reject(
    core: &mut Core,
    comm: &mut impl Comm,
    worker_id: WorkerId,
    task_id: TaskId,
    resource_rq_variant: Option<ResourceVariantId>,
) -> bool {
    let CoreSplitMut {
        task_map,
        task_queues,
        worker_map,
        request_map,
        scheduler_state,
        ..
    } = core.split_mut();
    let Some(task) = task_map.find_task_mut(task_id) else {
        log::debug!("Unknown task rejected id={task_id}");
        return false;
    };
    log::debug!(
        "Task id={task_id} (variant={resource_rq_variant:?}) rejected on worker={worker_id}"
    );
    let worker = worker_map.get_worker_mut(worker_id);
    let resource_rq_id = task.resource_rq_id;
    if let Some(rv_id) = resource_rq_variant {
        worker.block_request(resource_rq_id, rv_id);
    }
    match &task.state {
        TaskRuntimeState::Assigned {
            worker_id: w_id,
            rv_id,
        } => {
            if worker_id != *w_id {
                log::debug!("Rejection from invalid worker");
            } else if resource_rq_variant != Some(*rv_id) {
                log::debug!("Rejection invalid variant");
            } else {
                let rq = request_map.get(resource_rq_id).get(*rv_id);
                worker.remove_sn_task(task_id, rq);
            }
        }
        TaskRuntimeState::Prefilled { worker_id: w_id } => {
            if worker_id != *w_id {
                log::debug!("Rejection from invalid worker");
            }
            worker.remove_prefill_task(task_id);
            task_queues
                .get_mut(resource_rq_id)
                .remove_prefilled(task_id);
        }
        TaskRuntimeState::Retracting { worker_id: w_id } => {
            if worker_id != *w_id {
                log::debug!("Rejection from invalid worker");
                return false;
            }
            if let Some((target_id, rv_id)) = scheduler_state.redirects.remove(&task_id) {
                log::debug!("Transferring to {target_id}");
                task.state = TaskRuntimeState::Assigned {
                    worker_id: target_id,
                    rv_id,
                };
                comm.send_worker_message(
                    target_id,
                    &ComputeTasksBuilder::single_task(task, rv_id, Vec::new()),
                );
                return false;
            }
        }
        TaskRuntimeState::Waiting { .. }
        | TaskRuntimeState::Running { .. }
        | TaskRuntimeState::RunningMultiNode(_)
        | TaskRuntimeState::Finished => {
            unreachable!()
        }
    };
    task.state = TaskRuntimeState::Waiting { unfinished_deps: 0 };
    let mut retracted = Vec::new();
    task_queues.add_ready_task(task, &mut retracted);
    process_retracted(task_map, worker_map, comm, retracted);
    true
}

fn request_enabled(
    core: &mut Core,
    _comm: &mut impl Comm,
    worker_id: WorkerId,
    resource_rq_id: ResourceRqId,
    resource_rq_variant: ResourceVariantId,
) {
    let CoreSplitMut { worker_map, .. } = core.split_mut();
    log::debug!(
        "Resource request {resource_rq_id} (variant={resource_rq_variant}) enabled on worker={worker_id}"
    );
    let worker = worker_map.get_worker_mut(worker_id);
    worker.unblock_request(resource_rq_id, resource_rq_variant);
}

pub(crate) fn on_retract_response(
    core: &mut Core,
    comm: &mut impl Comm,
    worker_id: WorkerId,
    task_ids: &[TaskId],
) {
    let CoreSplitMut {
        task_map,
        scheduler_state,
        ..
    } = core.split_mut();
    let mut to_workers: Map<WorkerId, Vec<(TaskId, ResourceVariantId)>> = Map::new();
    for task_id in task_ids {
        let task = task_map.get_task_mut(*task_id);
        if !matches!(task.state, TaskRuntimeState::Retracting { worker_id: w_id } if worker_id == w_id)
        {
            log::debug!("Retracted task {task_id} is in invalid state");
            continue;
        }
        if let Some((target_id, rv_id)) = scheduler_state.redirects.remove(task_id) {
            log::debug!("Task {task_id} retracted and redirected to {target_id}");
            task.state = TaskRuntimeState::Assigned {
                worker_id: target_id,
                rv_id,
            };
            to_workers
                .entry(target_id)
                .or_default()
                .push((*task_id, rv_id));
        } else {
            log::debug!("Task {task_id} retracted, no redirect");
            task.state = TaskRuntimeState::Waiting { unfinished_deps: 0 }
        }
    }
    for (target_id, tasks) in to_workers {
        let mut task_msg_builder = ComputeTasksBuilder::default();
        for (task_id, variant) in &tasks {
            let task = core.get_task_mut(*task_id);
            if let Some(msg) = task_msg_builder.add_task(task, Some(*variant), Vec::new()) {
                comm.send_worker_message(target_id, &msg);
            }
        }
        if let Some(msg) = task_msg_builder.into_last_message() {
            comm.send_worker_message(target_id, &msg);
        }
    }
    // A resolved retract may be the last thing a drained worker was waiting for
    let CoreSplitMut {
        task_map,
        worker_map,
        ..
    } = core.split_mut();
    if let Some(worker) = worker_map.get_mut(&worker_id) {
        stop_drained_worker_if_idle(task_map, worker, comm);
    }
}

fn task_finished(
    core: &mut Core,
    comm: &mut impl Comm,
    worker_id: WorkerId,
    task_id: TaskId,
) -> bool {
    let CoreSplitMut {
        task_map,
        worker_map,
        task_queues,
        request_map,
        scheduler_state,
        ..
    } = core.split_mut();
    let mut retracted = Vec::new();
    if let Some(task) = task_map.find_task_mut(task_id) {
        log::debug!("Task id={} finished on worker={}", task_id, worker_id,);
        let rqv = request_map.get(task.resource_rq_id);

        match &task.state {
            TaskRuntimeState::Assigned {
                worker_id: w_id,
                rv_id,
            }
            | TaskRuntimeState::Running {
                worker_id: w_id,
                rv_id,
            } => {
                assert_eq!(*w_id, worker_id);
                worker_map
                    .get_worker_mut(worker_id)
                    .remove_sn_task(task_id, rqv.get(*rv_id));
            }
            TaskRuntimeState::RunningMultiNode(ws) => {
                assert_eq!(ws[0], worker_id);
                reset_mn_task_workers(worker_map, ws, task_id);
            }
            TaskRuntimeState::Retracting { worker_id: w_id } => {
                assert_eq!(*w_id, worker_id);
                if !try_remove_redirection(
                    worker_map,
                    scheduler_state,
                    request_map,
                    task_id,
                    task.resource_rq_id,
                ) {
                    task_queues
                        .get_mut(task.resource_rq_id)
                        .remove_if_queued(task.id, task.priority());
                }
            }
            TaskRuntimeState::Prefilled { .. }
            | TaskRuntimeState::Waiting { .. }
            | TaskRuntimeState::Finished => {
                unreachable!()
            }
        }
        task.state = TaskRuntimeState::Finished;
        comm.client().on_task_finished(task_id);
    } else {
        log::debug!("Unknown task finished id={task_id}");
        return false;
    }

    let consumers: Vec<TaskId> = {
        let task = task_map.get_task(task_id);
        task.get_consumers().iter().copied().collect()
    };

    for consumer in consumers {
        let t = task_map.get_task_mut(consumer);
        if t.decrease_unfinished_deps() {
            task_queues.add_ready_task(t, &mut retracted);
        }
    }
    let CoreSplitMut {
        task_map,
        worker_map,
        ..
    } = core.split_mut();
    process_retracted(task_map, worker_map, comm, retracted);
    let state = core.remove_task(task_id);
    assert!(matches!(state, TaskRuntimeState::Finished));
    true
}

/// Returns true if a redirection was found (and removed).
/// A task with a redirection was already taken out of the ready queue by the scheduler,
/// a retracting task without a redirection is still waiting in the ready queue.
fn try_remove_redirection(
    worker_map: &mut WorkerMap,
    scheduler_state: &mut SchedulerState,
    request_map: &ResourceRqMap,
    task_id: TaskId,
    resource_rq_id: ResourceRqId,
) -> bool {
    if let Some((worker_id, rv_id)) = scheduler_state.redirects.remove(&task_id) {
        let worker = worker_map.get_worker_mut(worker_id);
        let rq = request_map.get(resource_rq_id).get(rv_id);
        worker.remove_sn_task(task_id, rq);
        true
    } else {
        false
    }
}

fn task_failed(
    core: &mut Core,
    comm: &mut impl Comm,
    worker_id: Option<WorkerId>,
    task_id: TaskId,
    error_info: TaskFailInfo,
) {
    let consumers: Vec<TaskId> = {
        let CoreSplitMut {
            task_map,
            worker_map,
            request_map,
            task_queues,
            scheduler_state,
            ..
        } = core.split_mut();
        if let Some(task) = task_map.find_task(task_id) {
            log::debug!("Task task_id={task_id} failed");
            if let Some(worker_id) = worker_id {
                if request_map.get(task.resource_rq_id).is_multi_node() {
                    let ws = task.mn_placement().unwrap();
                    assert_eq!(ws[0], worker_id);
                    reset_mn_task_workers(worker_map, ws, task_id);
                } else {
                    match &task.state {
                        TaskRuntimeState::Assigned {
                            worker_id: w,
                            rv_id,
                        }
                        | TaskRuntimeState::Running {
                            worker_id: w,
                            rv_id,
                        } => {
                            assert_eq!(worker_id, *w);
                            let rqv = request_map.get(task.resource_rq_id);
                            worker_map
                                .get_worker_mut(worker_id)
                                .remove_sn_task(task_id, rqv.get(*rv_id));
                        }
                        TaskRuntimeState::Prefilled { worker_id: w } => {
                            assert_eq!(worker_id, *w);
                            task_queues
                                .get_mut(task.resource_rq_id)
                                .remove_prefilled(task_id);
                            worker_map
                                .get_worker_mut(worker_id)
                                .remove_prefill_task(task_id);
                        }
                        TaskRuntimeState::Retracting { worker_id: w } => {
                            assert_eq!(worker_id, *w);
                            if !try_remove_redirection(
                                worker_map,
                                scheduler_state,
                                request_map,
                                task_id,
                                task.resource_rq_id,
                            ) {
                                task_queues
                                    .get_mut(task.resource_rq_id)
                                    .remove_if_queued(task.id, task.priority());
                            }
                        }
                        _ => {}
                    }
                }
            } else {
                assert!(task.is_waiting())
            }
            let mut s = Set::new();
            task.collect_recursive_consumers(task_map, &mut s);
            s.into_iter().collect()
        } else {
            log::debug!("Unknown task failed");
            return;
        }
    };

    for &consumer in &consumers {
        log::debug!("Task={consumer} canceled because of failed dependency");
        assert!(matches!(
            core.remove_task(consumer),
            TaskRuntimeState::Waiting { .. }
        ));
    }
    let state = core.remove_task(task_id);
    if worker_id.is_some() {
        assert!(matches!(
            state,
            TaskRuntimeState::Assigned { .. }
                | TaskRuntimeState::Prefilled { .. }
                | TaskRuntimeState::Retracting { .. }
                | TaskRuntimeState::Running { .. }
                | TaskRuntimeState::RunningMultiNode(_)
        ));
    } else {
        assert!(matches!(state, TaskRuntimeState::Waiting { .. }));
    }
    drop(state);
    let cancel_ids = comm.client().on_task_error(task_id, consumers, error_info);
    if !cancel_ids.is_empty() {
        on_cancel_tasks(core, comm, &cancel_ids);
    }
}

pub(crate) fn on_cancel_tasks(core: &mut Core, comm: &mut impl Comm, task_ids: &[TaskId]) {
    let mut to_unregister = Set::with_capacity(task_ids.len());
    let mut running_ids: Map<WorkerId, Vec<TaskId>> = Map::default();

    log::debug!("Canceling {} tasks", task_ids.len());

    let CoreSplitMut {
        task_map,
        worker_map,
        request_map,
        task_queues,
        scheduler_state,
        ..
    } = core.split_mut();
    for &task_id in task_ids {
        log::debug!("Canceling task id={task_id}");
        if let Some(task) = task_map.find_task(task_id) {
            to_unregister.insert(task_id);
            task.collect_recursive_consumers(task_map, &mut to_unregister);
            match task.state {
                TaskRuntimeState::Waiting { .. } => {
                    comm.ask_for_scheduling();
                }
                TaskRuntimeState::Assigned {
                    worker_id: w_id,
                    rv_id,
                }
                | TaskRuntimeState::Running {
                    worker_id: w_id,
                    rv_id,
                } => {
                    let rqv = request_map.get(task.resource_rq_id);
                    worker_map
                        .get_worker_mut(w_id)
                        .remove_sn_task(task_id, rqv.get(rv_id));
                    running_ids.entry(w_id).or_default().push(task_id);
                    comm.ask_for_scheduling();
                }
                TaskRuntimeState::RunningMultiNode(ref ws) => {
                    for w_id in ws {
                        worker_map.get_worker_mut(*w_id).reset_mn_task();
                    }
                    running_ids.entry(ws[0]).or_default().push(task_id);
                    comm.ask_for_scheduling();
                }
                TaskRuntimeState::Retracting { worker_id } => {
                    try_remove_redirection(
                        worker_map,
                        scheduler_state,
                        request_map,
                        task_id,
                        task.resource_rq_id,
                    );
                    running_ids.entry(worker_id).or_default().push(task_id);
                    comm.ask_for_scheduling();
                }
                TaskRuntimeState::Prefilled { worker_id: w_id } => {
                    task_queues
                        .get_mut(task.resource_rq_id)
                        .remove_prefilled(task_id);
                    worker_map.get_worker_mut(w_id).remove_prefill_task(task_id);
                    running_ids.entry(w_id).or_default().push(task_id);
                }
                TaskRuntimeState::Finished => unreachable!(),
            };
        } else {
            log::debug!("Task is not here");
        }
    }

    core.remove_tasks_batched(&to_unregister);
    for (w_id, ids) in running_ids {
        comm.send_worker_message(w_id, &ToWorkerMessage::CancelTasks(TaskIdsMsg { ids }));
    }
    // After sending the cancel messages, a worker has to receive them before its stop message
    stop_all_idle_drained_workers(core, comm);
}

pub(crate) fn get_or_create_resource_rq_id(
    core: &mut Core,
    comm: &mut impl Comm,
    rqv: &ClientResourceRequestVariants,
) -> (ResourceRqId, bool) {
    let map = core.resource_map_mut();
    let (rq_id, is_new) = map.get_or_create_resource_rq_id(rqv);
    if is_new {
        let msg = ToWorkerMessage::NewResourceRequest(
            rq_id,
            map.get_resource_rq_map().get(rq_id).clone(),
        );
        comm.broadcast_worker_message(&msg);
        core.split_mut().task_queues.add_task_queue();
    }
    (rq_id, is_new)
}

#[cfg(test)]
pub(crate) fn get_or_create_raw_resource_rq_id(
    core: &mut Core,
    comm: &mut impl Comm,
    rqv: crate::resources::ResourceRequestVariants,
) -> (ResourceRqId, bool) {
    let map = core.resource_map_mut();
    let (rq_id, is_new) = map.get_or_create_rq_id(rqv);
    if is_new {
        core.split_mut().task_queues.add_task_queue();
        let map = core.resource_map_mut();
        let msg = ToWorkerMessage::NewResourceRequest(
            rq_id,
            map.get_resource_rq_map().get(rq_id).clone(),
        );
        comm.broadcast_worker_message(&msg);
    }
    (rq_id, is_new)
}
