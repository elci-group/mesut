use crate::index::{bucket_of_duration, Popped, SchedulingIndex, NEUTRAL_BUCKET};
use crate::RuntimeConfig;
use mesut_core::{CancellationToken, Priority, TaskError, TaskId, TaskResult, TaskTiming, Work};
use mesut_executor::ArcExecutor;
use mesut_observe::{EventObserver, TaskEvent};
use mesut_scheduler::{BackpressurePolicy, LatencyHistogram, SchedulingMode, ShutdownState, WorkloadObserver};
use parking_lot::{Mutex, RwLock};
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

pub(crate) struct Entry {
    pub route: String,
    pub executor: ArcExecutor,
    pub token: CancellationToken,
    pub priority: Priority,
    pub sequence: u64,
    pub pending: Option<Work>,
    pub dispatched: bool,
    pub cancellation_sent: bool,
    pub timing: Arc<TaskTiming>,
}

pub(crate) struct State {
    pub tasks: HashMap<TaskId, Entry>,
    /// Indexed scheduling structures: admission classifies once, dispatch
    /// pops the best candidate without rescanning the queue (WS2).
    pub index: SchedulingIndex,
    /// Deadline frontier for queued+running tasks: `(due, sequence) ->
    /// (task, timeout)`. Checked at the head per dispatch tick; expired
    /// entries are cancelled O(log n) instead of through a full scan.
    pub deadline_frontier: BTreeMap<(Instant, u64), (TaskId, Duration)>,
    pub closed: bool,
    dispatching: bool,
    sequence: u64,
    pub runtime_state: mesut_scheduler::RuntimeState,
}

pub(crate) struct Coordination {
    pub state: Mutex<State>,
    pub observer: RwLock<Arc<dyn EventObserver>>,
    pub changed: Notify,
    pub config: RuntimeConfig,
    pub workload: WorkloadObserver,
    /// Runtime-level latency histograms (WS12 operator contract); bounded
    /// cardinality by construction.
    pub queue_latency: LatencyHistogram,
    pub execution_latency: LatencyHistogram,
}

impl Coordination {
    pub fn new(config: RuntimeConfig, observer: Arc<dyn EventObserver>) -> Arc<Self> {
        let workload =
            WorkloadObserver::with_limits(config.adaptive_window, config.adaptive_max_labels)
                .with_ttl(config.adaptive_profile_ttl);
        Arc::new(Self {
            state: Mutex::new(State {
                tasks: HashMap::new(),
                index: SchedulingIndex::for_mode(config.scheduling),
                deadline_frontier: BTreeMap::new(),
                closed: false,
                dispatching: false,
                sequence: 0,
                runtime_state: mesut_scheduler::RuntimeState::default(),
            }),
            observer: RwLock::new(observer),
            changed: Notify::new(),
            config,
            workload,
            queue_latency: LatencyHistogram::default(),
            execution_latency: LatencyHistogram::default(),
        })
    }

    pub fn observe(&self, event: TaskEvent) {
        if self.config.enable_telemetry {
            let observer = self.observer.read().clone();
            // Observers are application code and cannot compromise task ownership.
            let _ =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observer.observe(&event)));
        }
    }

    pub async fn admit(
        self: &Arc<Self>,
        work: Work,
        executor: ArcExecutor,
        route: String,
    ) -> TaskResult<()> {
        let id = work.id;
        let label = work.label.clone();
        let priority = work.priority;
        let timeout = work.timeout.or(self.config.task_timeout);
        let start = Instant::now();
        // Adopt a caller-attached timing handle (measurement tools) or create
        // the one this task's phases are recorded into.
        let timing = work.timing().unwrap_or_else(|| TaskTiming::new().shared());
        timing.mark_submitted();
        let deadline = match timeout {
            Some(duration) => Some((
                start.checked_add(duration).ok_or_else(|| {
                    TaskError::InvalidConfiguration("deadline exceeds clock range".into())
                })?,
                duration,
            )),
            None => None,
        };
        if self.config.max_in_flight == 0
            || (self.config.max_queue_size == Some(0)
                && !matches!(self.config.saturation_policy, BackpressurePolicy::Accept))
        {
            let error = TaskError::InvalidConfiguration(
                "runtime admission and execution limits must be positive".into(),
            );
            self.reject(work, error.clone());
            return Err(error);
        }
        // The completion chain is attached before admission so the entry can
        // enter the index with its work already in place — no window where a
        // dispatch pop could see a queued task with no work attached.
        let weak = Arc::downgrade(self);
        let start_weak = weak.clone();
        let executor_id = executor.id();
        let callback_timing = timing.clone();
        let label_for_history = label.clone();
        let work = work
            .on_start(move || {
                if let Some(shared) = start_weak.upgrade() {
                    shared.observe(TaskEvent::started(id, executor_id.to_string()));
                }
            })
            .on_complete(move |result| {
                let timing = &callback_timing;
                if let Some(shared) = weak.upgrade() {
                    let elapsed = start.elapsed();
                    timing.mark_completed();
                    let phases = timing.phases();
                    let execution = timing.execution_time();
                    // The learned service-time estimate is the measured
                    // execution phase only — never the queue-inclusive total,
                    // which would grow with load and corrupt ordering.
                    if result.is_ok() {
                        if let (Some(label), Some(execution)) = (&label_for_history, execution) {
                            shared.workload.record(label, execution);
                        }
                    }
                    // Operator histograms: queue wait for every dispatched
                    // task; execution time for tasks that ran.
                    if let Some(phases) = &phases {
                        shared.queue_latency.record_us(phases.queue_us);
                    }
                    if let Some(execution) = execution {
                        shared
                            .execution_latency
                            .record_us(execution.as_micros().try_into().unwrap_or(u64::MAX));
                    }
                    {
                        let mut state = shared.state.lock();
                        state.tasks.remove(&id);
                        match result {
                            Ok(_) => state.runtime_state.add_completion(),
                            Err(TaskError::Cancelled | TaskError::Shutdown) => {
                                state.runtime_state.add_cancellation()
                            }
                            Err(_) => state.runtime_state.add_failure(),
                        }
                        state.runtime_state.record_executor_completion(
                            executor_id.to_string(),
                            elapsed.as_millis() as u64,
                            execution.map_or(0, |d| d.as_millis() as u64),
                            result.is_err(),
                        );
                    }
                    let event = match result {
                        Ok(_) => TaskEvent::completed(id, elapsed.as_millis(), phases),
                        Err(TaskError::Cancelled | TaskError::Shutdown) => {
                            TaskEvent::cancelled(id, "Cancellation requested".into())
                        }
                        Err(error) => TaskEvent::failed(id, error.to_string()),
                    };
                    shared.observe(event);
                    shared.changed.notify_waiters();
                }
            })
            .with_timing(timing.clone());
        #[allow(unused_assignments)]
        let mut admitted_at: Option<Instant> = None;
        let mut work = Some(work);
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(error) = work.as_ref().unwrap().cancellation.reason() {
                let error = error.clone();
                self.reject(work.take().unwrap(), error.clone());
                return Err(error);
            }
            if let Some((due, duration)) = deadline {
                if Instant::now() >= due {
                    let error = TaskError::Timeout(duration);
                    self.reject(work.take().unwrap(), error.clone());
                    return Err(error);
                }
            }
            let decision = {
                let mut state = self.state.lock();
                if state.closed {
                    Admission::Reject(TaskError::ExecutorUnavailable)
                } else if state.tasks.contains_key(&id) {
                    Admission::Reject(TaskError::InvalidConfiguration(
                        "duplicate active task ID".into(),
                    ))
                } else {
                    let limit = match self.config.saturation_policy {
                        BackpressurePolicy::Accept => usize::MAX,
                        BackpressurePolicy::Delay | BackpressurePolicy::Shed => self
                            .config
                            .max_queue_size
                            .unwrap_or(usize::MAX)
                            .min(self.config.backpressure_threshold.max(1)),
                        _ => self.config.max_queue_size.unwrap_or(usize::MAX),
                    };
                    let reject_busy =
                        matches!(self.config.saturation_policy, BackpressurePolicy::Reject)
                            && (state.tasks.len() >= self.config.max_in_flight
                                || !executor.is_available());
                    if state.tasks.len() < limit && !reject_busy {
                        let sequence = state.sequence;
                        state.sequence += 1;
                        admitted_at = Some(Instant::now());
                        let now = admitted_at.unwrap_or_else(Instant::now);
                        // Adaptive classification happens once, at admission:
                        // service bucket from the O(1) rolling-mean profile,
                        // aging promotion scheduled through the frontier.
                        let bucket = if matches!(self.config.scheduling, SchedulingMode::Adaptive)
                        {
                            label
                                .as_deref()
                                .and_then(|label| self.workload.profile(label))
                                .map(|profile| bucket_of_duration(profile.mean_service_time))
                                .unwrap_or(NEUTRAL_BUCKET)
                        } else {
                            NEUTRAL_BUCKET
                        };
                        let aging_due = self
                            .config
                            .adaptive_aging
                            .filter(|_| matches!(self.config.scheduling, SchedulingMode::Adaptive))
                            .map(|threshold| now + threshold);
                        state.index.push(
                            id,
                            priority,
                            sequence,
                            &route,
                            executor.clone(),
                            bucket,
                            aging_due,
                        );
                        if let Some((due, duration)) = deadline {
                            state.deadline_frontier.insert((due, sequence), (id, duration));
                        }
                        state.tasks.insert(
                            id,
                            Entry {
                                route: route.clone(),
                                executor: executor.clone(),
                                token: work.as_ref().unwrap().cancellation.clone(),
                                priority: work.as_ref().unwrap().priority,
                                sequence,
                                pending: work.take(),
                                dispatched: false,
                                cancellation_sent: false,
                                timing: timing.clone(),
                            },
                        );
                        Admission::Accept
                    } else {
                        match self.config.saturation_policy {
                            BackpressurePolicy::Delay => Admission::Wait,
                            BackpressurePolicy::Shed => {
                                let victim = state
                                    .tasks
                                    .iter()
                                    .filter(|(_, e)| {
                                        e.pending.is_some() && e.priority < work.as_ref().unwrap().priority
                                    })
                                    .min_by_key(|(_, e)| {
                                        (e.priority, std::cmp::Reverse(e.sequence))
                                    })
                                    .map(|(id, _)| *id);
                                if let Some(id) = victim {
                                    Admission::Shed(
                                        state
                                            .tasks
                                            .get_mut(&id)
                                            .and_then(|e| e.pending.take())
                                            .map(Box::new),
                                    )
                                } else {
                                    Admission::Reject(TaskError::QueueFull)
                                }
                            }
                            _ => Admission::Reject(TaskError::QueueFull),
                        }
                    }
                }
            };
            match decision {
                Admission::Accept => break,
                Admission::Reject(error) => {
                    self.reject(work.take().unwrap(), error.clone());
                    return Err(error);
                }
                Admission::Shed(Some(victim)) => {
                    self.state.lock().runtime_state.add_shed();
                    (*victim).finish(Err(TaskError::QueueFull));
                }
                Admission::Shed(None) => (),
                Admission::Wait => {
                    tokio::select! { _ = &mut notified => (), _ = tokio::time::sleep(Duration::from_millis(1)) => () }
                }
            }
        }
        self.observe(TaskEvent::routed(id, route));
        let depth = self.state.lock().tasks.len();
        self.observe(TaskEvent::queued(id, depth));
        self.kick();
        self.changed.notify_waiters();
        Ok(())
    }

    fn reject(&self, work: Work, error: TaskError) {
        self.state.lock().runtime_state.add_rejection();
        self.observe(TaskEvent::failed(work.id, error.to_string()));
        work.finish(Err(error));
    }

    fn kick(self: &Arc<Self>) {
        let mut state = self.state.lock();
        if state.dispatching {
            return;
        }
        state.dispatching = true;
        let shared = self.clone();
        tokio::spawn(async move {
            shared.dispatch().await;
        });
    }

    async fn dispatch(self: Arc<Self>) {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            enum Next {
                /// Nothing dispatchable right now: wait.
                Idle,
                /// Keep draining without waiting.
                Again,
                /// Submit the popped task.
                Dispatch(Option<Work>, ArcExecutor, Arc<mesut_core::TaskTiming>),
            }
            let (next, terminal, cancel_dispatched) = {
                let mut state = self.state.lock();
                if state.tasks.is_empty() {
                    state.dispatching = false;
                    return;
                }
                let now = Instant::now();

                // Aging promotions: the frontier decides, no rescan.
                {
                    let State { index, tasks, .. } = &mut *state;
                    let live =
                        |id: &mesut_core::TaskId| tasks.get(id).is_some_and(|e| e.pending.is_some());
                    index.promote_aged(now, &live);
                }

                // Deadline expiry through the frontier: O(expired log n).
                // Queued tasks finish `Cancelled` (the token carries the
                // Timeout reason, matching the historical accounting);
                // dispatched tasks get their executor cancellation sent.
                let mut terminal: Vec<(Work, TaskError)> = Vec::new();
                let mut cancel_dispatched: Vec<(mesut_core::TaskId, ArcExecutor)> = Vec::new();
                while let Some((&(due, _), _)) = state.deadline_frontier.first_key_value() {
                    if due > now {
                        break;
                    }
                    let Some((_, (id, duration))) = state.deadline_frontier.pop_first() else {
                        break;
                    };
                    if let Some(entry) = state.tasks.get_mut(&id) {
                        if entry.token.is_cancelled() || entry.cancellation_sent {
                            continue;
                        }
                        entry.cancellation_sent = true;
                        entry.token.cancel_with(TaskError::Timeout(duration));
                        if let Some(work) = entry.pending.take() {
                            terminal.push((work, TaskError::Cancelled));
                        } else if entry.dispatched {
                            cancel_dispatched.push((id, entry.executor.clone()));
                        }
                    }
                }

                // Parent/scope cancellation can occur without a deadline or
                // explicit coordinator.cancel call. Forward it to executors.
                for (&id, entry) in state.tasks.iter_mut() {
                    if entry.token.is_cancelled() && !entry.cancellation_sent {
                        entry.cancellation_sent = true;
                        if let Some(work) = entry.pending.take() {
                            terminal.push((work, TaskError::Cancelled));
                        } else if entry.dispatched {
                            cancel_dispatched.push((id, entry.executor.clone()));
                        }
                    }
                }

                let in_flight = state.tasks.values().filter(|e| e.dispatched).count();
                let next = if in_flight < self.config.max_in_flight {
                    // Field-split borrows: the live predicate and the bucket
                    // lookup read `tasks`; the pop mutates `index`.
                    let State { index, tasks, .. } = &mut *state;
                    let live =
                        |id: &mesut_core::TaskId| tasks.get(id).is_some_and(|e| e.pending.is_some());
                    let bucket_of = |id: &mesut_core::TaskId| {
                        tasks
                            .get(id)
                            .and_then(|entry| entry.pending.as_ref())
                            .and_then(|work| work.label.as_deref())
                            .and_then(|label| self.workload.profile(label))
                            .map(|profile| bucket_of_duration(profile.mean_service_time))
                            .unwrap_or(NEUTRAL_BUCKET)
                    };
                    match index.pop(&live, &bucket_of) {
                        Popped::Empty => Next::Idle,
                        Popped::Ready(id) => match tasks.get_mut(&id) {
                            None => Next::Again,
                            Some(entry) => {
                            if entry.token.is_cancelled() {
                                // Terminal while queued: cancellation or
                                // executor shutdown. Finish with the token's
                                // reason (Timeout rides along in the token).
                                entry.cancellation_sent = true;
                                if let Some(work) = entry.pending.take() {
                                    terminal.push((work, TaskError::Cancelled));
                                }
                                Next::Again
                            } else if entry.executor.is_shutdown() {
                                entry.cancellation_sent = true;
                                entry
                                    .token
                                    .cancel_with(TaskError::ExecutorUnavailable);
                                if let Some(work) = entry.pending.take() {
                                    terminal.push((work, TaskError::Cancelled));
                                }
                                Next::Again
                            } else {
                                entry.dispatched = true;
                                Next::Dispatch(
                                    entry.pending.take(),
                                    entry.executor.clone(),
                                    entry.timing.clone(),
                                )
                            }
                            }
                        }
                    }
                } else {
                    Next::Idle
                };
                (next, terminal, cancel_dispatched)
            };
            for (work, error) in terminal {
                work.finish(Err(error));
            }
            for (id, executor) in cancel_dispatched {
                let _ = executor.cancel(id).await;
            }
            match next {
                Next::Idle => {
                    tokio::select! {
                        _ = &mut notified => (),
                        _ = tokio::time::sleep(Duration::from_millis(1)) => ()
                    }
                }
                Next::Again => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Next::Dispatch(work, executor, timing) => {
                    if let Some(work) = work {
                        timing.mark_dispatched();
                        let _ = executor.submit(work).await;
                        // Do not monopolize the Tokio worker while draining a
                        // large queue.
                        tokio::task::yield_now().await;
                        continue;
                    }
                    // Popped entry raced its own teardown; keep draining.
                    tokio::task::yield_now().await;
                    continue;
                }
            }
        }
    }

    /// Force termination: the shutdown grace period expired with work still
    /// active. Queued work is cancelled, dispatchable handles are cancelled,
    /// and every tracked entry is dropped so no bookkeeping outlives the
    /// runtime's interest in it. Closures that never cooperate may still be
    /// running on executor threads; their late completions update counters
    /// but cannot resurrect tracked state.
    pub async fn force_terminate(self: &Arc<Self>) {
        let drained: Vec<(TaskId, Option<Work>, ArcExecutor, CancellationToken)> = {
            let mut state = self.state.lock();
            state.runtime_state.shutdown = ShutdownState::ForceTerminated;
            state.index.clear();
            state.deadline_frontier.clear();
            state
                .tasks
                .drain()
                .map(|(id, entry)| (id, entry.pending, entry.executor, entry.token.clone()))
                .collect()
        };
        self.changed.notify_waiters();
        for (id, pending, executor, token) in drained {
            if let Some(work) = pending {
                token.cancel_with(TaskError::Shutdown);
                work.finish(Err(TaskError::Shutdown));
            } else {
                let _ = executor.cancel(id).await;
            }
        }
    }

    /// Eager cancellation: queued work finishes immediately with its
    /// terminal error; dispatched work gets its executor cancellation sent.
    /// Nothing waits for the next dispatch cycle to notice.
    pub async fn cancel(&self, task_id: TaskId) -> TaskResult<()> {
        enum Cancel {
            Missing,
            Queued(Work),
            Dispatched(mesut_core::TaskId, ArcExecutor),
        }
        let plan = {
            let mut state = self.state.lock();
            match state.tasks.get_mut(&task_id) {
                None => Cancel::Missing,
                Some(entry) => {
                    if entry.cancellation_sent {
                        Cancel::Missing
                    } else if let Some(work) = entry.pending.take() {
                        entry.cancellation_sent = true;
                        Cancel::Queued(work)
                    } else {
                        entry.cancellation_sent = true;
                        Cancel::Dispatched(task_id, entry.executor.clone())
                    }
                }
            }
        };
        self.changed.notify_waiters();
        match plan {
            Cancel::Missing => Ok(()),
            Cancel::Queued(work) => {
                work.finish(Err(TaskError::Cancelled));
                Ok(())
            }
            Cancel::Dispatched(id, executor) => executor.cancel(id).await,
        }
    }
}

enum Admission {
    Accept,
    Wait,
    Reject(TaskError),
    Shed(Option<Box<Work>>),
}
