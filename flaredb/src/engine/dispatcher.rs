use crate::engine::metrics::JobMetrics;
use crate::engine::sdf::{
    SdfBundleOutcome, SdfSplitProposal, SdfWorkItem, SplittableStageExecutor,
};
use crate::engine::window::WindowMergeService;
use crate::transforms::SourceProgress;
use crate::{
    engine::timer::{TimerEntry, build_timer_store},
    engine::{
        capacity::{ExecutionCapacity, PoolConfig},
        executor::StageExecutor,
        harness::{
            HarnessStatus,
            control::ControlResponse,
            pool::{HarnessPool, WorkerLease},
            state::{SideInputRegistry, UserStateRegistry},
        },
        runtime::{BundleRuntime, stage_source_transform_id},
        scheduler::NodeScheduler,
        timer::TimerService,
        watermark::{MIN_TIMESTAMP, Timestamp, format_timestamp},
    },
    fusion::pipeline::{ExecutableGraph, ExecutableNode},
    store::element_store::{FlareElementStore, WindowedValueStream},
};
use anyhow::anyhow;
use beam_model_rs::v1::{ApiServiceDescriptor, Coder, Components};
use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

/// Outcome of one dispatched stage bundle.
///
/// Non-splittable stages carry no extra state; a splittable (SDF) stage returns
/// the residual work items it produced and the holds of the item it consumed, so
/// the dispatcher can queue them and clamp the stage's output watermark.
enum StageRun {
    Plain { input_count: Option<usize> },
    Sdf { outcome: SdfBundleOutcome },
}

/// Pending residual work items for one splittable stage.
#[derive(Default)]
struct SdfQueue {
    /// The initialization bundle has run (carried forward across bundles).
    initialized: bool,
    /// Residual work items awaiting a bundle, oldest first.
    items: VecDeque<SdfWorkItem>,
    /// Stage-specific duration between two consecutive `progress + split_evaluation` runs.
    progress_tick: Option<Duration>,
}

/// Active multi-partition wave for a stateless SDK `Worker` stage.
///
/// Each partition bundle reads a disjoint subset of Paimon data splits. The
/// reader's durable incremental cursor advances to `latest_snapshot` only once
/// every bundle in the wave completes.
struct WorkerPartitionWave {
    reader_id: String,
    pcollection_id: String,
    latest_snapshot: i64,
    streams: VecDeque<WindowedValueStream>,
    total_input_count: usize,
}

/// Add each hold in `holds` to `map[stage]` (a multiset).
fn add_holds(map: &mut HashMap<String, Vec<Timestamp>>, stage: &str, holds: &[Timestamp]) {
    if holds.is_empty() {
        return;
    }
    map.entry(stage.to_string())
        .or_default()
        .extend_from_slice(holds);
}

/// Remove one occurrence of each hold in `holds` from `map[stage]`.
fn remove_holds(map: &mut HashMap<String, Vec<Timestamp>>, stage: &str, holds: &[Timestamp]) {
    let Some(list) = map.get_mut(stage) else {
        return;
    };
    for hold in holds {
        if let Some(pos) = list.iter().position(|candidate| candidate == hold) {
            list.remove(pos);
        }
    }
    if list.is_empty() {
        map.remove(stage);
    }
}

/// One delayed SDF residual awaiting its SDK-requested `requested_time_delay`.
struct DelayedSdfItem {
    due_at: Instant,
    sequence: u64,
    stage_id: String,
    item: SdfWorkItem,
}

impl PartialEq for DelayedSdfItem {
    fn eq(&self, other: &Self) -> bool {
        self.due_at == other.due_at && self.sequence == other.sequence
    }
}

impl Eq for DelayedSdfItem {}

impl PartialOrd for DelayedSdfItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DelayedSdfItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order so `BinaryHeap` pops the earliest deadline first (FIFO on ties).
        other
            .due_at
            .cmp(&self.due_at)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

/// Min-heap of delayed SDF residuals ordered by their wake-up deadline.
#[derive(Default)]
struct DelayedSdfQueue {
    heap: BinaryHeap<DelayedSdfItem>,
    next_sequence: u64,
}

impl DelayedSdfQueue {
    fn push(&mut self, stage_id: String, item: SdfWorkItem, due_at: Instant) {
        let sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.wrapping_add(1);
        self.heap.push(DelayedSdfItem {
            due_at,
            sequence,
            stage_id,
            item,
        });
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.heap.peek().map(|entry| entry.due_at)
    }

    fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    fn pop_due(&mut self, now: Instant) -> Vec<(String, SdfWorkItem)> {
        let mut due = Vec::new();
        while self
            .heap
            .peek()
            .is_some_and(|entry| entry.due_at <= now)
        {
            if let Some(entry) = self.heap.pop() {
                due.push((entry.stage_id, entry.item));
            }
        }
        due
    }
}

/// Admit SDF work items: immediately-ready items enter `sdf_queues` and become
/// schedulable right away, while items with a positive `requested_time_delay`
/// are parked in `delayed_sdf` until their deadline elapses.
///
/// Output-watermark holds and `ExecutionCapacity` accounting apply immediately
/// for both ready and delayed items so downstream watermarks never advance past
/// deferred work and memory remains bounded.
#[allow(clippy::too_many_arguments)]
fn admit_sdf_items(
    scheduler: &mut NodeScheduler,
    sdf_queues: &mut HashMap<String, SdfQueue>,
    delayed_sdf: &mut DelayedSdfQueue,
    residual_holds: &mut HashMap<String, Vec<Timestamp>>,
    capacity: &ExecutionCapacity,
    stage_id: &str,
    items: impl IntoIterator<Item = SdfWorkItem>,
    now: Instant,
) -> anyhow::Result<(usize, usize)> {
    let queue = sdf_queues.entry(stage_id.to_string()).or_default();
    let mut ready_count = 0usize;
    let mut delayed_count = 0usize;
    for mut item in items {
        if !item.queued_bytes_accounted {
            capacity.enqueue_sdf_item(item.seed.len());
            item.queued_bytes_accounted = true;
        }
        add_holds(residual_holds, stage_id, &item.holds);
        let delay = item.delay();
        if delay.is_zero() {
            queue.items.push_back(item);
            ready_count += 1;
        } else {
            delayed_sdf.push(stage_id.to_string(), item, now + delay);
            delayed_count += 1;
        }
    }
    if ready_count > 0 || delayed_count > 0 {
        // Split events can arrive before the parent's final outcome. The parent
        // had to initialize and register the process descriptor before the SDK
        // could produce a residual, so these flags are valid immediately.
        queue.initialized = true;
        scheduler
            .watermarks_mut()
            .set_residual_holds(residual_holds);
    }
    if ready_count > 0 {
        scheduler
            .watermarks_mut()
            .enqueue_bundles(stage_id, ready_count)?;
    }
    Ok((ready_count, delayed_count))
}

/// Move all delayed SDF items whose deadline has arrived into `sdf_queues` and
/// declare them to the scheduler. Their watermark holds and capacity bytes were
/// already accounted when they were parked.
fn promote_due_delayed_sdf(
    scheduler: &mut NodeScheduler,
    sdf_queues: &mut HashMap<String, SdfQueue>,
    delayed_sdf: &mut DelayedSdfQueue,
    now: Instant,
) -> anyhow::Result<usize> {
    let due = delayed_sdf.pop_due(now);
    let count = due.len();
    for (stage_id, mut item) in due {
        item.mark_ready_now();
        let queue = sdf_queues.entry(stage_id.clone()).or_default();
        queue.initialized = true;
        queue.items.push_back(item);
        scheduler.watermarks_mut().enqueue_bundles(&stage_id, 1)?;
    }
    Ok(count)
}

/// Owns the harness channels and per-job state needed to prepare a pipeline for
/// execution. A [`StageExecutor`] is built from this prepared state.
pub struct ExecutorDispatcher {
    workers: HarnessPool,
    capacity: Arc<ExecutionCapacity>,
    store: Arc<FlareElementStore>,
    pipeline_coders: Arc<HashMap<String, Coder>>,
    pipeline_components: Arc<Components>,
    window_mergers: Vec<Option<Arc<WindowMergeService>>>,
    timer_service: Arc<TimerService>,
    /// Runner-source progress reports (TestStream) sent from bundle execution.
    source_reports_tx: mpsc::UnboundedSender<SourceProgress>,
    source_reports_rx: mpsc::UnboundedReceiver<SourceProgress>,
}

impl ExecutorDispatcher {
    pub async fn new(workers: HarnessPool) -> anyhow::Result<Self> {
        let config = workers.config();
        let capacity = Arc::new(ExecutionCapacity::new(config));
        let store_path = crate::utils::path::warehouse_dir();
        let store_base = store_path.to_str().unwrap_or(".").to_string();
        let store =
            Arc::new(FlareElementStore::new(store_base, "pcollection".to_string(), None).await?);
        let timer_service = Arc::new(TimerService::new(build_timer_store(store.clone()).await?));
        let (source_reports_tx, source_reports_rx) = mpsc::unbounded_channel();
        Ok(Self {
            workers,
            capacity,
            store,
            pipeline_coders: Arc::new(HashMap::new()),
            pipeline_components: Arc::new(Components::default()),
            window_mergers: (0..config.worker_count).map(|_| None).collect(),
            timer_service,
            source_reports_tx,
            source_reports_rx,
        })
    }

    /// Reset all channels so a new worker can connect.
    pub async fn reset_channels(&self) {
        for worker in self.workers.workers() {
            worker.channels().reset().await;
            worker.clear_registered_stages().await;
        }
    }

    /// Route each SDK worker's log entries into the job's shared worker log.
    pub async fn set_log_target(&self, instance_id: &str, job_id: &str) -> anyhow::Result<()> {
        for worker in self.workers.workers() {
            worker
                .channels()
                .set_log_target(instance_id, job_id, worker.index())
                .await?;
        }
        Ok(())
    }

    /// Install the metrics accumulator for the job that is about to run.
    pub(crate) fn set_job_metrics(&self, metrics: Arc<JobMetrics>) {
        for worker in self.workers.workers() {
            worker.control().set_job_metrics(Arc::clone(&metrics));
        }
    }

    /// Point the element store (and timer store) at the job's warehouse database.
    pub async fn set_job_store(&mut self, job_id: &str) -> anyhow::Result<()> {
        let store_path = crate::utils::path::warehouse_dir();
        let store_base = store_path.to_str().unwrap_or(".").to_string();
        let store = Arc::new(FlareElementStore::new(store_base, job_id.to_string(), None).await?);
        self.timer_service = Arc::new(TimerService::new(build_timer_store(store.clone()).await?));
        self.store = store;
        self.capacity.reset();
        Ok(())
    }

    /// Wait for the first worker to connect its control stream.
    pub async fn wait_first_connected(&self) -> anyhow::Result<()> {
        self.workers.wait_first_connected().await
    }

    /// Wait until any worker reports a fatal Fn transport failure.
    pub async fn wait_for_worker_failure(&self) -> String {
        let futures = self
            .workers
            .workers()
            .iter()
            .map(|worker| {
                let index = worker.index();
                let status = worker.status();
                Box::pin(
                    async move { format!("worker {index}: {}", status.wait_for_failure().await) },
                )
            })
            .collect::<Vec<_>>();
        futures::future::select_all(futures).await.0
    }

    pub fn pool_config(&self) -> PoolConfig {
        self.workers.config()
    }

    pub fn execution_capacity(&self) -> Arc<ExecutionCapacity> {
        self.capacity.clone()
    }

    pub fn worker_statuses(&self) -> Vec<(usize, HarnessStatus)> {
        self.workers
            .workers()
            .iter()
            .map(|worker| (worker.index(), worker.status()))
            .collect()
    }

    pub fn worker_endpoints(&self) -> Vec<(usize, String)> {
        self.workers
            .workers()
            .iter()
            .map(|worker| (worker.index(), worker.endpoint().to_string()))
            .collect()
    }

    /// Start dispatcher tasks and cache the pipeline coders/components used to
    /// build a [`StageExecutor`].
    pub async fn prepare_pipeline(
        &mut self,
        pipeline_graph: &ExecutableGraph,
    ) -> anyhow::Result<()> {
        // Resolve `pickled_python` leaves through length-prefixed wrappers so the
        // runner's decoder sees the same coder graph the SDK is asked to emit.
        let mut coders = pipeline_graph.components.coders.clone();
        crate::coders::length_prefix_pickled_leaves(&mut coders);
        let side_inputs = SideInputRegistry::from_executable_graph(pipeline_graph, &coders)?;
        let user_states = UserStateRegistry::from_components(&pipeline_graph.components, &coders)?;
        let state_backend =
            Arc::new(crate::engine::harness::state::build_state_backend(self.store.clone()).await?);

        self.pipeline_coders = Arc::new(coders);
        self.pipeline_components = Arc::new(pipeline_graph.components.clone());
        self.window_mergers.clear();
        for worker in self.workers.workers() {
            let channels = worker.channels();
            channels.stream_elements();
            channels.stream_responses();
            channels.state().stream_requests_with_backend(
                self.store.clone(),
                state_backend.clone(),
                side_inputs.clone(),
                user_states.clone(),
            );
            self.window_mergers
                .push(Some(Arc::new(WindowMergeService::new(
                    channels.control(),
                    channels.data(),
                    self.pipeline_coders.clone(),
                    self.pipeline_components.clone(),
                    ApiServiceDescriptor {
                        url: worker.endpoint().to_string(),
                        ..Default::default()
                    },
                ))));
        }
        Ok(())
    }

    /// Run the executable graph to completion.
    ///
    /// The loop is `refresh -> ready` (via [`NodeScheduler::next_nodes`]) then run.
    /// When no data work is ready it applies any runner-source progress
    /// (`TestStream` watermarks / re-arms), fires due **event-time** timers, and
    /// fires **processing-time** timers already due. If any of those made progress
    /// it re-evaluates scheduling — a watermark advance can make a gated stage
    /// ready (e.g. GBK's windows expiring at `+∞`) and a re-arm makes a source
    /// runnable — before concluding completion or deadlock.
    ///
    /// A **splittable (SDF)** stage produces residual work items one bundle at a
    /// time and may run several concurrently (up to its concurrency ceiling). The
    /// loop queues those items, runs one bundle per item, and holds the stage's
    /// output watermark at the minimum over all outstanding items' reported
    /// `output_watermarks`, so consumers do not treat earlier event-time work as
    /// complete until the deferred work drains.
    pub async fn run_pipeline(&mut self, scheduler: &mut NodeScheduler) -> anyhow::Result<()> {
        let mut in_flight = JoinSet::new();
        // Timers to deliver the next time each re-armed stage runs.
        let mut pending_timers: HashMap<String, Vec<TimerEntry>> = HashMap::new();
        // Pending residual work items per splittable stage, delayed residuals
        // awaiting `requested_time_delay`, active stateless worker partition
        // waves, and the union of the output-watermark holds deferred SDF work
        // imposes. All per-run.
        let mut sdf_queues: HashMap<String, SdfQueue> = HashMap::new();
        let mut delayed_sdf = DelayedSdfQueue::default();
        let mut worker_waves: HashMap<String, WorkerPartitionWave> = HashMap::new();
        let mut residual_holds: HashMap<String, Vec<Timestamp>> = HashMap::new();
        // Split residuals are announced while their parent bundle is still
        // running so the scheduler can fill the stage's remaining bundle slots.
        let (immediate_sdf_tx, mut immediate_sdf_rx) =
            mpsc::channel::<(String, SdfWorkItem)>(self.workers.config().sdf_queue_max_items);
        let (split_proposals_tx, mut split_proposals_rx) =
            mpsc::channel::<SdfSplitProposal>(self.workers.config().sdf_queue_max_items);
        // Drop any stale reports left by a previous job over the same dispatcher.
        while self.source_reports_rx.try_recv().is_ok() {}

        loop {
            // Reconcile output-watermark holds with the durable event-time timers
            // before scheduling: a pending event-time timer holds its owning
            // stage's output watermark, so a downstream consumer does not see the
            // stage as complete before the timer fires. Holds clamp output only,
            // so this cannot deadlock a stage's own readiness.
            self.sync_event_time_holds(scheduler).await?;
            // Promote any delayed SDF residuals whose SDK-requested delay has
            // elapsed before asking the scheduler for ready stages.
            promote_due_delayed_sdf(scheduler, &mut sdf_queues, &mut delayed_sdf, Instant::now())?;
            // Deferred-work (SDF residual) holds live in a separate multiset, so a
            // timer reconcile never erases them; apply them alongside the timers.
            scheduler
                .watermarks_mut()
                .set_residual_holds(&residual_holds);
            // A completed bundle can persist a due timer and leave other stages
            // ready. Promote before selecting those stages so the timer owner is
            // marked for re-execution and downstream aggregates wait for its
            // callback output instead of consuming an empty intermediate snapshot.
            self.promote_due_event_time_timers(scheduler, &mut pending_timers)
                .await?;

            // Reserve connected worker slots before asking the scheduler to mark
            // nodes in flight. A stage that is ready while the remaining harnesses
            // are still starting must not consume scheduler capacity that has no
            // place to execute.
            let worker_generation = self.workers.connection_generation();
            let mut leases = self.workers.try_lease_all_ready();
            let scheduled = scheduler.next_nodes_with_limit(leases.len());
            leases.truncate(scheduled.len());

            let mut enqueued_worker_partitions = false;
            for ((idx, node), lease) in scheduled.into_iter().zip(leases) {
                let runtime = self.new_bundle_runtime(&lease);
                let input_metadata = scheduler.input_edge_metadata(idx);
                let output_metadata = scheduler.output_edge_metadata_all(idx);
                let stage_id = node.id();
                let timers = pending_timers.remove(&stage_id).unwrap_or_default();
                // The stage's input watermark at the start of this bundle, used by
                // windowed aggregation to decide which windows are ready.
                let input_watermark = scheduler
                    .watermarks()
                    .bundle_input_watermark(&stage_id)
                    .unwrap_or(MIN_TIMESTAMP);
                scheduler
                    .watermarks()
                    .validate_bundle_input_watermark(&stage_id, input_watermark)?;
                let upstream_complete = if matches!(node, ExecutableNode::Runner(_)) {
                    let upstream_wm = scheduler
                        .watermarks()
                        .input_watermark(&stage_id)
                        .unwrap_or(MIN_TIMESTAMP);
                    upstream_wm >= crate::engine::watermark::MAX_TIMESTAMP
                        && scheduler.watermarks().is_upstream_chain_quiescent(&stage_id)
                        && self
                            .timer_service
                            .next_processing_deadline()
                            .await?
                            .is_none()
                } else {
                    false
                };

                // A splittable stage runs one bundle per queued work item. Take
                // the next item here (the initialization bundle has no item), so
                // each started bundle gets distinct seed bytes.
                let (sdf_seed, sdf_initialized, sdf_progress_tick) = match &node {
                    ExecutableNode::Splittable(_) => {
                        let queue = sdf_queues.entry(stage_id.clone()).or_default();
                        let initialized = queue.initialized;
                        let seed = if initialized {
                            Some(queue.items.pop_front().ok_or_else(|| {
                                anyhow!("SDF stage '{stage_id}' was scheduled without queued work")
                            })?)
                        } else {
                            None
                        };
                        if let Some(item) = &seed {
                            self.capacity.consume_sdf_item(item.seed.len());
                            if let Some(enqueued_at) = item.enqueued_at() {
                                self.capacity.record_residual_wait(enqueued_at.elapsed());
                            }
                        }
                        log::info!(
                            "SDF stage '{stage_id}': starting bundle, initialized={initialized}, \
                             queue_depth={}, in_flight={}, seed_bytes={}",
                            queue.items.len(),
                            scheduler.watermarks().in_flight_bundles(&stage_id),
                            seed.as_ref().map_or(0, |item| item.seed.len())
                        );
                        (seed, queue.initialized, queue.progress_tick)
                    }
                    _ => (None, false, None),
                };

                // For stateless SDK worker stages, partition multi-split Paimon
                // inputs across available worker slots. The first bundle plans
                // the wave and enqueues the remaining partitions; subsequent
                // bundles pop from that wave.
                let worker_input_stream = match &node {
                    ExecutableNode::Worker(stage)
                        if timers.is_empty() && stage.is_stateless_parallelizable() =>
                    {
                        if let Some(wave) = worker_waves.get_mut(&stage_id) {
                            wave.streams.pop_front()
                        } else {
                            let max_partitions = self.workers.config().total_bundle_slots;
                            let reader_id = stage_source_transform_id(stage);
                            let pcollection_id = stage.input_pcol().id().clone();
                            if let Some(planned) = self
                                .store
                                .plan_incremental_windowed_partitions(
                                    &reader_id,
                                    &pcollection_id,
                                    max_partitions,
                                )
                                .await?
                            {
                                let mut streams: VecDeque<WindowedValueStream> =
                                    planned.streams.into();
                                let first = streams.pop_front();
                                let remaining = streams.len();
                                if remaining > 0 {
                                    log::info!(
                                        "Worker stage '{stage_id}': fanning out {} disjoint \
                                         input partitions across worker pool",
                                        remaining + 1
                                    );
                                    worker_waves.insert(
                                        stage_id.clone(),
                                        WorkerPartitionWave {
                                            reader_id,
                                            pcollection_id,
                                            latest_snapshot: planned.latest_snapshot,
                                            streams,
                                            total_input_count: 0,
                                        },
                                    );
                                    scheduler
                                        .watermarks_mut()
                                        .enqueue_bundles(&stage_id, remaining)?;
                                    enqueued_worker_partitions = true;
                                }
                                first
                            } else {
                                None
                            }
                        }
                    }
                    _ => None,
                };

                let immediate_sdf_tx = immediate_sdf_tx.clone();
                let split_proposals_tx = split_proposals_tx.clone();
                let scheduler_capacity = scheduler.capacity().clone();
                in_flight.spawn(async move {
                    let _lease = lease;
                    if let ExecutableNode::Splittable(stage) = node {
                        let mut executor =
                            SplittableStageExecutor::new(runtime, scheduler_capacity.clone());
                        let run = match executor
                            .execute_bundle(
                                &stage,
                                output_metadata,
                                sdf_seed,
                                sdf_initialized,
                                sdf_progress_tick,
                                immediate_sdf_tx,
                                split_proposals_tx,
                            )
                            .await
                        {
                            Ok((response, outcome)) => (
                                Ok(ControlResponse::ProcessBundleSuccess(response)),
                                StageRun::Sdf { outcome },
                            ),
                            Err(err) => (Err(err), StageRun::Plain { input_count: None }),
                        };
                        (idx, run.0, run.1)
                    } else {
                        let mut executor = StageExecutor::new(runtime);
                        let result = if let Some(input_stream) = worker_input_stream {
                            executor
                                .execute_with_input_stream(
                                    node,
                                    input_metadata,
                                    output_metadata,
                                    input_stream,
                                    input_watermark,
                                )
                                .await
                        } else {
                            executor
                                .execute_with_timers_and_completion(
                                    node,
                                    input_metadata,
                                    output_metadata,
                                    timers,
                                    input_watermark,
                                    upstream_complete,
                                )
                                .await
                        };
                        let input_count = executor.last_input_count();
                        (
                            idx,
                            result,
                            StageRun::Plain {
                                input_count: Some(input_count),
                            },
                        )
                    }
                });
            }

            if enqueued_worker_partitions {
                continue;
            }

            if in_flight.is_empty() {
                let promoted_delayed = promote_due_delayed_sdf(
                    scheduler,
                    &mut sdf_queues,
                    &mut delayed_sdf,
                    Instant::now(),
                )?;
                if promoted_delayed > 0 {
                    continue;
                }

                // (1) Runner-source progress (TestStream): one event per run. Apply
                // the reported watermark / processing time, and either re-arm the
                // source for its next event or mark it finished.
                let source_progress = self.apply_source_progress(scheduler).await?;

                // (2) Fire event-time timers the (possibly advanced) watermark
                // reached; this also drains timers re-armed from inside `@OnTimer`
                // once the source has reported `+inf`.
                let promoted_et = self
                    .promote_due_event_time_timers(scheduler, &mut pending_timers)
                    .await?;

                // (3) Fire any processing-time timers already due at `now`. With the
                // wall clock this is usually empty and the wait below handles the
                // deadline; with a TestStream's paused clock it is how an
                // `advanceProcessingTime` event fires timers.
                let fired_pt = self
                    .fire_due_processing_time(scheduler, &mut pending_timers)
                    .await?;

                // Any applied source progress can change scheduling: a re-arm makes a
                // source runnable, and a watermark advance can make a gated
                // aggregation ready again (e.g. its window expiring at `+inf`). Re-loop
                // so `next_nodes` re-evaluates readiness before concluding deadlock.
                if source_progress > 0 || promoted_et > 0 || fired_pt > 0 {
                    continue;
                }

                // Nothing is due now. A paused (TestStream) clock never advances on
                // its own, so if no delayed SDF residuals are pending and the graph
                // is not complete, it is deadlocked.
                if self.timer_service.is_manual() {
                    if let Some(due_at) = delayed_sdf.next_deadline() {
                        tokio::time::sleep_until(tokio::time::Instant::from_std(due_at)).await;
                        continue;
                    }
                    if scheduler.is_complete() {
                        self.warn_stranded_event_time_timers().await;
                        break;
                    }
                    if scheduler.watermarks_mut().release_empty_input_holds() > 0 {
                        continue;
                    }
                    return Err(anyhow!(
                        "executable graph deadlocked: processing time is paused at {} with no due timers",
                        self.timer_service.now()
                    ));
                }

                let pt_deadline = self.timer_service.next_processing_deadline().await?;
                let sdf_deadline = delayed_sdf.next_deadline();
                let now_instant = Instant::now();
                let pt_wait = pt_deadline.map(|deadline| {
                    let now = self.timer_service.now();
                    Duration::from_millis(deadline.saturating_sub(now).max(0) as u64)
                });
                let sdf_wait =
                    sdf_deadline.map(|due_at| due_at.saturating_duration_since(now_instant));

                if let Some(wait) = sdf_wait
                    && pt_wait.is_none_or(|pt| wait <= pt)
                {
                    if !wait.is_zero() {
                        tokio::time::sleep(wait).await;
                    }
                    continue;
                }

                match pt_deadline {
                    Some(deadline) => {
                        let now = self.timer_service.now();
                        if now < deadline {
                            tokio::time::sleep(Duration::from_millis((deadline - now) as u64))
                                .await;
                        }
                        if self
                            .fire_due_processing_time(scheduler, &mut pending_timers)
                            .await?
                            == 0
                        {
                            if !delayed_sdf.is_empty() {
                                continue;
                            }
                            if scheduler.is_complete() {
                                break;
                            }
                            return Err(anyhow!(
                                "executable graph deadlocked: timer deadline passed but nothing was due"
                            ));
                        }
                        continue;
                    }
                    None => {
                        if scheduler.is_complete() {
                            self.warn_stranded_event_time_timers().await;
                            break;
                        }
                        if scheduler.watermarks_mut().release_empty_input_holds() > 0 {
                            continue;
                        }
                        return Err(anyhow!(
                            "executable graph deadlocked: no ready nodes and no in-flight work"
                        ));
                    }
                }
            }

            let next_delayed_sdf = delayed_sdf.next_deadline();
            let joined = tokio::select! {
                biased;
                joined = in_flight.join_next() => joined,
                connection = self.workers.wait_for_connection_after(worker_generation) => {
                    connection?;
                    log::info!("additional SDK worker connected; adding execution capacity");
                    continue;
                }
                _ = async {
                    if let Some(due_at) = next_delayed_sdf {
                        tokio::time::sleep_until(tokio::time::Instant::from_std(due_at)).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    continue;
                }
                Some((stage_id, item)) = immediate_sdf_rx.recv() => {
                    let (ready_count, delayed_count) = admit_sdf_items(
                        scheduler,
                        &mut sdf_queues,
                        &mut delayed_sdf,
                        &mut residual_holds,
                        &self.capacity,
                        &stage_id,
                        [item],
                        Instant::now(),
                    )?;
                    let queue = sdf_queues
                        .get(&stage_id)
                        .expect("enqueued SDF stage must have a queue");
                    log::info!(
                        "SDF stage '{stage_id}': admitted split work item \
                         (ready={ready_count}, delayed={delayed_count}), \
                         queue_depth={}, in_flight={}, holds={:?}",
                        queue.items.len(),
                        scheduler.watermarks().in_flight_bundles(&stage_id),
                        residual_holds.get(&stage_id)
                    );
                    continue;
                }
                Some(proposal) = split_proposals_rx.recv() => {
                    let reservation = self.capacity.try_reserve_split();
                    let no_capacity = reservation.is_none();
                    let _ = proposal.grant.send(reservation);
                    if no_capacity {
                        log::debug!(
                            "SDF split proposal deferred: no capacity after fair scheduling; \
                             outstanding={:?}",
                            self.capacity.snapshot()
                        );
                    }
                    continue;
                }
            };

            if let Some(joined) = joined {
                let (idx, result, run) = joined?;
                result?;
                let stage_id = scheduler.stage_id(idx);

                // Release the holds of the item this bundle consumed, publish the
                // holds of the residuals it produced, queue those residuals, and
                // declare them to the scheduler so the stage is not considered
                // complete while any remain.
                //
                // This must happen BEFORE `mark_complete_with_min` refreshes: a hold
                // can only clamp a watermark that has not advanced yet, and the
                // refresh inside completion would otherwise let the producer's output
                // run ahead of the deferred work.
                let input_count = match run {
                    StageRun::Sdf { outcome } => {
                        remove_holds(&mut residual_holds, &stage_id, &outcome.consumed_holds);
                        let queue = sdf_queues.entry(stage_id.clone()).or_default();
                        queue.initialized = outcome.initialized;
                        queue.progress_tick = Some(outcome.progress_tick);
                        let (ready_count, delayed_count) = admit_sdf_items(
                            scheduler,
                            &mut sdf_queues,
                            &mut delayed_sdf,
                            &mut residual_holds,
                            &self.capacity,
                            &stage_id,
                            outcome.items,
                            Instant::now(),
                        )?;
                        let queue = sdf_queues
                            .get(&stage_id)
                            .expect("SDF completion stage must have a queue");
                        log::info!(
                            "SDF stage '{stage_id}': admitted work item(s) \
                             (ready={ready_count}, delayed={delayed_count}), queue_depth={}, \
                             in_flight={}, holds={:?}",
                            queue.items.len(),
                            // This bundle has not been marked complete yet.
                            scheduler
                                .watermarks()
                                .in_flight_bundles(&stage_id)
                                .saturating_sub(1),
                            residual_holds.get(&stage_id)
                        );
                        // Any split events sent just before the parent response are
                        // already queued in this channel. Drain them before the parent
                        // can be marked complete, otherwise an empty in-flight set could
                        // briefly make the stage look finished.
                        while let Ok((event_stage, item)) = immediate_sdf_rx.try_recv() {
                            let (ready_count, delayed_count) = admit_sdf_items(
                                scheduler,
                                &mut sdf_queues,
                                &mut delayed_sdf,
                                &mut residual_holds,
                                &self.capacity,
                                &event_stage,
                                [item],
                                Instant::now(),
                            )?;
                            let queue = sdf_queues
                                .get(&event_stage)
                                .expect("drained SDF stage must have a queue");
                            log::info!(
                                "SDF stage '{event_stage}': admitted split work item before \
                                 parent completion (ready={ready_count}, delayed={delayed_count}), \
                                 queue_depth={}, in_flight={}, holds={:?}",
                                queue.items.len(),
                                scheduler.watermarks().in_flight_bundles(&event_stage),
                                residual_holds.get(&event_stage)
                            );
                        }
                        None
                    }
                    StageRun::Plain { input_count } => input_count,
                };

                // Take the committed minimum (and commit any multi-partition
                // worker read cursor) only on the producer's last bundle of the
                // wave: `in_flight_bundles` still counts this bundle, and
                // `queued_bundles` must also be zero.
                let is_last_of_wave = scheduler.watermarks().in_flight_bundles(&stage_id) <= 1
                    && scheduler.watermarks().queued_bundles(&stage_id) == 0;
                let input_count = if let Some(wave) = worker_waves.get_mut(&stage_id) {
                    wave.total_input_count += input_count.unwrap_or(0);
                    if is_last_of_wave {
                        let wave = worker_waves
                            .remove(&stage_id)
                            .expect("worker wave present above");
                        self.store
                            .set_cursor(&wave.reader_id, &wave.pcollection_id, wave.latest_snapshot)
                            .await?;
                        Some(wave.total_input_count)
                    } else {
                        None
                    }
                } else {
                    input_count
                };
                let output_min_ts = if is_last_of_wave {
                    scheduler
                        .output_edge_metadata_all(idx)
                        .into_iter()
                        .filter_map(|meta| {
                            self.store.take_commit_min_timestamp(&meta.produced_pcol_id)
                        })
                        .min()
                } else {
                    None
                };
                // Timers set by this bundle are already durable when the
                // executor future completes. Install their holds before marking
                // the bundle complete: `mark_complete` refreshes watermarks, and
                // a hold cannot pull an output watermark back down after that
                // refresh has advanced it to its bounded end.
                self.sync_event_time_holds(scheduler).await?;
                scheduler.mark_complete_with_min_and_input(idx, output_min_ts, input_count);
            }
        }

        Ok(())
    }

    /// Rebuild every stage's watermark holds from the durable event-time
    /// timers, before the scheduler picks the next work to run. Iit helps decide
    /// whether downstream stages are allowed to consider this stage's event-time work complete.
    ///
    /// FlareDB executes the graph stage-by-stage in the scheduling
    /// loop (`run_pipeline`). As a stage's bundle executes, the SDK may persist
    /// event-time timers — set, clear, or re-arm — so the set of pending timers
    /// changes as the run progresses.
    ///
    /// A pending event-time timer represents future work (e.g. a window's closing
    /// pane). Until it fires, the owning stage's **output watermark** is held at
    /// the timer's `hold_timestamp`. Downstream stages use watermarks to determine
    /// when earlier event-time work is complete (which windows are ready and which
    /// timers are due), without the hold, downstream stages could advance past
    /// this stage's pending work and finalize too early.
    ///
    /// The durable timer store is the source of truth, so the holds map is rebuilt
    /// from it on each scheduling iteration. This ensures timers set, cleared, or
    /// re-armed during a bundle are reflected before the next scheduling decision.
    /// Holds clamp output only and never block a stage's own readiness. Timers whose
    /// transform maps to no stage are ignored.
    ///
    async fn sync_event_time_holds(&self, scheduler: &mut NodeScheduler) -> anyhow::Result<()> {
        let mut watermark_holds: HashMap<String, Vec<Timestamp>> = HashMap::new();
        for timer in self.timer_service.all_event_time_timers().await? {
            if let Some(stage) = scheduler.stage_for_transform(&timer.key.transform_id) {
                watermark_holds
                    .entry(stage)
                    .or_default()
                    .push(timer.hold_timestamp);
            }
        }
        scheduler
            .watermarks_mut()
            .set_event_time_holds(&watermark_holds);
        Ok(())
    }

    /// Promote every persisted event-time timer whose owning stage's input
    /// watermark has reached it, deleting each from the store before delivering
    /// it (at-most-once) and queueing it for that stage's next bundle.
    ///
    /// Returns the number of timers promoted.
    async fn promote_due_event_time_timers(
        &self,
        scheduler: &mut NodeScheduler,
        pending_timers: &mut HashMap<String, Vec<TimerEntry>>,
    ) -> anyhow::Result<usize> {
        let event_timers = self.timer_service.all_event_time_timers().await?;
        if event_timers.is_empty() {
            return Ok(0);
        }

        let mut promoted = 0usize;
        for (stage, timers) in scheduler.promote_due_event_time_timers(&event_timers) {
            self.timer_service.delete_all(&timers).await?;
            log::info!(
                "firing {} due event-time timer(s) for stage '{}'",
                timers.len(),
                stage
            );
            promoted += timers.len();
            pending_timers.entry(stage).or_default().extend(timers);
        }
        Ok(promoted)
    }

    fn new_bundle_runtime(&self, lease: &WorkerLease) -> BundleRuntime {
        let worker = self.workers.worker(lease);
        let index = worker.index();
        BundleRuntime::new(
            worker.control(),
            worker.data(),
            self.store.clone(),
            self.pipeline_coders.clone(),
            self.pipeline_components.clone(),
            self.window_mergers
                .get(index)
                .and_then(std::clone::Clone::clone),
            self.timer_service.clone(),
            self.source_reports_tx.clone(),
            ApiServiceDescriptor {
                url: worker.endpoint().to_string(),
                ..Default::default()
            },
            worker.registered_stages(),
        )
    }

    /// Apply runner-source progress reports (TestStream).
    ///
    /// For each report: advance the source's watermark and/or the processing-time
    /// clock, then either mark the source finished (its last event) or re-arm it so
    /// it runs again for the next scripted event. Returns the number of reports
    /// applied, so the caller re-evaluates scheduling after the watermark moved (a
    /// gated aggregation may have become ready).
    async fn apply_source_progress(
        &mut self,
        scheduler: &mut NodeScheduler,
    ) -> anyhow::Result<usize> {
        let mut applied = 0usize;
        while let Ok(progress) = self.source_reports_rx.try_recv() {
            applied += 1;
            if let Some(watermark) = progress.watermark {
                scheduler
                    .watermarks_mut()
                    .report_source_watermark(&progress.stage_id, watermark)?;
                log::info!(
                    "source '{}' advanced watermark to {}",
                    progress.stage_id,
                    format_timestamp(watermark)
                );
            }
            if let Some(processing_time) = progress.processing_time {
                self.timer_service.set_processing_time(processing_time);
                log::info!(
                    "source '{}' advanced processing time to {}",
                    progress.stage_id,
                    processing_time
                );
            }
            if progress.done {
                scheduler
                    .watermarks_mut()
                    .report_source_finished(&progress.stage_id)?;
                log::info!("source '{}' finished", progress.stage_id);
            } else {
                scheduler.watermarks_mut().mark_rerun(&progress.stage_id)?;
            }
        }
        if applied > 0 {
            scheduler.watermarks_mut().refresh();
        }
        Ok(applied)
    }

    /// Fire every processing-time timer already due at [`TimerService::now`].
    ///
    /// Returns the number of timers promoted. Used both for a paused TestStream
    /// clock and to fire timers due immediately at the wall-clock time.
    async fn fire_due_processing_time(
        &self,
        scheduler: &mut NodeScheduler,
        pending_timers: &mut HashMap<String, Vec<TimerEntry>>,
    ) -> anyhow::Result<usize> {
        let due = self
            .timer_service
            .take_due_processing_time(self.timer_service.now())
            .await?;
        if due.is_empty() {
            return Ok(0);
        }
        log::info!(
            "firing {} due processing-time timer(s): [{}]",
            due.len(),
            summarize_due_timers(&due)
        );
        for (stage, timers) in scheduler.promote_due_timers(&due) {
            pending_timers.entry(stage).or_default().extend(timers);
        }
        Ok(due.len())
    }

    /// Warn about event-time timers that will never fire because no watermark
    /// reached them before the run ended.
    async fn warn_stranded_event_time_timers(&self) {
        match self.timer_service.all_event_time_timers().await {
            Ok(stranded) if !stranded.is_empty() => log::warn!(
                "finishing with {} event-time timer(s) never reached by a watermark; they will not fire",
                stranded.len()
            ),
            _ => {}
        }
    }
}

/// Render due timers for logging, capping a large batch so one line stays
/// readable: up to five `transform:family@fire_ms` entries, then `+N more`.
fn summarize_due_timers(due: &[TimerEntry]) -> String {
    const SHOWN: usize = 5;
    let shown = due
        .iter()
        .take(SHOWN)
        .map(|timer| {
            format!(
                "{}:{}@{}ms",
                timer.key.transform_id, timer.key.timer_family_id, timer.fire_timestamp
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    if due.len() > SHOWN {
        format!("{shown}, +{} more", due.len() - SHOWN)
    } else {
        shown
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holds_are_a_multiset_union_across_bundles() {
        let mut holds: HashMap<String, Vec<Timestamp>> = HashMap::new();
        add_holds(&mut holds, "s", &[50, 200]);
        add_holds(&mut holds, "s", &[50]);
        // The same timestamp can be held more than once (one per bundle).
        assert_eq!(holds["s"], vec![50, 200, 50]);

        // Releasing a bundle removes one occurrence of each of its holds.
        remove_holds(&mut holds, "s", &[50]);
        assert_eq!(holds["s"], vec![200, 50]);

        remove_holds(&mut holds, "s", &[50, 200]);
        assert!(!holds.contains_key("s"), "all holds released");
    }

    #[test]
    fn releasing_absent_holds_is_a_no_op() {
        let mut holds: HashMap<String, Vec<Timestamp>> = HashMap::new();
        remove_holds(&mut holds, "missing", &[1]);
        add_holds(&mut holds, "s", &[]);
        assert!(holds.is_empty());
    }

    #[test]
    fn delayed_sdf_queue_pops_items_in_deadline_then_fifo_order() {
        let mut queue = DelayedSdfQueue::default();
        let base = Instant::now();
        let later = SdfWorkItem::with_delay(vec![3], vec![30], 1, Duration::from_millis(500));
        let first = SdfWorkItem::with_delay(vec![1], vec![10], 1, Duration::from_millis(100));
        let second = SdfWorkItem::with_delay(vec![2], vec![20], 1, Duration::from_millis(100));

        queue.push("s".to_string(), later, base + Duration::from_millis(500));
        queue.push("s".to_string(), first, base + Duration::from_millis(100));
        queue.push("s".to_string(), second, base + Duration::from_millis(100));

        assert_eq!(queue.next_deadline(), Some(base + Duration::from_millis(100)));
        assert!(queue.pop_due(base + Duration::from_millis(50)).is_empty());

        let due = queue.pop_due(base + Duration::from_millis(100));
        assert_eq!(due.len(), 2);
        assert_eq!(due[0].1.seed, vec![1]);
        assert_eq!(due[1].1.seed, vec![2]);
        assert_eq!(queue.next_deadline(), Some(base + Duration::from_millis(500)));

        let remaining = queue.pop_due(base + Duration::from_millis(500));
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].1.seed, vec![3]);
        assert!(queue.is_empty());
    }

    #[test]
    fn delayed_sdf_items_hold_watermarks_and_capacity_without_double_counting_on_promotion() {
        use crate::fusion::pipeline::ConsumerMetaData;
        use crate::jobservice::urns::beam_urns;
        use crate::transforms::from_urn;
        use petgraph::Graph;

        let mut graph = Graph::<ExecutableNode, ConsumerMetaData>::new();
        let node = ExecutableNode::Runner(from_urn(
            beam_urns::IMPULSE_TRANSFORM,
            "sdf-stage".to_string(),
            HashMap::new(),
            HashMap::new(),
        ));
        let stage_id = node.id();
        graph.add_node(node);
        let executable = ExecutableGraph::from_graph_for_test(
            graph,
            ConsumerMetaData {
                producer_transform_id: "root".to_string(),
                produced_pcol_id: "root-pcol".to_string(),
                coder_id: "coder".to_string(),
                component_coder: None,
                consumer_transfrom_id: stage_id.clone(),
            },
        );
        let capacity = Arc::new(ExecutionCapacity::new(PoolConfig::for_concurrency(2, 2)));
        let mut scheduler = NodeScheduler::new_with_capacity(executable, capacity.clone());
        let mut sdf_queues = HashMap::new();
        let mut delayed_sdf = DelayedSdfQueue::default();
        let mut residual_holds = HashMap::new();
        let now = Instant::now();

        let item = SdfWorkItem::with_delay(
            vec![1, 2, 3, 4],
            vec![100],
            1,
            Duration::from_millis(250),
        );
        let (ready, delayed) = admit_sdf_items(
            &mut scheduler,
            &mut sdf_queues,
            &mut delayed_sdf,
            &mut residual_holds,
            &capacity,
            &stage_id,
            [item],
            now,
        )
        .unwrap();

        assert_eq!((ready, delayed), (0, 1));
        assert_eq!(scheduler.watermarks().queued_bundles(&stage_id), 0);
        assert_eq!(residual_holds.get(&stage_id), Some(&vec![100]));
        assert_eq!(capacity.snapshot().queued_sdf_items, 1);
        assert_eq!(capacity.snapshot().queued_sdf_bytes, 4);
        assert!(sdf_queues[&stage_id].items.is_empty());

        // Not due yet.
        assert_eq!(
            promote_due_delayed_sdf(
                &mut scheduler,
                &mut sdf_queues,
                &mut delayed_sdf,
                now + Duration::from_millis(100),
            )
            .unwrap(),
            0
        );

        // Once due, item moves to ready queue without duplicating holds or capacity.
        assert_eq!(
            promote_due_delayed_sdf(
                &mut scheduler,
                &mut sdf_queues,
                &mut delayed_sdf,
                now + Duration::from_millis(250),
            )
            .unwrap(),
            1
        );
        assert!(delayed_sdf.is_empty());
        assert_eq!(scheduler.watermarks().queued_bundles(&stage_id), 1);
        assert_eq!(sdf_queues[&stage_id].items.len(), 1);
        assert_eq!(residual_holds.get(&stage_id), Some(&vec![100]));
        assert_eq!(capacity.snapshot().queued_sdf_items, 1);
        assert_eq!(capacity.snapshot().queued_sdf_bytes, 4);
    }
}
