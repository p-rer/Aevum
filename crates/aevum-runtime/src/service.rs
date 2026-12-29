use std::{
    collections::BTreeMap,
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use serde::{Deserialize, Serialize};

use crate::{
    BoundExecutionPlan, CancellationToken, CpuExecutionCoordinator, CpuExecutionLimits,
    CpuExecutionResult, CpuProcessLimits, CpuProcessResourceBudget, CpuProcessResourceSnapshot,
    CpuResourceUsage, EvaluationCacheLimits, EvaluationCacheStats, EvaluationCacheStore,
    EvaluationRequest, KernelError, RequestExecutionStatus, RequestExpansionLimits,
    RequestWorkState, RetainedOutputLimits, expand_execution_request_graph,
};

static NEXT_EXECUTION_ID: AtomicU64 = AtomicU64::new(1);

/// Process-local identity for one accepted execution.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ExecutionId(String);

impl ExecutionId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ExecutionId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Observable lifecycle state of an accepted execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionState {
    Accepted,
    Running,
    WaitingForResources,
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
}

/// Bounded aggregate progress; it deliberately contains no media payloads or diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionProgress {
    pub total: usize,
    pub pending: usize,
    pub ready: usize,
    pub running: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub blocked: usize,
    pub cancelled: usize,
}

impl ExecutionProgress {
    fn include(&mut self, state: RequestWorkState) {
        self.total += 1;
        match state {
            RequestWorkState::Pending => self.pending += 1,
            RequestWorkState::Ready => self.ready += 1,
            RequestWorkState::Running => self.running += 1,
            RequestWorkState::Succeeded => self.succeeded += 1,
            RequestWorkState::Failed => self.failed += 1,
            RequestWorkState::Blocked => self.blocked += 1,
            RequestWorkState::Cancelled => self.cancelled += 1,
        }
    }

    fn from_requests(requests: &[RequestExecutionStatus]) -> Self {
        let mut progress = Self::default();
        for request in requests {
            progress.include(request.state);
        }
        progress
    }
}

/// CPU resources currently reserved by the execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionResourceUsage {
    pub in_flight: usize,
    pub cpu_threads: u16,
    pub memory_bytes: u64,
    /// Component-wise peak simultaneous local scheduler reservations.
    #[serde(default)]
    pub peak: CpuResourceUsage,
}

/// Snapshot of lifecycle and resource state at the time of inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSnapshot {
    pub id: ExecutionId,
    pub state: ExecutionState,
    pub progress: ExecutionProgress,
    pub resources: ExecutionResourceUsage,
}

/// Scope of an aggregate evaluation-cache snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvaluationCacheSnapshotScope {
    /// Counters and retained usage for the cache store shared by service owners.
    SharedStore,
}

/// Consistent, versioned limits and aggregate counters for one shared evaluation cache store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvaluationCacheSnapshot {
    /// Version of this snapshot's serialized shape.
    pub schema_version: u32,
    /// Aggregation scope represented by this snapshot.
    pub scope: EvaluationCacheSnapshotScope,
    /// Configured entry and retained-byte bounds for the represented store.
    pub limits: EvaluationCacheLimits,
    /// Aggregate counters and current retained usage for the represented store.
    pub stats: EvaluationCacheStats,
}

/// One bounded request to execute selected project outputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionRequest {
    pub requested_outputs: BTreeMap<String, Vec<EvaluationRequest>>,
    pub expansion_limits: RequestExpansionLimits,
    pub execution_limits: CpuExecutionLimits,
}

/// Bounds the number of execution records retained by the service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionServiceLimits {
    pub max_retained_executions: NonZeroUsize,
}

impl Default for ExecutionServiceLimits {
    fn default() -> Self {
        Self {
            max_retained_executions: NonZeroUsize::new(64).expect("64 is non-zero"),
        }
    }
}

/// Process-local application service for submitting and inspecting CPU executions.
///
/// The service retains bounded lifecycle records and a separately bounded evaluation cache.
/// Polling a completed execution transfers its result to the caller exactly once; lifecycle records
/// do not retain completed result payloads. Bound plans must outlive the service entries that
/// reference them.
pub struct ExecutionService<'a> {
    executions: BTreeMap<ExecutionId, ExecutionHandle<'a>>,
    limits: ExecutionServiceLimits,
    process_budget: CpuProcessResourceBudget,
    cache_store: Arc<Mutex<EvaluationCacheStore>>,
    retained_output_limits: RetainedOutputLimits,
}

impl<'a> Default for ExecutionService<'a> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a> ExecutionService<'a> {
    /// Creates a service with its own default process resource budget.
    /// Use `with_shared_budget` when multiple services must share one process cap.
    pub fn new() -> Self {
        Self::with_limits(ExecutionServiceLimits::default())
    }

    pub fn with_limits(limits: ExecutionServiceLimits) -> Self {
        Self::with_shared_budget(
            limits,
            CpuProcessResourceBudget::new(CpuProcessLimits::default()),
        )
    }

    /// Creates a service with an explicit process resource budget.
    pub fn with_process_limits(process_limits: CpuProcessLimits) -> Self {
        Self::with_shared_budget(
            ExecutionServiceLimits::default(),
            CpuProcessResourceBudget::new(process_limits),
        )
    }

    /// Creates a service that shares aggregate reservations with other owners of `process_budget`.
    pub fn with_shared_budget(
        limits: ExecutionServiceLimits,
        process_budget: CpuProcessResourceBudget,
    ) -> Self {
        Self::with_shared_budget_and_cache_limits(
            limits,
            process_budget,
            EvaluationCacheLimits::default(),
        )
    }

    /// Creates a service with independent process-admission and cache-retention limits.
    pub fn with_shared_budget_and_cache_limits(
        limits: ExecutionServiceLimits,
        process_budget: CpuProcessResourceBudget,
        cache_limits: EvaluationCacheLimits,
    ) -> Self {
        Self::with_shared_budget_and_cache_store(
            limits,
            process_budget,
            Arc::new(Mutex::new(EvaluationCacheStore::new(cache_limits))),
        )
    }

    /// Creates a service sharing both process reservations and an explicitly owned cache store.
    pub fn with_shared_budget_and_cache_store(
        limits: ExecutionServiceLimits,
        process_budget: CpuProcessResourceBudget,
        cache_store: Arc<Mutex<EvaluationCacheStore>>,
    ) -> Self {
        Self::with_shared_budget_and_cache_store_and_retained_output_limits(
            limits,
            process_budget,
            cache_store,
            RetainedOutputLimits::default(),
        )
    }

    /// Creates a service with an independently configured per-execution retained-output limit.
    pub fn with_shared_budget_and_cache_store_and_retained_output_limits(
        limits: ExecutionServiceLimits,
        process_budget: CpuProcessResourceBudget,
        cache_store: Arc<Mutex<EvaluationCacheStore>>,
        retained_output_limits: RetainedOutputLimits,
    ) -> Self {
        Self {
            executions: BTreeMap::new(),
            limits,
            process_budget,
            cache_store,
            retained_output_limits,
        }
    }

    /// Returns bounded aggregate resource usage for the shared process budget.
    pub fn process_resources(&self) -> CpuProcessResourceSnapshot {
        self.process_budget.snapshot()
    }

    /// Returns counters and retained usage for the cache store shared by this service.
    ///
    /// The result is store-scoped rather than execution-scoped when multiple services share
    /// the same cache store. The mutex provides one internally consistent snapshot.
    pub fn cache_stats(&self) -> EvaluationCacheStats {
        self.cache_store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stats()
    }

    /// Returns limits and statistics from one consistent shared-store snapshot.
    pub fn cache_snapshot(&self) -> EvaluationCacheSnapshot {
        let store = self
            .cache_store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        EvaluationCacheSnapshot {
            schema_version: 1,
            scope: EvaluationCacheSnapshotScope::SharedStore,
            limits: store.limits(),
            stats: store.stats(),
        }
    }

    /// Accepts a fully bound plan and bounded request expansion.
    ///
    /// Coordinator construction/admission errors are returned before an execution ID is issued.
    /// Submission is rejected when the bounded execution registry is full.
    pub fn submit(
        &mut self,
        bound_plan: &'a BoundExecutionPlan,
        request: ExecutionRequest,
    ) -> Result<ExecutionId, KernelError> {
        if self.executions.len() >= self.limits.max_retained_executions.get() {
            return Err(KernelError::new(
                "execution_registry_full",
                "The process-local execution registry reached its configured retention limit.",
            ));
        }
        if request.requested_outputs.is_empty()
            || request.requested_outputs.values().all(Vec::is_empty)
        {
            return Err(KernelError::new(
                "execution_no_requests",
                "At least one output evaluation request is required to submit an execution.",
            ));
        }
        let expansion = expand_execution_request_graph(
            bound_plan.plan(),
            &request.requested_outputs,
            request.expansion_limits,
        )
        .map_err(|error| KernelError::new(error.code, error.message))?;
        let coordinator =
            CpuExecutionCoordinator::new_with_process_budget_and_cache_store_and_retained_output_limits(
                bound_plan,
                expansion,
                request.execution_limits,
                self.process_budget.clone(),
                Arc::clone(&self.cache_store),
                self.retained_output_limits,
            )?;
        let sequence = next_execution_sequence()?;
        let id = ExecutionId(format!("exec-{}-{sequence}", std::process::id()));
        let cancellation = coordinator.cancellation_token();
        let _ = self.executions.insert(
            id.clone(),
            ExecutionHandle {
                coordinator: Some(coordinator),
                cancellation,
                terminal_state: None,
                terminal_progress: None,
                terminal_resources: None,
                started: false,
                cancel_requested: false,
            },
        );
        Ok(id)
    }

    /// Returns a bounded, side-effect-free snapshot for an accepted execution.
    pub fn inspect(&self, id: &ExecutionId) -> Result<ExecutionSnapshot, KernelError> {
        self.executions
            .get(id)
            .map(|execution| execution.snapshot(id))
            .ok_or_else(|| {
                KernelError::new(
                    "execution_not_found",
                    "The process-local execution ID is not registered.",
                )
            })
    }

    /// Requests cooperative cancellation for a non-terminal execution.
    pub fn cancel(&mut self, id: &ExecutionId) -> Result<bool, KernelError> {
        let Some(execution) = self.executions.get_mut(id) else {
            return Err(KernelError::new(
                "execution_not_found",
                "The process-local execution ID is not registered.",
            ));
        };
        Ok(execution.cancel())
    }

    /// Polls one execution and transfers its terminal result exactly once.
    pub fn poll(
        &mut self,
        id: &ExecutionId,
        context: &mut Context<'_>,
    ) -> Poll<Result<Option<CpuExecutionResult>, KernelError>> {
        let Some(execution) = self.executions.get_mut(id) else {
            return Poll::Ready(Err(KernelError::new(
                "execution_not_found",
                "The process-local execution ID is not registered.",
            )));
        };
        execution.poll(context).map(Ok)
    }

    /// Removes a terminal lifecycle record. Active executions must be cancelled and polled first.
    pub fn remove(&mut self, id: &ExecutionId) -> Result<(), KernelError> {
        let Some(execution) = self.executions.get(id) else {
            return Err(KernelError::new(
                "execution_not_found",
                "The process-local execution ID is not registered.",
            ));
        };
        if execution.terminal_state.is_none() {
            return Err(KernelError::new(
                "execution_not_terminal",
                "An active execution must reach a terminal state before its record is removed.",
            ));
        }
        let _ = self.executions.remove(id);
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.executions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.executions.is_empty()
    }
}

struct ExecutionHandle<'a> {
    coordinator: Option<CpuExecutionCoordinator<'a>>,
    cancellation: CancellationToken,
    terminal_state: Option<ExecutionState>,
    terminal_progress: Option<ExecutionProgress>,
    terminal_resources: Option<ExecutionResourceUsage>,
    started: bool,
    cancel_requested: bool,
}

impl ExecutionHandle<'_> {
    fn cancel(&mut self) -> bool {
        if self.terminal_state.is_some() || self.cancel_requested {
            return false;
        }
        self.cancel_requested = true;
        if let Some(coordinator) = self.coordinator.as_ref() {
            coordinator.withdraw_process_waiter();
        }
        self.cancellation.cancel();
        true
    }

    fn snapshot(&self, id: &ExecutionId) -> ExecutionSnapshot {
        let (progress, resources) = match (&self.coordinator, self.terminal_progress) {
            (Some(coordinator), _) => {
                let mut progress = ExecutionProgress::default();
                for item in coordinator.work_graph().items() {
                    progress.include(item.state);
                }
                (
                    progress,
                    resource_snapshot(
                        coordinator.work_graph().resource_usage(),
                        coordinator.work_graph().peak_resource_usage(),
                    ),
                )
            }
            (None, Some(progress)) => (progress, self.terminal_resources.unwrap_or_default()),
            (None, None) => (
                ExecutionProgress::default(),
                ExecutionResourceUsage::default(),
            ),
        };
        ExecutionSnapshot {
            id: id.clone(),
            state: self.state(),
            progress,
            resources,
        }
    }

    fn state(&self) -> ExecutionState {
        self.terminal_state.unwrap_or({
            if self.cancel_requested {
                ExecutionState::Cancelling
            } else if self
                .coordinator
                .as_ref()
                .is_some_and(|coordinator| coordinator.waiting_for_process_resources())
            {
                ExecutionState::WaitingForResources
            } else if self.started {
                ExecutionState::Running
            } else {
                ExecutionState::Accepted
            }
        })
    }

    fn poll(&mut self, context: &mut Context<'_>) -> Poll<Option<CpuExecutionResult>> {
        if self.terminal_state.is_some() {
            return Poll::Ready(None);
        }
        self.started = true;
        let outcome = match self.coordinator.as_mut() {
            Some(coordinator) => Pin::new(coordinator).poll(context),
            None => return Poll::Ready(None),
        };
        match outcome {
            Poll::Ready(result) => {
                self.terminal_state = Some(terminal_state(&result));
                self.terminal_progress = Some(ExecutionProgress::from_requests(&result.requests));
                self.terminal_resources = self.coordinator.as_ref().map(|coordinator| {
                    resource_snapshot(
                        coordinator.work_graph().resource_usage(),
                        coordinator.work_graph().peak_resource_usage(),
                    )
                });
                self.coordinator = None;
                Poll::Ready(Some(result))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for ExecutionHandle<'_> {
    fn drop(&mut self) {
        if self.coordinator.is_some() && self.terminal_state.is_none() {
            self.cancellation.cancel();
        }
    }
}

pub fn terminal_state(result: &CpuExecutionResult) -> ExecutionState {
    if result.cancelled {
        ExecutionState::Cancelled
    } else if !result.diagnostics.is_empty()
        || result.requests.iter().any(|request| {
            matches!(
                request.state,
                RequestWorkState::Failed | RequestWorkState::Blocked | RequestWorkState::Cancelled
            )
        })
    {
        ExecutionState::Failed
    } else {
        ExecutionState::Succeeded
    }
}

fn resource_snapshot(usage: CpuResourceUsage, peak: CpuResourceUsage) -> ExecutionResourceUsage {
    ExecutionResourceUsage {
        in_flight: usage.in_flight,
        cpu_threads: usage.cpu_threads,
        memory_bytes: usage.memory_bytes,
        peak,
    }
}

fn next_execution_sequence() -> Result<u64, KernelError> {
    let mut current = NEXT_EXECUTION_ID.load(Ordering::Relaxed);
    loop {
        let Some(next) = current.checked_add(1) else {
            return Err(KernelError::new(
                "execution_id_exhausted",
                "The process-local execution identifier space is exhausted.",
            ));
        };
        match NEXT_EXECUTION_ID.compare_exchange_weak(
            current,
            next,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return Ok(current),
            Err(observed) => current = observed,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, HashMap},
        num::{NonZeroU16, NonZeroUsize},
        sync::{Arc, Barrier, Mutex},
        task::{Context, Poll, Waker},
        thread,
    };

    use aevum_core::{
        Connection, Graph, Node, Output, PROJECT_FORMAT_VERSION, Project, Rational, plan_project,
    };

    use crate::{
        BoundExecutionPlan, CpuExecutionLimits, CpuProcessLimits, CpuProcessResourceBudget,
        EvaluationCacheLimits, EvaluationCacheStore, EvaluationRequest, ExecutionServiceLimits,
        MediaTime, MediaValue, REFERENCE_BACKEND_ID, RequestExpansionLimits, bind_execution_plan,
        reference_kernel_catalog,
    };

    use super::{ExecutionRequest, ExecutionResourceUsage, ExecutionService};

    #[test]
    fn execution_resource_usage_deserializes_legacy_snapshot_without_peak() {
        let usage: ExecutionResourceUsage = serde_json::from_value(serde_json::json!({
            "in_flight": 1,
            "cpu_threads": 2,
            "memory_bytes": 64
        }))
        .unwrap();
        assert_eq!(usage.in_flight, 1);
        assert_eq!(usage.peak, crate::CpuResourceUsage::default());
    }

    #[test]
    fn service_reuses_pure_results_across_separate_submissions() {
        let bound = cache_test_bound_plan();
        let request = cache_test_request();
        let mut service = ExecutionService::new();

        let first_id = service.submit(&bound, request.clone()).unwrap();
        let first = poll_to_completion(&mut service, &first_id);
        assert_cached_text_result(&first);

        let second_id = service.submit(&bound, request).unwrap();
        let second = poll_to_completion(&mut service, &second_id);
        assert_cached_text_result(&second);

        let snapshot = service.cache_snapshot();
        assert_eq!(snapshot.limits, EvaluationCacheLimits::default());
        assert_eq!(snapshot.stats.misses, 2);
        assert_eq!(snapshot.stats.hits, 2);
        assert_eq!(snapshot.stats.insertions, 2);
        assert_eq!(snapshot.stats.entries, 2);
    }

    #[test]
    fn cache_capacity_rejection_does_not_fail_successful_execution() {
        let bound = cache_test_bound_plan();
        let request = cache_test_request();
        let mut service = ExecutionService::with_shared_budget_and_cache_limits(
            ExecutionServiceLimits::default(),
            CpuProcessResourceBudget::new(CpuProcessLimits::default()),
            EvaluationCacheLimits {
                max_entries: 0,
                max_retained_bytes: 0,
            },
        );

        let id = service.submit(&bound, request).unwrap();
        let result = poll_to_completion(&mut service, &id);
        assert_cached_text_result(&result);

        let stats = service
            .cache_store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stats();
        assert_eq!(stats.entries, 0);
        assert_eq!(stats.rejected_insertions, 2);
    }

    #[test]
    fn separate_services_can_concurrently_share_one_cache_store() {
        let bound = cache_test_bound_plan();
        let request = cache_test_request();
        let cache_store = Arc::new(Mutex::new(EvaluationCacheStore::default()));
        let process_budget = CpuProcessResourceBudget::new(CpuProcessLimits::default());
        let service_limits = ExecutionServiceLimits::default();
        let mut first_service = ExecutionService::with_shared_budget_and_cache_store(
            service_limits,
            process_budget.clone(),
            Arc::clone(&cache_store),
        );
        let mut second_service = ExecutionService::with_shared_budget_and_cache_store(
            service_limits,
            process_budget,
            Arc::clone(&cache_store),
        );
        let first_id = first_service.submit(&bound, request.clone()).unwrap();
        let second_id = second_service.submit(&bound, request).unwrap();
        let barrier = Arc::new(Barrier::new(2));

        let (first, second) = thread::scope(|scope| {
            let first_barrier = Arc::clone(&barrier);
            let first_handle = scope.spawn(move || {
                first_barrier.wait();
                poll_to_completion(&mut first_service, &first_id)
            });
            let second_barrier = Arc::clone(&barrier);
            let second_handle = scope.spawn(move || {
                second_barrier.wait();
                poll_to_completion(&mut second_service, &second_id)
            });
            (
                first_handle
                    .join()
                    .unwrap_or_else(|_| panic!("first service thread must complete")),
                second_handle
                    .join()
                    .unwrap_or_else(|_| panic!("second service thread must complete")),
            )
        });
        assert_cached_text_result(&first);
        assert_cached_text_result(&second);

        let stats = cache_store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stats();
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.insertions, 2);
        assert_eq!(stats.hits + stats.misses, 4);
    }

    fn cache_test_bound_plan() -> BoundExecutionPlan {
        let catalog = reference_kernel_catalog().expect("reference catalog must be valid");
        let project = Project {
            format_version: PROJECT_FORMAT_VERSION,
            id: "service-cache-reuse".to_owned(),
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
            graph: Graph {
                nodes: vec![
                    Node {
                        id: "source".to_owned(),
                        kind: "reference.text_source".to_owned(),
                        definition_version: 1,
                        parameters: serde_json::Map::from_iter([(
                            "text".to_owned(),
                            serde_json::json!("cached-result"),
                        )]),
                    },
                    Node {
                        id: "sink".to_owned(),
                        kind: "reference.text_sink".to_owned(),
                        definition_version: 1,
                        parameters: serde_json::Map::new(),
                    },
                ],
                connections: vec![Connection {
                    from_node: "source".to_owned(),
                    from_port: "text".to_owned(),
                    to_node: "sink".to_owned(),
                    to_port: "text".to_owned(),
                }],
                outputs: vec![Output {
                    id: "result".to_owned(),
                    node: "sink".to_owned(),
                    port: "text".to_owned(),
                }],
            },
        };
        let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
            .plan
            .unwrap();
        bind_execution_plan(
            plan,
            &project,
            &catalog.node_registry,
            &catalog.kernel_registry,
            REFERENCE_BACKEND_ID,
            &HashMap::new(),
        )
        .unwrap()
    }

    fn cache_test_request() -> ExecutionRequest {
        ExecutionRequest {
            requested_outputs: BTreeMap::from([(
                "result".to_owned(),
                vec![EvaluationRequest::At {
                    time: MediaTime {
                        ticks: 0,
                        timebase: Rational {
                            numerator: 30,
                            denominator: 1,
                        },
                    },
                }],
            )]),
            expansion_limits: RequestExpansionLimits {
                max_items_per_upstream_request: NonZeroUsize::new(8).unwrap(),
                max_requests_per_node: NonZeroUsize::new(8).unwrap(),
                max_total_requests: NonZeroUsize::new(16).unwrap(),
            },
            execution_limits: CpuExecutionLimits {
                max_in_flight: NonZeroUsize::new(1).unwrap(),
                max_cpu_threads: NonZeroU16::new(1).unwrap(),
                max_memory_bytes: 1024,
            },
        }
    }

    fn assert_cached_text_result(result: &crate::CpuExecutionResult) {
        assert!(result.diagnostics.is_empty());
        assert!(matches!(
            result.root_outputs[0].values.as_slice(),
            [MediaValue::Text(value)] if value == "cached-result"
        ));
    }

    fn poll_to_completion(
        service: &mut ExecutionService<'_>,
        id: &super::ExecutionId,
    ) -> crate::CpuExecutionResult {
        let mut context = Context::from_waker(Waker::noop());
        loop {
            match service.poll(id, &mut context) {
                Poll::Ready(Ok(Some(result))) => return result,
                Poll::Ready(Ok(None)) => panic!("execution completed without a result"),
                Poll::Ready(Err(error)) => panic!("execution failed: {error:?}"),
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }
}
