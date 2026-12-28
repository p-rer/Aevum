use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

use aevum_core::StateScope;

use crate::{
    AdmittedRequestWork, BoundExecutionPlan, CacheInputProvenance, CancellationToken,
    CompletedRequestOutputStore, CpuExecutionLimits, CpuProcessReservation,
    CpuProcessResourceBudget, CpuProcessWaiter, EvaluationCacheIdentityInput, EvaluationCacheKey,
    EvaluationCacheStore, KernelCachePolicy, KernelError, KernelExecutionFuture,
    KernelExecutionResult, KernelInputs, KernelResourceEstimate, KernelResourceEstimationPolicy,
    KernelStateScopeKey, MediaValue, PendingStatefulRequest, RequestExpansion, RequestWorkGraph,
    RequestWorkKey, RequestWorkState, RetainedOutputBudget, RetainedOutputLimits,
    ScheduledNodeRequest, SchedulerSession, assemble_kernel_input_view_for_request,
    assemble_kernel_inputs_for_request,
    resolve_kernel_state_scope_key,
};

/// One requested graph output produced by a completed CPU execution.
pub struct RequestedRootOutput {
    pub output_id: String,
    pub node_id: String,
    pub port_id: String,
    pub request: ScheduledNodeRequest,
    pub values: Vec<MediaValue>,
}

/// Terminal state for one exact request work item.
#[derive(Debug)]
pub struct RequestExecutionStatus {
    pub key: RequestWorkKey,
    pub state: RequestWorkState,
}

/// Deterministically ordered result of one coordinated CPU execution.
pub struct CpuExecutionResult {
    pub root_outputs: Vec<RequestedRootOutput>,
    pub requests: Vec<RequestExecutionStatus>,
    pub diagnostics: Vec<KernelError>,
    pub cancelled: bool,
}

struct RootOutputSpec {
    output_id: String,
    node_id: String,
    port_id: String,
    key: RequestWorkKey,
}

struct ActiveRequest<'a> {
    index: usize,
    key: RequestWorkKey,
    future: KernelExecutionFuture<'a>,
    ticket: Option<PendingStatefulRequest>,
    persistent_scope: Option<(String, KernelStateScopeKey)>,
    process_reservation: Option<CpuProcessReservation>,
    cache_key: Option<EvaluationCacheKey>,
}

/// Drives an exact request work graph without spawning tasks or depending on an async runtime.
///
/// The coordinator itself implements Future; any executor that polls standard Rust futures can
/// drive it. Independent work is polled concurrently, while each persistent state scope has at
/// most one active request.
pub struct CpuExecutionCoordinator<'a> {
    bound_plan: &'a BoundExecutionPlan,
    expansion: RequestExpansion,
    graph: RequestWorkGraph,
    output_store: CompletedRequestOutputStore,
    session: SchedulerSession,
    root_outputs: Vec<RootOutputSpec>,
    active: Vec<ActiveRequest<'a>>,
    diagnostics: Vec<(usize, KernelError)>,
    failed_scopes: HashSet<(String, KernelStateScopeKey)>,
    cancellation: CancellationToken,
    registered_waker: Option<Waker>,
    process_waiter: Option<CpuProcessWaiter>,
    prepared_estimates: HashSet<usize>,
    cache_store: Arc<Mutex<EvaluationCacheStore>>,
}

impl<'a> CpuExecutionCoordinator<'a> {
    /// Creates a standalone coordinator with only execution-local resource limits.
    /// Use `new_with_process_budget` when coordinating multiple executions in one process.
    pub fn new(
        bound_plan: &'a BoundExecutionPlan,
        expansion: RequestExpansion,
        limits: CpuExecutionLimits,
    ) -> Result<Self, KernelError> {
        Self::new_with_retained_output_limits(
            bound_plan,
            expansion,
            limits,
            RetainedOutputLimits::default(),
        )
    }

    /// Creates a standalone coordinator with a separately configured retained-output limit.
    pub fn new_with_retained_output_limits(
        bound_plan: &'a BoundExecutionPlan,
        expansion: RequestExpansion,
        limits: CpuExecutionLimits,
        local_retained_output_limits: RetainedOutputLimits,
    ) -> Result<Self, KernelError> {
        let graph = RequestWorkGraph::new(bound_plan.plan(), &expansion, limits)?;
        Self::build_with_graph(
            bound_plan,
            expansion,
            graph,
            None,
            Arc::new(Mutex::new(EvaluationCacheStore::default())),
            local_retained_output_limits,
            None,
        )
    }

    /// Creates a coordinator whose request reservations are shared with the supplied process budget.
    pub fn new_with_process_budget(
        bound_plan: &'a BoundExecutionPlan,
        expansion: RequestExpansion,
        limits: CpuExecutionLimits,
        process_budget: CpuProcessResourceBudget,
    ) -> Result<Self, KernelError> {
        Self::new_with_process_budget_and_cache_store(
            bound_plan,
            expansion,
            limits,
            process_budget,
            Arc::new(Mutex::new(EvaluationCacheStore::default())),
        )
    }

    /// Creates a coordinator with process-wide resource admission and an explicitly shared cache.
    pub fn new_with_process_budget_and_cache_store(
        bound_plan: &'a BoundExecutionPlan,
        expansion: RequestExpansion,
        limits: CpuExecutionLimits,
        process_budget: CpuProcessResourceBudget,
        cache_store: Arc<Mutex<EvaluationCacheStore>>,
    ) -> Result<Self, KernelError> {
        Self::new_with_process_budget_and_cache_store_and_retained_output_limits(
            bound_plan,
            expansion,
            limits,
            process_budget,
            cache_store,
            RetainedOutputLimits::default(),
        )
    }

    /// Creates a coordinator with independently configured retained-output limits.
    pub fn new_with_process_budget_and_cache_store_and_retained_output_limits(
        bound_plan: &'a BoundExecutionPlan,
        expansion: RequestExpansion,
        limits: CpuExecutionLimits,
        process_budget: CpuProcessResourceBudget,
        cache_store: Arc<Mutex<EvaluationCacheStore>>,
        local_retained_output_limits: RetainedOutputLimits,
    ) -> Result<Self, KernelError> {
        let graph = RequestWorkGraph::new(bound_plan.plan(), &expansion, limits)?;
        process_budget.validate_graph(&graph)?;
        let process_waiter = process_budget.register_waiter()?;
        let process_retained_output_budget = Some(process_budget.retained_output_budget());
        Self::build_with_graph(
            bound_plan,
            expansion,
            graph,
            Some(process_waiter),
            cache_store,
            local_retained_output_limits,
            process_retained_output_budget,
        )
    }

    fn build_with_graph(
        bound_plan: &'a BoundExecutionPlan,
        expansion: RequestExpansion,
        graph: RequestWorkGraph,
        process_waiter: Option<CpuProcessWaiter>,
        cache_store: Arc<Mutex<EvaluationCacheStore>>,
        local_retained_output_limits: RetainedOutputLimits,
        process_retained_output_budget: Option<RetainedOutputBudget>,
    ) -> Result<Self, KernelError> {
        let root_outputs = collect_root_outputs(bound_plan, &expansion);
        let root_keys = root_outputs
            .iter()
            .map(|root| root.key.clone())
            .collect::<Vec<_>>();
        let output_store = CompletedRequestOutputStore::new_with_retained_output_budgets(
            &graph,
            &root_keys,
            local_retained_output_limits,
            process_retained_output_budget,
        )?;

        Ok(Self {
            bound_plan,
            expansion,
            graph,
            output_store,
            session: SchedulerSession::new(),
            root_outputs,
            active: Vec::new(),
            diagnostics: Vec::new(),
            failed_scopes: HashSet::new(),
            cancellation: CancellationToken::new(),
            registered_waker: None,
            process_waiter,
            prepared_estimates: HashSet::new(),
            cache_store,
        })
    }

    /// Returns a clone that the caller can use to request cancellation.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    /// Returns the current request work graph for progress inspection.
    pub fn work_graph(&self) -> &RequestWorkGraph {
        &self.graph
    }

    pub(crate) fn withdraw_process_waiter(&self) {
        if let Some(waiter) = self.process_waiter.as_ref() {
            waiter.leave_wait_queue();
        }
    }

    pub(crate) fn waiting_for_process_resources(&self) -> bool {
        self.active.is_empty()
            && self
                .process_waiter
                .as_ref()
                .is_some_and(CpuProcessWaiter::is_queued)
    }

    /// Prepares request-specific estimates for every newly ready item before admission.
    ///
    /// Estimation uses borrowed views so assembling the estimate input does not clone media
    /// payloads before the corresponding working-memory reservation is acquired.
    fn prepare_ready_estimates(&mut self) -> bool {
        let ready_indices = self
            .graph
            .items()
            .iter()
            .enumerate()
            .filter(|(index, item)| {
                item.state == RequestWorkState::Ready && !self.prepared_estimates.contains(index)
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let mut made_progress = false;

        for index in ready_indices {
            let key = self.graph.items()[index].key.clone();
            let Some(executor) = self.bound_plan.executor(&key.node_id) else {
                let error = request_error(
                    "execution_kernel_missing",
                    "The bound execution plan has no executor for a ready request.",
                    &key,
                );
                self.fail_ready_with_diagnostic(index, error);
                made_progress = true;
                continue;
            };

            if executor.resource_estimation_policy() == KernelResourceEstimationPolicy::StaticOnly {
                self.prepared_estimates.insert(index);
                made_progress = true;
                continue;
            }

            let estimate = {
                let inputs = assemble_kernel_input_view_for_request(
                    &self.expansion,
                    &key.node_id,
                    &key.request,
                    self.output_store.as_completed_outputs(),
                );
                inputs.and_then(|inputs| executor.estimate_resources(&key.request.request, &inputs))
            };

            let requirements = match estimate {
                Ok(KernelResourceEstimate::Bounded { requirements }) => requirements,
                Ok(KernelResourceEstimate::Unknown { code, message }) => {
                    self.fail_ready_with_diagnostic(index, request_error(code, &message, &key));
                    made_progress = true;
                    continue;
                }
                Ok(KernelResourceEstimate::Static { .. }) => {
                    self.fail_ready_with_diagnostic(
                        index,
                        request_error(
                            "kernel_resource_estimate_policy_mismatch",
                            "A request-specific kernel returned a static-only resource estimate.",
                            &key,
                        ),
                    );
                    made_progress = true;
                    continue;
                }
                Err(error) => {
                    self.fail_ready_with_diagnostic(index, error);
                    made_progress = true;
                    continue;
                }
            };

            if let Err(error) = self
                .graph
                .set_ready_resource_requirements(index, requirements.clone())
            {
                self.fail_ready_with_diagnostic(index, error);
                made_progress = true;
                continue;
            }
            if let Some(waiter) = self.process_waiter.as_ref() {
                if let Err(error) = waiter.validate_requirements(&requirements, &key) {
                    self.fail_ready_with_diagnostic(index, error);
                    made_progress = true;
                    continue;
                }
            }
            self.prepared_estimates.insert(index);
            made_progress = true;
        }

        made_progress
    }

    fn fail_ready_with_diagnostic(&mut self, index: usize, error: KernelError) {
        let error = self.contextualize_error(index, error);
        if let Err(transition_error) = self.graph.fail_ready(index) {
            let transition_error = self.contextualize_error(index, transition_error);
            self.diagnostics.push((index, transition_error));
            self.diagnostics.push((index, error));
            return;
        }

        self.release_terminal_consumers();
        self.diagnostics.push((index, error));
    }

    fn release_terminal_consumers(&mut self) {
        let terminal_indices = self
            .graph
            .items()
            .iter()
            .enumerate()
            .filter(|(_, item)| {
                matches!(
                    item.state,
                    RequestWorkState::Succeeded
                        | RequestWorkState::Failed
                        | RequestWorkState::Blocked
                        | RequestWorkState::Cancelled
                )
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        for downstream_index in terminal_indices {
            let downstream_key = self.graph.items()[downstream_index].key.clone();
            let upstream_indices = self
                .graph
                .dependencies()
                .iter()
                .filter(|dependency| dependency.downstream_index == downstream_index)
                .map(|dependency| dependency.upstream_index)
                .collect::<BTreeSet<_>>();
            for upstream_index in upstream_indices {
                let upstream_key = self.graph.items()[upstream_index].key.clone();
                if self.output_store.get(&upstream_key).is_err() {
                    continue;
                }
                if let Err(release_error) = self
                    .output_store
                    .mark_consumer_terminal(&upstream_key, &downstream_key)
                {
                    let release_error = self.contextualize_error(downstream_index, release_error);
                    self.diagnostics.push((downstream_index, release_error));
                }
            }
        }
    }

    fn cache_key_for_request(
        &self,
        executor: &crate::KernelExecutor,
        key: &RequestWorkKey,
        inputs: &KernelInputs,
    ) -> Option<EvaluationCacheKey> {
        if executor.cache_policy() != KernelCachePolicy::Pure
            || executor.definition().state_scope().is_some()
        {
            return None;
        }

        let provenance = self.cache_input_provenance_for_request(key)?;
        EvaluationCacheKey::try_build(EvaluationCacheIdentityInput {
            node_id: &key.node_id,
            descriptor: executor.descriptor(),
            cache_policy: executor.cache_policy(),
            execution: &executor.definition().execution,
            parameters: executor.parameters(),
            request: &key.request.request,
            temporal_window: executor.definition().temporal_window(),
            project_timebase: &self.bound_plan.plan().timebase,
            inputs,
            provenance: &provenance,
        })
        .ok()
    }

    fn cache_input_provenance_for_request(
        &self,
        key: &RequestWorkKey,
    ) -> Option<BTreeMap<String, Vec<CacheInputProvenance>>> {
        let mut dependencies = self
            .expansion
            .dependencies
            .iter()
            .filter(|dependency| {
                dependency.connection.to_node == key.node_id
                    && dependency.downstream_request == key.request
            })
            .collect::<Vec<_>>();
        dependencies.sort_by(|left, right| {
            (
                &left.connection.from_node,
                &left.connection.from_port,
                &left.connection.to_node,
                &left.connection.to_port,
            )
                .cmp(&(
                    &right.connection.from_node,
                    &right.connection.from_port,
                    &right.connection.to_node,
                    &right.connection.to_port,
                ))
        });

        let mut provenance: BTreeMap<String, Vec<CacheInputProvenance>> = BTreeMap::new();
        for dependency in dependencies {
            let upstream_key = RequestWorkKey {
                node_id: dependency.connection.from_node.clone(),
                request: dependency.upstream_request.clone(),
            };
            let outputs = self.output_store.get(&upstream_key).ok()?;
            let values = outputs.get(&dependency.connection.from_port)?;
            provenance
                .entry(dependency.connection.to_port.clone())
                .or_default()
                .extend(values.iter().map(|_| CacheInputProvenance {
                    source_node_id: dependency.connection.from_node.clone(),
                    source_port_id: dependency.connection.from_port.clone(),
                    upstream_request: dependency.upstream_request.request.clone(),
                }));
        }
        Some(provenance)
    }

    fn start_admitted(
        &mut self,
        admitted: AdmittedRequestWork,
        process_reservation: Option<CpuProcessReservation>,
    ) -> Result<ActiveRequest<'a>, KernelError> {
        let bound_plan: &'a BoundExecutionPlan = self.bound_plan;
        let executor = bound_plan
            .executor(&admitted.key.node_id)
            .map(|executor| executor.as_ref())
            .ok_or_else(|| {
                request_error(
                    "execution_kernel_missing",
                    "The bound execution plan has no executor for an admitted request.",
                    &admitted.key,
                )
            })?;

        let inputs = assemble_kernel_inputs_for_request(
            &self.expansion,
            &admitted.key.node_id,
            &admitted.key.request,
            self.output_store.as_completed_outputs(),
        )?;
        let cache_key = self.cache_key_for_request(executor, &admitted.key, &inputs);

        let upstream_indices = self
            .graph
            .dependencies()
            .iter()
            .filter(|dependency| dependency.downstream_index == admitted.index)
            .map(|dependency| dependency.upstream_index)
            .collect::<BTreeSet<_>>();
        for upstream_index in upstream_indices {
            let upstream_key = &self.graph.items()[upstream_index].key;
            self.output_store
                .mark_consumer_assembled(upstream_key, &admitted.key)?;
        }
        executor.validate_inputs(&inputs)?;

        let scope_key = resolve_kernel_state_scope_key(executor, &admitted.key.request)?;
        let persistent_scope = match (executor.definition().state_scope(), scope_key.as_ref()) {
            (Some(StateScope::PerNode | StateScope::PerStream), Some(scope_key)) => {
                Some((admitted.key.node_id.clone(), scope_key.clone()))
            }
            _ => None,
        };
        if persistent_scope
            .as_ref()
            .is_some_and(|scope| self.failed_scopes.contains(scope))
        {
            return Err(request_error(
                "stateful_scope_invalidated",
                "A previous request failed and invalidated this persistent state scope.",
                &admitted.key,
            ));
        }
        let cached_outputs = cache_key.as_ref().and_then(|key| {
            self.cache_store
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(key)
        });
        let cached_outputs = match cached_outputs {
            Some(outputs)
                if executor
                    .validate_outputs(&admitted.key.request.request, &outputs)
                    .is_ok() =>
            {
                Some(outputs)
            }
            Some(_) => {
                if let Some(key) = cache_key.as_ref() {
                    self.cache_store
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(key);
                }
                None
            }
            None => None,
        };
        let (future, ticket, persistent_scope) = if let Some(outputs) = cached_outputs {
            let future: KernelExecutionFuture<'a> = Box::pin(async move {
                Ok(KernelExecutionResult {
                    outputs,
                    next_stream_cursor: None,
                })
            });
            (future, None, None)
        } else {
            match executor.definition().state_scope() {
                None => (
                    executor.execute_with_progress(
                        admitted.key.request.request.clone(),
                        inputs,
                        None,
                        None,
                        self.cancellation.clone(),
                    ),
                    None,
                    None,
                ),
                Some(StateScope::PerNode | StateScope::PerStream) => {
                    let scope_key = scope_key.ok_or_else(|| {
                        request_error(
                            "kernel_state_scope_key_required",
                            "A persistent stateful request did not resolve a state-scope key.",
                            &admitted.key,
                        )
                    })?;
                    let ticket = match self.session.begin_stateful_request(
                        executor,
                        scope_key.clone(),
                        &admitted.key.request.request,
                        &bound_plan.plan().timebase,
                    ) {
                        Ok(ticket) => ticket,
                        Err(error) => {
                            if let Some(scope) = persistent_scope.clone() {
                                self.failed_scopes.insert(scope);
                            }
                            return Err(error);
                        }
                    };
                    let state = match self.session.execution_lease_for_request(executor, &ticket) {
                        Ok(state) => state,
                        Err(error) => {
                            if let Err(cancel_error) = self.session.cancel_stateful_request(&ticket)
                            {
                                let cancel_error =
                                    self.contextualize_error(admitted.index, cancel_error);
                                self.diagnostics.push((admitted.index, cancel_error));
                            }
                            if let Some(scope) = persistent_scope.clone() {
                                self.failed_scopes.insert(scope);
                            }
                            return Err(error);
                        }
                    };
                    let future = executor.execute_with_owned_state(
                        admitted.key.request.request.clone(),
                        inputs,
                        state,
                        scope_key.clone(),
                        self.cancellation.clone(),
                    );
                    (future, Some(ticket), persistent_scope.clone())
                }
                Some(StateScope::PerFrame | StateScope::PerRequest) => {
                    let scope_key = scope_key.ok_or_else(|| {
                        request_error(
                            "kernel_state_scope_key_required",
                            "An ephemeral stateful request did not resolve a state-scope key.",
                            &admitted.key,
                        )
                    })?;
                    let state = executor
                        .create_state(Some(scope_key.clone()))?
                        .ok_or_else(|| {
                            request_error(
                                "scheduler_state_creation_failed",
                                "A stateful executor did not create its required ephemeral state handle.",
                                &admitted.key,
                            )
                        })?;
                    (
                        executor.execute_with_owned_state(
                            admitted.key.request.request.clone(),
                            inputs,
                            state,
                            scope_key,
                            self.cancellation.clone(),
                        ),
                        None,
                        None,
                    )
                }
            }
        };

        Ok(ActiveRequest {
            index: admitted.index,
            key: admitted.key,
            future,
            ticket,
            persistent_scope,
            process_reservation,
            cache_key,
        })
    }

    fn finish_active(
        &mut self,
        active: ActiveRequest<'a>,
        result: Result<KernelExecutionResult, KernelError>,
    ) {
        let ActiveRequest {
            index,
            key,
            future,
            ticket,
            persistent_scope,
            process_reservation,
            cache_key,
        } = active;
        drop(future);

        let execution = match result {
            Ok(execution) => execution,
            Err(error) => {
                if ticket.is_some() {
                    if let Some(scope) = persistent_scope.clone() {
                        self.failed_scopes.insert(scope);
                    }
                }
                self.abort_ticket(index, ticket.as_ref());
                self.fail_running(index, error);
                return;
            }
        };

        let KernelExecutionResult {
            outputs,
            next_stream_cursor,
        } = execution;
        if let Err(error) = self.output_store.insert(&key, outputs) {
            if ticket.is_some() {
                if let Some(scope) = persistent_scope.clone() {
                    self.failed_scopes.insert(scope);
                }
            }
            self.abort_ticket(index, ticket.as_ref());
            self.fail_running(index, error);
            return;
        }

        if let Some(ticket) = ticket.as_ref() {
            if let Err(error) = self
                .session
                .commit_stateful_request(ticket, next_stream_cursor)
            {
                if let Some(scope) = persistent_scope.clone() {
                    self.failed_scopes.insert(scope);
                }
                if let Err(discard_error) = self.output_store.discard(&key) {
                    self.diagnostics.push((index, discard_error));
                }
                self.abort_ticket(index, Some(ticket));
                self.fail_running(index, error);
                return;
            }
        } else if next_stream_cursor.is_some() {
            if let Err(discard_error) = self.output_store.discard(&key) {
                self.diagnostics.push((index, discard_error));
            }
            self.fail_running(
                index,
                request_error(
                    "unexpected_stream_cursor",
                    "Only a persistent stateful request can commit stream cursor progress.",
                    &key,
                ),
            );
            return;
        }

        if let Err(error) = self.graph.complete(index) {
            if ticket.is_some() {
                if let Some(scope) = persistent_scope {
                    self.failed_scopes.insert(scope);
                }
            }
            if let Err(discard_error) = self.output_store.discard(&key) {
                self.diagnostics.push((index, discard_error));
            }
            self.fail_running(index, error);
            return;
        }

        self.release_terminal_consumers();
        drop(process_reservation);
        if let Some(cache_key) = cache_key {
            if let Ok(outputs) = self.output_store.get(&key) {
                self.cache_store
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(cache_key, outputs);
            }
        }
    }

    fn contextualize_error(&self, index: usize, error: KernelError) -> KernelError {
        match self.graph.items().get(index) {
            Some(item) => error
                .with_execution_context(item.key.node_id.clone(), item.key.request.request.kind()),
            None => error,
        }
    }

    fn abort_ticket(&mut self, index: usize, ticket: Option<&PendingStatefulRequest>) {
        if let Some(ticket) = ticket {
            if let Err(error) = self.session.abort_stateful_request(ticket) {
                let error = self.contextualize_error(index, error);
                self.diagnostics.push((index, error));
            }
        }
    }

    fn fail_running(&mut self, index: usize, error: KernelError) {
        let error = self.contextualize_error(index, error);
        if let Err(transition_error) = self.graph.fail(index) {
            let transition_error = self.contextualize_error(index, transition_error);
            self.diagnostics.push((index, transition_error));
        }
        self.release_terminal_consumers();
        self.diagnostics.push((index, error));
    }

    fn cancel_active(&mut self) {
        self.withdraw_process_waiter();
        let active = std::mem::take(&mut self.active);
        for ActiveRequest {
            index,
            future,
            ticket,
            ..
        } in active
        {
            drop(future);
            self.abort_ticket(index, ticket.as_ref());
            if let Err(error) = self.graph.cancel_running(index) {
                let error = self.contextualize_error(index, error);
                self.diagnostics.push((index, error));
            }
        }
        self.graph.cancel_unstarted();
        self.release_terminal_consumers();
    }

    fn is_terminal(&self) -> bool {
        self.active.is_empty()
            && self.graph.items().iter().all(|item| {
                matches!(
                    item.state,
                    RequestWorkState::Succeeded
                        | RequestWorkState::Failed
                        | RequestWorkState::Blocked
                        | RequestWorkState::Cancelled
                )
            })
    }

    fn finalize(&mut self) -> CpuExecutionResult {
        let mut root_outputs = Vec::new();
        for root in &self.root_outputs {
            match self
                .output_store
                .take_root_output_after_termination(&root.key)
            {
                Ok(outputs) => root_outputs.push(RequestedRootOutput {
                    output_id: root.output_id.clone(),
                    node_id: root.node_id.clone(),
                    port_id: root.port_id.clone(),
                    request: root.key.request.clone(),
                    values: outputs.get(&root.port_id).cloned().unwrap_or_default(),
                }),
                Err(error) => {
                    if let Some((index, item)) = self
                        .graph
                        .items()
                        .iter()
                        .enumerate()
                        .find(|(_, item)| item.key == root.key)
                        && item.state == RequestWorkState::Succeeded
                    {
                        self.diagnostics.push((
                            index,
                            error.with_execution_context(
                                root.node_id.clone(),
                                root.key.request.request.kind(),
                            ),
                        ));
                    }
                }
            }
        }
        self.output_store.release_all();
        self.session.clear();
        self.process_waiter.take();
        if let Some(waker) = self.registered_waker.take() {
            self.cancellation.unregister_waker(&waker);
        }

        self.diagnostics
            .sort_by(|(left_index, left), (right_index, right)| {
                left_index
                    .cmp(right_index)
                    .then_with(|| left.code.cmp(right.code))
                    .then_with(|| left.message.cmp(&right.message))
            });
        let diagnostics = std::mem::take(&mut self.diagnostics)
            .into_iter()
            .map(|(_, error)| error)
            .collect();
        let requests = self
            .graph
            .items()
            .iter()
            .map(|item| RequestExecutionStatus {
                key: item.key.clone(),
                state: item.state,
            })
            .collect();

        CpuExecutionResult {
            root_outputs,
            requests,
            diagnostics,
            cancelled: self.cancellation.is_cancelled(),
        }
    }
}

impl Drop for CpuExecutionCoordinator<'_> {
    fn drop(&mut self) {
        self.withdraw_process_waiter();
        if let Some(waker) = self.registered_waker.take() {
            self.cancellation.unregister_waker(&waker);
        }
    }
}

impl Future for CpuExecutionCoordinator<'_> {
    type Output = CpuExecutionResult;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let replace_waker = match this.registered_waker.as_ref() {
            Some(registered) => !registered.will_wake(context.waker()),
            None => true,
        };
        if replace_waker {
            if let Some(registered) = this.registered_waker.take() {
                this.cancellation.unregister_waker(&registered);
            }
            this.cancellation.register_waker(context.waker());
            this.registered_waker = Some(context.waker().clone());
        }
        loop {
            if this.cancellation.is_cancelled() {
                this.cancel_active();
                return Poll::Ready(this.finalize());
            }
            if this.prepare_ready_estimates() {
                continue;
            }

            let active_scopes = this
                .active
                .iter()
                .filter_map(|active| active.persistent_scope.clone())
                .collect::<HashSet<_>>();
            let bound_plan = this.bound_plan;
            let earliest_scope_requests =
                earliest_unfinished_scope_requests(bound_plan, &this.graph);
            // Select one locally admissible item before consulting the process budget. A global
            // resource miss must not let a later, smaller ready item bypass the graph's ready order.
            let candidate_index = this.graph.next_admissible_index_where(|item| {
                match persistent_scope_for_key(bound_plan, &item.key) {
                    Ok(Some(scope)) => {
                        !active_scopes.contains(&scope)
                            && earliest_scope_requests
                                .get(&scope)
                                .is_some_and(|earliest| earliest == &item.key)
                    }
                    Ok(None) | Err(_) => true,
                }
            });

            let mut process_reservation = None;
            let admitted = if let Some(index) = candidate_index {
                let requirements = this.graph.items()[index].resource_requirements.clone();
                if let Some(waiter) = this.process_waiter.as_ref() {
                    process_reservation = waiter.try_reserve(&requirements, context.waker());
                    if process_reservation.is_none() {
                        None
                    } else {
                        match this.graph.admit_index(index) {
                            Ok(admitted) => Some(admitted),
                            Err(error) => {
                                this.diagnostics.push((index, error));
                                this.cancel_active();
                                return Poll::Ready(this.finalize());
                            }
                        }
                    }
                } else {
                    match this.graph.admit_index(index) {
                        Ok(admitted) => Some(admitted),
                        Err(error) => {
                            this.diagnostics.push((index, error));
                            this.cancel_active();
                            return Poll::Ready(this.finalize());
                        }
                    }
                }
            } else {
                if let Some(waiter) = this.process_waiter.as_ref() {
                    waiter.leave_wait_queue();
                }
                None
            };

            if let Some(admitted) = admitted {
                let index = admitted.index;
                match this.start_admitted(admitted, process_reservation.take()) {
                    Ok(active) => this.active.push(active),
                    Err(error) => this.fail_running(index, error),
                }
                continue;
            }

            let mut made_progress = false;
            let mut index = 0;
            while index < this.active.len() {
                match this.active[index].future.as_mut().poll(context) {
                    Poll::Ready(result) => {
                        let active = this.active.remove(index);
                        this.finish_active(active, result);
                        made_progress = true;
                    }
                    Poll::Pending => index += 1,
                }
            }

            if this.is_terminal() {
                return Poll::Ready(this.finalize());
            }
            if made_progress {
                continue;
            }
            return Poll::Pending;
        }
    }
}

pub(crate) fn earliest_unfinished_scope_requests(
    bound_plan: &BoundExecutionPlan,
    graph: &RequestWorkGraph,
) -> HashMap<(String, KernelStateScopeKey), RequestWorkKey> {
    let mut earliest = HashMap::new();
    for item in graph.items() {
        if !matches!(
            item.state,
            RequestWorkState::Pending | RequestWorkState::Ready | RequestWorkState::Running
        ) {
            continue;
        }
        if let Ok(Some(scope)) = persistent_scope_for_key(bound_plan, &item.key) {
            earliest.entry(scope).or_insert_with(|| item.key.clone());
        }
    }
    earliest
}

fn persistent_scope_for_key(
    bound_plan: &BoundExecutionPlan,
    key: &RequestWorkKey,
) -> Result<Option<(String, KernelStateScopeKey)>, KernelError> {
    let executor = bound_plan
        .executor(&key.node_id)
        .map(|executor| executor.as_ref())
        .ok_or_else(|| {
            request_error(
                "execution_kernel_missing",
                "The bound execution plan has no executor for a ready request.",
                key,
            )
        })?;
    let scope_key = resolve_kernel_state_scope_key(executor, &key.request)?;
    match executor.definition().state_scope() {
        Some(StateScope::PerNode | StateScope::PerStream) => {
            Ok(scope_key.map(|scope_key| (key.node_id.clone(), scope_key)))
        }
        Some(StateScope::PerFrame | StateScope::PerRequest) | None => Ok(None),
    }
}

fn collect_root_outputs(
    bound_plan: &BoundExecutionPlan,
    expansion: &RequestExpansion,
) -> Vec<RootOutputSpec> {
    let mut roots = Vec::new();
    for output in &bound_plan.plan().outputs {
        let Some(requests) = expansion.requests_by_node.get(&output.node) else {
            continue;
        };
        for request in requests {
            if request.origin_output_id != output.id {
                continue;
            }
            let key = RequestWorkKey {
                node_id: output.node.clone(),
                request: request.clone(),
            };
            if !roots.iter().any(|root: &RootOutputSpec| root.key == key) {
                roots.push(RootOutputSpec {
                    output_id: output.id.clone(),
                    node_id: output.node.clone(),
                    port_id: output.port.clone(),
                    key,
                });
            }
        }
    }
    roots
}

fn request_error(code: &'static str, message: &str, key: &RequestWorkKey) -> KernelError {
    KernelError::new(code, message.to_owned())
        .with_execution_context(key.node_id.clone(), key.request.request.kind())
}
