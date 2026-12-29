use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::{NonZeroU16, NonZeroUsize},
};

use aevum_core::{Connection, ExecutionPlan, ResourceRequirements, TemporalWindow};
use serde::{Deserialize, Serialize};

use crate::{
    EvaluationRequest, KernelError, KernelInputView, KernelInputs, KernelOutputs, TemporalDemand,
    TimeError,
};

pub type TemporalDemandMap = BTreeMap<String, Vec<TemporalDemand>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledNodeRequest {
    /// Deterministic identity of the root request lineage within this expansion.
    pub root_request_id: u64,
    /// Stable root output identity retained for stream-scope and provenance routing.
    pub origin_output_id: String,
    pub request: EvaluationRequest,
}

pub type NodeRequestMap = BTreeMap<String, Vec<ScheduledNodeRequest>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestExpansionLimits {
    pub max_items_per_upstream_request: std::num::NonZeroUsize,
    pub max_requests_per_node: std::num::NonZeroUsize,
    pub max_total_requests: std::num::NonZeroUsize,
}

/// One exact graph-connection dependency between scheduled node requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestDependency {
    pub connection: Connection,
    pub downstream_request: ScheduledNodeRequest,
    pub upstream_request: ScheduledNodeRequest,
}

/// Complete bounded request expansion, including exact dependency edges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestExpansion {
    pub requests_by_node: NodeRequestMap,
    pub dependencies: Vec<RequestDependency>,
}

fn connection_sort_key(connection: &Connection) -> (&str, &str, &str, &str) {
    (
        &connection.from_node,
        &connection.from_port,
        &connection.to_node,
        &connection.to_port,
    )
}

/// Completed outputs for one exact scheduled node request.
#[derive(Debug, Clone)]
pub struct CompletedNodeRequestOutput {
    pub request: ScheduledNodeRequest,
    pub outputs: KernelOutputs,
}

/// Completed request outputs indexed by node ID and then by exact scheduled request.
pub type CompletedRequestOutputs = BTreeMap<String, Vec<CompletedNodeRequestOutput>>;

/// Stable identity for one node evaluation request within an execution expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestWorkKey {
    pub node_id: String,
    pub request: ScheduledNodeRequest,
}

/// Lifecycle state of one scheduled node request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestWorkState {
    Pending,
    Ready,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Blocked,
}

/// Hard CPU execution admission limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CpuExecutionLimits {
    pub max_in_flight: NonZeroUsize,
    pub max_cpu_threads: NonZeroU16,
    pub max_memory_bytes: u64,
}

/// Current resources reserved by admitted work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CpuResourceUsage {
    pub in_flight: usize,
    pub cpu_threads: u16,
    pub memory_bytes: u64,
}

/// CPU and memory reservation held for one running request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CpuResourceReservation {
    pub cpu_threads: u16,
    pub memory_bytes: u64,
}

/// Exact connection edge between two request work items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestWorkDependency {
    pub connection: Connection,
    pub upstream_index: usize,
    pub downstream_index: usize,
}

/// One request work item and its unique upstream/downstream work relationships.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestWorkItem {
    pub key: RequestWorkKey,
    pub state: RequestWorkState,
    pub remaining_dependencies: usize,
    pub dependency_indices: Vec<usize>,
    pub dependent_indices: Vec<usize>,
    pub resource_requirements: ResourceRequirements,
    reservation: Option<CpuResourceReservation>,
}

/// A deterministic request-level work graph with bounded CPU admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestWorkGraph {
    items: Vec<RequestWorkItem>,
    dependencies: Vec<RequestWorkDependency>,
    ready: BTreeSet<usize>,
    limits: CpuExecutionLimits,
    usage: CpuResourceUsage,
    peak_usage: CpuResourceUsage,
}

/// A request admitted for execution with its reserved CPU resources.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmittedRequestWork {
    pub index: usize,
    pub key: RequestWorkKey,
    pub reservation: CpuResourceReservation,
}

impl RequestWorkGraph {
    /// Builds work items in plan-node and per-node request order.
    ///
    /// Multiple connection edges from one upstream request to one downstream request remain
    /// available in `dependencies`, but contribute only one readiness dependency.
    pub fn new(
        plan: &ExecutionPlan,
        expansion: &RequestExpansion,
        limits: CpuExecutionLimits,
    ) -> Result<Self, KernelError> {
        let mut planned_node_ids = BTreeSet::new();
        for node in &plan.nodes {
            if !planned_node_ids.insert(node.id.as_str()) {
                return Err(KernelError::new(
                    "duplicate_plan_node_id",
                    "Execution plan node identifiers must be unique.",
                ));
            }
        }
        let plan_connections = plan
            .connections
            .iter()
            .map(|connection| {
                (
                    connection.from_node.as_str(),
                    connection.from_port.as_str(),
                    connection.to_node.as_str(),
                    connection.to_port.as_str(),
                )
            })
            .collect::<BTreeSet<_>>();
        if expansion
            .requests_by_node
            .keys()
            .any(|node_id| !planned_node_ids.contains(node_id.as_str()))
        {
            return Err(KernelError::new(
                "invalid_request_expansion_node",
                "The request expansion contains a node absent from the execution plan.",
            ));
        }

        let mut items = Vec::new();
        let mut lookup = BTreeMap::<String, Vec<(ScheduledNodeRequest, usize)>>::new();
        for node in &plan.nodes {
            let Some(requests) = expansion.requests_by_node.get(&node.id) else {
                continue;
            };
            for request in requests {
                let key = RequestWorkKey {
                    node_id: node.id.clone(),
                    request: request.clone(),
                };
                if lookup
                    .get(&node.id)
                    .is_some_and(|entries| entries.iter().any(|(existing, _)| existing == request))
                {
                    return Err(request_work_error(
                        "duplicate_scheduled_request",
                        "The request expansion contains a duplicate request for one node.",
                        &key,
                    ));
                }
                if node.resources.gpu_required {
                    return Err(request_work_error(
                        "cpu_execution_gpu_required",
                        "The planned node requires a GPU and cannot be admitted by the CPU scheduler.",
                        &key,
                    ));
                }
                if node.resources.cpu_threads > limits.max_cpu_threads.get()
                    || node.resources.memory_bytes > limits.max_memory_bytes
                {
                    return Err(request_work_error(
                        "cpu_resource_request_exceeds_limit",
                        format!(
                            "The request requires {} CPU threads and {} bytes, exceeding the configured limits of {} threads and {} bytes.",
                            node.resources.cpu_threads,
                            node.resources.memory_bytes,
                            limits.max_cpu_threads,
                            limits.max_memory_bytes
                        ),
                        &key,
                    ));
                }

                let index = items.len();
                items.push(RequestWorkItem {
                    key,
                    state: RequestWorkState::Pending,
                    remaining_dependencies: 0,
                    dependency_indices: Vec::new(),
                    dependent_indices: Vec::new(),
                    resource_requirements: node.resources.clone(),
                    reservation: None,
                });
                lookup
                    .entry(node.id.clone())
                    .or_default()
                    .push((request.clone(), index));
            }
        }

        let mut dependencies = Vec::with_capacity(expansion.dependencies.len());
        let mut unique_edges = BTreeSet::new();
        let mut unique_pairs = BTreeSet::new();
        for dependency in &expansion.dependencies {
            let connection_key = (
                dependency.connection.from_node.as_str(),
                dependency.connection.from_port.as_str(),
                dependency.connection.to_node.as_str(),
                dependency.connection.to_port.as_str(),
            );
            if !plan_connections.contains(&connection_key) {
                let key = RequestWorkKey {
                    node_id: dependency.connection.to_node.clone(),
                    request: dependency.downstream_request.clone(),
                };
                return Err(request_work_error(
                    "invalid_request_expansion_dependency",
                    "A request dependency references a connection absent from the execution plan.",
                    &key,
                ));
            }
            let upstream_index = lookup
                .get(&dependency.connection.from_node)
                .and_then(|entries| {
                    entries
                        .iter()
                        .find(|(request, _)| request == &dependency.upstream_request)
                        .map(|(_, index)| *index)
                });
            let downstream_index = lookup
                .get(&dependency.connection.to_node)
                .and_then(|entries| {
                    entries
                        .iter()
                        .find(|(request, _)| request == &dependency.downstream_request)
                        .map(|(_, index)| *index)
                });
            let (Some(upstream_index), Some(downstream_index)) = (upstream_index, downstream_index)
            else {
                let key = RequestWorkKey {
                    node_id: dependency.connection.to_node.clone(),
                    request: dependency.downstream_request.clone(),
                };
                return Err(request_work_error(
                    "invalid_request_expansion_dependency",
                    "A request dependency does not resolve to work items in the expansion.",
                    &key,
                ));
            };

            let edge_key = (upstream_index, downstream_index, connection_key);
            if !unique_edges.insert(edge_key) {
                let key = RequestWorkKey {
                    node_id: dependency.connection.to_node.clone(),
                    request: dependency.downstream_request.clone(),
                };
                return Err(request_work_error(
                    "duplicate_request_work_dependency",
                    "The request expansion contains a duplicate connection dependency.",
                    &key,
                ));
            }
            dependencies.push(RequestWorkDependency {
                connection: dependency.connection.clone(),
                upstream_index,
                downstream_index,
            });
            unique_pairs.insert((upstream_index, downstream_index));
        }

        for (upstream_index, downstream_index) in unique_pairs {
            items[downstream_index]
                .dependency_indices
                .push(upstream_index);
            items[upstream_index]
                .dependent_indices
                .push(downstream_index);
        }

        let mut ready = BTreeSet::new();
        for (index, item) in items.iter_mut().enumerate() {
            item.remaining_dependencies = item.dependency_indices.len();
            if item.remaining_dependencies == 0 {
                item.state = RequestWorkState::Ready;
                ready.insert(index);
            }
        }

        Ok(Self {
            items,
            dependencies,
            ready,
            limits,
            usage: CpuResourceUsage::default(),
            peak_usage: CpuResourceUsage::default(),
        })
    }

    pub fn items(&self) -> &[RequestWorkItem] {
        &self.items
    }

    pub fn dependencies(&self) -> &[RequestWorkDependency] {
        &self.dependencies
    }

    pub fn resource_usage(&self) -> CpuResourceUsage {
        self.usage
    }

    /// Returns the component-wise peak of simultaneous local reservations.
    pub fn peak_resource_usage(&self) -> CpuResourceUsage {
        self.peak_usage
    }

    pub fn ready_count(&self) -> usize {
        self.ready.len()
    }

    /// Admits the lowest-index ready item that fits all currently available CPU budgets.
    ///
    /// A larger ready item that does not currently fit does not prevent a later smaller item
    /// from being admitted. Items that can never fit are rejected when the graph is built.
    pub fn admit_next(&mut self) -> Result<Option<AdmittedRequestWork>, KernelError> {
        self.admit_next_where(|_| true)
    }

    /// Selects the lowest-index ready item that fits local budgets and passes the eligibility
    /// predicate. Selection does not mutate the graph; the item remains ready until admitted.
    pub(crate) fn next_admissible_index_where(
        &self,
        mut is_eligible: impl FnMut(&RequestWorkItem) -> bool,
    ) -> Option<usize> {
        if self.usage.in_flight >= self.limits.max_in_flight.get() {
            return None;
        }

        self.ready.iter().copied().find(|index| {
            let item = &self.items[*index];
            let requirements = &item.resource_requirements;
            self.usage
                .cpu_threads
                .checked_add(requirements.cpu_threads)
                .is_some_and(|used| used <= self.limits.max_cpu_threads.get())
                && self
                    .usage
                    .memory_bytes
                    .checked_add(requirements.memory_bytes)
                    .is_some_and(|used| used <= self.limits.max_memory_bytes)
                && is_eligible(item)
        })
    }

    /// Replaces the static baseline with a complete request-specific reservation before admission.
    pub(crate) fn set_ready_resource_requirements(
        &mut self,
        index: usize,
        requirements: ResourceRequirements,
    ) -> Result<(), KernelError> {
        let Some(item) = self.items.get(index) else {
            return Err(KernelError::new(
                "request_work_index_out_of_range",
                "The selected request-work index is outside the graph.",
            ));
        };
        let key = item.key.clone();
        if item.state != RequestWorkState::Ready || !self.ready.contains(&index) {
            return Err(request_work_error(
                "request_work_not_ready",
                "Resource estimates can only be applied to a ready request.",
                &key,
            ));
        }
        if requirements.cpu_threads < item.resource_requirements.cpu_threads
            || requirements.memory_bytes < item.resource_requirements.memory_bytes
            || requirements.gpu_memory_bytes < item.resource_requirements.gpu_memory_bytes
            || (item.resource_requirements.gpu_required && !requirements.gpu_required)
        {
            return Err(request_work_error(
                "kernel_resource_estimate_below_static_baseline",
                "A request-specific estimate cannot be lower than the node definition's static resource reservation.",
                &key,
            ));
        }
        if requirements.gpu_required {
            return Err(request_work_error(
                "cpu_execution_gpu_required",
                "The request-specific estimate requires a GPU and cannot be admitted by the CPU scheduler.",
                &key,
            ));
        }
        if requirements.cpu_threads > self.limits.max_cpu_threads.get()
            || requirements.memory_bytes > self.limits.max_memory_bytes
        {
            return Err(request_work_error(
                "cpu_resource_request_exceeds_limit",
                format!(
                    "The request requires {} CPU threads and {} bytes, exceeding the configured limits of {} threads and {} bytes.",
                    requirements.cpu_threads,
                    requirements.memory_bytes,
                    self.limits.max_cpu_threads,
                    self.limits.max_memory_bytes
                ),
                &key,
            ));
        }
        self.items[index].resource_requirements = requirements;
        Ok(())
    }

    /// Fails a ready request whose estimate is unknown or cannot fit configured limits.
    pub(crate) fn fail_ready(&mut self, index: usize) -> Result<(), KernelError> {
        let Some(item) = self.items.get(index) else {
            return Err(KernelError::new(
                "request_work_index_out_of_range",
                "The selected request-work index is outside the graph.",
            ));
        };
        let key = item.key.clone();
        if item.state != RequestWorkState::Ready || !self.ready.contains(&index) {
            return Err(request_work_error(
                "request_work_not_ready",
                "Only a ready request can fail before admission.",
                &key,
            ));
        }
        self.ready.remove(&index);
        self.items[index].state = RequestWorkState::Failed;
        self.block_descendants(index);
        Ok(())
    }

    /// Commits a previously selected ready item and reserves its execution-local resources.
    pub(crate) fn admit_index(&mut self, index: usize) -> Result<AdmittedRequestWork, KernelError> {
        let Some(item) = self.items.get(index) else {
            return Err(KernelError::new(
                "request_work_index_out_of_range",
                "The selected request-work index is outside the graph.",
            ));
        };
        let key = item.key.clone();
        if item.state != RequestWorkState::Ready || !self.ready.contains(&index) {
            return Err(request_work_error(
                "request_work_not_ready",
                "The selected request is no longer ready for admission.",
                &key,
            ));
        }

        let reservation = CpuResourceReservation {
            cpu_threads: item.resource_requirements.cpu_threads,
            memory_bytes: item.resource_requirements.memory_bytes,
        };
        if self.usage.in_flight >= self.limits.max_in_flight.get()
            || self
                .usage
                .cpu_threads
                .checked_add(reservation.cpu_threads)
                .is_none_or(|used| used > self.limits.max_cpu_threads.get())
            || self
                .usage
                .memory_bytes
                .checked_add(reservation.memory_bytes)
                .is_none_or(|used| used > self.limits.max_memory_bytes)
        {
            return Err(request_work_error(
                "request_work_local_resource_limit_changed",
                "The selected request no longer fits the execution's local resource limits.",
                &key,
            ));
        }

        self.ready.remove(&index);
        self.items[index].state = RequestWorkState::Running;
        self.items[index].reservation = Some(reservation);
        self.usage.in_flight += 1;
        self.usage.cpu_threads += reservation.cpu_threads;
        self.usage.memory_bytes += reservation.memory_bytes;
        let current_usage = self.usage;
        update_peak_usage(&mut self.peak_usage, current_usage);

        Ok(AdmittedRequestWork {
            index,
            key,
            reservation,
        })
    }

    /// Selects and admits the lowest-index ready item that fits local budgets and eligibility.
    /// Ineligible items remain ready for a later admission attempt.
    pub fn admit_next_where(
        &mut self,
        is_eligible: impl FnMut(&RequestWorkItem) -> bool,
    ) -> Result<Option<AdmittedRequestWork>, KernelError> {
        let Some(index) = self.next_admissible_index_where(is_eligible) else {
            return Ok(None);
        };
        self.admit_index(index).map(Some)
    }

    /// Commits a successful work item and makes newly unblocked dependents ready.
    pub fn complete(&mut self, index: usize) -> Result<(), KernelError> {
        self.release_running(index)?;
        self.items[index].state = RequestWorkState::Succeeded;
        let dependents = self.items[index].dependent_indices.clone();
        for dependent_index in dependents {
            let dependent = &mut self.items[dependent_index];
            if dependent.state != RequestWorkState::Pending {
                continue;
            }
            dependent.remaining_dependencies = dependent
                .remaining_dependencies
                .checked_sub(1)
                .ok_or_else(|| {
                    request_work_error(
                        "invalid_request_work_dependency_count",
                        "A dependent request has an inconsistent remaining dependency count.",
                        &dependent.key,
                    )
                })?;
            if dependent.remaining_dependencies == 0 {
                dependent.state = RequestWorkState::Ready;
                self.ready.insert(dependent_index);
            }
        }
        Ok(())
    }

    /// Marks a running item failed and blocks every pending or ready descendant.
    pub fn fail(&mut self, index: usize) -> Result<(), KernelError> {
        self.release_running(index)?;
        self.items[index].state = RequestWorkState::Failed;
        self.block_descendants(index);
        Ok(())
    }

    /// Marks a running item cancelled after its execution future has stopped.
    pub fn cancel_running(&mut self, index: usize) -> Result<(), KernelError> {
        self.release_running(index)?;
        self.items[index].state = RequestWorkState::Cancelled;
        self.block_descendants(index);
        Ok(())
    }

    fn block_descendants(&mut self, index: usize) {
        let mut pending = self.items[index].dependent_indices.clone();
        while let Some(dependent_index) = pending.pop() {
            let (should_block, dependents) = {
                let dependent = &self.items[dependent_index];
                (
                    matches!(
                        dependent.state,
                        RequestWorkState::Pending | RequestWorkState::Ready
                    ),
                    dependent.dependent_indices.clone(),
                )
            };
            if should_block {
                self.ready.remove(&dependent_index);
                self.items[dependent_index].state = RequestWorkState::Blocked;
                pending.extend(dependents);
            }
        }
    }

    /// Cancels all work that has not started; running work must be stopped and cancelled separately.
    pub fn cancel_unstarted(&mut self) {
        self.ready.clear();
        for item in &mut self.items {
            if matches!(
                item.state,
                RequestWorkState::Pending | RequestWorkState::Ready
            ) {
                item.state = RequestWorkState::Cancelled;
            }
        }
    }

    fn release_running(&mut self, index: usize) -> Result<(), KernelError> {
        let item = self.items.get(index).ok_or_else(|| {
            KernelError::new(
                "unknown_request_work_item",
                "The request work index is outside the execution graph.",
            )
        })?;
        if item.state != RequestWorkState::Running {
            return Err(request_work_error(
                "invalid_request_work_transition",
                "Only running request work can complete, fail, or be cancelled.",
                &item.key,
            ));
        }
        let key = item.key.clone();
        let reservation = item.reservation.ok_or_else(|| {
            request_work_error(
                "missing_cpu_resource_reservation",
                "A running request work item has no resource reservation.",
                &key,
            )
        })?;
        self.usage.in_flight = self.usage.in_flight.checked_sub(1).ok_or_else(|| {
            request_work_error(
                "invalid_cpu_resource_usage",
                "The in-flight resource count is inconsistent.",
                &key,
            )
        })?;
        self.usage.cpu_threads = self
            .usage
            .cpu_threads
            .checked_sub(reservation.cpu_threads)
            .ok_or_else(|| {
                request_work_error(
                    "invalid_cpu_resource_usage",
                    "The CPU-thread resource count is inconsistent.",
                    &key,
                )
            })?;
        self.usage.memory_bytes = self
            .usage
            .memory_bytes
            .checked_sub(reservation.memory_bytes)
            .ok_or_else(|| {
                request_work_error(
                    "invalid_cpu_resource_usage",
                    "The memory resource count is inconsistent.",
                    &key,
                )
            })?;
        self.items[index].reservation = None;
        Ok(())
    }
}

fn update_peak_usage(peak: &mut CpuResourceUsage, current: CpuResourceUsage) {
    peak.in_flight = peak.in_flight.max(current.in_flight);
    peak.cpu_threads = peak.cpu_threads.max(current.cpu_threads);
    peak.memory_bytes = peak.memory_bytes.max(current.memory_bytes);
}

fn request_work_error(
    code: &'static str,
    message: impl Into<String>,
    key: &RequestWorkKey,
) -> KernelError {
    KernelError::new(code, message)
        .with_execution_context(key.node_id.clone(), key.request.request.kind())
}

/// Expands graph-output requests into bounded per-node evaluation requests.
///
/// This compatibility API returns only the per-node request map. New executors should use
/// `expand_execution_request_graph` to retain exact request-to-request dependencies.
pub fn expand_execution_requests(
    plan: &ExecutionPlan,
    output_requests: &BTreeMap<String, Vec<EvaluationRequest>>,
    limits: RequestExpansionLimits,
) -> Result<NodeRequestMap, TimeError> {
    Ok(expand_execution_request_graph(plan, output_requests, limits)?.requests_by_node)
}

/// Expands graph-output requests into bounded per-node evaluation requests and exact dependency
/// edges. Root requests retain their original kinds and item limits; upstream requests are
/// derived from each consumer's temporal demand and use the configured upstream item limit.
pub fn expand_execution_request_graph(
    plan: &ExecutionPlan,
    output_requests: &BTreeMap<String, Vec<EvaluationRequest>>,
    limits: RequestExpansionLimits,
) -> Result<RequestExpansion, TimeError> {
    // Reuse temporal propagation's plan and output validation before building executable work.
    let _ = propagate_temporal_demands(plan, output_requests)?;

    let node_by_id: BTreeMap<_, _> = plan
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();
    let mut incoming = BTreeMap::<String, Vec<Connection>>::new();
    for connection in &plan.connections {
        incoming
            .entry(connection.to_node.clone())
            .or_default()
            .push(connection.clone());
    }
    for connections in incoming.values_mut() {
        connections
            .sort_by(|left, right| connection_sort_key(left).cmp(&connection_sort_key(right)));
    }
    let output_nodes: BTreeMap<_, _> = plan
        .outputs
        .iter()
        .map(|output| (output.id.as_str(), output.node.as_str()))
        .collect();

    let mut requests_by_node = NodeRequestMap::new();
    let mut dependencies = Vec::new();
    let mut total_requests = 0usize;
    let mut pending = VecDeque::new();
    let mut next_root_request_id = 0u64;
    for (output_id, requests) in output_requests {
        let node_id = output_nodes[output_id.as_str()];
        for request in requests {
            let root_request_id = next_root_request_id;
            next_root_request_id =
                next_root_request_id
                    .checked_add(1)
                    .ok_or_else(|| TimeError {
                        code: "request_lineage_id_overflow",
                        message: "Root request lineage identifiers exceeded the supported range."
                            .to_owned(),
                    })?;
            let scheduled = ScheduledNodeRequest {
                root_request_id,
                origin_output_id: output_id.clone(),
                request: request.clone(),
            };
            if insert_node_request(
                &mut requests_by_node,
                node_id,
                scheduled.clone(),
                limits.max_requests_per_node,
                limits.max_total_requests,
                &mut total_requests,
            )? {
                pending.push_back((node_id.to_owned(), scheduled));
            }
        }
    }

    while let Some((node_id, scheduled)) = pending.pop_front() {
        let node = node_by_id[node_id.as_str()];
        let demand = scheduled
            .request
            .temporal_demand(node.temporal_window, &plan.timebase)?;
        let mut parts = Vec::new();
        flatten_temporal_demand(demand, &mut parts)?;
        let Some(upstream_nodes) = incoming.get(&node_id) else {
            continue;
        };

        for connection in upstream_nodes {
            let upstream_node = &connection.from_node;
            for part in &parts {
                let upstream_request = ScheduledNodeRequest {
                    root_request_id: scheduled.root_request_id,
                    origin_output_id: scheduled.origin_output_id.clone(),
                    request: request_from_demand(
                        part.clone(),
                        limits.max_items_per_upstream_request,
                    )?,
                };
                let dependency = RequestDependency {
                    connection: connection.clone(),
                    downstream_request: scheduled.clone(),
                    upstream_request: upstream_request.clone(),
                };
                if !dependencies.contains(&dependency) {
                    dependencies.push(dependency);
                }
                if insert_node_request(
                    &mut requests_by_node,
                    upstream_node,
                    upstream_request.clone(),
                    limits.max_requests_per_node,
                    limits.max_total_requests,
                    &mut total_requests,
                )? {
                    pending.push_back((upstream_node.clone(), upstream_request));
                }
            }
        }
    }

    Ok(RequestExpansion {
        requests_by_node,
        dependencies,
    })
}

fn insert_node_request(
    requests_by_node: &mut NodeRequestMap,
    node_id: &str,
    request: ScheduledNodeRequest,
    per_node_limit: std::num::NonZeroUsize,
    total_limit: std::num::NonZeroUsize,
    total_requests: &mut usize,
) -> Result<bool, TimeError> {
    let requests = requests_by_node.entry(node_id.to_owned()).or_default();
    if requests.contains(&request) {
        return Ok(false);
    }
    if requests.len() >= per_node_limit.get() {
        return Err(TimeError {
            code: "node_request_limit_exceeded",
            message: format!(
                "Node '{node_id}' requires more than {} distinct evaluation requests.",
                per_node_limit.get()
            ),
        });
    }
    if *total_requests >= total_limit.get() {
        return Err(TimeError {
            code: "total_request_limit_exceeded",
            message: format!(
                "Request expansion exceeds the total limit of {} distinct node requests.",
                total_limit.get()
            ),
        });
    }
    requests.push(request);
    *total_requests += 1;
    Ok(true)
}

fn flatten_temporal_demand(
    demand: TemporalDemand,
    output: &mut Vec<TemporalDemand>,
) -> Result<(), TimeError> {
    match demand {
        TemporalDemand::Union { demands } => {
            if demands.is_empty() {
                return Err(TimeError {
                    code: "empty_temporal_demand_union",
                    message: "A temporal-demand union must contain at least one demand.".to_owned(),
                });
            }
            for part in demands {
                flatten_temporal_demand(part, output)?;
            }
        }
        demand => output.push(demand),
    }
    Ok(())
}

fn request_from_demand(
    demand: TemporalDemand,
    max_items: std::num::NonZeroUsize,
) -> Result<EvaluationRequest, TimeError> {
    match demand {
        TemporalDemand::Point { time } => Ok(EvaluationRequest::At { time }),
        TemporalDemand::Interval { interval } => Ok(EvaluationRequest::Interval {
            interval,
            max_items,
        }),
        TemporalDemand::Stream { start, end } => Ok(EvaluationRequest::Stream {
            start,
            end,
            max_items,
        }),
        TemporalDemand::Union { .. } => Err(TimeError {
            code: "unflattened_temporal_demand_union",
            message: "A temporal-demand union must be flattened before request conversion."
                .to_owned(),
        }),
    }
}

/// Assembles a node's typed inputs from completed upstream node outputs.
///
/// Connection order is the deterministic order stored in the execution plan. Media values are
/// cloned; buffer-backed variants retain shared Arc ownership without copying their payloads.
pub fn assemble_kernel_inputs(
    plan: &ExecutionPlan,
    node_id: &str,
    completed_outputs: &BTreeMap<String, KernelOutputs>,
) -> Result<KernelInputs, KernelError> {
    if !plan.nodes.iter().any(|node| node.id == node_id) {
        return Err(binding_node_error(
            "unknown_execution_plan_node",
            "The requested input node is not present in the execution plan.",
            node_id,
        ));
    }

    let mut inputs = KernelInputs::new();
    for connection in plan
        .connections
        .iter()
        .filter(|connection| connection.to_node == node_id)
    {
        let Some(upstream_outputs) = completed_outputs.get(&connection.from_node) else {
            return Err(binding_node_error(
                "upstream_node_not_completed",
                format!(
                    "Upstream node '{}' has not completed before input assembly for node '{}'.",
                    connection.from_node, node_id
                ),
                node_id,
            ));
        };
        if let Some(values) = upstream_outputs.get(&connection.from_port) {
            inputs
                .entry(connection.to_port.clone())
                .or_default()
                .extend(values.iter().cloned());
        }
    }
    Ok(inputs)
}

/// Assembles inputs for one exact downstream request from its recorded dependencies.
///
/// Unlike `assemble_kernel_inputs`, this function never aggregates outputs by node alone:
/// every upstream output is selected by both node ID and the exact scheduled request identity.
pub fn assemble_kernel_inputs_for_request(
    expansion: &RequestExpansion,
    node_id: &str,
    downstream_request: &ScheduledNodeRequest,
    completed_outputs: &CompletedRequestOutputs,
) -> Result<KernelInputs, KernelError> {
    let request_kind = downstream_request.request.kind();
    let node_requests = expansion.requests_by_node.get(node_id).ok_or_else(|| {
        KernelError::new(
            "unknown_scheduled_request",
            "The requested node is not present in the request expansion.",
        )
        .with_execution_context(node_id, request_kind)
    })?;
    if !node_requests.contains(downstream_request) {
        return Err(KernelError::new(
            "unknown_scheduled_request",
            "The requested scheduled request is not present on the target node.",
        )
        .with_execution_context(node_id, request_kind));
    }

    let mut dependencies = expansion
        .dependencies
        .iter()
        .filter(|dependency| {
            dependency.connection.to_node == node_id
                && dependency.downstream_request == *downstream_request
        })
        .collect::<Vec<_>>();
    dependencies.sort_by(|left, right| {
        connection_sort_key(&left.connection).cmp(&connection_sort_key(&right.connection))
    });

    let mut inputs = KernelInputs::new();
    for dependency in dependencies {
        let upstream_is_scheduled = expansion
            .requests_by_node
            .get(&dependency.connection.from_node)
            .is_some_and(|requests| requests.contains(&dependency.upstream_request));
        if !upstream_is_scheduled {
            return Err(KernelError::new(
                "invalid_request_expansion_dependency",
                "A request dependency references an upstream request absent from the expansion.",
            )
            .with_execution_context(node_id, request_kind)
            .at_port(dependency.connection.to_port.clone()));
        }

        let Some(outputs_for_node) = completed_outputs.get(&dependency.connection.from_node) else {
            return Err(KernelError::new(
                "upstream_request_not_completed",
                format!(
                    "Upstream request lineage {} from output '{}' on node '{}' has not completed before input assembly for node '{}'.",
                    dependency.upstream_request.root_request_id,
                    dependency.upstream_request.origin_output_id,
                    dependency.connection.from_node,
                    node_id
                ),
            )
            .with_execution_context(node_id, request_kind)
            .at_port(dependency.connection.to_port.clone()));
        };
        let mut matching_outputs = outputs_for_node
            .iter()
            .filter(|completed| completed.request == dependency.upstream_request);
        let Some(completed) = matching_outputs.next() else {
            return Err(KernelError::new(
                "upstream_request_not_completed",
                format!(
                    "Upstream request lineage {} from output '{}' on node '{}' has not completed before input assembly for node '{}'.",
                    dependency.upstream_request.root_request_id,
                    dependency.upstream_request.origin_output_id,
                    dependency.connection.from_node,
                    node_id
                ),
            )
            .with_execution_context(node_id, request_kind)
            .at_port(dependency.connection.to_port.clone()));
        };
        if matching_outputs.next().is_some() {
            return Err(KernelError::new(
                "duplicate_completed_request_output",
                format!(
                    "More than one completed output record exists for request lineage {} from output '{}' on node '{}'.",
                    dependency.upstream_request.root_request_id,
                    dependency.upstream_request.origin_output_id,
                    dependency.connection.from_node
                ),
            )
            .with_execution_context(node_id, request_kind)
            .at_port(dependency.connection.to_port.clone()));
        }

        if let Some(values) = completed.outputs.get(&dependency.connection.from_port) {
            inputs
                .entry(dependency.connection.to_port.clone())
                .or_default()
                .extend(values.iter().cloned());
        }
    }
    Ok(inputs)
}

/// Assembles a borrowed view of one exact request's inputs without cloning media payloads.
///
/// The view uses the same dependency ordering and exact upstream request matching as
/// `assemble_kernel_inputs_for_request`. It is intended for synchronous pre-admission estimation.
pub fn assemble_kernel_input_view_for_request<'a>(
    expansion: &RequestExpansion,
    node_id: &str,
    downstream_request: &ScheduledNodeRequest,
    completed_outputs: &'a CompletedRequestOutputs,
) -> Result<KernelInputView<'a>, KernelError> {
    let request_kind = downstream_request.request.kind();
    let node_requests = expansion.requests_by_node.get(node_id).ok_or_else(|| {
        KernelError::new(
            "unknown_scheduled_request",
            "The requested node is not present in the request expansion.",
        )
        .with_execution_context(node_id, request_kind)
    })?;
    if !node_requests.contains(downstream_request) {
        return Err(KernelError::new(
            "unknown_scheduled_request",
            "The requested scheduled request is not present on the target node.",
        )
        .with_execution_context(node_id, request_kind));
    }

    let mut dependencies = expansion
        .dependencies
        .iter()
        .filter(|dependency| {
            dependency.connection.to_node == node_id
                && dependency.downstream_request == *downstream_request
        })
        .collect::<Vec<_>>();
    dependencies.sort_by(|left, right| {
        connection_sort_key(&left.connection).cmp(&connection_sort_key(&right.connection))
    });

    let mut inputs = KernelInputView::new();
    for dependency in dependencies {
        let upstream_is_scheduled = expansion
            .requests_by_node
            .get(&dependency.connection.from_node)
            .is_some_and(|requests| requests.contains(&dependency.upstream_request));
        if !upstream_is_scheduled {
            return Err(KernelError::new(
                "invalid_request_expansion_dependency",
                "A request dependency references an upstream request absent from the expansion.",
            )
            .with_execution_context(node_id, request_kind)
            .at_port(dependency.connection.to_port.clone()));
        }

        let Some(outputs_for_node) = completed_outputs.get(&dependency.connection.from_node) else {
            return Err(KernelError::new(
                "upstream_request_not_completed",
                format!(
                    "Upstream request lineage {} from output '{}' on node '{}' has not completed before input estimation for node '{}'.",
                    dependency.upstream_request.root_request_id,
                    dependency.upstream_request.origin_output_id,
                    dependency.connection.from_node,
                    node_id
                ),
            )
            .with_execution_context(node_id, request_kind)
            .at_port(dependency.connection.to_port.clone()));
        };
        let mut matching_outputs = outputs_for_node
            .iter()
            .filter(|completed| completed.request == dependency.upstream_request);
        let Some(completed) = matching_outputs.next() else {
            return Err(KernelError::new(
                "upstream_request_not_completed",
                format!(
                    "Upstream request lineage {} from output '{}' on node '{}' has not completed before input estimation for node '{}'.",
                    dependency.upstream_request.root_request_id,
                    dependency.upstream_request.origin_output_id,
                    dependency.connection.from_node,
                    node_id
                ),
            )
            .with_execution_context(node_id, request_kind)
            .at_port(dependency.connection.to_port.clone()));
        };
        if matching_outputs.next().is_some() {
            return Err(KernelError::new(
                "duplicate_completed_request_output",
                format!(
                    "More than one completed output record exists for request lineage {} from output '{}' on node '{}'.",
                    dependency.upstream_request.root_request_id,
                    dependency.upstream_request.origin_output_id,
                    dependency.connection.from_node
                ),
            )
            .with_execution_context(node_id, request_kind)
            .at_port(dependency.connection.to_port.clone()));
        }

        if let Some(values) = completed.outputs.get(&dependency.connection.from_port) {
            inputs
                .entry(dependency.connection.to_port.clone())
                .or_default()
                .extend(values.iter());
        }
    }
    Ok(inputs)
}

fn binding_node_error(
    code: &'static str,
    message: impl Into<String>,
    node_id: &str,
) -> KernelError {
    let mut error = KernelError::new(code, message);
    error.node_id = Some(node_id.to_owned());
    error
}

/// Propagates output-rooted temporal demands through a validated topological execution plan.
///
/// Each node's temporal window is applied exactly once before demand is forwarded to its
/// upstream dependencies. When a node has multiple input connections, the demand is forwarded
/// to every input because the current node contract does not declare per-output input
/// dependencies. Identical demands and overlapping/adjacent finite intervals are coalesced;
/// disjoint intervals and distinct request kinds remain separate.
pub fn propagate_temporal_demands(
    plan: &ExecutionPlan,
    output_requests: &BTreeMap<String, Vec<EvaluationRequest>>,
) -> Result<TemporalDemandMap, TimeError> {
    if !plan.timebase.is_positive() {
        return Err(plan_error(
            "invalid_execution_plan_timebase",
            "Execution plan timebase must be positive.",
        ));
    }

    let mut node_indices = BTreeMap::new();
    for (index, node) in plan.nodes.iter().enumerate() {
        if node.execution_index != index || node_indices.insert(node.id.clone(), index).is_some() {
            return Err(plan_error(
                "invalid_execution_plan_order",
                "Execution plan node identifiers must be unique and execution indices must match node order.",
            ));
        }
    }

    let mut incoming = BTreeMap::<String, Vec<String>>::new();
    for connection in &plan.connections {
        let Some(&source_index) = node_indices.get(&connection.from_node) else {
            return Err(plan_error(
                "invalid_execution_plan_connection",
                "Execution plan connection references an unknown source node.",
            ));
        };
        let Some(&target_index) = node_indices.get(&connection.to_node) else {
            return Err(plan_error(
                "invalid_execution_plan_connection",
                "Execution plan connection references an unknown target node.",
            ));
        };
        if source_index >= target_index {
            return Err(plan_error(
                "invalid_execution_plan_order",
                "Execution plan connections must point from an earlier node to a later node.",
            ));
        }
        incoming
            .entry(connection.to_node.clone())
            .or_default()
            .push(connection.from_node.clone());
    }

    let mut output_nodes = BTreeMap::new();
    for output in &plan.outputs {
        if !node_indices.contains_key(&output.node)
            || output_nodes
                .insert(output.id.clone(), output.node.clone())
                .is_some()
        {
            return Err(plan_error(
                "invalid_execution_plan_output",
                "Execution plan outputs must have unique identifiers and reference existing nodes.",
            ));
        }
    }

    let mut demands = TemporalDemandMap::new();
    for (output_id, requests) in output_requests {
        let Some(node_id) = output_nodes.get(output_id) else {
            return Err(plan_error(
                "unknown_graph_output",
                format!(
                    "No graph output with identifier '{output_id}' exists in the execution plan."
                ),
            ));
        };
        for request in requests {
            let demand = request.temporal_demand(TemporalWindow::default(), &plan.timebase)?;
            insert_demand(demands.entry(node_id.clone()).or_default(), demand)?;
        }
    }

    // The plan is topologically ordered, so reverse traversal sees all downstream demand
    // before processing a node and forwarding its aggregate to its dependencies.
    for node in plan.nodes.iter().rev() {
        let Some(node_demands) = demands.get(&node.id).cloned() else {
            continue;
        };
        let Some(upstream_nodes) = incoming.get(&node.id) else {
            continue;
        };

        for demand in node_demands {
            let upstream_demand = demand.expand_by(node.temporal_window, &plan.timebase)?;
            for upstream_node in upstream_nodes {
                insert_demand(
                    demands.entry(upstream_node.clone()).or_default(),
                    upstream_demand.clone(),
                )?;
            }
        }
    }

    Ok(demands)
}

fn insert_demand(
    demands: &mut Vec<TemporalDemand>,
    demand: TemporalDemand,
) -> Result<(), TimeError> {
    let demand = match demand {
        TemporalDemand::Union { demands: parts } => {
            if parts.is_empty() {
                return Err(TimeError {
                    code: "empty_temporal_demand_union",
                    message: "A temporal-demand union must contain at least one demand.".to_owned(),
                });
            }
            for part in parts {
                insert_demand(demands, part)?;
            }
            return Ok(());
        }
        demand => demand,
    };

    let mut merged = demand;
    let mut index = 0;
    while index < demands.len() {
        if let Some(combined) = merged.merge_if_compatible(&demands[index])? {
            merged = combined;
            demands.remove(index);
            index = 0;
        } else {
            index += 1;
        }
    }
    demands.push(merged);
    Ok(())
}

fn plan_error(code: &'static str, message: impl Into<String>) -> TimeError {
    TimeError {
        code,
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::cmp::Ordering;

    use aevum_core::{
        Connection, ExecutionSemantics, Output, PlannedNode, Rational, ResourceRequirements,
    };

    use crate::{MediaTime, MediaValue};

    fn node(id: &str, execution_index: usize, temporal_window: TemporalWindow) -> PlannedNode {
        PlannedNode {
            id: id.to_owned(),
            kind: "test.node".to_owned(),
            definition_version: 1,
            execution_index,
            execution: ExecutionSemantics::Stateless,
            temporal_window,
            capabilities: Vec::new(),
            resources: ResourceRequirements {
                cpu_threads: 0,
                memory_bytes: 0,
                gpu_memory_bytes: 0,
                gpu_required: false,
            },
        }
    }

    fn plan(
        nodes: Vec<PlannedNode>,
        connections: Vec<Connection>,
        outputs: Vec<Output>,
    ) -> ExecutionPlan {
        ExecutionPlan {
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
            nodes,
            connections,
            outputs,
            required_capabilities: Vec::new(),
            estimated_cpu_threads: 0,
            estimated_memory_bytes: 0,
            estimated_gpu_memory_bytes: 0,
        }
    }

    fn time(ticks: i64) -> MediaTime {
        MediaTime {
            ticks,
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
        }
    }

    fn assert_exact_time(actual: &MediaTime, expected_ticks: i64) {
        assert_eq!(
            actual.cmp_exact(&time(expected_ticks)).unwrap(),
            Ordering::Equal
        );
    }

    fn request_is_at(request: &EvaluationRequest, ticks: i64) -> bool {
        matches!(
            request,
            EvaluationRequest::At { time: value }
                if value.cmp_exact(&time(ticks)).unwrap() == Ordering::Equal
        )
    }

    fn request_is_interval(request: &EvaluationRequest, start_ticks: i64, end_ticks: i64) -> bool {
        matches!(
            request,
            EvaluationRequest::Interval { interval, .. }
                if interval.start.cmp_exact(&time(start_ticks)).unwrap() == Ordering::Equal
                    && interval.end.cmp_exact(&time(end_ticks)).unwrap() == Ordering::Equal
        )
    }

    fn node_with_resources(
        id: &str,
        execution_index: usize,
        temporal_window: TemporalWindow,
        cpu_threads: u16,
        memory_bytes: u64,
    ) -> PlannedNode {
        let mut planned = node(id, execution_index, temporal_window);
        planned.resources.cpu_threads = cpu_threads;
        planned.resources.memory_bytes = memory_bytes;
        planned
    }

    fn work_limits(
        max_in_flight: usize,
        max_cpu_threads: u16,
        max_memory_bytes: u64,
    ) -> CpuExecutionLimits {
        CpuExecutionLimits {
            max_in_flight: std::num::NonZeroUsize::new(max_in_flight).unwrap(),
            max_cpu_threads: std::num::NonZeroU16::new(max_cpu_threads).unwrap(),
            max_memory_bytes,
        }
    }

    #[test]
    fn ready_request_uses_its_bounded_dynamic_reservation_when_admitted() {
        let execution_plan = plan(
            vec![node_with_resources(
                "source",
                0,
                TemporalWindow::default(),
                1,
                8,
            )],
            Vec::new(),
            vec![output("result", "source")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expanded =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(4))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expanded, work_limits(1, 2, 64)).unwrap();

        graph
            .set_ready_resource_requirements(
                0,
                ResourceRequirements {
                    cpu_threads: 1,
                    memory_bytes: 32,
                    gpu_memory_bytes: 0,
                    gpu_required: false,
                },
            )
            .unwrap();

        let admitted = graph.admit_index(0).unwrap();
        assert_eq!(admitted.reservation.memory_bytes, 32);
    }

    #[test]
    fn concurrent_ready_requests_share_dynamic_local_reservations() {
        let execution_plan = plan(
            vec![
                node_with_resources("first", 0, TemporalWindow::default(), 1, 8),
                node_with_resources("second", 1, TemporalWindow::default(), 1, 8),
            ],
            Vec::new(),
            vec![
                output("first_output", "first"),
                output("second_output", "second"),
            ],
        );
        let requests = BTreeMap::from([
            (
                "first_output".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "second_output".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
        ]);
        let expanded =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(4))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expanded, work_limits(2, 2, 64)).unwrap();
        for index in 0..2 {
            graph
                .set_ready_resource_requirements(
                    index,
                    ResourceRequirements {
                        cpu_threads: 1,
                        memory_bytes: 40,
                        gpu_memory_bytes: 0,
                        gpu_required: false,
                    },
                )
                .unwrap();
        }

        let first = graph.admit_index(0).unwrap();
        assert_eq!(first.reservation.memory_bytes, 40);
        assert_eq!(graph.next_admissible_index_where(|_| true), None);

        graph.complete(0).unwrap();
        assert_eq!(graph.next_admissible_index_where(|_| true), Some(1));
        let second = graph.admit_index(1).unwrap();
        assert_eq!(second.reservation.memory_bytes, 40);
        graph.cancel_running(second.index).unwrap();
        assert_eq!(graph.resource_usage(), CpuResourceUsage::default());
    }

    #[test]
    fn ready_request_rejects_estimates_below_static_floor_or_above_local_budget() {
        let execution_plan = plan(
            vec![node_with_resources(
                "source",
                0,
                TemporalWindow::default(),
                1,
                8,
            )],
            Vec::new(),
            vec![output("result", "source")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expanded =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(4))
                .unwrap();

        let mut below_floor =
            RequestWorkGraph::new(&execution_plan, &expanded, work_limits(1, 2, 64)).unwrap();
        let error = below_floor
            .set_ready_resource_requirements(
                0,
                ResourceRequirements {
                    cpu_threads: 1,
                    memory_bytes: 7,
                    gpu_memory_bytes: 0,
                    gpu_required: false,
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "kernel_resource_estimate_below_static_baseline");
        below_floor.fail_ready(0).unwrap();
        assert_eq!(below_floor.items()[0].state, RequestWorkState::Failed);

        let mut above_limit =
            RequestWorkGraph::new(&execution_plan, &expanded, work_limits(1, 2, 64)).unwrap();
        let error = above_limit
            .set_ready_resource_requirements(
                0,
                ResourceRequirements {
                    cpu_threads: 1,
                    memory_bytes: 65,
                    gpu_memory_bytes: 0,
                    gpu_required: false,
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "cpu_resource_request_exceeds_limit");
        above_limit.fail_ready(0).unwrap();
        assert_eq!(above_limit.items()[0].state, RequestWorkState::Failed);
    }

    fn edge(from: &str, to: &str) -> Connection {
        Connection {
            from_node: from.to_owned(),
            from_port: "out".to_owned(),
            to_node: to.to_owned(),
            to_port: "in".to_owned(),
        }
    }

    fn output(id: &str, node: &str) -> Output {
        Output {
            id: id.to_owned(),
            node: node.to_owned(),
            port: "out".to_owned(),
        }
    }

    fn expansion_limits(max_requests: usize) -> RequestExpansionLimits {
        RequestExpansionLimits {
            max_items_per_upstream_request: std::num::NonZeroUsize::new(64).unwrap(),
            max_requests_per_node: std::num::NonZeroUsize::new(max_requests).unwrap(),
            max_total_requests: std::num::NonZeroUsize::new(64).unwrap(),
        }
    }

    #[test]
    fn expands_root_requests_and_applies_each_upstream_temporal_window_once() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node(
                    "effect",
                    1,
                    TemporalWindow {
                        lookback_ticks: 2,
                        lookahead_ticks: 0,
                    },
                ),
                node("sink", 2, TemporalWindow::default()),
            ],
            vec![edge("source", "effect"), edge("effect", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);

        let expanded =
            expand_execution_requests(&execution_plan, &requests, expansion_limits(8)).unwrap();

        assert_eq!(
            expanded["sink"]
                .iter()
                .map(|scheduled| scheduled.request.clone())
                .collect::<Vec<_>>(),
            vec![EvaluationRequest::At { time: time(10) }]
        );
        assert_eq!(
            expanded["effect"]
                .iter()
                .map(|scheduled| scheduled.request.clone())
                .collect::<Vec<_>>(),
            vec![EvaluationRequest::At { time: time(10) }]
        );
        assert_eq!(expanded["source"].len(), 2);
        assert!(
            expanded["source"]
                .iter()
                .all(|request| request.origin_output_id == "result")
        );
        assert!(expanded["source"].iter().any(|request| matches!(
            &request.request,
            EvaluationRequest::At { time: value }
                if value.cmp_exact(&time(10)).unwrap() == Ordering::Equal
        )));
        assert!(expanded["source"].iter().any(|request| matches!(
            &request.request,
            EvaluationRequest::Interval { interval, max_items }
                if interval.start.cmp_exact(&time(8)).unwrap() == Ordering::Equal
                    && interval.end.cmp_exact(&time(10)).unwrap() == Ordering::Equal
                    && max_items.get() == 64
        )));
        assert_eq!(
            expand_execution_requests(&execution_plan, &requests, expansion_limits(1))
                .unwrap_err()
                .code,
            "node_request_limit_exceeded"
        );
    }

    #[test]
    fn keeps_requests_from_distinct_outputs_separate_on_shared_upstream_nodes() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink-a", 1, TemporalWindow::default()),
                node("sink-b", 2, TemporalWindow::default()),
            ],
            vec![edge("source", "sink-a"), edge("source", "sink-b")],
            vec![output("output-a", "sink-a"), output("output-b", "sink-b")],
        );
        let stream = EvaluationRequest::Stream {
            start: None,
            end: None,
            max_items: std::num::NonZeroUsize::new(5).unwrap(),
        };
        let requests = BTreeMap::from([
            ("output-a".to_owned(), vec![stream.clone()]),
            ("output-b".to_owned(), vec![stream]),
        ]);

        let expanded =
            expand_execution_requests(&execution_plan, &requests, expansion_limits(8)).unwrap();
        assert_eq!(expanded["source"].len(), 2);
        assert_eq!(
            expanded["source"]
                .iter()
                .map(|request| request.origin_output_id.as_str())
                .collect::<Vec<_>>(),
            vec!["output-a", "output-b"]
        );
        assert_eq!(
            expanded["source"]
                .iter()
                .map(|request| request.root_request_id)
                .collect::<Vec<_>>(),
            vec![0, 1]
        );
    }

    #[test]
    fn preserves_separate_request_lineages_for_one_output() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![
                EvaluationRequest::Stream {
                    start: None,
                    end: Some(time(10)),
                    max_items: std::num::NonZeroUsize::new(4).unwrap(),
                },
                EvaluationRequest::Stream {
                    start: Some(time(10)),
                    end: Some(time(20)),
                    max_items: std::num::NonZeroUsize::new(4).unwrap(),
                },
            ],
        )]);

        let expanded =
            expand_execution_requests(&execution_plan, &requests, expansion_limits(8)).unwrap();
        assert_eq!(expanded["source"].len(), 2);
        assert_eq!(
            expanded["source"]
                .iter()
                .map(|request| request.root_request_id)
                .collect::<Vec<_>>(),
            vec![0, 1]
        );
    }

    #[test]
    fn preserves_root_stream_item_limits_and_bounds_upstream_request_counts() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::Stream {
                start: None,
                end: Some(time(30)),
                max_items: std::num::NonZeroUsize::new(7).unwrap(),
            }],
        )]);

        let expanded =
            expand_execution_requests(&execution_plan, &requests, expansion_limits(8)).unwrap();
        assert!(matches!(
            &expanded["sink"][0].request,
            EvaluationRequest::Stream { max_items, .. } if max_items.get() == 7
        ));
        assert!(matches!(
            &expanded["source"][0].request,
            EvaluationRequest::Stream { max_items, .. } if max_items.get() == 64
        ));

        let mut total_limited = expansion_limits(8);
        total_limited.max_total_requests = std::num::NonZeroUsize::new(1).unwrap();
        assert_eq!(
            expand_execution_requests(&execution_plan, &requests, total_limited)
                .unwrap_err()
                .code,
            "total_request_limit_exceeded"
        );
    }

    #[test]
    fn assembles_multiple_connections_in_plan_order_without_copying_payloads() {
        let execution_plan = plan(
            vec![
                node("source-a", 0, TemporalWindow::default()),
                node("source-b", 1, TemporalWindow::default()),
                node("sink", 2, TemporalWindow::default()),
            ],
            vec![edge("source-a", "sink"), edge("source-b", "sink")],
            vec![output("result", "sink")],
        );
        let completed = BTreeMap::from([
            (
                "source-a".to_owned(),
                BTreeMap::from([(
                    "out".to_owned(),
                    vec![crate::MediaValue::Text("first".to_owned())],
                )]),
            ),
            (
                "source-b".to_owned(),
                BTreeMap::from([(
                    "out".to_owned(),
                    vec![crate::MediaValue::Text("second".to_owned())],
                )]),
            ),
        ]);

        let inputs = assemble_kernel_inputs(&execution_plan, "sink", &completed).unwrap();
        assert!(matches!(
            inputs["in"].as_slice(),
            [crate::MediaValue::Text(first), crate::MediaValue::Text(second)]
                if first == "first" && second == "second"
        ));
    }

    #[test]
    fn rejects_input_assembly_before_upstream_completion() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );

        let error = assemble_kernel_inputs(&execution_plan, "sink", &BTreeMap::new()).unwrap_err();
        assert_eq!(error.code, "upstream_node_not_completed");
        assert_eq!(error.node_id.as_deref(), Some("sink"));
    }

    #[test]
    fn propagates_exact_temporal_windows_through_the_entire_graph() {
        let plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node(
                    "effect",
                    1,
                    TemporalWindow {
                        lookback_ticks: 4,
                        lookahead_ticks: 1,
                    },
                ),
                node(
                    "sink",
                    2,
                    TemporalWindow {
                        lookback_ticks: 3,
                        lookahead_ticks: 2,
                    },
                ),
            ],
            vec![edge("source", "effect"), edge("effect", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);

        let demands = propagate_temporal_demands(&plan, &requests).unwrap();

        assert!(matches!(
            &demands["sink"][0],
            TemporalDemand::Point { time: value }
                if value.cmp_exact(&time(10)).unwrap() == Ordering::Equal
        ));
        let TemporalDemand::Interval {
            interval: effect_interval,
        } = &demands["effect"][0]
        else {
            panic!("effect should receive a finite interval");
        };
        assert_exact_time(&effect_interval.start, 7);
        assert_exact_time(&effect_interval.end, 12);

        let TemporalDemand::Interval {
            interval: source_interval,
        } = &demands["source"][0]
        else {
            panic!("source should receive a finite interval");
        };
        assert_exact_time(&source_interval.start, 3);
        assert_exact_time(&source_interval.end, 13);
    }

    #[test]
    fn propagates_lookback_only_point_instant_through_further_windows() {
        let plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node(
                    "effect",
                    1,
                    TemporalWindow {
                        lookback_ticks: 0,
                        lookahead_ticks: 2,
                    },
                ),
                node(
                    "sink",
                    2,
                    TemporalWindow {
                        lookback_ticks: 2,
                        lookahead_ticks: 0,
                    },
                ),
            ],
            vec![edge("source", "effect"), edge("effect", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);

        let demands = propagate_temporal_demands(&plan, &requests).unwrap();
        assert_eq!(demands["effect"].len(), 2);
        assert!(demands["effect"].iter().any(|demand| matches!(
            demand,
            TemporalDemand::Point { time: value }
                if value.cmp_exact(&time(10)).unwrap() == Ordering::Equal
        )));
        let effect_interval = demands["effect"]
            .iter()
            .find_map(|demand| match demand {
                TemporalDemand::Interval { interval } => Some(interval),
                _ => None,
            })
            .expect("effect should receive the lookback interval");
        assert_exact_time(&effect_interval.start, 8);
        assert_exact_time(&effect_interval.end, 10);

        assert_eq!(demands["source"].len(), 1);
        let TemporalDemand::Interval { interval } = &demands["source"][0] else {
            panic!("source should receive one merged finite interval");
        };
        assert_exact_time(&interval.start, 8);
        assert_exact_time(&interval.end, 12);
    }

    #[test]
    fn merges_overlapping_consumer_intervals_without_losing_disjoint_demands() {
        let plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node(
                    "consumer-a",
                    1,
                    TemporalWindow {
                        lookback_ticks: 2,
                        lookahead_ticks: 0,
                    },
                ),
                node(
                    "consumer-b",
                    2,
                    TemporalWindow {
                        lookback_ticks: 5,
                        lookahead_ticks: 0,
                    },
                ),
            ],
            vec![edge("source", "consumer-a"), edge("source", "consumer-b")],
            vec![output("a", "consumer-a"), output("b", "consumer-b")],
        );
        let requests = BTreeMap::from([
            (
                "a".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "b".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
        ]);

        let demands = propagate_temporal_demands(&plan, &requests).unwrap();
        assert_eq!(demands["source"].len(), 2);
        let interval = demands["source"]
            .iter()
            .find_map(|demand| match demand {
                TemporalDemand::Interval { interval } => Some(interval),
                _ => None,
            })
            .expect("source should receive one merged finite interval");
        assert_exact_time(&interval.start, 5);
        assert_exact_time(&interval.end, 10);
        assert!(demands["source"].iter().any(|demand| matches!(
            demand,
            TemporalDemand::Point { time: value }
                if value.cmp_exact(&time(10)).unwrap() == Ordering::Equal
        )));

        let disjoint_requests = BTreeMap::from([
            (
                "a".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "b".to_owned(),
                vec![EvaluationRequest::At { time: time(30) }],
            ),
        ]);
        let disjoint = propagate_temporal_demands(&plan, &disjoint_requests).unwrap();
        assert_eq!(
            disjoint["source"]
                .iter()
                .filter(|demand| matches!(demand, TemporalDemand::Interval { .. }))
                .count(),
            2
        );
        assert_eq!(
            disjoint["source"]
                .iter()
                .filter(|demand| matches!(demand, TemporalDemand::Point { .. }))
                .count(),
            2
        );
    }

    #[test]
    fn merges_adjacent_half_open_intervals_without_double_counting_the_boundary() {
        let plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node(
                    "consumer-a",
                    1,
                    TemporalWindow {
                        lookback_ticks: 2,
                        lookahead_ticks: 0,
                    },
                ),
                node(
                    "consumer-b",
                    2,
                    TemporalWindow {
                        lookback_ticks: 0,
                        lookahead_ticks: 2,
                    },
                ),
            ],
            vec![edge("source", "consumer-a"), edge("source", "consumer-b")],
            vec![output("a", "consumer-a"), output("b", "consumer-b")],
        );
        let requests = BTreeMap::from([
            (
                "a".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "b".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
        ]);

        let demands = propagate_temporal_demands(&plan, &requests).unwrap();
        assert_eq!(demands["source"].len(), 2);
        let interval = demands["source"]
            .iter()
            .find_map(|demand| match demand {
                TemporalDemand::Interval { interval } => Some(interval),
                _ => None,
            })
            .expect("source should receive one merged finite interval");
        assert_exact_time(&interval.start, 8);
        assert_exact_time(&interval.end, 12);
        assert!(demands["source"].iter().any(|demand| matches!(
            demand,
            TemporalDemand::Point { time: value }
                if value.cmp_exact(&time(10)).unwrap() == Ordering::Equal
        )));
    }

    #[test]
    fn preserves_open_stream_bounds_during_window_expansion() {
        let plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node(
                    "stream",
                    1,
                    TemporalWindow {
                        lookback_ticks: 3,
                        lookahead_ticks: 2,
                    },
                ),
            ],
            vec![edge("source", "stream")],
            vec![output("result", "stream")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::Stream {
                start: None,
                end: Some(time(30)),
                max_items: std::num::NonZeroUsize::new(8).unwrap(),
            }],
        )]);

        let demands = propagate_temporal_demands(&plan, &requests).unwrap();
        assert!(matches!(
            &demands["source"][0],
            TemporalDemand::Stream { start: None, end: Some(end) }
                if end.cmp_exact(&time(32)).unwrap() == Ordering::Equal
        ));
    }

    #[test]
    fn rejects_unknown_output_requests_and_invalid_plan_order() {
        let execution_plan = plan(
            vec![node("sink", 0, TemporalWindow::default())],
            Vec::new(),
            vec![output("result", "sink")],
        );
        let unknown = BTreeMap::from([(
            "missing".to_owned(),
            vec![EvaluationRequest::At { time: time(0) }],
        )]);
        assert_eq!(
            propagate_temporal_demands(&execution_plan, &unknown)
                .unwrap_err()
                .code,
            "unknown_graph_output"
        );

        let invalid = plan(
            vec![
                node("sink", 0, TemporalWindow::default()),
                node("source", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );
        assert_eq!(
            propagate_temporal_demands(&invalid, &BTreeMap::new())
                .unwrap_err()
                .code,
            "invalid_execution_plan_order"
        );
    }

    #[test]
    fn expansion_records_exact_dependencies_and_deduplicates_shared_upstream_requests() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("left", 1, TemporalWindow::default()),
                node("right", 2, TemporalWindow::default()),
                node("sink", 3, TemporalWindow::default()),
            ],
            vec![
                edge("source", "left"),
                edge("source", "right"),
                edge("left", "sink"),
                edge("right", "sink"),
            ],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);

        let expanded =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();

        assert_eq!(expanded.requests_by_node["source"].len(), 1);
        assert_eq!(expanded.dependencies.len(), 4);
        for dependency in &expanded.dependencies {
            assert!(
                expanded.requests_by_node[&dependency.connection.from_node]
                    .contains(&dependency.upstream_request)
            );
            assert!(
                expanded.requests_by_node[&dependency.connection.to_node]
                    .contains(&dependency.downstream_request)
            );
        }
        assert_eq!(
            expanded
                .dependencies
                .iter()
                .filter(|dependency| dependency.connection.from_node == "source")
                .count(),
            2
        );
    }

    #[test]
    fn expansion_dependency_order_is_independent_of_connection_vector_order() {
        let nodes = vec![
            node("source-a", 0, TemporalWindow::default()),
            node("source-b", 1, TemporalWindow::default()),
            node("sink", 2, TemporalWindow::default()),
        ];
        let connections = vec![edge("source-a", "sink"), edge("source-b", "sink")];
        let outputs = vec![output("result", "sink")];
        let first_plan = plan(nodes.clone(), connections.clone(), outputs.clone());
        let second_plan = plan(nodes, connections.into_iter().rev().collect(), outputs);
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);

        let first =
            expand_execution_request_graph(&first_plan, &requests, expansion_limits(8)).unwrap();
        let second =
            expand_execution_request_graph(&second_plan, &requests, expansion_limits(8)).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn expansion_preserves_temporal_parts_on_their_exact_dependency_edges() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node(
                    "effect",
                    1,
                    TemporalWindow {
                        lookback_ticks: 2,
                        lookahead_ticks: 0,
                    },
                ),
                node("sink", 2, TemporalWindow::default()),
            ],
            vec![edge("source", "effect"), edge("effect", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);

        let expanded =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let source_dependencies = expanded
            .dependencies
            .iter()
            .filter(|dependency| dependency.connection.from_node == "source")
            .collect::<Vec<_>>();

        assert_eq!(source_dependencies.len(), 2);
        assert!(source_dependencies.iter().any(|dependency| {
            request_is_at(&dependency.downstream_request.request, 10)
                && request_is_at(&dependency.upstream_request.request, 10)
        }));
        assert!(source_dependencies.iter().any(|dependency| {
            request_is_at(&dependency.downstream_request.request, 10)
                && request_is_interval(&dependency.upstream_request.request, 8, 10)
        }));
    }

    #[test]
    fn expansion_keeps_distinct_root_lineages_on_dependency_edges() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![
                EvaluationRequest::Stream {
                    start: None,
                    end: Some(time(10)),
                    max_items: std::num::NonZeroUsize::new(4).unwrap(),
                },
                EvaluationRequest::Stream {
                    start: Some(time(10)),
                    end: Some(time(20)),
                    max_items: std::num::NonZeroUsize::new(4).unwrap(),
                },
            ],
        )]);

        let expanded =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();

        assert_eq!(expanded.dependencies.len(), 2);
        assert_eq!(
            expanded
                .dependencies
                .iter()
                .map(|dependency| dependency.downstream_request.root_request_id)
                .collect::<Vec<_>>(),
            vec![0, 1]
        );
        assert_eq!(
            expanded
                .dependencies
                .iter()
                .map(|dependency| dependency.upstream_request.root_request_id)
                .collect::<Vec<_>>(),
            vec![0, 1]
        );
    }
    #[test]
    fn request_input_assembly_does_not_mix_root_request_lineages() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![
                EvaluationRequest::At { time: time(10) },
                EvaluationRequest::At { time: time(20) },
            ],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let source_requests = &expansion.requests_by_node["source"];
        let sink_requests = &expansion.requests_by_node["sink"];
        let completed = BTreeMap::from([(
            "source".to_owned(),
            vec![
                CompletedNodeRequestOutput {
                    request: source_requests[0].clone(),
                    outputs: BTreeMap::from([(
                        "out".to_owned(),
                        vec![MediaValue::Text("first".to_owned())],
                    )]),
                },
                CompletedNodeRequestOutput {
                    request: source_requests[1].clone(),
                    outputs: BTreeMap::from([(
                        "out".to_owned(),
                        vec![MediaValue::Text("second".to_owned())],
                    )]),
                },
            ],
        )]);

        let first =
            assemble_kernel_inputs_for_request(&expansion, "sink", &sink_requests[0], &completed)
                .unwrap();
        let second =
            assemble_kernel_inputs_for_request(&expansion, "sink", &sink_requests[1], &completed)
                .unwrap();

        assert!(matches!(&first["in"][0], MediaValue::Text(value) if value == "first"));
        assert!(matches!(&second["in"][0], MediaValue::Text(value) if value == "second"));
    }

    #[test]
    fn request_input_assembly_routes_exact_output_ports() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![
                Connection {
                    from_node: "source".to_owned(),
                    from_port: "left".to_owned(),
                    to_node: "sink".to_owned(),
                    to_port: "left-input".to_owned(),
                },
                Connection {
                    from_node: "source".to_owned(),
                    from_port: "right".to_owned(),
                    to_node: "sink".to_owned(),
                    to_port: "right-input".to_owned(),
                },
            ],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let completed = BTreeMap::from([(
            "source".to_owned(),
            vec![CompletedNodeRequestOutput {
                request: expansion.requests_by_node["source"][0].clone(),
                outputs: BTreeMap::from([
                    (
                        "left".to_owned(),
                        vec![MediaValue::Text("left-value".to_owned())],
                    ),
                    (
                        "right".to_owned(),
                        vec![MediaValue::Text("right-value".to_owned())],
                    ),
                ]),
            }],
        )]);

        let inputs = assemble_kernel_inputs_for_request(
            &expansion,
            "sink",
            &expansion.requests_by_node["sink"][0],
            &completed,
        )
        .unwrap();

        assert!(matches!(
            &inputs["left-input"][0],
            MediaValue::Text(value) if value == "left-value"
        ));
        assert!(matches!(
            &inputs["right-input"][0],
            MediaValue::Text(value) if value == "right-value"
        ));
    }

    #[test]
    fn request_input_assembly_reports_missing_exact_upstream_completion() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();

        let error = assemble_kernel_inputs_for_request(
            &expansion,
            "sink",
            &expansion.requests_by_node["sink"][0],
            &CompletedRequestOutputs::new(),
        )
        .unwrap_err();

        assert_eq!(error.code, "upstream_request_not_completed");
        assert_eq!(error.node_id.as_deref(), Some("sink"));
        assert_eq!(error.port.as_deref(), Some("in"));
    }

    #[test]
    fn request_input_assembly_orders_values_by_connection_not_plan_vector_order() {
        let execution_plan = plan(
            vec![
                node("source-a", 0, TemporalWindow::default()),
                node("source-b", 1, TemporalWindow::default()),
                node("sink", 2, TemporalWindow::default()),
            ],
            vec![edge("source-b", "sink"), edge("source-a", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let completed = BTreeMap::from([
            (
                "source-a".to_owned(),
                vec![CompletedNodeRequestOutput {
                    request: expansion.requests_by_node["source-a"][0].clone(),
                    outputs: BTreeMap::from([(
                        "out".to_owned(),
                        vec![MediaValue::Text("a".to_owned())],
                    )]),
                }],
            ),
            (
                "source-b".to_owned(),
                vec![CompletedNodeRequestOutput {
                    request: expansion.requests_by_node["source-b"][0].clone(),
                    outputs: BTreeMap::from([(
                        "out".to_owned(),
                        vec![MediaValue::Text("b".to_owned())],
                    )]),
                }],
            ),
        ]);

        let inputs = assemble_kernel_inputs_for_request(
            &expansion,
            "sink",
            &expansion.requests_by_node["sink"][0],
            &completed,
        )
        .unwrap();

        assert!(matches!(&inputs["in"][0], MediaValue::Text(value) if value == "a"));
        assert!(matches!(&inputs["in"][1], MediaValue::Text(value) if value == "b"));
    }

    #[test]
    fn request_work_graph_counts_unique_upstream_requests_not_connection_edges() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![
                Connection {
                    from_node: "source".to_owned(),
                    from_port: "left".to_owned(),
                    to_node: "sink".to_owned(),
                    to_port: "left-input".to_owned(),
                },
                Connection {
                    from_node: "source".to_owned(),
                    from_port: "right".to_owned(),
                    to_node: "sink".to_owned(),
                    to_port: "right-input".to_owned(),
                },
            ],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();

        let graph =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(2, 2, 64)).unwrap();
        let repeated =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(2, 2, 64)).unwrap();

        assert_eq!(graph, repeated);
        assert_eq!(graph.dependencies().len(), 2);
        assert_eq!(graph.items()[1].dependency_indices, vec![0]);
        assert_eq!(graph.items()[0].dependent_indices, vec![1]);
        assert_eq!(graph.items()[1].remaining_dependencies, 1);
    }

    #[test]
    fn request_work_graph_releases_dependents_only_after_all_unique_inputs_complete() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("left", 1, TemporalWindow::default()),
                node("right", 2, TemporalWindow::default()),
                node("sink", 3, TemporalWindow::default()),
            ],
            vec![
                edge("source", "left"),
                edge("source", "right"),
                edge("left", "sink"),
                edge("right", "sink"),
            ],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(4, 4, 64)).unwrap();

        assert_eq!(
            graph
                .items()
                .iter()
                .map(|item| item.state)
                .collect::<Vec<_>>(),
            vec![
                RequestWorkState::Ready,
                RequestWorkState::Pending,
                RequestWorkState::Pending,
                RequestWorkState::Pending,
            ]
        );
        let source = graph.admit_next().unwrap().unwrap();
        assert_eq!(source.key.node_id, "source");
        graph.complete(source.index).unwrap();

        assert_eq!(graph.items()[1].state, RequestWorkState::Ready);
        assert_eq!(graph.items()[2].state, RequestWorkState::Ready);
        assert_eq!(graph.items()[3].state, RequestWorkState::Pending);
        let left = graph.admit_next().unwrap().unwrap();
        let right = graph.admit_next().unwrap().unwrap();
        graph.complete(left.index).unwrap();
        assert_eq!(graph.items()[3].state, RequestWorkState::Pending);
        graph.complete(right.index).unwrap();
        assert_eq!(graph.items()[3].state, RequestWorkState::Ready);
    }

    #[test]
    fn request_work_graph_skips_ready_work_that_does_not_fit_current_resources() {
        let execution_plan = plan(
            vec![
                node_with_resources("source-b", 0, TemporalWindow::default(), 1, 8),
                node_with_resources("parent", 1, TemporalWindow::default(), 0, 0),
                node_with_resources("source-a", 2, TemporalWindow::default(), 2, 8),
                node_with_resources("source-c", 3, TemporalWindow::default(), 1, 8),
            ],
            vec![edge("parent", "source-a")],
            vec![
                output("a", "source-a"),
                output("b", "source-b"),
                output("c", "source-c"),
            ],
        );
        let requests = BTreeMap::from([
            (
                "a".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "b".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "c".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
        ]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(2, 2, 16)).unwrap();

        let source_b = graph.admit_next().unwrap().unwrap();
        let parent = graph.admit_next().unwrap().unwrap();
        assert_eq!(source_b.key.node_id, "source-b");
        assert_eq!(parent.key.node_id, "parent");
        assert!(graph.admit_next().unwrap().is_none());
        graph.complete(parent.index).unwrap();

        let source_c = graph.admit_next().unwrap().unwrap();
        assert_eq!(source_c.key.node_id, "source-c");
        assert_eq!(graph.items()[2].state, RequestWorkState::Ready);
        assert_eq!(
            graph.resource_usage(),
            CpuResourceUsage {
                in_flight: 2,
                cpu_threads: 2,
                memory_bytes: 16,
            }
        );

        graph.complete(source_b.index).unwrap();
        assert!(graph.admit_next().unwrap().is_none());
        graph.complete(source_c.index).unwrap();
        let source_a = graph.admit_next().unwrap().unwrap();
        assert_eq!(source_a.key.node_id, "source-a");
    }

    #[test]
    fn request_work_graph_skips_ready_items_rejected_by_scope_availability() {
        let execution_plan = plan(
            vec![
                node("source-a", 0, TemporalWindow::default()),
                node("source-b", 1, TemporalWindow::default()),
                node("source-c", 2, TemporalWindow::default()),
            ],
            Vec::new(),
            vec![
                output("a", "source-a"),
                output("b", "source-b"),
                output("c", "source-c"),
            ],
        );
        let requests = BTreeMap::from([
            (
                "a".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "b".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "c".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
        ]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(3, 3, 64)).unwrap();

        let admitted = graph
            .admit_next_where(|item| item.key.node_id != "source-a")
            .unwrap()
            .unwrap();

        assert_eq!(admitted.key.node_id, "source-b");
        assert_eq!(graph.items()[0].state, RequestWorkState::Ready);
        assert_eq!(graph.items()[1].state, RequestWorkState::Running);
        assert_eq!(graph.ready_count(), 2);
    }

    #[test]
    fn request_work_graph_rejects_impossible_cpu_resource_requests() {
        let execution_plan = plan(
            vec![node_with_resources(
                "source",
                0,
                TemporalWindow::default(),
                3,
                8,
            )],
            Vec::new(),
            vec![output("result", "source")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();

        let error =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(2, 2, 16)).unwrap_err();

        assert_eq!(error.code, "cpu_resource_request_exceeds_limit");
        assert_eq!(error.node_id.as_deref(), Some("source"));
    }

    #[test]
    fn request_work_graph_blocks_descendants_after_failure_and_releases_resources() {
        let execution_plan = plan(
            vec![
                node_with_resources("source", 0, TemporalWindow::default(), 1, 8),
                node("middle", 1, TemporalWindow::default()),
                node("sink", 2, TemporalWindow::default()),
            ],
            vec![edge("source", "middle"), edge("middle", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(2, 2, 16)).unwrap();
        let source = graph.admit_next().unwrap().unwrap();

        graph.fail(source.index).unwrap();

        assert_eq!(graph.items()[0].state, RequestWorkState::Failed);
        assert_eq!(graph.items()[1].state, RequestWorkState::Blocked);
        assert_eq!(graph.items()[2].state, RequestWorkState::Blocked);
        assert_eq!(graph.resource_usage(), CpuResourceUsage::default());
        assert_eq!(graph.ready_count(), 0);
    }

    #[test]
    fn request_work_graph_cancels_descendants_after_running_work_is_cancelled() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("middle", 1, TemporalWindow::default()),
                node("sink", 2, TemporalWindow::default()),
            ],
            vec![edge("source", "middle"), edge("middle", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(2, 2, 16)).unwrap();
        let source = graph.admit_next().unwrap().unwrap();

        graph.cancel_running(source.index).unwrap();

        assert_eq!(graph.items()[0].state, RequestWorkState::Cancelled);
        assert_eq!(graph.items()[1].state, RequestWorkState::Blocked);
        assert_eq!(graph.items()[2].state, RequestWorkState::Blocked);
        assert_eq!(graph.resource_usage(), CpuResourceUsage::default());
    }

    #[test]
    fn request_work_graph_rejects_invalid_state_transitions() {
        let execution_plan = plan(
            vec![node("source", 0, TemporalWindow::default())],
            Vec::new(),
            vec![output("result", "source")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(1, 1, 8)).unwrap();

        let error = graph.complete(0).unwrap_err();

        assert_eq!(error.code, "invalid_request_work_transition");
        assert_eq!(error.node_id.as_deref(), Some("source"));
        assert_eq!(graph.items()[0].state, RequestWorkState::Ready);
        assert_eq!(graph.resource_usage(), CpuResourceUsage::default());
    }

    #[test]
    fn request_work_graph_cancels_unstarted_work_without_releasing_running_reservations() {
        let execution_plan = plan(
            vec![
                node_with_resources("source-a", 0, TemporalWindow::default(), 1, 4),
                node("source-b", 1, TemporalWindow::default()),
            ],
            Vec::new(),
            vec![output("a", "source-a"), output("b", "source-b")],
        );
        let requests = BTreeMap::from([
            (
                "a".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
            (
                "b".to_owned(),
                vec![EvaluationRequest::At { time: time(10) }],
            ),
        ]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(2, 2, 8)).unwrap();
        let running = graph.admit_next().unwrap().unwrap();

        graph.cancel_unstarted();

        assert_eq!(
            graph.items()[running.index].state,
            RequestWorkState::Running
        );
        assert_eq!(graph.items()[1].state, RequestWorkState::Cancelled);
        assert_eq!(
            graph.resource_usage(),
            CpuResourceUsage {
                in_flight: 1,
                cpu_threads: 1,
                memory_bytes: 4,
            }
        );
        graph.cancel_running(running.index).unwrap();
        assert_eq!(graph.resource_usage(), CpuResourceUsage::default());
    }

    #[test]
    fn borrowed_request_input_view_references_the_exact_completed_payload() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        let value = MediaValue::Text("borrowed-input".to_owned());
        let completed = BTreeMap::from([(
            "source".to_owned(),
            vec![CompletedNodeRequestOutput {
                request: expansion.requests_by_node["source"][0].clone(),
                outputs: BTreeMap::from([("out".to_owned(), vec![value])]),
            }],
        )]);

        let view = assemble_kernel_input_view_for_request(
            &expansion,
            "sink",
            &expansion.requests_by_node["sink"][0],
            &completed,
        )
        .unwrap();

        assert!(std::ptr::eq(
            view["in"][0],
            &completed["source"][0].outputs["out"][0]
        ));
        assert!(matches!(view["in"][0], MediaValue::Text(text) if text == "borrowed-input"));
    }

    #[test]
    fn request_work_graph_rejects_duplicate_connection_dependencies() {
        let execution_plan = plan(
            vec![
                node("source", 0, TemporalWindow::default()),
                node("sink", 1, TemporalWindow::default()),
            ],
            vec![edge("source", "sink")],
            vec![output("result", "sink")],
        );
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let mut expansion =
            expand_execution_request_graph(&execution_plan, &requests, expansion_limits(8))
                .unwrap();
        expansion
            .dependencies
            .push(expansion.dependencies[0].clone());

        let error =
            RequestWorkGraph::new(&execution_plan, &expansion, work_limits(2, 2, 16)).unwrap_err();

        assert_eq!(error.code, "duplicate_request_work_dependency");
        assert_eq!(error.node_id.as_deref(), Some("sink"));
    }
}
