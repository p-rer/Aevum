use std::collections::{BTreeMap, VecDeque};

use aevum_core::{ExecutionPlan, TemporalWindow};

use crate::{
    EvaluationRequest, KernelError, KernelInputs, KernelOutputs, TemporalDemand, TimeError,
};

pub type TemporalDemandMap = BTreeMap<String, Vec<TemporalDemand>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledNodeRequest {
    /// Unique identity of this node-level request within the expanded plan.
    pub id: u64,
    /// Deterministic identity of the root request lineage within this expansion.
    pub root_request_id: u64,
    /// Stable root output identity retained for stream-scope and provenance routing.
    pub origin_output_id: String,
    pub request: EvaluationRequest,
}

pub type NodeRequestMap = BTreeMap<String, Vec<ScheduledNodeRequest>>;
pub type CompletedRequestOutputs = BTreeMap<u64, KernelOutputs>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestDependency {
    pub consumer_request_id: u64,
    pub input_port: String,
    pub upstream_node_id: String,
    pub upstream_request_id: u64,
    pub output_port: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpandedRequestPlan {
    pub requests_by_node: NodeRequestMap,
    pub dependencies: Vec<RequestDependency>,
    pub request_nodes: BTreeMap<u64, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestExpansionLimits {
    pub max_items_per_upstream_request: std::num::NonZeroUsize,
    pub max_requests_per_node: std::num::NonZeroUsize,
    pub max_total_requests: std::num::NonZeroUsize,
}

/// Expands graph-output requests into bounded per-node requests and explicit dependency links.
///
/// Root nodes retain their original request kinds and item limits. Requests generated for
/// upstream nodes are derived from exact temporal demand after applying each consumer's temporal
/// window and use the configured upstream item limit. Every dependency identifies the exact
/// upstream request whose output is required by one consumer request.
pub fn expand_execution_requests(
    plan: &ExecutionPlan,
    output_requests: &BTreeMap<String, Vec<EvaluationRequest>>,
    limits: RequestExpansionLimits,
) -> Result<ExpandedRequestPlan, TimeError> {
    // Reuse temporal propagation's plan and output validation before building executable work.
    let _ = propagate_temporal_demands(plan, output_requests)?;

    let node_by_id: BTreeMap<_, _> = plan
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect();
    let mut incoming = BTreeMap::<String, Vec<&aevum_core::Connection>>::new();
    for connection in &plan.connections {
        incoming
            .entry(connection.to_node.clone())
            .or_default()
            .push(connection);
    }
    let output_nodes: BTreeMap<_, _> = plan
        .outputs
        .iter()
        .map(|output| (output.id.as_str(), output.node.as_str()))
        .collect();

    let mut requests_by_node = NodeRequestMap::new();
    let mut dependencies = Vec::new();
    let mut total_requests = 0usize;
    let mut next_node_request_id = 0u64;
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
            let (scheduled, inserted) = insert_node_request(
                &mut requests_by_node,
                node_id,
                root_request_id,
                output_id,
                request.clone(),
                limits,
                &mut next_node_request_id,
                &mut total_requests,
            )?;
            if inserted {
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
        let Some(upstream_connections) = incoming.get(&node_id) else {
            continue;
        };

        for connection in upstream_connections {
            for part in &parts {
                let (upstream_request, inserted) = insert_node_request(
                    &mut requests_by_node,
                    &connection.from_node,
                    scheduled.root_request_id,
                    &scheduled.origin_output_id,
                    request_from_demand(
                        part.clone(),
                        limits.max_items_per_upstream_request,
                    )?,
                    limits,
                    &mut next_node_request_id,
                    &mut total_requests,
                )?;
                let dependency = RequestDependency {
                    consumer_request_id: scheduled.id,
                    input_port: connection.to_port.clone(),
                    upstream_node_id: connection.from_node.clone(),
                    upstream_request_id: upstream_request.id,
                    output_port: connection.from_port.clone(),
                };
                if !dependencies.contains(&dependency) {
                    dependencies.push(dependency);
                }
                if inserted {
                    pending.push_back((connection.from_node.clone(), upstream_request));
                }
            }
        }
    }

    let request_nodes = requests_by_node
        .iter()
        .flat_map(|(node_id, requests)| {
            requests
                .iter()
                .map(move |request| (request.id, node_id.clone()))
        })
        .collect();
    Ok(ExpandedRequestPlan {
        requests_by_node,
        dependencies,
        request_nodes,
    })
}

fn insert_node_request(
    requests_by_node: &mut NodeRequestMap,
    node_id: &str,
    root_request_id: u64,
    origin_output_id: &str,
    request: EvaluationRequest,
    limits: RequestExpansionLimits,
    next_node_request_id: &mut u64,
    total_requests: &mut usize,
) -> Result<(ScheduledNodeRequest, bool), TimeError> {
    let requests = requests_by_node.entry(node_id.to_owned()).or_default();
    if let Some(existing) = requests.iter().find(|existing| {
        existing.root_request_id == root_request_id
            && existing.origin_output_id == origin_output_id
            && existing.request == request
    }) {
        return Ok((existing.clone(), false));
    }
    if requests.len() >= limits.max_requests_per_node.get() {
        return Err(TimeError {
            code: "node_request_limit_exceeded",
            message: format!(
                "Node '{node_id}' requires more than {} distinct evaluation requests.",
                limits.max_requests_per_node.get()
            ),
        });
    }
    if *total_requests >= limits.max_total_requests.get() {
        return Err(TimeError {
            code: "total_request_limit_exceeded",
            message: format!(
                "Request expansion exceeds the total limit of {} distinct node requests.",
                limits.max_total_requests.get()
            ),
        });
    }
    let id = *next_node_request_id;
    *next_node_request_id = (*next_node_request_id).checked_add(1).ok_or_else(|| TimeError {
        code: "node_request_id_overflow",
        message: "Node request identifiers exceeded the supported range.".to_owned(),
    })?;
    let scheduled = ScheduledNodeRequest {
        id,
        root_request_id,
        origin_output_id: origin_output_id.to_owned(),
        request,
    };
    requests.push(scheduled.clone());
    *total_requests += 1;
    Ok((scheduled, true))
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

/// Assembles one consumer request's inputs from the exact upstream request outputs it depends on.
///
/// Connection and temporal-part order is preserved. Buffer-backed media values retain shared
/// ownership; no payload transfer or copy is performed.
pub fn assemble_kernel_inputs(
    expanded: &ExpandedRequestPlan,
    consumer_request_id: u64,
    completed_outputs: &CompletedRequestOutputs,
) -> Result<KernelInputs, KernelError> {
    let consumer_node_id = expanded
        .request_nodes
        .get(&consumer_request_id)
        .map(String::as_str)
        .ok_or_else(|| {
            KernelError::new(
                "unknown_scheduled_request",
                "The consumer request ID is not present in the expanded request plan.",
            )
        })?;

    let mut inputs = KernelInputs::new();
    for dependency in expanded
        .dependencies
        .iter()
        .filter(|dependency| dependency.consumer_request_id == consumer_request_id)
    {
        let Some(upstream_outputs) = completed_outputs.get(&dependency.upstream_request_id) else {
            return Err(binding_node_error(
                "upstream_request_not_completed",
                format!(
                    "Upstream request {} for node '{}' has not completed before input assembly.",
                    dependency.upstream_request_id, dependency.upstream_node_id
                ),
                consumer_node_id,
            ));
        };
        if let Some(values) = upstream_outputs.get(&dependency.output_port) {
            inputs
                .entry(dependency.input_port.clone())
                .or_default()
                .extend(values.iter().cloned());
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

    use crate::MediaTime;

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
            expanded.requests_by_node["sink"]
                .iter()
                .map(|scheduled| scheduled.request.clone())
                .collect::<Vec<_>>(),
            vec![EvaluationRequest::At { time: time(10) }]
        );
        assert_eq!(
            expanded.requests_by_node["effect"]
                .iter()
                .map(|scheduled| scheduled.request.clone())
                .collect::<Vec<_>>(),
            vec![EvaluationRequest::At { time: time(10) }]
        );
        assert_eq!(expanded.requests_by_node["source"].len(), 2);
        assert!(
            expanded.requests_by_node["source"]
                .iter()
                .all(|request| request.origin_output_id == "result")
        );
        let effect_request_id = expanded.requests_by_node["effect"][0].id;
        let effect_dependencies: Vec<_> = expanded
            .dependencies
            .iter()
            .filter(|dependency| dependency.consumer_request_id == effect_request_id)
            .collect();
        assert_eq!(effect_dependencies.len(), 2);
        assert_eq!(
            effect_dependencies
                .iter()
                .map(|dependency| dependency.upstream_request_id)
                .collect::<std::collections::BTreeSet<_>>(),
            expanded.requests_by_node["source"]
                .iter()
                .map(|request| request.id)
                .collect::<std::collections::BTreeSet<_>>()
        );
        assert!(expanded.requests_by_node["source"].iter().any(|request| matches!(
            &request.request,
            EvaluationRequest::At { time: value }
                if value.cmp_exact(&time(10)).unwrap() == Ordering::Equal
        )));
        assert!(expanded.requests_by_node["source"].iter().any(|request| matches!(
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
        assert_eq!(expanded.requests_by_node["source"].len(), 2);
        assert_eq!(
            expanded.requests_by_node["source"]
                .iter()
                .map(|request| request.origin_output_id.as_str())
                .collect::<Vec<_>>(),
            vec!["output-a", "output-b"]
        );
        assert_eq!(
            expanded.requests_by_node["source"]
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
        assert_eq!(expanded.requests_by_node["source"].len(), 2);
        assert_eq!(
            expanded.requests_by_node["source"]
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
            &expanded.requests_by_node["sink"][0].request,
            EvaluationRequest::Stream { max_items, .. } if max_items.get() == 7
        ));
        assert!(matches!(
            &expanded.requests_by_node["source"][0].request,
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
        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expanded = expand_execution_requests(&execution_plan, &requests, expansion_limits(8))
            .unwrap();
        let source_a_request_id = expanded.requests_by_node["source-a"][0].id;
        let source_b_request_id = expanded.requests_by_node["source-b"][0].id;
        let consumer_request_id = expanded.requests_by_node["sink"][0].id;
        let completed = BTreeMap::from([
            (
                source_a_request_id,
                BTreeMap::from([(
                    "out".to_owned(),
                    vec![crate::MediaValue::Text("first".to_owned())],
                )]),
            ),
            (
                source_b_request_id,
                BTreeMap::from([(
                    "out".to_owned(),
                    vec![crate::MediaValue::Text("second".to_owned())],
                )]),
            ),
        ]);

        let inputs = assemble_kernel_inputs(&expanded, consumer_request_id, &completed).unwrap();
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

        let requests = BTreeMap::from([(
            "result".to_owned(),
            vec![EvaluationRequest::At { time: time(10) }],
        )]);
        let expanded = expand_execution_requests(&execution_plan, &requests, expansion_limits(8))
            .unwrap();
        let consumer_request_id = expanded.requests_by_node["sink"][0].id;
        let error = assemble_kernel_inputs(&expanded, consumer_request_id, &BTreeMap::new())
            .unwrap_err();
        assert_eq!(error.code, "upstream_request_not_completed");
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
}
