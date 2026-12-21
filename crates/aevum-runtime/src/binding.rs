use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use aevum_core::{
    ExecutionPlan, NodeDefinition, NodeRegistry, Project, validate_project_with_registry,
};

use crate::{KernelError, KernelExecutor, KernelKey, KernelRegistry};

/// A validated execution plan bound to immutable kernel instances and parameter snapshots.
pub struct BoundExecutionPlan {
    plan: ExecutionPlan,
    executors: BTreeMap<String, Arc<KernelExecutor>>,
}

impl BoundExecutionPlan {
    pub fn plan(&self) -> &ExecutionPlan {
        &self.plan
    }

    pub fn executor(&self, node_id: &str) -> Option<&Arc<KernelExecutor>> {
        self.executors.get(node_id)
    }
}

/// Resolves every planned node to an exact backend implementation and captures its parameters.
///
/// The project is validated again at this boundary so callers cannot bind a stale or invalid
/// project graph. The resulting executors own immutable parameter snapshots and do not consult
/// the project during later execution.
pub fn bind_execution_plan(
    plan: ExecutionPlan,
    project: &Project,
    node_registry: &NodeRegistry,
    kernel_registry: &KernelRegistry,
    backend_id: &str,
    available_capabilities: &HashMap<String, u32>,
) -> Result<BoundExecutionPlan, KernelError> {
    let validation = validate_project_with_registry(project, node_registry, available_capabilities);
    if !validation.valid {
        let detail = validation
            .issues
            .first()
            .map(|issue| format!("{} at {}: {}", issue.code, issue.path, issue.message))
            .unwrap_or_else(|| "Project validation failed without a diagnostic.".to_owned());
        return Err(KernelError::new(
            "execution_binding_project_invalid",
            detail,
        ));
    }

    if project.timebase != plan.timebase {
        return Err(KernelError::new(
            "execution_plan_project_mismatch",
            "The execution plan timebase does not match the project being bound.",
        ));
    }
    if project.graph.nodes.len() != plan.nodes.len() {
        return Err(KernelError::new(
            "execution_plan_project_mismatch",
            "The execution plan node set does not match the project being bound.",
        ));
    }

    let mut project_nodes = HashMap::with_capacity(project.graph.nodes.len());
    for node in &project.graph.nodes {
        project_nodes.insert(node.id.as_str(), node);
    }

    let mut project_connections = project.graph.connections.clone();
    project_connections.sort_by(|left, right| {
        (
            &left.from_node,
            &left.from_port,
            &left.to_node,
            &left.to_port,
        )
            .cmp(&(
                &right.from_node,
                &right.from_port,
                &right.to_node,
                &right.to_port,
            ))
    });
    let mut project_outputs = project.graph.outputs.clone();
    project_outputs.sort_by(|left, right| left.id.cmp(&right.id));
    if project_connections != plan.connections || project_outputs != plan.outputs {
        return Err(KernelError::new(
            "execution_plan_project_mismatch",
            "The execution plan topology or output endpoints do not match the project being bound.",
        ));
    }

    validate_plan_edge_order(&plan)?;
    validate_plan_aggregates(&plan)?;

    let mut executors = BTreeMap::new();
    for planned in &plan.nodes {
        let Some(node) = project_nodes.get(planned.id.as_str()) else {
            return Err(binding_error(
                "execution_plan_project_mismatch",
                "The execution plan references a node absent from the project.",
                Some(&planned.id),
            ));
        };
        if node.kind != planned.kind || node.definition_version != planned.definition_version {
            return Err(binding_error(
                "execution_plan_project_mismatch",
                "The planned node kind or definition version does not match the project node.",
                Some(&planned.id),
            ));
        }

        let Some(definition) = node_registry.resolve(&planned.kind, planned.definition_version)
        else {
            return Err(binding_error(
                "execution_binding_node_definition_missing",
                "The planned node definition is not registered.",
                Some(&planned.id),
            ));
        };
        if !planned_node_matches_definition(planned, definition) {
            return Err(binding_error(
                "execution_plan_definition_mismatch",
                "The planned node semantics or resource requirements do not match its registered definition.",
                Some(&planned.id),
            ));
        }

        let key = KernelKey {
            node_kind: planned.kind.clone(),
            node_definition_version: planned.definition_version,
        };
        let factory = kernel_registry
            .resolve(&key, backend_id, available_capabilities)
            .map_err(|error| binding_error(error.code, error.message, Some(&planned.id)))?;
        let executor = KernelExecutor::new(
            factory,
            Arc::new(definition.clone()),
            &planned.id,
            Arc::new(node.parameters.clone()),
        )
        .map_err(|mut error| {
            error.node_id = Some(planned.id.clone());
            error
        })?;
        if executors
            .insert(planned.id.clone(), Arc::new(executor))
            .is_some()
        {
            return Err(binding_error(
                "invalid_execution_plan_order",
                "The execution plan contains duplicate node identifiers.",
                Some(&planned.id),
            ));
        }
    }

    Ok(BoundExecutionPlan { plan, executors })
}

fn planned_node_matches_definition(
    planned: &aevum_core::PlannedNode,
    definition: &NodeDefinition,
) -> bool {
    planned.execution == definition.normalized_execution()
        && planned.temporal_window == definition.temporal_window()
        && planned.capabilities == definition.capabilities
        && planned.resources == definition.resources
}

fn validate_plan_edge_order(plan: &ExecutionPlan) -> Result<(), KernelError> {
    let mut indices = HashMap::with_capacity(plan.nodes.len());
    for (index, node) in plan.nodes.iter().enumerate() {
        if node.execution_index != index || indices.insert(node.id.as_str(), index).is_some() {
            return Err(binding_error(
                "invalid_execution_plan_order",
                "Planned node identifiers must be unique and execution indices must match their order.",
                Some(&node.id),
            ));
        }
    }
    for connection in &plan.connections {
        let Some(&source) = indices.get(connection.from_node.as_str()) else {
            return Err(KernelError::new(
                "invalid_execution_plan_connection",
                "A planned connection references an unknown source node.",
            ));
        };
        let Some(&target) = indices.get(connection.to_node.as_str()) else {
            return Err(KernelError::new(
                "invalid_execution_plan_connection",
                "A planned connection references an unknown target node.",
            ));
        };
        if source >= target {
            return Err(KernelError::new(
                "invalid_execution_plan_order",
                "Planned connections must point from an earlier node to a later node.",
            ));
        }
    }
    Ok(())
}

fn validate_plan_aggregates(plan: &ExecutionPlan) -> Result<(), KernelError> {
    let mut required_capabilities = std::collections::BTreeSet::new();
    let mut estimated_cpu_threads = 0u64;
    let mut estimated_memory_bytes = 0u64;
    let mut estimated_gpu_memory_bytes = 0u64;
    for node in &plan.nodes {
        estimated_cpu_threads =
            estimated_cpu_threads.saturating_add(u64::from(node.resources.cpu_threads));
        estimated_memory_bytes = estimated_memory_bytes.saturating_add(node.resources.memory_bytes);
        estimated_gpu_memory_bytes =
            estimated_gpu_memory_bytes.saturating_add(node.resources.gpu_memory_bytes);
        for capability in &node.capabilities {
            if !capability.optional {
                required_capabilities.insert(format!("{}@{}", capability.id, capability.version));
            }
        }
    }
    if plan.required_capabilities != required_capabilities.into_iter().collect::<Vec<_>>()
        || plan.estimated_cpu_threads != estimated_cpu_threads
        || plan.estimated_memory_bytes != estimated_memory_bytes
        || plan.estimated_gpu_memory_bytes != estimated_gpu_memory_bytes
    {
        return Err(KernelError::new(
            "invalid_execution_plan_resources",
            "Execution plan capability or resource aggregates do not match its planned nodes.",
        ));
    }
    Ok(())
}

fn binding_error(
    code: &'static str,
    message: impl Into<String>,
    node_id: Option<&str>,
) -> KernelError {
    let mut error = KernelError::new(code, message);
    error.node_id = node_id.map(str::to_owned);
    error
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::{
        any::Any,
        collections::{BTreeMap, BTreeSet},
        future::Future,
        num::{NonZeroU16, NonZeroUsize},
        sync::{Arc, Mutex},
        task::{Context, Poll, Waker},
    };

    use aevum_core::{
        Connection, ExecutionSemantics, Graph, InputPort, Node, Output, OutputPort,
        PROJECT_FORMAT_VERSION, PortCardinality, PortType, Rational, ResourceRequirements,
        StateScope, TemporalWindow, plan_project,
    };

    use crate::{
        CpuExecutionCoordinator, CpuExecutionLimits, EvaluationRequest, EvaluationRequestKind,
        KernelContext, KernelDescriptor, KernelDeterminism, KernelFactory, KernelFuture,
        KernelInputs, KernelInstance, KernelState, MediaTime, RequestExpansionLimits,
        RequestWorkGraph, RequestWorkState, expand_execution_request_graph,
    };

    struct TestFactory {
        descriptor: KernelDescriptor,
        next_stream_cursor: Option<MediaTime>,
    }

    impl KernelFactory for TestFactory {
        fn descriptor(&self) -> &KernelDescriptor {
            &self.descriptor
        }

        fn create_instance(
            &self,
            _node_id: &str,
            _parameters: Arc<serde_json::Map<String, serde_json::Value>>,
        ) -> Result<Box<dyn KernelInstance>, KernelError> {
            Ok(Box::new(TestInstance {
                next_stream_cursor: self.next_stream_cursor.clone(),
            }))
        }
    }

    struct TestState;

    impl KernelState for TestState {
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn reset(&mut self) -> Result<(), KernelError> {
            Ok(())
        }
    }

    struct TestInstance {
        next_stream_cursor: Option<MediaTime>,
    }

    impl KernelInstance for TestInstance {
        fn create_state(&self) -> Result<Option<Box<dyn KernelState>>, KernelError> {
            Ok(Some(Box::new(TestState)))
        }

        fn execute<'a>(
            &'a self,
            _context: KernelContext,
            inputs: KernelInputs,
            _state: Option<&'a Mutex<Box<dyn KernelState>>>,
        ) -> KernelFuture<'a> {
            let values = inputs.values().flatten().cloned().collect::<Vec<_>>();
            let values = if values.is_empty() {
                vec![crate::MediaValue::Text("source".to_owned())]
            } else {
                values
            };
            Box::pin(async move { Ok(BTreeMap::from([("out".to_owned(), values)])) })
        }

        fn execute_with_progress<'a>(
            &'a self,
            context: KernelContext,
            inputs: KernelInputs,
            state: Option<&'a Mutex<Box<dyn KernelState>>>,
        ) -> crate::KernelExecutionFuture<'a> {
            let next_stream_cursor = match &context.request {
                EvaluationRequest::Stream { .. } => self.next_stream_cursor.clone(),
                _ => None,
            };
            let future = self.execute(context, inputs, state);
            Box::pin(async move {
                future.await.map(|outputs| crate::KernelExecutionResult {
                    outputs,
                    next_stream_cursor,
                })
            })
        }
    }

    fn definition(kind: &str, inputs: Vec<InputPort>, outputs: Vec<OutputPort>) -> NodeDefinition {
        let input_metadata = inputs
            .iter()
            .map(|port| {
                (
                    port.id.clone(),
                    aevum_core::PortMetadata {
                        description: format!("Input '{}' for binding tests.", port.id),
                        semantic: "Test graph input value.".to_owned(),
                        unit: None,
                    },
                )
            })
            .collect();
        let output_metadata = outputs
            .iter()
            .map(|port| {
                (
                    port.id.clone(),
                    aevum_core::PortMetadata {
                        description: format!("Output '{}' for binding tests.", port.id),
                        semantic: "Test graph output value.".to_owned(),
                        unit: None,
                    },
                )
            })
            .collect();
        NodeDefinition {
            kind: kind.to_owned(),
            version: 1,
            inputs,
            outputs,
            parameters_schema: serde_json::json!({"type": "object"}),
            metadata: aevum_core::NodeMetadata {
                metadata_version: 1,
                summary: format!("Test binding operation '{kind}'."),
                description: "A test operation used to exercise graph input assembly.".to_owned(),
                domain: "test.binding".to_owned(),
                tags: vec!["test".to_owned()],
                parameters: std::collections::BTreeMap::new(),
                inputs: input_metadata,
                outputs: output_metadata,
                examples: vec![aevum_core::NodeExample {
                    id: "basic".to_owned(),
                    title: "Basic binding configuration".to_owned(),
                    description: "A test node with no parameters.".to_owned(),
                    parameters: std::collections::BTreeMap::new(),
                }],
                limitations: vec!["This definition is used only by tests.".to_owned()],
            },
            execution: ExecutionSemantics::Stateless,
            temporal_window: TemporalWindow::default(),
            capabilities: Vec::new(),
            resources: ResourceRequirements {
                cpu_threads: 0,
                memory_bytes: 0,
                gpu_memory_bytes: 0,
                gpu_required: false,
            },
        }
    }

    fn project() -> Project {
        Project {
            format_version: PROJECT_FORMAT_VERSION,
            id: "binding-test".to_owned(),
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
            graph: Graph {
                nodes: vec![
                    Node {
                        id: "source".to_owned(),
                        kind: "test.source".to_owned(),
                        definition_version: 1,
                        parameters: serde_json::Map::new(),
                    },
                    Node {
                        id: "sink".to_owned(),
                        kind: "test.sink".to_owned(),
                        definition_version: 1,
                        parameters: serde_json::Map::new(),
                    },
                ],
                connections: vec![Connection {
                    from_node: "source".to_owned(),
                    from_port: "out".to_owned(),
                    to_node: "sink".to_owned(),
                    to_port: "in".to_owned(),
                }],
                outputs: vec![Output {
                    id: "result".to_owned(),
                    node: "sink".to_owned(),
                    port: "out".to_owned(),
                }],
            },
        }
    }

    fn registries(include_sink_kernel: bool) -> (NodeRegistry, KernelRegistry) {
        let definitions = vec![
            definition(
                "test.source",
                Vec::new(),
                vec![OutputPort {
                    id: "out".to_owned(),
                    data_type: PortType::Text,
                }],
            ),
            definition(
                "test.sink",
                vec![InputPort {
                    id: "in".to_owned(),
                    data_type: PortType::Text,
                    cardinality: PortCardinality::One,
                }],
                vec![OutputPort {
                    id: "out".to_owned(),
                    data_type: PortType::Text,
                }],
            ),
        ];
        let mut node_registry = NodeRegistry::new();
        let mut kernel_registry = KernelRegistry::new();
        for definition in definitions {
            node_registry.register(definition.clone()).unwrap();
            let backend_id = if include_sink_kernel || definition.kind == "test.source" {
                "cpu.reference"
            } else {
                "gpu.reference"
            };
            kernel_registry
                .register(Arc::new(TestFactory {
                    descriptor: KernelDescriptor {
                        key: KernelKey {
                            node_kind: definition.kind.clone(),
                            node_definition_version: definition.version,
                        },
                        implementation_id: format!("test.{}", definition.kind),
                        implementation_version: 1,
                        backend_id: backend_id.to_owned(),
                        capabilities: Vec::new(),
                        request_kinds: BTreeSet::from([EvaluationRequestKind::At]),
                        determinism: KernelDeterminism::Deterministic,
                    },
                    next_stream_cursor: None,
                }))
                .unwrap();
        }
        (node_registry, kernel_registry)
    }

    fn registries_with_source_scope(scope: StateScope) -> (NodeRegistry, KernelRegistry) {
        let mut source = definition(
            "test.source",
            Vec::new(),
            vec![OutputPort {
                id: "out".to_owned(),
                data_type: PortType::Text,
            }],
        );
        source.execution = ExecutionSemantics::Stateful { scope };
        let sink = definition(
            "test.sink",
            vec![InputPort {
                id: "in".to_owned(),
                data_type: PortType::Text,
                cardinality: PortCardinality::One,
            }],
            vec![OutputPort {
                id: "out".to_owned(),
                data_type: PortType::Text,
            }],
        );

        let mut node_registry = NodeRegistry::new();
        let mut kernel_registry = KernelRegistry::new();
        for definition in [source, sink] {
            node_registry.register(definition.clone()).unwrap();
            kernel_registry
                .register(Arc::new(TestFactory {
                    descriptor: KernelDescriptor {
                        key: KernelKey {
                            node_kind: definition.kind.clone(),
                            node_definition_version: definition.version,
                        },
                        implementation_id: format!("test.{}", definition.kind),
                        implementation_version: 1,
                        backend_id: "cpu.reference".to_owned(),
                        capabilities: Vec::new(),
                        request_kinds: BTreeSet::from([
                            EvaluationRequestKind::At,
                            EvaluationRequestKind::Stream,
                        ]),
                        determinism: KernelDeterminism::Deterministic,
                    },
                    next_stream_cursor: (definition.kind == "test.source").then_some(MediaTime {
                        ticks: 30,
                        timebase: Rational {
                            numerator: 30,
                            denominator: 1,
                        },
                    }),
                }))
                .unwrap();
        }
        (node_registry, kernel_registry)
    }

    fn registries_with_sink_scope(scope: StateScope) -> (NodeRegistry, KernelRegistry) {
        let source = definition(
            "test.source",
            Vec::new(),
            vec![OutputPort {
                id: "out".to_owned(),
                data_type: PortType::Text,
            }],
        );
        let mut sink = definition(
            "test.sink",
            vec![InputPort {
                id: "in".to_owned(),
                data_type: PortType::Text,
                cardinality: PortCardinality::One,
            }],
            vec![OutputPort {
                id: "out".to_owned(),
                data_type: PortType::Text,
            }],
        );
        sink.execution = ExecutionSemantics::Stateful { scope };

        let mut node_registry = NodeRegistry::new();
        let mut kernel_registry = KernelRegistry::new();
        for definition in [source, sink] {
            node_registry.register(definition.clone()).unwrap();
            kernel_registry
                .register(Arc::new(TestFactory {
                    descriptor: KernelDescriptor {
                        key: KernelKey {
                            node_kind: definition.kind.clone(),
                            node_definition_version: definition.version,
                        },
                        implementation_id: format!("test.{}", definition.kind),
                        implementation_version: 1,
                        backend_id: "cpu.reference".to_owned(),
                        capabilities: Vec::new(),
                        request_kinds: BTreeSet::from([EvaluationRequestKind::At]),
                        determinism: KernelDeterminism::Deterministic,
                    },
                    next_stream_cursor: None,
                }))
                .unwrap();
        }
        (node_registry, kernel_registry)
    }

    fn bound_test_plan_with_scope(
        project: &Project,
        scope: StateScope,
    ) -> (ExecutionPlan, BoundExecutionPlan) {
        let (node_registry, kernel_registry) = registries_with_source_scope(scope);
        let execution_plan = plan(project, &node_registry);
        let bound = bind_execution_plan(
            execution_plan.clone(),
            project,
            &node_registry,
            &kernel_registry,
            "cpu.reference",
            &HashMap::new(),
        )
        .unwrap();
        (execution_plan, bound)
    }

    fn plan(project: &Project, registry: &NodeRegistry) -> ExecutionPlan {
        plan_project(project, registry, &HashMap::new())
            .plan
            .expect("test project should produce a valid execution plan")
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut context = Context::from_waker(Waker::noop());
        let mut future = Box::pin(future);
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                return output;
            }
        }
    }

    fn execution_limits() -> CpuExecutionLimits {
        CpuExecutionLimits {
            max_in_flight: NonZeroUsize::new(2).unwrap(),
            max_cpu_threads: NonZeroU16::new(1).unwrap(),
            max_memory_bytes: 0,
        }
    }

    fn expansion_limits() -> RequestExpansionLimits {
        RequestExpansionLimits {
            max_items_per_upstream_request: NonZeroUsize::new(8).unwrap(),
            max_requests_per_node: NonZeroUsize::new(8).unwrap(),
            max_total_requests: NonZeroUsize::new(32).unwrap(),
        }
    }

    fn at_request() -> EvaluationRequest {
        EvaluationRequest::At {
            time: MediaTime {
                ticks: 1,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        }
    }

    fn bound_test_plan(project: &Project) -> (ExecutionPlan, BoundExecutionPlan) {
        let (node_registry, kernel_registry) = registries(true);
        let execution_plan = plan(project, &node_registry);
        let bound = bind_execution_plan(
            execution_plan.clone(),
            project,
            &node_registry,
            &kernel_registry,
            "cpu.reference",
            &HashMap::new(),
        )
        .unwrap();
        (execution_plan, bound)
    }

    #[test]
    fn cpu_coordinator_executes_exact_dependency_chain_and_returns_root_output() {
        let project = project();
        let (execution_plan, bound) = bound_test_plan(&project);
        let output_requests = BTreeMap::from([("result".to_owned(), vec![at_request()])]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &output_requests, expansion_limits())
                .unwrap();

        let result =
            block_on(CpuExecutionCoordinator::new(&bound, expansion, execution_limits()).unwrap());

        assert!(!result.cancelled);
        assert!(result.diagnostics.is_empty());
        assert_eq!(result.requests.len(), 2);
        assert!(
            result
                .requests
                .iter()
                .all(|request| request.state == RequestWorkState::Succeeded)
        );
        assert_eq!(result.root_outputs.len(), 1);
        assert_eq!(result.root_outputs[0].output_id, "result");
        assert!(matches!(
            result.root_outputs[0].values.as_slice(),
            [crate::MediaValue::Text(value)] if value == "source"
        ));
    }

    #[test]
    fn cpu_coordinator_serializes_per_node_state_requests() {
        let project = project();
        let (execution_plan, bound) = bound_test_plan_with_scope(&project, StateScope::PerNode);
        let output_requests = BTreeMap::from([(
            "result".to_owned(),
            vec![
                at_request(),
                EvaluationRequest::At {
                    time: MediaTime {
                        ticks: 2,
                        timebase: Rational {
                            numerator: 30,
                            denominator: 1,
                        },
                    },
                },
            ],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &output_requests, expansion_limits())
                .unwrap();

        let result =
            block_on(CpuExecutionCoordinator::new(&bound, expansion, execution_limits()).unwrap());

        assert!(result.diagnostics.is_empty());
        assert_eq!(result.root_outputs.len(), 2);
        assert!(
            result
                .requests
                .iter()
                .all(|request| request.state == RequestWorkState::Succeeded)
        );
    }

    #[test]
    fn cpu_coordinator_serializes_per_stream_state_requests() {
        let project = project();
        let (execution_plan, bound) = bound_test_plan_with_scope(&project, StateScope::PerStream);
        let output_requests = BTreeMap::from([(
            "result".to_owned(),
            vec![
                at_request(),
                EvaluationRequest::At {
                    time: MediaTime {
                        ticks: 2,
                        timebase: Rational {
                            numerator: 30,
                            denominator: 1,
                        },
                    },
                },
            ],
        )]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &output_requests, expansion_limits())
                .unwrap();

        let result =
            block_on(CpuExecutionCoordinator::new(&bound, expansion, execution_limits()).unwrap());

        assert!(result.diagnostics.is_empty());
        assert_eq!(result.root_outputs.len(), 2);
        assert!(
            result
                .requests
                .iter()
                .all(|request| request.state == RequestWorkState::Succeeded)
        );
    }

    #[test]
    fn coordinator_keeps_later_ready_request_behind_earlier_pending_scope_request() {
        let project = project();
        let (node_registry, kernel_registry) =
            registries_with_sink_scope(StateScope::PerNode);
        let execution_plan = plan(&project, &node_registry);
        let bound = bind_execution_plan(
            execution_plan.clone(),
            &project,
            &node_registry,
            &kernel_registry,
            "cpu.reference",
            &HashMap::new(),
        )
        .unwrap();

        let first = at_request();
        let second = EvaluationRequest::At {
            time: MediaTime {
                ticks: 2,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        };
        let output_requests =
            BTreeMap::from([("result".to_owned(), vec![first.clone(), second.clone()])]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &output_requests, expansion_limits())
                .unwrap();
        let mut graph =
            RequestWorkGraph::new(&execution_plan, &expansion, execution_limits()).unwrap();

        let second_source = graph
            .admit_next_where(|item| {
                item.key.node_id == "source" && item.key.request.request == second
            })
            .unwrap()
            .unwrap();
        graph.complete(second_source.index).unwrap();

        let first_sink = graph
            .items()
            .iter()
            .find(|item| {
                item.key.node_id == "sink" && item.key.request.request == first
            })
            .unwrap()
            .key
            .clone();
        let second_sink = graph
            .items()
            .iter()
            .find(|item| {
                item.key.node_id == "sink" && item.key.request.request == second
            })
            .unwrap()
            .key
            .clone();
        assert_eq!(
            graph
                .items()
                .iter()
                .find(|item| item.key == second_sink)
                .unwrap()
                .state,
            RequestWorkState::Ready
        );

        let earliest = crate::execution::earliest_unfinished_scope_requests(&bound, &graph);
        let executor = bound.executor("sink").unwrap();
        let scope = crate::resolve_kernel_state_scope_key(executor, &second_sink.request)
            .unwrap()
            .unwrap();

        assert_eq!(
            earliest.get(&("sink".to_owned(), scope)),
            Some(&first_sink)
        );
    }

    fn stream_request() -> EvaluationRequest {
        EvaluationRequest::Stream {
            start: Some(MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            }),
            end: Some(MediaTime {
                ticks: 30,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            }),
            max_items: NonZeroUsize::new(1).unwrap(),
        }
    }

    #[test]
    fn cpu_coordinator_commits_explicit_stateful_stream_cursor() {
        let project = project();
        let (execution_plan, bound) = bound_test_plan_with_scope(&project, StateScope::PerStream);
        let output_requests = BTreeMap::from([("result".to_owned(), vec![stream_request()])]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &output_requests, expansion_limits())
                .unwrap();

        let result =
            block_on(CpuExecutionCoordinator::new(&bound, expansion, execution_limits()).unwrap());

        assert!(result.diagnostics.is_empty());
        assert_eq!(result.root_outputs.len(), 1);
        assert!(
            result
                .requests
                .iter()
                .all(|request| request.state == RequestWorkState::Succeeded)
        );
    }

    #[test]
    fn cpu_coordinator_cancels_unstarted_requests_without_admitting_work() {
        let project = project();
        let (execution_plan, bound) = bound_test_plan(&project);
        let output_requests = BTreeMap::from([("result".to_owned(), vec![at_request()])]);
        let expansion =
            expand_execution_request_graph(&execution_plan, &output_requests, expansion_limits())
                .unwrap();
        let coordinator =
            CpuExecutionCoordinator::new(&bound, expansion, execution_limits()).unwrap();
        let cancellation = coordinator.cancellation_token();
        cancellation.cancel();

        let result = block_on(coordinator);

        assert!(result.cancelled);
        assert!(result.root_outputs.is_empty());
        assert!(
            result
                .requests
                .iter()
                .all(|request| request.state == RequestWorkState::Cancelled)
        );
    }

    #[test]
    fn binds_every_planned_node_to_its_exact_kernel() {
        let project = project();
        let (node_registry, kernel_registry) = registries(true);
        let execution_plan = plan(&project, &node_registry);

        let bound = bind_execution_plan(
            execution_plan,
            &project,
            &node_registry,
            &kernel_registry,
            "cpu.reference",
            &HashMap::new(),
        )
        .unwrap();

        assert_eq!(bound.plan().nodes.len(), 2);
        assert!(bound.executor("source").is_some());
        assert!(bound.executor("sink").is_some());
        assert!(bound.executor("missing").is_none());
    }

    #[test]
    fn rejects_a_plan_whose_topology_no_longer_matches_the_project() {
        let project = project();
        let (node_registry, kernel_registry) = registries(true);
        let mut execution_plan = plan(&project, &node_registry);
        execution_plan.outputs[0].id = "renamed".to_owned();

        assert_eq!(
            bind_execution_plan(
                execution_plan,
                &project,
                &node_registry,
                &kernel_registry,
                "cpu.reference",
                &HashMap::new(),
            )
            .err()
            .unwrap()
            .code,
            "execution_plan_project_mismatch"
        );
    }

    #[test]
    fn rejects_inconsistent_resource_aggregates() {
        let project = project();
        let (node_registry, kernel_registry) = registries(true);
        let mut execution_plan = plan(&project, &node_registry);
        execution_plan.estimated_memory_bytes = 1;

        assert_eq!(
            bind_execution_plan(
                execution_plan,
                &project,
                &node_registry,
                &kernel_registry,
                "cpu.reference",
                &HashMap::new(),
            )
            .err()
            .unwrap()
            .code,
            "invalid_execution_plan_resources"
        );
    }

    #[test]
    fn reports_missing_backend_kernel_with_node_context() {
        let project = project();
        let (node_registry, kernel_registry) = registries(false);
        let execution_plan = plan(&project, &node_registry);

        let error = bind_execution_plan(
            execution_plan,
            &project,
            &node_registry,
            &kernel_registry,
            "cpu.reference",
            &HashMap::new(),
        )
        .err()
        .unwrap();
        assert_eq!(error.code, "missing_backend_kernel");
        assert_eq!(error.node_id.as_deref(), Some("sink"));
    }
}
