use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    num::{NonZeroU16, NonZeroUsize},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

use aevum_core::{
    Connection, Graph, Node, NodeRegistry, Output, PROJECT_FORMAT_VERSION, Project, Rational,
    plan_project,
};
use aevum_runtime::{
    AlphaMode, AudioBlock, AudioChannelLayout, AudioDescriptor, AudioSampleFormat, Buffer,
    CancellationToken, ColorEncoding, ColorPrimaries, ColorRange, ComponentFormat,
    CpuExecutionCoordinator, CpuExecutionLimits, CpuProcessLimits, CpuProcessResourceBudget,
    EvaluationRequest, ExecutionRequest, ExecutionService, ExecutionServiceLimits, ExecutionState,
    GeometryAttribute, GeometryBuffer, ImageDescriptor, ImageFrame, ImagePlane, KernelContext,
    KernelDescriptor, KernelError, KernelExecutor, KernelFactory, KernelFuture, KernelInputs,
    KernelInstance, KernelKey, KernelOutputs, KernelRegistry, KernelState, KernelStateScopeKey,
    MatrixCoefficients, MediaTime, MediaValue, PixelFormat, PrimitiveTopology,
    REFERENCE_BACKEND_ID, ReferenceKernelCatalog, RequestExpansionLimits, SchedulerSession,
    TransferFunction, bind_execution_plan, expand_execution_request_graph,
    reference_kernel_catalog,
};

fn block_on<F: Future>(future: F) -> F::Output {
    let mut context = Context::from_waker(Waker::noop());
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

fn catalog() -> ReferenceKernelCatalog {
    reference_kernel_catalog().expect("reference catalog definitions must be valid")
}

fn executor(
    catalog: &ReferenceKernelCatalog,
    kind: &str,
    node_id: &str,
    parameters: serde_json::Map<String, serde_json::Value>,
) -> KernelExecutor {
    let definition = Arc::new(
        catalog
            .node_registry
            .inspect(kind, 1)
            .expect("reference node definition must exist")
            .clone(),
    );
    let factory = catalog
        .kernel_registry
        .resolve(
            &KernelKey {
                node_kind: kind.to_owned(),
                node_definition_version: 1,
            },
            REFERENCE_BACKEND_ID,
            &HashMap::new(),
        )
        .expect("reference kernel must resolve");
    KernelExecutor::new(factory, definition, node_id, Arc::new(parameters))
        .expect("reference executor must bind")
}

struct FailingKernelFactory {
    descriptor: KernelDescriptor,
}

impl KernelFactory for FailingKernelFactory {
    fn descriptor(&self) -> &KernelDescriptor {
        &self.descriptor
    }

    fn create_instance(
        &self,
        _node_id: &str,
        _parameters: Arc<serde_json::Map<String, serde_json::Value>>,
    ) -> Result<Box<dyn KernelInstance>, KernelError> {
        Ok(Box::new(FailingKernel))
    }
}

struct PendingKernelFactory {
    descriptor: KernelDescriptor,
}

impl KernelFactory for PendingKernelFactory {
    fn descriptor(&self) -> &KernelDescriptor {
        &self.descriptor
    }

    fn create_instance(
        &self,
        _node_id: &str,
        _parameters: Arc<serde_json::Map<String, serde_json::Value>>,
    ) -> Result<Box<dyn KernelInstance>, KernelError> {
        Ok(Box::new(PendingKernel))
    }
}

struct PendingKernel;

impl KernelInstance for PendingKernel {
    fn execute<'a>(
        &'a self,
        _context: KernelContext,
        _inputs: KernelInputs,
        _state: Option<&'a Mutex<Box<dyn KernelState>>>,
    ) -> KernelFuture<'a> {
        Box::pin(std::future::pending::<Result<KernelOutputs, KernelError>>())
    }
}

struct FailingKernel;

impl KernelInstance for FailingKernel {
    fn execute<'a>(
        &'a self,
        _context: KernelContext,
        _inputs: KernelInputs,
        _state: Option<&'a Mutex<Box<dyn KernelState>>>,
    ) -> KernelFuture<'a> {
        Box::pin(async {
            Err(KernelError::new(
                "test_kernel_failure",
                "The test kernel deliberately fails during execution.",
            ))
        })
    }
}

fn cpu_view(bytes: Vec<u8>) -> aevum_runtime::BufferView {
    let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
    buffer.view(0, buffer.byte_len()).unwrap()
}

fn at_request() -> EvaluationRequest {
    at_request_at(10)
}

fn at_request_at(ticks: i64) -> EvaluationRequest {
    EvaluationRequest::At {
        time: MediaTime {
            ticks,
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
        },
    }
}

fn run_stateful_counter(
    executor: &KernelExecutor,
    session: &mut SchedulerSession,
    request: EvaluationRequest,
    cancellation: CancellationToken,
) -> Result<String, KernelError> {
    let scope_key = KernelStateScopeKey::Node;
    let project_timebase = Rational {
        numerator: 30,
        denominator: 1,
    };
    let ticket =
        session.begin_stateful_request(executor, scope_key.clone(), &request, &project_timebase)?;
    let mut state = session.execution_lease_for_request(executor, &ticket)?;
    let execution = block_on(executor.execute(
        request,
        BTreeMap::new(),
        Some(&mut state),
        Some(&scope_key),
        cancellation,
    ));
    drop(state);

    match execution {
        Ok(outputs) => {
            let value = match outputs.get("value").and_then(|values| values.first()) {
                Some(MediaValue::Text(value)) => value.clone(),
                _ => {
                    session.abort_stateful_request(&ticket)?;
                    return Err(KernelError::new(
                        "reference_stateful_counter_output_invalid",
                        "The stateful counter did not return its declared text output.",
                    ));
                }
            };
            session.commit_stateful_request(&ticket, None)?;
            Ok(value)
        }
        Err(error) => {
            session.abort_stateful_request(&ticket)?;
            Err(error)
        }
    }
}

fn execution_limits() -> CpuExecutionLimits {
    CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(4).unwrap(),
        max_cpu_threads: NonZeroU16::new(4).unwrap(),
        max_memory_bytes: 1024 * 1024,
    }
}

fn expansion_limits() -> RequestExpansionLimits {
    RequestExpansionLimits {
        max_items_per_upstream_request: NonZeroUsize::new(8).unwrap(),
        max_requests_per_node: NonZeroUsize::new(8).unwrap(),
        max_total_requests: NonZeroUsize::new(32).unwrap(),
    }
}

fn service_request() -> ExecutionRequest {
    ExecutionRequest {
        requested_outputs: BTreeMap::from([("result".to_owned(), vec![at_request()])]),
        expansion_limits: expansion_limits(),
        execution_limits: execution_limits(),
    }
}

#[test]
fn reference_catalog_exposes_complete_deterministic_contracts() {
    let catalog = catalog();
    let definitions = catalog.node_registry.definitions().collect::<Vec<_>>();
    assert_eq!(definitions.len(), 10);
    for definition in definitions {
        let factory = catalog
            .kernel_registry
            .resolve(
                &KernelKey {
                    node_kind: definition.kind.clone(),
                    node_definition_version: definition.version,
                },
                REFERENCE_BACKEND_ID,
                &HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            factory.descriptor().determinism,
            aevum_runtime::KernelDeterminism::Deterministic
        );
        assert_eq!(factory.descriptor().backend_id, REFERENCE_BACKEND_ID);
    }
}

#[test]
fn reference_text_source_and_sink_execute_through_the_cpu_coordinator() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-text-graph".to_owned(),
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
                        serde_json::json!("agent-ready"),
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
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let expansion = expand_execution_request_graph(
        &plan,
        &BTreeMap::from([("result".to_owned(), vec![at_request()])]),
        expansion_limits(),
    )
    .unwrap();
    let result =
        block_on(CpuExecutionCoordinator::new(&bound, expansion, execution_limits()).unwrap());

    assert!(!result.cancelled);
    assert!(result.diagnostics.is_empty());
    assert_eq!(result.root_outputs.len(), 1);
    assert!(matches!(
        result.root_outputs[0].values.as_slice(),
        [MediaValue::Text(value)] if value == "agent-ready"
    ));
    assert!(
        result
            .requests
            .iter()
            .all(|request| { request.state == aevum_runtime::RequestWorkState::Succeeded })
    );
}

#[test]
fn coordinator_rejects_dynamic_text_estimate_above_local_budget_before_admission() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-dynamic-local-budget".to_owned(),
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
                        serde_json::json!("x".repeat(1024)),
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
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let expansion = expand_execution_request_graph(
        &plan,
        &BTreeMap::from([("result".to_owned(), vec![at_request()])]),
        expansion_limits(),
    )
    .unwrap();
    let limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 512,
    };

    let result = block_on(CpuExecutionCoordinator::new(&bound, expansion, limits).unwrap());

    assert!(!result.cancelled);
    assert_eq!(result.diagnostics.len(), 1);
    assert_eq!(result.diagnostics[0].code, "cpu_resource_request_exceeds_limit");
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "source")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Failed
    );
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "sink")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Blocked
    );
    assert!(result.root_outputs.is_empty());
}

#[test]
fn coordinator_rejects_dynamic_text_estimate_above_process_budget_without_waiting() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-dynamic-process-budget".to_owned(),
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
                        serde_json::json!("x".repeat(1024)),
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
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let expansion = expand_execution_request_graph(
        &plan,
        &BTreeMap::from([("result".to_owned(), vec![at_request()])]),
        expansion_limits(),
    )
    .unwrap();
    let process_budget = CpuProcessResourceBudget::new(CpuProcessLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 512,
        max_registered_executions: NonZeroUsize::new(2).unwrap(),
    });
    let limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 2048,
    };

    let result = block_on(
        CpuExecutionCoordinator::new_with_process_budget(
            &bound,
            expansion,
            limits,
            process_budget.clone(),
        )
        .unwrap(),
    );

    assert!(!result.cancelled);
    assert_eq!(result.diagnostics.len(), 1);
    assert_eq!(
        result.diagnostics[0].code,
        "process_resource_request_exceeds_budget"
    );
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "source")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Failed
    );
    let snapshot = process_budget.snapshot();
    assert_eq!(snapshot.waiting_executions, 0);
    assert_eq!(snapshot.reserved.in_flight, 0);
    assert_eq!(snapshot.reserved.cpu_threads, 0);
    assert_eq!(snapshot.reserved.memory_bytes, 0);
    assert_eq!(snapshot.registered_executions, 0);
}

#[test]
fn process_budget_reserves_and_releases_dynamic_text_working_sets() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-dynamic-process-success".to_owned(),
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
                        serde_json::json!("agent"),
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
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let expansion = expand_execution_request_graph(
        &plan,
        &BTreeMap::from([("result".to_owned(), vec![at_request()])]),
        expansion_limits(),
    )
    .unwrap();
    let process_budget = CpuProcessResourceBudget::new(CpuProcessLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 1024,
        max_registered_executions: NonZeroUsize::new(2).unwrap(),
    });
    let limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 2048,
    };

    let result = block_on(
        CpuExecutionCoordinator::new_with_process_budget(
            &bound,
            expansion,
            limits,
            process_budget.clone(),
        )
        .unwrap(),
    );

    assert!(result.diagnostics.is_empty());
    assert!(
        result
            .requests
            .iter()
            .all(|status| status.state == aevum_runtime::RequestWorkState::Succeeded)
    );
    let snapshot = process_budget.snapshot();
    assert_eq!(snapshot.waiting_executions, 0);
    assert_eq!(snapshot.reserved.in_flight, 0);
    assert_eq!(snapshot.reserved.cpu_threads, 0);
    assert_eq!(snapshot.reserved.memory_bytes, 0);
    assert_eq!(snapshot.registered_executions, 0);
}

#[test]
fn coordinator_rejects_audio_source_when_frame_scaled_working_set_exceeds_local_budget() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-dynamic-audio-budget".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![
                Node {
                    id: "source".to_owned(),
                    kind: "reference.audio_source".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
                Node {
                    id: "gain".to_owned(),
                    kind: "reference.audio_gain".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::from_iter([(
                        "gain".to_owned(),
                        serde_json::json!(0.5),
                    )]),
                },
                Node {
                    id: "sink".to_owned(),
                    kind: "reference.audio_sink".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
            ],
            connections: vec![
                Connection {
                    from_node: "source".to_owned(),
                    from_port: "audio".to_owned(),
                    to_node: "gain".to_owned(),
                    to_port: "audio".to_owned(),
                },
                Connection {
                    from_node: "gain".to_owned(),
                    from_port: "audio".to_owned(),
                    to_node: "sink".to_owned(),
                    to_port: "audio".to_owned(),
                },
            ],
            outputs: vec![Output {
                id: "result".to_owned(),
                node: "sink".to_owned(),
                port: "audio".to_owned(),
            }],
        },
    };
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let request = EvaluationRequest::AudioSamples {
        timestamp: MediaTime {
            ticks: 0,
            timebase: Rational {
                numerator: 48_000,
                denominator: 1,
            },
        },
        sample_rate: 48_000,
        frames: 1024,
    };
    let expansion = expand_execution_request_graph(
        &plan,
        &BTreeMap::from([("result".to_owned(), vec![request])]),
        expansion_limits(),
    )
    .unwrap();
    let limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(2).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 8 * 1024,
    };

    let result = block_on(CpuExecutionCoordinator::new(&bound, expansion, limits).unwrap());

    assert!(!result.cancelled);
    assert_eq!(result.diagnostics.len(), 1);
    assert_eq!(result.diagnostics[0].code, "cpu_resource_request_exceeds_limit");
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "source")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Failed
    );
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "gain")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Blocked
    );
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "sink")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Blocked
    );
    assert!(result.root_outputs.is_empty());
}

#[test]
fn coordinator_rejects_geometry_transform_after_source_commit_when_dynamic_peak_exceeds_limit() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-dynamic-geometry-budget".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![
                Node {
                    id: "source".to_owned(),
                    kind: "reference.geometry_source".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
                Node {
                    id: "translate".to_owned(),
                    kind: "reference.geometry_translate".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::from_iter([(
                        "offset".to_owned(),
                        serde_json::json!([1.0, -2.0, 0.5]),
                    )]),
                },
                Node {
                    id: "sink".to_owned(),
                    kind: "reference.geometry_sink".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
            ],
            connections: vec![
                Connection {
                    from_node: "source".to_owned(),
                    from_port: "geometry".to_owned(),
                    to_node: "translate".to_owned(),
                    to_port: "geometry".to_owned(),
                },
                Connection {
                    from_node: "translate".to_owned(),
                    from_port: "geometry".to_owned(),
                    to_node: "sink".to_owned(),
                    to_port: "geometry".to_owned(),
                },
            ],
            outputs: vec![Output {
                id: "result".to_owned(),
                node: "sink".to_owned(),
                port: "geometry".to_owned(),
            }],
        },
    };
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let expansion = expand_execution_request_graph(
        &plan,
        &BTreeMap::from([("result".to_owned(), vec![at_request()])]),
        expansion_limits(),
    )
    .unwrap();
    let limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 600,
    };

    let result = block_on(CpuExecutionCoordinator::new(&bound, expansion, limits).unwrap());

    assert!(!result.cancelled);
    assert_eq!(result.diagnostics.len(), 1);
    assert_eq!(result.diagnostics[0].code, "cpu_resource_request_exceeds_limit");
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "source")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Succeeded
    );
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "translate")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Failed
    );
    assert_eq!(
        result
            .requests
            .iter()
            .find(|status| status.key.node_id == "sink")
            .unwrap()
            .state,
        aevum_runtime::RequestWorkState::Blocked
    );
    assert!(result.root_outputs.is_empty());
}

fn mixed_media_project(audio_gain: f64) -> Project {
    Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-mixed-media-graph".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![
                Node {
                    id: "image_source".to_owned(),
                    kind: "reference.image_source".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
                Node {
                    id: "image_invert".to_owned(),
                    kind: "reference.image_invert".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
                Node {
                    id: "audio_source".to_owned(),
                    kind: "reference.audio_source".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
                Node {
                    id: "audio_gain".to_owned(),
                    kind: "reference.audio_gain".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::from_iter([(
                        "gain".to_owned(),
                        serde_json::json!(audio_gain),
                    )]),
                },
                Node {
                    id: "geometry_source".to_owned(),
                    kind: "reference.geometry_source".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
                Node {
                    id: "geometry_translate".to_owned(),
                    kind: "reference.geometry_translate".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::from_iter([(
                        "offset".to_owned(),
                        serde_json::json!([1.0, -2.0, 0.5]),
                    )]),
                },
            ],
            connections: vec![
                Connection {
                    from_node: "image_source".to_owned(),
                    from_port: "image".to_owned(),
                    to_node: "image_invert".to_owned(),
                    to_port: "image".to_owned(),
                },
                Connection {
                    from_node: "audio_source".to_owned(),
                    from_port: "audio".to_owned(),
                    to_node: "audio_gain".to_owned(),
                    to_port: "audio".to_owned(),
                },
                Connection {
                    from_node: "geometry_source".to_owned(),
                    from_port: "geometry".to_owned(),
                    to_node: "geometry_translate".to_owned(),
                    to_port: "geometry".to_owned(),
                },
            ],
            outputs: vec![
                Output {
                    id: "image_output".to_owned(),
                    node: "image_invert".to_owned(),
                    port: "image".to_owned(),
                },
                Output {
                    id: "audio_output".to_owned(),
                    node: "audio_gain".to_owned(),
                    port: "audio".to_owned(),
                },
                Output {
                    id: "geometry_output".to_owned(),
                    node: "geometry_translate".to_owned(),
                    port: "geometry".to_owned(),
                },
            ],
        },
    }
}

fn execute_mixed_media_project(audio_gain: f64) -> aevum_runtime::CpuExecutionResult {
    let catalog = catalog();
    let project = mixed_media_project(audio_gain);
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let audio_timestamp = MediaTime {
        ticks: 0,
        timebase: Rational {
            numerator: 48_000,
            denominator: 1,
        },
    };
    let requests = BTreeMap::from([
        ("image_output".to_owned(), vec![at_request()]),
        (
            "audio_output".to_owned(),
            vec![EvaluationRequest::AudioSamples {
                timestamp: audio_timestamp,
                sample_rate: 48_000,
                frames: 8,
            }],
        ),
        ("geometry_output".to_owned(), vec![at_request()]),
    ]);
    let expansion = expand_execution_request_graph(&plan, &requests, expansion_limits()).unwrap();
    let limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(4).unwrap(),
        max_cpu_threads: NonZeroU16::new(4).unwrap(),
        max_memory_bytes: 4_096,
    };
    block_on(CpuExecutionCoordinator::new(&bound, expansion, limits).unwrap())
}

fn mixed_output<'a>(
    result: &'a aevum_runtime::CpuExecutionResult,
    output_id: &str,
) -> &'a MediaValue {
    let output = result
        .root_outputs
        .iter()
        .find(|output| output.output_id == output_id)
        .expect("mixed-media root output must exist");
    assert_eq!(output.values.len(), 1);
    &output.values[0]
}

#[test]
fn mixed_media_graph_executes_typed_branches_independently() {
    let first = execute_mixed_media_project(0.5);
    let changed_audio = execute_mixed_media_project(0.25);

    for result in [&first, &changed_audio] {
        assert!(!result.cancelled);
        assert!(
            result.diagnostics.is_empty(),
            "coordinator diagnostics: {:#?}; request states: {:#?}",
            result.diagnostics,
            result.requests
        );
        assert_eq!(result.root_outputs.len(), 3);
        assert!(
            result
                .requests
                .iter()
                .all(|request| { request.state == aevum_runtime::RequestWorkState::Succeeded })
        );
    }

    let MediaValue::Image(first_image) = mixed_output(&first, "image_output") else {
        panic!("image branch must return an image");
    };
    let MediaValue::Image(changed_image) = mixed_output(&changed_audio, "image_output") else {
        panic!("image branch must return an image");
    };
    assert_eq!(first_image.descriptor(), changed_image.descriptor());
    assert_eq!(
        first_image.planes()[0].buffer.cpu_bytes(),
        changed_image.planes()[0].buffer.cpu_bytes()
    );
    assert_eq!(first_image.descriptor().width, 4);
    assert_eq!(first_image.descriptor().height, 4);
    assert_eq!(
        &first_image.planes()[0].buffer.cpu_bytes().unwrap()[..4],
        &[242, 181, 120, 196]
    );

    let MediaValue::AudioBlock(first_audio) = mixed_output(&first, "audio_output") else {
        panic!("audio branch must return an audio block");
    };
    let MediaValue::AudioBlock(changed_audio_block) = mixed_output(&changed_audio, "audio_output")
    else {
        panic!("audio branch must return an audio block");
    };
    assert_eq!(first_audio.frames(), 8);
    assert_eq!(first_audio.descriptor().sample_rate, 48_000);
    assert_ne!(
        first_audio.planes()[0].cpu_bytes(),
        changed_audio_block.planes()[0].cpu_bytes()
    );
    let audio_samples = first_audio.planes()[0]
        .cpu_bytes()
        .unwrap()
        .chunks_exact(4)
        .take(4)
        .map(|bytes| f32::from_le_bytes(bytes.try_into().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(audio_samples, [0.125, -0.25, 0.75, -1.0]);

    let MediaValue::Geometry(first_geometry) = mixed_output(&first, "geometry_output") else {
        panic!("geometry branch must return geometry");
    };
    let MediaValue::Geometry(changed_geometry) = mixed_output(&changed_audio, "geometry_output")
    else {
        panic!("geometry branch must return geometry");
    };
    assert_eq!(first_geometry.vertex_count(), 4);
    let first_positions = first_geometry
        .attributes()
        .iter()
        .find(|attribute| attribute.semantic == aevum_runtime::AttributeSemantic::Position)
        .unwrap()
        .buffer
        .cpu_bytes();
    let changed_positions = changed_geometry
        .attributes()
        .iter()
        .find(|attribute| attribute.semantic == aevum_runtime::AttributeSemantic::Position)
        .unwrap()
        .buffer
        .cpu_bytes();
    let first_colors = first_geometry
        .attributes()
        .iter()
        .find(|attribute| attribute.semantic == aevum_runtime::AttributeSemantic::Color(0))
        .unwrap()
        .buffer
        .cpu_bytes();
    let changed_colors = changed_geometry
        .attributes()
        .iter()
        .find(|attribute| attribute.semantic == aevum_runtime::AttributeSemantic::Color(0))
        .unwrap()
        .buffer
        .cpu_bytes();
    assert_eq!(first_positions, changed_positions);
    assert_eq!(first_colors, changed_colors);
    let first_position = first_positions.unwrap();
    let translated = first_position
        .chunks_exact(4)
        .take(3)
        .map(|bytes| f32::from_le_bytes(bytes.try_into().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(translated, [1.0, -2.0, 0.5]);
}

#[test]
fn mixed_media_graph_rejects_cross_domain_connections_during_planning() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-cross-domain-connection".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![
                Node {
                    id: "image_source".to_owned(),
                    kind: "reference.image_source".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
                Node {
                    id: "audio_gain".to_owned(),
                    kind: "reference.audio_gain".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::from_iter([(
                        "gain".to_owned(),
                        serde_json::json!(0.5),
                    )]),
                },
            ],
            connections: vec![Connection {
                from_node: "image_source".to_owned(),
                from_port: "image".to_owned(),
                to_node: "audio_gain".to_owned(),
                to_port: "audio".to_owned(),
            }],
            outputs: vec![Output {
                id: "audio_output".to_owned(),
                node: "audio_gain".to_owned(),
                port: "audio".to_owned(),
            }],
        },
    };
    let result = plan_project(&project, &catalog.node_registry, &HashMap::new());
    assert!(result.plan.is_none());
    assert!(!result.issues.is_empty());
}

#[test]
fn image_inversion_preserves_alpha_and_layout() {
    let catalog = catalog();
    let executor = executor(
        &catalog,
        "reference.image_invert",
        "invert",
        serde_json::Map::new(),
    );
    let image = ImageFrame::new(
        ImageDescriptor {
            width: 1,
            height: 1,
            pixel_format: PixelFormat::Rgba8,
            color: ColorEncoding {
                primaries: ColorPrimaries::Bt709,
                transfer: TransferFunction::Srgb,
                matrix: MatrixCoefficients::Identity,
                range: ColorRange::Full,
            },
            alpha_mode: AlphaMode::Straight,
        },
        vec![ImagePlane {
            buffer: cpu_view(vec![10, 20, 30, 40, 99, 98, 97, 96]),
            width: 1,
            height: 1,
            row_stride: 8,
            pixel_stride: 4,
        }],
    )
    .unwrap();

    let outputs = block_on(executor.execute(
        at_request(),
        BTreeMap::from([("image".to_owned(), vec![MediaValue::Image(image)])]),
        None,
        None,
        CancellationToken::new(),
    ))
    .unwrap();
    let MediaValue::Image(output) = &outputs["image"][0] else {
        panic!("image kernel must return an image");
    };
    assert_eq!(output.descriptor().pixel_format, PixelFormat::Rgba8);
    assert_eq!(
        output.planes()[0].buffer.cpu_bytes(),
        Some(&[245, 235, 225, 40, 99, 98, 97, 96][..])
    );
}

#[test]
fn audio_gain_preserves_format_and_applies_unclipped_linear_scaling() {
    let catalog = catalog();
    let executor = executor(
        &catalog,
        "reference.audio_gain",
        "gain",
        serde_json::Map::from_iter([("gain".to_owned(), serde_json::json!(2.0))]),
    );
    let samples = [0.25_f32, -0.5, 1.5, -2.0];
    let bytes = samples
        .into_iter()
        .flat_map(f32::to_le_bytes)
        .collect::<Vec<_>>();
    let audio = AudioBlock::new(
        AudioDescriptor {
            sample_rate: 48_000,
            channel_layout: AudioChannelLayout::Stereo,
            sample_format: AudioSampleFormat::F32,
            interleaved: true,
        },
        2,
        MediaTime {
            ticks: 0,
            timebase: Rational {
                numerator: 48_000,
                denominator: 1,
            },
        },
        vec![cpu_view(bytes)],
    )
    .unwrap();

    let outputs = block_on(executor.execute(
        EvaluationRequest::AudioSamples {
            timestamp: MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 48_000,
                    denominator: 1,
                },
            },
            sample_rate: 48_000,
            frames: 2,
        },
        BTreeMap::from([("audio".to_owned(), vec![MediaValue::AudioBlock(audio)])]),
        None,
        None,
        CancellationToken::new(),
    ))
    .unwrap();
    let MediaValue::AudioBlock(output) = &outputs["audio"][0] else {
        panic!("audio kernel must return an audio block");
    };
    let bytes = output.planes()[0].cpu_bytes().unwrap();
    let values = bytes
        .chunks_exact(4)
        .map(|sample| f32::from_le_bytes(sample.try_into().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(values, vec![0.5, -1.0, 3.0, -4.0]);
    assert_eq!(output.descriptor().sample_rate, 48_000);
    assert_eq!(
        output.descriptor().channel_layout,
        AudioChannelLayout::Stereo
    );
}

#[test]
fn audio_gain_rejects_a_block_that_does_not_match_its_request() {
    let catalog = catalog();
    let executor = executor(
        &catalog,
        "reference.audio_gain",
        "mismatched_gain",
        serde_json::Map::from_iter([("gain".to_owned(), serde_json::json!(1.0))]),
    );
    let timestamp = MediaTime {
        ticks: 0,
        timebase: Rational {
            numerator: 48_000,
            denominator: 1,
        },
    };
    let audio = AudioBlock::new(
        AudioDescriptor {
            sample_rate: 48_000,
            channel_layout: AudioChannelLayout::Mono,
            sample_format: AudioSampleFormat::F32,
            interleaved: true,
        },
        1,
        timestamp.clone(),
        vec![cpu_view(0.25_f32.to_le_bytes().to_vec())],
    )
    .unwrap();

    let result = block_on(executor.execute(
        EvaluationRequest::AudioSamples {
            timestamp,
            sample_rate: 48_000,
            frames: 2,
        },
        BTreeMap::from([("audio".to_owned(), vec![MediaValue::AudioBlock(audio)])]),
        None,
        None,
        CancellationToken::new(),
    ));

    assert!(matches!(
        result,
        Err(error) if error.code == "reference_audio_request_mismatch"
    ));
}

#[test]
fn audio_gain_preserves_planar_channel_layout() {
    let catalog = catalog();
    let executor = executor(
        &catalog,
        "reference.audio_gain",
        "planar_gain",
        serde_json::Map::from_iter([("gain".to_owned(), serde_json::json!(0.5))]),
    );
    let timestamp = MediaTime {
        ticks: 0,
        timebase: Rational {
            numerator: 48_000,
            denominator: 1,
        },
    };
    let audio = AudioBlock::new(
        AudioDescriptor {
            sample_rate: 48_000,
            channel_layout: AudioChannelLayout::Stereo,
            sample_format: AudioSampleFormat::F32,
            interleaved: false,
        },
        2,
        timestamp.clone(),
        vec![
            cpu_view(
                [0.25_f32, -0.5]
                    .into_iter()
                    .flat_map(f32::to_le_bytes)
                    .collect(),
            ),
            cpu_view(
                [1.0_f32, -1.5]
                    .into_iter()
                    .flat_map(f32::to_le_bytes)
                    .collect(),
            ),
        ],
    )
    .unwrap();

    let outputs = block_on(executor.execute(
        EvaluationRequest::AudioSamples {
            timestamp,
            sample_rate: 48_000,
            frames: 2,
        },
        BTreeMap::from([("audio".to_owned(), vec![MediaValue::AudioBlock(audio)])]),
        None,
        None,
        CancellationToken::new(),
    ))
    .unwrap();
    let MediaValue::AudioBlock(output) = &outputs["audio"][0] else {
        panic!("audio kernel must return an audio block");
    };
    assert!(!output.descriptor().interleaved);
    assert_eq!(output.planes().len(), 2);
    for (plane, expected) in output
        .planes()
        .iter()
        .zip([[0.125_f32, -0.25], [0.5, -0.75]])
    {
        let values = plane
            .cpu_bytes()
            .unwrap()
            .chunks_exact(4)
            .map(|sample| f32::from_le_bytes(sample.try_into().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(values, expected.to_vec());
    }
}

#[test]
fn geometry_translation_changes_only_position_components() {
    let catalog = catalog();
    let executor = executor(
        &catalog,
        "reference.geometry_translate",
        "translate",
        serde_json::Map::from_iter([("offset".to_owned(), serde_json::json!([1.0, 0.0, 0.0]))]),
    );
    let positions = [1.0_f32, 2.0, 3.0, 0.5, 4.0, 5.0, 6.0, 1.0]
        .into_iter()
        .flat_map(f32::to_le_bytes)
        .collect::<Vec<_>>();
    let colors = cpu_view(vec![10, 20, 30, 40, 50, 60, 70, 80]);
    let geometry = GeometryBuffer::new(
        PrimitiveTopology::Points,
        2,
        vec![
            GeometryAttribute {
                semantic: aevum_runtime::AttributeSemantic::Position,
                components: 4,
                format: ComponentFormat::F32,
                offset: 0,
                stride: 16,
                buffer: cpu_view(positions),
            },
            GeometryAttribute {
                semantic: aevum_runtime::AttributeSemantic::Color(0),
                components: 4,
                format: ComponentFormat::U8,
                offset: 0,
                stride: 4,
                buffer: colors,
            },
        ],
        None,
    )
    .unwrap();

    let outputs = block_on(executor.execute(
        at_request(),
        BTreeMap::from([("geometry".to_owned(), vec![MediaValue::Geometry(geometry)])]),
        None,
        None,
        CancellationToken::new(),
    ))
    .unwrap();
    let MediaValue::Geometry(output) = &outputs["geometry"][0] else {
        panic!("geometry kernel must return geometry");
    };
    let values = output.attributes()[0]
        .buffer
        .cpu_bytes()
        .unwrap()
        .chunks_exact(4)
        .map(|component| f32::from_le_bytes(component.try_into().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(values, vec![2.0, 2.0, 3.0, 0.5, 5.0, 5.0, 6.0, 1.0]);
    assert_eq!(
        output.attributes()[1].buffer.cpu_bytes(),
        Some(&[10, 20, 30, 40, 50, 60, 70, 80][..])
    );
}

#[test]
fn timecode_reports_the_exact_request_timestamp() {
    let catalog = catalog();
    let executor = executor(
        &catalog,
        "reference.timecode",
        "timecode",
        serde_json::Map::new(),
    );
    let outputs = block_on(executor.execute(
        at_request(),
        BTreeMap::new(),
        None,
        None,
        CancellationToken::new(),
    ))
    .unwrap();
    assert!(matches!(
        outputs["time"].as_slice(),
        [MediaValue::Text(value)] if value == "10@30/1"
    ));
}

#[test]
fn application_execution_service_exposes_committed_success_and_bounded_progress() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "service-text-graph".to_owned(),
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
                        serde_json::json!("service-result"),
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
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let mut no_work_request = service_request();
    no_work_request.requested_outputs.clear();
    let mut rejected_service = ExecutionService::new();
    assert_eq!(
        rejected_service
            .submit(&bound, no_work_request)
            .unwrap_err()
            .code,
        "execution_no_requests"
    );
    assert!(rejected_service.is_empty());

    let mut service = ExecutionService::with_limits(ExecutionServiceLimits {
        max_retained_executions: NonZeroUsize::new(1).unwrap(),
    });
    let request = service_request();
    let id = service.submit(&bound, request.clone()).unwrap();
    assert_eq!(
        service.submit(&bound, request).unwrap_err().code,
        "execution_registry_full"
    );
    let accepted = service.inspect(&id).unwrap();
    let accepted_json = serde_json::to_value(&accepted).unwrap();
    assert_eq!(accepted_json["state"], "accepted");
    assert_eq!(accepted_json["id"], id.as_str());
    assert_eq!(accepted.state, ExecutionState::Accepted);
    assert_eq!(accepted.progress.total, 2);
    assert_eq!(accepted.progress.pending, 1);
    assert_eq!(accepted.progress.ready, 1);
    assert_eq!(accepted.resources.in_flight, 0);
    assert_eq!(
        service.remove(&id).unwrap_err().code,
        "execution_not_terminal"
    );

    let result = block_on(std::future::poll_fn(|context| service.poll(&id, context)))
        .unwrap()
        .unwrap();

    let completed = service.inspect(&id).unwrap();
    assert_eq!(completed.state, ExecutionState::Succeeded);
    assert_eq!(completed.progress.succeeded, 2);
    assert_eq!(completed.progress.total, 2);
    assert_eq!(service.process_resources().reserved, Default::default());
    assert_eq!(service.process_resources().registered_executions, 0);
    assert!(!service.cancel(&id).unwrap());
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(
        service.poll(&id, &mut context),
        Poll::Ready(Ok(None))
    ));
    assert!(result.diagnostics.is_empty());
    assert!(matches!(
        result.root_outputs[0].values.as_slice(),
        [MediaValue::Text(value)] if value == "service-result"
    ));
    assert_eq!(service.len(), 1);
    service.remove(&id).unwrap();
    assert!(service.is_empty());
    assert_eq!(
        service.inspect(&id).unwrap_err().code,
        "execution_not_found"
    );
}

#[test]
fn application_execution_service_distinguishes_cancellation_from_failure() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "service-cancel-graph".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![Node {
                id: "source".to_owned(),
                kind: "reference.text_source".to_owned(),
                definition_version: 1,
                parameters: serde_json::Map::from_iter([(
                    "text".to_owned(),
                    serde_json::json!("cancelled"),
                )]),
            }],
            connections: Vec::new(),
            outputs: vec![Output {
                id: "result".to_owned(),
                node: "source".to_owned(),
                port: "text".to_owned(),
            }],
        },
    };
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let reference_factory = catalog
        .kernel_registry
        .resolve(
            &KernelKey {
                node_kind: "reference.text_source".to_owned(),
                node_definition_version: 1,
            },
            REFERENCE_BACKEND_ID,
            &HashMap::new(),
        )
        .unwrap();
    let mut kernel_registry = KernelRegistry::new();
    kernel_registry
        .register(Arc::new(PendingKernelFactory {
            descriptor: reference_factory.descriptor().clone(),
        }))
        .unwrap();
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let mut service = ExecutionService::new();
    let id = service.submit(&bound, service_request()).unwrap();
    assert_eq!(
        service.inspect(&id).unwrap().state,
        ExecutionState::Accepted
    );

    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(service.poll(&id, &mut context), Poll::Pending));
    assert_eq!(service.inspect(&id).unwrap().state, ExecutionState::Running);
    assert!(service.cancel(&id).unwrap());
    assert_eq!(
        service.inspect(&id).unwrap().state,
        ExecutionState::Cancelling
    );
    assert!(!service.cancel(&id).unwrap());

    let result = block_on(std::future::poll_fn(|context| service.poll(&id, context)))
        .unwrap()
        .unwrap();

    assert_eq!(
        service.inspect(&id).unwrap().state,
        ExecutionState::Cancelled
    );
    assert!(result.cancelled);
    service.remove(&id).unwrap();

    let id_before_poll = service.submit(&bound, service_request()).unwrap();
    assert_eq!(
        service.inspect(&id_before_poll).unwrap().state,
        ExecutionState::Accepted
    );
    assert!(service.cancel(&id_before_poll).unwrap());
    assert_eq!(
        service.inspect(&id_before_poll).unwrap().state,
        ExecutionState::Cancelling
    );
    let cancelled_before_start = block_on(std::future::poll_fn(|context| {
        service.poll(&id_before_poll, context)
    }))
    .unwrap()
    .unwrap();
    assert!(cancelled_before_start.cancelled);
    assert_eq!(
        service.inspect(&id_before_poll).unwrap().state,
        ExecutionState::Cancelled
    );
    assert!(!service.cancel(&id_before_poll).unwrap());
    service.remove(&id_before_poll).unwrap();
}

#[test]
fn application_execution_services_share_process_resource_admission() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "shared-process-budget".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![Node {
                id: "source".to_owned(),
                kind: "reference.text_source".to_owned(),
                definition_version: 1,
                parameters: serde_json::Map::from_iter([(
                    "text".to_owned(),
                    serde_json::json!("budgeted"),
                )]),
            }],
            connections: Vec::new(),
            outputs: vec![Output {
                id: "result".to_owned(),
                node: "source".to_owned(),
                port: "text".to_owned(),
            }],
        },
    };
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let reference_factory = catalog
        .kernel_registry
        .resolve(
            &KernelKey {
                node_kind: "reference.text_source".to_owned(),
                node_definition_version: 1,
            },
            REFERENCE_BACKEND_ID,
            &HashMap::new(),
        )
        .unwrap();
    let mut kernel_registry = KernelRegistry::new();
    kernel_registry
        .register(Arc::new(PendingKernelFactory {
            descriptor: reference_factory.descriptor().clone(),
        }))
        .unwrap();
    let bound = bind_execution_plan(
        plan,
        &project,
        &catalog.node_registry,
        &kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();

    let budget = CpuProcessResourceBudget::new(CpuProcessLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 1024,
        max_registered_executions: NonZeroUsize::new(3).unwrap(),
    });
    let mut first_service =
        ExecutionService::with_shared_budget(ExecutionServiceLimits::default(), budget.clone());
    let mut second_service =
        ExecutionService::with_shared_budget(ExecutionServiceLimits::default(), budget.clone());
    let mut third_service =
        ExecutionService::with_shared_budget(ExecutionServiceLimits::default(), budget.clone());
    let first_id = first_service.submit(&bound, service_request()).unwrap();
    let second_id = second_service.submit(&bound, service_request()).unwrap();
    let third_id = third_service.submit(&bound, service_request()).unwrap();
    let mut fourth_service =
        ExecutionService::with_shared_budget(ExecutionServiceLimits::default(), budget.clone());
    assert_eq!(
        fourth_service
            .submit(&bound, service_request())
            .unwrap_err()
            .code,
        "process_waiter_limit_exceeded"
    );
    assert!(fourth_service.is_empty());
    let mut context = Context::from_waker(Waker::noop());

    assert!(matches!(
        first_service.poll(&first_id, &mut context),
        Poll::Pending
    ));
    assert_eq!(budget.snapshot().reserved.in_flight, 1);
    assert!(matches!(
        second_service.poll(&second_id, &mut context),
        Poll::Pending
    ));
    assert_eq!(
        second_service.inspect(&second_id).unwrap().state,
        ExecutionState::WaitingForResources
    );
    assert_eq!(
        second_service.inspect(&second_id).unwrap().resources,
        Default::default()
    );
    assert!(matches!(
        third_service.poll(&third_id, &mut context),
        Poll::Pending
    ));
    assert_eq!(budget.snapshot().waiting_executions, 2);
    assert_eq!(budget.snapshot().reserved.in_flight, 1);

    assert!(second_service.cancel(&second_id).unwrap());
    assert_eq!(budget.snapshot().waiting_executions, 1);
    let second_result = block_on(std::future::poll_fn(|context| {
        second_service.poll(&second_id, context)
    }))
    .unwrap()
    .unwrap();
    assert!(second_result.cancelled);
    assert_eq!(budget.snapshot().waiting_executions, 1);

    assert!(first_service.cancel(&first_id).unwrap());
    let first_result = block_on(std::future::poll_fn(|context| {
        first_service.poll(&first_id, context)
    }))
    .unwrap()
    .unwrap();
    assert!(first_result.cancelled);
    assert_eq!(budget.snapshot().reserved, Default::default());
    assert_eq!(budget.snapshot().waiting_executions, 1);

    assert!(matches!(
        third_service.poll(&third_id, &mut context),
        Poll::Pending
    ));
    assert_eq!(
        third_service.inspect(&third_id).unwrap().state,
        ExecutionState::Running
    );
    assert_eq!(budget.snapshot().reserved.in_flight, 1);

    assert!(third_service.cancel(&third_id).unwrap());
    let third_result = block_on(std::future::poll_fn(|context| {
        third_service.poll(&third_id, context)
    }))
    .unwrap()
    .unwrap();
    assert!(third_result.cancelled);
    assert_eq!(budget.snapshot().reserved, Default::default());
    assert_eq!(budget.snapshot().waiting_executions, 0);
    assert_eq!(budget.snapshot().registered_executions, 0);
}

#[test]
fn process_contention_does_not_skip_the_first_locally_ready_request() {
    let catalog = catalog();
    let source_definition = catalog
        .node_registry
        .inspect("reference.text_source", 1)
        .unwrap()
        .clone();
    let source_factory = catalog
        .kernel_registry
        .resolve(
            &KernelKey {
                node_kind: "reference.text_source".to_owned(),
                node_definition_version: 1,
            },
            REFERENCE_BACKEND_ID,
            &HashMap::new(),
        )
        .unwrap();

    let mut node_registry = NodeRegistry::new();
    let mut kernel_registry = KernelRegistry::new();
    for (kind, cpu_threads, memory_bytes) in [
        ("test.holder", 2, 120),
        ("test.large", 2, 128),
        ("test.small", 1, 8),
    ] {
        let mut definition = source_definition.clone();
        definition.kind = kind.to_owned();
        definition.resources.cpu_threads = cpu_threads;
        definition.resources.memory_bytes = memory_bytes;
        node_registry.register(definition).unwrap();

        let mut descriptor = source_factory.descriptor().clone();
        descriptor.key.node_kind = kind.to_owned();
        kernel_registry
            .register(Arc::new(PendingKernelFactory { descriptor }))
            .unwrap();
    }

    let holder_project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "process-budget-holder".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![Node {
                id: "holder".to_owned(),
                kind: "test.holder".to_owned(),
                definition_version: 1,
                parameters: serde_json::Map::from_iter([(
                    "text".to_owned(),
                    serde_json::json!("holder"),
                )]),
            }],
            connections: Vec::new(),
            outputs: vec![Output {
                id: "holder-output".to_owned(),
                node: "holder".to_owned(),
                port: "text".to_owned(),
            }],
        },
    };
    let competitors_project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "process-budget-ready-order".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![
                Node {
                    id: "a-large".to_owned(),
                    kind: "test.large".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::from_iter([(
                        "text".to_owned(),
                        serde_json::json!("large"),
                    )]),
                },
                Node {
                    id: "b-small".to_owned(),
                    kind: "test.small".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::from_iter([(
                        "text".to_owned(),
                        serde_json::json!("small"),
                    )]),
                },
            ],
            connections: Vec::new(),
            outputs: vec![
                Output {
                    id: "a-large-output".to_owned(),
                    node: "a-large".to_owned(),
                    port: "text".to_owned(),
                },
                Output {
                    id: "b-small-output".to_owned(),
                    node: "b-small".to_owned(),
                    port: "text".to_owned(),
                },
            ],
        },
    };

    let holder_plan = plan_project(&holder_project, &node_registry, &HashMap::new())
        .plan
        .unwrap();
    let holder_bound = bind_execution_plan(
        holder_plan,
        &holder_project,
        &node_registry,
        &kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let competitors_plan = plan_project(&competitors_project, &node_registry, &HashMap::new())
        .plan
        .unwrap();
    let competitors_bound = bind_execution_plan(
        competitors_plan,
        &competitors_project,
        &node_registry,
        &kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();

    let budget = CpuProcessResourceBudget::new(CpuProcessLimits {
        max_in_flight: NonZeroUsize::new(2).unwrap(),
        max_cpu_threads: NonZeroU16::new(3).unwrap(),
        max_memory_bytes: 128,
        max_registered_executions: NonZeroUsize::new(2).unwrap(),
    });
    let mut holder_service =
        ExecutionService::with_shared_budget(ExecutionServiceLimits::default(), budget.clone());
    let mut competitors_service =
        ExecutionService::with_shared_budget(ExecutionServiceLimits::default(), budget.clone());

    let mut holder_request = service_request();
    holder_request.requested_outputs =
        BTreeMap::from([("holder-output".to_owned(), vec![at_request()])]);
    holder_request.execution_limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(2).unwrap(),
        max_memory_bytes: 120,
    };
    let holder_id = holder_service
        .submit(&holder_bound, holder_request)
        .unwrap();

    let mut competitors_request = service_request();
    competitors_request.requested_outputs = BTreeMap::from([
        ("a-large-output".to_owned(), vec![at_request()]),
        ("b-small-output".to_owned(), vec![at_request()]),
    ]);
    competitors_request.execution_limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(2).unwrap(),
        max_cpu_threads: NonZeroU16::new(3).unwrap(),
        max_memory_bytes: 128,
    };
    let expansion = expand_execution_request_graph(
        competitors_bound.plan(),
        &competitors_request.requested_outputs,
        competitors_request.expansion_limits,
    )
    .unwrap();
    let work_graph = aevum_runtime::RequestWorkGraph::new(
        competitors_bound.plan(),
        &expansion,
        competitors_request.execution_limits,
    )
    .unwrap();
    assert_eq!(work_graph.items()[0].key.node_id, "a-large");
    assert_eq!(work_graph.items()[1].key.node_id, "b-small");
    let competitors_id = competitors_service
        .submit(&competitors_bound, competitors_request)
        .unwrap();

    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(
        holder_service.poll(&holder_id, &mut context),
        Poll::Pending
    ));
    assert_eq!(
        budget.snapshot().reserved,
        aevum_runtime::CpuResourceUsage {
            in_flight: 1,
            cpu_threads: 2,
            memory_bytes: 120,
        }
    );

    assert!(matches!(
        competitors_service.poll(&competitors_id, &mut context),
        Poll::Pending
    ));
    let waiting = competitors_service.inspect(&competitors_id).unwrap();
    assert_eq!(waiting.state, ExecutionState::WaitingForResources);
    assert_eq!(waiting.progress.ready, 2);
    assert_eq!(waiting.progress.running, 0);
    assert_eq!(waiting.resources, Default::default());
    assert_eq!(budget.snapshot().waiting_executions, 1);
    assert_eq!(budget.snapshot().reserved.in_flight, 1);

    assert!(competitors_service.cancel(&competitors_id).unwrap());
    let cancelled = block_on(std::future::poll_fn(|context| {
        competitors_service.poll(&competitors_id, context)
    }))
    .unwrap()
    .unwrap();
    assert!(cancelled.cancelled);

    assert!(holder_service.cancel(&holder_id).unwrap());
    let cancelled = block_on(std::future::poll_fn(|context| {
        holder_service.poll(&holder_id, context)
    }))
    .unwrap()
    .unwrap();
    assert!(cancelled.cancelled);
    assert_eq!(budget.snapshot().reserved, Default::default());
    assert_eq!(budget.snapshot().waiting_executions, 0);
    assert_eq!(budget.snapshot().registered_executions, 0);
}

#[test]
fn process_budget_rejects_impossible_work_before_issuing_an_execution_id() {
    let catalog = catalog();
    let mut node_registry = NodeRegistry::new();
    for registered in catalog.node_registry.definitions() {
        let mut definition = registered.clone();
        if definition.kind == "reference.text_source" {
            definition.resources.cpu_threads = 2;
            definition.resources.memory_bytes = 128;
        }
        node_registry.register(definition).unwrap();
    }
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "process-budget-rejection".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![Node {
                id: "source".to_owned(),
                kind: "reference.text_source".to_owned(),
                definition_version: 1,
                parameters: serde_json::Map::from_iter([(
                    "text".to_owned(),
                    serde_json::json!("too-large"),
                )]),
            }],
            connections: Vec::new(),
            outputs: vec![Output {
                id: "result".to_owned(),
                node: "source".to_owned(),
                port: "text".to_owned(),
            }],
        },
    };
    let plan = plan_project(&project, &node_registry, &HashMap::new())
        .plan
        .unwrap();
    let bound = bind_execution_plan(
        plan,
        &project,
        &node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let budget = CpuProcessResourceBudget::new(CpuProcessLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 64,
        max_registered_executions: NonZeroUsize::new(1).unwrap(),
    });
    let mut service =
        ExecutionService::with_shared_budget(ExecutionServiceLimits::default(), budget.clone());
    let mut request = service_request();
    request.execution_limits.max_memory_bytes = 1024;

    let error = service.submit(&bound, request).unwrap_err();
    assert_eq!(error.code, "process_resource_request_exceeds_budget");
    assert!(error.node_id.as_deref() == Some("source"));
    assert!(service.is_empty());
    assert_eq!(budget.snapshot().registered_executions, 0);
    assert_eq!(budget.snapshot().reserved, Default::default());
}

#[test]
fn dropping_a_service_releases_process_reservations_and_waiters() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "drop-process-budget".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![Node {
                id: "source".to_owned(),
                kind: "reference.text_source".to_owned(),
                definition_version: 1,
                parameters: serde_json::Map::from_iter([(
                    "text".to_owned(),
                    serde_json::json!("drop"),
                )]),
            }],
            connections: Vec::new(),
            outputs: vec![Output {
                id: "result".to_owned(),
                node: "source".to_owned(),
                port: "text".to_owned(),
            }],
        },
    };
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let reference_factory = catalog
        .kernel_registry
        .resolve(
            &KernelKey {
                node_kind: "reference.text_source".to_owned(),
                node_definition_version: 1,
            },
            REFERENCE_BACKEND_ID,
            &HashMap::new(),
        )
        .unwrap();
    let mut kernel_registry = KernelRegistry::new();
    kernel_registry
        .register(Arc::new(PendingKernelFactory {
            descriptor: reference_factory.descriptor().clone(),
        }))
        .unwrap();
    let bound = bind_execution_plan(
        plan,
        &project,
        &catalog.node_registry,
        &kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let budget = CpuProcessResourceBudget::new(CpuProcessLimits {
        max_in_flight: NonZeroUsize::new(1).unwrap(),
        max_cpu_threads: NonZeroU16::new(1).unwrap(),
        max_memory_bytes: 1024,
        max_registered_executions: NonZeroUsize::new(1).unwrap(),
    });

    {
        let mut service =
            ExecutionService::with_shared_budget(ExecutionServiceLimits::default(), budget.clone());
        let id = service.submit(&bound, service_request()).unwrap();
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(service.poll(&id, &mut context), Poll::Pending));
        assert_eq!(budget.snapshot().reserved.in_flight, 1);
        assert_eq!(budget.snapshot().registered_executions, 1);
    }

    assert_eq!(budget.snapshot().reserved, Default::default());
    assert_eq!(budget.snapshot().waiting_executions, 0);
    assert_eq!(budget.snapshot().registered_executions, 0);
}

#[test]
fn application_execution_service_reports_kernel_failure_as_failed() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "service-failure-graph".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![Node {
                id: "source".to_owned(),
                kind: "reference.text_source".to_owned(),
                definition_version: 1,
                parameters: serde_json::Map::from_iter([(
                    "text".to_owned(),
                    serde_json::json!("will-fail"),
                )]),
            }],
            connections: Vec::new(),
            outputs: vec![Output {
                id: "result".to_owned(),
                node: "source".to_owned(),
                port: "text".to_owned(),
            }],
        },
    };
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let reference_factory = catalog
        .kernel_registry
        .resolve(
            &KernelKey {
                node_kind: "reference.text_source".to_owned(),
                node_definition_version: 1,
            },
            REFERENCE_BACKEND_ID,
            &HashMap::new(),
        )
        .unwrap();
    let mut kernel_registry = KernelRegistry::new();
    kernel_registry
        .register(Arc::new(FailingKernelFactory {
            descriptor: reference_factory.descriptor().clone(),
        }))
        .unwrap();
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let mut service = ExecutionService::new();
    let id = service.submit(&bound, service_request()).unwrap();
    let result = block_on(std::future::poll_fn(|context| service.poll(&id, context)))
        .unwrap()
        .unwrap();

    assert_eq!(service.inspect(&id).unwrap().state, ExecutionState::Failed);
    assert_eq!(result.diagnostics.len(), 1);
    assert_eq!(result.diagnostics[0].code, "test_kernel_failure");
    assert_eq!(service.process_resources().reserved, Default::default());
    assert_eq!(service.process_resources().registered_executions, 0);
    assert_eq!(
        result.requests[0].state,
        aevum_runtime::RequestWorkState::Failed
    );
    service.remove(&id).unwrap();
}

#[test]
fn stateful_reference_counter_accumulates_ordered_points_through_coordinator() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-stateful-counter".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![Node {
                id: "counter".to_owned(),
                kind: "reference.stateful_counter".to_owned(),
                definition_version: 1,
                parameters: serde_json::Map::new(),
            }],
            connections: Vec::new(),
            outputs: vec![Output {
                id: "result".to_owned(),
                node: "counter".to_owned(),
                port: "value".to_owned(),
            }],
        },
    };
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let expansion = expand_execution_request_graph(
        &plan,
        &BTreeMap::from([(
            "result".to_owned(),
            vec![at_request_at(10), at_request_at(11), at_request_at(12)],
        )]),
        expansion_limits(),
    )
    .unwrap();
    let result =
        block_on(CpuExecutionCoordinator::new(&bound, expansion, execution_limits()).unwrap());

    assert!(!result.cancelled);
    assert!(result.diagnostics.is_empty(), "{:?}", result.diagnostics);
    assert_eq!(result.root_outputs.len(), 3);
    let values = result
        .root_outputs
        .iter()
        .map(|output| match output.values.as_slice() {
            [MediaValue::Text(value)] => value.as_str(),
            _ => panic!("each stateful point request must return one text value"),
        })
        .collect::<Vec<_>>();
    assert_eq!(values, vec!["1@10/30/1", "2@11/30/1", "3@12/30/1"]);
}

#[test]
fn stateful_reference_counter_rejects_repeated_and_out_of_order_points_and_resets() {
    let catalog = catalog();
    let executor = executor(
        &catalog,
        "reference.stateful_counter",
        "counter",
        serde_json::Map::new(),
    );
    let mut session = SchedulerSession::new();

    assert_eq!(
        run_stateful_counter(
            &executor,
            &mut session,
            at_request_at(10),
            CancellationToken::new(),
        )
        .unwrap(),
        "1@10/30/1"
    );
    assert_eq!(
        run_stateful_counter(
            &executor,
            &mut session,
            at_request_at(11),
            CancellationToken::new(),
        )
        .unwrap(),
        "2@11/30/1"
    );
    assert_eq!(
        run_stateful_counter(
            &executor,
            &mut session,
            at_request_at(11),
            CancellationToken::new(),
        )
        .unwrap_err()
        .code,
        "stateful_request_repeated"
    );
    assert_eq!(
        run_stateful_counter(
            &executor,
            &mut session,
            at_request_at(10),
            CancellationToken::new(),
        )
        .unwrap_err()
        .code,
        "stateful_request_out_of_order"
    );

    session.reset_node_state("counter").unwrap();
    assert_eq!(
        run_stateful_counter(
            &executor,
            &mut session,
            at_request_at(10),
            CancellationToken::new(),
        )
        .unwrap(),
        "1@10/30/1"
    );
}

#[test]
fn stateful_reference_counter_cancellation_invalidates_state_until_reset() {
    let catalog = catalog();
    let executor = executor(
        &catalog,
        "reference.stateful_counter",
        "counter",
        serde_json::Map::new(),
    );
    let mut session = SchedulerSession::new();
    let cancellation = CancellationToken::new();
    cancellation.cancel();

    assert_eq!(
        run_stateful_counter(&executor, &mut session, at_request_at(10), cancellation,)
            .unwrap_err()
            .code,
        "kernel_cancelled"
    );
    assert_eq!(
        run_stateful_counter(
            &executor,
            &mut session,
            at_request_at(10),
            CancellationToken::new(),
        )
        .unwrap_err()
        .code,
        "kernel_state_invalidated"
    );

    session.reset_node_state("counter").unwrap();
    assert_eq!(
        run_stateful_counter(
            &executor,
            &mut session,
            at_request_at(10),
            CancellationToken::new(),
        )
        .unwrap(),
        "1@10/30/1"
    );
}

#[test]
fn stateful_reference_counters_keep_independent_node_state() {
    let catalog = catalog();
    let project = Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "reference-stateful-counter-isolation".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![
                Node {
                    id: "counter-a".to_owned(),
                    kind: "reference.stateful_counter".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
                Node {
                    id: "counter-b".to_owned(),
                    kind: "reference.stateful_counter".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::new(),
                },
            ],
            connections: Vec::new(),
            outputs: vec![
                Output {
                    id: "result-a".to_owned(),
                    node: "counter-a".to_owned(),
                    port: "value".to_owned(),
                },
                Output {
                    id: "result-b".to_owned(),
                    node: "counter-b".to_owned(),
                    port: "value".to_owned(),
                },
            ],
        },
    };
    let plan = plan_project(&project, &catalog.node_registry, &HashMap::new())
        .plan
        .unwrap();
    let bound = bind_execution_plan(
        plan.clone(),
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &HashMap::new(),
    )
    .unwrap();
    let requests = vec![at_request_at(10), at_request_at(11)];
    let expansion = expand_execution_request_graph(
        &plan,
        &BTreeMap::from([
            ("result-a".to_owned(), requests.clone()),
            ("result-b".to_owned(), requests),
        ]),
        expansion_limits(),
    )
    .unwrap();
    let result =
        block_on(CpuExecutionCoordinator::new(&bound, expansion, execution_limits()).unwrap());

    assert!(!result.cancelled);
    assert!(result.diagnostics.is_empty(), "{:?}", result.diagnostics);
    let mut values = result
        .root_outputs
        .iter()
        .map(|output| {
            let value = match output.values.as_slice() {
                [MediaValue::Text(value)] => value.clone(),
                _ => panic!("each stateful point request must return one text value"),
            };
            (output.node_id.clone(), value)
        })
        .collect::<Vec<_>>();
    values.sort();
    assert_eq!(
        values,
        vec![
            ("counter-a".to_owned(), "1@10/30/1".to_owned()),
            ("counter-a".to_owned(), "2@11/30/1".to_owned()),
            ("counter-b".to_owned(), "1@10/30/1".to_owned()),
            ("counter-b".to_owned(), "2@11/30/1".to_owned()),
        ]
    );
}
