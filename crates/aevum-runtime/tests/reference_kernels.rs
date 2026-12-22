use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    num::{NonZeroU16, NonZeroUsize},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

use aevum_core::{
    Connection, Graph, Node, Output, PROJECT_FORMAT_VERSION, Project, Rational, plan_project,
};
use aevum_runtime::{
    AlphaMode, AudioBlock, AudioChannelLayout, AudioDescriptor, AudioSampleFormat, Buffer,
    CancellationToken, ColorEncoding, ColorPrimaries, ColorRange, ComponentFormat,
    CpuExecutionCoordinator, CpuExecutionLimits, EvaluationRequest, ExecutionRequest,
    ExecutionService, ExecutionServiceLimits, ExecutionState, GeometryAttribute, GeometryBuffer,
    ImageDescriptor, ImageFrame, ImagePlane, KernelContext, KernelDescriptor, KernelError,
    KernelExecutor, KernelFactory, KernelFuture, KernelInputs, KernelInstance, KernelKey,
    KernelOutputs, KernelRegistry, KernelState, MatrixCoefficients, MediaTime, MediaValue,
    PixelFormat, PrimitiveTopology, REFERENCE_BACKEND_ID, ReferenceKernelCatalog,
    RequestExpansionLimits, TransferFunction, bind_execution_plan, expand_execution_request_graph,
    reference_kernel_catalog,
};

fn block_on<F: Future>(future: F) -> F::Output {
    let mut context = Context::from_waker(Waker::noop());
    let mut future = Box::pin(future);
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
    EvaluationRequest::At {
        time: MediaTime {
            ticks: 10,
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
        },
    }
}

fn execution_limits() -> CpuExecutionLimits {
    CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(4).unwrap(),
        max_cpu_threads: NonZeroU16::new(4).unwrap(),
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
    assert_eq!(definitions.len(), 6);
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
    let cancelled_before_start =
        block_on(std::future::poll_fn(|context| service.poll(&id_before_poll, context)))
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
    assert_eq!(
        result.requests[0].state,
        aevum_runtime::RequestWorkState::Failed
    );
    service.remove(&id).unwrap();
}
