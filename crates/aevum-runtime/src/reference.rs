use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use aevum_core::{
    ExecutionSemantics, InputPort, NodeDefinition, NodeExample, NodeRegistry, OutputPort,
    ParameterMetadata, PortCardinality, PortMetadata, PortType, Rational, RegistryError,
    ResourceRequirements, StateScope, TemporalWindow,
};
use serde_json::{Map, Value, json};

use crate::{
    AlphaMode, AudioBlock, AudioChannelLayout, AudioDescriptor, AudioSampleFormat, Buffer,
    BufferError, CancellationToken, ColorEncoding, ColorPrimaries, ColorRange, ComponentFormat,
    EvaluationRequest, EvaluationRequestKind, GeometryAttribute, GeometryBuffer, ImageDescriptor,
    ImageFrame, ImagePlane, KernelCachePolicy, KernelContext, KernelDescriptor, KernelDeterminism,
    KernelError, KernelFactory, KernelFuture, KernelInputView, KernelInputs, KernelInstance,
    KernelKey, KernelRegistry, KernelRegistryError, KernelResourceEstimate,
    KernelResourceEstimationPolicy, KernelState, MatrixCoefficients, MediaTime, MediaValue,
    PixelFormat, PrimitiveTopology, TransferFunction,
};

pub const REFERENCE_BACKEND_ID: &str = "cpu.reference";

const CANCELLATION_CHECK_INTERVAL: usize = 4096;

/// A self-contained set of deterministic CPU kernels intended for correctness baselines,
/// examples, and end-to-end runtime tests. These are not media-codec implementations.
pub struct ReferenceKernelCatalog {
    pub node_registry: NodeRegistry,
    pub kernel_registry: KernelRegistry,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferenceKernelCatalogError {
    pub code: &'static str,
    pub message: String,
}

impl From<RegistryError> for ReferenceKernelCatalogError {
    fn from(error: RegistryError) -> Self {
        Self {
            code: error.code,
            message: error.message,
        }
    }
}

impl From<KernelRegistryError> for ReferenceKernelCatalogError {
    fn from(error: KernelRegistryError) -> Self {
        Self {
            code: error.code,
            message: error.message,
        }
    }
}

/// Builds a fresh node and kernel registry containing the reference CPU operations.
pub fn reference_kernel_catalog() -> Result<ReferenceKernelCatalog, ReferenceKernelCatalogError> {
    let definitions = reference_node_definitions();
    let mut node_registry = NodeRegistry::new();
    let mut kernel_registry = KernelRegistry::new();

    for definition in definitions {
        let operation = ReferenceOperation::for_kind(&definition.kind).ok_or_else(|| {
            ReferenceKernelCatalogError {
                code: "reference_kernel_definition_mismatch",
                message: format!(
                    "No reference implementation is defined for node '{}'.",
                    definition.kind
                ),
            }
        })?;
        let descriptor = KernelDescriptor {
            key: KernelKey {
                node_kind: definition.kind.clone(),
                node_definition_version: definition.version,
            },
            implementation_id: format!("aevum.reference.{}", definition.kind.replace('.', "_")),
            implementation_version: 1,
            backend_id: REFERENCE_BACKEND_ID.to_owned(),
            capabilities: Vec::new(),
            request_kinds: operation.request_kinds(),
            determinism: KernelDeterminism::Deterministic,
        };
        node_registry.register(definition)?;
        kernel_registry.register(Arc::new(ReferenceKernelFactory {
            descriptor,
            operation,
        }))?;
    }

    Ok(ReferenceKernelCatalog {
        node_registry,
        kernel_registry,
    })
}

fn reference_node_definitions() -> Vec<NodeDefinition> {
    let mut definitions = vec![
        node_definition(
            "reference.text_source",
            "Produce deterministic text from a literal parameter.",
            "A synthetic source for exercising graph execution without filesystem or codec dependencies.",
            "reference.synthetic",
            vec!["source", "text", "test"],
            vec![],
            vec![output_port("text", PortType::Text)],
            json!({
                "type": "object",
                "required": ["text"],
                "properties": {"text": {"type": "string"}},
                "additionalProperties": false
            }),
            [("text", "Text emitted by the source kernel.", None)],
            [],
            [("text", "Generated text.", "One deterministic text value.", None)],
            ExecutionSemantics::Stateless,
            NodeExample {
                id: "literal".to_owned(),
                title: "Emit a literal".to_owned(),
                description: "Produce a fixed text value for a synthetic graph.".to_owned(),
                parameters: [("text".to_owned(), json!("Aevum"))].into(),
            },
            vec!["This is a synthetic source and does not read external media.".to_owned()],
        ),
        node_definition(
            "reference.text_sink",
            "Pass text through a deterministic sink.",
            "A synthetic sink that exposes its input as a graph output for execution tests and examples.",
            "reference.synthetic",
            vec!["sink", "text", "test"],
            vec![input_port("text", PortType::Text, PortCardinality::One)],
            vec![output_port("text", PortType::Text)],
            json!({"type": "object", "additionalProperties": false}),
            [],
            [("text", "Text supplied by an upstream node.", "One text value from the connected producer.", None)],
            [("text", "Retained text.", "The input text without modification.", None)],
            ExecutionSemantics::Stateless,
            empty_example("connected_text", "Retain upstream text", "Connect a text-producing node to the sink."),
            vec!["The sink retains text values only; it does not write files.".to_owned()],
        ),
        node_definition(
            "reference.image_source",
            "Produce a deterministic RGBA8 image fixture.",
            "A bounded synthetic image source for mixed-media graph execution tests. It emits a fixed 4×4 CPU-backed RGBA8 image with row padding.",
            "reference.synthetic",
            vec!["source", "image", "test"],
            vec![],
            vec![output_port("image", PortType::Image)],
            json!({"type": "object", "additionalProperties": false}),
            [],
            [],
            [("image", "Synthetic RGBA8 image.", "A fixed 4×4 image with deterministic pixels and row padding.", None)],
            ExecutionSemantics::Stateless,
            empty_example("rgba8_fixture", "Emit a small RGBA8 fixture", "Produce a deterministic image without file or codec I/O."),
            vec!["The fixture is fixed at 4×4 pixels and is intended for deterministic reference-graph tests.".to_owned()],
        ),
        node_definition(
            "reference.audio_source",
            "Produce a deterministic stereo F32 audio fixture.",
            "A bounded synthetic audio source for mixed-media graph execution tests. It emits eight interleaved stereo F32 frames at 48 kHz for an exact interval request.",
            "reference.synthetic",
            vec!["source", "audio", "test"],
            vec![],
            vec![output_port("audio", PortType::Audio)],
            json!({"type": "object", "additionalProperties": false}),
            [],
            [],
            [("audio", "Synthetic stereo audio block.", "Eight interleaved stereo F32 frames at 48 kHz.", Some("samples"))],
            ExecutionSemantics::Stateless,
            empty_example("stereo_f32_fixture", "Emit a small audio fixture", "Produce deterministic F32 samples for an AudioSamples request."),
            vec!["The fixture accepts only an eight-frame, 48 kHz interval derived from an AudioSamples root request.".to_owned()],
        ),
        node_definition(
            "reference.geometry_source",
            "Produce a deterministic point-geometry fixture.",
            "A bounded synthetic geometry source for mixed-media graph execution tests. It emits four F32 positions and an independent U8 color attribute.",
            "reference.synthetic",
            vec!["source", "geometry", "test"],
            vec![],
            vec![output_port("geometry", PortType::Geometry)],
            json!({"type": "object", "additionalProperties": false}),
            [],
            [],
            [("geometry", "Synthetic point geometry.", "Four positions and one independent RGBA8 color attribute.", Some("geometry units"))],
            ExecutionSemantics::Stateless,
            empty_example("point_geometry_fixture", "Emit a small geometry fixture", "Produce deterministic positions and colors without external assets."),
            vec!["The fixture is fixed at four vertices and is intended for deterministic reference-graph tests.".to_owned()],
        ),
        node_definition(
            "reference.image_invert",
            "Invert RGB channels in an RGBA8 image.",
            "A deterministic CPU reference operation that inverts RGB bytes while preserving alpha, image metadata, row padding, and pixel stride.",
            "reference.image",
            vec!["image", "color", "transform"],
            vec![input_port("image", PortType::Image, PortCardinality::One)],
            vec![output_port("image", PortType::Image)],
            json!({"type": "object", "additionalProperties": false}),
            [],
            [("image", "Image to process.", "One RGBA8 image frame.", None)],
            [("image", "Inverted image.", "RGB channels are inverted; alpha and layout metadata are preserved.", None)],
            ExecutionSemantics::Stateless,
            empty_example("rgba8", "Invert an RGBA8 image", "Connect an RGBA8 image to the image input."),
            vec![
                "Only CPU-backed RGBA8 images are supported by this reference implementation.".to_owned(),
                "The operation is a byte-domain inversion and does not perform color-space conversion.".to_owned(),
            ],
        ),
        node_definition(
            "reference.audio_gain",
            "Apply linear gain to floating-point audio samples.",
            "A deterministic CPU reference operation that multiplies every F32 sample by the configured gain while preserving channel layout, sample rate, interleaving, and timestamp.",
            "reference.audio",
            vec!["audio", "gain", "transform"],
            vec![input_port("audio", PortType::Audio, PortCardinality::One)],
            vec![output_port("audio", PortType::Audio)],
            json!({
                "type": "object",
                "required": ["gain"],
                "properties": {"gain": {"type": "number"}},
                "additionalProperties": false
            }),
            [("gain", "Linear multiplier applied independently to every sample.", Some("ratio"))],
            [("audio", "Audio block to process.", "Interleaved or planar F32 samples with explicit layout.", Some("samples"))],
            [("audio", "Scaled audio block.", "Each F32 sample is multiplied by gain without implicit clipping or format conversion.", Some("samples"))],
            ExecutionSemantics::Stateless,
            NodeExample {
                id: "unity".to_owned(),
                title: "Unity gain".to_owned(),
                description: "Preserve sample values by using a gain of one.".to_owned(),
                parameters: [("gain".to_owned(), json!(1.0))].into(),
            },
            vec![
                "Only CPU-backed F32 audio blocks are supported by this reference implementation.".to_owned(),
                "Samples are not clipped; callers retain responsibility for peak management.".to_owned(),
            ],
        ),
        node_definition(
            "reference.geometry_translate",
            "Translate F32 position attributes.",
            "A deterministic CPU reference operation that adds a three-component offset to every F32 position attribute and preserves all other geometry attributes and indices.",
            "reference.geometry",
            vec!["geometry", "transform", "translation"],
            vec![input_port("geometry", PortType::Geometry, PortCardinality::One)],
            vec![output_port("geometry", PortType::Geometry)],
            json!({
                "type": "object",
                "required": ["offset"],
                "properties": {
                    "offset": {
                        "type": "array",
                        "items": {"type": "number"},
                        "minItems": 3,
                        "maxItems": 3
                    }
                },
                "additionalProperties": false
            }),
            [("offset", "Translation applied to each position in x, y, and z order.", Some("geometry units"))],
            [("geometry", "Geometry to transform.", "Vertex attributes and optional indices.", Some("geometry units"))],
            [("geometry", "Translated geometry.", "Only the first three F32 position components are modified.", Some("geometry units"))],
            ExecutionSemantics::Stateless,
            NodeExample {
                id: "translate_x".to_owned(),
                title: "Translate along x".to_owned(),
                description: "Move every position one unit along the x axis.".to_owned(),
                parameters: [("offset".to_owned(), json!([1.0, 0.0, 0.0]))].into(),
            },
            vec![
                "The position attribute must use F32 components and contain at least three components.".to_owned(),
                "All geometry attribute buffers must be CPU-backed.".to_owned(),
            ],
        ),
        node_definition(
            "reference.timecode",
            "Expose the exact request timestamp as text.",
            "A stateless time-dependent reference operation that reports the start timestamp of an At, Interval, Frame, or AudioSamples request without converting through floating point.",
            "reference.temporal",
            vec!["time", "temporal", "diagnostic"],
            vec![],
            vec![output_port("time", PortType::Text)],
            json!({"type": "object", "additionalProperties": false}),
            [],
            [],
            [("time", "Exact request timestamp.", "A lossless tick/timebase representation of the requested instant.", None)],
            ExecutionSemantics::Stateless,
            empty_example("frame_time", "Inspect a frame timestamp", "Evaluate the node with a Frame request."),
            vec!["Stream requests are not supported because an open stream may not provide an explicit start timestamp.".to_owned()],
        ),
        node_definition(
            "reference.stateful_counter",
            "Accumulate ordered temporal point evaluations.",
            "A deterministic stateful correctness fixture that increments a per-node counter for each successful At request and emits the count with the exact request timestamp.",
            "reference.temporal",
            vec!["time", "temporal", "stateful", "test"],
            vec![],
            vec![output_port("value", PortType::Text)],
            json!({"type": "object", "additionalProperties": false}),
            [],
            [],
            [("value", "Accumulated request count and timestamp.", "The count is followed by the exact ticks and rational timebase.", None)],
            ExecutionSemantics::Stateful {
                scope: StateScope::PerNode,
            },
            empty_example("ordered_points", "Accumulate ordered points", "Evaluate the node at strictly increasing timestamps."),
            vec![
                "This operation is a deterministic correctness fixture, not a production temporal effect.".to_owned(),
                "Only At requests are supported; repeated or out-of-order requests require an explicit state reset.".to_owned(),
            ],
        ),
    ];

    for definition in &mut definitions {
        definition.resources.memory_bytes = match definition.kind.as_str() {
            "reference.image_source" | "reference.image_invert" => 256,
            "reference.audio_source" | "reference.audio_gain" => 256,
            "reference.geometry_source" | "reference.geometry_translate" => 512,
            "reference.timecode" | "reference.stateful_counter" => 128,
            _ => 0,
        };
    }
    definitions
}

#[allow(clippy::too_many_arguments)]
fn node_definition(
    kind: &str,
    summary: &str,
    description: &str,
    domain: &str,
    tags: Vec<&str>,
    inputs: Vec<InputPort>,
    outputs: Vec<OutputPort>,
    parameters_schema: Value,
    parameters: impl IntoIterator<Item = (&'static str, &'static str, Option<&'static str>)>,
    input_metadata: impl IntoIterator<
        Item = (
            &'static str,
            &'static str,
            &'static str,
            Option<&'static str>,
        ),
    >,
    output_metadata: impl IntoIterator<
        Item = (
            &'static str,
            &'static str,
            &'static str,
            Option<&'static str>,
        ),
    >,
    execution: ExecutionSemantics,
    example: NodeExample,
    limitations: Vec<String>,
) -> NodeDefinition {
    let parameters = parameters
        .into_iter()
        .map(|(id, description, unit)| {
            (
                id.to_owned(),
                ParameterMetadata {
                    description: description.to_owned(),
                    unit: unit.map(str::to_owned),
                    notes: Vec::new(),
                },
            )
        })
        .collect();
    let inputs_metadata = input_metadata
        .into_iter()
        .map(|(id, description, semantic, unit)| {
            (
                id.to_owned(),
                PortMetadata {
                    description: description.to_owned(),
                    semantic: semantic.to_owned(),
                    unit: unit.map(str::to_owned),
                },
            )
        })
        .collect();
    let outputs_metadata = output_metadata
        .into_iter()
        .map(|(id, description, semantic, unit)| {
            (
                id.to_owned(),
                PortMetadata {
                    description: description.to_owned(),
                    semantic: semantic.to_owned(),
                    unit: unit.map(str::to_owned),
                },
            )
        })
        .collect();
    NodeDefinition {
        kind: kind.to_owned(),
        version: 1,
        inputs,
        outputs,
        parameters_schema,
        metadata: aevum_core::NodeMetadata {
            metadata_version: 1,
            summary: summary.to_owned(),
            description: description.to_owned(),
            domain: domain.to_owned(),
            tags: tags.into_iter().map(str::to_owned).collect(),
            parameters,
            inputs: inputs_metadata,
            outputs: outputs_metadata,
            examples: vec![example],
            limitations,
        },
        execution,
        temporal_window: TemporalWindow::default(),
        capabilities: Vec::new(),
        resources: ResourceRequirements {
            cpu_threads: 1,
            memory_bytes: 0,
            gpu_memory_bytes: 0,
            gpu_required: false,
        },
    }
}

fn input_port(id: &str, data_type: PortType, cardinality: PortCardinality) -> InputPort {
    InputPort {
        id: id.to_owned(),
        data_type,
        cardinality,
    }
}

fn output_port(id: &str, data_type: PortType) -> OutputPort {
    OutputPort {
        id: id.to_owned(),
        data_type,
    }
}

fn empty_example(id: &str, title: &str, description: &str) -> NodeExample {
    NodeExample {
        id: id.to_owned(),
        title: title.to_owned(),
        description: description.to_owned(),
        parameters: std::collections::BTreeMap::new(),
    }
}

#[derive(Clone, Copy)]
enum ReferenceOperation {
    TextSource,
    TextSink,
    ImageSource,
    ImageInvert,
    AudioSource,
    AudioGain,
    GeometrySource,
    GeometryTranslate,
    Timecode,
    StatefulCounter,
}

impl ReferenceOperation {
    fn for_kind(kind: &str) -> Option<Self> {
        match kind {
            "reference.text_source" => Some(Self::TextSource),
            "reference.text_sink" => Some(Self::TextSink),
            "reference.image_source" => Some(Self::ImageSource),
            "reference.image_invert" => Some(Self::ImageInvert),
            "reference.audio_source" => Some(Self::AudioSource),
            "reference.audio_gain" => Some(Self::AudioGain),
            "reference.geometry_source" => Some(Self::GeometrySource),
            "reference.geometry_translate" => Some(Self::GeometryTranslate),
            "reference.timecode" => Some(Self::Timecode),
            "reference.stateful_counter" => Some(Self::StatefulCounter),
            _ => None,
        }
    }

    fn request_kinds(self) -> BTreeSet<EvaluationRequestKind> {
        let kinds = match self {
            Self::TextSource
            | Self::TextSink
            | Self::GeometrySource
            | Self::GeometryTranslate
            | Self::StatefulCounter => vec![EvaluationRequestKind::At],
            Self::ImageSource | Self::ImageInvert => {
                vec![EvaluationRequestKind::At, EvaluationRequestKind::Frame]
            }
            Self::AudioSource => vec![EvaluationRequestKind::Interval],
            Self::AudioGain => vec![EvaluationRequestKind::AudioSamples],
            Self::Timecode => vec![
                EvaluationRequestKind::At,
                EvaluationRequestKind::Interval,
                EvaluationRequestKind::Frame,
                EvaluationRequestKind::AudioSamples,
            ],
        };
        kinds.into_iter().collect()
    }
}

struct ReferenceKernelFactory {
    descriptor: KernelDescriptor,
    operation: ReferenceOperation,
}

impl KernelFactory for ReferenceKernelFactory {
    fn descriptor(&self) -> &KernelDescriptor {
        &self.descriptor
    }

    fn resource_estimation_policy(&self) -> KernelResourceEstimationPolicy {
        match self.operation {
            ReferenceOperation::TextSource
            | ReferenceOperation::TextSink
            | ReferenceOperation::ImageInvert
            | ReferenceOperation::AudioGain
            | ReferenceOperation::GeometryTranslate => {
                KernelResourceEstimationPolicy::RequestSpecific
            }
            ReferenceOperation::ImageSource
            | ReferenceOperation::AudioSource
            | ReferenceOperation::GeometrySource
            | ReferenceOperation::Timecode
            | ReferenceOperation::StatefulCounter => KernelResourceEstimationPolicy::StaticOnly,
        }
    }

    fn cache_policy(&self) -> KernelCachePolicy {
        match self.operation {
            ReferenceOperation::StatefulCounter => KernelCachePolicy::Never,
            ReferenceOperation::TextSource
            | ReferenceOperation::TextSink
            | ReferenceOperation::ImageSource
            | ReferenceOperation::ImageInvert
            | ReferenceOperation::AudioSource
            | ReferenceOperation::AudioGain
            | ReferenceOperation::GeometrySource
            | ReferenceOperation::GeometryTranslate
            | ReferenceOperation::Timecode => KernelCachePolicy::Pure,
        }
    }

    fn create_instance(
        &self,
        _node_id: &str,
        parameters: Arc<Map<String, Value>>,
    ) -> Result<Box<dyn KernelInstance>, KernelError> {
        let operation = match self.operation {
            ReferenceOperation::TextSource => ReferenceInstanceOperation::TextSource {
                text: parameters
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| parameter_error("text"))?
                    .to_owned(),
            },
            ReferenceOperation::TextSink => ReferenceInstanceOperation::TextSink,
            ReferenceOperation::ImageSource => ReferenceInstanceOperation::ImageSource,
            ReferenceOperation::ImageInvert => ReferenceInstanceOperation::ImageInvert,
            ReferenceOperation::AudioSource => ReferenceInstanceOperation::AudioSource,
            ReferenceOperation::AudioGain => {
                let gain = parameters
                    .get("gain")
                    .and_then(Value::as_f64)
                    .ok_or_else(|| parameter_error("gain"))? as f32;
                if !gain.is_finite() {
                    return Err(parameter_error("gain"));
                }
                ReferenceInstanceOperation::AudioGain { gain }
            }
            ReferenceOperation::GeometrySource => ReferenceInstanceOperation::GeometrySource,
            ReferenceOperation::GeometryTranslate => {
                let values = parameters
                    .get("offset")
                    .and_then(Value::as_array)
                    .filter(|values| values.len() == 3)
                    .ok_or_else(|| parameter_error("offset"))?;
                let mut offset = [0.0; 3];
                for (target, value) in offset.iter_mut().zip(values) {
                    *target = value.as_f64().ok_or_else(|| parameter_error("offset"))? as f32;
                    if !target.is_finite() {
                        return Err(parameter_error("offset"));
                    }
                }
                ReferenceInstanceOperation::GeometryTranslate { offset }
            }
            ReferenceOperation::Timecode => ReferenceInstanceOperation::Timecode,
            ReferenceOperation::StatefulCounter => ReferenceInstanceOperation::StatefulCounter,
        };
        Ok(Box::new(ReferenceKernelInstance { operation }))
    }
}

enum ReferenceInstanceOperation {
    TextSource { text: String },
    TextSink,
    ImageSource,
    ImageInvert,
    AudioSource,
    AudioGain { gain: f32 },
    GeometrySource,
    GeometryTranslate { offset: [f32; 3] },
    Timecode,
    StatefulCounter,
}

struct ReferenceKernelInstance {
    operation: ReferenceInstanceOperation,
}

impl KernelInstance for ReferenceKernelInstance {
    fn estimate_resources(
        &self,
        request: &EvaluationRequest,
        inputs: &KernelInputView<'_>,
    ) -> KernelResourceEstimate {
        let estimate = match &self.operation {
            ReferenceInstanceOperation::TextSource { text } => u64::try_from(text.capacity())
                .map(|bytes| (bytes, 0))
                .map_err(|_| {
                    resource_estimate_error(
                        "reference_resource_estimate_overflow",
                        "The text source output length exceeds the supported resource range.",
                    )
                }),
            ReferenceInstanceOperation::TextSink => match single_input_view(inputs, "text") {
                Ok(MediaValue::Text(text)) => u64::try_from(text.capacity())
                    .ok()
                    .and_then(|bytes| checked_text_copy_bytes(bytes, 2))
                    .map(|bytes| (bytes, 0))
                    .ok_or_else(|| {
                        resource_estimate_error(
                            "reference_resource_estimate_overflow",
                            "The text sink input and output copies exceed the supported resource range.",
                        )
                    }),
                Ok(_) => Err(input_type_error("text", "text")),
                Err(error) => Err(error),
            },
            ReferenceInstanceOperation::ImageInvert => match single_input_view(inputs, "image") {
                Ok(MediaValue::Image(image)) => image_invert_resource_estimate(image),
                Ok(_) => Err(input_type_error("image", "image")),
                Err(error) => Err(error),
            },
            ReferenceInstanceOperation::AudioGain { .. } => {
                match single_input_view(inputs, "audio") {
                    Ok(MediaValue::AudioBlock(audio)) => {
                        audio_gain_resource_estimate(audio, request)
                    }
                    Ok(_) => Err(input_type_error("audio", "audio")),
                    Err(error) => Err(error),
                }
            }
            ReferenceInstanceOperation::GeometryTranslate { .. } => {
                match single_input_view(inputs, "geometry") {
                    Ok(MediaValue::Geometry(geometry)) => {
                        geometry_translate_resource_estimate(geometry)
                    }
                    Ok(_) => Err(input_type_error("geometry", "geometry")),
                    Err(error) => Err(error),
                }
            }
            ReferenceInstanceOperation::ImageSource
            | ReferenceInstanceOperation::AudioSource
            | ReferenceInstanceOperation::GeometrySource
            | ReferenceInstanceOperation::Timecode
            | ReferenceInstanceOperation::StatefulCounter => {
                return KernelResourceEstimate::Unknown {
                    code: "reference_resource_estimate_policy_mismatch",
                    message:
                        "A static-only reference kernel was asked for a request-specific estimate."
                            .to_owned(),
                };
            }
        };
        match estimate {
            Ok((dynamic_memory_bytes, baseline_bytes)) => {
                let memory_bytes =
                    match total_resource_estimate(dynamic_memory_bytes, baseline_bytes) {
                        Ok(memory_bytes) => memory_bytes,
                        Err(error) => {
                            return KernelResourceEstimate::Unknown {
                                code: error.code,
                                message: error.message,
                            };
                        }
                    };
                KernelResourceEstimate::Bounded {
                    requirements: ResourceRequirements {
                        cpu_threads: 1,
                        memory_bytes,
                        gpu_memory_bytes: 0,
                        gpu_required: false,
                    },
                }
            }
            Err(error) => KernelResourceEstimate::Unknown {
                code: error.code,
                message: error.message,
            },
        }
    }

    fn create_state(&self) -> Result<Option<Box<dyn KernelState>>, KernelError> {
        if matches!(&self.operation, ReferenceInstanceOperation::StatefulCounter) {
            Ok(Some(Box::new(StatefulCounterState::default())))
        } else {
            Ok(None)
        }
    }

    fn execute<'a>(
        &'a self,
        context: KernelContext,
        inputs: KernelInputs,
        state: Option<&'a std::sync::Mutex<Box<dyn KernelState>>>,
    ) -> KernelFuture<'a> {
        Box::pin(async move {
            ensure_not_cancelled(&context.cancellation)?;
            let outputs = match &self.operation {
                ReferenceInstanceOperation::TextSource { text } => {
                    BTreeMap::from([("text".to_owned(), vec![MediaValue::Text(text.clone())])])
                }
                ReferenceInstanceOperation::TextSink => {
                    let value = single_input(&inputs, "text")?;
                    let MediaValue::Text(text) = value else {
                        return Err(input_type_error("text", "text"));
                    };
                    BTreeMap::from([("text".to_owned(), vec![MediaValue::Text(text.clone())])])
                }
                ReferenceInstanceOperation::ImageSource => BTreeMap::from([(
                    "image".to_owned(),
                    vec![MediaValue::Image(reference_image_source()?)],
                )]),
                ReferenceInstanceOperation::ImageInvert => {
                    let value = single_input(&inputs, "image")?;
                    let MediaValue::Image(image) = value else {
                        return Err(input_type_error("image", "image"));
                    };
                    BTreeMap::from([(
                        "image".to_owned(),
                        vec![MediaValue::Image(invert_rgba8(
                            image,
                            &context.cancellation,
                        )?)],
                    )])
                }
                ReferenceInstanceOperation::AudioSource => BTreeMap::from([(
                    "audio".to_owned(),
                    vec![MediaValue::AudioBlock(reference_audio_source(
                        &context.request,
                    )?)],
                )]),
                ReferenceInstanceOperation::AudioGain { gain } => {
                    let value = single_input(&inputs, "audio")?;
                    let MediaValue::AudioBlock(audio) = value else {
                        return Err(input_type_error("audio", "audio"));
                    };
                    validate_audio_request(audio, &context.request)?;
                    BTreeMap::from([(
                        "audio".to_owned(),
                        vec![MediaValue::AudioBlock(scale_f32_audio(
                            audio,
                            *gain,
                            &context.cancellation,
                        )?)],
                    )])
                }
                ReferenceInstanceOperation::GeometrySource => BTreeMap::from([(
                    "geometry".to_owned(),
                    vec![MediaValue::Geometry(reference_geometry_source()?)],
                )]),
                ReferenceInstanceOperation::GeometryTranslate { offset } => {
                    let value = single_input(&inputs, "geometry")?;
                    let MediaValue::Geometry(geometry) = value else {
                        return Err(input_type_error("geometry", "geometry"));
                    };
                    BTreeMap::from([(
                        "geometry".to_owned(),
                        vec![MediaValue::Geometry(translate_geometry(
                            geometry,
                            *offset,
                            &context.cancellation,
                        )?)],
                    )])
                }
                ReferenceInstanceOperation::Timecode => {
                    let time = request_timestamp(&context.request)?;
                    BTreeMap::from([(
                        "time".to_owned(),
                        vec![MediaValue::Text(format!(
                            "{}@{}/{}",
                            time.ticks, time.timebase.numerator, time.timebase.denominator
                        ))],
                    )])
                }
                ReferenceInstanceOperation::StatefulCounter => {
                    let time = request_timestamp(&context.request)?;
                    let state = state.ok_or_else(|| {
                        KernelError::new(
                            "reference_stateful_counter_state_required",
                            "The stateful counter requires its scheduler-owned state.",
                        )
                    })?;
                    let mut guard = state.lock().map_err(|_| {
                        KernelError::new(
                            "reference_stateful_counter_state_poisoned",
                            "The stateful counter state lock was poisoned.",
                        )
                    })?;
                    let counter = guard
                        .as_any_mut()
                        .downcast_mut::<StatefulCounterState>()
                        .ok_or_else(|| {
                            KernelError::new(
                                "reference_stateful_counter_state_invalid",
                                "The scheduler supplied an incompatible state object.",
                            )
                        })?;
                    counter.count = counter.count.checked_add(1).ok_or_else(|| {
                        KernelError::new(
                            "reference_stateful_counter_overflow",
                            "The stateful counter exhausted its u64 count.",
                        )
                    })?;
                    BTreeMap::from([(
                        "value".to_owned(),
                        vec![MediaValue::Text(format!(
                            "{}@{}/{}/{}",
                            counter.count,
                            time.ticks,
                            time.timebase.numerator,
                            time.timebase.denominator
                        ))],
                    )])
                }
            };
            Ok(outputs)
        })
    }
}

#[derive(Default)]
struct StatefulCounterState {
    count: u64,
}

impl KernelState for StatefulCounterState {
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn reset(&mut self) -> Result<(), KernelError> {
        self.count = 0;
        Ok(())
    }
}

fn single_input_view<'a>(
    inputs: &KernelInputView<'a>,
    port: &str,
) -> Result<&'a MediaValue, KernelError> {
    inputs
        .get(port)
        .and_then(|values| values.first().copied())
        .ok_or_else(|| {
            KernelError::new(
                "reference_kernel_input_missing",
                format!("Reference kernel input '{port}' is missing."),
            )
            .at_port(port)
        })
}

fn resource_estimate_error(code: &'static str, message: &str) -> KernelError {
    KernelError::new(code, message.to_owned())
}

fn total_resource_estimate(
    dynamic_memory_bytes: u64,
    baseline_bytes: u64,
) -> Result<u64, KernelError> {
    dynamic_memory_bytes
        .checked_add(baseline_bytes)
        .ok_or_else(|| {
            resource_estimate_error(
                "reference_resource_estimate_overflow",
                "The total reference kernel working-set estimate overflowed.",
            )
        })
}

fn checked_text_copy_bytes(capacity: u64, copies: u64) -> Option<u64> {
    capacity.checked_mul(copies)
}

fn image_invert_resource_estimate(image: &ImageFrame) -> Result<(u64, u64), KernelError> {
    if image.descriptor().pixel_format != PixelFormat::Rgba8 || image.planes().len() != 1 {
        return Err(resource_estimate_error(
            "reference_image_format_unsupported",
            "The image inversion reference kernel supports only single-plane RGBA8 images.",
        ));
    }
    let plane = &image.planes()[0];
    if plane.buffer.cpu_bytes().is_none() {
        return Err(resource_estimate_error(
            "reference_cpu_buffer_required",
            "The image inversion reference kernel requires CPU-backed image storage.",
        ));
    }
    let peak_bytes = plane.buffer.byte_len().checked_mul(2).ok_or_else(|| {
        resource_estimate_error(
            "reference_resource_estimate_overflow",
            "The image inversion working-set estimate overflowed.",
        )
    })?;
    Ok((peak_bytes, 256))
}

fn audio_gain_resource_estimate(
    audio: &AudioBlock,
    request: &EvaluationRequest,
) -> Result<(u64, u64), KernelError> {
    validate_audio_request(audio, request)?;
    let descriptor = audio.descriptor();
    if descriptor.sample_format != AudioSampleFormat::F32 {
        return Err(resource_estimate_error(
            "reference_audio_format_unsupported",
            "The audio gain reference kernel supports only F32 samples.",
        ));
    }
    let samples_per_plane = if descriptor.interleaved {
        audio
            .frames()
            .checked_mul(u64::from(descriptor.channel_layout.channel_count()))
    } else {
        Some(audio.frames())
    }
    .ok_or_else(|| {
        resource_estimate_error(
            "reference_audio_size_overflow",
            "Audio sample count overflowed.",
        )
    })?;
    let required_bytes = samples_per_plane.checked_mul(4).ok_or_else(|| {
        resource_estimate_error(
            "reference_audio_size_overflow",
            "Audio byte count overflowed.",
        )
    })?;

    let mut total_bytes = 0u64;
    let mut largest_plane_bytes = 0u64;
    for plane in audio.planes() {
        if plane.cpu_bytes().is_none() {
            return Err(resource_estimate_error(
                "reference_cpu_buffer_required",
                "The audio gain reference kernel requires CPU-backed audio storage.",
            ));
        }
        let plane_bytes = plane.byte_len();
        if plane_bytes < required_bytes {
            return Err(resource_estimate_error(
                "reference_audio_buffer_too_small",
                "An audio plane is shorter than its declared sample count.",
            ));
        }
        total_bytes = total_bytes.checked_add(plane_bytes).ok_or_else(|| {
            resource_estimate_error(
                "reference_resource_estimate_overflow",
                "The audio output buffer size estimate overflowed.",
            )
        })?;
        largest_plane_bytes = largest_plane_bytes.max(plane_bytes);
    }
    let peak_bytes = total_bytes
        .checked_add(largest_plane_bytes)
        .ok_or_else(|| {
            resource_estimate_error(
                "reference_resource_estimate_overflow",
                "The audio temporary working-set estimate overflowed.",
            )
        })?;
    Ok((peak_bytes, 256))
}

fn geometry_translate_resource_estimate(
    geometry: &GeometryBuffer,
) -> Result<(u64, u64), KernelError> {
    let position = geometry
        .attributes()
        .iter()
        .find(|attribute| attribute.semantic == crate::AttributeSemantic::Position)
        .ok_or_else(|| {
            resource_estimate_error(
                "reference_geometry_position_missing",
                "The geometry translation reference kernel requires a position attribute.",
            )
        })?;
    if position.format != ComponentFormat::F32 || position.components < 3 {
        return Err(resource_estimate_error(
            "reference_geometry_position_unsupported",
            "The geometry position attribute must contain at least three F32 components.",
        ));
    }
    if position.buffer.cpu_bytes().is_none() {
        return Err(resource_estimate_error(
            "reference_cpu_buffer_required",
            "The geometry translation reference kernel requires CPU-backed attribute storage.",
        ));
    }
    let peak_bytes = position.buffer.byte_len().checked_mul(2).ok_or_else(|| {
        resource_estimate_error(
            "reference_resource_estimate_overflow",
            "The geometry translation working-set estimate overflowed.",
        )
    })?;
    Ok((peak_bytes, 512))
}

fn single_input<'a>(inputs: &'a KernelInputs, port: &str) -> Result<&'a MediaValue, KernelError> {
    inputs
        .get(port)
        .and_then(|values| values.first())
        .ok_or_else(|| {
            KernelError::new(
                "reference_kernel_input_missing",
                format!("Reference kernel input '{port}' is missing."),
            )
            .at_port(port)
        })
}

fn input_type_error(port: &str, expected: &str) -> KernelError {
    KernelError::new(
        "reference_kernel_input_type_mismatch",
        format!("Reference kernel input '{port}' must contain {expected} data."),
    )
    .at_port(port)
}

fn parameter_error(parameter: &str) -> KernelError {
    KernelError::new(
        "reference_kernel_parameter_invalid",
        format!("Reference kernel parameter '{parameter}' is missing or invalid."),
    )
}

fn request_timestamp(request: &EvaluationRequest) -> Result<&MediaTime, KernelError> {
    match request {
        EvaluationRequest::At { time } => Ok(time),
        EvaluationRequest::Interval { interval, .. } => Ok(&interval.start),
        EvaluationRequest::Frame { timestamp, .. }
        | EvaluationRequest::AudioSamples { timestamp, .. } => Ok(timestamp),
        EvaluationRequest::Stream { .. } => Err(KernelError::new(
            "reference_timecode_requires_start",
            "The timecode reference kernel requires a request with an explicit start timestamp.",
        )),
    }
}

fn invert_rgba8(
    image: &ImageFrame,
    cancellation: &CancellationToken,
) -> Result<ImageFrame, KernelError> {
    if image.descriptor().pixel_format != PixelFormat::Rgba8 || image.planes().len() != 1 {
        return Err(KernelError::new(
            "reference_image_format_unsupported",
            "The image inversion reference kernel supports only single-plane RGBA8 images.",
        ));
    }
    let plane = &image.planes()[0];
    let source = plane.buffer.cpu_bytes().ok_or_else(|| {
        KernelError::new(
            "reference_cpu_buffer_required",
            "The image inversion reference kernel requires CPU-backed image storage.",
        )
    })?;
    let mut bytes = source.to_vec();
    let row_stride = usize::try_from(plane.row_stride).map_err(|_| {
        KernelError::new(
            "reference_image_layout_unaddressable",
            "The image row stride cannot be represented by this platform.",
        )
    })?;
    let pixel_stride = usize::try_from(plane.pixel_stride).map_err(|_| {
        KernelError::new(
            "reference_image_layout_unaddressable",
            "The image pixel stride cannot be represented by this platform.",
        )
    })?;
    for y in 0..plane.height as usize {
        ensure_not_cancelled(cancellation)?;
        for x in 0..plane.width as usize {
            let offset = y
                .checked_mul(row_stride)
                .and_then(|row| {
                    x.checked_mul(pixel_stride)
                        .and_then(|pixel| row.checked_add(pixel))
                })
                .ok_or_else(|| {
                    KernelError::new(
                        "reference_image_layout_overflow",
                        "The image pixel offset overflows the platform address space.",
                    )
                })?;
            for channel in &mut bytes[offset..offset + 3] {
                *channel = 255 - *channel;
            }
        }
    }
    let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
    let view = buffer.view(0, buffer.byte_len()).map_err(buffer_error)?;
    let output_plane = ImagePlane {
        buffer: view,
        ..plane.clone()
    };
    ImageFrame::new(image.descriptor().clone(), vec![output_plane]).map_err(buffer_error)
}

fn validate_audio_request(
    audio: &AudioBlock,
    request: &EvaluationRequest,
) -> Result<(), KernelError> {
    let EvaluationRequest::AudioSamples {
        timestamp,
        sample_rate,
        frames,
    } = request
    else {
        return Err(KernelError::new(
            "reference_audio_request_mismatch",
            "The audio gain reference kernel requires an AudioSamples request.",
        ));
    };
    if audio.descriptor().sample_rate != *sample_rate || audio.frames() != *frames {
        return Err(KernelError::new(
            "reference_audio_request_mismatch",
            "The input audio sample rate and frame count must match the AudioSamples request.",
        ));
    }
    let timestamp_order = audio
        .timestamp()
        .cmp_exact(timestamp)
        .map_err(|error| KernelError::new(error.code, error.message))?;
    if timestamp_order != std::cmp::Ordering::Equal {
        return Err(KernelError::new(
            "reference_audio_request_mismatch",
            "The input audio timestamp must match the AudioSamples request timestamp.",
        ));
    }
    Ok(())
}

fn scale_f32_audio(
    audio: &AudioBlock,
    gain: f32,
    cancellation: &CancellationToken,
) -> Result<AudioBlock, KernelError> {
    let descriptor = audio.descriptor();
    if descriptor.sample_format != AudioSampleFormat::F32 {
        return Err(KernelError::new(
            "reference_audio_format_unsupported",
            "The audio gain reference kernel supports only F32 samples.",
        ));
    }
    let samples_per_plane = if descriptor.interleaved {
        audio
            .frames()
            .checked_mul(u64::from(descriptor.channel_layout.channel_count()))
    } else {
        Some(audio.frames())
    }
    .ok_or_else(|| {
        KernelError::new(
            "reference_audio_size_overflow",
            "Audio sample count overflowed.",
        )
    })?;
    let required_bytes = samples_per_plane
        .checked_mul(4)
        .and_then(|bytes| usize::try_from(bytes).ok())
        .ok_or_else(|| {
            KernelError::new(
                "reference_audio_size_overflow",
                "Audio byte count overflowed.",
            )
        })?;

    let mut output_planes = Vec::with_capacity(audio.planes().len());
    for plane in audio.planes() {
        let source = plane.cpu_bytes().ok_or_else(|| {
            KernelError::new(
                "reference_cpu_buffer_required",
                "The audio gain reference kernel requires CPU-backed audio storage.",
            )
        })?;
        if source.len() < required_bytes {
            return Err(KernelError::new(
                "reference_audio_buffer_too_small",
                "An audio plane is shorter than its declared sample count.",
            ));
        }
        let mut bytes = source.to_vec();
        for (index, sample) in bytes[..required_bytes].chunks_exact_mut(4).enumerate() {
            if index & (CANCELLATION_CHECK_INTERVAL - 1) == 0 {
                ensure_not_cancelled(cancellation)?;
            }
            let value = f32::from_le_bytes(sample.try_into().expect("four-byte sample"));
            sample.copy_from_slice(&(value * gain).to_le_bytes());
        }
        let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
        output_planes.push(buffer.view(0, buffer.byte_len()).map_err(buffer_error)?);
    }
    AudioBlock::new(
        descriptor,
        audio.frames(),
        audio.timestamp().clone(),
        output_planes,
    )
    .map_err(buffer_error)
}

fn translate_geometry(
    geometry: &GeometryBuffer,
    offset: [f32; 3],
    cancellation: &CancellationToken,
) -> Result<GeometryBuffer, KernelError> {
    let mut attributes = geometry.attributes().to_vec();
    let position_index = attributes
        .iter()
        .position(|attribute| attribute.semantic == crate::AttributeSemantic::Position)
        .ok_or_else(|| {
            KernelError::new(
                "reference_geometry_position_missing",
                "The geometry translation reference kernel requires a position attribute.",
            )
        })?;
    let position = &attributes[position_index];
    if position.format != ComponentFormat::F32 || position.components < 3 {
        return Err(KernelError::new(
            "reference_geometry_position_unsupported",
            "The geometry position attribute must contain at least three F32 components.",
        ));
    }
    let source = position.buffer.cpu_bytes().ok_or_else(|| {
        KernelError::new(
            "reference_cpu_buffer_required",
            "The geometry translation reference kernel requires CPU-backed attribute storage.",
        )
    })?;
    let mut bytes = source.to_vec();
    let base_offset = usize::try_from(position.offset).map_err(|_| {
        KernelError::new(
            "reference_geometry_layout_unaddressable",
            "The geometry attribute offset cannot be represented by this platform.",
        )
    })?;
    let stride = usize::try_from(position.stride).map_err(|_| {
        KernelError::new(
            "reference_geometry_layout_unaddressable",
            "The geometry attribute stride cannot be represented by this platform.",
        )
    })?;
    let vertex_count = usize::try_from(geometry.vertex_count()).map_err(|_| {
        KernelError::new(
            "reference_geometry_layout_unaddressable",
            "The geometry vertex count cannot be represented by this platform.",
        )
    })?;
    for vertex in 0..vertex_count {
        if vertex & (CANCELLATION_CHECK_INTERVAL - 1) == 0 {
            ensure_not_cancelled(cancellation)?;
        }
        let base = vertex
            .checked_mul(stride)
            .and_then(|value| base_offset.checked_add(value))
            .ok_or_else(|| {
                KernelError::new(
                    "reference_geometry_layout_overflow",
                    "The geometry attribute offset overflows the platform address space.",
                )
            })?;
        for (axis, delta) in offset.iter().copied().enumerate() {
            let start = base + axis * 4;
            let value = f32::from_le_bytes(
                bytes[start..start + 4]
                    .try_into()
                    .expect("four-byte component"),
            );
            bytes[start..start + 4].copy_from_slice(&(value + delta).to_le_bytes());
        }
    }
    let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
    attributes[position_index].buffer = buffer.view(0, buffer.byte_len()).map_err(buffer_error)?;
    GeometryBuffer::new(
        geometry.topology(),
        geometry.vertex_count(),
        attributes,
        geometry.indices().cloned(),
    )
    .map_err(buffer_error)
}

fn cpu_view(bytes: Vec<u8>) -> Result<crate::BufferView, KernelError> {
    let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
    buffer.view(0, buffer.byte_len()).map_err(buffer_error)
}

fn reference_image_source() -> Result<ImageFrame, KernelError> {
    let width = 4u32;
    let height = 4u32;
    let row_stride = 20u64;
    let mut bytes = vec![0xCD; (row_stride * u64::from(height)) as usize];
    for y in 0..height as usize {
        for x in 0..width as usize {
            let base = y * row_stride as usize + x * 4;
            for channel in 0..4 {
                bytes[base + channel] = ((x * 17 + y * 29 + channel * 61 + 13) % 256) as u8;
            }
        }
    }
    ImageFrame::new(
        ImageDescriptor {
            width,
            height,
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
            buffer: cpu_view(bytes)?,
            width,
            height,
            row_stride,
            pixel_stride: 4,
        }],
    )
    .map_err(buffer_error)
}

fn reference_audio_source(request: &EvaluationRequest) -> Result<AudioBlock, KernelError> {
    let EvaluationRequest::Interval {
        interval,
        max_items,
    } = request
    else {
        return Err(KernelError::new(
            "reference_audio_source_request_unsupported",
            "The audio fixture requires an exact interval derived from AudioSamples.",
        ));
    };
    let expected_timebase = Rational {
        numerator: 48_000,
        denominator: 1,
    };
    let frame_count = interval.end.ticks.checked_sub(interval.start.ticks);
    if interval.start.timebase != expected_timebase
        || interval.end.timebase != expected_timebase
        || frame_count != Some(8)
        || max_items.get() < 8
    {
        return Err(KernelError::new(
            "reference_audio_source_request_mismatch",
            "The audio fixture requires an eight-frame interval at 48 kHz.",
        ));
    }
    let samples = [
        0.25_f32, -0.5, 1.5, -2.0, 0.75, -0.25, 2.0, -1.0, -1.5, 0.5, 1.25, -0.75, 0.0, 1.75, -2.0,
        0.25,
    ];
    let mut bytes = Vec::with_capacity(samples.len() * 4);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    AudioBlock::new(
        AudioDescriptor {
            sample_rate: 48_000,
            channel_layout: AudioChannelLayout::Stereo,
            sample_format: AudioSampleFormat::F32,
            interleaved: true,
        },
        8,
        interval.start.clone(),
        vec![cpu_view(bytes)?],
    )
    .map_err(buffer_error)
}

fn reference_geometry_source() -> Result<GeometryBuffer, KernelError> {
    let positions = [
        0.0_f32, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 1.0,
    ];
    let mut position_bytes = Vec::with_capacity(positions.len() * 4);
    for component in positions {
        position_bytes.extend_from_slice(&component.to_le_bytes());
    }
    let colors = [
        255, 0, 0, 255, 0, 255, 0, 255, 0, 0, 255, 255, 255, 255, 0, 255,
    ];
    GeometryBuffer::new(
        PrimitiveTopology::Points,
        4,
        vec![
            GeometryAttribute {
                semantic: crate::AttributeSemantic::Position,
                components: 3,
                format: ComponentFormat::F32,
                offset: 0,
                stride: 12,
                buffer: cpu_view(position_bytes)?,
            },
            GeometryAttribute {
                semantic: crate::AttributeSemantic::Color(0),
                components: 4,
                format: ComponentFormat::U8,
                offset: 0,
                stride: 4,
                buffer: cpu_view(colors.to_vec())?,
            },
        ],
        None,
    )
    .map_err(buffer_error)
}

fn ensure_not_cancelled(cancellation: &CancellationToken) -> Result<(), KernelError> {
    if cancellation.is_cancelled() {
        return Err(KernelError::new(
            "kernel_cancelled",
            "The reference CPU kernel was cancelled.",
        ));
    }
    Ok(())
}

fn buffer_error(error: BufferError) -> KernelError {
    KernelError::new(error.code, error.message)
}

#[cfg(test)]
mod resource_estimation_tests {
    use super::*;

    #[test]
    fn total_resource_estimate_rejects_integer_overflow() {
        let error = total_resource_estimate(u64::MAX, 1).unwrap_err();

        assert_eq!(error.code, "reference_resource_estimate_overflow");
    }

    #[test]
    fn text_estimates_cover_string_capacity_for_source_and_sink() {
        let mut source_text = String::with_capacity(128);
        source_text.push_str("short");
        let source_capacity = source_text.capacity();
        let source = ReferenceKernelInstance {
            operation: ReferenceInstanceOperation::TextSource { text: source_text },
        };
        let sink = ReferenceKernelInstance {
            operation: ReferenceInstanceOperation::TextSink,
        };
        let request = EvaluationRequest::At {
            time: MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        };
        let empty_inputs = KernelInputView::new();
        let mut sink_text = String::with_capacity(128);
        sink_text.push_str("short");
        let sink_capacity = sink_text.capacity();
        let input_value = MediaValue::Text(sink_text);
        let sink_inputs = BTreeMap::from([("text".to_owned(), vec![&input_value])]);

        for (estimate, expected_capacity) in [
            (
                source.estimate_resources(&request, &empty_inputs),
                source_capacity,
            ),
            (
                sink.estimate_resources(&request, &sink_inputs),
                sink_capacity.checked_mul(2).unwrap(),
            ),
        ] {
            assert_eq!(
                estimate,
                KernelResourceEstimate::Bounded {
                    requirements: ResourceRequirements {
                        cpu_threads: 1,
                        memory_bytes: u64::try_from(expected_capacity).unwrap(),
                        gpu_memory_bytes: 0,
                        gpu_required: false,
                    }
                }
            );
        }
    }

    #[test]
    fn text_sink_copy_estimate_rejects_overflow() {
        assert_eq!(checked_text_copy_bytes(u64::MAX, 2), None);
    }

    #[test]
    fn image_invert_instance_adds_static_baseline_to_dynamic_peak() {
        let image = reference_image_source().unwrap();
        let dynamic_peak = image.planes()[0].buffer.byte_len() * 2;
        let value = MediaValue::Image(image);
        let inputs = BTreeMap::from([("image".to_owned(), vec![&value])]);
        let instance = ReferenceKernelInstance {
            operation: ReferenceInstanceOperation::ImageInvert,
        };
        let request = EvaluationRequest::At {
            time: MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        };

        let estimate = instance.estimate_resources(&request, &inputs);

        assert_eq!(
            estimate,
            KernelResourceEstimate::Bounded {
                requirements: ResourceRequirements {
                    cpu_threads: 1,
                    memory_bytes: dynamic_peak + 256,
                    gpu_memory_bytes: 0,
                    gpu_required: false,
                }
            }
        );
    }

    #[test]
    fn image_invert_estimate_uses_logical_view_not_shared_backing_length() {
        let template = reference_image_source().unwrap();
        let backing = Buffer::from_cpu(Arc::<[u8]>::from(vec![0; 4096]));
        let view = backing.view(0, 80).unwrap();
        let image = ImageFrame::new(
            template.descriptor().clone(),
            vec![ImagePlane {
                buffer: view.clone(),
                width: 4,
                height: 4,
                row_stride: 20,
                pixel_stride: 4,
            }],
        )
        .unwrap();

        let (peak_bytes, _) = image_invert_resource_estimate(&image).unwrap();

        assert_eq!(view.backing_byte_len(), 4096);
        assert_eq!(view.byte_len(), 80);
        assert_eq!(peak_bytes, 160);
    }

    #[test]
    fn image_invert_estimate_scales_with_plane_buffer_length() {
        let small = reference_image_source().unwrap();
        let mut large_descriptor = small.descriptor().clone();
        large_descriptor.width = 32;
        large_descriptor.height = 32;
        let large = ImageFrame::new(
            large_descriptor,
            vec![ImagePlane {
                buffer: cpu_view(vec![0; 32 * 32 * 4]).unwrap(),
                width: 32,
                height: 32,
                row_stride: 32 * 4,
                pixel_stride: 4,
            }],
        )
        .unwrap();

        let (small_peak, small_baseline) = image_invert_resource_estimate(&small).unwrap();
        let (large_peak, large_baseline) = image_invert_resource_estimate(&large).unwrap();

        assert_eq!(small_peak, small.planes()[0].buffer.byte_len() * 2);
        assert_eq!(large_peak, 32 * 32 * 4 * 2);
        assert_eq!(small_baseline, 256);
        assert_eq!(large_baseline, 256);
        assert!(large_peak > small_peak);
    }

    #[test]
    fn audio_gain_estimate_scales_with_sample_frames_and_accounts_for_temporary_plane() {
        let frames = 1024u64;
        let timestamp = MediaTime {
            ticks: 0,
            timebase: Rational {
                numerator: 48_000,
                denominator: 1,
            },
        };
        let request = EvaluationRequest::AudioSamples {
            timestamp: timestamp.clone(),
            sample_rate: 48_000,
            frames,
        };
        let audio = AudioBlock::new(
            AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Stereo,
                sample_format: AudioSampleFormat::F32,
                interleaved: true,
            },
            frames,
            timestamp,
            vec![cpu_view(vec![0; frames as usize * 2 * 4]).unwrap()],
        )
        .unwrap();

        let (peak_bytes, baseline_bytes) =
            audio_gain_resource_estimate(&audio, &request).unwrap();

        assert_eq!(peak_bytes, frames * 2 * 4 * 2);
        assert_eq!(baseline_bytes, 256);
    }

    #[test]
    fn audio_gain_estimate_accounts_for_planar_output_and_one_temporary_plane() {
        let frames = 1024u64;
        let timestamp = MediaTime {
            ticks: 0,
            timebase: Rational {
                numerator: 48_000,
                denominator: 1,
            },
        };
        let request = EvaluationRequest::AudioSamples {
            timestamp: timestamp.clone(),
            sample_rate: 48_000,
            frames,
        };
        let audio = AudioBlock::new(
            AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Stereo,
                sample_format: AudioSampleFormat::F32,
                interleaved: false,
            },
            frames,
            timestamp,
            vec![
                cpu_view(vec![0; frames as usize * 4]).unwrap(),
                cpu_view(vec![0; frames as usize * 4]).unwrap(),
            ],
        )
        .unwrap();

        let (peak_bytes, baseline_bytes) =
            audio_gain_resource_estimate(&audio, &request).unwrap();

        assert_eq!(peak_bytes, frames * 4 * 2 + frames * 4);
        assert_eq!(baseline_bytes, 256);
    }

    #[test]
    fn geometry_translate_estimate_scales_with_position_attribute_size() {
        let vertex_count = 1024u64;
        let geometry = GeometryBuffer::new(
            PrimitiveTopology::Points,
            vertex_count,
            vec![GeometryAttribute {
                semantic: crate::AttributeSemantic::Position,
                components: 3,
                format: ComponentFormat::F32,
                offset: 0,
                stride: 12,
                buffer: cpu_view(vec![0; vertex_count as usize * 12]).unwrap(),
            }],
            None,
        )
        .unwrap();

        let (peak_bytes, baseline_bytes) = geometry_translate_resource_estimate(&geometry).unwrap();

        assert_eq!(peak_bytes, vertex_count * 12 * 2);
        assert_eq!(baseline_bytes, 512);
    }
}
