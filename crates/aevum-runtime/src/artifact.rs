use serde::{Deserialize, Serialize};

use crate::{
    AlphaMode, AudioBlock, AudioChannelLayout, AudioSampleFormat, BoundExecutionPlan, BufferView,
    ColorPrimaries, ColorRange, ComponentFormat, CpuExecutionResult, CustomPayload, ExecutionId,
    ExecutionState, GeometryBuffer, ImageDescriptor, ImageFrame, IndexFormat, KernelDeterminism,
    KernelError, MatrixCoefficients, MediaTime, MediaValue, PixelFormat, PrimitiveTopology,
    RequestWorkState, TransferFunction, VideoFrame,
};

pub const ARTIFACT_METADATA_VERSION: u32 = 1;

/// Opaque identity for one value in a requested execution output.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArtifactId(String);

impl ArtifactId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ArtifactId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Exact media time represented without conversion to floating-point seconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExactMediaTime {
    pub ticks: i64,
    pub timebase: ExactTimebase,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExactTimebase {
    pub numerator: i64,
    pub denominator: u64,
}

impl From<&aevum_core::Rational> for ExactTimebase {
    fn from(value: &aevum_core::Rational) -> Self {
        Self {
            numerator: value.numerator,
            denominator: value.denominator,
        }
    }
}

impl From<&MediaTime> for ExactMediaTime {
    fn from(value: &MediaTime) -> Self {
        Self {
            ticks: value.ticks,
            timebase: ExactTimebase {
                numerator: value.timebase.numerator,
                denominator: value.timebase.denominator,
            },
        }
    }
}

/// Exact evaluation request that produced one artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ArtifactEvaluationRequest {
    At {
        time: ExactMediaTime,
    },
    Interval {
        start: ExactMediaTime,
        end: ExactMediaTime,
        max_items: usize,
    },
    Frame {
        timestamp: ExactMediaTime,
        duration: ExactMediaTime,
    },
    AudioSamples {
        timestamp: ExactMediaTime,
        sample_rate: u32,
        frames: u64,
    },
    Stream {
        start: Option<ExactMediaTime>,
        end: Option<ExactMediaTime>,
        max_items: usize,
    },
}

impl From<&crate::EvaluationRequest> for ArtifactEvaluationRequest {
    fn from(value: &crate::EvaluationRequest) -> Self {
        match value {
            crate::EvaluationRequest::At { time } => Self::At { time: time.into() },
            crate::EvaluationRequest::Interval {
                interval,
                max_items,
            } => Self::Interval {
                start: (&interval.start).into(),
                end: (&interval.end).into(),
                max_items: max_items.get(),
            },
            crate::EvaluationRequest::Frame {
                timestamp,
                duration,
            } => Self::Frame {
                timestamp: timestamp.into(),
                duration: duration.into(),
            },
            crate::EvaluationRequest::AudioSamples {
                timestamp,
                sample_rate,
                frames,
            } => Self::AudioSamples {
                timestamp: timestamp.into(),
                sample_rate: *sample_rate,
                frames: *frames,
            },
            crate::EvaluationRequest::Stream {
                start,
                end,
                max_items,
            } => Self::Stream {
                start: start.as_ref().map(Into::into),
                end: end.as_ref().map(Into::into),
                max_items: max_items.get(),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKernelDeterminism {
    Deterministic,
    BackendDeterministic,
    Nondeterministic,
}

impl From<KernelDeterminism> for ArtifactKernelDeterminism {
    fn from(value: KernelDeterminism) -> Self {
        match value {
            KernelDeterminism::Deterministic => Self::Deterministic,
            KernelDeterminism::BackendDeterministic => Self::BackendDeterministic,
            KernelDeterminism::Nondeterministic => Self::Nondeterministic,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactKernelProvenance {
    pub implementation_id: String,
    pub implementation_version: u32,
    pub backend_id: String,
    pub determinism: ArtifactKernelDeterminism,
}

/// Terminal state of the exact root request associated with an artifact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactRequestState {
    Succeeded,
    Failed,
    Cancelled,
    Blocked,
    Pending,
    Ready,
    Running,
}

impl From<RequestWorkState> for ArtifactRequestState {
    fn from(value: RequestWorkState) -> Self {
        match value {
            RequestWorkState::Succeeded => Self::Succeeded,
            RequestWorkState::Failed => Self::Failed,
            RequestWorkState::Cancelled => Self::Cancelled,
            RequestWorkState::Blocked => Self::Blocked,
            RequestWorkState::Pending => Self::Pending,
            RequestWorkState::Ready => Self::Ready,
            RequestWorkState::Running => Self::Running,
        }
    }
}

/// The semantic role of one independently addressable payload segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "index", rename_all = "snake_case")]
pub enum ArtifactSegmentKind {
    ImagePlane(usize),
    AudioPlane(usize),
    GeometryAttribute(usize),
    GeometryIndices,
    VectorCommands,
    TextUtf8,
    EventPayload,
    CustomPayload,
}

/// Describes a byte range without reading or transferring its contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactSegmentDescriptor {
    pub index: usize,
    pub kind: ArtifactSegmentKind,
    pub offset: u64,
    pub byte_length: u64,
    pub backend_id: Option<String>,
    pub ready: bool,
    pub cpu_readable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactColorEncoding {
    pub primaries: ColorPrimaries,
    pub transfer: TransferFunction,
    pub matrix: MatrixCoefficients,
    pub range: ColorRange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactImageDescriptor {
    pub width: u32,
    pub height: u32,
    pub pixel_format: PixelFormat,
    pub color: ArtifactColorEncoding,
    pub alpha_mode: AlphaMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactImagePlane {
    pub segment_index: usize,
    pub width: u32,
    pub height: u32,
    pub row_stride: u64,
    pub pixel_stride: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactAudioDescriptor {
    pub sample_rate: u32,
    pub channel_layout: AudioChannelLayout,
    pub sample_format: AudioSampleFormat,
    pub interleaved: bool,
    pub frames: u64,
    pub timestamp: ExactMediaTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactAudioPlane {
    pub segment_index: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactGeometryAttribute {
    pub segment_index: usize,
    pub semantic: crate::AttributeSemantic,
    pub components: u8,
    pub format: ComponentFormat,
    pub offset: u64,
    pub stride: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactIndexBuffer {
    pub segment_index: usize,
    pub format: IndexFormat,
    pub count: u64,
}

/// Typed media metadata. Payload bytes are always described separately as segments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ArtifactMediaMetadata {
    Image {
        descriptor: ArtifactImageDescriptor,
        planes: Vec<ArtifactImagePlane>,
    },
    VideoFrame {
        descriptor: ArtifactImageDescriptor,
        planes: Vec<ArtifactImagePlane>,
        timestamp: ExactMediaTime,
        duration: ExactMediaTime,
    },
    AudioBlock {
        descriptor: ArtifactAudioDescriptor,
        planes: Vec<ArtifactAudioPlane>,
    },
    Geometry {
        topology: PrimitiveTopology,
        vertex_count: u64,
        attributes: Vec<ArtifactGeometryAttribute>,
        indices: Option<ArtifactIndexBuffer>,
    },
    Mask {
        descriptor: ArtifactImageDescriptor,
        planes: Vec<ArtifactImagePlane>,
    },
    VectorScene {
        version: u32,
        commands_segment: usize,
    },
    Text {
        utf8_byte_length: u64,
        text_segment: usize,
    },
    Event {
        payload_segment: usize,
    },
    Custom {
        type_id: String,
        version: u32,
        payload_segment: usize,
    },
}

/// Complete metadata for one value emitted by a requested graph output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactDescriptor {
    pub metadata_version: u32,
    pub id: ArtifactId,
    pub execution_id: ExecutionId,
    pub execution_state: ExecutionState,
    pub project_timebase: ExactTimebase,
    pub output_id: String,
    pub node_id: String,
    pub node_kind: String,
    pub node_definition_version: u32,
    pub kernel: ArtifactKernelProvenance,
    pub port_id: String,
    pub root_request_id: u64,
    pub origin_output_id: String,
    pub request: ArtifactEvaluationRequest,
    pub request_state: ArtifactRequestState,
    pub value_index: usize,
    pub media: ArtifactMediaMetadata,
    pub segments: Vec<ArtifactSegmentDescriptor>,
}

/// Describes every committed root-output value in one terminal result.
///
/// The caller must supply the exact bound plan used for the execution. The function verifies
/// output, node-definition, and kernel identity, but the result does not carry a plan fingerprint.
///
/// A failed or cancelled execution may still contain committed outputs from successful root
/// requests. Those artifacts retain the overall execution state and their own request state.
pub fn describe_execution_result(
    execution_id: &ExecutionId,
    bound_plan: &BoundExecutionPlan,
    result: &CpuExecutionResult,
) -> Result<Vec<ArtifactDescriptor>, KernelError> {
    let execution_state = crate::service::terminal_state(result);
    let project_timebase = ExactTimebase::from(&bound_plan.plan().timebase);
    let mut descriptors = Vec::new();

    for (root_index, root) in result.root_outputs.iter().enumerate() {
        let status = result.requests.iter().find(|status| {
            status.key.node_id == root.node_id && status.key.request == root.request
        });
        let Some(status) = status else {
            return Err(KernelError::new(
                "artifact_request_status_missing",
                "A committed root output has no matching terminal request status.",
            ));
        };
        if status.state != RequestWorkState::Succeeded {
            return Err(KernelError::new(
                "artifact_root_request_not_succeeded",
                "A root output was returned without a succeeded request state.",
            ));
        }

        let output_is_planned = bound_plan.plan().outputs.iter().any(|output| {
            output.id == root.output_id
                && output.node == root.node_id
                && output.port == root.port_id
        });
        if !output_is_planned {
            return Err(KernelError::new(
                "artifact_output_plan_mismatch",
                "A root output does not match an output declared by the bound execution plan.",
            ));
        }

        let Some(planned_node) = bound_plan
            .plan()
            .nodes
            .iter()
            .find(|node| node.id == root.node_id)
        else {
            return Err(KernelError::new(
                "artifact_node_plan_missing",
                "A root output references a node absent from the bound execution plan.",
            ));
        };
        let Some(executor) = bound_plan.executor(&root.node_id) else {
            return Err(KernelError::new(
                "artifact_kernel_binding_missing",
                "A root output node has no bound kernel executor.",
            ));
        };
        let kernel = executor.descriptor();
        if kernel.key.node_kind != planned_node.kind
            || kernel.key.node_definition_version != planned_node.definition_version
        {
            return Err(KernelError::new(
                "artifact_kernel_provenance_mismatch",
                "The bound kernel descriptor does not match the planned node definition.",
            ));
        }
        let kernel = ArtifactKernelProvenance {
            implementation_id: kernel.implementation_id.clone(),
            implementation_version: kernel.implementation_version,
            backend_id: kernel.backend_id.clone(),
            determinism: kernel.determinism.into(),
        };
        let request = ArtifactEvaluationRequest::from(&root.request.request);
        for (value_index, value) in root.values.iter().enumerate() {
            let (media, segments) = describe_media(value);
            descriptors.push(ArtifactDescriptor {
                metadata_version: ARTIFACT_METADATA_VERSION,
                id: ArtifactId(format!(
                    "artifact:{}:{root_index}:{value_index}",
                    execution_id.as_str()
                )),
                execution_id: execution_id.clone(),
                execution_state,
                project_timebase: project_timebase.clone(),
                output_id: root.output_id.clone(),
                node_id: root.node_id.clone(),
                node_kind: planned_node.kind.clone(),
                node_definition_version: planned_node.definition_version,
                kernel: kernel.clone(),
                port_id: root.port_id.clone(),
                root_request_id: root.request.root_request_id,
                origin_output_id: root.request.origin_output_id.clone(),
                request: request.clone(),
                request_state: status.state.into(),
                value_index,
                media,
                segments,
            });
        }
    }

    Ok(descriptors)
}

fn describe_media(value: &MediaValue) -> (ArtifactMediaMetadata, Vec<ArtifactSegmentDescriptor>) {
    let mut segments = Vec::new();
    let media = match value {
        MediaValue::Image(image) => {
            let (descriptor, planes) = describe_image(image, &mut segments);
            ArtifactMediaMetadata::Image { descriptor, planes }
        }
        MediaValue::VideoFrame(frame) => {
            let (descriptor, planes) = describe_image(&frame.image, &mut segments);
            ArtifactMediaMetadata::VideoFrame {
                descriptor,
                planes,
                timestamp: (&frame.timestamp).into(),
                duration: (&frame.duration).into(),
            }
        }
        MediaValue::AudioBlock(audio) => {
            let descriptor = audio.descriptor();
            let mut planes = Vec::with_capacity(audio.planes().len());
            for (plane_index, plane) in audio.planes().iter().enumerate() {
                let segment_index = push_buffer_segment(
                    &mut segments,
                    ArtifactSegmentKind::AudioPlane(plane_index),
                    plane,
                );
                planes.push(ArtifactAudioPlane { segment_index });
            }
            ArtifactMediaMetadata::AudioBlock {
                descriptor: ArtifactAudioDescriptor {
                    sample_rate: descriptor.sample_rate,
                    channel_layout: descriptor.channel_layout,
                    sample_format: descriptor.sample_format,
                    interleaved: descriptor.interleaved,
                    frames: audio.frames(),
                    timestamp: audio.timestamp().into(),
                },
                planes,
            }
        }
        MediaValue::Geometry(geometry) => describe_geometry(geometry, &mut segments),
        MediaValue::Mask(image) => {
            let (descriptor, planes) = describe_image(image, &mut segments);
            ArtifactMediaMetadata::Mask { descriptor, planes }
        }
        MediaValue::VectorScene(scene) => {
            let segment_index = push_buffer_segment(
                &mut segments,
                ArtifactSegmentKind::VectorCommands,
                &scene.commands,
            );
            ArtifactMediaMetadata::VectorScene {
                version: scene.version,
                commands_segment: segment_index,
            }
        }
        MediaValue::Text(text) => {
            let segment_index = segments.len();
            segments.push(ArtifactSegmentDescriptor {
                index: segment_index,
                kind: ArtifactSegmentKind::TextUtf8,
                offset: 0,
                byte_length: text.len() as u64,
                backend_id: None,
                ready: true,
                cpu_readable: true,
            });
            ArtifactMediaMetadata::Text {
                utf8_byte_length: text.len() as u64,
                text_segment: segment_index,
            }
        }
        MediaValue::Event(payload) => {
            let segment_index =
                push_buffer_segment(&mut segments, ArtifactSegmentKind::EventPayload, payload);
            ArtifactMediaMetadata::Event {
                payload_segment: segment_index,
            }
        }
        MediaValue::Custom(CustomPayload {
            type_id,
            version,
            buffer,
        }) => {
            let segment_index =
                push_buffer_segment(&mut segments, ArtifactSegmentKind::CustomPayload, buffer);
            ArtifactMediaMetadata::Custom {
                type_id: type_id.clone(),
                version: *version,
                payload_segment: segment_index,
            }
        }
    };
    (media, segments)
}

fn describe_image(
    image: &ImageFrame,
    segments: &mut Vec<ArtifactSegmentDescriptor>,
) -> (ArtifactImageDescriptor, Vec<ArtifactImagePlane>) {
    let descriptor = image.descriptor();
    let mut planes = Vec::with_capacity(image.planes().len());
    for (plane_index, plane) in image.planes().iter().enumerate() {
        let segment_index = push_buffer_segment(
            segments,
            ArtifactSegmentKind::ImagePlane(plane_index),
            &plane.buffer,
        );
        planes.push(ArtifactImagePlane {
            segment_index,
            width: plane.width,
            height: plane.height,
            row_stride: plane.row_stride,
            pixel_stride: plane.pixel_stride,
        });
    }
    (image_descriptor(descriptor), planes)
}

fn image_descriptor(descriptor: &ImageDescriptor) -> ArtifactImageDescriptor {
    ArtifactImageDescriptor {
        width: descriptor.width,
        height: descriptor.height,
        pixel_format: descriptor.pixel_format,
        color: ArtifactColorEncoding {
            primaries: descriptor.color.primaries,
            transfer: descriptor.color.transfer,
            matrix: descriptor.color.matrix,
            range: descriptor.color.range,
        },
        alpha_mode: descriptor.alpha_mode,
    }
}

fn describe_geometry(
    geometry: &GeometryBuffer,
    segments: &mut Vec<ArtifactSegmentDescriptor>,
) -> ArtifactMediaMetadata {
    let mut attributes = Vec::with_capacity(geometry.attributes().len());
    for (attribute_index, attribute) in geometry.attributes().iter().enumerate() {
        let segment_index = push_buffer_segment(
            segments,
            ArtifactSegmentKind::GeometryAttribute(attribute_index),
            &attribute.buffer,
        );
        attributes.push(ArtifactGeometryAttribute {
            segment_index,
            semantic: attribute.semantic.clone(),
            components: attribute.components,
            format: attribute.format,
            offset: attribute.offset,
            stride: attribute.stride,
        });
    }
    let indices = geometry.indices().map(|indices| {
        let segment_index = push_buffer_segment(
            segments,
            ArtifactSegmentKind::GeometryIndices,
            &indices.buffer,
        );
        ArtifactIndexBuffer {
            segment_index,
            format: indices.format,
            count: indices.count,
        }
    });
    ArtifactMediaMetadata::Geometry {
        topology: geometry.topology(),
        vertex_count: geometry.vertex_count(),
        attributes,
        indices,
    }
}

fn push_buffer_segment(
    segments: &mut Vec<ArtifactSegmentDescriptor>,
    kind: ArtifactSegmentKind,
    view: &BufferView,
) -> usize {
    let index = segments.len();
    segments.push(ArtifactSegmentDescriptor {
        index,
        kind,
        offset: view.offset(),
        byte_length: view.byte_len(),
        backend_id: view.backend_id().map(str::to_owned),
        ready: view.is_ready(),
        cpu_readable: view.cpu_bytes().is_some(),
    });
    index
}

#[cfg(test)]
mod tests {
    use std::{any::Any, collections::HashMap, num::NonZeroUsize, sync::Arc};

    use aevum_core::{Graph, Node, Output, PROJECT_FORMAT_VERSION, Project, Rational, plan_project};

    use crate::{
        AlphaMode, ArtifactEvaluationRequest, ArtifactKernelDeterminism, ArtifactMediaMetadata,
        ArtifactRequestState, ArtifactSegmentKind, AudioBlock, AudioChannelLayout, AudioDescriptor,
        AudioSampleFormat, BackendResource, BackendResourceFuture, BoundExecutionPlan, Buffer,
        BufferError, CancellationToken, ColorEncoding, ColorPrimaries, ColorRange,
        ComponentFormat, CpuExecutionResult, CustomPayload, EvaluationRequest, ExecutionId,
        ExecutionState, GeometryAttribute, GeometryBuffer, ImageDescriptor, ImageFrame, ImagePlane,
        IndexBuffer, IndexFormat, MatrixCoefficients, MediaTime, MediaValue, PixelFormat,
        PrimitiveTopology, RequestExecutionStatus, RequestWorkKey, RequestWorkState,
        ScheduledNodeRequest, TransferFunction, VectorScene, VideoFrame, bind_execution_plan,
        describe_execution_result, reference_kernel_catalog, REFERENCE_BACKEND_ID,
    };

    fn view(bytes: &[u8]) -> crate::BufferView {
        let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
        buffer.view(0, buffer.byte_len()).unwrap()
    }

    fn time(ticks: i64, numerator: i64, denominator: u64) -> MediaTime {
        MediaTime {
            ticks,
            timebase: Rational {
                numerator,
                denominator,
            },
        }
    }

    fn image() -> ImageFrame {
        ImageFrame::new(
            ImageDescriptor {
                width: 2,
                height: 1,
                pixel_format: PixelFormat::Rgba8,
                color: ColorEncoding {
                    primaries: ColorPrimaries::Custom(9),
                    transfer: TransferFunction::Pq,
                    matrix: MatrixCoefficients::Identity,
                    range: ColorRange::Full,
                },
                alpha_mode: AlphaMode::Straight,
            },
            vec![ImagePlane {
                buffer: view(&[1, 2, 3, 4, 5, 6, 7, 8]),
                width: 2,
                height: 1,
                row_stride: 8,
                pixel_stride: 4,
            }],
        )
        .unwrap()
    }

    #[derive(Debug)]
    struct OpaqueResource;

    impl BackendResource for OpaqueResource {
        fn backend_id(&self) -> &str {
            "test.opaque"
        }

        fn byte_len(&self) -> u64 {
            16
        }

        fn is_ready(&self) -> bool {
            false
        }

        fn wait_ready<'a>(&'a self, _cancellation: CancellationToken) -> BackendResourceFuture<'a> {
            Box::pin(std::future::pending::<Result<(), BufferError>>())
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn opaque_view() -> crate::BufferView {
        Buffer::from_backend(Arc::new(OpaqueResource))
            .view(0, 16)
            .unwrap()
    }

    fn result(values: Vec<MediaValue>) -> CpuExecutionResult {
        let request = ScheduledNodeRequest {
            root_request_id: 12,
            origin_output_id: "output".to_owned(),
            request: EvaluationRequest::Frame {
                timestamp: time(7, 24_000, 1001),
                duration: time(1, 24_000, 1001),
            },
        };
        CpuExecutionResult {
            root_outputs: vec![crate::RequestedRootOutput {
                output_id: "output".to_owned(),
                node_id: "node".to_owned(),
                port_id: "text".to_owned(),
                request: request.clone(),
                values,
            }],
            requests: vec![RequestExecutionStatus {
                key: RequestWorkKey {
                    node_id: "node".to_owned(),
                    request,
                },
                state: RequestWorkState::Succeeded,
            }],
            diagnostics: Vec::new(),
            cancelled: false,
        }
    }

    fn bound_plan() -> BoundExecutionPlan {
        let catalog = reference_kernel_catalog().unwrap();
        let project = Project {
            format_version: PROJECT_FORMAT_VERSION,
            id: "artifact-metadata-test".to_owned(),
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
            graph: Graph {
                nodes: vec![Node {
                    id: "node".to_owned(),
                    kind: "reference.text_source".to_owned(),
                    definition_version: 1,
                    parameters: serde_json::Map::from_iter([(
                        "text".to_owned(),
                        serde_json::json!("artifact metadata"),
                    )]),
                }],
                connections: Vec::new(),
                outputs: vec![Output {
                    id: "output".to_owned(),
                    node: "node".to_owned(),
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

    fn execution_id() -> ExecutionId {
        serde_json::from_str("\"exec-test-1\"").unwrap()
    }

    #[test]
    fn describes_every_media_variant_with_typed_metadata() {
        let image = image();
        let video = VideoFrame::new(
            image.clone(),
            time(7, 24_000, 1001),
            time(1, 24_000, 1001),
        )
        .unwrap();
        let audio = AudioBlock::new(
            AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Discrete(3),
                sample_format: AudioSampleFormat::I24,
                interleaved: false,
            },
            4,
            time(5, 48_000, 1),
            vec![view(&[1; 12]), view(&[2; 12]), view(&[3; 12])],
        )
        .unwrap();
        let geometry = GeometryBuffer::new(
            PrimitiveTopology::Triangles,
            3,
            vec![GeometryAttribute {
                semantic: crate::AttributeSemantic::TexCoord(1),
                components: 2,
                format: ComponentFormat::F32,
                offset: 0,
                stride: 8,
                buffer: view(&[0; 24]),
            }],
            Some(IndexBuffer {
                format: IndexFormat::U16,
                count: 3,
                buffer: view(&[0, 1, 2, 0, 1, 2]),
            }),
        )
        .unwrap();
        let values = vec![
            MediaValue::Image(image.clone()),
            MediaValue::VideoFrame(video),
            MediaValue::AudioBlock(audio),
            MediaValue::Geometry(geometry),
            MediaValue::Mask(image),
            MediaValue::VectorScene(VectorScene {
                version: 3,
                commands: view(&[1, 2, 3]),
            }),
            MediaValue::Text("映像".to_owned()),
            MediaValue::Event(view(&[4, 5])),
            MediaValue::Custom(CustomPayload {
                type_id: "vendor.custom".to_owned(),
                version: 2,
                buffer: view(&[6, 7, 8]),
            }),
        ];
        let described = values
            .iter()
            .map(super::describe_media)
            .collect::<Vec<_>>();

        assert_eq!(described.len(), 9);
        assert!(matches!(
            &described[0].0,
            ArtifactMediaMetadata::Image { .. }
        ));
        assert!(matches!(
            &described[1].0,
            ArtifactMediaMetadata::VideoFrame { .. }
        ));
        assert!(matches!(
            &described[2].0,
            ArtifactMediaMetadata::AudioBlock { .. }
        ));
        assert!(matches!(
            &described[3].0,
            ArtifactMediaMetadata::Geometry { .. }
        ));
        assert!(matches!(
            &described[4].0,
            ArtifactMediaMetadata::Mask { .. }
        ));
        assert!(matches!(
            &described[5].0,
            ArtifactMediaMetadata::VectorScene { .. }
        ));
        assert!(matches!(
            &described[6].0,
            ArtifactMediaMetadata::Text { .. }
        ));
        assert!(matches!(
            &described[7].0,
            ArtifactMediaMetadata::Event { .. }
        ));
        assert!(matches!(
            &described[8].0,
            ArtifactMediaMetadata::Custom { .. }
        ));

        let image_json = serde_json::to_value(&described[0].0).unwrap();
        let image_segments = serde_json::to_value(&described[0].1).unwrap();
        let video_json = serde_json::to_value(&described[1].0).unwrap();
        let audio_json = serde_json::to_value(&described[2].0).unwrap();
        let geometry_json = serde_json::to_value(&described[3].0).unwrap();
        let vector_json = serde_json::to_value(&described[5].0).unwrap();
        let text_json = serde_json::to_value(&described[6].0).unwrap();
        let custom_json = serde_json::to_value(&described[8].0).unwrap();

        assert_eq!(image_json["descriptor"]["width"], 2);
        assert_eq!(image_json["descriptor"]["height"], 1);
        assert_eq!(image_json["descriptor"]["pixel_format"], "rgba8");
        assert_eq!(image_json["descriptor"]["alpha_mode"], "straight");
        assert_eq!(
            image_json["descriptor"]["color"]["primaries"]["kind"],
            "custom"
        );
        assert_eq!(image_json["descriptor"]["color"]["primaries"]["value"], 9);
        assert_eq!(image_json["planes"][0]["row_stride"], 8);
        assert_eq!(image_segments[0]["kind"]["kind"], "image_plane");
        assert_eq!(image_segments[0]["kind"]["index"], 0);
        assert_eq!(image_segments[0]["offset"], 0);
        assert_eq!(image_segments[0]["byte_length"], 8);
        assert!(described[0].1[0].cpu_readable);

        assert_eq!(video_json["timestamp"]["ticks"], 7);
        assert_eq!(video_json["timestamp"]["timebase"]["numerator"], 24_000);
        assert_eq!(video_json["timestamp"]["timebase"]["denominator"], 1001);
        assert_eq!(video_json["duration"]["ticks"], 1);

        assert_eq!(audio_json["descriptor"]["sample_rate"], 48_000);
        assert_eq!(audio_json["descriptor"]["frames"], 4);
        assert_eq!(audio_json["descriptor"]["timestamp"]["ticks"], 5);
        assert_eq!(
            audio_json["descriptor"]["timestamp"]["timebase"]["numerator"],
            48_000
        );
        assert_eq!(
            audio_json["descriptor"]["channel_layout"]["kind"],
            "discrete"
        );
        assert_eq!(audio_json["planes"].as_array().unwrap().len(), 3);

        assert_eq!(geometry_json["topology"], "triangles");
        assert_eq!(geometry_json["vertex_count"], 3);
        assert_eq!(
            geometry_json["attributes"][0]["semantic"]["kind"],
            "tex_coord"
        );
        assert_eq!(geometry_json["attributes"][0]["components"], 2);
        assert_eq!(geometry_json["attributes"][0]["stride"], 8);
        assert_eq!(geometry_json["indices"]["format"], "u16");
        assert_eq!(geometry_json["indices"]["count"], 3);

        assert_eq!(vector_json["version"], 3);
        assert_eq!(text_json["utf8_byte_length"], "映像".len() as u64);
        assert!(described[6].1[0].cpu_readable);
        assert!(matches!(
            &described[7].1[0].kind,
            ArtifactSegmentKind::EventPayload
        ));
        assert!(matches!(
            &described[8].1[0].kind,
            ArtifactSegmentKind::CustomPayload
        ));
        assert_eq!(custom_json["type_id"], "vendor.custom");
        assert_eq!(custom_json["version"], 2);
    }

    #[test]
    fn describes_execution_result_with_bound_plan_provenance() {
        let result = result(vec![MediaValue::Text("映像".to_owned())]);
        let bound_plan = bound_plan();
        let descriptors = describe_execution_result(
            &execution_id(),
            &bound_plan,
            &result,
        )
        .unwrap();

        assert_eq!(descriptors.len(), 1);
        assert_eq!(descriptors[0].metadata_version, 1);
        assert_eq!(descriptors[0].execution_id.as_str(), "exec-test-1");
        assert_eq!(descriptors[0].execution_state, ExecutionState::Succeeded);
        assert_eq!(
            descriptors[0].project_timebase,
            crate::ExactTimebase {
                numerator: 30,
                denominator: 1
            }
        );
        assert_eq!(descriptors[0].output_id, "output");
        assert_eq!(descriptors[0].node_id, "node");
        assert_eq!(descriptors[0].node_kind, "reference.text_source");
        assert_eq!(descriptors[0].node_definition_version, 1);
        assert_eq!(
            descriptors[0].kernel.implementation_id,
            "aevum.reference.reference_text_source"
        );
        assert_eq!(descriptors[0].kernel.implementation_version, 1);
        assert_eq!(descriptors[0].kernel.backend_id, REFERENCE_BACKEND_ID);
        assert_eq!(
            descriptors[0].kernel.determinism,
            ArtifactKernelDeterminism::Deterministic
        );
        assert_eq!(
            ArtifactKernelDeterminism::from(crate::KernelDeterminism::BackendDeterministic),
            ArtifactKernelDeterminism::BackendDeterministic
        );
        assert_eq!(
            ArtifactKernelDeterminism::from(crate::KernelDeterminism::Nondeterministic),
            ArtifactKernelDeterminism::Nondeterministic
        );
        assert_eq!(descriptors[0].port_id, "text");
        assert_eq!(descriptors[0].root_request_id, 12);
        assert_eq!(descriptors[0].origin_output_id, "output");
        assert_eq!(
            descriptors[0].request_state,
            ArtifactRequestState::Succeeded
        );
        assert_eq!(descriptors[0].value_index, 0);
        assert!(matches!(
            &descriptors[0].request,
            ArtifactEvaluationRequest::Frame {
                timestamp: crate::ExactMediaTime {
                    ticks: 7,
                    timebase: crate::ExactTimebase {
                        numerator: 24_000,
                        denominator: 1001
                    }
                },
                ..
            }
        ));
        assert!(matches!(
            &descriptors[0].media,
            ArtifactMediaMetadata::Text { .. }
        ));
        assert!(
            descriptors[0]
                .id
                .as_str()
                .starts_with("artifact:exec-test-1:")
        );
        assert_eq!(descriptors[0].segments[0].offset, 0);
        assert_eq!(descriptors[0].segments[0].byte_length, "映像".len() as u64);
        assert!(descriptors[0].segments[0].cpu_readable);

        let serialized = serde_json::to_value(&descriptors).unwrap();
        assert_eq!(serialized[0]["project_timebase"]["numerator"], 30);
        assert_eq!(serialized[0]["node_kind"], "reference.text_source");
        assert_eq!(
            serialized[0]["kernel"]["implementation_id"],
            "aevum.reference.reference_text_source"
        );
        assert_eq!(serialized[0]["execution_id"], "exec-test-1");
        let round_tripped_id: crate::ArtifactId =
            serde_json::from_value(serialized[0]["id"].clone()).unwrap();
        assert_eq!(round_tripped_id, descriptors[0].id);

        let repeated = describe_execution_result(
            &execution_id(),
            &bound_plan,
            &result,
        )
        .unwrap();
        assert_eq!(descriptors[0].id, repeated[0].id);
    }

    #[test]
    fn describes_each_plane_of_multiplanar_images_independently() {
        let image = ImageFrame::new(
            ImageDescriptor {
                width: 2,
                height: 2,
                pixel_format: PixelFormat::Nv12,
                color: ColorEncoding {
                    primaries: ColorPrimaries::Bt709,
                    transfer: TransferFunction::Bt1886,
                    matrix: MatrixCoefficients::Bt709,
                    range: ColorRange::Limited,
                },
                alpha_mode: AlphaMode::None,
            },
            vec![
                ImagePlane {
                    buffer: view(&[1, 2, 3, 4]),
                    width: 2,
                    height: 2,
                    row_stride: 2,
                    pixel_stride: 1,
                },
                ImagePlane {
                    buffer: view(&[5, 6]),
                    width: 1,
                    height: 1,
                    row_stride: 2,
                    pixel_stride: 2,
                },
            ],
        )
        .unwrap();
        let (media, segments) =
            super::describe_media(&MediaValue::Image(image));
        assert_eq!(segments.len(), 2);
        let ArtifactMediaMetadata::Image { planes, .. } = &media else {
            panic!("The output must remain an image artifact.");
        };
        assert_eq!(planes.len(), 2);
        assert_eq!((planes[0].width, planes[0].height), (2, 2));
        assert_eq!((planes[1].width, planes[1].height), (1, 1));
        assert_eq!(planes[0].segment_index, 0);
        assert_eq!(planes[1].segment_index, 1);
        assert!(matches!(
            &segments[0].kind,
            ArtifactSegmentKind::ImagePlane(0)
        ));
        assert!(matches!(
            &segments[1].kind,
            ArtifactSegmentKind::ImagePlane(1)
        ));
    }

    #[test]
    fn describes_opaque_backend_segments_without_waiting_or_mapping() {
        let (_, segments) =
            super::describe_media(&MediaValue::Event(opaque_view()));
        let segment = &segments[0];
        assert_eq!(segment.backend_id.as_deref(), Some("test.opaque"));
        assert_eq!(segment.byte_length, 16);
        assert!(!segment.ready);
        assert!(!segment.cpu_readable);
    }

    #[test]
    fn preserves_committed_partial_outputs_of_failed_executions() {
        let mut result = result(vec![MediaValue::Text("committed".to_owned())]);
        result.diagnostics.push(crate::KernelError::new(
            "another_request_failed",
            "A separate request failed.",
        ));
        result.requests.push(RequestExecutionStatus {
            key: RequestWorkKey {
                node_id: "other".to_owned(),
                request: ScheduledNodeRequest {
                    root_request_id: 13,
                    origin_output_id: "other-output".to_owned(),
                    request: EvaluationRequest::At {
                        time: time(0, 30, 1),
                    },
                },
            },
            state: RequestWorkState::Failed,
        });

        let descriptors = describe_execution_result(
            &execution_id(),
            &bound_plan(),
            &result,
        )
        .unwrap();
        assert_eq!(descriptors.len(), 1);
        assert_eq!(descriptors[0].execution_state, ExecutionState::Failed);
        assert_eq!(
            descriptors[0].request_state,
            ArtifactRequestState::Succeeded
        );
    }

    #[test]
    fn rejects_output_not_declared_by_bound_plan() {
        let mut result = result(vec![MediaValue::Text("value".to_owned())]);
        result.root_outputs[0].port_id = "image".to_owned();
        let error = describe_execution_result(
            &execution_id(),
            &bound_plan(),
            &result,
        )
        .unwrap_err();
        assert_eq!(error.code, "artifact_output_plan_mismatch");
    }

    #[test]
    fn rejects_a_committed_output_without_a_matching_terminal_request() {
        let mut result = result(vec![MediaValue::Text("value".to_owned())]);
        result.requests.clear();
        let error = describe_execution_result(
            &execution_id(),
            &bound_plan(),
            &result,
        )
        .unwrap_err();
        assert_eq!(error.code, "artifact_request_status_missing");
    }

    #[test]
    fn rejects_root_output_whose_request_did_not_succeed() {
        let mut result = result(vec![MediaValue::Text("invalid".to_owned())]);
        result.requests[0].state = RequestWorkState::Failed;
        let error =
            describe_execution_result(
                &execution_id(),
                &bound_plan(),
                &result,
            )
            .unwrap_err();
        assert_eq!(error.code, "artifact_root_request_not_succeeded");
    }

    #[test]
    fn serializes_every_evaluation_request_kind_without_float_conversion() {
        let requests = [
            crate::EvaluationRequest::At {
                time: time(2, 30, 1),
            },
            crate::EvaluationRequest::Interval {
                interval: crate::TimeInterval::new(
                    time(1, 30, 1),
                    time(3, 30, 1),
                )
                .unwrap(),
                max_items: NonZeroUsize::new(4).unwrap(),
            },
            crate::EvaluationRequest::Frame {
                timestamp: time(1, 24, 1),
                duration: time(1, 24, 1),
            },
            crate::EvaluationRequest::AudioSamples {
                timestamp: time(0, 48_000, 1),
                sample_rate: 48_000,
                frames: 512,
            },
            crate::EvaluationRequest::Stream {
                start: Some(time(0, 30, 1)),
                end: None,
                max_items: NonZeroUsize::new(8).unwrap(),
            },
        ];
        for request in requests {
            let metadata = ArtifactEvaluationRequest::from(&request);
            let value = serde_json::to_value(metadata).unwrap();
            assert!(value.get("kind").is_some());
            assert!(value.to_string().contains("timebase"));
            assert!(!value.to_string().contains("seconds"));
        }
    }
}
