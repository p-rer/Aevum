use std::{
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
};

use serde::Serialize;

use crate::{
    ArtifactDescriptor, ArtifactId, ArtifactSegmentKind, BoundExecutionPlan, BufferView,
    CpuExecutionResult, ExecutionId, ExecutionState, KernelError, MediaValue,
    RequestExecutionStatus, RequestWorkState, describe_execution_result,
};

/// Bounds retained artifact payloads and descriptor responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtifactStoreLimits {
    pub max_artifacts: NonZeroUsize,
    /// Sum of retained backing-resource lengths and text capacities.
    pub max_retained_bytes: u64,
    pub max_descriptor_page_size: NonZeroUsize,
    /// Maximum number of payload bytes returned by one range read.
    pub max_chunk_bytes: NonZeroUsize,
}

impl Default for ArtifactStoreLimits {
    fn default() -> Self {
        Self {
            max_artifacts: NonZeroUsize::new(512).unwrap(),
            max_retained_bytes: 512 * 1024 * 1024,
            max_descriptor_page_size: NonZeroUsize::new(64).unwrap(),
            max_chunk_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
        }
    }
}

/// One bounded page of artifact descriptors. The cursor is the final returned ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ArtifactDescriptorPage {
    pub descriptors: Vec<ArtifactDescriptor>,
    pub next_cursor: Option<ArtifactId>,
}

/// Non-payload execution information returned when a terminal result is ingested.
#[derive(Debug)]
pub struct ArtifactIngestReport {
    pub artifact_ids: Vec<ArtifactId>,
    pub execution_state: ExecutionState,
    pub requests: Vec<RequestExecutionStatus>,
    pub diagnostics: Vec<KernelError>,
    pub cancelled: bool,
}

struct StoredArtifact {
    descriptor: ArtifactDescriptor,
    _value: MediaValue,
    retained_bytes: u64,
}

/// Process-local owner of completed artifact values and their descriptors.
///
/// Ingestion moves values into the store without copying media buffers. Payload bytes are not
/// included in descriptor pages. Retained-byte accounting deliberately overcounts shared backing
/// buffers by charging each retained view for its full backing-resource length.
pub struct ArtifactStore {
    limits: ArtifactStoreLimits,
    entries: HashMap<ArtifactId, StoredArtifact>,
    order: Vec<ArtifactId>,
    by_execution: HashMap<ExecutionId, Vec<ArtifactId>>,
    retained_bytes: u64,
}

impl Default for ArtifactStore {
    fn default() -> Self {
        Self::new()
    }
}

impl ArtifactStore {
    pub fn new() -> Self {
        Self::with_limits(ArtifactStoreLimits::default())
    }

    pub fn with_limits(limits: ArtifactStoreLimits) -> Self {
        Self {
            limits,
            entries: HashMap::new(),
            order: Vec::new(),
            by_execution: HashMap::new(),
            retained_bytes: 0,
        }
    }

    pub fn limits(&self) -> &ArtifactStoreLimits {
        &self.limits
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    /// Counts committed root-output values in a terminal result.
    pub fn estimate_result_artifact_count(
        result: &CpuExecutionResult,
    ) -> Result<usize, KernelError> {
        result
            .root_outputs
            .iter()
            .try_fold(0usize, |total, root| {
                total.checked_add(root.values.len()).ok_or_else(|| {
                    KernelError::new(
                        "artifact_count_overflow",
                        "The terminal result's artifact count overflows usize.",
                    )
                })
            })
    }

    /// Estimates the payload bytes charged by this store for a terminal result.
    ///
    /// Descriptor and object overhead are excluded, and shared backing resources are charged
    /// once per retained view, matching ingestion accounting.
    pub fn estimate_result_bytes(result: &CpuExecutionResult) -> Result<u64, KernelError> {
        result
            .root_outputs
            .iter()
            .flat_map(|root| root.values.iter())
            .try_fold(0u64, |total, value| {
                let value_bytes = retained_payload_bytes(value)?;
                total.checked_add(value_bytes).ok_or_else(|| {
                    KernelError::new(
                        "artifact_retained_bytes_overflow",
                        "The terminal result's retained-byte estimate overflows u64.",
                    )
                })
            })
    }

    /// Moves committed values into the store only after descriptor and capacity validation.
    ///
    /// On success, the result option becomes None. On every error, the original result remains
    /// present and owned by the caller.
    pub fn ingest(
        &mut self,
        execution_id: &ExecutionId,
        bound_plan: &BoundExecutionPlan,
        result: &mut Option<CpuExecutionResult>,
    ) -> Result<ArtifactIngestReport, KernelError> {
        let result_ref = result.as_ref().ok_or_else(|| {
            KernelError::new(
                "artifact_result_missing",
                "No terminal execution result was supplied for artifact ingestion.",
            )
        })?;

        if execution_id.as_str().is_empty() {
            return Err(KernelError::new(
                "artifact_execution_id_invalid",
                "Artifact ingestion requires a non-empty execution ID.",
            ));
        }
        if result_ref.requests.iter().any(|status| {
            matches!(
                status.state,
                RequestWorkState::Pending | RequestWorkState::Ready | RequestWorkState::Running
            )
        }) {
            return Err(KernelError::new(
                "artifact_result_not_terminal",
                "Artifact ingestion accepts terminal execution results only.",
            ));
        }

        let value_count = result_ref
            .root_outputs
            .iter()
            .try_fold(0usize, |count, root| count.checked_add(root.values.len()))
            .ok_or_else(|| {
                KernelError::new(
                    "artifact_count_overflow",
                    "The number of committed artifact values overflows usize.",
                )
            })?;
        if value_count == 0 {
            return Err(KernelError::new(
                "artifact_no_committed_outputs",
                "The terminal result contains no committed root-output values.",
            ));
        }

        let new_count = self.entries.len().checked_add(value_count).ok_or_else(|| {
            KernelError::new(
                "artifact_count_overflow",
                "The retained artifact count overflows usize.",
            )
        })?;
        if new_count > self.limits.max_artifacts.get() {
            return Err(KernelError::new(
                "artifact_count_limit_exceeded",
                "The artifact store reached its configured artifact-count limit.",
            ));
        }

        let mut per_artifact_bytes = Vec::with_capacity(value_count);
        let mut added_bytes = 0u64;
        for value in result_ref
            .root_outputs
            .iter()
            .flat_map(|root| root.values.iter())
        {
            let bytes = retained_payload_bytes(value)?;
            added_bytes = added_bytes.checked_add(bytes).ok_or_else(|| {
                KernelError::new(
                    "artifact_retained_bytes_overflow",
                    "The retained artifact byte estimate overflows u64.",
                )
            })?;
            per_artifact_bytes.push(bytes);
        }

        let new_retained_bytes = self
            .retained_bytes
            .checked_add(added_bytes)
            .ok_or_else(|| {
                KernelError::new(
                    "artifact_retained_bytes_overflow",
                    "The artifact store retained-byte total overflows u64.",
                )
            })?;
        if new_retained_bytes > self.limits.max_retained_bytes {
            return Err(KernelError::new(
                "artifact_retained_bytes_limit_exceeded",
                "The artifact store reached its configured retained-byte limit.",
            ));
        }

        let descriptors = describe_execution_result(execution_id, bound_plan, result_ref)?;
        if descriptors.len() != value_count {
            return Err(KernelError::new(
                "artifact_descriptor_value_mismatch",
                "Artifact descriptor count does not match committed root-output values.",
            ));
        }

        let mut incoming_ids = HashSet::with_capacity(descriptors.len());
        for descriptor in &descriptors {
            if self.entries.contains_key(&descriptor.id)
                || !incoming_ids.insert(descriptor.id.clone())
            {
                return Err(KernelError::new(
                    "artifact_id_collision",
                    "An artifact ID is already retained by this store.",
                ));
            }
        }

        let Some(owned_result) = result.take() else {
            return Err(KernelError::new(
                "artifact_result_missing",
                "The terminal result was no longer available for artifact ingestion.",
            ));
        };
        let execution_state = crate::service::terminal_state(&owned_result);
        let CpuExecutionResult {
            root_outputs,
            requests,
            diagnostics,
            cancelled,
        } = owned_result;
        let values = root_outputs
            .into_iter()
            .flat_map(|root| root.values.into_iter());

        let mut artifact_ids = Vec::with_capacity(descriptors.len());
        for ((descriptor, retained_bytes), value) in
            descriptors.into_iter().zip(per_artifact_bytes).zip(values)
        {
            let id = descriptor.id.clone();
            let _ = self.entries.insert(
                id.clone(),
                StoredArtifact {
                    descriptor,
                    _value: value,
                    retained_bytes,
                },
            );
            self.order.push(id.clone());
            self.by_execution
                .entry(execution_id.clone())
                .or_default()
                .push(id.clone());
            artifact_ids.push(id);
        }
        self.retained_bytes = new_retained_bytes;
        Ok(ArtifactIngestReport {
            artifact_ids,
            execution_state,
            requests,
            diagnostics,
            cancelled,
        })
    }

    /// Reads a bounded byte range relative to one declared artifact segment.
    ///
    /// Only CPU-readable payloads are returned. Backend resources are never waited on, mapped,
    /// or transferred implicitly. A zero-length range is valid at any offset through the
    /// segment's exact end.
    pub fn read_segment_range(
        &self,
        id: &ArtifactId,
        segment_index: usize,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, KernelError> {
        let stored = self.entries.get(id).ok_or_else(|| {
            KernelError::new(
                "artifact_not_found",
                "The requested artifact ID is not retained by this store.",
            )
        })?;
        let segment = stored
            .descriptor
            .segments
            .get(segment_index)
            .ok_or_else(|| {
                KernelError::new(
                    "artifact_segment_not_found",
                    "The requested segment index is not present in this artifact.",
                )
            })?;
        if segment.index != segment_index {
            return Err(KernelError::new(
                "artifact_store_inconsistent",
                "The artifact segment index does not match its descriptor position.",
            ));
        }
        if length > self.limits.max_chunk_bytes.get() {
            return Err(KernelError::new(
                "artifact_chunk_limit_exceeded",
                "The requested byte range exceeds the configured chunk-size limit.",
            ));
        }
        let length_u64 = u64::try_from(length).map_err(|_| {
            KernelError::new(
                "artifact_range_overflow",
                "The requested byte length cannot be represented as u64.",
            )
        })?;
        let end = offset.checked_add(length_u64).ok_or_else(|| {
            KernelError::new(
                "artifact_range_overflow",
                "The requested byte range overflows u64.",
            )
        })?;
        if offset > segment.byte_length || end > segment.byte_length {
            return Err(KernelError::new(
                "artifact_range_out_of_bounds",
                "The requested byte range exceeds the selected segment.",
            ));
        }

        let source = match (&stored._value, &segment.kind) {
            (MediaValue::Text(text), ArtifactSegmentKind::TextUtf8) => text.as_bytes(),
            (MediaValue::Text(_), _) | (_, ArtifactSegmentKind::TextUtf8) => {
                return Err(KernelError::new(
                    "artifact_segment_value_mismatch",
                    "The segment kind does not match the retained artifact value.",
                ));
            }
            (value, kind) => {
                let view = segment_buffer_view(value, kind).ok_or_else(|| {
                    KernelError::new(
                        "artifact_segment_value_mismatch",
                        "The segment kind does not match the retained artifact value.",
                    )
                })?;
                if view.offset() != segment.offset || view.byte_len() != segment.byte_length {
                    return Err(KernelError::new(
                        "artifact_store_inconsistent",
                        "The segment descriptor does not match its retained buffer view.",
                    ));
                }
                let Some(bytes) = view.cpu_bytes() else {
                    let (code, message) = if view.backend_id().is_some() {
                        (
                            "artifact_backend_read_unsupported",
                            "The selected segment is backed by an opaque backend resource.",
                        )
                    } else {
                        (
                            "artifact_segment_not_cpu_readable",
                            "The selected segment does not expose CPU-readable bytes.",
                        )
                    };
                    return Err(KernelError::new(code, message));
                };
                bytes
            }
        };
        if u64::try_from(source.len()).ok() != Some(segment.byte_length) {
            return Err(KernelError::new(
                "artifact_store_inconsistent",
                "The segment byte length does not match its retained payload.",
            ));
        }

        let start = usize::try_from(offset).map_err(|_| {
            KernelError::new(
                "artifact_range_not_addressable",
                "The requested range offset cannot fit in usize.",
            )
        })?;
        let end = usize::try_from(end).map_err(|_| {
            KernelError::new(
                "artifact_range_not_addressable",
                "The requested range end cannot fit in usize.",
            )
        })?;
        source.get(start..end).map(<[u8]>::to_vec).ok_or_else(|| {
            KernelError::new(
                "artifact_store_inconsistent",
                "The validated segment range cannot be addressed in the retained payload.",
            )
        })
    }

    pub fn get_descriptor(&self, id: &ArtifactId) -> Result<&ArtifactDescriptor, KernelError> {
        self.entries
            .get(id)
            .map(|stored| &stored.descriptor)
            .ok_or_else(|| {
                KernelError::new(
                    "artifact_not_found",
                    "The requested artifact ID is not retained by this store.",
                )
            })
    }

    pub fn list_descriptors(
        &self,
        after: Option<&ArtifactId>,
        limit: NonZeroUsize,
    ) -> Result<ArtifactDescriptorPage, KernelError> {
        if limit > self.limits.max_descriptor_page_size {
            return Err(KernelError::new(
                "artifact_page_limit_exceeded",
                "The requested descriptor page exceeds the configured page-size limit.",
            ));
        }

        let start = match after {
            Some(cursor) => self
                .order
                .iter()
                .position(|id| id == cursor)
                .map(|index| index + 1)
                .ok_or_else(|| {
                    KernelError::new(
                        "artifact_cursor_not_found",
                        "The descriptor pagination cursor is not retained by this store.",
                    )
                })?,
            None => 0,
        };
        let end = start.saturating_add(limit.get()).min(self.order.len());
        let page_ids = &self.order[start..end];
        let mut descriptors = Vec::with_capacity(page_ids.len());
        for id in page_ids {
            let Some(stored) = self.entries.get(id) else {
                return Err(KernelError::new(
                    "artifact_store_inconsistent",
                    "The artifact order index references a missing store entry.",
                ));
            };
            descriptors.push(stored.descriptor.clone());
        }
        let next_cursor = if end < self.order.len() {
            page_ids.last().cloned()
        } else {
            None
        };

        Ok(ArtifactDescriptorPage {
            descriptors,
            next_cursor,
        })
    }

    pub fn remove(&mut self, id: &ArtifactId) -> Result<(), KernelError> {
        let Some(stored) = self.entries.get(id) else {
            return Err(KernelError::new(
                "artifact_not_found",
                "The requested artifact ID is not retained by this store.",
            ));
        };
        let retained_bytes = stored.retained_bytes;
        let execution_id = stored.descriptor.execution_id.clone();
        let new_retained_bytes =
            self.retained_bytes
                .checked_sub(retained_bytes)
                .ok_or_else(|| {
                    KernelError::new(
                        "artifact_accounting_underflow",
                        "Removing the artifact would underflow retained-byte accounting.",
                    )
                })?;
        if !self.order.iter().any(|stored_id| stored_id == id)
            || !self
                .by_execution
                .get(&execution_id)
                .is_some_and(|ids| ids.iter().any(|stored_id| stored_id == id))
        {
            return Err(KernelError::new(
                "artifact_store_inconsistent",
                "The artifact is missing from a store ownership index.",
            ));
        }

        drop(self.entries.remove(id));
        self.retained_bytes = new_retained_bytes;
        self.order.retain(|stored_id| stored_id != id);
        let remove_execution_index = if let Some(ids) = self.by_execution.get_mut(&execution_id) {
            ids.retain(|stored_id| stored_id != id);
            ids.is_empty()
        } else {
            false
        };
        if remove_execution_index {
            let _ = self.by_execution.remove(&execution_id);
        }
        Ok(())
    }

    /// Removes every artifact belonging to an execution. Unknown executions are a no-op.
    pub fn remove_execution(&mut self, execution_id: &ExecutionId) -> Result<usize, KernelError> {
        let ids = self
            .by_execution
            .get(execution_id)
            .cloned()
            .unwrap_or_default();
        for id in &ids {
            self.remove(id)?;
        }
        Ok(ids.len())
    }
}

fn segment_buffer_view<'a>(
    value: &'a MediaValue,
    kind: &ArtifactSegmentKind,
) -> Option<&'a BufferView> {
    match (value, kind) {
        (
            MediaValue::Image(image) | MediaValue::Mask(image),
            ArtifactSegmentKind::ImagePlane(index),
        ) => image.planes().get(*index).map(|plane| &plane.buffer),
        (MediaValue::VideoFrame(frame), ArtifactSegmentKind::ImagePlane(index)) => {
            frame.image.planes().get(*index).map(|plane| &plane.buffer)
        }
        (MediaValue::AudioBlock(audio), ArtifactSegmentKind::AudioPlane(index)) => {
            audio.planes().get(*index)
        }
        (MediaValue::Geometry(geometry), ArtifactSegmentKind::GeometryAttribute(index)) => geometry
            .attributes()
            .get(*index)
            .map(|attribute| &attribute.buffer),
        (MediaValue::Geometry(geometry), ArtifactSegmentKind::GeometryIndices) => {
            geometry.indices().map(|indices| &indices.buffer)
        }
        (MediaValue::VectorScene(scene), ArtifactSegmentKind::VectorCommands) => {
            Some(&scene.commands)
        }
        (MediaValue::Event(view), ArtifactSegmentKind::EventPayload) => Some(view),
        (MediaValue::Custom(payload), ArtifactSegmentKind::CustomPayload) => Some(&payload.buffer),
        _ => None,
    }
}

fn retained_payload_bytes(value: &MediaValue) -> Result<u64, KernelError> {
    let mut total = 0u64;

    match value {
        MediaValue::Image(image) | MediaValue::Mask(image) => {
            for plane in image.planes() {
                add_backing_view_bytes(&mut total, &plane.buffer)?;
            }
        }
        MediaValue::VideoFrame(frame) => {
            for plane in frame.image.planes() {
                add_backing_view_bytes(&mut total, &plane.buffer)?;
            }
        }
        MediaValue::AudioBlock(audio) => {
            for plane in audio.planes() {
                add_backing_view_bytes(&mut total, plane)?;
            }
        }
        MediaValue::Geometry(geometry) => {
            for attribute in geometry.attributes() {
                add_backing_view_bytes(&mut total, &attribute.buffer)?;
            }
            if let Some(indices) = geometry.indices() {
                add_backing_view_bytes(&mut total, &indices.buffer)?;
            }
        }
        MediaValue::VectorScene(scene) => {
            add_backing_view_bytes(&mut total, &scene.commands)?;
        }
        MediaValue::Text(text) => {
            total = u64::try_from(text.capacity()).map_err(|_| {
                KernelError::new(
                    "artifact_retained_bytes_overflow",
                    "A text payload capacity cannot fit in u64.",
                )
            })?;
        }
        MediaValue::Event(view) => add_backing_view_bytes(&mut total, view)?,
        MediaValue::Custom(payload) => {
            add_backing_view_bytes(&mut total, &payload.buffer)?;
        }
    }

    Ok(total)
}

fn add_backing_view_bytes(total: &mut u64, view: &BufferView) -> Result<(), KernelError> {
    *total = total.checked_add(view.backing_byte_len()).ok_or_else(|| {
        KernelError::new(
            "artifact_retained_bytes_overflow",
            "A media value's backing-byte estimate overflows u64.",
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        any::Any,
        collections::HashMap,
        num::NonZeroUsize,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use aevum_core::{
        Graph, Node, Output, PROJECT_FORMAT_VERSION, Project, Rational, plan_project,
    };

    use crate::{
        AlphaMode, ArtifactRequestState, AttributeSemantic, AudioBlock, AudioChannelLayout,
        AudioDescriptor, AudioSampleFormat, BackendResource, BackendResourceFuture, Buffer,
        BufferError, BufferView, CancellationToken, ColorEncoding, ColorPrimaries, ColorRange,
        ComponentFormat, CpuExecutionResult, CustomPayload, EvaluationRequest, ExecutionId,
        ExecutionState, GeometryAttribute, GeometryBuffer, ImageDescriptor, ImageFrame, ImagePlane,
        IndexBuffer, IndexFormat, KernelError, MatrixCoefficients, MediaTime, MediaValue,
        PixelFormat, PrimitiveTopology, REFERENCE_BACKEND_ID, RequestExecutionStatus,
        RequestWorkKey, RequestWorkState, RequestedRootOutput, ScheduledNodeRequest,
        TransferFunction, VectorScene, VideoFrame, bind_execution_plan, reference_kernel_catalog,
    };

    use super::{ArtifactStore, ArtifactStoreLimits, retained_payload_bytes};

    fn time(ticks: i64, numerator: i64, denominator: u64) -> MediaTime {
        MediaTime {
            ticks,
            timebase: Rational {
                numerator,
                denominator,
            },
        }
    }

    fn result(values: Vec<MediaValue>) -> CpuExecutionResult {
        let request = ScheduledNodeRequest {
            root_request_id: 1,
            origin_output_id: "output".to_owned(),
            request: EvaluationRequest::At {
                time: time(0, 30, 1),
            },
        };
        CpuExecutionResult {
            root_outputs: vec![RequestedRootOutput {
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

    fn bound_plan() -> crate::BoundExecutionPlan {
        let catalog = reference_kernel_catalog().unwrap();
        let project = Project {
            format_version: PROJECT_FORMAT_VERSION,
            id: "artifact-store-test".to_owned(),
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
                        serde_json::json!("artifact store"),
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
        serde_json::from_str("\"artifact-store-execution\"").unwrap()
    }

    fn cpu_view(bytes: &[u8], offset: u64, length: u64) -> BufferView {
        let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
        buffer.view(offset, length).unwrap()
    }

    fn image_with_view(buffer: BufferView) -> ImageFrame {
        ImageFrame::new(
            ImageDescriptor {
                width: 2,
                height: 1,
                pixel_format: PixelFormat::Rgba8,
                color: ColorEncoding {
                    primaries: ColorPrimaries::Bt709,
                    transfer: TransferFunction::Bt1886,
                    matrix: MatrixCoefficients::Identity,
                    range: ColorRange::Full,
                },
                alpha_mode: AlphaMode::Straight,
            },
            vec![ImagePlane {
                buffer,
                width: 2,
                height: 1,
                row_stride: 8,
                pixel_stride: 4,
            }],
        )
        .unwrap()
    }

    fn limits_with_chunk(
        max_artifacts: usize,
        max_retained_bytes: u64,
        max_descriptor_page_size: usize,
        max_chunk_bytes: usize,
    ) -> ArtifactStoreLimits {
        ArtifactStoreLimits {
            max_artifacts: NonZeroUsize::new(max_artifacts).unwrap(),
            max_retained_bytes,
            max_descriptor_page_size: NonZeroUsize::new(max_descriptor_page_size).unwrap(),
            max_chunk_bytes: NonZeroUsize::new(max_chunk_bytes).unwrap(),
        }
    }

    fn text_with_capacity(capacity: usize, content: &str) -> String {
        let mut value = String::with_capacity(capacity);
        value.push_str(content);
        value
    }

    fn limits(
        max_artifacts: usize,
        max_retained_bytes: u64,
        max_descriptor_page_size: usize,
    ) -> ArtifactStoreLimits {
        ArtifactStoreLimits {
            max_artifacts: NonZeroUsize::new(max_artifacts).unwrap(),
            max_retained_bytes,
            max_descriptor_page_size: NonZeroUsize::new(max_descriptor_page_size).unwrap(),
            max_chunk_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
        }
    }

    #[derive(Debug)]
    struct OpaqueResource {
        wait_calls: AtomicUsize,
    }

    impl BackendResource for OpaqueResource {
        fn backend_id(&self) -> &str {
            "test.opaque"
        }

        fn byte_len(&self) -> u64 {
            64
        }

        fn is_ready(&self) -> bool {
            false
        }

        fn wait_ready<'a>(&'a self, _cancellation: CancellationToken) -> BackendResourceFuture<'a> {
            self.wait_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(std::future::pending::<Result<(), BufferError>>())
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    #[test]
    fn ingests_values_and_paginates_descriptors_without_payloads() {
        let first = text_with_capacity(16, "first");
        let second = text_with_capacity(32, "second");
        let third = text_with_capacity(8, "third");
        let expected_bytes = (first.capacity() + second.capacity() + third.capacity()) as u64;
        let mut result = Some(result(vec![
            MediaValue::Text(first),
            MediaValue::Text(second),
            MediaValue::Text(third),
        ]));
        let execution_id = execution_id();
        let mut store = ArtifactStore::with_limits(limits(8, 1024, 2));

        let report = store
            .ingest(&execution_id, &bound_plan(), &mut result)
            .unwrap();
        let ids = report.artifact_ids;

        assert_eq!(report.execution_state, ExecutionState::Succeeded);
        assert!(report.diagnostics.is_empty());
        assert_eq!(report.requests.len(), 1);
        assert!(result.is_none());
        assert_eq!(ids.len(), 3);
        assert_eq!(store.len(), 3);
        assert_eq!(store.retained_bytes(), expected_bytes);
        assert_eq!(
            store.get_descriptor(&ids[0]).unwrap().execution_state,
            ExecutionState::Succeeded
        );
        assert_eq!(
            store.get_descriptor(&ids[0]).unwrap().node_kind,
            "reference.text_source"
        );

        let first_page = store
            .list_descriptors(None, NonZeroUsize::new(2).unwrap())
            .unwrap();
        assert_eq!(first_page.descriptors.len(), 2);
        assert_eq!(first_page.descriptors[0].id, ids[0]);
        assert_eq!(first_page.descriptors[1].id, ids[1]);
        assert_eq!(first_page.next_cursor, Some(ids[1].clone()));
        let serialized_page = serde_json::to_value(&first_page).unwrap();
        assert!(!serialized_page.to_string().contains("first"));

        let second_page = store
            .list_descriptors(
                first_page.next_cursor.as_ref(),
                NonZeroUsize::new(2).unwrap(),
            )
            .unwrap();
        assert_eq!(second_page.descriptors.len(), 1);
        assert_eq!(second_page.descriptors[0].id, ids[2]);
        assert!(second_page.next_cursor.is_none());

        assert_eq!(
            store
                .list_descriptors(None, NonZeroUsize::new(3).unwrap())
                .unwrap_err()
                .code,
            "artifact_page_limit_exceeded"
        );
        let unknown_cursor = serde_json::from_str("\"artifact:unknown:0:0\"").unwrap();
        assert_eq!(
            store
                .list_descriptors(Some(&unknown_cursor), NonZeroUsize::new(1).unwrap())
                .unwrap_err()
                .code,
            "artifact_cursor_not_found"
        );
    }

    #[test]
    fn reads_ranges_from_every_media_segment_kind() {
        let image = image_with_view(cpu_view(&[0, 1, 10, 11, 12, 13, 14, 15, 16, 17, 18], 2, 8));
        let video = VideoFrame::new(image.clone(), time(0, 30, 1), time(1, 30, 1)).unwrap();
        let audio = AudioBlock::new(
            AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Mono,
                sample_format: AudioSampleFormat::I16,
                interleaved: false,
            },
            2,
            time(0, 48_000, 1),
            vec![cpu_view(&[0, 21, 22, 23, 24, 0], 1, 4)],
        )
        .unwrap();
        let geometry = GeometryBuffer::new(
            PrimitiveTopology::Triangles,
            3,
            vec![GeometryAttribute {
                semantic: AttributeSemantic::Position,
                components: 2,
                format: ComponentFormat::F32,
                offset: 0,
                stride: 8,
                buffer: cpu_view(
                    &[
                        99, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48,
                        49, 50, 51, 52, 53, 54, 99,
                    ],
                    1,
                    24,
                ),
            }],
            Some(IndexBuffer {
                format: IndexFormat::U16,
                count: 3,
                buffer: cpu_view(&[99, 61, 62, 63, 64, 65, 66, 99], 1, 6),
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
                version: 1,
                commands: cpu_view(&[0, 71, 72, 73, 0], 1, 3),
            }),
            MediaValue::Text("a映像z".to_owned()),
            MediaValue::Event(cpu_view(&[0, 81, 82, 83, 0], 1, 3)),
            MediaValue::Custom(CustomPayload {
                type_id: "test.payload".to_owned(),
                version: 1,
                buffer: cpu_view(&[0, 0, 91, 92, 93, 0], 2, 3),
            }),
        ];
        let mut result = Some(result(values));
        let mut store = ArtifactStore::new();
        let ids = store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap()
            .artifact_ids;

        assert_eq!(
            store.read_segment_range(&ids[0], 0, 2, 3).unwrap(),
            vec![12, 13, 14]
        );
        assert_eq!(
            store.read_segment_range(&ids[1], 0, 2, 3).unwrap(),
            vec![12, 13, 14]
        );
        assert_eq!(
            store.read_segment_range(&ids[2], 0, 1, 2).unwrap(),
            vec![22, 23]
        );
        assert_eq!(
            store.read_segment_range(&ids[3], 0, 1, 2).unwrap(),
            vec![32, 33]
        );
        assert_eq!(
            store.read_segment_range(&ids[3], 1, 1, 2).unwrap(),
            vec![62, 63]
        );
        assert_eq!(
            store.read_segment_range(&ids[4], 0, 2, 3).unwrap(),
            vec![12, 13, 14]
        );
        assert_eq!(
            store.read_segment_range(&ids[5], 0, 1, 2).unwrap(),
            vec![72, 73]
        );
        assert_eq!(
            store.read_segment_range(&ids[6], 0, 1, 3).unwrap(),
            "映".as_bytes().to_vec()
        );
        assert_eq!(
            store.read_segment_range(&ids[7], 0, 1, 2).unwrap(),
            vec![82, 83]
        );
        assert_eq!(
            store.read_segment_range(&ids[8], 0, 0, 2).unwrap(),
            vec![91, 92]
        );
    }

    #[test]
    fn enforces_range_bounds_chunk_limits_and_zero_length_semantics() {
        let mut result = Some(result(vec![MediaValue::Text("abcdef".to_owned())]));
        let mut store = ArtifactStore::with_limits(limits_with_chunk(4, 1024, 2, 2));
        let ids = store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap()
            .artifact_ids;
        let retained_bytes = store.retained_bytes();

        assert_eq!(
            store.read_segment_range(&ids[0], 0, 0, 2).unwrap(),
            b"ab".to_vec()
        );
        assert_eq!(
            store.read_segment_range(&ids[0], 0, 4, 2).unwrap(),
            b"ef".to_vec()
        );
        assert_eq!(
            store.read_segment_range(&ids[0], 0, 6, 0).unwrap(),
            Vec::<u8>::new()
        );
        assert_eq!(
            store.read_segment_range(&ids[0], 0, 6, 1).unwrap_err().code,
            "artifact_range_out_of_bounds"
        );
        assert_eq!(
            store.read_segment_range(&ids[0], 0, 7, 0).unwrap_err().code,
            "artifact_range_out_of_bounds"
        );
        assert_eq!(
            store
                .read_segment_range(&ids[0], 0, u64::MAX, 1)
                .unwrap_err()
                .code,
            "artifact_range_overflow"
        );
        assert_eq!(
            store.read_segment_range(&ids[0], 0, 0, 3).unwrap_err().code,
            "artifact_chunk_limit_exceeded"
        );
        assert_eq!(
            store.read_segment_range(&ids[0], 1, 0, 1).unwrap_err().code,
            "artifact_segment_not_found"
        );
        let unknown = serde_json::from_str("\"artifact:unknown:0:0\"").unwrap();
        assert_eq!(
            store
                .read_segment_range(&unknown, 0, 0, 1)
                .unwrap_err()
                .code,
            "artifact_not_found"
        );
        assert_eq!(store.retained_bytes(), retained_bytes);
        store.remove(&ids[0]).unwrap();
        assert_eq!(
            store.read_segment_range(&ids[0], 0, 0, 1).unwrap_err().code,
            "artifact_not_found"
        );
    }

    #[test]
    fn rejects_opaque_backend_ranges_without_waiting_or_mutating_store() {
        let resource = Arc::new(OpaqueResource {
            wait_calls: AtomicUsize::new(0),
        });
        let buffer = Buffer::from_backend(resource.clone());
        let view = buffer.view(8, 16).unwrap();
        let mut result = Some(result(vec![MediaValue::Event(view)]));
        let mut store = ArtifactStore::new();
        let ids = store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap()
            .artifact_ids;
        let retained_bytes = store.retained_bytes();

        let error = store.read_segment_range(&ids[0], 0, 0, 1).unwrap_err();

        assert_eq!(error.code, "artifact_backend_read_unsupported");
        assert_eq!(resource.wait_calls.load(Ordering::Relaxed), 0);
        assert_eq!(store.retained_bytes(), retained_bytes);
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn rejects_artifact_count_limit_without_consuming_result() {
        let mut result = Some(result(vec![
            MediaValue::Text("first".to_owned()),
            MediaValue::Text("second".to_owned()),
        ]));
        let mut store = ArtifactStore::with_limits(limits(1, 1024, 1));

        let error = store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap_err();

        assert_eq!(error.code, "artifact_count_limit_exceeded");
        assert!(result.is_some());
        assert!(store.is_empty());
        assert_eq!(store.retained_bytes(), 0);
    }

    #[test]
    fn rejects_retained_byte_limit_without_consuming_result() {
        let mut store = ArtifactStore::with_limits(limits(4, 32, 2));
        let first = text_with_capacity(16, "first");
        let first_bytes = first.capacity() as u64;
        let mut first_result = Some(result(vec![MediaValue::Text(first)]));
        let _report = store
            .ingest(&execution_id(), &bound_plan(), &mut first_result)
            .unwrap();
        assert_eq!(store.retained_bytes(), first_bytes);

        let second_execution = serde_json::from_str("\"artifact-store-second\"").unwrap();
        let mut second_result = Some(result(vec![MediaValue::Text(text_with_capacity(
            32, "second",
        ))]));
        let error = store
            .ingest(&second_execution, &bound_plan(), &mut second_result)
            .unwrap_err();

        assert_eq!(error.code, "artifact_retained_bytes_limit_exceeded");
        assert!(second_result.is_some());
        assert_eq!(store.len(), 1);
        assert_eq!(store.retained_bytes(), first_bytes);
    }

    #[test]
    fn retained_payload_estimate_counts_full_shared_backing_buffers() {
        let buffer = Buffer::from_cpu(Arc::<[u8]>::from(vec![0; 64]));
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
                    buffer: buffer.view(0, 4).unwrap(),
                    width: 2,
                    height: 2,
                    row_stride: 2,
                    pixel_stride: 1,
                },
                ImagePlane {
                    buffer: buffer.view(4, 2).unwrap(),
                    width: 1,
                    height: 1,
                    row_stride: 2,
                    pixel_stride: 2,
                },
            ],
        )
        .unwrap();

        assert_eq!(
            retained_payload_bytes(&MediaValue::Image(image.clone())).unwrap(),
            128
        );
        let terminal_result = result(vec![MediaValue::Image(image)]);
        assert_eq!(
            ArtifactStore::estimate_result_bytes(&terminal_result).unwrap(),
            128
        );
        assert_eq!(
            ArtifactStore::estimate_result_artifact_count(&terminal_result).unwrap(),
            1
        );
    }

    #[test]
    fn retained_payload_estimate_counts_backend_declared_size_without_waiting() {
        let resource = Arc::new(OpaqueResource {
            wait_calls: AtomicUsize::new(0),
        });
        let buffer = Buffer::from_backend(resource.clone());
        let view = buffer.view(8, 16).unwrap();

        assert_eq!(
            retained_payload_bytes(&MediaValue::Event(view)).unwrap(),
            64
        );
        assert_eq!(resource.wait_calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn removal_and_execution_cleanup_release_accounting() {
        let first = text_with_capacity(16, "first");
        let second = text_with_capacity(32, "second");
        let third = text_with_capacity(8, "third");
        let remaining_bytes = (second.capacity() + third.capacity()) as u64;
        let mut result = Some(result(vec![
            MediaValue::Text(first),
            MediaValue::Text(second),
            MediaValue::Text(third),
        ]));
        let execution_id = execution_id();
        let mut store = ArtifactStore::with_limits(limits(8, 1024, 4));
        let ids = store
            .ingest(&execution_id, &bound_plan(), &mut result)
            .unwrap()
            .artifact_ids;

        store.remove(&ids[0]).unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(store.retained_bytes(), remaining_bytes);
        assert_eq!(
            store.get_descriptor(&ids[0]).unwrap_err().code,
            "artifact_not_found"
        );

        assert_eq!(store.remove_execution(&execution_id).unwrap(), 2);
        assert!(store.is_empty());
        assert_eq!(store.retained_bytes(), 0);
        assert_eq!(store.remove_execution(&execution_id).unwrap(), 0);
        assert_eq!(
            store.remove(&ids[0]).unwrap_err().code,
            "artifact_not_found"
        );
    }

    #[test]
    fn removing_one_shared_backing_artifact_keeps_the_other_alive() {
        let resource = Arc::new(OpaqueResource {
            wait_calls: AtomicUsize::new(0),
        });
        let weak_resource = Arc::downgrade(&resource);
        let buffer = Buffer::from_backend(resource.clone());
        drop(resource);
        let first_view = buffer.view(0, 16).unwrap();
        let second_view = buffer.view(16, 16).unwrap();
        drop(buffer);

        let mut result = Some(result(vec![
            MediaValue::Event(first_view),
            MediaValue::Event(second_view),
        ]));
        let mut store = ArtifactStore::new();
        let ids = store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap()
            .artifact_ids;

        assert_eq!(store.retained_bytes(), 128);
        assert!(weak_resource.upgrade().is_some());

        store.remove(&ids[0]).unwrap();
        assert_eq!(store.retained_bytes(), 64);
        assert!(weak_resource.upgrade().is_some());

        store.remove(&ids[1]).unwrap();
        assert_eq!(store.retained_bytes(), 0);
        assert!(weak_resource.upgrade().is_none());
    }

    #[test]
    fn dropping_store_releases_retained_backend_resources() {
        let resource = Arc::new(OpaqueResource {
            wait_calls: AtomicUsize::new(0),
        });
        let weak_resource = Arc::downgrade(&resource);
        let buffer = Buffer::from_backend(resource.clone());
        drop(resource);
        let view = buffer.view(0, 16).unwrap();
        drop(buffer);

        let mut result = Some(result(vec![MediaValue::Event(view)]));
        let mut store = ArtifactStore::new();
        store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap();
        assert!(weak_resource.upgrade().is_some());

        drop(store);
        assert!(weak_resource.upgrade().is_none());
    }

    #[test]
    fn rejects_duplicate_execution_artifact_ids_without_consuming_result() {
        let mut store = ArtifactStore::new();
        let execution_id = execution_id();
        let mut first = Some(result(vec![MediaValue::Text("first".to_owned())]));
        let first_ids = store
            .ingest(&execution_id, &bound_plan(), &mut first)
            .unwrap()
            .artifact_ids;
        let retained_bytes = store.retained_bytes();
        let mut duplicate = Some(result(vec![MediaValue::Text("second".to_owned())]));

        let error = store
            .ingest(&execution_id, &bound_plan(), &mut duplicate)
            .unwrap_err();

        assert_eq!(error.code, "artifact_id_collision");
        assert!(duplicate.is_some());
        assert_eq!(store.len(), 1);
        assert_eq!(store.retained_bytes(), retained_bytes);
        assert!(store.get_descriptor(&first_ids[0]).is_ok());
    }

    #[test]
    fn retains_successful_outputs_from_failed_executions() {
        let mut terminal_result = result(vec![MediaValue::Text("committed".to_owned())]);
        terminal_result.diagnostics.push(KernelError::new(
            "other_request_failed",
            "A separate request failed.",
        ));
        terminal_result.requests.push(RequestExecutionStatus {
            key: RequestWorkKey {
                node_id: "other".to_owned(),
                request: ScheduledNodeRequest {
                    root_request_id: 2,
                    origin_output_id: "other-output".to_owned(),
                    request: EvaluationRequest::At {
                        time: time(1, 30, 1),
                    },
                },
            },
            state: RequestWorkState::Failed,
        });
        let mut result = Some(terminal_result);
        let mut store = ArtifactStore::new();

        let report = store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap();
        let descriptor = store.get_descriptor(&report.artifact_ids[0]).unwrap();

        assert_eq!(report.execution_state, ExecutionState::Failed);
        assert_eq!(report.diagnostics[0].code, "other_request_failed");
        assert_eq!(report.requests.len(), 2);
        assert_eq!(report.requests[1].state, RequestWorkState::Failed);
        assert_eq!(descriptor.execution_state, ExecutionState::Failed);
        assert_eq!(descriptor.request_state, ArtifactRequestState::Succeeded);
    }

    #[test]
    fn retains_successful_outputs_from_cancelled_executions() {
        let mut terminal_result = result(vec![MediaValue::Text("committed".to_owned())]);
        terminal_result.cancelled = true;
        let mut result = Some(terminal_result);
        let mut store = ArtifactStore::new();

        let report = store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap();
        let descriptor = store.get_descriptor(&report.artifact_ids[0]).unwrap();

        assert_eq!(report.execution_state, ExecutionState::Cancelled);
        assert!(report.cancelled);
        assert_eq!(descriptor.execution_state, ExecutionState::Cancelled);
        assert_eq!(descriptor.request_state, ArtifactRequestState::Succeeded);
    }

    #[test]
    fn rejects_nonterminal_results_without_consuming_them() {
        let mut terminal_result = result(vec![MediaValue::Text("committed".to_owned())]);
        terminal_result.requests.push(RequestExecutionStatus {
            key: RequestWorkKey {
                node_id: "other".to_owned(),
                request: ScheduledNodeRequest {
                    root_request_id: 2,
                    origin_output_id: "other-output".to_owned(),
                    request: EvaluationRequest::At {
                        time: time(1, 30, 1),
                    },
                },
            },
            state: RequestWorkState::Pending,
        });
        let mut result = Some(terminal_result);
        let mut store = ArtifactStore::new();

        let error = store
            .ingest(&execution_id(), &bound_plan(), &mut result)
            .unwrap_err();

        assert_eq!(error.code, "artifact_result_not_terminal");
        assert!(result.is_some());
        assert!(store.is_empty());
    }

    #[test]
    fn rejects_empty_results_and_missing_result_slots_without_consuming_them() {
        let mut empty = Some(result(Vec::new()));
        let mut store = ArtifactStore::new();
        assert_eq!(
            store
                .ingest(&execution_id(), &bound_plan(), &mut empty)
                .unwrap_err()
                .code,
            "artifact_no_committed_outputs"
        );
        assert!(empty.is_some());

        let mut missing = None;
        assert_eq!(
            store
                .ingest(&execution_id(), &bound_plan(), &mut missing)
                .unwrap_err()
                .code,
            "artifact_result_missing"
        );
        assert!(missing.is_none());
    }
}
