mod artifact;
mod audio;
mod binding;
mod buffer;
mod execution;
mod executor;
mod geometry;
mod image;
mod kernel;
mod output_lifetime;
mod reference;
mod scheduler;
mod service;
mod session;
mod state_scope;
mod time;
mod value;

pub use artifact::{
    ARTIFACT_METADATA_VERSION, ArtifactAudioDescriptor, ArtifactAudioPlane, ArtifactColorEncoding,
    ArtifactDescriptor, ArtifactEvaluationRequest, ArtifactGeometryAttribute, ArtifactId,
    ArtifactImageDescriptor, ArtifactImagePlane, ArtifactIndexBuffer, ArtifactKernelDeterminism,
    ArtifactKernelProvenance, ArtifactMediaMetadata, ArtifactRequestState, ArtifactSegmentDescriptor,
    ArtifactSegmentKind, ExactMediaTime, ExactTimebase, describe_execution_result,
};
pub use audio::{AudioBlock, AudioChannelLayout, AudioDescriptor, AudioSampleFormat};
pub use binding::{BoundExecutionPlan, bind_execution_plan};
pub use buffer::{BackendResource, BackendResourceFuture, Buffer, BufferError, BufferView};
pub use execution::{
    CpuExecutionCoordinator, CpuExecutionResult, RequestExecutionStatus, RequestedRootOutput,
};
pub use executor::{KernelExecutor, KernelStateHandle, KernelStateScopeKey};
pub use geometry::{
    AttributeSemantic, ComponentFormat, GeometryAttribute, GeometryBuffer, IndexBuffer,
    IndexFormat, PrimitiveTopology,
};
pub use image::{
    AlphaMode, ColorEncoding, ColorPrimaries, ColorRange, ImageDescriptor, ImageFrame, ImagePlane,
    MatrixCoefficients, PixelFormat, TransferFunction,
};
pub(crate) use kernel::validate_kernel_inputs_before_wait;

pub use kernel::{
    CancellationToken, KernelContext, KernelDescriptor, KernelDeterminism, KernelError,
    KernelExecutionFuture, KernelExecutionResult, KernelFactory, KernelFuture, KernelInputs,
    KernelInstance, KernelKey, KernelOutputs, KernelRegistry, KernelRegistryError, KernelState,
    KernelStateCheckpoint, validate_kernel_inputs, validate_kernel_outputs,
};
pub use output_lifetime::CompletedRequestOutputStore;
pub use reference::{
    REFERENCE_BACKEND_ID, ReferenceKernelCatalog, ReferenceKernelCatalogError,
    reference_kernel_catalog,
};
pub use scheduler::{
    AdmittedRequestWork, CompletedNodeRequestOutput, CompletedRequestOutputs, CpuExecutionLimits,
    CpuResourceReservation, CpuResourceUsage, NodeRequestMap, RequestDependency, RequestExpansion,
    RequestExpansionLimits, RequestWorkDependency, RequestWorkGraph, RequestWorkItem,
    RequestWorkKey, RequestWorkState, ScheduledNodeRequest, TemporalDemandMap,
    assemble_kernel_inputs, assemble_kernel_inputs_for_request, expand_execution_request_graph,
    expand_execution_requests, propagate_temporal_demands,
};
pub use service::{
    ExecutionId, ExecutionProgress, ExecutionRequest, ExecutionResourceUsage, ExecutionService,
    ExecutionServiceLimits, ExecutionSnapshot, ExecutionState,
};
pub use session::{PendingStatefulRequest, SchedulerSession, SchedulerStateCheckpoint};
pub use state_scope::resolve_kernel_state_scope_key;
pub use time::{
    EvaluationRequest, EvaluationRequestKind, MediaTime, TemporalDemand, TimeError, TimeInterval,
};
pub use value::{CustomPayload, MediaValue, VectorScene, VideoFrame};

#[cfg(test)]
mod tests;

    ArtifactImageDescriptor, ArtifactImagePlane, ArtifactIndexBuffer, ArtifactMediaMetadata,
    ArtifactRequestState, ArtifactSegmentDescriptor, ArtifactSegmentKind, ExactMediaTime,
    ExactTimebase, describe_execution_result,
};
pub use audio::{AudioBlock, AudioChannelLayout, AudioDescriptor, AudioSampleFormat};
pub use binding::{BoundExecutionPlan, bind_execution_plan};
pub use buffer::{BackendResource, BackendResourceFuture, Buffer, BufferError, BufferView};
pub use execution::{
    CpuExecutionCoordinator, CpuExecutionResult, RequestExecutionStatus, RequestedRootOutput,
};
pub use executor::{KernelExecutor, KernelStateHandle, KernelStateScopeKey};
pub use geometry::{
    AttributeSemantic, ComponentFormat, GeometryAttribute, GeometryBuffer, IndexBuffer,
    IndexFormat, PrimitiveTopology,
};
pub use image::{
    AlphaMode, ColorEncoding, ColorPrimaries, ColorRange, ImageDescriptor, ImageFrame, ImagePlane,
    MatrixCoefficients, PixelFormat, TransferFunction,
};
pub(crate) use kernel::validate_kernel_inputs_before_wait;

pub use kernel::{
    CancellationToken, KernelContext, KernelDescriptor, KernelDeterminism, KernelError,
    KernelExecutionFuture, KernelExecutionResult, KernelFactory, KernelFuture, KernelInputs,
    KernelInstance, KernelKey, KernelOutputs, KernelRegistry, KernelRegistryError, KernelState,
    KernelStateCheckpoint, validate_kernel_inputs, validate_kernel_outputs,
};
pub use output_lifetime::CompletedRequestOutputStore;
pub use reference::{
    REFERENCE_BACKEND_ID, ReferenceKernelCatalog, ReferenceKernelCatalogError,
    reference_kernel_catalog,
};
pub use scheduler::{
    AdmittedRequestWork, CompletedNodeRequestOutput, CompletedRequestOutputs, CpuExecutionLimits,
    CpuResourceReservation, CpuResourceUsage, NodeRequestMap, RequestDependency, RequestExpansion,
    RequestExpansionLimits, RequestWorkDependency, RequestWorkGraph, RequestWorkItem,
    RequestWorkKey, RequestWorkState, ScheduledNodeRequest, TemporalDemandMap,
    assemble_kernel_inputs, assemble_kernel_inputs_for_request, expand_execution_request_graph,
    expand_execution_requests, propagate_temporal_demands,
};
pub use service::{
    ExecutionId, ExecutionProgress, ExecutionRequest, ExecutionResourceUsage, ExecutionService,
    ExecutionServiceLimits, ExecutionSnapshot, ExecutionState,
};
pub use session::{PendingStatefulRequest, SchedulerSession, SchedulerStateCheckpoint};
pub use state_scope::resolve_kernel_state_scope_key;
pub use time::{
    EvaluationRequest, EvaluationRequestKind, MediaTime, TemporalDemand, TimeError, TimeInterval,
};
pub use value::{CustomPayload, MediaValue, VectorScene, VideoFrame};

#[cfg(test)]
mod tests;
