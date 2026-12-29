mod artifact;
mod artifact_store;
mod audio;
mod binding;
mod buffer;
mod cache_identity;
mod cache_store;
mod execution;
mod executor;
mod geometry;
mod image;
mod kernel;
mod output_lifetime;
mod reference;
mod resource_budget;
mod retained_output_budget;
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
    ArtifactKernelProvenance, ArtifactMediaMetadata, ArtifactRequestState,
    ArtifactSegmentDescriptor, ArtifactSegmentKind, ExactMediaTime, ExactTimebase,
    describe_execution_result,
};
pub use artifact_store::{
    ArtifactDescriptorPage, ArtifactIngestReport, ArtifactStore, ArtifactStoreLimits,
};
pub use audio::{AudioBlock, AudioChannelLayout, AudioDescriptor, AudioSampleFormat};
pub use binding::{BoundExecutionPlan, bind_execution_plan};
pub use buffer::{BackendResource, BackendResourceFuture, Buffer, BufferError, BufferView};
pub use cache_identity::{
    CacheIneligibleReason, CacheInputProvenance, EVALUATION_CACHE_IDENTITY_VERSION,
    EvaluationCacheIdentityInput, EvaluationCacheKey, KernelCachePolicy,
};
pub use cache_store::{
    CacheInsertOutcome, CachedKernelOutputs, EvaluationCacheLimits, EvaluationCacheStats,
    EvaluationCacheStore,
};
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
pub(crate) use kernel::{
    validate_kernel_input_view_before_wait, validate_kernel_inputs_before_wait,
};

pub use kernel::{
    CancellationToken, KernelContext, KernelDescriptor, KernelDeterminism, KernelError,
    KernelExecutionFuture, KernelExecutionResult, KernelFactory, KernelFuture, KernelInputView,
    KernelInputs, KernelInstance, KernelKey, KernelOutputs, KernelRegistry, KernelRegistryError,
    KernelResourceEstimate, KernelResourceEstimationPolicy, KernelState, KernelStateCheckpoint,
    validate_kernel_inputs, validate_kernel_outputs,
};
pub use output_lifetime::CompletedRequestOutputStore;
pub use reference::{
    REFERENCE_BACKEND_ID, ReferenceKernelCatalog, ReferenceKernelCatalogError,
    reference_kernel_catalog,
};
pub use resource_budget::{CpuProcessLimits, CpuProcessResourceBudget, CpuProcessResourceSnapshot};
pub(crate) use resource_budget::{CpuProcessReservation, CpuProcessWaiter};
pub use retained_output_budget::{
    RetainedOutputBudget, RetainedOutputLimits, RetainedOutputSnapshot,
};
pub use scheduler::{
    AdmittedRequestWork, CompletedNodeRequestOutput, CompletedRequestOutputs, CpuExecutionLimits,
    CpuResourceReservation, CpuResourceUsage, NodeRequestMap, RequestDependency, RequestExpansion,
    RequestExpansionLimits, RequestWorkDependency, RequestWorkGraph, RequestWorkItem,
    RequestWorkKey, RequestWorkState, ScheduledNodeRequest, TemporalDemandMap,
    assemble_kernel_input_view_for_request, assemble_kernel_inputs,
    assemble_kernel_inputs_for_request, expand_execution_request_graph, expand_execution_requests,
    propagate_temporal_demands,
};
pub use service::{
    EvaluationCacheSnapshot, EvaluationCacheSnapshotScope, ExecutionId, ExecutionProgress,
    ExecutionRequest, ExecutionResourceUsage, ExecutionService, ExecutionServiceLimits,
    ExecutionSnapshot, ExecutionState, terminal_state,
};
pub use session::{PendingStatefulRequest, SchedulerSession, SchedulerStateCheckpoint};
pub use state_scope::resolve_kernel_state_scope_key;
pub use time::{
    EvaluationRequest, EvaluationRequestKind, MediaTime, TemporalDemand, TimeError, TimeInterval,
};
pub use value::{CustomPayload, MediaValue, VectorScene, VideoFrame};

#[cfg(test)]
mod tests;
