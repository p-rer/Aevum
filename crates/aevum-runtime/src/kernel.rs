use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Waker,
};

use aevum_core::{CapabilityRequirement, NodeDefinition, PortCardinality};
use serde_json::{Map, Value};

use crate::{BufferView, EvaluationRequest, EvaluationRequestKind, MediaTime, MediaValue};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KernelKey {
    pub node_kind: String,
    pub node_definition_version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelDeterminism {
    Deterministic,
    BackendDeterministic,
    Nondeterministic,
}

/// Declares whether a kernel uses only its node-level static reservation or needs an exact request estimate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelResourceEstimationPolicy {
    /// The node definition reservation is the complete peak active working-set requirement.
    StaticOnly,
    /// The bound instance must estimate the complete peak active working set from request and inputs.
    RequestSpecific,
}

/// Resource reservation outcome for one exact kernel request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KernelResourceEstimate {
    /// The node definition reservation is the complete peak active working-set requirement.
    Static {
        requirements: aevum_core::ResourceRequirements,
    },
    /// A conservative total peak active working-set reservation, including the static baseline and
    /// all newly allocated output/temporary memory. Borrowed input backing allocations are excluded.
    Bounded {
        requirements: aevum_core::ResourceRequirements,
    },
    /// No safe finite reservation can be established for this request.
    Unknown { code: &'static str, message: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KernelDescriptor {
    pub key: KernelKey,
    pub implementation_id: String,
    pub implementation_version: u32,
    pub backend_id: String,
    pub capabilities: Vec<CapabilityRequirement>,
    pub request_kinds: BTreeSet<EvaluationRequestKind>,
    pub determinism: KernelDeterminism,
}

impl KernelDescriptor {
    pub fn supports_request_kind(&self, kind: EvaluationRequestKind) -> bool {
        self.request_kinds.contains(&kind)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KernelRegistryError {
    pub code: &'static str,
    pub message: String,
}

#[derive(Default)]
pub struct KernelRegistry {
    implementations: BTreeMap<KernelKey, BTreeMap<String, Arc<dyn KernelFactory>>>,
}

impl KernelRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, factory: Arc<dyn KernelFactory>) -> Result<(), KernelRegistryError> {
        let descriptor = factory.descriptor();
        validate_descriptor(descriptor)?;
        let key = descriptor.key.clone();
        let backend_id = descriptor.backend_id.clone();

        let implementations = self.implementations.entry(key).or_default();
        if implementations.contains_key(&backend_id) {
            return Err(KernelRegistryError {
                code: "duplicate_kernel_backend",
                message: format!(
                    "Kernel '{}' version {} already has an implementation for backend '{}'.",
                    descriptor.key.node_kind,
                    descriptor.key.node_definition_version,
                    descriptor.backend_id
                ),
            });
        }

        implementations.insert(backend_id, factory);
        Ok(())
    }

    pub fn resolve(
        &self,
        key: &KernelKey,
        backend_id: &str,
        available_capabilities: &HashMap<String, u32>,
    ) -> Result<Arc<dyn KernelFactory>, KernelRegistryError> {
        let implementations = self
            .implementations
            .get(key)
            .ok_or_else(|| KernelRegistryError {
                code: "missing_kernel",
                message: format!(
                    "No executable kernel is registered for '{}@{}'.",
                    key.node_kind, key.node_definition_version
                ),
            })?;
        let factory = implementations
            .get(backend_id)
            .ok_or_else(|| KernelRegistryError {
                code: "missing_backend_kernel",
                message: format!(
                    "Kernel '{}@{}' has no implementation for backend '{}'.",
                    key.node_kind, key.node_definition_version, backend_id
                ),
            })?;

        for capability in &factory.descriptor().capabilities {
            if capability.optional {
                continue;
            }
            if !available_capabilities
                .get(&capability.id)
                .is_some_and(|version| *version >= capability.version)
            {
                return Err(KernelRegistryError {
                    code: "kernel_capability_unavailable",
                    message: format!(
                        "Kernel '{}' requires capability '{}@{}'.",
                        factory.descriptor().implementation_id,
                        capability.id,
                        capability.version
                    ),
                });
            }
        }

        Ok(Arc::clone(factory))
    }

    pub fn resolve_for_request(
        &self,
        key: &KernelKey,
        backend_id: &str,
        request_kind: EvaluationRequestKind,
        available_capabilities: &HashMap<String, u32>,
    ) -> Result<Arc<dyn KernelFactory>, KernelRegistryError> {
        let factory = self.resolve(key, backend_id, available_capabilities)?;
        if !factory.descriptor().supports_request_kind(request_kind) {
            return Err(KernelRegistryError {
                code: "unsupported_evaluation_request",
                message: format!(
                    "Kernel '{}' does not support request kind '{request_kind:?}'.",
                    factory.descriptor().implementation_id
                ),
            });
        }
        Ok(factory)
    }
}

pub trait KernelFactory: Send + Sync {
    fn descriptor(&self) -> &KernelDescriptor;

    /// Selects the resource-estimation contract for instances created by this factory.
    /// Static-only is the compatibility default; request-specific factories must provide a
    /// bounded estimate or an explicit unknown result before their work can be admitted.
    fn resource_estimation_policy(&self) -> KernelResourceEstimationPolicy {
        KernelResourceEstimationPolicy::StaticOnly
    }

    /// Declares whether successful outputs may be reused by the evaluation cache.
    /// Implementations must opt in only when execution is pure, has no external dependencies,
    /// and has no observable side effects. Stateful execution remains ineligible.
    fn cache_policy(&self) -> crate::KernelCachePolicy {
        crate::KernelCachePolicy::Never
    }

    fn create_instance(
        &self,
        node_id: &str,
        parameters: Arc<Map<String, Value>>,
    ) -> Result<Box<dyn KernelInstance>, KernelError>;
}

pub trait KernelInstance: Send + Sync {
    /// Estimates the complete per-request reservation without executing the kernel.
    ///
    /// Request-specific factories must override this method. The request and inputs are the exact
    /// immutable values that will be supplied to execution. The borrowed view avoids cloning
    /// payloads before admission. Implementations must not allocate media payloads, wait for
    /// resources, or mutate state while estimating.
    fn estimate_resources(
        &self,
        _request: &EvaluationRequest,
        _inputs: &KernelInputView<'_>,
    ) -> KernelResourceEstimate {
        KernelResourceEstimate::Unknown {
            code: "kernel_resource_estimate_unavailable",
            message: "The request-specific kernel did not provide a bounded resource estimate."
                .to_owned(),
        }
    }

    /// Creates one state object. The scheduler controls its lifetime and scope.
    fn create_state(&self) -> Result<Option<Box<dyn KernelState>>, KernelError> {
        Ok(None)
    }

    fn execute<'a>(
        &'a self,
        context: KernelContext,
        inputs: KernelInputs,
        state: Option<&'a Mutex<Box<dyn KernelState>>>,
    ) -> KernelFuture<'a>;

    /// Executes a request and optionally reports the next cursor for stateful stream progress.
    ///
    /// Existing kernels need not implement this method. The default preserves their output and
    /// reports no cursor; stream-aware kernels override it to provide explicit progress metadata.
    fn execute_with_progress<'a>(
        &'a self,
        context: KernelContext,
        inputs: KernelInputs,
        state: Option<&'a Mutex<Box<dyn KernelState>>>,
    ) -> KernelExecutionFuture<'a> {
        let future = self.execute(context, inputs, state);
        Box::pin(async move {
            future.await.map(|outputs| KernelExecutionResult {
                outputs,
                next_stream_cursor: None,
            })
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KernelStateCheckpoint {
    format_version: u32,
    payload: Vec<u8>,
}

impl KernelStateCheckpoint {
    pub fn new(format_version: u32, payload: Vec<u8>) -> Result<Self, KernelError> {
        if format_version == 0 {
            return Err(KernelError::new(
                "invalid_state_checkpoint_version",
                "State checkpoint format versions start at 1.",
            ));
        }
        Ok(Self {
            format_version,
            payload,
        })
    }

    pub fn format_version(&self) -> u32 {
        self.format_version
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

pub trait KernelState: Any + Send {
    fn as_any_mut(&mut self) -> &mut dyn Any;

    fn reset(&mut self) -> Result<(), KernelError>;

    fn checkpoint(&self) -> Result<Option<KernelStateCheckpoint>, KernelError> {
        Ok(None)
    }

    fn restore(&mut self, _checkpoint: &KernelStateCheckpoint) -> Result<(), KernelError> {
        Err(KernelError::new(
            "state_restore_unsupported",
            "This kernel state does not support checkpoint restoration.",
        ))
    }
}

pub type KernelFuture<'a> =
    Pin<Box<dyn Future<Output = Result<KernelOutputs, KernelError>> + Send + 'a>>;

pub type KernelExecutionFuture<'a> =
    Pin<Box<dyn Future<Output = Result<KernelExecutionResult, KernelError>> + Send + 'a>>;

pub struct KernelExecutionResult {
    pub outputs: KernelOutputs,
    pub next_stream_cursor: Option<MediaTime>,
}

pub type KernelInputs = BTreeMap<String, Vec<MediaValue>>;
/// Borrowed view of the exact upstream values used for request-specific resource estimation.
/// Constructing this view does not clone media payloads.
pub type KernelInputView<'a> = BTreeMap<String, Vec<&'a MediaValue>>;
pub type KernelOutputs = BTreeMap<String, Vec<MediaValue>>;

pub fn validate_kernel_inputs(
    definition: &NodeDefinition,
    inputs: &KernelInputs,
    backend_id: &str,
) -> Result<(), KernelError> {
    validate_kernel_inputs_with_readiness(definition, inputs, backend_id, true)
}

pub(crate) fn validate_kernel_inputs_before_wait(
    definition: &NodeDefinition,
    inputs: &KernelInputs,
    backend_id: &str,
) -> Result<(), KernelError> {
    validate_kernel_inputs_with_readiness(definition, inputs, backend_id, false)
}

/// Validates a borrowed input view without cloning payloads or waiting for backend resources.
pub(crate) fn validate_kernel_input_view_before_wait(
    definition: &NodeDefinition,
    inputs: &KernelInputView<'_>,
    backend_id: &str,
) -> Result<(), KernelError> {
    for port_id in inputs.keys() {
        if !definition.inputs.iter().any(|port| port.id == *port_id) {
            return Err(KernelError::new(
                "unknown_kernel_input_port",
                format!("Input port '{port_id}' is not declared by the node definition."),
            )
            .at_port(port_id));
        }
    }

    for port in &definition.inputs {
        let values = inputs.get(&port.id).map(Vec::as_slice).unwrap_or(&[]);
        let cardinality_valid = match &port.cardinality {
            PortCardinality::One => values.len() == 1,
            PortCardinality::Optional => values.len() <= 1,
            PortCardinality::Many => true,
        };
        if !cardinality_valid {
            let code = if matches!(&port.cardinality, PortCardinality::One) && values.is_empty() {
                "kernel_input_missing"
            } else {
                "kernel_input_cardinality_exceeded"
            };
            return Err(KernelError::new(
                code,
                format!(
                    "Input '{}' has {} values, which violates its {:?} cardinality.",
                    port.id,
                    values.len(),
                    port.cardinality
                ),
            )
            .at_port(&port.id));
        }

        for value in values {
            let actual_type = value.data_type();
            if !port.data_type.accepts(&actual_type) {
                return Err(KernelError::new(
                    "kernel_input_type_mismatch",
                    format!(
                        "Input '{}' expects {:?}, received {:?}.",
                        port.id, port.data_type, actual_type
                    ),
                )
                .at_port(&port.id));
            }
            validate_media_value_backend(value, backend_id, &port.id, false)?;
        }
    }
    Ok(())
}

fn validate_kernel_inputs_with_readiness(
    definition: &NodeDefinition,
    inputs: &KernelInputs,
    backend_id: &str,
    require_ready: bool,
) -> Result<(), KernelError> {
    for port_id in inputs.keys() {
        if !definition.inputs.iter().any(|port| port.id == *port_id) {
            return Err(KernelError::new(
                "unknown_kernel_input_port",
                format!("Input port '{port_id}' is not declared by the node definition."),
            )
            .at_port(port_id));
        }
    }

    for port in &definition.inputs {
        let values = inputs.get(&port.id).map(Vec::as_slice).unwrap_or(&[]);
        let cardinality_valid = match &port.cardinality {
            PortCardinality::One => values.len() == 1,
            PortCardinality::Optional => values.len() <= 1,
            PortCardinality::Many => true,
        };
        if !cardinality_valid {
            let code = if matches!(&port.cardinality, PortCardinality::One) && values.is_empty() {
                "kernel_input_missing"
            } else {
                "kernel_input_cardinality_exceeded"
            };
            return Err(KernelError::new(
                code,
                format!(
                    "Input '{}' has {} values, which violates its {:?} cardinality.",
                    port.id,
                    values.len(),
                    port.cardinality
                ),
            )
            .at_port(&port.id));
        }

        for value in values {
            let actual_type = value.data_type();
            if !port.data_type.accepts(&actual_type) {
                return Err(KernelError::new(
                    "kernel_input_type_mismatch",
                    format!(
                        "Input '{}' expects {:?}, received {:?}.",
                        port.id, port.data_type, actual_type
                    ),
                )
                .at_port(&port.id));
            }
            validate_media_value_backend(value, backend_id, &port.id, require_ready)?;
        }
    }
    Ok(())
}

pub fn validate_kernel_outputs(
    definition: &NodeDefinition,
    request: &EvaluationRequest,
    outputs: &KernelOutputs,
    backend_id: &str,
) -> Result<(), KernelError> {
    request
        .validate()
        .map_err(|error| KernelError::new("invalid_evaluation_request", error.message))?;

    for port_id in outputs.keys() {
        if !definition.outputs.iter().any(|port| port.id == *port_id) {
            return Err(KernelError::new(
                "unknown_kernel_output_port",
                format!("Output port '{port_id}' is not declared by the node definition."),
            )
            .at_port(port_id));
        }
    }

    let output_limit = match request {
        EvaluationRequest::At { .. }
        | EvaluationRequest::Frame { .. }
        | EvaluationRequest::AudioSamples { .. } => 1,
        EvaluationRequest::Interval { max_items, .. }
        | EvaluationRequest::Stream { max_items, .. } => max_items.get(),
    };

    for port in &definition.outputs {
        let values = outputs.get(&port.id).map(Vec::as_slice).unwrap_or(&[]);
        if values.len() > output_limit {
            return Err(KernelError::new(
                "kernel_output_limit_exceeded",
                format!(
                    "Output '{}' returned {} values; request limit is {} per output port.",
                    port.id,
                    values.len(),
                    output_limit
                ),
            )
            .at_port(&port.id));
        }

        for value in values {
            let actual_type = value.data_type();
            if !port.data_type.accepts(&actual_type) {
                return Err(KernelError::new(
                    "kernel_output_type_mismatch",
                    format!(
                        "Output '{}' declares {:?}, returned {:?}.",
                        port.id, port.data_type, actual_type
                    ),
                )
                .at_port(&port.id));
            }
            validate_media_value_backend(value, backend_id, &port.id, false)?;
        }
    }
    Ok(())
}

fn validate_media_value_backend(
    value: &MediaValue,
    backend_id: &str,
    port_id: &str,
    require_ready: bool,
) -> Result<(), KernelError> {
    match value {
        MediaValue::Image(image) | MediaValue::Mask(image) => {
            for plane in image.planes() {
                validate_buffer_backend(&plane.buffer, backend_id, port_id, require_ready)?;
            }
        }
        MediaValue::VideoFrame(frame) => {
            for plane in frame.image.planes() {
                validate_buffer_backend(&plane.buffer, backend_id, port_id, require_ready)?;
            }
        }
        MediaValue::AudioBlock(audio) => {
            for plane in audio.planes() {
                validate_buffer_backend(plane, backend_id, port_id, require_ready)?;
            }
        }
        MediaValue::Geometry(geometry) => {
            for attribute in geometry.attributes() {
                validate_buffer_backend(&attribute.buffer, backend_id, port_id, require_ready)?;
            }
            if let Some(indices) = geometry.indices() {
                validate_buffer_backend(&indices.buffer, backend_id, port_id, require_ready)?;
            }
        }
        MediaValue::VectorScene(scene) => {
            validate_buffer_backend(&scene.commands, backend_id, port_id, require_ready)?;
        }
        MediaValue::Event(buffer) | MediaValue::Custom(crate::CustomPayload { buffer, .. }) => {
            validate_buffer_backend(buffer, backend_id, port_id, require_ready)?;
        }
        MediaValue::Text(_) => {}
    }
    Ok(())
}

fn validate_buffer_backend(
    buffer: &BufferView,
    backend_id: &str,
    port_id: &str,
    require_ready: bool,
) -> Result<(), KernelError> {
    if let Some(resource_backend) = buffer.backend_id() {
        if resource_backend != backend_id {
            return Err(
                KernelError::new(
                    "kernel_backend_resource_mismatch",
                    format!(
                        "Port '{port_id}' contains a resource from backend '{resource_backend}', but the selected kernel backend is '{backend_id}'."
                    ),
                )
                .at_port(port_id),
            );
        }
    }
    if require_ready && !buffer.is_ready() {
        return Err(KernelError::new(
            "kernel_backend_resource_not_ready",
            format!("Port '{port_id}' contains a backend resource that is not ready."),
        )
        .at_port(port_id)
        .retryable(true));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KernelError {
    pub code: &'static str,
    pub message: String,
    pub port: Option<String>,
    pub retryable: bool,
    pub node_id: Option<String>,
    pub request_kind: Option<EvaluationRequestKind>,
}

impl KernelError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            port: None,
            retryable: false,
            node_id: None,
            request_kind: None,
        }
    }

    /// Attaches the node and request context at the kernel invocation boundary.
    pub fn with_execution_context(
        mut self,
        node_id: impl Into<String>,
        request_kind: EvaluationRequestKind,
    ) -> Self {
        self.node_id = Some(node_id.into());
        self.request_kind = Some(request_kind);
        self
    }

    pub fn at_port(mut self, port: impl Into<String>) -> Self {
        self.port = Some(port.into());
        self
    }

    pub fn retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }
}

#[derive(Debug, Default)]
struct CancellationState {
    cancelled: AtomicBool,
    wakers: Mutex<Vec<Waker>>,
}

#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    state: Arc<CancellationState>,
}

impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        if self.state.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        let wakers = {
            let mut registered = self
                .state
                .wakers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *registered)
        };
        for waker in wakers {
            waker.wake();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.state.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn register_waker(&self, waker: &Waker) {
        if self.is_cancelled() {
            waker.wake_by_ref();
            return;
        }
        let mut registered = self
            .state
            .wakers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.is_cancelled() {
            drop(registered);
            waker.wake_by_ref();
            return;
        }
        if !registered
            .iter()
            .any(|registered| registered.will_wake(waker))
        {
            registered.push(waker.clone());
        }
    }

    pub(crate) fn unregister_waker(&self, waker: &Waker) {
        let mut registered = self
            .state
            .wakers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        registered.retain(|registered| !registered.will_wake(waker));
    }
}

#[derive(Debug, Clone)]
pub struct KernelContext {
    pub request: EvaluationRequest,
    pub cancellation: CancellationToken,
}

impl KernelContext {
    pub fn new(
        request: EvaluationRequest,
        cancellation: CancellationToken,
    ) -> Result<Self, KernelError> {
        request
            .validate()
            .map_err(|error| KernelError::new("invalid_evaluation_request", error.message))?;
        Ok(Self {
            request,
            cancellation,
        })
    }

    pub fn request_kind(&self) -> EvaluationRequestKind {
        self.request.kind()
    }
}

fn validate_descriptor(descriptor: &KernelDescriptor) -> Result<(), KernelRegistryError> {
    if !valid_identifier(&descriptor.key.node_kind)
        || !descriptor.key.node_kind.contains('.')
        || descriptor.key.node_definition_version == 0
    {
        return Err(KernelRegistryError {
            code: "invalid_kernel_node_key",
            message: "Kernel node keys require a namespaced kind and positive definition version."
                .to_owned(),
        });
    }
    if !valid_identifier(&descriptor.implementation_id)
        || !descriptor.implementation_id.contains('.')
        || descriptor.implementation_version == 0
        || !valid_identifier(&descriptor.backend_id)
        || !descriptor.backend_id.contains('.')
    {
        return Err(KernelRegistryError {
            code: "invalid_kernel_identity",
            message: "Kernel implementation and backend identifiers must be namespaced; implementation version must be positive."
                .to_owned(),
        });
    }
    if descriptor.request_kinds.is_empty() {
        return Err(KernelRegistryError {
            code: "kernel_has_no_supported_requests",
            message: "A kernel must declare at least one supported evaluation request kind."
                .to_owned(),
        });
    }

    let mut capability_ids = BTreeSet::new();
    for capability in &descriptor.capabilities {
        if !valid_identifier(&capability.id)
            || capability.version == 0
            || !capability_ids.insert(&capability.id)
        {
            return Err(KernelRegistryError {
                code: "invalid_kernel_capability",
                message: format!(
                    "Kernel capability '{}' is invalid or duplicated.",
                    capability.id
                ),
            });
        }
    }
    Ok(())
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.split('.').all(|segment| {
            !segment.is_empty()
                && segment.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'_' | b'-')
                })
                && segment
                    .bytes()
                    .next()
                    .is_some_and(|byte| byte.is_ascii_lowercase())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    use aevum_core::{NodeExample, NodeMetadata, PortMetadata};

    use crate::Buffer;
    use aevum_core::{
        ExecutionSemantics, InputPort, OutputPort, PortType, ResourceRequirements, TemporalWindow,
    };

    #[derive(Debug)]
    struct TestBackendResource {
        backend_id: String,
        byte_len: u64,
        ready: bool,
    }

    impl crate::BackendResource for TestBackendResource {
        fn backend_id(&self) -> &str {
            &self.backend_id
        }

        fn byte_len(&self) -> u64 {
            self.byte_len
        }

        fn is_ready(&self) -> bool {
            self.ready
        }

        fn wait_ready<'a>(
            &'a self,
            cancellation: CancellationToken,
        ) -> crate::BackendResourceFuture<'a> {
            Box::pin(async move {
                if cancellation.is_cancelled() {
                    return Err(crate::BufferError {
                        code: "backend_resource_wait_cancelled",
                        message: "Backend resource completion wait was cancelled.".to_owned(),
                    });
                }
                if self.ready {
                    Ok(())
                } else {
                    Err(crate::BufferError {
                        code: "backend_resource_not_ready",
                        message: "The test backend resource is not ready.".to_owned(),
                    })
                }
            })
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn test_node_definition() -> NodeDefinition {
        NodeDefinition {
            kind: "test.kernel".to_owned(),
            version: 1,
            inputs: vec![
                InputPort {
                    id: "text".to_owned(),
                    data_type: PortType::Text,
                    cardinality: PortCardinality::One,
                },
                InputPort {
                    id: "optional".to_owned(),
                    data_type: PortType::Text,
                    cardinality: PortCardinality::Optional,
                },
                InputPort {
                    id: "many".to_owned(),
                    data_type: PortType::Text,
                    cardinality: PortCardinality::Many,
                },
                InputPort {
                    id: "event".to_owned(),
                    data_type: PortType::Event,
                    cardinality: PortCardinality::Optional,
                },
            ],
            outputs: vec![
                OutputPort {
                    id: "text".to_owned(),
                    data_type: PortType::Text,
                },
                OutputPort {
                    id: "event".to_owned(),
                    data_type: PortType::Event,
                },
            ],
            parameters_schema: serde_json::json!({"type": "object"}),
            metadata: NodeMetadata {
                metadata_version: 1,
                summary: "Test media value passthrough.".to_owned(),
                description: "Exercises typed media ports and backend validation in kernel tests."
                    .to_owned(),
                domain: "test.utility".to_owned(),
                tags: vec!["test".to_owned()],
                parameters: BTreeMap::new(),
                inputs: BTreeMap::from([
                    (
                        "text".to_owned(),
                        PortMetadata {
                            description: "Required text input.".to_owned(),
                            semantic: "A text payload.".to_owned(),
                            unit: None,
                        },
                    ),
                    (
                        "optional".to_owned(),
                        PortMetadata {
                            description: "Optional text input.".to_owned(),
                            semantic: "An optional text payload.".to_owned(),
                            unit: None,
                        },
                    ),
                    (
                        "many".to_owned(),
                        PortMetadata {
                            description: "Multiple text inputs.".to_owned(),
                            semantic: "A sequence of text payloads.".to_owned(),
                            unit: None,
                        },
                    ),
                    (
                        "event".to_owned(),
                        PortMetadata {
                            description: "Optional event input.".to_owned(),
                            semantic: "An opaque event buffer.".to_owned(),
                            unit: None,
                        },
                    ),
                ]),
                outputs: BTreeMap::from([
                    (
                        "text".to_owned(),
                        PortMetadata {
                            description: "Text output.".to_owned(),
                            semantic: "A text payload.".to_owned(),
                            unit: None,
                        },
                    ),
                    (
                        "event".to_owned(),
                        PortMetadata {
                            description: "Event output.".to_owned(),
                            semantic: "An opaque event buffer.".to_owned(),
                            unit: None,
                        },
                    ),
                ]),
                examples: vec![NodeExample {
                    id: "basic".to_owned(),
                    title: "Text passthrough".to_owned(),
                    description: "Supply one required text value.".to_owned(),
                    parameters: BTreeMap::new(),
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

    fn backend_event(backend_id: &str, ready: bool) -> MediaValue {
        let resource = TestBackendResource {
            backend_id: backend_id.to_owned(),
            byte_len: 1,
            ready,
        };
        let buffer = Buffer::from_backend(Arc::new(resource));
        MediaValue::Event(buffer.view(0, 1).unwrap())
    }

    fn at_request() -> EvaluationRequest {
        EvaluationRequest::At {
            time: crate::MediaTime {
                ticks: 0,
                timebase: aevum_core::Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        }
    }

    struct TestFactory {
        descriptor: KernelDescriptor,
    }

    impl KernelFactory for TestFactory {
        fn descriptor(&self) -> &KernelDescriptor {
            &self.descriptor
        }

        fn create_instance(
            &self,
            _node_id: &str,
            _parameters: Arc<Map<String, Value>>,
        ) -> Result<Box<dyn KernelInstance>, KernelError> {
            Ok(Box::new(TestInstance))
        }
    }

    struct CounterState {
        value: u64,
    }

    impl KernelState for CounterState {
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn reset(&mut self) -> Result<(), KernelError> {
            self.value = 0;
            Ok(())
        }

        fn checkpoint(&self) -> Result<Option<KernelStateCheckpoint>, KernelError> {
            Ok(Some(KernelStateCheckpoint::new(
                1,
                self.value.to_le_bytes().to_vec(),
            )?))
        }

        fn restore(&mut self, checkpoint: &KernelStateCheckpoint) -> Result<(), KernelError> {
            if checkpoint.format_version() != 1 || checkpoint.payload().len() != 8 {
                return Err(KernelError::new(
                    "invalid_counter_checkpoint",
                    "Counter checkpoint must use format version 1 and contain 8 bytes.",
                ));
            }
            self.value = u64::from_le_bytes(
                checkpoint
                    .payload()
                    .try_into()
                    .expect("checkpoint length was validated"),
            );
            Ok(())
        }
    }

    struct TestInstance;

    impl KernelInstance for TestInstance {
        fn execute<'a>(
            &'a self,
            _context: KernelContext,
            _inputs: KernelInputs,
            _state: Option<&'a Mutex<Box<dyn KernelState>>>,
        ) -> KernelFuture<'a> {
            Box::pin(async { Ok(BTreeMap::new()) })
        }
    }

    fn factory() -> Arc<dyn KernelFactory> {
        Arc::new(TestFactory {
            descriptor: KernelDescriptor {
                key: KernelKey {
                    node_kind: "image.transform".to_owned(),
                    node_definition_version: 1,
                },
                implementation_id: "aevum.reference.image_transform".to_owned(),
                implementation_version: 1,
                backend_id: "cpu.reference".to_owned(),
                capabilities: vec![CapabilityRequirement {
                    id: "cpu.image".to_owned(),
                    version: 1,
                    optional: false,
                }],
                request_kinds: BTreeSet::from([EvaluationRequestKind::Frame]),
                determinism: KernelDeterminism::Deterministic,
            },
        })
    }

    #[test]
    fn validates_input_port_cardinality_and_types() {
        let definition = test_node_definition();
        let valid = BTreeMap::from([
            (
                "text".to_owned(),
                vec![MediaValue::Text("required".to_owned())],
            ),
            (
                "many".to_owned(),
                vec![
                    MediaValue::Text("first".to_owned()),
                    MediaValue::Text("second".to_owned()),
                ],
            ),
        ]);
        assert!(validate_kernel_inputs(&definition, &valid, "cpu.reference").is_ok());

        let missing_required = BTreeMap::new();
        assert_eq!(
            validate_kernel_inputs(&definition, &missing_required, "cpu.reference")
                .err()
                .unwrap()
                .code,
            "kernel_input_missing"
        );

        let too_many_optional = BTreeMap::from([
            (
                "text".to_owned(),
                vec![MediaValue::Text("required".to_owned())],
            ),
            (
                "optional".to_owned(),
                vec![
                    MediaValue::Text("first".to_owned()),
                    MediaValue::Text("second".to_owned()),
                ],
            ),
        ]);
        assert_eq!(
            validate_kernel_inputs(&definition, &too_many_optional, "cpu.reference")
                .err()
                .unwrap()
                .code,
            "kernel_input_cardinality_exceeded"
        );

        let wrong_type = BTreeMap::from([(
            "text".to_owned(),
            vec![backend_event("cpu.reference", true)],
        )]);
        assert_eq!(
            validate_kernel_inputs(&definition, &wrong_type, "cpu.reference")
                .err()
                .unwrap()
                .code,
            "kernel_input_type_mismatch"
        );

        let unknown_port = BTreeMap::from([(
            "unknown".to_owned(),
            vec![MediaValue::Text("value".to_owned())],
        )]);
        assert_eq!(
            validate_kernel_inputs(&definition, &unknown_port, "cpu.reference")
                .err()
                .unwrap()
                .code,
            "unknown_kernel_input_port"
        );
    }

    #[test]
    fn input_preflight_checks_backend_identity_before_resource_readiness() {
        let definition = test_node_definition();
        let mismatched = BTreeMap::from([
            (
                "text".to_owned(),
                vec![MediaValue::Text("required".to_owned())],
            ),
            ("event".to_owned(), vec![backend_event("gpu.vulkan", false)]),
        ]);

        let error = validate_kernel_inputs_before_wait(&definition, &mismatched, "cpu.reference")
            .unwrap_err();
        assert_eq!(error.code, "kernel_backend_resource_mismatch");
        assert_eq!(error.port.as_deref(), Some("event"));

        let not_ready = BTreeMap::from([
            (
                "text".to_owned(),
                vec![MediaValue::Text("required".to_owned())],
            ),
            (
                "event".to_owned(),
                vec![backend_event("cpu.reference", false)],
            ),
        ]);
        assert!(
            validate_kernel_inputs_before_wait(&definition, &not_ready, "cpu.reference").is_ok()
        );
        assert_eq!(
            validate_kernel_inputs(&definition, &not_ready, "cpu.reference")
                .unwrap_err()
                .code,
            "kernel_backend_resource_not_ready"
        );
    }

    #[test]
    fn validates_backend_resource_identity_and_readiness_on_inputs() {
        let definition = test_node_definition();
        let mismatched = BTreeMap::from([
            (
                "text".to_owned(),
                vec![MediaValue::Text("required".to_owned())],
            ),
            ("event".to_owned(), vec![backend_event("gpu.vulkan", true)]),
        ]);
        assert_eq!(
            validate_kernel_inputs(&definition, &mismatched, "cpu.reference")
                .err()
                .unwrap()
                .code,
            "kernel_backend_resource_mismatch"
        );

        let not_ready = BTreeMap::from([
            (
                "text".to_owned(),
                vec![MediaValue::Text("required".to_owned())],
            ),
            (
                "event".to_owned(),
                vec![backend_event("cpu.reference", false)],
            ),
        ]);
        let error = validate_kernel_inputs(&definition, &not_ready, "cpu.reference")
            .err()
            .unwrap();
        assert_eq!(error.code, "kernel_backend_resource_not_ready");
        assert!(error.retryable);
    }

    #[test]
    fn validates_output_types_and_request_item_limits() {
        let definition = test_node_definition();
        let valid = BTreeMap::from([(
            "text".to_owned(),
            vec![MediaValue::Text("result".to_owned())],
        )]);
        assert!(
            validate_kernel_outputs(&definition, &at_request(), &valid, "cpu.reference").is_ok()
        );

        let multiple_at_values = BTreeMap::from([(
            "text".to_owned(),
            vec![
                MediaValue::Text("first".to_owned()),
                MediaValue::Text("second".to_owned()),
            ],
        )]);
        assert_eq!(
            validate_kernel_outputs(
                &definition,
                &at_request(),
                &multiple_at_values,
                "cpu.reference"
            )
            .err()
            .unwrap()
            .code,
            "kernel_output_limit_exceeded"
        );

        let interval = EvaluationRequest::Interval {
            interval: crate::TimeInterval::new(
                crate::MediaTime {
                    ticks: 0,
                    timebase: aevum_core::Rational {
                        numerator: 30,
                        denominator: 1,
                    },
                },
                crate::MediaTime {
                    ticks: 30,
                    timebase: aevum_core::Rational {
                        numerator: 30,
                        denominator: 1,
                    },
                },
            )
            .unwrap(),
            max_items: std::num::NonZeroUsize::new(2).unwrap(),
        };
        assert!(
            validate_kernel_outputs(&definition, &interval, &multiple_at_values, "cpu.reference")
                .is_ok()
        );

        let stream = EvaluationRequest::Stream {
            start: None,
            end: None,
            max_items: std::num::NonZeroUsize::new(1).unwrap(),
        };
        assert_eq!(
            validate_kernel_outputs(&definition, &stream, &multiple_at_values, "cpu.reference")
                .err()
                .unwrap()
                .code,
            "kernel_output_limit_exceeded"
        );

        let wrong_type = BTreeMap::from([(
            "text".to_owned(),
            vec![backend_event("cpu.reference", true)],
        )]);
        assert_eq!(
            validate_kernel_outputs(&definition, &at_request(), &wrong_type, "cpu.reference")
                .err()
                .unwrap()
                .code,
            "kernel_output_type_mismatch"
        );
    }

    #[test]
    fn output_resources_must_match_backend_but_may_become_ready_asynchronously() {
        let definition = test_node_definition();
        let outputs = BTreeMap::from([(
            "event".to_owned(),
            vec![backend_event("cpu.reference", false)],
        )]);
        assert!(
            validate_kernel_outputs(&definition, &at_request(), &outputs, "cpu.reference").is_ok()
        );

        let mismatched =
            BTreeMap::from([("event".to_owned(), vec![backend_event("gpu.vulkan", true)])]);
        assert_eq!(
            validate_kernel_outputs(&definition, &at_request(), &mismatched, "cpu.reference")
                .err()
                .unwrap()
                .code,
            "kernel_backend_resource_mismatch"
        );
    }

    #[test]
    fn resolves_a_kernel_only_for_its_explicit_backend_and_capabilities() {
        let mut registry = KernelRegistry::new();
        registry.register(factory()).unwrap();
        let key = KernelKey {
            node_kind: "image.transform".to_owned(),
            node_definition_version: 1,
        };
        let available = HashMap::from([("cpu.image".to_owned(), 1)]);

        assert!(registry.resolve(&key, "cpu.reference", &available).is_ok());
        assert_eq!(
            registry
                .resolve(&key, "gpu.vulkan", &available)
                .err()
                .unwrap()
                .code,
            "missing_backend_kernel"
        );
        assert_eq!(
            registry
                .resolve(&key, "cpu.reference", &HashMap::new())
                .err()
                .unwrap()
                .code,
            "kernel_capability_unavailable"
        );

        assert_eq!(
            registry
                .resolve_for_request(
                    &key,
                    "cpu.reference",
                    EvaluationRequestKind::AudioSamples,
                    &available
                )
                .err()
                .unwrap()
                .code,
            "unsupported_evaluation_request"
        );
    }

    #[test]
    fn rejects_duplicate_backend_implementations() {
        let mut registry = KernelRegistry::new();
        registry.register(factory()).unwrap();
        assert_eq!(
            registry.register(factory()).unwrap_err().code,
            "duplicate_kernel_backend"
        );
    }

    #[derive(Debug)]
    struct WakeCounter(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn cancellation_token_wakes_registered_futures_once() {
        let token = CancellationToken::new();
        let counter = Arc::new(WakeCounter(std::sync::atomic::AtomicUsize::new(0)));
        let waker = std::task::Waker::from(Arc::clone(&counter));

        token.register_waker(&waker);
        token.cancel();
        token.cancel();

        assert!(token.is_cancelled());
        assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn cancellation_tokens_share_cancellation_state() {
        let token = CancellationToken::new();
        let worker_token = token.clone();
        assert!(!worker_token.is_cancelled());
        token.cancel();
        assert!(worker_token.is_cancelled());
    }

    #[test]
    fn state_can_reset_and_round_trip_a_versioned_checkpoint() {
        let mut state = CounterState { value: 42 };
        let checkpoint = state.checkpoint().unwrap().unwrap();
        assert_eq!(checkpoint.format_version, 1);

        state.value = 7;
        state.reset().unwrap();
        assert_eq!(state.value, 0);

        state.restore(&checkpoint).unwrap();
        assert_eq!(state.value, 42);
    }

    #[test]
    fn rejects_unversioned_state_checkpoints() {
        assert_eq!(
            KernelStateCheckpoint::new(0, Vec::new()).unwrap_err().code,
            "invalid_state_checkpoint_version"
        );
    }

    #[test]
    fn validates_supported_request_declarations() {
        let mut descriptor = factory().descriptor().clone();
        descriptor.request_kinds.clear();
        assert_eq!(
            validate_descriptor(&descriptor).unwrap_err().code,
            "kernel_has_no_supported_requests"
        );
    }
}
