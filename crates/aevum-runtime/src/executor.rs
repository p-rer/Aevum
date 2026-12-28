use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use aevum_core::{NodeDefinition, StateScope};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{
    BufferView, CancellationToken, EvaluationRequest, EvaluationRequestKind, KernelCachePolicy,
    KernelContext, KernelDescriptor, KernelError, KernelExecutionFuture, KernelFactory,
    KernelFuture, KernelInputView, KernelInputs, KernelInstance, KernelKey, KernelOutputs,
    KernelResourceEstimate, KernelResourceEstimationPolicy, KernelState, KernelStateCheckpoint,
    MediaValue, validate_kernel_input_view_before_wait, validate_kernel_inputs,
    validate_kernel_inputs_before_wait, validate_kernel_outputs,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "scope", content = "id", rename_all = "snake_case")]
pub enum KernelStateScopeKey {
    Node,
    Stream(String),
    Request(String),
}

impl KernelStateScopeKey {
    pub(crate) fn validate_for_scope(&self, scope: &StateScope) -> Result<(), KernelError> {
        if matches!(self, Self::Stream(id) | Self::Request(id) if id.trim().is_empty()) {
            return Err(KernelError::new(
                "invalid_kernel_state_scope_key",
                "Stream and request state-scope identifiers must not be empty.",
            ));
        }

        let matches = matches!(
            (scope, self),
            (StateScope::PerNode, Self::Node)
                | (StateScope::PerStream, Self::Stream(_))
                | (StateScope::PerRequest, Self::Request(_))
                | (StateScope::PerFrame, Self::Request(_))
        );
        if !matches {
            return Err(KernelError::new(
                "kernel_state_scope_identity_mismatch",
                "The state-scope key kind does not match the node's declared state scope.",
            ));
        }
        Ok(())
    }
}

pub struct KernelStateHandle {
    node_id: String,
    kernel_key: KernelKey,
    implementation_id: String,
    implementation_version: u32,
    backend_id: String,
    scope: StateScope,
    scope_key: KernelStateScopeKey,
    state: Arc<Mutex<Box<dyn KernelState>>>,
    usable: Arc<AtomicBool>,
    active_execution: Arc<AtomicBool>,
    single_use: bool,
    consumed: Arc<AtomicBool>,
}

impl KernelStateHandle {
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn kernel_key(&self) -> &KernelKey {
        &self.kernel_key
    }

    pub fn implementation_id(&self) -> &str {
        &self.implementation_id
    }

    pub fn implementation_version(&self) -> u32 {
        self.implementation_version
    }

    pub fn backend_id(&self) -> &str {
        &self.backend_id
    }

    pub fn scope(&self) -> &StateScope {
        &self.scope
    }

    pub fn scope_key(&self) -> &KernelStateScopeKey {
        &self.scope_key
    }

    pub(crate) fn is_usable(&self) -> bool {
        self.usable.load(Ordering::Acquire)
    }

    pub(crate) fn invalidate(&mut self) {
        self.usable.store(false, Ordering::Release);
    }

    pub(crate) fn is_execution_active(&self) -> bool {
        self.active_execution.load(Ordering::Acquire)
    }

    /// Clones the handle metadata while sharing state and lifecycle flags with the session.
    pub(crate) fn execution_lease(&self) -> Self {
        Self {
            node_id: self.node_id.clone(),
            kernel_key: self.kernel_key.clone(),
            implementation_id: self.implementation_id.clone(),
            implementation_version: self.implementation_version,
            backend_id: self.backend_id.clone(),
            scope: self.scope.clone(),
            scope_key: self.scope_key.clone(),
            state: Arc::clone(&self.state),
            usable: Arc::clone(&self.usable),
            active_execution: Arc::clone(&self.active_execution),
            single_use: self.single_use,
            consumed: Arc::clone(&self.consumed),
        }
    }

    pub fn reset(&mut self) -> Result<(), KernelError> {
        if self.single_use && self.consumed.load(Ordering::Acquire) {
            return Err(KernelError::new(
                "kernel_state_scope_exhausted",
                "Ephemeral state cannot be reused after its evaluation request has started.",
            ));
        }
        let mut state = self.state.lock().map_err(|_| state_lock_error())?;
        state.reset()?;
        self.usable.store(true, Ordering::Release);
        Ok(())
    }

    pub fn checkpoint(&self) -> Result<Option<KernelStateCheckpoint>, KernelError> {
        if self.single_use {
            return Err(KernelError::new(
                "ephemeral_kernel_state_not_checkpointable",
                "Per-frame and per-request state cannot be checkpointed.",
            ));
        }
        if !self.is_usable() {
            return Err(KernelError::new(
                "kernel_state_invalidated",
                "Kernel state cannot be checkpointed after an unsuccessful execution.",
            ));
        }
        self.state
            .lock()
            .map_err(|_| state_lock_error())?
            .checkpoint()
    }

    pub fn restore(&mut self, checkpoint: &KernelStateCheckpoint) -> Result<(), KernelError> {
        if self.single_use {
            return Err(KernelError::new(
                "ephemeral_kernel_state_not_checkpointable",
                "Per-frame and per-request state cannot be restored from checkpoints.",
            ));
        }
        self.state
            .lock()
            .map_err(|_| state_lock_error())?
            .restore(checkpoint)?;
        self.usable.store(true, Ordering::Release);
        Ok(())
    }

    fn matches_executor(&self, node_id: &str, descriptor: &KernelDescriptor) -> bool {
        self.node_id == node_id
            && self.kernel_key == descriptor.key
            && self.implementation_id == descriptor.implementation_id
            && self.implementation_version == descriptor.implementation_version
            && self.backend_id == descriptor.backend_id
    }
}

struct KernelStateExecutionGuard {
    active: Arc<AtomicBool>,
}

impl Drop for KernelStateExecutionGuard {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
    }
}

pub struct KernelExecutor {
    node_id: String,
    definition: Arc<NodeDefinition>,
    descriptor: KernelDescriptor,
    parameters: Arc<Map<String, Value>>,
    cache_policy: KernelCachePolicy,
    resource_estimation_policy: KernelResourceEstimationPolicy,
    instance: Box<dyn KernelInstance>,
}

impl KernelExecutor {
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Creates a node-scoped executor from an already resolved factory and validated parameters.
    pub fn new(
        factory: Arc<dyn KernelFactory>,
        definition: Arc<NodeDefinition>,
        node_id: &str,
        parameters: Arc<Map<String, Value>>,
    ) -> Result<Self, KernelError> {
        let descriptor = factory.descriptor().clone();
        if descriptor.key.node_kind != definition.kind
            || descriptor.key.node_definition_version != definition.version
        {
            return Err(KernelError::new(
                "kernel_node_definition_mismatch",
                format!(
                    "Kernel '{}' targets '{}@{}', but node '{}' is '{}@{}'.",
                    descriptor.implementation_id,
                    descriptor.key.node_kind,
                    descriptor.key.node_definition_version,
                    node_id,
                    definition.kind,
                    definition.version
                ),
            ));
        }

        aevum_core::validate_node_parameters(&definition, &parameters).map_err(|issues| {
            let code = match issues.first().map(|issue| issue.code.as_str()) {
                Some("invalid_parameter_schema") => "invalid_parameter_schema",
                _ => "invalid_node_parameters",
            };
            let message = issues
                .iter()
                .map(|issue| format!("{}: {}", issue.path, issue.message))
                .collect::<Vec<_>>()
                .join("; ");
            KernelError::new(code, message)
        })?;

        let cache_policy = factory.cache_policy();
        let resource_estimation_policy = factory.resource_estimation_policy();
        let instance = factory.create_instance(node_id, Arc::clone(&parameters))?;
        Ok(Self {
            node_id: node_id.to_owned(),
            definition,
            descriptor,
            parameters,
            cache_policy,
            resource_estimation_policy,
            instance,
        })
    }

    pub fn definition(&self) -> &NodeDefinition {
        &self.definition
    }

    pub fn descriptor(&self) -> &KernelDescriptor {
        &self.descriptor
    }

    /// Returns the immutable parameter snapshot used to construct this kernel instance.
    pub fn parameters(&self) -> &Map<String, Value> {
        &self.parameters
    }

    /// Returns the factory's cache policy captured when this executor was bound.
    pub fn cache_policy(&self) -> KernelCachePolicy {
        self.cache_policy
    }

    /// Returns the resource-estimation policy captured when this executor was bound.
    pub fn resource_estimation_policy(&self) -> KernelResourceEstimationPolicy {
        self.resource_estimation_policy
    }

    /// Estimates the complete resource reservation for one exact request and its borrowed input view.
    ///
    /// Static-only kernels use the immutable node-definition reservation. Request-specific kernels
    /// must return a bounded total reservation or an explicit unknown result; static baseline values
    /// are not added a second time.
    pub fn estimate_resources(
        &self,
        request: &EvaluationRequest,
        inputs: &KernelInputView<'_>,
    ) -> Result<KernelResourceEstimate, KernelError> {
        request
            .validate()
            .map_err(|error| KernelError::new("invalid_evaluation_request", error.message))?;
        if !self.descriptor.supports_request_kind(request.kind()) {
            return Err(KernelError::new(
                "unsupported_evaluation_request",
                format!(
                    "Kernel '{}' does not support request kind '{:?}'.",
                    self.descriptor.implementation_id,
                    request.kind()
                ),
            ));
        }
        validate_kernel_input_view_before_wait(
            &self.definition,
            inputs,
            &self.descriptor.backend_id,
        )?;
        match self.resource_estimation_policy {
            KernelResourceEstimationPolicy::StaticOnly => Ok(KernelResourceEstimate::Static {
                requirements: self.definition.resources.clone(),
            }),
            KernelResourceEstimationPolicy::RequestSpecific => {
                let estimate = self.instance.estimate_resources(request, inputs);
                if matches!(&estimate, KernelResourceEstimate::Static { .. }) {
                    return Err(KernelError::new(
                        "kernel_resource_estimate_policy_mismatch",
                        "A request-specific kernel returned a static-only resource estimate.",
                    ));
                }
                Ok(estimate)
            }
        }
    }

    /// Creates state using the scheduler-assigned identity required by the declared scope.
    pub fn create_state(
        &self,
        scope_key: Option<KernelStateScopeKey>,
    ) -> Result<Option<KernelStateHandle>, KernelError> {
        match (self.definition.state_scope(), scope_key) {
            (None, None) => {
                if self.instance.create_state()?.is_some() {
                    return Err(KernelError::new(
                        "unexpected_kernel_state",
                        "A stateless node implementation created mutable state.",
                    ));
                }
                Ok(None)
            }
            (None, Some(_)) => Err(KernelError::new(
                "unexpected_kernel_state",
                "A stateless node cannot be assigned a state-scope key.",
            )),
            (Some(_), None) => Err(KernelError::new(
                "kernel_state_scope_key_required",
                "A stateful node requires an explicit scheduler state-scope key.",
            )),
            (Some(scope), Some(scope_key)) => {
                scope_key.validate_for_scope(scope)?;
                let state = self.instance.create_state()?.ok_or_else(|| {
                    KernelError::new(
                        "kernel_state_required",
                        "A stateful node implementation did not create its required state.",
                    )
                })?;
                Ok(Some(KernelStateHandle {
                    node_id: self.node_id.clone(),
                    kernel_key: self.descriptor.key.clone(),
                    implementation_id: self.descriptor.implementation_id.clone(),
                    implementation_version: self.descriptor.implementation_version,
                    backend_id: self.descriptor.backend_id.clone(),
                    scope: scope.clone(),
                    scope_key,
                    state: Arc::new(Mutex::new(state)),
                    usable: Arc::new(AtomicBool::new(true)),
                    active_execution: Arc::new(AtomicBool::new(false)),
                    single_use: matches!(scope, StateScope::PerFrame | StateScope::PerRequest),
                    consumed: Arc::new(AtomicBool::new(false)),
                }))
            }
        }
    }

    /// Executes one validated request and returns explicit stream-progress metadata.
    pub fn execute_with_progress<'a>(
        &'a self,
        request: EvaluationRequest,
        inputs: KernelInputs,
        mut state: Option<&'a mut KernelStateHandle>,
        scope_key: Option<&'a KernelStateScopeKey>,
        cancellation: CancellationToken,
    ) -> KernelExecutionFuture<'a> {
        let node_id = self.node_id.clone();
        let request_kind = request.kind();
        let active_guard = state.as_deref_mut().map(|handle| {
            let active = Arc::clone(&handle.active_execution);
            active
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .ok()
                .map(|_| KernelStateExecutionGuard { active })
        });
        Box::pin(async move {
            let _active_guard = match active_guard {
                Some(Some(guard)) => Some(guard),
                Some(None) => {
                    return Err(KernelError::new(
                        "kernel_state_execution_in_progress",
                        "Another execution already owns this kernel state handle.",
                    )
                    .with_execution_context(node_id.clone(), request_kind));
                }
                None => None,
            };
            let result = async move {
                let context = KernelContext::new(request, cancellation.clone())?;
                let request_for_validation = context.request.clone();

                if !self.descriptor.supports_request_kind(request_kind) {
                    return Err(KernelError::new(
                        "unsupported_evaluation_request",
                        format!(
                            "Kernel '{}' does not support request kind '{request_kind:?}'.",
                            self.descriptor.implementation_id
                        ),
                    ));
                }

                let expected_scope = self.definition.state_scope();
                if expected_scope == Some(&StateScope::PerFrame)
                    && request_kind != EvaluationRequestKind::Frame
                {
                    return Err(KernelError::new(
                        "state_scope_request_mismatch",
                        "Per-frame state is valid only for frame evaluation requests.",
                    ));
                }

                match (expected_scope, state.as_deref_mut(), scope_key) {
                    (None, None, None) => {}
                    (None, _, _) => {
                        return Err(KernelError::new(
                            "unexpected_kernel_state",
                            "A stateless node cannot receive state or a state-scope key.",
                        ));
                    }
                    (Some(_), None, _) => {
                        return Err(KernelError::new(
                            "kernel_state_required",
                            "A stateful node requires a scheduler-owned state handle.",
                        ));
                    }
                    (Some(_), Some(_), None) => {
                        return Err(KernelError::new(
                            "kernel_state_scope_key_required",
                            "A stateful invocation requires its scheduler state-scope key.",
                        ));
                    }
                    (Some(scope), Some(handle), Some(scope_key)) => {
                        scope_key.validate_for_scope(scope)?;
                        if &handle.scope != scope {
                            return Err(KernelError::new(
                                "kernel_state_scope_mismatch",
                                "The supplied state handle has a different scope from the node definition.",
                            ));
                        }
                        if &handle.scope_key != scope_key {
                            return Err(KernelError::new(
                                "kernel_state_scope_identity_mismatch",
                                "The supplied state handle belongs to a different stream or evaluation request.",
                            ));
                        }
                        if !handle.matches_executor(&self.node_id, &self.descriptor) {
                            return Err(KernelError::new(
                                "kernel_state_identity_mismatch",
                                "The supplied state handle belongs to a different node or kernel implementation.",
                            ));
                        }
                        if handle.single_use && handle.consumed.load(Ordering::Acquire) {
                            return Err(KernelError::new(
                                "kernel_state_scope_exhausted",
                                "Per-frame and per-request state handles can be used for only one evaluation request.",
                            ));
                        }
                        if !handle.is_usable() {
                            return Err(KernelError::new(
                                "kernel_state_invalidated",
                                "Kernel state must be reset or restored before it can be reused.",
                            ));
                        }
                    }
                }

                if cancellation.is_cancelled() {
                    return Err(cancelled_error());
                }

                validate_kernel_inputs_before_wait(
                    &self.definition,
                    &inputs,
                    &self.descriptor.backend_id,
                )?;
                wait_kernel_values_ready(&inputs, &cancellation).await?;
                validate_kernel_inputs(&self.definition, &inputs, &self.descriptor.backend_id)?;

                let (state_cell, state_usable) = match state {
                    Some(handle) => {
                        handle.usable.store(false, Ordering::Release);
                        if handle.single_use {
                            handle.consumed.store(true, Ordering::Release);
                        }
                        (Some(handle.state.as_ref()), Some(handle.usable.as_ref()))
                    }
                    None => (None, None),
                };
                let execution = self
                    .instance
                    .execute_with_progress(context, inputs, state_cell)
                    .await?;
                let outputs = &execution.outputs;

                if cancellation.is_cancelled() {
                    return Err(cancelled_error());
                }

                self.validate_outputs(&request_for_validation, outputs)?;
                wait_kernel_values_ready(outputs, &cancellation).await?;

                if let Some(usable) = state_usable {
                    usable.store(true, Ordering::Release);
                }

                Ok(execution)
            }
            .await;
            result.map_err(|error| error.with_execution_context(node_id, request_kind))
        })
    }

    pub(crate) fn validate_inputs(&self, inputs: &KernelInputs) -> Result<(), KernelError> {
        validate_kernel_inputs_before_wait(
            &self.definition,
            inputs,
            &self.descriptor.backend_id,
        )?;
        validate_kernel_inputs(&self.definition, inputs, &self.descriptor.backend_id)
    }

    pub(crate) fn validate_outputs(
        &self,
        request: &EvaluationRequest,
        outputs: &KernelOutputs,
    ) -> Result<(), KernelError> {
        validate_kernel_outputs(
            &self.definition,
            request,
            outputs,
            &self.descriptor.backend_id,
        )
    }

    /// Executes with an owned state lease so the returned future does not borrow scheduler state.
    pub fn execute_with_owned_state<'a>(
        &'a self,
        request: EvaluationRequest,
        inputs: KernelInputs,
        mut state: KernelStateHandle,
        scope_key: KernelStateScopeKey,
        cancellation: CancellationToken,
    ) -> KernelExecutionFuture<'a> {
        Box::pin(async move {
            self.execute_with_progress(
                request,
                inputs,
                Some(&mut state),
                Some(&scope_key),
                cancellation,
            )
            .await
        })
    }

    /// Compatibility API returning only the validated kernel output values.
    pub fn execute<'a>(
        &'a self,
        request: EvaluationRequest,
        inputs: KernelInputs,
        state: Option<&'a mut KernelStateHandle>,
        scope_key: Option<&'a KernelStateScopeKey>,
        cancellation: CancellationToken,
    ) -> KernelFuture<'a> {
        let future = self.execute_with_progress(request, inputs, state, scope_key, cancellation);
        Box::pin(async move { future.await.map(|execution| execution.outputs) })
    }
}

async fn wait_kernel_values_ready(
    values_by_port: &KernelOutputs,
    cancellation: &CancellationToken,
) -> Result<(), KernelError> {
    for (port_id, values) in values_by_port {
        for value in values {
            wait_media_value_ready(value, port_id, cancellation).await?;
        }
    }
    Ok(())
}

async fn wait_media_value_ready(
    value: &MediaValue,
    port_id: &str,
    cancellation: &CancellationToken,
) -> Result<(), KernelError> {
    async fn wait_buffer(
        buffer: &BufferView,
        port_id: &str,
        cancellation: &CancellationToken,
    ) -> Result<(), KernelError> {
        buffer
            .wait_ready(cancellation.clone())
            .await
            .map_err(|error| KernelError::new(error.code, error.message).at_port(port_id))
    }

    match value {
        MediaValue::Image(image) | MediaValue::Mask(image) => {
            for plane in image.planes() {
                wait_buffer(&plane.buffer, port_id, cancellation).await?;
            }
        }
        MediaValue::VideoFrame(frame) => {
            for plane in frame.image.planes() {
                wait_buffer(&plane.buffer, port_id, cancellation).await?;
            }
        }
        MediaValue::AudioBlock(audio) => {
            for plane in audio.planes() {
                wait_buffer(plane, port_id, cancellation).await?;
            }
        }
        MediaValue::Geometry(geometry) => {
            for attribute in geometry.attributes() {
                wait_buffer(&attribute.buffer, port_id, cancellation).await?;
            }
            if let Some(indices) = geometry.indices() {
                wait_buffer(&indices.buffer, port_id, cancellation).await?;
            }
        }
        MediaValue::VectorScene(scene) => {
            wait_buffer(&scene.commands, port_id, cancellation).await?;
        }
        MediaValue::Event(buffer) => {
            wait_buffer(buffer, port_id, cancellation).await?;
        }
        MediaValue::Custom(payload) => {
            wait_buffer(&payload.buffer, port_id, cancellation).await?;
        }
        MediaValue::Text(_) => {}
    }
    Ok(())
}

fn cancelled_error() -> KernelError {
    KernelError::new("kernel_cancelled", "Kernel execution was cancelled.")
}

fn state_lock_error() -> KernelError {
    KernelError::new(
        "kernel_state_lock_poisoned",
        "Kernel state lock was poisoned.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::{
        any::Any,
        collections::{BTreeMap, BTreeSet},
        future::Future,
        task::{Context, Poll, Waker},
    };

    use aevum_core::{
        ExecutionSemantics, InputPort, NodeExample, NodeMetadata, OutputPort, PortCardinality,
        PortMetadata, PortType, ResourceRequirements, TemporalWindow,
    };

    use crate::{
        KernelCachePolicy, KernelDeterminism, KernelExecutionResult, KernelInputView,
        KernelResourceEstimate, KernelResourceEstimationPolicy,
    };

    struct TestFactory {
        descriptor: KernelDescriptor,
        stateful: bool,
        fail_execution: bool,
        next_stream_cursor: Option<crate::MediaTime>,
        cache_policy: KernelCachePolicy,
        resource_estimate: Option<KernelResourceEstimate>,
    }

    impl TestFactory {
        fn factory_for(
            definition: &NodeDefinition,
            request_kinds: BTreeSet<EvaluationRequestKind>,
            stateful: bool,
            fail_execution: bool,
            implementation_id: &str,
        ) -> Arc<dyn KernelFactory> {
            Self::factory_for_with_cursor(
                definition,
                request_kinds,
                stateful,
                fail_execution,
                implementation_id,
                None,
            )
        }

        fn factory_for_with_cursor(
            definition: &NodeDefinition,
            request_kinds: BTreeSet<EvaluationRequestKind>,
            stateful: bool,
            fail_execution: bool,
            implementation_id: &str,
            next_stream_cursor: Option<crate::MediaTime>,
        ) -> Arc<dyn KernelFactory> {
            Self::factory_for_with_policy(
                definition,
                request_kinds,
                stateful,
                fail_execution,
                implementation_id,
                next_stream_cursor,
                KernelCachePolicy::Never,
            )
        }

        fn factory_for_with_policy(
            definition: &NodeDefinition,
            request_kinds: BTreeSet<EvaluationRequestKind>,
            stateful: bool,
            fail_execution: bool,
            implementation_id: &str,
            next_stream_cursor: Option<crate::MediaTime>,
            cache_policy: KernelCachePolicy,
        ) -> Arc<dyn KernelFactory> {
            Arc::new(Self {
                descriptor: KernelDescriptor {
                    key: KernelKey {
                        node_kind: definition.kind.clone(),
                        node_definition_version: definition.version,
                    },
                    implementation_id: implementation_id.to_owned(),
                    implementation_version: 1,
                    backend_id: "cpu.reference".to_owned(),
                    capabilities: Vec::new(),
                    request_kinds,
                    determinism: KernelDeterminism::Deterministic,
                },
                stateful,
                fail_execution,
                next_stream_cursor,
                cache_policy,
                resource_estimate: None,
            })
        }
    }

    impl KernelFactory for TestFactory {
        fn descriptor(&self) -> &KernelDescriptor {
            &self.descriptor
        }

        fn cache_policy(&self) -> KernelCachePolicy {
            self.cache_policy
        }

        fn resource_estimation_policy(&self) -> KernelResourceEstimationPolicy {
            if self.resource_estimate.is_some() {
                KernelResourceEstimationPolicy::RequestSpecific
            } else {
                KernelResourceEstimationPolicy::StaticOnly
            }
        }

        fn create_instance(
            &self,
            _node_id: &str,
            _parameters: Arc<Map<String, Value>>,
        ) -> Result<Box<dyn KernelInstance>, KernelError> {
            Ok(Box::new(TestInstance {
                stateful: self.stateful,
                fail_execution: self.fail_execution,
                next_stream_cursor: self.next_stream_cursor.clone(),
                resource_estimate: self.resource_estimate.clone(),
            }))
        }
    }

    struct TestInstance {
        stateful: bool,
        fail_execution: bool,
        next_stream_cursor: Option<crate::MediaTime>,
        resource_estimate: Option<KernelResourceEstimate>,
    }

    impl KernelInstance for TestInstance {
        fn estimate_resources(
            &self,
            _request: &EvaluationRequest,
            _inputs: &KernelInputView<'_>,
        ) -> KernelResourceEstimate {
            self.resource_estimate
                .clone()
                .unwrap_or_else(|| KernelResourceEstimate::Unknown {
                    code: "kernel_resource_estimate_unavailable",
                    message: "No request-specific estimate was configured in this test.".to_owned(),
                })
        }

        fn create_state(&self) -> Result<Option<Box<dyn KernelState>>, KernelError> {
            if self.stateful {
                Ok(Some(Box::new(CounterState { value: 0 })))
            } else {
                Ok(None)
            }
        }

        fn execute<'a>(
            &'a self,
            _context: KernelContext,
            inputs: KernelInputs,
            state: Option<&'a Mutex<Box<dyn KernelState>>>,
        ) -> KernelFuture<'a> {
            let stateful = self.stateful;
            let fail_execution = self.fail_execution;
            Box::pin(async move {
                if fail_execution {
                    return Err(KernelError::new(
                        "test_kernel_failure",
                        "The test kernel was instructed to fail.",
                    ));
                }

                if stateful {
                    let state = state.ok_or_else(|| {
                        KernelError::new(
                            "test_kernel_state_missing",
                            "The stateful test kernel did not receive state.",
                        )
                    })?;
                    let mut state = state.lock().map_err(|_| {
                        KernelError::new(
                            "test_state_lock_poisoned",
                            "Test state lock was poisoned.",
                        )
                    })?;
                    let counter = state
                        .as_any_mut()
                        .downcast_mut::<CounterState>()
                        .ok_or_else(|| {
                            KernelError::new(
                                "test_kernel_state_type_mismatch",
                                "The stateful test kernel received an unexpected state type.",
                            )
                        })?;
                    counter.value += 1;
                }

                Ok(BTreeMap::from([(
                    "text".to_owned(),
                    inputs.get("text").cloned().unwrap_or_default(),
                )]))
            })
        }

        fn execute_with_progress<'a>(
            &'a self,
            context: KernelContext,
            inputs: KernelInputs,
            state: Option<&'a Mutex<Box<dyn KernelState>>>,
        ) -> KernelExecutionFuture<'a> {
            let next_stream_cursor = self.next_stream_cursor.clone();
            let future = self.execute(context, inputs, state);
            Box::pin(async move {
                future.await.map(|outputs| KernelExecutionResult {
                    outputs,
                    next_stream_cursor,
                })
            })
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

    fn factory_with_resource_estimate(
        definition: &NodeDefinition,
        estimate: KernelResourceEstimate,
    ) -> Arc<dyn KernelFactory> {
        Arc::new(TestFactory {
            descriptor: KernelDescriptor {
                key: KernelKey {
                    node_kind: definition.kind.clone(),
                    node_definition_version: definition.version,
                },
                implementation_id: "aevum.test.resource_estimator".to_owned(),
                implementation_version: 1,
                backend_id: "cpu.reference".to_owned(),
                capabilities: Vec::new(),
                request_kinds: BTreeSet::from([EvaluationRequestKind::At]),
                determinism: KernelDeterminism::Deterministic,
            },
            stateful: false,
            fail_execution: false,
            next_stream_cursor: None,
            cache_policy: KernelCachePolicy::Never,
            resource_estimate: Some(estimate),
        })
    }

    struct InputAwareResourceFactory {
        descriptor: KernelDescriptor,
    }

    impl KernelFactory for InputAwareResourceFactory {
        fn descriptor(&self) -> &KernelDescriptor {
            &self.descriptor
        }

        fn resource_estimation_policy(&self) -> KernelResourceEstimationPolicy {
            KernelResourceEstimationPolicy::RequestSpecific
        }

        fn create_instance(
            &self,
            _node_id: &str,
            parameters: Arc<Map<String, Value>>,
        ) -> Result<Box<dyn KernelInstance>, KernelError> {
            let overhead = parameters
                .get("overhead")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    KernelError::new(
                        "test_resource_estimator_parameter_missing",
                        "The estimator test requires an unsigned overhead parameter.",
                    )
                })?;
            Ok(Box::new(InputAwareResourceInstance { overhead }))
        }
    }

    struct InputAwareResourceInstance {
        overhead: u64,
    }

    impl KernelInstance for InputAwareResourceInstance {
        fn estimate_resources(
            &self,
            request: &EvaluationRequest,
            inputs: &KernelInputView<'_>,
        ) -> KernelResourceEstimate {
            let Some([value]) = inputs.get("text").map(std::vec::Vec::as_slice) else {
                return KernelResourceEstimate::Unknown {
                    code: "test_resource_estimator_input_invalid",
                    message: "The estimator expected exactly one text input.".to_owned(),
                };
            };
            let MediaValue::Text(text) = *value else {
                return KernelResourceEstimate::Unknown {
                    code: "test_resource_estimator_input_invalid",
                    message: "The estimator expected a text value.".to_owned(),
                };
            };
            let request_overhead = match request {
                EvaluationRequest::At { .. } => 10,
                EvaluationRequest::Frame { .. } => 20,
                _ => {
                    return KernelResourceEstimate::Unknown {
                        code: "test_resource_estimator_request_unsupported",
                        message: "The estimator received an unsupported request kind.".to_owned(),
                    };
                }
            };
            let Some(memory_bytes) = u64::try_from(text.len())
                .ok()
                .and_then(|bytes| bytes.checked_add(self.overhead))
                .and_then(|bytes| bytes.checked_add(request_overhead))
            else {
                return KernelResourceEstimate::Unknown {
                    code: "test_resource_estimator_size_overflow",
                    message: "The estimated text working-set size overflowed.".to_owned(),
                };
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

        fn execute<'a>(
            &'a self,
            _context: KernelContext,
            inputs: KernelInputs,
            _state: Option<&'a Mutex<Box<dyn KernelState>>>,
        ) -> KernelFuture<'a> {
            Box::pin(async move { Ok(inputs) })
        }
    }

    fn test_definition() -> Arc<NodeDefinition> {
        Arc::new(NodeDefinition {
            kind: "test.executor".to_owned(),
            version: 1,
            inputs: vec![InputPort {
                id: "text".to_owned(),
                data_type: PortType::Text,
                cardinality: PortCardinality::One,
            }],
            outputs: vec![OutputPort {
                id: "text".to_owned(),
                data_type: PortType::Text,
            }],
            parameters_schema: serde_json::json!({"type": "object"}),
            metadata: NodeMetadata {
                metadata_version: 1,
                summary: "Test text passthrough.".to_owned(),
                description: "Passes one text value through unchanged in executor tests."
                    .to_owned(),
                domain: "test.utility".to_owned(),
                tags: vec!["test".to_owned()],
                parameters: BTreeMap::new(),
                inputs: BTreeMap::from([(
                    "text".to_owned(),
                    PortMetadata {
                        description: "Text value to pass through.".to_owned(),
                        semantic: "Unmodified text input.".to_owned(),
                        unit: None,
                    },
                )]),
                outputs: BTreeMap::from([(
                    "text".to_owned(),
                    PortMetadata {
                        description: "Passed-through text value.".to_owned(),
                        semantic: "Same text as the input.".to_owned(),
                        unit: None,
                    },
                )]),
                examples: vec![NodeExample {
                    id: "basic".to_owned(),
                    title: "Pass text".to_owned(),
                    description: "Pass a text payload through the node.".to_owned(),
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
        })
    }

    fn input_view(inputs: &KernelInputs) -> KernelInputView<'_> {
        inputs
            .iter()
            .map(|(port_id, values)| (port_id.clone(), values.iter().collect()))
            .collect()
    }

    fn inputs() -> KernelInputs {
        BTreeMap::from([(
            "text".to_owned(),
            vec![crate::MediaValue::Text("payload".to_owned())],
        )])
    }

    fn assert_text_output(outputs: &BTreeMap<String, Vec<crate::MediaValue>>, expected: &str) {
        assert!(matches!(
            outputs.get("text").map(Vec::as_slice),
            Some([crate::MediaValue::Text(value)]) if value.as_str() == expected
        ));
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

    fn frame_request() -> EvaluationRequest {
        EvaluationRequest::Frame {
            timestamp: crate::MediaTime {
                ticks: 0,
                timebase: aevum_core::Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
            duration: crate::MediaTime {
                ticks: 1,
                timebase: aevum_core::Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        }
    }

    #[derive(Debug)]
    struct TestBackendResource {
        ready: std::sync::atomic::AtomicBool,
    }

    impl crate::BackendResource for TestBackendResource {
        fn backend_id(&self) -> &str {
            "cpu.reference"
        }

        fn byte_len(&self) -> u64 {
            1
        }

        fn is_ready(&self) -> bool {
            self.ready.load(std::sync::atomic::Ordering::Acquire)
        }

        fn wait_ready<'a>(
            &'a self,
            cancellation: CancellationToken,
        ) -> crate::BackendResourceFuture<'a> {
            Box::pin(async move {
                if cancellation.is_cancelled() {
                    return Err(crate::BufferError {
                        code: "backend_resource_wait_cancelled",
                        message: "The test resource wait was cancelled.".to_owned(),
                    });
                }
                self.ready.store(true, std::sync::atomic::Ordering::Release);
                Ok(())
            })
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn stream_request() -> EvaluationRequest {
        let time = |ticks| crate::MediaTime {
            ticks,
            timebase: aevum_core::Rational {
                numerator: 30,
                denominator: 1,
            },
        };
        EvaluationRequest::Stream {
            start: Some(time(0)),
            end: Some(time(30)),
            max_items: std::num::NonZeroUsize::new(1).unwrap(),
        }
    }

    #[test]
    fn executes_with_an_owned_state_lease() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerNode,
        };
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.owned_state",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let scope_key = KernelStateScopeKey::Node;
        let state = executor
            .create_state(Some(scope_key.clone()))
            .unwrap()
            .unwrap();

        let result = block_on(executor.execute_with_owned_state(
            at_request(),
            inputs(),
            state,
            scope_key,
            CancellationToken::new(),
        ))
        .unwrap();

        assert_text_output(&result.outputs, "payload");
        assert!(result.next_stream_cursor.is_none());
    }

    #[test]
    fn returns_explicit_next_cursor_from_stream_kernel_execution() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerStream,
        };
        let definition = Arc::new(definition);
        let next_cursor = crate::MediaTime {
            ticks: 15,
            timebase: aevum_core::Rational {
                numerator: 30,
                denominator: 1,
            },
        };
        let factory = TestFactory::factory_for_with_cursor(
            &definition,
            BTreeSet::from([EvaluationRequestKind::Stream]),
            true,
            false,
            "aevum.test.stream_progress",
            Some(next_cursor.clone()),
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let scope_key = KernelStateScopeKey::Stream("stream-a".to_owned());
        let mut state = executor
            .create_state(Some(scope_key.clone()))
            .unwrap()
            .unwrap();

        let result = block_on(executor.execute_with_progress(
            stream_request(),
            inputs(),
            Some(&mut state),
            Some(&scope_key),
            CancellationToken::new(),
        ))
        .unwrap();

        assert_text_output(&result.outputs, "payload");
        assert_eq!(result.next_stream_cursor, Some(next_cursor));
    }

    #[test]
    fn waits_for_backend_resources_before_kernel_validation() {
        let resource = Arc::new(TestBackendResource {
            ready: std::sync::atomic::AtomicBool::new(false),
        });
        let view = crate::Buffer::from_backend(resource).view(0, 1).unwrap();
        let value = crate::MediaValue::Event(view.clone());

        assert!(!view.is_ready());
        block_on(wait_media_value_ready(
            &value,
            "event",
            &CancellationToken::new(),
        ))
        .unwrap();
        assert!(view.is_ready());
    }

    #[test]
    fn backend_resource_wait_observes_cancellation() {
        let resource = Arc::new(TestBackendResource {
            ready: std::sync::atomic::AtomicBool::new(false),
        });
        let view = crate::Buffer::from_backend(resource).view(0, 1).unwrap();
        let value = crate::MediaValue::Event(view);
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        let error = block_on(wait_media_value_ready(&value, "event", &cancellation)).unwrap_err();
        assert_eq!(error.code, "backend_resource_wait_cancelled");
        assert_eq!(error.port.as_deref(), Some("event"));
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut context = Context::from_waker(Waker::noop());
        let mut future = std::pin::pin!(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(value) => return value,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    #[test]
    fn static_only_executor_returns_the_node_definition_reservation() {
        let mut definition = (*test_definition()).clone();
        definition.resources.memory_bytes = 128;
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            false,
            false,
            "aevum.test.static_resources",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();

        let input_values = inputs();
        let input_view = input_view(&input_values);
        assert_eq!(
            executor
                .estimate_resources(&at_request(), &input_view)
                .unwrap(),
            KernelResourceEstimate::Static {
                requirements: definition.resources.clone()
            }
        );
    }

    #[test]
    fn request_specific_executor_returns_its_complete_bounded_reservation() {
        let definition = test_definition();
        let estimate = ResourceRequirements {
            cpu_threads: 2,
            memory_bytes: 4_096,
            gpu_memory_bytes: 512,
            gpu_required: true,
        };
        let factory = factory_with_resource_estimate(
            &definition,
            KernelResourceEstimate::Bounded {
                requirements: estimate.clone(),
            },
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();

        let input_values = inputs();
        let input_view = input_view(&input_values);
        assert_eq!(
            executor
                .estimate_resources(&at_request(), &input_view)
                .unwrap(),
            KernelResourceEstimate::Bounded {
                requirements: estimate
            }
        );
    }

    #[test]
    fn request_specific_executor_preserves_unknown_instead_of_zero_reservation() {
        let definition = test_definition();
        let factory = factory_with_resource_estimate(
            &definition,
            KernelResourceEstimate::Unknown {
                code: "test_resource_estimate_unknown",
                message: "The test estimator cannot establish a finite bound.".to_owned(),
            },
        );
        let executor =
            KernelExecutor::new(factory, definition, "node-1", Arc::new(Map::new())).unwrap();

        let input_values = inputs();
        let input_view = input_view(&input_values);
        assert_eq!(
            executor
                .estimate_resources(&at_request(), &input_view)
                .unwrap(),
            KernelResourceEstimate::Unknown {
                code: "test_resource_estimate_unknown",
                message: "The test estimator cannot establish a finite bound.".to_owned(),
            }
        );
    }

    #[test]
    fn request_specific_estimator_receives_exact_request_inputs_and_bound_parameters() {
        let definition = test_definition();
        let factory = Arc::new(InputAwareResourceFactory {
            descriptor: KernelDescriptor {
                key: KernelKey {
                    node_kind: definition.kind.clone(),
                    node_definition_version: definition.version,
                },
                implementation_id: "aevum.test.input_aware_estimator".to_owned(),
                implementation_version: 1,
                backend_id: "cpu.reference".to_owned(),
                capabilities: Vec::new(),
                request_kinds: BTreeSet::from([
                    EvaluationRequestKind::At,
                    EvaluationRequestKind::Frame,
                ]),
                determinism: KernelDeterminism::Deterministic,
            },
        });
        let parameters = Arc::new(Map::from_iter([(
            "overhead".to_owned(),
            serde_json::json!(5),
        )]));
        let executor = KernelExecutor::new(factory, definition, "node-1", parameters).unwrap();

        let input_values = inputs();
        let input_view = input_view(&input_values);
        let estimate = executor
            .estimate_resources(&frame_request(), &input_view)
            .unwrap();

        assert_eq!(
            estimate,
            KernelResourceEstimate::Bounded {
                requirements: ResourceRequirements {
                    cpu_threads: 1,
                    memory_bytes: 32,
                    gpu_memory_bytes: 0,
                    gpu_required: false,
                }
            }
        );
    }

    #[test]
    fn resource_estimation_rejects_unsupported_request_kinds() {
        let definition = test_definition();
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            false,
            false,
            "aevum.test.static_resources",
        );
        let executor =
            KernelExecutor::new(factory, definition, "node-1", Arc::new(Map::new())).unwrap();

        let input_values = inputs();
        let input_view = input_view(&input_values);
        assert_eq!(
            executor
                .estimate_resources(&frame_request(), &input_view)
                .unwrap_err()
                .code,
            "unsupported_evaluation_request"
        );
    }

    #[test]
    fn binds_node_definition_and_executes_a_stateless_kernel() {
        let definition = test_definition();
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            false,
            false,
            "aevum.test.echo",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();

        assert!(executor.create_state(None).unwrap().is_none());
        let output = block_on(executor.execute(
            at_request(),
            inputs(),
            None,
            None,
            CancellationToken::new(),
        ))
        .unwrap();
        assert_text_output(&output, "payload");
    }

    #[test]
    fn validates_node_parameters_before_creating_the_kernel_instance() {
        let mut definition = (*test_definition()).clone();
        definition.parameters_schema = serde_json::json!({
            "type": "object",
            "required": ["gain"],
            "properties": {
                "gain": {"type": "number", "minimum": 0}
            },
            "additionalProperties": false
        });
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            false,
            false,
            "aevum.test.echo",
        );

        let error = KernelExecutor::new(
            Arc::clone(&factory),
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .err()
        .unwrap();
        assert_eq!(error.code, "invalid_node_parameters");
        assert!(error.message.contains("/parameters"));

        let mut parameter_values = Map::new();
        parameter_values.insert("gain".to_owned(), serde_json::json!(1.5));
        let parameters = Arc::new(parameter_values);
        assert!(KernelExecutor::new(factory, definition, "node-1", parameters).is_ok());
    }

    #[test]
    fn rejects_a_factory_for_a_different_node_definition_version() {
        let definition = test_definition();
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            false,
            false,
            "aevum.test.echo",
        );
        let mut incompatible = (*definition).clone();
        incompatible.version = 2;

        assert_eq!(
            KernelExecutor::new(
                factory,
                Arc::new(incompatible),
                "node-1",
                Arc::new(Map::new()),
            )
            .err()
            .unwrap()
            .code,
            "kernel_node_definition_mismatch"
        );
    }

    #[test]
    fn enforces_per_frame_state_scope_and_state_handle_identity() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerFrame,
        };
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At, EvaluationRequestKind::Frame]),
            true,
            false,
            "aevum.test.stateful",
        );
        let executor = KernelExecutor::new(
            Arc::clone(&factory),
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let scope_key = KernelStateScopeKey::Request("frame-0".to_owned());
        let mut state = executor
            .create_state(Some(scope_key.clone()))
            .unwrap()
            .unwrap();

        assert_eq!(
            block_on(executor.execute(
                at_request(),
                inputs(),
                Some(&mut state),
                Some(&scope_key),
                CancellationToken::new(),
            ))
            .unwrap_err()
            .code,
            "state_scope_request_mismatch"
        );

        let output = block_on(executor.execute(
            frame_request(),
            inputs(),
            Some(&mut state),
            Some(&scope_key),
            CancellationToken::new(),
        ))
        .unwrap();
        assert_text_output(&output, "payload");
    }

    #[test]
    fn rejects_state_handles_from_different_implementations() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerNode,
        };
        let definition = Arc::new(definition);
        let first_factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.stateful_first",
        );
        let second_factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.stateful_second",
        );
        let first = KernelExecutor::new(
            first_factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let second = KernelExecutor::new(
            second_factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let scope_key = KernelStateScopeKey::Node;
        let mut state = first
            .create_state(Some(scope_key.clone()))
            .unwrap()
            .unwrap();

        assert_eq!(
            block_on(second.execute(
                at_request(),
                inputs(),
                Some(&mut state),
                Some(&scope_key),
                CancellationToken::new(),
            ))
            .unwrap_err()
            .code,
            "kernel_state_identity_mismatch"
        );
    }

    #[test]
    fn rejects_state_handles_from_a_different_node_instance() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerNode,
        };
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.stateful",
        );
        let first = KernelExecutor::new(
            Arc::clone(&factory),
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let second = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-2",
            Arc::new(Map::new()),
        )
        .unwrap();
        let scope_key = KernelStateScopeKey::Node;
        let mut state = first
            .create_state(Some(scope_key.clone()))
            .unwrap()
            .unwrap();

        assert_eq!(
            block_on(second.execute(
                at_request(),
                inputs(),
                Some(&mut state),
                Some(&scope_key),
                CancellationToken::new(),
            ))
            .unwrap_err()
            .code,
            "kernel_state_identity_mismatch"
        );
    }

    #[test]
    fn executor_retains_immutable_parameters_and_factory_cache_policy() {
        let definition = test_definition();
        let parameters = Arc::new(Map::from_iter([(
            "gain".to_owned(),
            serde_json::json!(0.75),
        )]));
        let factory = TestFactory::factory_for_with_policy(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            false,
            false,
            "aevum.test.cacheable",
            None,
            KernelCachePolicy::Pure,
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::clone(&parameters),
        )
        .unwrap();

        assert_eq!(executor.parameters(), parameters.as_ref());
        assert_eq!(executor.cache_policy(), KernelCachePolicy::Pure);

        let default_factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            false,
            false,
            "aevum.test.default-cache-policy",
        );
        let default_executor =
            KernelExecutor::new(default_factory, definition, "node-2", Arc::new(Map::new()))
                .unwrap();
        assert_eq!(default_executor.cache_policy(), KernelCachePolicy::Never);
    }

    #[test]
    fn binds_per_stream_state_to_the_scheduler_stream_identity() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerStream,
        };
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.stream_state",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let first_stream = KernelStateScopeKey::Stream("stream-a".to_owned());
        let second_stream = KernelStateScopeKey::Stream("stream-b".to_owned());
        let mut state = executor
            .create_state(Some(first_stream.clone()))
            .unwrap()
            .unwrap();

        assert_eq!(
            block_on(executor.execute(
                at_request(),
                inputs(),
                Some(&mut state),
                Some(&second_stream),
                CancellationToken::new(),
            ))
            .unwrap_err()
            .code,
            "kernel_state_scope_identity_mismatch"
        );
    }

    #[test]
    fn rejects_scope_keys_that_do_not_match_the_declared_scope() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerStream,
        };
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.stream_state",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();

        assert_eq!(
            executor
                .create_state(Some(KernelStateScopeKey::Node))
                .err()
                .unwrap()
                .code,
            "kernel_state_scope_identity_mismatch"
        );
        assert_eq!(
            executor
                .create_state(Some(KernelStateScopeKey::Stream(String::new())))
                .err()
                .unwrap()
                .code,
            "invalid_kernel_state_scope_key"
        );
    }

    #[test]
    fn rejects_request_kinds_not_declared_by_the_kernel() {
        let definition = test_definition();
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            false,
            false,
            "aevum.test.echo",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();

        assert_eq!(
            block_on(executor.execute(
                frame_request(),
                inputs(),
                None,
                None,
                CancellationToken::new(),
            ))
            .unwrap_err()
            .code,
            "unsupported_evaluation_request"
        );
    }

    #[test]
    fn consumes_per_request_state_after_one_evaluation() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerRequest,
        };
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.request_state",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let scope_key = KernelStateScopeKey::Request("request-1".to_owned());
        let mut state = executor
            .create_state(Some(scope_key.clone()))
            .unwrap()
            .unwrap();

        block_on(executor.execute(
            at_request(),
            inputs(),
            Some(&mut state),
            Some(&scope_key),
            CancellationToken::new(),
        ))
        .unwrap();

        assert_eq!(
            block_on(executor.execute(
                at_request(),
                inputs(),
                Some(&mut state),
                Some(&scope_key),
                CancellationToken::new(),
            ))
            .unwrap_err()
            .code,
            "kernel_state_scope_exhausted"
        );
        assert_eq!(
            state.checkpoint().unwrap_err().code,
            "ephemeral_kernel_state_not_checkpointable"
        );
    }

    #[test]
    fn invalidates_state_after_failed_execution_until_reset() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerNode,
        };
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            true,
            "aevum.test.failing",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let scope_key = KernelStateScopeKey::Node;
        let mut state = executor
            .create_state(Some(scope_key.clone()))
            .unwrap()
            .unwrap();

        let error = block_on(executor.execute(
            at_request(),
            inputs(),
            Some(&mut state),
            Some(&scope_key),
            CancellationToken::new(),
        ))
        .unwrap_err();
        assert_eq!(error.code, "test_kernel_failure");
        assert_eq!(error.node_id.as_deref(), Some("node-1"));
        assert_eq!(error.request_kind, Some(EvaluationRequestKind::At));
        assert_eq!(
            state.checkpoint().unwrap_err().code,
            "kernel_state_invalidated"
        );

        state.reset().unwrap();
        assert!(state.checkpoint().unwrap().is_some());
    }

    #[test]
    fn rejects_pre_cancelled_requests_without_invalidating_state() {
        let mut definition = (*test_definition()).clone();
        definition.execution = ExecutionSemantics::Stateful {
            scope: StateScope::PerNode,
        };
        let definition = Arc::new(definition);
        let factory = TestFactory::factory_for(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.stateful",
        );
        let executor = KernelExecutor::new(
            factory,
            Arc::clone(&definition),
            "node-1",
            Arc::new(Map::new()),
        )
        .unwrap();
        let scope_key = KernelStateScopeKey::Node;
        let mut state = executor
            .create_state(Some(scope_key.clone()))
            .unwrap()
            .unwrap();
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        assert_eq!(
            block_on(executor.execute(
                at_request(),
                inputs(),
                Some(&mut state),
                Some(&scope_key),
                cancellation,
            ))
            .unwrap_err()
            .code,
            "kernel_cancelled"
        );
        assert!(state.checkpoint().unwrap().is_some());
    }
}
