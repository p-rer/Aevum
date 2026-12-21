use std::sync::{Arc, Mutex};

use aevum_core::{NodeDefinition, StateScope};
use serde_json::{Map, Value};

use crate::{
    CancellationToken, EvaluationRequest, EvaluationRequestKind, KernelContext, KernelDescriptor,
    KernelError, KernelFactory, KernelFuture, KernelInputs, KernelInstance, KernelKey, KernelState,
    KernelStateCheckpoint, validate_kernel_inputs, validate_kernel_outputs,
};

pub struct KernelStateHandle {
    node_id: String,
    kernel_key: KernelKey,
    implementation_id: String,
    implementation_version: u32,
    backend_id: String,
    scope: StateScope,
    state: Mutex<Box<dyn KernelState>>,
    usable: bool,
    single_use: bool,
    consumed: bool,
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

    pub fn reset(&mut self) -> Result<(), KernelError> {
        if self.single_use && self.consumed {
            return Err(KernelError::new(
                "kernel_state_scope_exhausted",
                "Ephemeral state cannot be reused after its evaluation request has started.",
            ));
        }
        let mut state = self.state.lock().map_err(|_| state_lock_error())?;
        state.reset()?;
        self.usable = true;
        Ok(())
    }

    pub fn checkpoint(&self) -> Result<Option<KernelStateCheckpoint>, KernelError> {
        if self.single_use {
            return Err(KernelError::new(
                "ephemeral_kernel_state_not_checkpointable",
                "Per-frame and per-request state cannot be checkpointed.",
            ));
        }
        if !self.usable {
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
        self.usable = true;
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

pub struct KernelExecutor {
    node_id: String,
    definition: Arc<NodeDefinition>,
    descriptor: KernelDescriptor,
    instance: Box<dyn KernelInstance>,
}

impl KernelExecutor {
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

        let instance = factory.create_instance(node_id, parameters)?;
        Ok(Self {
            node_id: node_id.to_owned(),
            definition,
            descriptor,
            instance,
        })
    }

    pub fn definition(&self) -> &NodeDefinition {
        &self.definition
    }

    pub fn descriptor(&self) -> &KernelDescriptor {
        &self.descriptor
    }

    /// Creates a state object whose scope is later managed by the scheduler.
    pub fn create_state(&self) -> Result<Option<KernelStateHandle>, KernelError> {
        let state = self.instance.create_state()?;
        match (self.definition.state_scope(), state) {
            (None, None) => Ok(None),
            (None, Some(_)) => Err(KernelError::new(
                "unexpected_kernel_state",
                "A stateless node implementation created mutable state.",
            )),
            (Some(_), None) => Err(KernelError::new(
                "kernel_state_required",
                "A stateful node implementation did not create its required state.",
            )),
            (Some(scope), Some(state)) => Ok(Some(KernelStateHandle {
                node_id: self.node_id.clone(),
                kernel_key: self.descriptor.key.clone(),
                implementation_id: self.descriptor.implementation_id.clone(),
                implementation_version: self.descriptor.implementation_version,
                backend_id: self.descriptor.backend_id.clone(),
                scope: scope.clone(),
                state: Mutex::new(state),
                usable: true,
                single_use: matches!(scope, StateScope::PerFrame | StateScope::PerRequest),
                consumed: false,
            })),
        }
    }

    /// Executes one validated request. Persistent state ownership remains with the scheduler.
    pub fn execute<'a>(
        &'a self,
        request: EvaluationRequest,
        inputs: KernelInputs,
        mut state: Option<&'a mut KernelStateHandle>,
        cancellation: CancellationToken,
    ) -> KernelFuture<'a> {
        Box::pin(async move {
            let context = KernelContext::new(request, cancellation.clone())?;
            let request_for_validation = context.request.clone();
            let request_kind = context.request_kind();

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

            match expected_scope {
                None if state.is_some() => {
                    return Err(KernelError::new(
                        "unexpected_kernel_state",
                        "A stateless node received a state object.",
                    ));
                }
                None => {}
                Some(scope) => {
                    let handle = state.as_deref_mut().ok_or_else(|| {
                        KernelError::new(
                            "kernel_state_required",
                            "A stateful node requires a scheduler-owned state handle.",
                        )
                    })?;
                    if &handle.scope != scope {
                        return Err(KernelError::new(
                            "kernel_state_scope_mismatch",
                            "The supplied state handle has a different scope from the node definition.",
                        ));
                    }
                    if !handle.matches_executor(&self.node_id, &self.descriptor) {
                        return Err(KernelError::new(
                            "kernel_state_identity_mismatch",
                            "The supplied state handle belongs to a different kernel implementation.",
                        ));
                    }
                    if handle.single_use && handle.consumed {
                        return Err(KernelError::new(
                            "kernel_state_scope_exhausted",
                            "Per-frame and per-request state handles can be used for only one evaluation request.",
                        ));
                    }
                    if !handle.usable {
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

            validate_kernel_inputs(&self.definition, &inputs, &self.descriptor.backend_id)?;

            let (state_cell, state_usable) = match state {
                Some(handle) => {
                    handle.usable = false;
                    if handle.single_use {
                        handle.consumed = true;
                    }
                    (Some(&handle.state), Some(&mut handle.usable))
                }
                None => (None, None),
            };
            let outputs = self.instance.execute(context, inputs, state_cell).await?;

            if cancellation.is_cancelled() {
                return Err(cancelled_error());
            }

            validate_kernel_outputs(
                &self.definition,
                &request_for_validation,
                &outputs,
                &self.descriptor.backend_id,
            )?;

            if let Some(usable) = state_usable {
                *usable = true;
            }

            Ok(outputs)
        })
    }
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
        task::{Context, Poll, Wake, Waker},
    };

    use aevum_core::{
        ExecutionSemantics, InputPort, OutputPort, PortCardinality, PortType, ResourceRequirements,
        TemporalWindow,
    };

    use crate::KernelDeterminism;

    struct TestFactory {
        descriptor: KernelDescriptor,
        stateful: bool,
        fail_execution: bool,
    }

    impl TestFactory {
        fn new(
            definition: &NodeDefinition,
            request_kinds: BTreeSet<EvaluationRequestKind>,
            stateful: bool,
            fail_execution: bool,
            implementation_id: &str,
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
            })
        }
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
            Ok(Box::new(TestInstance {
                stateful: self.stateful,
                fail_execution: self.fail_execution,
            }))
        }
    }

    struct TestInstance {
        stateful: bool,
        fail_execution: bool,
    }

    impl KernelInstance for TestInstance {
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

    struct NoopWake;

    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(NoopWake));
        let mut context = Context::from_waker(&waker);
        let mut future = Box::pin(future);
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(value) => return value,
                Poll::Pending => std::thread::yield_now(),
            }
        }
    }

    #[test]
    fn binds_node_definition_and_executes_a_stateless_kernel() {
        let definition = test_definition();
        let factory = TestFactory::new(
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

        assert!(executor.create_state().unwrap().is_none());
        let output =
            block_on(executor.execute(at_request(), inputs(), None, CancellationToken::new()))
                .unwrap();
        assert_text_output(&output, "payload");
    }

    #[test]
    fn rejects_a_factory_for_a_different_node_definition_version() {
        let definition = test_definition();
        let factory = TestFactory::new(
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
        let factory = TestFactory::new(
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
        let mut state = executor.create_state().unwrap().unwrap();

        assert_eq!(
            block_on(executor.execute(
                at_request(),
                inputs(),
                Some(&mut state),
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
        let first_factory = TestFactory::new(
            &definition,
            BTreeSet::from([EvaluationRequestKind::At]),
            true,
            false,
            "aevum.test.stateful_first",
        );
        let second_factory = TestFactory::new(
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
        let mut state = first.create_state().unwrap().unwrap();

        assert_eq!(
            block_on(second.execute(
                at_request(),
                inputs(),
                Some(&mut state),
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
        let factory = TestFactory::new(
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
        let mut state = first.create_state().unwrap().unwrap();

        assert_eq!(
            block_on(second.execute(
                at_request(),
                inputs(),
                Some(&mut state),
                CancellationToken::new(),
            ))
            .unwrap_err()
            .code,
            "kernel_state_identity_mismatch"
        );
    }

    #[test]
    fn rejects_request_kinds_not_declared_by_the_kernel() {
        let definition = test_definition();
        let factory = TestFactory::new(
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
            block_on(executor.execute(frame_request(), inputs(), None, CancellationToken::new(),))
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
        let factory = TestFactory::new(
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
        let mut state = executor.create_state().unwrap().unwrap();

        block_on(executor.execute(
            at_request(),
            inputs(),
            Some(&mut state),
            CancellationToken::new(),
        ))
        .unwrap();

        assert_eq!(
            block_on(executor.execute(
                at_request(),
                inputs(),
                Some(&mut state),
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
        let factory = TestFactory::new(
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
        let mut state = executor.create_state().unwrap().unwrap();

        assert_eq!(
            block_on(executor.execute(
                at_request(),
                inputs(),
                Some(&mut state),
                CancellationToken::new(),
            ))
            .unwrap_err()
            .code,
            "test_kernel_failure"
        );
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
        let factory = TestFactory::new(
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
        let mut state = executor.create_state().unwrap().unwrap();
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        assert_eq!(
            block_on(executor.execute(at_request(), inputs(), Some(&mut state), cancellation,))
                .unwrap_err()
                .code,
            "kernel_cancelled"
        );
        assert!(state.checkpoint().unwrap().is_some());
    }
}
