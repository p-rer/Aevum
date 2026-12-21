use std::collections::HashMap;

use aevum_core::StateScope;

use crate::{
    KernelError, KernelExecutor, KernelKey, KernelStateCheckpoint, KernelStateHandle,
    KernelStateScopeKey, MediaTime,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SessionStateKey {
    node_id: String,
    scope_key: KernelStateScopeKey,
}

/// Checkpoint tagged with the node, kernel implementation, backend, and state-scope identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerStateCheckpoint {
    node_id: String,
    kernel_key: KernelKey,
    implementation_id: String,
    implementation_version: u32,
    backend_id: String,
    scope: StateScope,
    scope_key: KernelStateScopeKey,
    checkpoint: KernelStateCheckpoint,
}

impl SchedulerStateCheckpoint {
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn scope_key(&self) -> &KernelStateScopeKey {
        &self.scope_key
    }

    pub fn format_version(&self) -> u32 {
        self.checkpoint.format_version()
    }

    pub fn payload(&self) -> &[u8] {
        self.checkpoint.payload()
    }
}

/// Owns persistent kernel state and stream cursors for one independent evaluation session.
///
/// A session is the isolation boundary: state and cursors in separate instances are never shared.
/// Per-frame and per-request state is intentionally excluded because its lifetime is one request;
/// callers create those handles directly through the corresponding executor.
#[derive(Default)]
pub struct SchedulerSession {
    states: HashMap<SessionStateKey, KernelStateHandle>,
    stream_cursors: HashMap<(String, String), MediaTime>,
}

impl SchedulerSession {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the persistent state handle for a node or logical stream, creating it on demand.
    pub fn state_handle(
        &mut self,
        executor: &KernelExecutor,
        scope_key: KernelStateScopeKey,
    ) -> Result<&mut KernelStateHandle, KernelError> {
        validate_persistent_scope(executor, &scope_key)?;

        let key = SessionStateKey {
            node_id: executor.node_id().to_owned(),
            scope_key: scope_key.clone(),
        };
        let replace_existing = self
            .states
            .get(&key)
            .is_some_and(|handle| !handle_matches_executor(handle, executor, &scope_key));
        if replace_existing {
            let _ = self.states.remove(&key);
        }

        match self.states.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let handle = executor
                    .create_state(Some(scope_key))?
                    .ok_or_else(|| {
                        KernelError::new(
                            "scheduler_state_creation_failed",
                            "A stateful executor did not create its required state handle.",
                        )
                    })?;
                Ok(entry.insert(handle))
            }
        }
    }

    pub fn reset_node_state(&mut self, node_id: &str) -> Result<(), KernelError> {
        let key = SessionStateKey {
            node_id: node_id.to_owned(),
            scope_key: KernelStateScopeKey::Node,
        };
        let handle = self.states.get_mut(&key).ok_or_else(|| {
            KernelError::new(
                "scheduler_state_not_found",
                format!("No per-node state exists for node '{node_id}'."),
            )
        })?;
        handle.reset()
    }

    /// Resets one node's state for a stream and clears that stream's committed cursor.
    pub fn reset_stream(&mut self, node_id: &str, stream_id: &str) -> Result<(), KernelError> {
        validate_stream_identity(node_id, stream_id)?;
        let key = SessionStateKey {
            node_id: node_id.to_owned(),
            scope_key: KernelStateScopeKey::Stream(stream_id.to_owned()),
        };
        if let Some(handle) = self.states.get_mut(&key) {
            handle.reset()?;
        }
        let _ = self
            .stream_cursors
            .remove(&(node_id.to_owned(), stream_id.to_owned()));
        Ok(())
    }

    pub fn checkpoint_state(
        &self,
        executor: &KernelExecutor,
        scope_key: &KernelStateScopeKey,
    ) -> Result<Option<SchedulerStateCheckpoint>, KernelError> {
        validate_persistent_scope(executor, scope_key)?;
        let key = SessionStateKey {
            node_id: executor.node_id().to_owned(),
            scope_key: scope_key.clone(),
        };
        let handle = self.states.get(&key).ok_or_else(|| {
            KernelError::new(
                "scheduler_state_not_found",
                "No persistent state exists for the requested node and scope identity.",
            )
        })?;
        if !handle_matches_executor(handle, executor, scope_key) {
            return Err(KernelError::new(
                "kernel_state_identity_mismatch",
                "The stored state belongs to a different node or kernel implementation.",
            ));
        }
        let Some(checkpoint) = handle.checkpoint()? else {
            return Ok(None);
        };
        Ok(Some(SchedulerStateCheckpoint {
            node_id: executor.node_id().to_owned(),
            kernel_key: executor.descriptor().key.clone(),
            implementation_id: executor.descriptor().implementation_id.clone(),
            implementation_version: executor.descriptor().implementation_version,
            backend_id: executor.descriptor().backend_id.clone(),
            scope: handle.scope().clone(),
            scope_key: scope_key.clone(),
            checkpoint,
        }))
    }

    pub fn restore_state(
        &mut self,
        executor: &KernelExecutor,
        scope_key: KernelStateScopeKey,
        checkpoint: &SchedulerStateCheckpoint,
    ) -> Result<(), KernelError> {
        validate_persistent_scope(executor, &scope_key)?;
        if checkpoint.node_id != executor.node_id()
            || checkpoint.kernel_key != executor.descriptor().key
            || checkpoint.implementation_id != executor.descriptor().implementation_id
            || checkpoint.implementation_version != executor.descriptor().implementation_version
            || checkpoint.backend_id != executor.descriptor().backend_id
            || executor.definition().state_scope() != Some(&checkpoint.scope)
            || checkpoint.scope_key != scope_key
        {
            return Err(KernelError::new(
                "scheduler_checkpoint_identity_mismatch",
                "The checkpoint belongs to a different node, kernel implementation, backend, or state scope.",
            ));
        }

        let key = SessionStateKey {
            node_id: executor.node_id().to_owned(),
            scope_key: scope_key.clone(),
        };
        let replace_existing = self
            .states
            .get(&key)
            .is_some_and(|handle| !handle_matches_executor(handle, executor, &scope_key));
        if replace_existing {
            self.states.remove(&key);
        }
        let handle = match self.states.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let handle = executor
                    .create_state(Some(scope_key.clone()))?
                    .ok_or_else(|| {
                        KernelError::new(
                            "scheduler_state_creation_failed",
                            "A stateful executor did not create its required state handle.",
                        )
                    })?;
                entry.insert(handle)
            }
        };
        handle.restore(&checkpoint.checkpoint)
    }

    pub fn stream_cursor(&self, node_id: &str, stream_id: &str) -> Option<&MediaTime> {
        self.stream_cursors
            .get(&(node_id.to_owned(), stream_id.to_owned()))
    }

    /// Commits a stream cursor after a successful pull; cursors must advance strictly.
    pub fn advance_stream_cursor(
        &mut self,
        node_id: &str,
        stream_id: &str,
        next: MediaTime,
    ) -> Result<(), KernelError> {
        validate_stream_identity(node_id, stream_id)?;
        if !next.is_valid() {
            return Err(KernelError::new(
                "invalid_stream_cursor",
                "A stream cursor must contain a valid rational timestamp.",
            ));
        }

        let key = (node_id.to_owned(), stream_id.to_owned());
        if let Some(current) = self.stream_cursors.get(&key) {
            match next.cmp_exact(current).map_err(|error| {
                KernelError::new("invalid_stream_cursor", error.message)
            })? {
                std::cmp::Ordering::Greater => {}
                std::cmp::Ordering::Equal => {
                    return Err(KernelError::new(
                        "stream_cursor_not_advanced",
                        "A committed stream cursor must be strictly later than its current value.",
                    ));
                }
                std::cmp::Ordering::Less => {
                    return Err(KernelError::new(
                        "stream_cursor_regression",
                        "A stream cursor cannot move backwards without an explicit stream reset.",
                    ));
                }
            }
        }

        let _ = self.stream_cursors.insert(key, next);
        Ok(())
    }

    /// Drops every state handle and cursor owned by this session.
    pub fn clear(&mut self) {
        self.states.clear();
        self.stream_cursors.clear();
    }
}

fn validate_persistent_scope(
    executor: &KernelExecutor,
    scope_key: &KernelStateScopeKey,
) -> Result<(), KernelError> {
    let scope = executor.definition().state_scope().ok_or_else(|| {
        KernelError::new(
            "scheduler_state_for_stateless_node",
            "A stateless node cannot be assigned scheduler-owned state.",
        )
    })?;
    scope_key.validate_for_scope(scope)?;
    if matches!(scope, StateScope::PerFrame | StateScope::PerRequest) {
        return Err(KernelError::new(
            "scheduler_ephemeral_state_not_persistent",
            "Per-frame and per-request state must remain local to one evaluation request.",
        ));
    }
    Ok(())
}

fn handle_matches_executor(
    handle: &KernelStateHandle,
    executor: &KernelExecutor,
    scope_key: &KernelStateScopeKey,
) -> bool {
    handle.node_id() == executor.node_id()
        && handle.kernel_key() == &executor.descriptor().key
        && handle.implementation_id() == executor.descriptor().implementation_id.as_str()
        && handle.implementation_version() == executor.descriptor().implementation_version
        && handle.backend_id() == executor.descriptor().backend_id.as_str()
        && handle.scope_key() == scope_key
        && executor
            .definition()
            .state_scope()
            .is_some_and(|scope| handle.scope() == scope)
}

fn validate_stream_identity(node_id: &str, stream_id: &str) -> Result<(), KernelError> {
    if node_id.trim().is_empty() || stream_id.trim().is_empty() {
        return Err(KernelError::new(
            "invalid_stream_identity",
            "Node and stream identifiers must not be empty.",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::{collections::BTreeSet, sync::Arc};

    use aevum_core::{ExecutionSemantics, NodeDefinition, ResourceRequirements, TemporalWindow};
    use serde_json::Map;

    use crate::{
        EvaluationRequestKind, KernelContext, KernelDescriptor, KernelDeterminism, KernelFactory,
        KernelFuture, KernelInputs, KernelInstance, KernelKey, KernelOutputs, KernelState,
    };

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
            _parameters: Arc<Map<String, serde_json::Value>>,
        ) -> Result<Box<dyn KernelInstance>, KernelError> {
            Ok(Box::new(TestInstance))
        }
    }

    struct TestInstance;

    impl KernelInstance for TestInstance {
        fn create_state(&self) -> Result<Option<Box<dyn KernelState>>, KernelError> {
            Ok(Some(Box::new(TestState { value: 7 })))
        }

        fn execute<'a>(
            &'a self,
            _context: KernelContext,
            _inputs: KernelInputs,
            _state: Option<&'a std::sync::Mutex<Box<dyn KernelState>>>,
        ) -> KernelFuture<'a> {
            Box::pin(async { Ok(KernelOutputs::new()) })
        }
    }

    struct TestState {
        value: u64,
    }

    impl KernelState for TestState {
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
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
                    "invalid_test_checkpoint",
                    "Test checkpoints must use version 1 and contain 8 bytes.",
                ));
            }
            self.value = u64::from_le_bytes(
                checkpoint
                    .payload()
                    .try_into()
                    .expect("length was validated"),
            );
            Ok(())
        }
    }

    fn executor(node_id: &str, scope: StateScope, implementation_id: &str) -> KernelExecutor {
        let definition = Arc::new(NodeDefinition {
            kind: "test.stateful".to_owned(),
            version: 1,
            inputs: Vec::new(),
            outputs: Vec::new(),
            parameters_schema: serde_json::json!({"type": "object"}),
            execution: ExecutionSemantics::Stateful { scope },
            temporal_window: TemporalWindow::default(),
            capabilities: Vec::new(),
            resources: ResourceRequirements {
                cpu_threads: 0,
                memory_bytes: 0,
                gpu_memory_bytes: 0,
                gpu_required: false,
            },
        });
        let descriptor = KernelDescriptor {
            key: KernelKey {
                node_kind: definition.kind.clone(),
                node_definition_version: definition.version,
            },
            implementation_id: implementation_id.to_owned(),
            implementation_version: 1,
            backend_id: "cpu.reference".to_owned(),
            capabilities: Vec::new(),
            request_kinds: BTreeSet::from([EvaluationRequestKind::Frame]),
            determinism: KernelDeterminism::Deterministic,
        };
        let factory: Arc<dyn KernelFactory> = Arc::new(TestFactory { descriptor });
        KernelExecutor::new(factory, definition, node_id, Arc::new(Map::new())).unwrap()
    }

    fn time(ticks: i64, numerator: u64, denominator: u64) -> MediaTime {
        MediaTime {
            ticks,
            timebase: aevum_core::Rational {
                numerator,
                denominator,
            },
        }
    }

    #[test]
    fn persistent_state_is_scoped_by_node_and_stream_and_isolated_by_session() {
        let node_executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let key = KernelStateScopeKey::Stream("stream-a".to_owned());
        let mut first_session = SchedulerSession::new();
        let mut second_session = SchedulerSession::new();

        let first = first_session
            .state_handle(&node_executor, key.clone())
            .unwrap() as *mut _;
        let reused = first_session
            .state_handle(&node_executor, key.clone())
            .unwrap() as *mut _;
        assert!(std::ptr::eq(first, reused));

        first_session
            .state_handle(
                &node_executor,
                KernelStateScopeKey::Stream("stream-b".to_owned()),
            )
            .unwrap();
        let other_node_executor = executor("node-b", StateScope::PerStream, "test.kernel");
        first_session
            .state_handle(&other_node_executor, key.clone())
            .unwrap();

        let first_after_insert = first_session
            .state_handle(&node_executor, key.clone())
            .unwrap() as *mut _;
        let other_stream = first_session
            .state_handle(
                &node_executor,
                KernelStateScopeKey::Stream("stream-b".to_owned()),
            )
            .unwrap() as *mut _;
        let other_node = first_session
            .state_handle(&other_node_executor, key.clone())
            .unwrap() as *mut _;
        let other_session = second_session.state_handle(&node_executor, key).unwrap() as *mut _;

        assert!(!std::ptr::eq(first_after_insert, other_stream));
        assert!(!std::ptr::eq(first_after_insert, other_node));
        assert!(!std::ptr::eq(first_after_insert, other_session));
    }

    #[test]
    fn state_is_not_reused_across_kernel_implementation_changes() {
        let first_executor = executor("node-a", StateScope::PerNode, "test.kernel.v1");
        let replacement_executor = executor("node-a", StateScope::PerNode, "test.kernel.v2");
        let mut session = SchedulerSession::new();

        session
            .state_handle(&first_executor, KernelStateScopeKey::Node)
            .unwrap();
        let replacement = session
            .state_handle(&replacement_executor, KernelStateScopeKey::Node)
            .unwrap();

        assert_eq!(replacement.implementation_id(), "test.kernel.v2");
    }

    #[test]
    fn rejects_persistent_storage_for_ephemeral_state_scopes() {
        let executor = executor("node-a", StateScope::PerRequest, "test.kernel");
        let error = SchedulerSession::new()
            .state_handle(
                &executor,
                KernelStateScopeKey::Request("request-a".to_owned()),
            )
            .err()
            .unwrap();
        assert_eq!(error.code, "scheduler_ephemeral_state_not_persistent");
    }

    #[test]
    fn stream_cursors_are_exact_monotonic_and_session_local() {
        let mut first_session = SchedulerSession::new();
        let second_session = SchedulerSession::new();

        first_session
            .advance_stream_cursor("node-a", "stream-a", time(10, 30, 1))
            .unwrap();
        first_session
            .advance_stream_cursor("node-a", "stream-a", time(22, 60, 1))
            .unwrap();
        assert_eq!(
            first_session
                .stream_cursor("node-a", "stream-a")
                .unwrap()
                .cmp_exact(&time(11, 30, 1))
                .unwrap(),
            std::cmp::Ordering::Equal
        );
        assert_eq!(
            first_session
                .advance_stream_cursor("node-a", "stream-a", time(11, 30, 1))
                .unwrap_err()
                .code,
            "stream_cursor_not_advanced"
        );
        assert_eq!(
            first_session
                .advance_stream_cursor("node-a", "stream-a", time(9, 30, 1))
                .unwrap_err()
                .code,
            "stream_cursor_regression"
        );
        assert!(second_session.stream_cursor("node-a", "stream-a").is_none());
    }

    #[test]
    fn resetting_a_stream_resets_its_state_and_cursor_together() {
        let executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let key = KernelStateScopeKey::Stream("stream-a".to_owned());
        let mut session = SchedulerSession::new();
        session.state_handle(&executor, key).unwrap();
        session
            .advance_stream_cursor("node-a", "stream-a", time(10, 30, 1))
            .unwrap();
        let before_reset = session
            .checkpoint_state(
                &executor,
                &KernelStateScopeKey::Stream("stream-a".to_owned()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            u64::from_le_bytes(before_reset.payload().try_into().unwrap()),
            7
        );

        session.reset_stream("node-a", "stream-a").unwrap();

        assert!(session.stream_cursor("node-a", "stream-a").is_none());
        let checkpoint = session
            .checkpoint_state(
                &executor,
                &KernelStateScopeKey::Stream("stream-a".to_owned()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint.format_version(), 1);
        assert_eq!(
            u64::from_le_bytes(checkpoint.payload().try_into().unwrap()),
            0
        );
    }

    #[test]
    fn clear_drops_all_session_state_and_cursors() {
        let executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut session = SchedulerSession::new();
        session
            .state_handle(&executor, KernelStateScopeKey::Node)
            .unwrap();
        session
            .advance_stream_cursor("node-a", "stream-a", time(10, 30, 1))
            .unwrap();

        session.clear();

        assert!(session.stream_cursor("node-a", "stream-a").is_none());
        assert_eq!(
            session
                .checkpoint_state(&executor, &KernelStateScopeKey::Node)
                .unwrap_err()
                .code,
            "scheduler_state_not_found"
        );
    }

    #[test]
    fn restore_creates_missing_persistent_state() {
        let source_executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut source_session = SchedulerSession::new();
        source_session
            .state_handle(&source_executor, KernelStateScopeKey::Node)
            .unwrap();
        let checkpoint = source_session
            .checkpoint_state(&source_executor, &KernelStateScopeKey::Node)
            .unwrap()
            .unwrap();

        let target_executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut target_session = SchedulerSession::new();
        target_session
            .restore_state(&target_executor, KernelStateScopeKey::Node, &checkpoint)
            .unwrap();

        let restored = target_session
            .checkpoint_state(&target_executor, &KernelStateScopeKey::Node)
            .unwrap()
            .unwrap();
        assert_eq!(restored.payload(), &7u64.to_le_bytes());
    }

    #[test]
    fn checkpoint_cannot_be_restored_into_another_kernel_identity() {
        let source_executor = executor("node-a", StateScope::PerNode, "test.kernel.v1");
        let mut source_session = SchedulerSession::new();
        source_session
            .state_handle(&source_executor, KernelStateScopeKey::Node)
            .unwrap();
        let checkpoint = source_session
            .checkpoint_state(&source_executor, &KernelStateScopeKey::Node)
            .unwrap()
            .unwrap();

        let replacement_executor = executor("node-a", StateScope::PerNode, "test.kernel.v2");
        let mut target_session = SchedulerSession::new();
        assert_eq!(
            target_session
                .restore_state(
                    &replacement_executor,
                    KernelStateScopeKey::Node,
                    &checkpoint,
                )
                .unwrap_err()
                .code,
            "scheduler_checkpoint_identity_mismatch"
        );
    }

    #[test]
    fn rejects_empty_stream_id_and_invalid_cursor_time() {
        let mut session = SchedulerSession::new();
        assert_eq!(
            session
                .advance_stream_cursor("node-a", " ", time(0, 30, 1))
                .unwrap_err()
                .code,
            "invalid_stream_identity"
        );
        assert_eq!(
            session
                .advance_stream_cursor("node-a", "stream-a", time(0, 0, 1))
                .unwrap_err()
                .code,
            "invalid_stream_cursor"
        );
    }
}
