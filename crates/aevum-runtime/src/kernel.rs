use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use aevum_core::CapabilityRequirement;
use serde_json::{Map, Value};

use crate::{EvaluationRequest, EvaluationRequestKind, MediaValue};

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

    fn create_instance(
        &self,
        node_id: &str,
        parameters: Arc<Map<String, Value>>,
    ) -> Result<Box<dyn KernelInstance>, KernelError>;
}

pub trait KernelInstance: Send + Sync {
    /// Creates one state object. The scheduler controls its lifetime and scope.
    fn create_state(&self) -> Result<Option<Box<dyn KernelState>>, KernelError> {
        Ok(None)
    }

    fn execute<'a>(
        &'a self,
        context: &'a KernelContext,
        inputs: &'a KernelInputs,
        state: Option<&'a mut (dyn KernelState + 'a)>,
    ) -> KernelFuture<'a>;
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

pub type KernelInputs = BTreeMap<String, Vec<MediaValue>>;
pub type KernelOutputs = BTreeMap<String, Vec<MediaValue>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KernelError {
    pub code: &'static str,
    pub message: String,
    pub port: Option<String>,
    pub retryable: bool,
}

impl KernelError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            port: None,
            retryable: false,
        }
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

#[derive(Debug, Clone, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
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
            _context: &'a KernelContext,
            _inputs: &'a KernelInputs,
            _state: Option<&'a mut (dyn KernelState + 'a)>,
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
