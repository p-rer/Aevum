use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum PortType {
    Any,
    Boolean,
    Integer,
    Float,
    String,
    Rational,
    Vector2,
    Vector3,
    Color,
    Text,
    Image,
    Video,
    Audio,
    Geometry,
    Mask,
    Event,
    Custom { id: String, version: u32 },
}

impl PortType {
    pub fn accepts(&self, source: &Self) -> bool {
        matches!(self, Self::Any) || self == source
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InputPort {
    pub id: String,
    pub data_type: PortType,
    pub cardinality: PortCardinality,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PortCardinality {
    One,
    Optional,
    Many,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OutputPort {
    pub id: String,
    pub data_type: PortType,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum ExecutionSemantics {
    Stateless,
    Stateful {
        scope: StateScope,
    },
    Temporal {
        lookback_ticks: u64,
        lookahead_ticks: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StateScope {
    PerNode,
    PerStream,
    PerFrame,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CapabilityRequirement {
    pub id: String,
    pub version: u32,
    pub optional: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceRequirements {
    pub cpu_threads: u16,
    pub memory_bytes: u64,
    pub gpu_memory_bytes: u64,
    pub gpu_required: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NodeDefinition {
    pub kind: String,
    pub version: u32,
    pub inputs: Vec<InputPort>,
    pub outputs: Vec<OutputPort>,
    pub parameters_schema: Value,
    pub execution: ExecutionSemantics,
    pub capabilities: Vec<CapabilityRequirement>,
    pub resources: ResourceRequirements,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryError {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NodeRegistry {
    definitions: BTreeMap<String, BTreeMap<u32, NodeDefinition>>,
}

impl NodeRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, definition: NodeDefinition) -> Result<(), RegistryError> {
        validate_definition(&definition)?;
        let versions = self.definitions.entry(definition.kind.clone()).or_default();
        if versions.contains_key(&definition.version) {
            return Err(RegistryError {
                code: "duplicate_node_definition",
                message: format!(
                    "Node definition '{}@{}' is already registered.",
                    definition.kind, definition.version
                ),
            });
        }
        versions.insert(definition.version, definition);
        Ok(())
    }

    pub fn resolve(&self, kind: &str, version: u32) -> Option<&NodeDefinition> {
        self.definitions.get(kind)?.get(&version)
    }

    pub fn definitions(&self) -> impl Iterator<Item = &NodeDefinition> {
        self.definitions
            .values()
            .flat_map(|versions| versions.values())
    }
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_lowercase())
}

fn validate_definition(definition: &NodeDefinition) -> Result<(), RegistryError> {
    if !valid_identifier(&definition.kind) || !definition.kind.contains('.') {
        return Err(RegistryError {
            code: "invalid_node_kind",
            message: format!(
                "Node kind '{}' must be a namespaced lowercase identifier.",
                definition.kind
            ),
        });
    }
    if definition.version == 0 {
        return Err(RegistryError {
            code: "invalid_node_definition_version",
            message: "Node definition versions start at 1.".to_owned(),
        });
    }
    if !definition.parameters_schema.is_object() {
        return Err(RegistryError {
            code: "invalid_parameter_schema",
            message: "Node parameter schema must be a JSON Schema object.".to_owned(),
        });
    }

    let mut input_ids = std::collections::BTreeSet::new();
    for port in &definition.inputs {
        if !valid_identifier(&port.id) || !input_ids.insert(&port.id) {
            return Err(RegistryError {
                code: "invalid_input_port",
                message: format!("Input port '{}' is invalid or duplicated.", port.id),
            });
        }
    }

    let mut output_ids = std::collections::BTreeSet::new();
    for port in &definition.outputs {
        if !valid_identifier(&port.id) || !output_ids.insert(&port.id) {
            return Err(RegistryError {
                code: "invalid_output_port",
                message: format!("Output port '{}' is invalid or duplicated.", port.id),
            });
        }
    }

    let mut capabilities = std::collections::BTreeSet::new();
    for capability in &definition.capabilities {
        if !valid_identifier(&capability.id)
            || capability.version == 0
            || !capabilities.insert(&capability.id)
        {
            return Err(RegistryError {
                code: "invalid_capability_requirement",
                message: format!(
                    "Capability requirement '{}' is invalid or duplicated.",
                    capability.id
                ),
            });
        }
    }
    Ok(())
}
