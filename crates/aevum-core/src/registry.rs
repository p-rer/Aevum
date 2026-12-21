use std::collections::{BTreeMap, BTreeSet};

use jsonschema::validator_for;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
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
    PerRequest,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TemporalWindow {
    #[serde(default)]
    pub lookback_ticks: u64,
    #[serde(default)]
    pub lookahead_ticks: u64,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParameterMetadata {
    pub description: String,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PortMetadata {
    pub description: String,
    pub semantic: String,
    #[serde(default)]
    pub unit: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NodeExample {
    pub id: String,
    pub title: String,
    pub description: String,
    #[serde(default)]
    pub parameters: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NodeMetadata {
    pub metadata_version: u32,
    pub summary: String,
    pub description: String,
    pub domain: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub parameters: BTreeMap<String, ParameterMetadata>,
    #[serde(default)]
    pub inputs: BTreeMap<String, PortMetadata>,
    #[serde(default)]
    pub outputs: BTreeMap<String, PortMetadata>,
    #[serde(default)]
    pub examples: Vec<NodeExample>,
    #[serde(default)]
    pub limitations: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NodeExecutionKind {
    Stateless,
    Stateful,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeDiscoveryFilter {
    pub query: Option<String>,
    pub domain: Option<String>,
    pub tag: Option<String>,
    pub capability: Option<String>,
    pub input_type: Option<PortType>,
    pub output_type: Option<PortType>,
    pub execution_kind: Option<NodeExecutionKind>,
    pub state_scope: Option<StateScope>,
    pub has_temporal_window: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NodeDefinition {
    pub kind: String,
    pub version: u32,
    pub inputs: Vec<InputPort>,
    pub outputs: Vec<OutputPort>,
    pub parameters_schema: Value,
    #[serde(default)]
    pub metadata: NodeMetadata,
    pub execution: ExecutionSemantics,
    #[serde(default)]
    pub temporal_window: TemporalWindow,
    pub capabilities: Vec<CapabilityRequirement>,
    pub resources: ResourceRequirements,
}

impl NodeDefinition {
    pub fn normalized_execution(&self) -> ExecutionSemantics {
        match &self.execution {
            ExecutionSemantics::Temporal { .. } => ExecutionSemantics::Stateless,
            ExecutionSemantics::Stateless | ExecutionSemantics::Stateful { .. } => {
                self.execution.clone()
            }
        }
    }

    pub fn state_scope(&self) -> Option<&StateScope> {
        match &self.execution {
            ExecutionSemantics::Stateful { scope } => Some(scope),
            ExecutionSemantics::Stateless | ExecutionSemantics::Temporal { .. } => None,
        }
    }

    pub fn temporal_window(&self) -> TemporalWindow {
        match &self.execution {
            ExecutionSemantics::Temporal {
                lookback_ticks,
                lookahead_ticks,
            } => TemporalWindow {
                lookback_ticks: *lookback_ticks,
                lookahead_ticks: *lookahead_ticks,
            },
            ExecutionSemantics::Stateless | ExecutionSemantics::Stateful { .. } => {
                self.temporal_window
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryError {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, Default, Serialize)]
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

    /// Returns matching definitions in stable kind/version order.
    pub fn discover(&self, filter: &NodeDiscoveryFilter) -> Vec<&NodeDefinition> {
        self.definitions()
            .filter(|definition| {
                let metadata = &definition.metadata;
                filter.query.as_ref().is_none_or(|query| {
                    let query = query.to_ascii_lowercase();
                    definition.kind.to_ascii_lowercase().contains(&query)
                        || metadata.summary.to_ascii_lowercase().contains(&query)
                        || metadata.description.to_ascii_lowercase().contains(&query)
                        || metadata
                            .tags
                            .iter()
                            .any(|tag| tag.to_ascii_lowercase().contains(&query))
                })
            })
            .filter(|definition| {
                filter
                    .domain
                    .as_ref()
                    .is_none_or(|domain| &definition.metadata.domain == domain)
            })
            .filter(|definition| {
                filter
                    .tag
                    .as_ref()
                    .is_none_or(|tag| definition.metadata.tags.contains(tag))
            })
            .filter(|definition| {
                filter.capability.as_ref().is_none_or(|capability| {
                    definition
                        .capabilities
                        .iter()
                        .any(|item| &item.id == capability)
                })
            })
            .filter(|definition| {
                filter.input_type.as_ref().is_none_or(|data_type| {
                    definition
                        .inputs
                        .iter()
                        .any(|port| &port.data_type == data_type)
                })
            })
            .filter(|definition| {
                filter.output_type.as_ref().is_none_or(|data_type| {
                    definition
                        .outputs
                        .iter()
                        .any(|port| &port.data_type == data_type)
                })
            })
            .filter(|definition| {
                filter.execution_kind.is_none_or(|kind| {
                    matches!(
                        (&definition.execution, kind),
                        (ExecutionSemantics::Stateless, NodeExecutionKind::Stateless)
                            | (
                                ExecutionSemantics::Stateful { .. },
                                NodeExecutionKind::Stateful
                            )
                            | (
                                ExecutionSemantics::Temporal { .. },
                                NodeExecutionKind::Stateless
                            )
                    )
                })
            })
            .filter(|definition| {
                filter
                    .state_scope
                    .as_ref()
                    .is_none_or(|scope| definition.state_scope() == Some(scope))
            })
            .filter(|definition| {
                filter.has_temporal_window.is_none_or(|required| {
                    let window = definition.temporal_window();
                    (window.lookback_ticks > 0 || window.lookahead_ticks > 0) == required
                })
            })
            .collect()
    }

    pub fn inspect(&self, kind: &str, version: u32) -> Option<&NodeDefinition> {
        self.resolve(kind, version)
    }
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

fn validate_port_type(data_type: &PortType) -> bool {
    match data_type {
        PortType::Custom { id, version } => {
            valid_identifier(id) && id.contains('.') && *version > 0
        }
        _ => true,
    }
}

fn validate_definition(definition: &NodeDefinition) -> Result<(), RegistryError> {
    if matches!(&definition.execution, ExecutionSemantics::Temporal { .. })
        && definition.temporal_window != TemporalWindow::default()
    {
        return Err(RegistryError {
            code: "conflicting_temporal_window",
            message: "Legacy temporal execution semantics cannot be combined with the temporal_window field."
                .to_owned(),
        });
    }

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
    if has_external_reference(&definition.parameters_schema) {
        return Err(RegistryError {
            code: "external_parameter_schema_reference",
            message: "Node parameter schemas may only use local JSON Pointer references."
                .to_owned(),
        });
    }
    validator_for(&definition.parameters_schema).map_err(|error| RegistryError {
        code: "invalid_parameter_schema",
        message: format!("Node parameter schema cannot be compiled: {error}."),
    })?;

    let mut input_ids = BTreeSet::new();
    for port in &definition.inputs {
        if !valid_identifier(&port.id)
            || !validate_port_type(&port.data_type)
            || !input_ids.insert(&port.id)
        {
            return Err(RegistryError {
                code: "invalid_input_port",
                message: format!("Input port '{}' is invalid or duplicated.", port.id),
            });
        }
    }

    let mut output_ids = BTreeSet::new();
    for port in &definition.outputs {
        if !valid_identifier(&port.id)
            || !validate_port_type(&port.data_type)
            || !output_ids.insert(&port.id)
        {
            return Err(RegistryError {
                code: "invalid_output_port",
                message: format!("Output port '{}' is invalid or duplicated.", port.id),
            });
        }
    }

    let mut capabilities = BTreeSet::new();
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
    validate_node_metadata(definition)?;
    Ok(())
}

fn validate_node_metadata(definition: &NodeDefinition) -> Result<(), RegistryError> {
    let metadata = &definition.metadata;
    if metadata.summary.trim().is_empty()
        || metadata.description.trim().is_empty()
        || metadata.domain.trim().is_empty()
    {
        return Err(RegistryError {
            code: "missing_node_metadata",
            message: format!(
                "Node '{}@{}' requires a summary, description, and domain.",
                definition.kind, definition.version
            ),
        });
    }
    if !valid_identifier(&metadata.domain) || !metadata.domain.contains('.') {
        return Err(RegistryError {
            code: "invalid_node_metadata",
            message: format!("Node '{}' has an invalid semantic domain.", definition.kind),
        });
    }
    if metadata.metadata_version != 1 {
        return Err(RegistryError {
            code: "unsupported_node_metadata_version",
            message: format!(
                "Node '{}' uses unsupported metadata version {}; supported version is 1.",
                definition.kind, metadata.metadata_version
            ),
        });
    }

    let mut tags = BTreeSet::new();
    for tag in &metadata.tags {
        if !valid_identifier(tag) || !tags.insert(tag) {
            return Err(RegistryError {
                code: "invalid_node_metadata",
                message: format!("Node metadata tag '{tag}' is invalid or duplicated."),
            });
        }
    }

    let schema_properties = definition
        .parameters_schema
        .get("properties")
        .and_then(Value::as_object);
    let expected_parameters: BTreeSet<&str> = schema_properties
        .map(|properties| properties.keys().map(String::as_str).collect())
        .unwrap_or_default();
    let documented_parameters: BTreeSet<&str> =
        metadata.parameters.keys().map(String::as_str).collect();
    if expected_parameters != documented_parameters {
        return Err(RegistryError {
            code: "incomplete_node_parameter_metadata",
            message: format!(
                "Node '{}' parameter metadata must document exactly the declared JSON Schema properties.",
                definition.kind
            ),
        });
    }
    if metadata.parameters.values().any(|item| {
        item.description.trim().is_empty() || item.notes.iter().any(|note| note.trim().is_empty())
    }) {
        return Err(RegistryError {
            code: "invalid_node_metadata",
            message: "Parameter descriptions must not be empty.".to_owned(),
        });
    }

    let expected_inputs: BTreeSet<&str> = definition
        .inputs
        .iter()
        .map(|port| port.id.as_str())
        .collect();
    let documented_inputs: BTreeSet<&str> = metadata.inputs.keys().map(String::as_str).collect();
    let expected_outputs: BTreeSet<&str> = definition
        .outputs
        .iter()
        .map(|port| port.id.as_str())
        .collect();
    let documented_outputs: BTreeSet<&str> = metadata.outputs.keys().map(String::as_str).collect();
    if expected_inputs != documented_inputs || expected_outputs != documented_outputs {
        return Err(RegistryError {
            code: "incomplete_node_port_metadata",
            message: format!(
                "Node '{}' metadata must document exactly its declared input and output ports.",
                definition.kind
            ),
        });
    }
    if metadata
        .inputs
        .values()
        .chain(metadata.outputs.values())
        .any(|item| item.description.trim().is_empty() || item.semantic.trim().is_empty())
    {
        return Err(RegistryError {
            code: "invalid_node_metadata",
            message: "Port descriptions and semantic meanings must not be empty.".to_owned(),
        });
    }

    if metadata.examples.is_empty() {
        return Err(RegistryError {
            code: "missing_node_example",
            message: format!(
                "Node '{}' must provide at least one configuration example.",
                definition.kind
            ),
        });
    }
    let validator =
        validator_for(&definition.parameters_schema).map_err(|error| RegistryError {
            code: "invalid_parameter_schema",
            message: format!("Node parameter schema cannot be compiled: {error}."),
        })?;
    let mut example_ids = BTreeSet::new();
    for example in &metadata.examples {
        if !valid_identifier(&example.id)
            || example.title.trim().is_empty()
            || example.description.trim().is_empty()
            || !example_ids.insert(&example.id)
        {
            return Err(RegistryError {
                code: "invalid_node_example",
                message: format!(
                    "Node '{}' contains an invalid or duplicated example.",
                    definition.kind
                ),
            });
        }
        let parameters = Value::Object(
            example
                .parameters
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        );
        if let Some(error) = validator.iter_errors(&parameters).next() {
            return Err(RegistryError {
                code: "invalid_node_example",
                message: format!(
                    "Example '{}' for node '{}' violates its parameter schema: {error}.",
                    example.id, definition.kind
                ),
            });
        }
    }
    if metadata
        .limitations
        .iter()
        .any(|item| item.trim().is_empty())
    {
        return Err(RegistryError {
            code: "invalid_node_metadata",
            message: "Node limitations must not contain empty entries.".to_owned(),
        });
    }
    Ok(())
}

fn has_external_reference(value: &Value) -> bool {
    match value {
        Value::Object(object) => {
            for key in ["$ref", "$dynamicRef", "$recursiveRef"] {
                if object
                    .get(key)
                    .and_then(Value::as_str)
                    .is_some_and(|reference| !reference.starts_with('#'))
                {
                    return true;
                }
            }
            object.values().any(has_external_reference)
        }
        Value::Array(values) => values.iter().any(has_external_reference),
        _ => false,
    }
}
