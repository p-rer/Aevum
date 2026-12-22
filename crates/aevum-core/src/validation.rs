use std::collections::{HashMap, HashSet, VecDeque, hash_map::Entry};

use jsonschema::{Validator, validator_for};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{
    PROJECT_FORMAT_VERSION, Project,
    registry::{NodeRegistry, PortCardinality},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ValidationIssue {
    pub code: String,
    pub path: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ValidationReport {
    pub valid: bool,
    pub issues: Vec<ValidationIssue>,
}

impl ValidationReport {
    fn push(&mut self, code: &str, path: impl Into<String>, message: impl Into<String>) {
        self.issues.push(ValidationIssue {
            code: code.to_owned(),
            path: path.into(),
            message: message.into(),
        });
        self.valid = false;
    }
}

pub fn validate_project(project: &Project) -> ValidationReport {
    validate_structure(project)
}

/// Validates one node's immutable parameter map against its registered JSON Schema.
pub fn validate_node_parameters(
    definition: &crate::NodeDefinition,
    parameters: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), Vec<ValidationIssue>> {
    let validator = validator_for(&definition.parameters_schema).map_err(|error| {
        vec![ValidationIssue {
            code: "invalid_parameter_schema".to_owned(),
            path: "/parameters".to_owned(),
            message: format!("Registered parameter schema cannot be compiled: {error}."),
        }]
    })?;
    let value = serde_json::Value::Object(parameters.clone());
    let issues: Vec<_> = validator
        .iter_errors(&value)
        .map(|error| ValidationIssue {
            code: "invalid_node_parameters".to_owned(),
            path: format!("/parameters{}", error.instance_path),
            message: error.to_string(),
        })
        .collect();
    if issues.is_empty() {
        Ok(())
    } else {
        Err(issues)
    }
}

pub fn validate_project_with_registry(
    project: &Project,
    registry: &NodeRegistry,
    available_capabilities: &HashMap<String, u32>,
) -> ValidationReport {
    let mut report = validate_structure(project);
    let mut definitions = HashMap::with_capacity(project.graph.nodes.len());
    let mut parameter_validators: HashMap<(&str, u32), Result<Validator, String>> = HashMap::new();

    for (index, node) in project.graph.nodes.iter().enumerate() {
        let path = format!("/graph/nodes/{index}");
        let Some(definition) = registry.resolve(&node.kind, node.definition_version) else {
            let code = if registry.definitions().any(|item| item.kind == node.kind) {
                "node_definition_version_mismatch"
            } else {
                "unknown_node_kind"
            };
            report.push(
                code,
                format!("{path}/kind"),
                format!(
                    "Node definition '{}@{}' is unavailable.",
                    node.kind, node.definition_version
                ),
            );
            continue;
        };

        definitions.insert(node.id.as_str(), definition);
        let validator = parameter_validators
            .entry((node.kind.as_str(), node.definition_version))
            .or_insert_with(|| {
                validator_for(&definition.parameters_schema).map_err(|error| error.to_string())
            });
        let parameters = serde_json::Value::Object(node.parameters.clone());
        match validator {
            Ok(schema) => {
                for error in schema.iter_errors(&parameters) {
                    report.push(
                        "invalid_node_parameters",
                        format!("{path}/parameters{}", error.instance_path),
                        error.to_string(),
                    );
                }
            }
            Err(error) => report.push(
                "invalid_parameter_schema",
                format!("{path}/parameters"),
                format!("Registered parameter schema cannot be compiled: {error}."),
            ),
        }

        for capability in &definition.capabilities {
            if !capability.optional
                && available_capabilities
                    .get(&capability.id)
                    .is_none_or(|version| *version < capability.version)
            {
                report.push(
                    "missing_capability",
                    format!("{path}/kind"),
                    format!(
                        "Node '{}' requires capability '{}@{}'.",
                        node.id, capability.id, capability.version
                    ),
                );
            }
        }
    }

    let mut input_counts: HashMap<(&str, &str), usize> = HashMap::new();
    for (index, connection) in project.graph.connections.iter().enumerate() {
        let Some(source) = definitions.get(connection.from_node.as_str()) else {
            continue;
        };
        let Some(target) = definitions.get(connection.to_node.as_str()) else {
            continue;
        };
        let path = format!("/graph/connections/{index}");
        let Some(output) = source
            .outputs
            .iter()
            .find(|port| port.id == connection.from_port)
        else {
            report.push(
                "unknown_output_port",
                format!("{path}/from_port"),
                format!(
                    "Output port '{}' does not exist on node '{}'.",
                    connection.from_port, connection.from_node
                ),
            );
            continue;
        };
        let Some(input) = target
            .inputs
            .iter()
            .find(|port| port.id == connection.to_port)
        else {
            report.push(
                "unknown_input_port",
                format!("{path}/to_port"),
                format!(
                    "Input port '{}' does not exist on node '{}'.",
                    connection.to_port, connection.to_node
                ),
            );
            continue;
        };
        if !input.data_type.accepts(&output.data_type) {
            report.push(
                "incompatible_port_types",
                path.clone(),
                format!(
                    "Cannot connect {:?} output '{}' to {:?} input '{}'.",
                    output.data_type, output.id, input.data_type, input.id
                ),
            );
        }
        let count = input_counts
            .entry((connection.to_node.as_str(), connection.to_port.as_str()))
            .or_default();
        *count += 1;
        if !matches!(input.cardinality, PortCardinality::Many) && *count > 1 {
            report.push(
                "input_cardinality_exceeded",
                format!("{path}/to_port"),
                format!(
                    "Input '{}' on node '{}' accepts at most one connection.",
                    input.id, connection.to_node
                ),
            );
        }
    }

    for (node_index, node) in project.graph.nodes.iter().enumerate() {
        let Some(definition) = definitions.get(node.id.as_str()) else {
            continue;
        };
        for input in &definition.inputs {
            let count = input_counts
                .get(&(node.id.as_str(), input.id.as_str()))
                .copied()
                .unwrap_or(0);
            if matches!(input.cardinality, PortCardinality::One) && count != 1 {
                report.push(
                    "required_input_unconnected",
                    format!("/graph/nodes/{node_index}/kind"),
                    format!(
                        "Required input '{}' on node '{}' must have exactly one connection.",
                        input.id, node.id
                    ),
                );
            }
        }
    }

    for (index, output) in project.graph.outputs.iter().enumerate() {
        let Some(definition) = definitions.get(output.node.as_str()) else {
            continue;
        };
        if !definition.outputs.iter().any(|port| port.id == output.port) {
            report.push(
                "unknown_graph_output_port",
                format!("/graph/outputs/{index}/port"),
                format!(
                    "Output port '{}' does not exist on node '{}'.",
                    output.port, output.node
                ),
            );
        }
    }

    report
}

fn validate_structure(project: &Project) -> ValidationReport {
    let mut report = ValidationReport {
        valid: true,
        issues: Vec::new(),
    };

    if project.format_version != PROJECT_FORMAT_VERSION {
        report.push(
            "unsupported_format_version",
            "/format_version",
            format!(
                "Supported project format version is {PROJECT_FORMAT_VERSION}, got {}.",
                project.format_version
            ),
        );
    }
    if project.id.trim().is_empty() {
        report.push("empty_project_id", "/id", "Project id must not be empty.");
    }
    if !project.timebase.is_positive() {
        report.push(
            "invalid_timebase",
            "/timebase",
            "Timebase numerator and denominator must both be positive.",
        );
    }

    let mut ids = HashMap::with_capacity(project.graph.nodes.len());
    for (index, node) in project.graph.nodes.iter().enumerate() {
        if node.id.trim().is_empty() {
            report.push(
                "empty_node_id",
                format!("/graph/nodes/{index}/id"),
                "Node id must not be empty.",
            );
        } else {
            match ids.entry(node.id.as_str()) {
                Entry::Vacant(entry) => {
                    entry.insert(index);
                }
                Entry::Occupied(_) => report.push(
                    "duplicate_node_id",
                    format!("/graph/nodes/{index}/id"),
                    format!("Node id '{}' is duplicated.", node.id),
                ),
            }
        }
        if node.kind.trim().is_empty() {
            report.push(
                "empty_node_kind",
                format!("/graph/nodes/{index}/kind"),
                "Node kind must not be empty.",
            );
        }
        if node.definition_version == 0 {
            report.push(
                "invalid_node_definition_version",
                format!("/graph/nodes/{index}/definition_version"),
                "Node definition versions start at 1.",
            );
        }
    }

    let mut adjacency: Vec<Vec<usize>> = vec![Vec::new(); project.graph.nodes.len()];
    let mut indegree = vec![0usize; project.graph.nodes.len()];
    let mut connection_keys = HashSet::with_capacity(project.graph.connections.len());

    for (index, connection) in project.graph.connections.iter().enumerate() {
        let path = format!("/graph/connections/{index}");
        let from = match ids.get(connection.from_node.as_str()) {
            Some(&node) => Some(node),
            None => {
                report.push(
                    "unknown_source_node",
                    format!("{path}/from_node"),
                    format!("Node '{}' does not exist.", connection.from_node),
                );
                None
            }
        };
        let to = match ids.get(connection.to_node.as_str()) {
            Some(&node) => Some(node),
            None => {
                report.push(
                    "unknown_target_node",
                    format!("{path}/to_node"),
                    format!("Node '{}' does not exist.", connection.to_node),
                );
                None
            }
        };
        let (Some(from), Some(to)) = (from, to) else {
            continue;
        };

        if connection.from_port.trim().is_empty() || connection.to_port.trim().is_empty() {
            report.push(
                "empty_port_id",
                path.clone(),
                "Connection port identifiers must not be empty.",
            );
        }
        let key = (
            &connection.from_node,
            &connection.from_port,
            &connection.to_node,
            &connection.to_port,
        );
        if !connection_keys.insert(key) {
            report.push("duplicate_connection", path, "Connection is duplicated.");
        }
        adjacency[from].push(to);
        indegree[to] += 1;
    }

    let mut ready: VecDeque<usize> = indegree
        .iter()
        .enumerate()
        .filter_map(|(index, degree)| (*degree == 0).then_some(index))
        .collect();
    let mut visited = 0usize;
    while let Some(node) = ready.pop_front() {
        visited += 1;
        for &next in &adjacency[node] {
            indegree[next] -= 1;
            if indegree[next] == 0 {
                ready.push_back(next);
            }
        }
    }
    if visited != project.graph.nodes.len() {
        report.push(
            "graph_cycle",
            "/graph/connections",
            "The processing graph must be acyclic in format version 1.",
        );
    }

    let mut output_ids = HashSet::with_capacity(project.graph.outputs.len());
    for (index, output) in project.graph.outputs.iter().enumerate() {
        let path = format!("/graph/outputs/{index}");
        if output.id.trim().is_empty() {
            report.push(
                "empty_output_id",
                format!("{path}/id"),
                "Output id must not be empty.",
            );
        } else if !output_ids.insert(output.id.as_str()) {
            report.push(
                "duplicate_output_id",
                format!("{path}/id"),
                format!("Output id '{}' is duplicated.", output.id),
            );
        }
        if !ids.contains_key(output.node.as_str()) {
            report.push(
                "unknown_output_node",
                format!("{path}/node"),
                format!("Node '{}' does not exist.", output.node),
            );
        }
        if output.port.trim().is_empty() {
            report.push(
                "empty_output_port",
                format!("{path}/port"),
                "Output port identifier must not be empty.",
            );
        }
    }
    report
}
