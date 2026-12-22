use std::{collections::HashMap, num::NonZeroUsize};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{
    Connection, Node, NodeRegistry, Output, Project, Rational, ValidationIssue,
    validate_project_with_registry,
};

/// One explicit mutation of a project document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProjectEditOperation {
    SetProjectId {
        id: String,
    },
    SetTimebase {
        timebase: Rational,
    },
    AddNode {
        node: Node,
    },
    UpdateNodeDefinition {
        node_id: String,
        kind: String,
        definition_version: u32,
    },
    ReplaceNodeParameters {
        node_id: String,
        parameters: Map<String, Value>,
    },
    SetNodeParameter {
        node_id: String,
        parameter: String,
        value: Value,
    },
    RemoveNodeParameter {
        node_id: String,
        parameter: String,
    },
    RemoveNode {
        node_id: String,
    },
    Connect {
        connection: Connection,
    },
    Disconnect {
        connection: Connection,
    },
    AddOutput {
        output: Output,
    },
    UpdateOutput {
        output_id: String,
        node: String,
        port: String,
    },
    RemoveOutput {
        output_id: String,
    },
}

/// An ordered, all-or-nothing set of project mutations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectEditTransaction {
    pub transaction_version: u32,
    pub operations: Vec<ProjectEditOperation>,
}

impl ProjectEditTransaction {
    pub fn new(operations: Vec<ProjectEditOperation>) -> Self {
        Self {
            transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
            operations,
        }
    }
}

/// Bounds the number of mutations accepted in one transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProjectEditLimits {
    pub max_operations: NonZeroUsize,
}

impl Default for ProjectEditLimits {
    fn default() -> Self {
        Self {
            max_operations: NonZeroUsize::new(256).expect("256 is non-zero"),
        }
    }
}

/// Structured failure from one operation or final project validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProjectEditError {
    pub code: String,
    pub operation_index: Option<usize>,
    pub path: Option<String>,
    pub message: String,
    pub validation_issues: Vec<ValidationIssue>,
}

impl ProjectEditError {
    fn operation(
        index: usize,
        code: &str,
        path: Option<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.to_owned(),
            operation_index: Some(index),
            path,
            message: message.into(),
            validation_issues: Vec::new(),
        }
    }

    fn transaction(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_owned(),
            operation_index: None,
            path: None,
            message: message.into(),
            validation_issues: Vec::new(),
        }
    }

    fn validation(issues: Vec<ValidationIssue>) -> Self {
        Self {
            code: "project_edit_validation_failed".to_owned(),
            operation_index: None,
            path: None,
            message: "The final candidate project did not pass registry and capability validation."
                .to_owned(),
            validation_issues: issues,
        }
    }
}

/// Applies a bounded transaction to a clone and returns it only if the final project is valid.
///
/// Operations execute in array order. Intermediate graph states may be incomplete, but the
/// committed candidate must pass the same authoritative validation used by planning and execution.
/// The input project is never modified.
pub fn apply_project_edit_transaction(
    project: &Project,
    transaction: &ProjectEditTransaction,
    registry: &NodeRegistry,
    available_capabilities: &HashMap<String, u32>,
    limits: ProjectEditLimits,
) -> Result<Project, ProjectEditError> {
    if transaction.transaction_version != crate::PROJECT_EDIT_TRANSACTION_VERSION {
        return Err(ProjectEditError::transaction(
            "unsupported_edit_transaction_version",
            format!(
                "Supported project edit transaction version is {}, got {}.",
                crate::PROJECT_EDIT_TRANSACTION_VERSION,
                transaction.transaction_version
            ),
        ));
    }
    if transaction.operations.is_empty() {
        return Err(ProjectEditError::transaction(
            "empty_edit_transaction",
            "At least one project edit operation is required.",
        ));
    }
    if transaction.operations.len() > limits.max_operations.get() {
        return Err(ProjectEditError::transaction(
            "edit_operation_limit_exceeded",
            format!(
                "The transaction contains {} operations; the configured limit is {}.",
                transaction.operations.len(),
                limits.max_operations
            ),
        ));
    }

    let mut candidate = project.clone();
    for (index, operation) in transaction.operations.iter().enumerate() {
        apply_operation(&mut candidate, operation, index)?;
    }

    let report = validate_project_with_registry(&candidate, registry, available_capabilities);
    if !report.valid {
        return Err(ProjectEditError::validation(report.issues));
    }
    Ok(candidate)
}

fn apply_operation(
    project: &mut Project,
    operation: &ProjectEditOperation,
    index: usize,
) -> Result<(), ProjectEditError> {
    match operation {
        ProjectEditOperation::SetProjectId { id } => {
            project.id.clone_from(id);
        }
        ProjectEditOperation::SetTimebase { timebase } => {
            project.timebase.clone_from(timebase);
        }
        ProjectEditOperation::AddNode { node } => {
            if project
                .graph
                .nodes
                .iter()
                .any(|existing| existing.id == node.id)
            {
                return Err(ProjectEditError::operation(
                    index,
                    "node_id_conflict",
                    Some("/graph/nodes".to_owned()),
                    format!("Node ID '{}' already exists.", node.id),
                ));
            }
            project.graph.nodes.push(node.clone());
        }
        ProjectEditOperation::UpdateNodeDefinition {
            node_id,
            kind,
            definition_version,
        } => {
            let node = find_node_mut(project, node_id).ok_or_else(|| {
                ProjectEditError::operation(
                    index,
                    "node_not_found",
                    None,
                    format!("Node '{node_id}' does not exist."),
                )
            })?;
            node.kind.clone_from(kind);
            node.definition_version = *definition_version;
        }
        ProjectEditOperation::ReplaceNodeParameters {
            node_id,
            parameters,
        } => {
            let node = find_node_mut(project, node_id).ok_or_else(|| {
                ProjectEditError::operation(
                    index,
                    "node_not_found",
                    None,
                    format!("Node '{node_id}' does not exist."),
                )
            })?;
            node.parameters.clone_from(parameters);
        }
        ProjectEditOperation::SetNodeParameter {
            node_id,
            parameter,
            value,
        } => {
            if parameter.trim().is_empty() {
                return Err(ProjectEditError::operation(
                    index,
                    "empty_parameter_id",
                    None,
                    "Parameter identifiers must not be empty.",
                ));
            }
            let node = find_node_mut(project, node_id).ok_or_else(|| {
                ProjectEditError::operation(
                    index,
                    "node_not_found",
                    None,
                    format!("Node '{node_id}' does not exist."),
                )
            })?;
            node.parameters.insert(parameter.clone(), value.clone());
        }
        ProjectEditOperation::RemoveNodeParameter { node_id, parameter } => {
            if parameter.trim().is_empty() {
                return Err(ProjectEditError::operation(
                    index,
                    "empty_parameter_id",
                    None,
                    "Parameter identifiers must not be empty.",
                ));
            }
            let node = find_node_mut(project, node_id).ok_or_else(|| {
                ProjectEditError::operation(
                    index,
                    "node_not_found",
                    None,
                    format!("Node '{node_id}' does not exist."),
                )
            })?;
            if node.parameters.remove(parameter).is_none() {
                return Err(ProjectEditError::operation(
                    index,
                    "node_parameter_not_found",
                    None,
                    format!("Parameter '{parameter}' does not exist on node '{node_id}'."),
                ));
            }
        }
        ProjectEditOperation::RemoveNode { node_id } => {
            let node_index = project
                .graph
                .nodes
                .iter()
                .position(|node| node.id == *node_id)
                .ok_or_else(|| {
                    ProjectEditError::operation(
                        index,
                        "node_not_found",
                        None,
                        format!("Node '{node_id}' does not exist."),
                    )
                })?;
            if let Some((connection_index, _)) =
                project
                    .graph
                    .connections
                    .iter()
                    .enumerate()
                    .find(|(_, connection)| {
                        connection.from_node == *node_id || connection.to_node == *node_id
                    })
            {
                return Err(ProjectEditError::operation(
                    index,
                    "node_still_referenced",
                    Some(format!("/graph/connections/{connection_index}")),
                    format!(
                        "Node '{node_id}' is still referenced by a graph connection; disconnect it explicitly first."
                    ),
                ));
            }
            if let Some((output_index, _)) =
                project
                    .graph
                    .outputs
                    .iter()
                    .enumerate()
                    .find(|(_, output)| output.node == *node_id)
            {
                return Err(ProjectEditError::operation(
                    index,
                    "node_still_referenced",
                    Some(format!("/graph/outputs/{output_index}")),
                    format!(
                        "Node '{node_id}' is still referenced by a graph output; remove or update that output explicitly first."
                    ),
                ));
            }
            project.graph.nodes.remove(node_index);
        }
        ProjectEditOperation::Connect { connection } => {
            if !project
                .graph
                .nodes
                .iter()
                .any(|node| node.id == connection.from_node)
            {
                return Err(ProjectEditError::operation(
                    index,
                    "unknown_source_node",
                    None,
                    format!("Source node '{}' does not exist.", connection.from_node),
                ));
            }
            if !project
                .graph
                .nodes
                .iter()
                .any(|node| node.id == connection.to_node)
            {
                return Err(ProjectEditError::operation(
                    index,
                    "unknown_target_node",
                    None,
                    format!("Target node '{}' does not exist.", connection.to_node),
                ));
            }
            if project.graph.connections.contains(connection) {
                return Err(ProjectEditError::operation(
                    index,
                    "connection_conflict",
                    Some("/graph/connections".to_owned()),
                    "The exact graph connection already exists.",
                ));
            }
            project.graph.connections.push(connection.clone());
        }
        ProjectEditOperation::Disconnect { connection } => {
            let connection_index = project
                .graph
                .connections
                .iter()
                .position(|existing| existing == connection)
                .ok_or_else(|| {
                    ProjectEditError::operation(
                        index,
                        "connection_not_found",
                        None,
                        "The exact graph connection does not exist.",
                    )
                })?;
            project.graph.connections.remove(connection_index);
        }
        ProjectEditOperation::AddOutput { output } => {
            if !project
                .graph
                .nodes
                .iter()
                .any(|node| node.id == output.node)
            {
                return Err(ProjectEditError::operation(
                    index,
                    "unknown_output_node",
                    None,
                    format!("Output node '{}' does not exist.", output.node),
                ));
            }
            if project
                .graph
                .outputs
                .iter()
                .any(|existing| existing.id == output.id)
            {
                return Err(ProjectEditError::operation(
                    index,
                    "output_id_conflict",
                    Some("/graph/outputs".to_owned()),
                    format!("Output ID '{}' already exists.", output.id),
                ));
            }
            project.graph.outputs.push(output.clone());
        }
        ProjectEditOperation::UpdateOutput {
            output_id,
            node,
            port,
        } => {
            let output_index = project
                .graph
                .outputs
                .iter()
                .position(|output| output.id == *output_id)
                .ok_or_else(|| {
                    ProjectEditError::operation(
                        index,
                        "output_not_found",
                        None,
                        format!("Output '{output_id}' does not exist."),
                    )
                })?;
            if !project
                .graph
                .nodes
                .iter()
                .any(|existing| existing.id == *node)
            {
                return Err(ProjectEditError::operation(
                    index,
                    "unknown_output_node",
                    None,
                    format!("Output node '{node}' does not exist."),
                ));
            }
            let output = &mut project.graph.outputs[output_index];
            output.node.clone_from(node);
            output.port.clone_from(port);
        }
        ProjectEditOperation::RemoveOutput { output_id } => {
            let output_index = project
                .graph
                .outputs
                .iter()
                .position(|output| output.id == *output_id)
                .ok_or_else(|| {
                    ProjectEditError::operation(
                        index,
                        "output_not_found",
                        None,
                        format!("Output '{output_id}' does not exist."),
                    )
                })?;
            project.graph.outputs.remove(output_index);
        }
    }
    Ok(())
}

fn find_node_mut<'a>(project: &'a mut Project, node_id: &str) -> Option<&'a mut Node> {
    project
        .graph
        .nodes
        .iter_mut()
        .find(|node| node.id == node_id)
}
