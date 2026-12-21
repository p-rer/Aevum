use std::collections::{hash_map::Entry, HashMap, HashSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::{PROJECT_FORMAT_VERSION, Project};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationIssue {
    pub code: String,
    pub path: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
