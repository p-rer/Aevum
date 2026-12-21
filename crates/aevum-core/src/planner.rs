use std::collections::{BTreeSet, HashMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::{
    Connection, Output, Project, Rational, ValidationIssue,
    registry::{
        CapabilityRequirement, ExecutionSemantics, NodeRegistry, ResourceRequirements,
        TemporalWindow,
    },
    validate_project_with_registry,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedNode {
    pub id: String,
    pub kind: String,
    pub definition_version: u32,
    pub execution_index: usize,
    pub execution: ExecutionSemantics,
    pub temporal_window: TemporalWindow,
    pub capabilities: Vec<CapabilityRequirement>,
    pub resources: ResourceRequirements,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPlan {
    pub timebase: Rational,
    pub nodes: Vec<PlannedNode>,
    pub connections: Vec<Connection>,
    pub outputs: Vec<Output>,
    pub required_capabilities: Vec<String>,
    pub estimated_cpu_threads: u64,
    pub estimated_memory_bytes: u64,
    pub estimated_gpu_memory_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanningReport {
    pub valid: bool,
    pub issues: Vec<ValidationIssue>,
    pub plan: Option<ExecutionPlan>,
}

pub fn plan_project(
    project: &Project,
    registry: &NodeRegistry,
    available_capabilities: &HashMap<String, u32>,
) -> PlanningReport {
    let validation = validate_project_with_registry(project, registry, available_capabilities);
    if !validation.valid {
        return PlanningReport {
            valid: false,
            issues: validation.issues,
            plan: None,
        };
    }

    let mut indices = HashMap::with_capacity(project.graph.nodes.len());
    for (index, node) in project.graph.nodes.iter().enumerate() {
        indices.insert(node.id.as_str(), index);
    }

    let mut adjacency = vec![Vec::new(); project.graph.nodes.len()];
    let mut indegree = vec![0usize; project.graph.nodes.len()];
    for connection in &project.graph.connections {
        let from = indices[connection.from_node.as_str()];
        let to = indices[connection.to_node.as_str()];
        adjacency[from].push(to);
        indegree[to] += 1;
    }

    let mut ready = BTreeSet::new();
    for (index, degree) in indegree.iter().enumerate() {
        if *degree == 0 {
            ready.insert(project.graph.nodes[index].id.as_str());
        }
    }

    let mut queue = VecDeque::new();
    while let Some(id) = ready.pop_first() {
        queue.push_back(indices[id]);
        let index = indices[id];
        for &next in &adjacency[index] {
            indegree[next] -= 1;
            if indegree[next] == 0 {
                ready.insert(project.graph.nodes[next].id.as_str());
            }
        }
    }

    let mut nodes = Vec::with_capacity(queue.len());
    let mut required_capabilities = BTreeSet::new();
    let mut estimated_cpu_threads = 0u64;
    let mut estimated_memory_bytes = 0u64;
    let mut estimated_gpu_memory_bytes = 0u64;

    for index in queue {
        let node = &project.graph.nodes[index];
        let definition = registry
            .resolve(&node.kind, node.definition_version)
            .expect("validated node definitions must resolve");
        for capability in &definition.capabilities {
            if !capability.optional {
                required_capabilities.insert(format!("{}@{}", capability.id, capability.version));
            }
        }
        estimated_cpu_threads =
            estimated_cpu_threads.saturating_add(u64::from(definition.resources.cpu_threads));
        estimated_memory_bytes =
            estimated_memory_bytes.saturating_add(definition.resources.memory_bytes);
        estimated_gpu_memory_bytes =
            estimated_gpu_memory_bytes.saturating_add(definition.resources.gpu_memory_bytes);
        nodes.push(PlannedNode {
            id: node.id.clone(),
            kind: node.kind.clone(),
            definition_version: node.definition_version,
            execution_index: nodes.len(),
            execution: definition.normalized_execution(),
            temporal_window: definition.temporal_window(),
            capabilities: definition.capabilities.clone(),
            resources: definition.resources.clone(),
        });
    }

    // Preserve graph topology in the plan; a node order alone cannot drive demand propagation.
    let mut connections = project.graph.connections.clone();
    connections.sort_by(|left, right| {
        (
            &left.from_node,
            &left.from_port,
            &left.to_node,
            &left.to_port,
        )
            .cmp(&(
                &right.from_node,
                &right.from_port,
                &right.to_node,
                &right.to_port,
            ))
    });

    let mut outputs = project.graph.outputs.clone();
    outputs.sort_by(|left, right| left.id.cmp(&right.id));

    PlanningReport {
        valid: true,
        issues: Vec::new(),
        plan: Some(ExecutionPlan {
            timebase: project.timebase.clone(),
            nodes,
            connections,
            outputs,
            required_capabilities: required_capabilities.into_iter().collect(),
            estimated_cpu_threads,
            estimated_memory_bytes,
            estimated_gpu_memory_bytes,
        }),
    }
}
