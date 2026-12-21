use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use aevum_core::{
    ExecutionPlan, NodeDefinition, NodeRegistry, Project, validate_project_with_registry,
};

use crate::{KernelError, KernelExecutor, KernelKey, KernelRegistry};

/// A validated execution plan bound to immutable kernel instances and parameter snapshots.
pub struct BoundExecutionPlan {
    plan: ExecutionPlan,
    executors: BTreeMap<String, Arc<KernelExecutor>>,
}

impl BoundExecutionPlan {
    pub fn plan(&self) -> &ExecutionPlan {
        &self.plan
    }

    pub fn executor(&self, node_id: &str) -> Option<&Arc<KernelExecutor>> {
        self.executors.get(node_id)
    }
}

/// Resolves every planned node to an exact backend implementation and captures its parameters.
///
/// The project is validated again at this boundary so callers cannot bind a stale or invalid
/// project graph. The resulting executors own immutable parameter snapshots and do not consult
/// the project during later execution.
pub fn bind_execution_plan(
    plan: ExecutionPlan,
    project: &Project,
    node_registry: &NodeRegistry,
    kernel_registry: &KernelRegistry,
    backend_id: &str,
    available_capabilities: &HashMap<String, u32>,
) -> Result<BoundExecutionPlan, KernelError> {
    let validation =
        validate_project_with_registry(project, node_registry, available_capabilities);
    if !validation.valid {
        let detail = validation
            .issues
            .first()
            .map(|issue| format!("{} at {}: {}", issue.code, issue.path, issue.message))
            .unwrap_or_else(|| "Project validation failed without a diagnostic.".to_owned());
        return Err(KernelError::new(
            "execution_binding_project_invalid",
            detail,
        ));
    }

    if project.timebase != plan.timebase {
        return Err(KernelError::new(
            "execution_plan_project_mismatch",
            "The execution plan timebase does not match the project being bound.",
        ));
    }
    if project.graph.nodes.len() != plan.nodes.len() {
        return Err(KernelError::new(
            "execution_plan_project_mismatch",
            "The execution plan node set does not match the project being bound.",
        ));
    }

    let mut project_nodes = HashMap::with_capacity(project.graph.nodes.len());
    for node in &project.graph.nodes {
        project_nodes.insert(node.id.as_str(), node);
    }

    let mut project_connections = project.graph.connections.clone();
    project_connections.sort_by(|left, right| {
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
    let mut project_outputs = project.graph.outputs.clone();
    project_outputs.sort_by(|left, right| left.id.cmp(&right.id));
    if project_connections != plan.connections || project_outputs != plan.outputs {
        return Err(KernelError::new(
            "execution_plan_project_mismatch",
            "The execution plan topology or output endpoints do not match the project being bound.",
        ));
    }

    validate_plan_edge_order(&plan)?;

    let mut executors = BTreeMap::new();
    for planned in &plan.nodes {
        let Some(node) = project_nodes.get(planned.id.as_str()) else {
            return Err(binding_error(
                "execution_plan_project_mismatch",
                "The execution plan references a node absent from the project.",
                Some(&planned.id),
            ));
        };
        if node.kind != planned.kind || node.definition_version != planned.definition_version {
            return Err(binding_error(
                "execution_plan_project_mismatch",
                "The planned node kind or definition version does not match the project node.",
                Some(&planned.id),
            ));
        }

        let Some(definition) = node_registry.resolve(&planned.kind, planned.definition_version)
        else {
            return Err(binding_error(
                "execution_binding_node_definition_missing",
                "The planned node definition is not registered.",
                Some(&planned.id),
            ));
        };
        if !planned_node_matches_definition(planned, definition) {
            return Err(binding_error(
                "execution_plan_definition_mismatch",
                "The planned node semantics or resource requirements do not match its registered definition.",
                Some(&planned.id),
            ));
        }

        let key = KernelKey {
            node_kind: planned.kind.clone(),
            node_definition_version: planned.definition_version,
        };
        let factory = kernel_registry
            .resolve(&key, backend_id, available_capabilities)
            .map_err(|error| binding_error(error.code, error.message, Some(&planned.id)))?;
        let executor = KernelExecutor::new(
            factory,
            Arc::new(definition.clone()),
            &planned.id,
            Arc::new(node.parameters.clone()),
        )
        .map_err(|mut error| {
            error.node_id = Some(planned.id.clone());
            error
        })?;
        if executors
            .insert(planned.id.clone(), Arc::new(executor))
            .is_some()
        {
            return Err(binding_error(
                "invalid_execution_plan_order",
                "The execution plan contains duplicate node identifiers.",
                Some(&planned.id),
            ));
        }
    }

    Ok(BoundExecutionPlan { plan, executors })
}

fn planned_node_matches_definition(
    planned: &aevum_core::PlannedNode,
    definition: &NodeDefinition,
) -> bool {
    planned.execution == definition.normalized_execution()
        && planned.temporal_window == definition.temporal_window()
        && planned.capabilities == definition.capabilities
        && planned.resources == definition.resources
}

fn validate_plan_edge_order(plan: &ExecutionPlan) -> Result<(), KernelError> {
    let mut indices = HashMap::with_capacity(plan.nodes.len());
    for (index, node) in plan.nodes.iter().enumerate() {
        if node.execution_index != index || indices.insert(node.id.as_str(), index).is_some() {
            return Err(binding_error(
                "invalid_execution_plan_order",
                "Planned node identifiers must be unique and execution indices must match their order.",
                Some(&node.id),
            ));
        }
    }
    for connection in &plan.connections {
        let Some(&source) = indices.get(connection.from_node.as_str()) else {
            return Err(KernelError::new(
                "invalid_execution_plan_connection",
                "A planned connection references an unknown source node.",
            ));
        };
        let Some(&target) = indices.get(connection.to_node.as_str()) else {
            return Err(KernelError::new(
                "invalid_execution_plan_connection",
                "A planned connection references an unknown target node.",
            ));
        };
        if source >= target {
            return Err(KernelError::new(
                "invalid_execution_plan_order",
                "Planned connections must point from an earlier node to a later node.",
            ));
        }
    }
    Ok(())
}

fn binding_error(
    code: &'static str,
    message: impl Into<String>,
    node_id: Option<&str>,
) -> KernelError {
    let mut error = KernelError::new(code, message);
    error.node_id = node_id.map(str::to_owned);
    error
}
