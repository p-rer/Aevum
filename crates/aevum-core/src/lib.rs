mod edit;
mod planner;
mod project;
mod registry;
mod validation;

pub use edit::{
    ProjectEditError, ProjectEditLimits, ProjectEditOperation, ProjectEditTransaction,
    apply_project_edit_transaction,
};
pub use planner::{ExecutionPlan, PlannedNode, PlanningReport, plan_project};
pub use project::{Connection, Graph, Node, Output, Project, Rational, TimeRange};
pub use registry::{
    CapabilityRequirement, ExecutionSemantics, InputPort, NodeDefinition, NodeDiscoveryFilter,
    NodeExample, NodeExecutionKind, NodeMetadata, NodeRegistry, OutputPort, ParameterMetadata,
    PortCardinality, PortMetadata, PortType, RegistryError, ResourceRequirements, StateScope,
    TemporalWindow,
};
pub use validation::{
    ValidationIssue, ValidationReport, validate_node_parameters, validate_project,
    validate_project_with_registry,
};

pub const PROJECT_FORMAT_VERSION: u32 = 1;
pub const PROJECT_EDIT_TRANSACTION_VERSION: u32 = 1;

#[cfg(test)]
mod tests;
