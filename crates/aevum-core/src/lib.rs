mod project;
mod validation;

pub use project::{Connection, Graph, Node, Output, Project, Rational, TimeRange};
pub use validation::{ValidationIssue, ValidationReport, validate_project};

pub const PROJECT_FORMAT_VERSION: u32 = 1;

#[cfg(test)]
mod tests;
