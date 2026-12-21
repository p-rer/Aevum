use crate::{Project, validate_project};

fn project() -> Project {
    serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "id": "project-1",
        "timebase": { "numerator": 30, "denominator": 1 },
        "graph": {
            "nodes": [
                { "id": "source", "kind": "media.source" },
                { "id": "transform", "kind": "image.transform" }
            ],
            "connections": [
                { "from_node": "source", "from_port": "image", "to_node": "transform", "to_port": "image" }
            ],
            "outputs": [
                { "id": "main", "node": "transform", "port": "image" }
            ]
        }
    }))
    .unwrap()
}

#[test]
fn accepts_a_valid_acyclic_project() {
    let report = validate_project(&project());
    assert!(report.valid, "{:?}", report.issues);
    assert!(report.issues.is_empty());
}

#[test]
fn rejects_duplicate_node_ids_without_rebinding_references() {
    let mut value = project();
    value.graph.nodes.push(value.graph.nodes[0].clone());
    value.graph.connections[0].to_node = "source".to_owned();

    let report = validate_project(&value);

    assert!(!report.valid);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "duplicate_node_id")
    );
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "graph_cycle")
    );
}

#[test]
fn reports_both_unknown_connection_endpoints() {
    let mut value = project();
    value.graph.connections[0].from_node = "missing-source".to_owned();
    value.graph.connections[0].to_node = "missing-target".to_owned();

    let report = validate_project(&value);

    assert!(!report.valid);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "unknown_source_node")
    );
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "unknown_target_node")
    );
}

#[test]
fn rejects_cycles() {
    let mut value = project();
    value.graph.connections.push(crate::Connection {
        from_node: "transform".to_owned(),
        from_port: "image".to_owned(),
        to_node: "source".to_owned(),
        to_port: "image".to_owned(),
    });
    let report = validate_project(&value);
    assert!(!report.valid);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "graph_cycle")
    );
}

#[test]
fn rejects_non_positive_timebase() {
    let mut value = project();
    value.timebase.denominator = 0;
    let report = validate_project(&value);
    assert!(!report.valid);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "invalid_timebase")
    );
}

#[test]
fn rejects_unsupported_project_versions() {
    let mut value = project();
    value.format_version = 2;
    let report = validate_project(&value);
    assert!(!report.valid);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "unsupported_format_version")
    );
}
