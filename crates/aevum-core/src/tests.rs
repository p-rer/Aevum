use std::collections::HashMap;

use crate::{
    CapabilityRequirement, ExecutionSemantics, InputPort, NodeDefinition, NodeRegistry, OutputPort,
    PortCardinality, PortType, Project, ResourceRequirements, StateScope, plan_project,
    validate_project, validate_project_with_registry,
};

fn project() -> Project {
    serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "id": "project-1",
        "timebase": { "numerator": 30, "denominator": 1 },
        "graph": {
            "nodes": [
                { "id": "source", "kind": "media.source", "definition_version": 1, "parameters": {"uri": "input.mov"} },
                { "id": "transform", "kind": "image.transform", "definition_version": 1, "parameters": {"scale": 2.0} }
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

fn definition(
    kind: &str,
    inputs: Vec<InputPort>,
    outputs: Vec<OutputPort>,
    schema: serde_json::Value,
) -> NodeDefinition {
    NodeDefinition {
        kind: kind.to_owned(),
        version: 1,
        inputs,
        outputs,
        parameters_schema: schema,
        execution: ExecutionSemantics::Stateful {
            scope: StateScope::PerNode,
        },
        temporal_window: crate::TemporalWindow::default(),
        capabilities: vec![CapabilityRequirement {
            id: "cpu.image".to_owned(),
            version: 1,
            optional: false,
        }],
        resources: ResourceRequirements {
            cpu_threads: 2,
            memory_bytes: 1024,
            gpu_memory_bytes: 0,
            gpu_required: false,
        },
    }
}

fn registry() -> NodeRegistry {
    let mut registry = NodeRegistry::new();
    registry
        .register(definition(
            "media.source",
            vec![],
            vec![OutputPort {
                id: "image".to_owned(),
                data_type: PortType::Image,
            }],
            serde_json::json!({
                "type": "object",
                "required": ["uri"],
                "properties": { "uri": { "type": "string" } },
                "additionalProperties": false
            }),
        ))
        .unwrap();
    registry
        .register(definition(
            "image.transform",
            vec![InputPort {
                id: "image".to_owned(),
                data_type: PortType::Image,
                cardinality: PortCardinality::One,
            }],
            vec![OutputPort {
                id: "image".to_owned(),
                data_type: PortType::Image,
            }],
            serde_json::json!({
                "type": "object",
                "required": ["scale"],
                "properties": { "scale": { "type": "number", "exclusiveMinimum": 0 } },
                "additionalProperties": false
            }),
        ))
        .unwrap();
    registry
}

#[test]
fn accepts_a_valid_acyclic_project() {
    let report = validate_project(&project());
    assert!(report.valid, "{:?}", report.issues);
    assert!(report.issues.is_empty());
}

#[test]
fn rejects_duplicate_node_ids() {
    let mut value = project();
    value.graph.nodes.push(value.graph.nodes[0].clone());
    let report = validate_project(&value);
    assert!(!report.valid);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "duplicate_node_id")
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

#[test]
fn validates_ports_parameters_and_capabilities() {
    let value = project();
    let available = HashMap::from([("cpu.image".to_owned(), 1)]);
    let report = validate_project_with_registry(&value, &registry(), &available);
    assert!(report.valid, "{:?}", report.issues);
}

#[test]
fn rejects_incompatible_port_types() {
    let mut value = project();
    let mut registry = registry();
    let mut source = definition(
        "media.audio_source",
        vec![],
        vec![OutputPort {
            id: "audio".to_owned(),
            data_type: PortType::Audio,
        }],
        serde_json::json!({"type":"object"}),
    );
    source.capabilities.clear();
    registry.register(source).unwrap();
    value.graph.nodes[0].kind = "media.audio_source".to_owned();
    value.graph.connections[0].from_port = "audio".to_owned();
    let available = HashMap::from([("cpu.image".to_owned(), 1)]);
    let report = validate_project_with_registry(&value, &registry, &available);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "incompatible_port_types")
    );
}

#[test]
fn rejects_invalid_parameters_and_missing_capabilities() {
    let mut value = project();
    value.graph.nodes[1]
        .parameters
        .insert("scale".to_owned(), serde_json::json!(-1.0));
    let available = HashMap::new();
    let report = validate_project_with_registry(&value, &registry(), &available);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "invalid_node_parameters")
    );
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "missing_capability")
    );
}

#[test]
fn reports_unknown_kinds_and_definition_versions() {
    let mut value = project();
    value.graph.nodes[0].kind = "unknown.source".to_owned();
    value.graph.nodes[1].definition_version = 2;
    let report = validate_project_with_registry(&value, &registry(), &HashMap::new());
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "unknown_node_kind")
    );
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "node_definition_version_mismatch")
    );
}

#[test]
fn rejects_multiple_connections_to_optional_single_input() {
    let mut value = project();
    value.graph.nodes.push(
        serde_json::from_value(serde_json::json!({
            "id": "second_source",
            "kind": "media.source",
            "definition_version": 1,
            "parameters": {"uri": "other.mov"}
        }))
        .unwrap(),
    );
    value.graph.connections.push(crate::Connection {
        from_node: "second_source".to_owned(),
        from_port: "image".to_owned(),
        to_node: "transform".to_owned(),
        to_port: "image".to_owned(),
    });
    let mut registry = registry();
    let mut transform = definition(
        "image.optional_transform",
        vec![InputPort {
            id: "image".to_owned(),
            data_type: PortType::Image,
            cardinality: PortCardinality::Optional,
        }],
        vec![OutputPort {
            id: "image".to_owned(),
            data_type: PortType::Image,
        }],
        serde_json::json!({"type":"object"}),
    );
    transform.capabilities.clear();
    registry.register(transform).unwrap();
    value.graph.nodes[1].kind = "image.optional_transform".to_owned();
    let report = validate_project_with_registry(&value, &registry, &HashMap::new());
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "input_cardinality_exceeded")
    );
}

#[test]
fn rejects_unconnected_required_inputs() {
    let mut value = project();
    value.graph.connections.clear();
    let available = HashMap::from([("cpu.image".to_owned(), 1)]);
    let report = validate_project_with_registry(&value, &registry(), &available);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "required_input_unconnected")
    );
}

#[test]
fn rejects_unknown_project_output_ports() {
    let mut value = project();
    value.graph.outputs[0].port = "missing".to_owned();
    let available = HashMap::from([("cpu.image".to_owned(), 1)]);
    let report = validate_project_with_registry(&value, &registry(), &available);
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.code == "unknown_graph_output_port")
    );
}

#[test]
fn rejects_invalid_registry_definitions() {
    let mut value = definition(
        "media.invalid",
        vec![],
        vec![],
        serde_json::json!({"type": "not-a-json-schema-type"}),
    );
    value.capabilities.clear();
    let mut registry = NodeRegistry::new();
    let error = registry.register(value).unwrap_err();
    assert_eq!(error.code, "invalid_parameter_schema");
}

#[test]
fn rejects_external_parameter_schema_references() {
    let definition = definition(
        "media.external_schema",
        vec![],
        vec![],
        serde_json::json!({
            "type": "object",
            "properties": {
                "value": { "$ref": "https://example.invalid/value.json" }
            }
        }),
    );
    let mut registry = NodeRegistry::new();
    let error = registry.register(definition).unwrap_err();
    assert_eq!(error.code, "external_parameter_schema_reference");
}

#[test]
fn creates_deterministic_topological_plans() {
    let mut value = project();
    value.graph.nodes.push(
        serde_json::from_value(serde_json::json!({
            "id": "aux",
            "kind": "media.source",
            "definition_version": 1,
            "parameters": {"uri": "auxiliary.mov"}
        }))
        .unwrap(),
    );
    value.graph.outputs.push(crate::Output {
        id: "auxiliary".to_owned(),
        node: "aux".to_owned(),
        port: "image".to_owned(),
    });
    value.graph.nodes.reverse();
    let available = HashMap::from([("cpu.image".to_owned(), 1)]);
    let first = plan_project(&value, &registry(), &available);
    let second = plan_project(&value, &registry(), &available);
    assert!(first.valid, "{:?}", first.issues);
    assert_eq!(first, second);
    let plan = first.plan.unwrap();
    assert_eq!(
        plan.timebase,
        crate::Rational {
            numerator: 30,
            denominator: 1
        }
    );
    assert_eq!(plan.nodes[0].id, "aux");
    assert_eq!(plan.nodes[1].id, "source");
    assert_eq!(plan.nodes[2].id, "transform");
    assert_eq!(
        plan.nodes[0].execution,
        ExecutionSemantics::Stateful {
            scope: StateScope::PerNode
        }
    );
    assert_eq!(plan.nodes[0].capabilities.len(), 1);
    assert_eq!(
        plan.nodes[0].temporal_window,
        crate::TemporalWindow::default()
    );
    assert_eq!(plan.estimated_cpu_threads, 6);
    assert_eq!(plan.estimated_memory_bytes, 3072);
}

#[test]
fn does_not_plan_when_validation_fails() {
    let mut value = project();
    value.graph.nodes[1]
        .parameters
        .insert("scale".to_owned(), serde_json::json!(0));
    let available = HashMap::from([("cpu.image".to_owned(), 1)]);
    let report = plan_project(&value, &registry(), &available);
    assert!(!report.valid);
    assert!(report.plan.is_none());
}

#[test]
fn represents_stateful_temporal_nodes_orthogonally_in_the_plan() {
    let mut definition = definition(
        "video.temporal_denoise",
        vec![],
        vec![OutputPort {
            id: "image".to_owned(),
            data_type: PortType::Image,
        }],
        serde_json::json!({"type": "object"}),
    );
    definition.temporal_window = crate::TemporalWindow {
        lookback_ticks: 12,
        lookahead_ticks: 6,
    };
    let mut registry = NodeRegistry::new();
    registry.register(definition).unwrap();

    let mut value = project();
    value.graph.nodes = vec![
        serde_json::from_value(serde_json::json!({
            "id": "denoise",
            "kind": "video.temporal_denoise",
            "definition_version": 1,
            "parameters": {}
        }))
        .unwrap(),
    ];
    value.graph.connections.clear();
    value.graph.outputs = vec![crate::Output {
        id: "result".to_owned(),
        node: "denoise".to_owned(),
        port: "image".to_owned(),
    }];

    let report = plan_project(
        &value,
        &registry,
        &HashMap::from([("cpu.image".to_owned(), 1)]),
    );
    assert!(report.valid, "{:?}", report.issues);
    let planned = &report.plan.unwrap().nodes[0];
    assert_eq!(
        planned.execution,
        ExecutionSemantics::Stateful {
            scope: StateScope::PerNode
        }
    );
    assert_eq!(
        planned.temporal_window,
        crate::TemporalWindow {
            lookback_ticks: 12,
            lookahead_ticks: 6
        }
    );
}

#[test]
fn normalizes_legacy_temporal_execution_semantics() {
    let mut definition = definition(
        "video.legacy_temporal",
        vec![],
        vec![OutputPort {
            id: "image".to_owned(),
            data_type: PortType::Image,
        }],
        serde_json::json!({"type": "object"}),
    );
    definition.execution = ExecutionSemantics::Temporal {
        lookback_ticks: 8,
        lookahead_ticks: 4,
    };
    let mut registry = NodeRegistry::new();
    registry.register(definition.clone()).unwrap();
    assert_eq!(
        registry
            .resolve("video.legacy_temporal", 1)
            .unwrap()
            .temporal_window(),
        crate::TemporalWindow {
            lookback_ticks: 8,
            lookahead_ticks: 4
        }
    );

    assert_eq!(
        registry
            .resolve("video.legacy_temporal", 1)
            .unwrap()
            .normalized_execution(),
        ExecutionSemantics::Stateless
    );

    let mut value = project();
    value.graph.nodes = vec![
        serde_json::from_value(serde_json::json!({
            "id": "legacy",
            "kind": "video.legacy_temporal",
            "definition_version": 1,
            "parameters": {}
        }))
        .unwrap(),
    ];
    value.graph.connections.clear();
    value.graph.outputs = vec![crate::Output {
        id: "result".to_owned(),
        node: "legacy".to_owned(),
        port: "image".to_owned(),
    }];
    let report = plan_project(
        &value,
        &registry,
        &HashMap::from([("cpu.image".to_owned(), 1)]),
    );
    assert!(report.valid, "{:?}", report.issues);
    let planned = &report.plan.unwrap().nodes[0];
    assert_eq!(planned.execution, ExecutionSemantics::Stateless);
    assert_eq!(
        planned.temporal_window,
        crate::TemporalWindow {
            lookback_ticks: 8,
            lookahead_ticks: 4
        }
    );

    definition.temporal_window.lookback_ticks = 1;
    let error = NodeRegistry::new().register(definition).unwrap_err();
    assert_eq!(error.code, "conflicting_temporal_window");
}

#[test]
fn accepts_request_scoped_state() {
    let mut definition = definition(
        "image.request_state",
        vec![],
        vec![],
        serde_json::json!({"type": "object"}),
    );
    definition.execution = ExecutionSemantics::Stateful {
        scope: StateScope::PerRequest,
    };
    let mut registry = NodeRegistry::new();
    registry.register(definition).unwrap();
    assert_eq!(
        registry
            .resolve("image.request_state", 1)
            .unwrap()
            .state_scope(),
        Some(&StateScope::PerRequest)
    );
}

#[test]
fn discovers_nodes_by_semantic_and_execution_contract() {
    let registry = registry();
    let matches = registry.discover(&NodeDiscoveryFilter {
        query: Some("transform".to_owned()),
        domain: Some("test.utility".to_owned()),
        tag: Some("test".to_owned()),
        capability: Some("cpu.image".to_owned()),
        input_type: Some(PortType::Image),
        output_type: Some(PortType::Image),
        execution_kind: Some(NodeExecutionKind::Stateful),
        state_scope: Some(StateScope::PerNode),
        has_temporal_window: Some(false),
    });

    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].kind, "image.transform");
    assert_eq!(
        registry.inspect("image.transform", 1).unwrap().kind,
        "image.transform"
    );
    assert!(registry.inspect("image.transform", 2).is_none());
}

#[test]
fn rejects_legacy_definitions_without_semantic_metadata() {
    let mut definition = definition(
        "image.legacy_metadata",
        vec![],
        vec![],
        serde_json::json!({"type": "object"}),
    );
    definition.metadata = NodeMetadata::default();

    let error = NodeRegistry::new().register(definition).unwrap_err();
    assert_eq!(error.code, "missing_node_metadata");
}

#[test]
fn rejects_incomplete_node_port_metadata() {
    let mut definition = definition(
        "image.metadata_test",
        vec![InputPort {
            id: "image".to_owned(),
            data_type: PortType::Image,
            cardinality: PortCardinality::One,
        }],
        vec![],
        serde_json::json!({"type": "object"}),
    );
    definition.metadata.inputs.clear();

    let error = NodeRegistry::new().register(definition).unwrap_err();
    assert_eq!(error.code, "incomplete_node_port_metadata");
}

#[test]
fn rejects_examples_that_violate_the_parameter_schema() {
    let mut definition = definition(
        "image.example_test",
        vec![],
        vec![],
        serde_json::json!({
            "type": "object",
            "required": ["scale"],
            "properties": {
                "scale": {"type": "number", "exclusiveMinimum": 0}
            },
            "additionalProperties": false
        }),
    );
    definition.metadata.examples[0]
        .parameters
        .insert("scale".to_owned(), serde_json::json!(0));

    let error = NodeRegistry::new().register(definition).unwrap_err();
    assert_eq!(error.code, "invalid_node_example");
}
