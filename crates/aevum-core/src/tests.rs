use std::{collections::HashMap, num::NonZeroUsize};

use crate::{
    CapabilityRequirement, Connection, ExecutionSemantics, InputPort, Node, NodeDefinition,
    NodeDiscoveryFilter, NodeExample, NodeExecutionKind, NodeMetadata, NodeRegistry, Output,
    OutputPort, ParameterMetadata, PortCardinality, PortMetadata, PortType, Project,
    ProjectEditError, ProjectEditLimits, ProjectEditOperation, ProjectEditTransaction, Rational,
    ResourceRequirements, StateScope, apply_project_edit_transaction, plan_project,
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
    let parameters = schema
        .get("properties")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flat_map(|properties| properties.keys())
        .map(|key| {
            (
                key.clone(),
                ParameterMetadata {
                    description: format!("Test parameter '{key}'."),
                    unit: None,
                    notes: Vec::new(),
                },
            )
        })
        .collect();
    let input_metadata = inputs
        .iter()
        .map(|port| {
            (
                port.id.clone(),
                PortMetadata {
                    description: format!("Input '{}' for test execution.", port.id),
                    semantic: "Test input value.".to_owned(),
                    unit: None,
                },
            )
        })
        .collect();
    let output_metadata = outputs
        .iter()
        .map(|port| {
            (
                port.id.clone(),
                PortMetadata {
                    description: format!("Output '{}' from test execution.", port.id),
                    semantic: "Test output value.".to_owned(),
                    unit: None,
                },
            )
        })
        .collect();
    let example_parameters = schema
        .get("properties")
        .and_then(serde_json::Value::as_object)
        .into_iter()
        .flat_map(|properties| properties.iter())
        .map(|(key, property)| {
            let value = match property.get("type").and_then(serde_json::Value::as_str) {
                Some("string") => serde_json::json!("example"),
                Some("integer" | "number") => serde_json::json!(1),
                Some("boolean") => serde_json::json!(true),
                Some("array") => serde_json::json!([]),
                Some("object") => serde_json::json!({}),
                _ => serde_json::Value::Null,
            };
            (key.clone(), value)
        })
        .collect();
    NodeDefinition {
        kind: kind.to_owned(),
        version: 1,
        inputs,
        outputs,
        parameters_schema: schema,
        metadata: NodeMetadata {
            metadata_version: 1,
            summary: format!("Test operation '{kind}'."),
            description: "A test node used to exercise graph validation and planning.".to_owned(),
            domain: "test.utility".to_owned(),
            tags: vec!["test".to_owned()],
            parameters,
            inputs: input_metadata,
            outputs: output_metadata,
            examples: vec![NodeExample {
                id: "basic".to_owned(),
                title: "Basic test configuration".to_owned(),
                description: "A valid configuration for contract tests.".to_owned(),
                parameters: example_parameters,
            }],
            limitations: vec!["This definition is used only by tests.".to_owned()],
        },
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
fn rejects_unsupported_node_metadata_schema_versions() {
    let mut definition = definition(
        "image.metadata_version_test",
        vec![],
        vec![],
        serde_json::json!({"type": "object"}),
    );
    definition.metadata.metadata_version = 2;

    let error = NodeRegistry::new().register(definition).unwrap_err();
    assert_eq!(error.code, "unsupported_node_metadata_version");
}

#[test]
fn rejects_incomplete_node_parameter_metadata() {
    let mut definition = definition(
        "image.parameter_metadata_test",
        vec![],
        vec![],
        serde_json::json!({
            "type": "object",
            "properties": {"scale": {"type": "number"}},
            "additionalProperties": false
        }),
    );
    definition.metadata.parameters.clear();

    let error = NodeRegistry::new().register(definition).unwrap_err();
    assert_eq!(error.code, "incomplete_node_parameter_metadata");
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

fn available_capabilities() -> HashMap<String, u32> {
    HashMap::from([("cpu.image".to_owned(), 1)])
}

fn edit_node(id: &str, kind: &str, parameters: serde_json::Value) -> Node {
    serde_json::from_value(serde_json::json!({
        "id": id,
        "kind": kind,
        "definition_version": 1,
        "parameters": parameters
    }))
    .unwrap()
}

#[test]
fn empty_project_can_be_authored_with_one_atomic_transaction() {
    let registry = registry();
    let original = Project::new(
        "draft",
        Rational {
            numerator: 30,
            denominator: 1,
        },
    );
    let transaction = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![
            ProjectEditOperation::SetProjectId {
                id: "media-project".to_owned(),
            },
            ProjectEditOperation::SetTimebase {
                timebase: Rational {
                    numerator: 30_000,
                    denominator: 1_001,
                },
            },
            ProjectEditOperation::AddNode {
                node: edit_node(
                    "transform",
                    "image.transform",
                    serde_json::json!({"scale": 2.0}),
                ),
            },
            ProjectEditOperation::AddNode {
                node: edit_node(
                    "source",
                    "media.source",
                    serde_json::json!({"uri": "input.mov"}),
                ),
            },
            ProjectEditOperation::Connect {
                connection: Connection {
                    from_node: "source".to_owned(),
                    from_port: "image".to_owned(),
                    to_node: "transform".to_owned(),
                    to_port: "image".to_owned(),
                },
            },
            ProjectEditOperation::AddOutput {
                output: Output {
                    id: "main".to_owned(),
                    node: "transform".to_owned(),
                    port: "image".to_owned(),
                },
            },
        ],
    };

    let result = apply_project_edit_transaction(
        &original,
        &transaction,
        &registry,
        &available_capabilities(),
        ProjectEditLimits::default(),
    )
    .unwrap();

    assert_eq!(original.graph.nodes.len(), 0);
    assert_eq!(result.format_version, crate::PROJECT_FORMAT_VERSION);
    assert_eq!(result.id, "media-project");
    assert_eq!(
        result.timebase,
        Rational {
            numerator: 30_000,
            denominator: 1_001
        }
    );
    assert_eq!(
        result
            .graph
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>(),
        vec!["transform", "source"]
    );
    assert_eq!(result.graph.connections.len(), 1);
    assert_eq!(result.graph.outputs.len(), 1);
    assert!(validate_project_with_registry(&result, &registry, &available_capabilities()).valid);
}

#[test]
fn node_and_output_updates_preserve_stable_ids_and_explicit_parameter_semantics() {
    let mut registry = registry();
    let mut source_v2 = definition(
        "media.source",
        vec![],
        vec![OutputPort {
            id: "image".to_owned(),
            data_type: PortType::Image,
        }],
        serde_json::json!({
            "type": "object",
            "required": ["uri"],
            "properties": {
                "uri": { "type": "string" },
                "label": { "type": "string" }
            },
            "additionalProperties": false
        }),
    );
    source_v2.version = 2;
    registry.register(source_v2).unwrap();

    let original = project();
    let transaction = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![
            ProjectEditOperation::UpdateNodeDefinition {
                node_id: "source".to_owned(),
                kind: "media.source".to_owned(),
                definition_version: 2,
            },
            ProjectEditOperation::SetNodeParameter {
                node_id: "source".to_owned(),
                parameter: "label".to_owned(),
                value: serde_json::json!("main source"),
            },
            ProjectEditOperation::RemoveNodeParameter {
                node_id: "source".to_owned(),
                parameter: "label".to_owned(),
            },
            ProjectEditOperation::ReplaceNodeParameters {
                node_id: "transform".to_owned(),
                parameters: serde_json::from_value(serde_json::json!({"scale": 3.0})).unwrap(),
            },
            ProjectEditOperation::SetNodeParameter {
                node_id: "transform".to_owned(),
                parameter: "scale".to_owned(),
                value: serde_json::json!(4.0),
            },
            ProjectEditOperation::AddOutput {
                output: Output {
                    id: "preview".to_owned(),
                    node: "source".to_owned(),
                    port: "image".to_owned(),
                },
            },
            ProjectEditOperation::RemoveOutput {
                output_id: "preview".to_owned(),
            },
            ProjectEditOperation::UpdateOutput {
                output_id: "main".to_owned(),
                node: "source".to_owned(),
                port: "image".to_owned(),
            },
        ],
    };

    let result = apply_project_edit_transaction(
        &original,
        &transaction,
        &registry,
        &available_capabilities(),
        ProjectEditLimits::default(),
    )
    .unwrap();

    let source = result
        .graph
        .nodes
        .iter()
        .find(|node| node.id == "source")
        .unwrap();
    let transform = result
        .graph
        .nodes
        .iter()
        .find(|node| node.id == "transform")
        .unwrap();
    assert_eq!(source.id, "source");
    assert_eq!(source.definition_version, 2);
    assert!(!source.parameters.contains_key("label"));
    assert_eq!(transform.id, "transform");
    assert_eq!(transform.parameters["scale"], serde_json::json!(4.0));
    assert_eq!(result.graph.outputs.len(), 1);
    assert_eq!(result.graph.outputs[0].id, "main");
    assert_eq!(result.graph.outputs[0].node, "source");
    assert_eq!(original.graph.outputs[0].node, "transform");
}

#[test]
fn node_removal_requires_explicit_disconnection_and_output_removal() {
    let original = project();
    let registry = registry();
    let referenced = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![ProjectEditOperation::RemoveNode {
            node_id: "transform".to_owned(),
        }],
    };
    let error = apply_project_edit_transaction(
        &original,
        &referenced,
        &registry,
        &available_capabilities(),
        ProjectEditLimits::default(),
    )
    .unwrap_err();
    assert_eq!(error.code, "node_still_referenced");
    assert_eq!(error.operation_index, Some(0));
    assert_eq!(error.path.as_deref(), Some("/graph/connections/0"));
    assert_eq!(original, project());

    let transaction = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![
            ProjectEditOperation::Disconnect {
                connection: Connection {
                    from_node: "source".to_owned(),
                    from_port: "image".to_owned(),
                    to_node: "transform".to_owned(),
                    to_port: "image".to_owned(),
                },
            },
            ProjectEditOperation::RemoveOutput {
                output_id: "main".to_owned(),
            },
            ProjectEditOperation::RemoveNode {
                node_id: "transform".to_owned(),
            },
        ],
    };
    let result = apply_project_edit_transaction(
        &original,
        &transaction,
        &registry,
        &available_capabilities(),
        ProjectEditLimits::default(),
    )
    .unwrap();
    assert_eq!(result.graph.nodes.len(), 1);
    assert_eq!(result.graph.nodes[0].id, "source");
    assert!(result.graph.connections.is_empty());
    assert!(result.graph.outputs.is_empty());
}

#[test]
fn operation_failures_are_indexed_and_leave_the_input_unchanged() {
    let original = project();
    let transaction = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![
            ProjectEditOperation::SetProjectId {
                id: "must-not-commit".to_owned(),
            },
            ProjectEditOperation::RemoveNode {
                node_id: "missing".to_owned(),
            },
        ],
    };
    let error = apply_project_edit_transaction(
        &original,
        &transaction,
        &registry(),
        &available_capabilities(),
        ProjectEditLimits::default(),
    )
    .unwrap_err();
    assert_eq!(error.code, "node_not_found");
    assert_eq!(error.operation_index, Some(1));
    assert_eq!(original.id, "project-1");
    assert_eq!(original, project());
}

#[test]
fn final_validation_failure_returns_all_issues_without_committing() {
    let original = project();
    let transaction = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![ProjectEditOperation::SetNodeParameter {
            node_id: "transform".to_owned(),
            parameter: "scale".to_owned(),
            value: serde_json::json!(0.0),
        }],
    };
    let error = apply_project_edit_transaction(
        &original,
        &transaction,
        &registry(),
        &HashMap::new(),
        ProjectEditLimits::default(),
    )
    .unwrap_err();
    assert_eq!(error.code, "project_edit_validation_failed");
    assert_eq!(error.operation_index, None);
    assert!(
        error
            .validation_issues
            .iter()
            .any(|issue| issue.code == "invalid_node_parameters")
    );
    assert!(
        error
            .validation_issues
            .iter()
            .any(|issue| issue.code == "missing_capability")
    );
    assert_eq!(original, project());
}

#[test]
fn duplicate_and_missing_targets_return_stable_operation_errors() {
    let original = project();
    let registry = registry();
    let operations = [
        (
            ProjectEditOperation::AddNode {
                node: edit_node(
                    "source",
                    "media.source",
                    serde_json::json!({"uri": "other.mov"}),
                ),
            },
            "node_id_conflict",
        ),
        (
            ProjectEditOperation::Connect {
                connection: Connection {
                    from_node: "missing".to_owned(),
                    from_port: "image".to_owned(),
                    to_node: "transform".to_owned(),
                    to_port: "image".to_owned(),
                },
            },
            "unknown_source_node",
        ),
        (
            ProjectEditOperation::Disconnect {
                connection: Connection {
                    from_node: "source".to_owned(),
                    from_port: "image".to_owned(),
                    to_node: "missing".to_owned(),
                    to_port: "image".to_owned(),
                },
            },
            "connection_not_found",
        ),
        (
            ProjectEditOperation::AddOutput {
                output: Output {
                    id: "main".to_owned(),
                    node: "source".to_owned(),
                    port: "image".to_owned(),
                },
            },
            "output_id_conflict",
        ),
        (
            ProjectEditOperation::AddOutput {
                output: Output {
                    id: "new".to_owned(),
                    node: "missing".to_owned(),
                    port: "image".to_owned(),
                },
            },
            "unknown_output_node",
        ),
        (
            ProjectEditOperation::UpdateOutput {
                output_id: "main".to_owned(),
                node: "missing".to_owned(),
                port: "image".to_owned(),
            },
            "unknown_output_node",
        ),
        (
            ProjectEditOperation::RemoveOutput {
                output_id: "missing".to_owned(),
            },
            "output_not_found",
        ),
        (
            ProjectEditOperation::RemoveNodeParameter {
                node_id: "source".to_owned(),
                parameter: "missing".to_owned(),
            },
            "node_parameter_not_found",
        ),
    ];

    for (operation, expected_code) in operations {
        let transaction = ProjectEditTransaction {
            transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
            operations: vec![operation],
        };
        let error = apply_project_edit_transaction(
            &original,
            &transaction,
            &registry,
            &available_capabilities(),
            ProjectEditLimits::default(),
        )
        .unwrap_err();
        assert_eq!(error.code, expected_code);
        assert_eq!(error.operation_index, Some(0));
        assert_eq!(original, project());
    }
}

#[test]
fn project_edit_transactions_enforce_limits_and_have_a_json_schema() {
    let original = project();
    let empty = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: Vec::new(),
    };
    assert_eq!(
        apply_project_edit_transaction(
            &original,
            &empty,
            &registry(),
            &available_capabilities(),
            ProjectEditLimits::default(),
        )
        .unwrap_err()
        .code,
        "empty_edit_transaction"
    );

    let transaction = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![
            ProjectEditOperation::SetProjectId {
                id: "one".to_owned(),
            },
            ProjectEditOperation::SetProjectId {
                id: "two".to_owned(),
            },
        ],
    };

    let mut unsupported = ProjectEditTransaction::new(vec![ProjectEditOperation::SetProjectId {
        id: "ignored".to_owned(),
    }]);
    unsupported.transaction_version = crate::PROJECT_EDIT_TRANSACTION_VERSION + 1;
    assert_eq!(
        apply_project_edit_transaction(
            &original,
            &unsupported,
            &registry(),
            &available_capabilities(),
            ProjectEditLimits::default(),
        )
        .unwrap_err()
        .code,
        "unsupported_edit_transaction_version"
    );
    let error = apply_project_edit_transaction(
        &original,
        &transaction,
        &registry(),
        &available_capabilities(),
        ProjectEditLimits {
            max_operations: NonZeroUsize::new(1).unwrap(),
        },
    )
    .unwrap_err();
    assert_eq!(error.code, "edit_operation_limit_exceeded");

    let serialized = serde_json::to_value(&transaction).unwrap();
    let decoded: ProjectEditTransaction = serde_json::from_value(serialized).unwrap();
    assert_eq!(decoded, transaction);
    let schema = schemars::schema_for!(ProjectEditTransaction);
    assert!(serde_json::to_value(schema).unwrap().is_object());
    let error_schema = schemars::schema_for!(ProjectEditError);
    assert!(serde_json::to_value(error_schema).unwrap().is_object());
}

#[test]
fn project_edit_final_validation_enforces_graph_semantics() {
    let mut registry = registry();
    registry
        .register(definition(
            "media.audio_source",
            vec![],
            vec![OutputPort {
                id: "audio".to_owned(),
                data_type: PortType::Audio,
            }],
            serde_json::json!({
                "type": "object",
                "additionalProperties": false
            }),
        ))
        .unwrap();

    let original = project();
    let transaction = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![
            ProjectEditOperation::AddNode {
                node: edit_node(
                    "second-source",
                    "media.source",
                    serde_json::json!({"uri": "second.mov"}),
                ),
            },
            ProjectEditOperation::AddNode {
                node: edit_node("audio-source", "media.audio_source", serde_json::json!({})),
            },
            ProjectEditOperation::Connect {
                connection: Connection {
                    from_node: "second-source".to_owned(),
                    from_port: "image".to_owned(),
                    to_node: "transform".to_owned(),
                    to_port: "image".to_owned(),
                },
            },
            ProjectEditOperation::Connect {
                connection: Connection {
                    from_node: "audio-source".to_owned(),
                    from_port: "audio".to_owned(),
                    to_node: "transform".to_owned(),
                    to_port: "image".to_owned(),
                },
            },
            ProjectEditOperation::Connect {
                connection: Connection {
                    from_node: "transform".to_owned(),
                    from_port: "image".to_owned(),
                    to_node: "source".to_owned(),
                    to_port: "image".to_owned(),
                },
            },
        ],
    };
    let error = apply_project_edit_transaction(
        &original,
        &transaction,
        &registry,
        &available_capabilities(),
        ProjectEditLimits::default(),
    )
    .unwrap_err();
    let codes = error
        .validation_issues
        .iter()
        .map(|issue| issue.code.as_str())
        .collect::<Vec<_>>();
    assert!(codes.contains(&"incompatible_port_types"));
    assert!(codes.contains(&"input_cardinality_exceeded"));
    assert!(codes.contains(&"unknown_input_port"));
    assert!(codes.contains(&"graph_cycle"));
    assert_eq!(original, project());

    let missing_required_input = ProjectEditTransaction {
        transaction_version: crate::PROJECT_EDIT_TRANSACTION_VERSION,
        operations: vec![ProjectEditOperation::Disconnect {
            connection: Connection {
                from_node: "source".to_owned(),
                from_port: "image".to_owned(),
                to_node: "transform".to_owned(),
                to_port: "image".to_owned(),
            },
        }],
    };
    let error = apply_project_edit_transaction(
        &original,
        &missing_required_input,
        &registry,
        &available_capabilities(),
        ProjectEditLimits::default(),
    )
    .unwrap_err();
    assert!(
        error
            .validation_issues
            .iter()
            .any(|issue| issue.code == "required_input_unconnected")
    );
}

#[test]
fn repeated_set_operations_are_idempotent() {
    let original = project();
    let transaction = ProjectEditTransaction::new(vec![
        ProjectEditOperation::SetProjectId {
            id: "project-1".to_owned(),
        },
        ProjectEditOperation::SetProjectId {
            id: "project-1".to_owned(),
        },
        ProjectEditOperation::SetNodeParameter {
            node_id: "transform".to_owned(),
            parameter: "scale".to_owned(),
            value: serde_json::json!(2.0),
        },
        ProjectEditOperation::SetNodeParameter {
            node_id: "transform".to_owned(),
            parameter: "scale".to_owned(),
            value: serde_json::json!(2.0),
        },
    ]);
    let result = apply_project_edit_transaction(
        &original,
        &transaction,
        &registry(),
        &available_capabilities(),
        ProjectEditLimits::default(),
    )
    .unwrap();
    assert_eq!(result, original);
}
