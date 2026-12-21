use std::collections::{BTreeMap, HashMap};

use aevum_core::{
    ExecutionSemantics, InputPort, NodeDefinition, NodeExample, NodeMetadata, NodeRegistry,
    Output, OutputPort, PortCardinality, PortMetadata, PortType, Project, ResourceRequirements,
    plan_project,
};

fn definition(kind: &str, inputs: Vec<InputPort>, outputs: Vec<OutputPort>) -> NodeDefinition {
    let input_metadata = inputs
        .iter()
        .map(|port| {
            (
                port.id.clone(),
                PortMetadata {
                    description: format!("Input '{}' for topology testing.", port.id),
                    semantic: "Image data input.".to_owned(),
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
                    description: format!("Output '{}' for topology testing.", port.id),
                    semantic: "Image data output.".to_owned(),
                    unit: None,
                },
            )
        })
        .collect();
    NodeDefinition {
        kind: kind.to_owned(),
        version: 1,
        inputs,
        outputs,
        parameters_schema: serde_json::json!({"type": "object"}),
        metadata: NodeMetadata {
                metadata_version: 1,
            summary: format!("Test operation '{kind}'."),
            description: "A test operation used to verify graph topology preservation.".to_owned(),
            domain: "test.utility".to_owned(),
            tags: vec!["test".to_owned()],
            parameters: BTreeMap::new(),
            inputs: input_metadata,
            outputs: output_metadata,
            examples: vec![NodeExample {
                id: "basic".to_owned(),
                title: "Basic topology node".to_owned(),
                description: "A node with no parameters.".to_owned(),
                parameters: BTreeMap::new(),
            }],
            limitations: vec!["This definition is used only by topology tests.".to_owned()],
        },
        execution: ExecutionSemantics::Stateless,
        temporal_window: Default::default(),
        capabilities: Vec::new(),
        resources: ResourceRequirements {
            cpu_threads: 0,
            memory_bytes: 0,
            gpu_memory_bytes: 0,
            gpu_required: false,
        },
    }
}

fn project() -> (Project, NodeRegistry) {
    let mut registry = NodeRegistry::new();
    registry
        .register(definition(
            "test.source",
            Vec::new(),
            vec![OutputPort {
                id: "out".to_owned(),
                data_type: PortType::Image,
            }],
        ))
        .unwrap();
    registry
        .register(definition(
            "test.merge",
            vec![InputPort {
                id: "in".to_owned(),
                data_type: PortType::Image,
                cardinality: PortCardinality::Many,
            }],
            vec![OutputPort {
                id: "out".to_owned(),
                data_type: PortType::Image,
            }],
        ))
        .unwrap();

    let project = serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "id": "topology-test",
        "timebase": {"numerator": 30, "denominator": 1},
        "graph": {
            "nodes": [
                {"id": "source-b", "kind": "test.source", "definition_version": 1, "parameters": {}},
                {"id": "merge", "kind": "test.merge", "definition_version": 1, "parameters": {}},
                {"id": "source-a", "kind": "test.source", "definition_version": 1, "parameters": {}}
            ],
            "connections": [
                {"from_node": "source-b", "from_port": "out", "to_node": "merge", "to_port": "in"},
                {"from_node": "source-a", "from_port": "out", "to_node": "merge", "to_port": "in"}
            ],
            "outputs": [
                {"id": "z-result", "node": "merge", "port": "out"},
                {"id": "a-result", "node": "merge", "port": "out"}
            ]
        }
    }))
    .unwrap();

    (project, registry)
}

#[test]
fn execution_plan_preserves_and_deterministically_orders_graph_topology() {
    let (project, registry) = project();
    let report = plan_project(&project, &registry, &HashMap::new());
    assert!(report.valid, "{:?}", report.issues);
    let plan = report.plan.unwrap();

    assert_eq!(
        plan.connections
            .iter()
            .map(|connection| connection.from_node.as_str())
            .collect::<Vec<_>>(),
        vec!["source-a", "source-b"]
    );
    assert_eq!(
        plan.outputs
            .iter()
            .map(|output| output.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a-result", "z-result"]
    );
    assert_eq!(plan.connections[0].to_node, "merge");
    assert_eq!(plan.connections[0].to_port, "in");
    assert_eq!(
        plan.outputs[0],
        Output {
            id: "a-result".to_owned(),
            node: "merge".to_owned(),
            port: "out".to_owned(),
        }
    );
}

#[test]
fn topology_order_does_not_depend_on_project_connection_or_output_order() {
    let (mut project, registry) = project();
    let first = plan_project(&project, &registry, &HashMap::new())
        .plan
        .unwrap();

    project.graph.connections.reverse();
    project.graph.outputs.reverse();
    let second = plan_project(&project, &registry, &HashMap::new())
        .plan
        .unwrap();

    assert_eq!(first.connections, second.connections);
    assert_eq!(first.outputs, second.outputs);
}
