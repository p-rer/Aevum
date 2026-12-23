use std::{
    path::PathBuf,
    process::{Command as ProcessCommand, Output},
};

use serde_json::Value;

fn run(arguments: &[&str]) -> Output {
    ProcessCommand::new(env!("CARGO_BIN_EXE_aevum"))
        .args(arguments)
        .output()
        .expect("Aevum CLI process should start")
}

fn example(path: &str) -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples")
        .join(path)
        .to_string_lossy()
        .into_owned()
}

fn response(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).expect("CLI stdout should contain one JSON response")
}

#[test]
fn help_is_machine_readable() {
    let output = run(&["help"]);
    assert!(output.status.success());
    let value = response(&output);
    assert_eq!(value["protocol_version"], 1);
    assert!(value["ok"].as_bool().unwrap());
    let commands = value["result"]["commands"].as_array().unwrap();
    assert!(commands.len() >= 5);
    let session = commands
        .iter()
        .find(|command| command["name"] == "session")
        .expect("machine help should describe the session command");
    let arguments = session["arguments"].as_array().unwrap();
    for name in [
        "--max-process-in-flight",
        "--max-process-cpu-threads",
        "--max-process-memory-bytes",
        "--max-registered-executions",
    ] {
        assert!(
            arguments.iter().any(|argument| argument["name"] == name),
            "machine help is missing {name}"
        );
    }
    let argument = |name: &str| {
        arguments
            .iter()
            .find(|argument| argument["name"] == name)
            .expect("required session argument should be documented")
    };
    assert_eq!(
        argument("--max-process-in-flight")["default"],
        "logical CPU count, capped at 65535"
    );
    assert_eq!(
        argument("--max-process-cpu-threads")["default"],
        "logical CPU count, capped at 65535"
    );
    assert_eq!(
        argument("--max-process-memory-bytes")["default"],
        4_294_967_296u64
    );
    assert_eq!(
        argument("--max-registered-executions")["default"],
        64
    );
}

#[test]
fn version_is_machine_readable() {
    let output = run(&["version"]);
    assert!(output.status.success());
    let value = response(&output);
    assert_eq!(value["protocol_version"], 1);
    assert_eq!(value["result"]["name"], "aevum");
}

#[test]
fn invalid_invocations_return_structured_errors() {
    let output = run(&["not-a-command"]);
    assert_eq!(output.status.code(), Some(2));
    let value = response(&output);
    assert!(!value["ok"].as_bool().unwrap());
    assert_eq!(value["error"]["code"], "invalid_invocation");
}

#[test]
fn example_project_passes_structural_validation() {
    let project = example("minimal-project.json");
    let output = run(&["validate", &project]);
    assert!(output.status.success());
    let value = response(&output);
    assert!(value["ok"].as_bool().unwrap());
    assert!(value["result"]["valid"].as_bool().unwrap());
}

#[test]
fn node_discovery_lists_and_filters_semantic_contracts() {
    let registry = example("registry.json");
    let capabilities = example("capabilities.json");
    let output = run(&[
        "nodes",
        "list",
        "--registry",
        &registry,
        "--capabilities",
        &capabilities,
        "--domain",
        "media.video",
        "--capability",
        "video.transform",
        "--input-type",
        "video",
        "--output-type",
        "video",
        "--execution",
        "stateless",
    ]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let value = response(&output);
    let definitions = value["result"]["definitions"].as_array().unwrap();
    assert_eq!(definitions.len(), 1);
    assert_eq!(definitions[0]["definition"]["kind"], "video.transform");
    assert_eq!(definitions[0]["capability_availability"]["known"], true);
    assert_eq!(definitions[0]["capability_availability"]["available"], true);
    assert_eq!(
        definitions[0]["definition"]["metadata"]["inputs"]["video"]["semantic"],
        "Timestamped video frames supplied by an upstream node."
    );
}

#[test]
fn node_catalog_schema_is_machine_readable() {
    let output = run(&["nodes", "schema"]);
    assert!(output.status.success());
    let value = response(&output);
    assert!(value["result"]["properties"]["metadata"].is_object());
    assert!(
        value["result"]["required"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("metadata"))
    );
    assert!(!value["result"]["properties"]["parameters_schema"].is_null());
}

#[test]
fn node_inspection_returns_exact_versioned_metadata_and_schema() {
    let registry = example("registry.json");
    let capabilities = example("capabilities.json");
    let output = run(&[
        "nodes",
        "inspect",
        "media.source",
        "1",
        "--registry",
        &registry,
        "--capabilities",
        &capabilities,
    ]);
    assert!(output.status.success());
    let value = response(&output);
    assert_eq!(value["result"]["definition"]["kind"], "media.source");
    assert_eq!(value["result"]["definition"]["version"], 1);
    assert_eq!(
        value["result"]["definition"]["metadata"]["metadata_version"],
        1
    );
    assert_eq!(
        value["result"]["definition"]["metadata"]["parameters"]["uri"]["description"],
        "URI of the media resource to decode."
    );
    assert_eq!(
        value["result"]["definition"]["metadata"]["examples"][0]["parameters"]["uri"],
        "assets/input.mov"
    );
}

#[test]
fn node_availability_filter_requires_explicit_capability_information() {
    let registry = example("registry.json");
    let output = run(&[
        "nodes",
        "list",
        "--registry",
        &registry,
        "--capability-availability",
        "available",
    ]);
    assert_eq!(output.status.code(), Some(2));
    let value = response(&output);
    assert_eq!(value["error"]["code"], "capability_availability_unknown");
}

#[test]
fn node_discovery_without_capabilities_does_not_infer_availability() {
    let registry = example("registry.json");
    let output = run(&["nodes", "list", "--registry", &registry]);
    assert!(output.status.success());
    let value = response(&output);
    let definitions = value["result"]["definitions"].as_array().unwrap();
    assert_eq!(definitions.len(), 2);
    assert!(definitions.iter().all(|definition| {
        definition["capability_availability"]["known"] == false
            && definition["capability_availability"]["available"].is_null()
    }));
}

#[test]
fn node_inspection_reports_missing_exact_versions() {
    let registry = example("registry.json");
    let output = run(&[
        "nodes",
        "inspect",
        "media.source",
        "2",
        "--registry",
        &registry,
    ]);
    assert_eq!(output.status.code(), Some(1));
    let value = response(&output);
    assert_eq!(value["error"]["code"], "node_definition_not_found");
}

#[test]
fn example_project_passes_typed_validation_and_planning() {
    let project = example("minimal-project.json");
    let registry = example("registry.json");
    let capabilities = example("capabilities.json");
    let validation = run(&[
        "validate",
        &project,
        "--registry",
        &registry,
        "--capabilities",
        &capabilities,
    ]);
    assert!(
        validation.status.success(),
        "{}",
        String::from_utf8_lossy(&validation.stdout)
    );
    let report = response(&validation);
    assert!(report["result"]["valid"].as_bool().unwrap());

    let plan = run(&[
        "plan",
        &project,
        "--registry",
        &registry,
        "--capabilities",
        &capabilities,
    ]);
    assert!(
        plan.status.success(),
        "{}",
        String::from_utf8_lossy(&plan.stdout)
    );
    let report = response(&plan);
    assert!(report["result"]["valid"].as_bool().unwrap());
    assert_eq!(
        report["result"]["plan"]["nodes"].as_array().unwrap().len(),
        2
    );
}
