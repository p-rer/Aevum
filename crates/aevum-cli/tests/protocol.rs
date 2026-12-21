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
    assert!(value["result"]["commands"].as_array().unwrap().len() >= 4);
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
fn example_project_passes_validation() {
    let project = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/minimal-project.json");
    let output = run(&["validate", project.to_str().unwrap()]);
    assert!(output.status.success());
    let value = response(&output);
    assert!(value["ok"].as_bool().unwrap());
    assert!(value["result"]["valid"].as_bool().unwrap());
}
