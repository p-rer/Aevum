use std::{
    collections::HashMap,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicU64, Ordering},
};

use aevum_core::{
    Connection, Node, Output as GraphOutput, Project, ProjectEditOperation, ProjectEditTransaction,
};
use serde_json::{Value, json};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        for _ in 0..100 {
            let path = std::env::temp_dir().join(format!(
                "aevum-cli-project-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("failed to create temporary directory: {error}"),
            }
        }
        panic!("could not allocate a unique temporary directory");
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if self.0.exists() {
            fs::remove_dir_all(&self.0).expect("temporary directory cleanup must succeed");
        }
    }
}

fn invoke(args: impl IntoIterator<Item = OsString>) -> Output {
    Command::new(env!("CARGO_BIN_EXE_aevum"))
        .args(args)
        .output()
        .unwrap()
}

fn arg(value: &str) -> OsString {
    OsString::from(value)
}

fn path_arg(path: &Path) -> OsString {
    path.as_os_str().to_owned()
}

fn response(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap()
}

fn write_registry_and_capabilities(directory: &TempDir) -> (PathBuf, PathBuf) {
    let catalog =
        aevum_runtime::reference_kernel_catalog().expect("reference kernel catalog must be valid");
    let definitions = catalog.node_registry.definitions().collect::<Vec<_>>();
    let registry_path = directory.path("registry.json");
    let capabilities_path = directory.path("capabilities.json");
    fs::write(&registry_path, serde_json::to_vec(&definitions).unwrap()).unwrap();
    fs::write(
        &capabilities_path,
        serde_json::to_vec(&HashMap::<String, u32>::new()).unwrap(),
    )
    .unwrap();
    (registry_path, capabilities_path)
}

fn text_graph_transaction() -> ProjectEditTransaction {
    let source: Node = serde_json::from_value(json!({
        "id": "source",
        "kind": "reference.text_source",
        "definition_version": 1,
        "parameters": { "text": "agent-authored text" }
    }))
    .unwrap();
    let sink: Node = serde_json::from_value(json!({
        "id": "sink",
        "kind": "reference.text_sink",
        "definition_version": 1,
        "parameters": {}
    }))
    .unwrap();

    ProjectEditTransaction::new(vec![
        ProjectEditOperation::AddNode { node: source },
        ProjectEditOperation::AddNode { node: sink },
        ProjectEditOperation::Connect {
            connection: Connection {
                from_node: "source".to_owned(),
                from_port: "text".to_owned(),
                to_node: "sink".to_owned(),
                to_port: "text".to_owned(),
            },
        },
        ProjectEditOperation::AddOutput {
            output: GraphOutput {
                id: "main".to_owned(),
                node: "sink".to_owned(),
                port: "text".to_owned(),
            },
        },
    ])
}

#[test]
fn project_init_edit_validate_and_plan_form_one_agent_workflow() {
    let directory = TempDir::new();
    let initial_path = directory.path("initial.json");
    let operations_path = directory.path("operations.json");
    let edited_path = directory.path("edited.json");
    let (registry_path, capabilities_path) = write_registry_and_capabilities(&directory);

    let initialized = invoke([
        arg("project"),
        arg("init"),
        arg("--id"),
        arg("agent-project"),
        arg("--timebase-numerator"),
        arg("30000"),
        arg("--timebase-denominator"),
        arg("1001"),
        arg("--output"),
        path_arg(&initial_path),
    ]);
    assert!(
        initialized.status.success(),
        "{}",
        String::from_utf8_lossy(&initialized.stdout)
    );
    let initialized_response = response(&initialized);
    assert_eq!(initialized_response["ok"], true);
    assert_eq!(initialized_response["result"]["operations_applied"], 0);
    let initial: Project = serde_json::from_slice(&fs::read(&initial_path).unwrap()).unwrap();
    assert_eq!(initial.id, "agent-project");
    assert_eq!(initial.timebase.numerator, 30_000);
    assert_eq!(initial.timebase.denominator, 1_001);
    assert!(initial.graph.nodes.is_empty());

    let transaction = text_graph_transaction();
    fs::write(&operations_path, serde_json::to_vec(&transaction).unwrap()).unwrap();
    let edited = invoke([
        arg("project"),
        arg("edit"),
        arg("--project"),
        path_arg(&initial_path),
        arg("--operations"),
        path_arg(&operations_path),
        arg("--registry"),
        path_arg(&registry_path),
        arg("--capabilities"),
        path_arg(&capabilities_path),
        arg("--output"),
        path_arg(&edited_path),
        arg("--max-operations"),
        arg("16"),
    ]);
    assert!(
        edited.status.success(),
        "{}",
        String::from_utf8_lossy(&edited.stdout)
    );
    let edited_response = response(&edited);
    assert_eq!(edited_response["ok"], true);
    assert_eq!(edited_response["result"]["transaction_version"], 1);
    assert_eq!(edited_response["result"]["operations_applied"], 4);
    assert_eq!(edited_response["result"]["validated"], true);

    let document: Project = serde_json::from_slice(&fs::read(&edited_path).unwrap()).unwrap();
    assert_eq!(document.graph.nodes.len(), 2);
    assert_eq!(document.graph.connections.len(), 1);
    assert_eq!(document.graph.outputs.len(), 1);
    assert_eq!(
        document.graph.nodes[0].parameters["text"],
        json!("agent-authored text")
    );

    let validated = invoke([
        arg("validate"),
        path_arg(&edited_path),
        arg("--registry"),
        path_arg(&registry_path),
        arg("--capabilities"),
        path_arg(&capabilities_path),
    ]);
    assert!(
        validated.status.success(),
        "{}",
        String::from_utf8_lossy(&validated.stdout)
    );
    assert_eq!(response(&validated)["ok"], true);

    let planned = invoke([
        arg("plan"),
        path_arg(&edited_path),
        arg("--registry"),
        path_arg(&registry_path),
        arg("--capabilities"),
        path_arg(&capabilities_path),
    ]);
    assert!(
        planned.status.success(),
        "{}",
        String::from_utf8_lossy(&planned.stdout)
    );
    assert_eq!(response(&planned)["ok"], true);

    let help = invoke([arg("help")]);
    assert!(help.status.success());
    let project_help = response(&help)["result"]["commands"]
        .as_array()
        .unwrap()
        .iter()
        .find(|command| command["name"] == "project")
        .cloned()
        .unwrap();
    assert_eq!(project_help["subcommands"][0]["name"], "init");
    assert_eq!(project_help["subcommands"][1]["name"], "edit");
    assert_eq!(project_help["subcommands"][2]["name"], "schema");

    let schema = invoke([arg("project"), arg("schema")]);
    assert!(schema.status.success());
    let schema_response = response(&schema);
    assert!(schema_response["result"]["transaction"].is_object());
    assert!(schema_response["result"]["operation"].is_object());
    assert!(schema_response["result"]["error"].is_object());

    let version = invoke([arg("version")]);
    assert_eq!(
        response(&version)["result"]["project_edit_transaction_version"],
        aevum_core::PROJECT_EDIT_TRANSACTION_VERSION
    );
}

#[test]
fn failed_edits_never_create_or_overwrite_output_files() {
    let directory = TempDir::new();
    let project_path = directory.path("project.json");
    let operations_path = directory.path("invalid-operations.json");
    let absent_output = directory.path("absent-output.json");
    let existing_output = directory.path("existing-output.json");
    let (registry_path, capabilities_path) = write_registry_and_capabilities(&directory);

    let initialized = invoke([
        arg("project"),
        arg("init"),
        arg("--id"),
        arg("safe-project"),
        arg("--timebase-numerator"),
        arg("30"),
        arg("--timebase-denominator"),
        arg("1"),
        arg("--output"),
        path_arg(&project_path),
    ]);
    assert!(initialized.status.success());
    let original_bytes = fs::read(&project_path).unwrap();

    let invalid = ProjectEditTransaction::new(vec![
        ProjectEditOperation::SetProjectId {
            id: "must-not-commit".to_owned(),
        },
        ProjectEditOperation::RemoveNode {
            node_id: "missing".to_owned(),
        },
    ]);
    fs::write(&operations_path, serde_json::to_vec(&invalid).unwrap()).unwrap();
    let failed = invoke([
        arg("project"),
        arg("edit"),
        arg("--project"),
        path_arg(&project_path),
        arg("--operations"),
        path_arg(&operations_path),
        arg("--registry"),
        path_arg(&registry_path),
        arg("--capabilities"),
        path_arg(&capabilities_path),
        arg("--output"),
        path_arg(&absent_output),
    ]);
    assert!(!failed.status.success());
    let failed_response = response(&failed);
    assert_eq!(failed_response["ok"], false);
    assert_eq!(failed_response["error"]["code"], "node_not_found");
    assert_eq!(failed_response["error"]["details"]["operation_index"], 1);
    assert!(!absent_output.exists());
    assert_eq!(fs::read(&project_path).unwrap(), original_bytes);

    fs::write(&existing_output, b"preserve existing output").unwrap();
    let existing_bytes = fs::read(&existing_output).unwrap();
    let valid = text_graph_transaction();
    fs::write(&operations_path, serde_json::to_vec(&valid).unwrap()).unwrap();
    let rejected = invoke([
        arg("project"),
        arg("edit"),
        arg("--project"),
        path_arg(&project_path),
        arg("--operations"),
        path_arg(&operations_path),
        arg("--registry"),
        path_arg(&registry_path),
        arg("--capabilities"),
        path_arg(&capabilities_path),
        arg("--output"),
        path_arg(&existing_output),
    ]);
    assert!(!rejected.status.success());
    assert_eq!(
        response(&rejected)["error"]["code"],
        "output_already_exists"
    );
    assert_eq!(fs::read(&existing_output).unwrap(), existing_bytes);
    assert_eq!(fs::read(&project_path).unwrap(), original_bytes);
}

#[test]
fn project_init_rejects_invalid_timebase_before_creating_output() {
    let directory = TempDir::new();
    let output_path = directory.path("invalid.json");
    let result = invoke([
        arg("project"),
        arg("init"),
        arg("--id"),
        arg("invalid-project"),
        arg("--timebase-numerator"),
        arg("30"),
        arg("--timebase-denominator"),
        arg("0"),
        arg("--output"),
        path_arg(&output_path),
    ]);
    assert!(!result.status.success());
    assert_eq!(response(&result)["error"]["code"], "invalid_project");
    assert!(!output_path.exists());
}
