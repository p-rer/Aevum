use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    process::ExitCode,
};

use aevum_core::{
    NodeDefinition, NodeRegistry, Project, plan_project, validate_project,
    validate_project_with_registry,
};
use clap::{Parser, Subcommand};
use schemars::schema_for;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

#[derive(Debug, Parser)]
#[command(
    name = "aevum",
    version,
    about = "AI-native media computation system",
    disable_help_flag = true,
    disable_help_subcommand = true,
    disable_version_flag = true
)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Describe the available machine commands.
    Help,
    /// Validate a project document.
    Validate {
        /// Path to the project JSON document.
        project: PathBuf,
        /// Optional JSON array containing versioned node definitions.
        #[arg(long)]
        registry: Option<PathBuf>,
        /// Optional JSON object mapping capability identifiers to versions.
        #[arg(long)]
        capabilities: Option<PathBuf>,
    },
    /// Produce a deterministic execution plan without executing media operations.
    Plan {
        /// Path to the project JSON document.
        project: PathBuf,
        /// JSON array containing versioned node definitions.
        #[arg(long)]
        registry: PathBuf,
        /// JSON object mapping capability identifiers to versions.
        #[arg(long)]
        capabilities: PathBuf,
    },
    /// Print the JSON Schema for the project document.
    Schema,
    /// Print machine-readable build and protocol information.
    Version,
}

#[derive(Serialize)]
struct Envelope<T: Serialize> {
    protocol_version: u32,
    ok: bool,
    result: Option<T>,
    error: Option<ErrorObject>,
}

#[derive(Serialize)]
struct ErrorObject {
    code: String,
    message: String,
}

fn emit<T: Serialize>(value: &T) {
    println!(
        "{}",
        serde_json::to_string(value).expect("JSON serialization of response must succeed")
    );
}

fn failure(code: impl Into<String>, message: impl Into<String>, exit: u8) -> ExitCode {
    emit(&Envelope::<Value> {
        protocol_version: 1,
        ok: false,
        result: None,
        error: Some(ErrorObject {
            code: code.into(),
            message: message.into(),
        }),
    });
    ExitCode::from(exit)
}

fn read_json<T: DeserializeOwned>(path: &Path, code: &str) -> Result<T, (String, String)> {
    let source = fs::read_to_string(path).map_err(|error| {
        (
            format!("{code}_read_failed"),
            format!("{}: {error}", path.display()),
        )
    })?;
    serde_json::from_str(&source)
        .map_err(|error| (format!("{code}_parse_failed"), error.to_string()))
}

fn load_registry(path: &Path) -> Result<NodeRegistry, (String, String)> {
    let definitions: Vec<NodeDefinition> = read_json(path, "registry")?;
    let mut registry = NodeRegistry::new();
    for definition in definitions {
        registry
            .register(definition)
            .map_err(|error| (error.code.to_owned(), error.message))?;
    }
    Ok(registry)
}

fn load_capabilities(path: &Path) -> Result<HashMap<String, u32>, (String, String)> {
    read_json(path, "capabilities")
}

fn load_project(path: &Path) -> Result<Project, (String, String)> {
    read_json(path, "project")
}

fn main() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(error) => return failure("invalid_invocation", error.to_string(), 2),
    };

    match args.command {
        Command::Help => {
            emit(&json!({
                "protocol_version": 1,
                "ok": true,
                "result": {
                    "commands": [
                        {"name": "help", "description": "Describe the available machine commands."},
                        {"name": "version", "description": "Print build and project-format metadata."},
                        {"name": "schema", "description": "Print the JSON Schema for the project document."},
                        {
                            "name": "validate",
                            "description": "Validate project structure, and optionally node definitions, parameters, ports, and capabilities.",
                            "arguments": [
                                {"name": "project", "type": "path", "required": true},
                                {"name": "--registry", "type": "path", "required": false},
                                {"name": "--capabilities", "type": "path", "required": false}
                            ]
                        },
                        {
                            "name": "plan",
                            "description": "Validate a project against a node registry and produce a deterministic execution plan.",
                            "arguments": [
                                {"name": "project", "type": "path", "required": true},
                                {"name": "--registry", "type": "path", "required": true},
                                {"name": "--capabilities", "type": "path", "required": true}
                            ]
                        }
                    ]
                },
                "error": null
            }));
            ExitCode::SUCCESS
        }
        Command::Validate {
            project,
            registry,
            capabilities,
        } => {
            let document = match load_project(&project) {
                Ok(document) => document,
                Err((code, message)) => return failure(code, message, 2),
            };
            let report = if let Some(registry_path) = registry {
                let registry = match load_registry(&registry_path) {
                    Ok(registry) => registry,
                    Err((code, message)) => return failure(code, message, 2),
                };
                let available = match capabilities {
                    Some(path) => match load_capabilities(&path) {
                        Ok(available) => available,
                        Err((code, message)) => return failure(code, message, 2),
                    },
                    None => HashMap::new(),
                };
                validate_project_with_registry(&document, &registry, &available)
            } else if capabilities.is_some() {
                return failure(
                    "registry_required",
                    "--capabilities requires --registry.",
                    2,
                );
            } else {
                validate_project(&document)
            };
            let valid = report.valid;
            emit(&Envelope {
                protocol_version: 1,
                ok: valid,
                result: Some(report),
                error: None::<ErrorObject>,
            });
            if valid {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Command::Plan {
            project,
            registry,
            capabilities,
        } => {
            let document = match load_project(&project) {
                Ok(document) => document,
                Err((code, message)) => return failure(code, message, 2),
            };
            let registry = match load_registry(&registry) {
                Ok(registry) => registry,
                Err((code, message)) => return failure(code, message, 2),
            };
            let available = match load_capabilities(&capabilities) {
                Ok(available) => available,
                Err((code, message)) => return failure(code, message, 2),
            };
            let report = plan_project(&document, &registry, &available);
            let valid = report.valid;
            emit(&Envelope {
                protocol_version: 1,
                ok: valid,
                result: Some(report),
                error: None::<ErrorObject>,
            });
            if valid {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Command::Schema => {
            let schema = schema_for!(Project);
            emit(&Envelope {
                protocol_version: 1,
                ok: true,
                result: Some(schema),
                error: None::<ErrorObject>,
            });
            ExitCode::SUCCESS
        }
        Command::Version => {
            emit(&json!({
                "protocol_version": 1,
                "ok": true,
                "result": {
                    "name": "aevum",
                    "version": env!("CARGO_PKG_VERSION"),
                    "project_format_version": aevum_core::PROJECT_FORMAT_VERSION,
                    "target": std::env::consts::ARCH.to_string() + "-" + std::env::consts::OS,
                },
                "error": null
            }));
            ExitCode::SUCCESS
        }
    }
}
