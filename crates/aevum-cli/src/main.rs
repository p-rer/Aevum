use std::{fs, path::PathBuf, process::ExitCode};

use aevum_core::{Project, validate_project};
use clap::{Parser, Subcommand};
use schemars::schema_for;
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Debug, Parser)]
#[command(
    name = "aevum",
    version,
    about = "AI-native video processing system",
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
    code: &'static str,
    message: String,
}

fn emit<T: Serialize>(value: &T) {
    println!(
        "{}",
        serde_json::to_string(value).expect("JSON serialization of response must succeed")
    );
}

fn failure(code: &'static str, message: impl Into<String>, exit: u8) -> ExitCode {
    emit(&Envelope::<Value> {
        protocol_version: 1,
        ok: false,
        result: None,
        error: Some(ErrorObject {
            code,
            message: message.into(),
        }),
    });
    ExitCode::from(exit)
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
                        {
                            "name": "help",
                            "description": "Describe the available machine commands."
                        },
                        {
                            "name": "version",
                            "description": "Print build and project-format metadata."
                        },
                        {
                            "name": "schema",
                            "description": "Print the JSON Schema for the project document."
                        },
                        {
                            "name": "validate",
                            "description": "Parse and semantically validate a project JSON document.",
                            "arguments": [
                                {
                                    "name": "project",
                                    "type": "path",
                                    "required": true
                                }
                            ]
                        }
                    ]
                },
                "error": null
            }));
            ExitCode::SUCCESS
        }
        Command::Validate { project } => {
            let source = match fs::read_to_string(&project) {
                Ok(source) => source,
                Err(error) => {
                    return failure(
                        "project_read_failed",
                        format!("{}: {error}", project.display()),
                        2,
                    );
                }
            };
            let document: Project = match serde_json::from_str(&source) {
                Ok(document) => document,
                Err(error) => return failure("project_parse_failed", error.to_string(), 2),
            };
            let report = validate_project(&document);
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
