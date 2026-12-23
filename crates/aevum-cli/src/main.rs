mod session;

use std::{
    collections::HashMap,
    fs,
    io::Write,
    num::{NonZeroU16, NonZeroUsize},
    path::{Path, PathBuf},
    process::ExitCode,
};

use aevum_core::{
    NodeDefinition, NodeDiscoveryFilter, NodeExecutionKind, NodeRegistry, PortType, Project,
    ProjectEditError, ProjectEditLimits, ProjectEditOperation, ProjectEditTransaction, Rational,
    StateScope, plan_project, validate_project, validate_project_with_registry,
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
    /// Discover and inspect registered node operations.
    Nodes {
        #[command(subcommand)]
        command: NodeCommand,
    },
    /// Create and transactionally edit project documents.
    Project {
        #[command(subcommand)]
        command: ProjectCommand,
    },
    /// Print the JSON Schema for the project document.
    Schema,
    /// Run a long-lived JSON Lines execution session.
    Session {
        /// Path to the project JSON document.
        #[arg(long)]
        project: PathBuf,
        /// Optional JSON array containing additional versioned node definitions.
        #[arg(long)]
        registry: Option<PathBuf>,
        /// Optional JSON object mapping capability identifiers to versions.
        #[arg(long)]
        capabilities: Option<PathBuf>,
        /// Exact backend identifier selected for this session.
        #[arg(long, default_value = "cpu.reference")]
        backend: String,
        /// Maximum number of retained artifacts in this session.
        #[arg(long, default_value = "512")]
        max_artifacts: NonZeroUsize,
        /// Maximum process-wide concurrently admitted work items (defaults to logical CPU count).
        #[arg(long)]
        max_process_in_flight: Option<NonZeroUsize>,
        /// Maximum process-wide CPU-thread reservation (defaults to logical CPU count).
        #[arg(long)]
        max_process_cpu_threads: Option<NonZeroU16>,
        /// Maximum process-wide declared-memory reservation in bytes (default: 4 GiB).
        #[arg(long)]
        max_process_memory_bytes: Option<u64>,
        /// Maximum registered process executions (default: 64).
        #[arg(long)]
        max_registered_executions: Option<NonZeroUsize>,
        /// Maximum retained payload bytes in this session.
        #[arg(long, default_value = "536870912")]
        max_retained_bytes: u64,
    },
    /// Print machine-readable build and protocol information.
    Version,
}

#[derive(Debug, Clone, Copy)]
enum AvailabilityFilter {
    Available,
    Unavailable,
    Unknown,
}

#[derive(Debug, Subcommand)]
enum ProjectCommand {
    /// Create an empty project document with an exact rational timebase.
    Init {
        #[arg(long)]
        id: String,
        #[arg(long)]
        timebase_numerator: i64,
        #[arg(long)]
        timebase_denominator: u64,
        #[arg(long)]
        output: PathBuf,
    },
    /// Apply one versioned, atomic graph-edit transaction.
    Edit {
        #[arg(long)]
        project: PathBuf,
        #[arg(long)]
        operations: PathBuf,
        #[arg(long)]
        registry: PathBuf,
        #[arg(long)]
        capabilities: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "256")]
        max_operations: NonZeroUsize,
    },
    /// Print JSON Schemas for project edit requests and errors.
    Schema,
}

#[derive(Debug, Subcommand)]
enum NodeCommand {
    /// List node definitions, optionally filtered by semantic contract.
    List {
        /// JSON array containing versioned node definitions.
        #[arg(long)]
        registry: PathBuf,
        /// Optional JSON object mapping capability identifiers to versions.
        #[arg(long)]
        capabilities: Option<PathBuf>,
        /// Case-insensitive substring search across kind, summary, description, and tags.
        #[arg(long)]
        query: Option<String>,
        /// Exact semantic domain identifier.
        #[arg(long)]
        domain: Option<String>,
        /// Exact node tag.
        #[arg(long)]
        tag: Option<String>,
        /// Required capability identifier.
        #[arg(long)]
        capability: Option<String>,
        /// Required input port type (for example: video, image, audio, geometry).
        #[arg(long)]
        input_type: Option<String>,
        /// Required output port type.
        #[arg(long)]
        output_type: Option<String>,
        /// Execution kind: stateless or stateful.
        #[arg(long)]
        execution: Option<String>,
        /// State scope: per_node, per_stream, per_frame, or per_request.
        #[arg(long)]
        state_scope: Option<String>,
        /// Whether a non-zero temporal window is declared.
        #[arg(long)]
        has_temporal_window: Option<bool>,
        /// Capability status: available, unavailable, or unknown.
        #[arg(long)]
        capability_availability: Option<String>,
    },
    /// Inspect one exact node kind and definition version.
    Inspect {
        kind: String,
        version: u32,
        /// JSON array containing versioned node definitions.
        #[arg(long)]
        registry: PathBuf,
        /// Optional JSON object mapping capability identifiers to versions.
        #[arg(long)]
        capabilities: Option<PathBuf>,
    },
    /// Print the JSON Schema for node definitions and semantic metadata.
    Schema,
}

#[derive(Serialize)]
struct CapabilityCheck {
    id: String,
    required_version: u32,
    optional: bool,
    available_version: Option<u32>,
    satisfied: Option<bool>,
}

#[derive(Serialize)]
struct CapabilityAvailability {
    known: bool,
    available: Option<bool>,
    checks: Vec<CapabilityCheck>,
}

#[derive(Serialize)]
struct DiscoveredNode<'a> {
    definition: &'a NodeDefinition,
    capability_availability: CapabilityAvailability,
}

fn capability_availability(
    definition: &NodeDefinition,
    available: Option<&HashMap<String, u32>>,
) -> CapabilityAvailability {
    let checks: Vec<_> = definition
        .capabilities
        .iter()
        .map(|requirement| {
            let available_version = available.and_then(|items| items.get(&requirement.id).copied());
            CapabilityCheck {
                id: requirement.id.clone(),
                required_version: requirement.version,
                optional: requirement.optional,
                available_version,
                satisfied: available.map(|_| {
                    available_version.is_some_and(|version| version >= requirement.version)
                }),
            }
        })
        .collect();
    let known = available.is_some();
    let is_available = available.map(|_| {
        checks
            .iter()
            .filter(|check| !check.optional)
            .all(|check| check.satisfied == Some(true))
    });
    CapabilityAvailability {
        known,
        available: is_available,
        checks,
    }
}

fn parse_port_type(value: &str) -> Option<PortType> {
    let builtin = match value {
        "any" => PortType::Any,
        "boolean" => PortType::Boolean,
        "integer" => PortType::Integer,
        "float" => PortType::Float,
        "string" => PortType::String,
        "rational" => PortType::Rational,
        "vector2" => PortType::Vector2,
        "vector3" => PortType::Vector3,
        "color" => PortType::Color,
        "text" => PortType::Text,
        "image" => PortType::Image,
        "video" => PortType::Video,
        "audio" => PortType::Audio,
        "geometry" => PortType::Geometry,
        "mask" => PortType::Mask,
        "event" => PortType::Event,
        _ => {
            let custom = value.strip_prefix("custom:")?;
            let (id, version) = custom.rsplit_once('@')?;
            let version = version.parse().ok()?;
            if !id.contains('.') || version == 0 {
                return None;
            }
            return Some(PortType::Custom {
                id: id.to_owned(),
                version,
            });
        }
    };
    Some(builtin)
}

fn parse_execution_kind(value: &str) -> Option<NodeExecutionKind> {
    match value {
        "stateless" => Some(NodeExecutionKind::Stateless),
        "stateful" => Some(NodeExecutionKind::Stateful),
        _ => None,
    }
}

fn parse_state_scope(value: &str) -> Option<StateScope> {
    match value {
        "per_node" => Some(StateScope::PerNode),
        "per_stream" => Some(StateScope::PerStream),
        "per_frame" => Some(StateScope::PerFrame),
        "per_request" => Some(StateScope::PerRequest),
        _ => None,
    }
}

fn load_available_capabilities(
    path: Option<&Path>,
) -> Result<Option<HashMap<String, u32>>, (String, String)> {
    path.map(load_capabilities).transpose()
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
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<Value>,
}

#[derive(Serialize)]
struct ProjectWriteResult {
    project_id: String,
    project_format_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    transaction_version: Option<u32>,
    operations_applied: usize,
    output_path: String,
    validated: bool,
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
            details: None,
        }),
    });
    ExitCode::from(exit)
}

fn failure_with_details(
    code: impl Into<String>,
    message: impl Into<String>,
    details: Value,
    exit: u8,
) -> ExitCode {
    emit(&Envelope::<Value> {
        protocol_version: 1,
        ok: false,
        result: None,
        error: Some(ErrorObject {
            code: code.into(),
            message: message.into(),
            details: Some(details),
        }),
    });
    ExitCode::from(exit)
}

fn write_new_project(path: &Path, project: &Project) -> Result<(), (String, String)> {
    let mut bytes = serde_json::to_vec_pretty(project)
        .map_err(|error| ("project_serialize_failed".to_owned(), error.to_string()))?;
    bytes.push(b'\n');

    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| {
            let code = if error.kind() == std::io::ErrorKind::AlreadyExists {
                "output_already_exists"
            } else {
                "output_create_failed"
            };
            (code.to_owned(), format!("{}: {error}", path.display()))
        })?;

    if let Err(error) = file.write_all(&bytes).and_then(|_| file.sync_all()) {
        drop(file);
        if let Err(cleanup_error) = fs::remove_file(path) {
            return Err((
                "output_cleanup_failed".to_owned(),
                format!(
                    "{}: write failed: {error}; cleanup failed: {cleanup_error}",
                    path.display()
                ),
            ));
        }
        return Err((
            "output_write_failed".to_owned(),
            format!("{}: {error}", path.display()),
        ));
    }
    Ok(())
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
                            "name": "nodes",
                            "description": "Discover and inspect exact versioned node operation contracts.",
                            "subcommands": [
                                {
                                    "name": "list",
                                    "description": "List definitions with conjunctive semantic and capability filters.",
                                    "arguments": [
                                        {"name": "--registry", "type": "path", "required": true},
                                        {"name": "--capabilities", "type": "path", "required": false},
                                        {"name": "--query", "type": "string", "required": false},
                                        {"name": "--domain", "type": "string", "required": false},
                                        {"name": "--tag", "type": "string", "required": false},
                                        {"name": "--capability", "type": "string", "required": false},
                                        {"name": "--input-type", "type": "port_type", "required": false},
                                        {"name": "--output-type", "type": "port_type", "required": false},
                                        {"name": "--execution", "type": "stateless|stateful", "required": false},
                                        {"name": "--state-scope", "type": "per_node|per_stream|per_frame|per_request", "required": false},
                                        {"name": "--has-temporal-window", "type": "boolean", "required": false},
                                        {"name": "--capability-availability", "type": "available|unavailable|unknown", "required": false}
                                    ]
                                },
                                {
                                    "name": "inspect",
                                    "description": "Return one exact node definition including parameter and port metadata, examples, limitations, and capability status.",
                                    "arguments": [
                                        {"name": "kind", "type": "string", "required": true},
                                        {"name": "version", "type": "u32", "required": true},
                                        {"name": "--registry", "type": "path", "required": true},
                                        {"name": "--capabilities", "type": "path", "required": false}
                                    ]
                                },
                                {"name": "schema", "description": "Print the JSON Schema for a complete node definition and metadata contract."}
                            ]
                        },
                        {
                            "name": "project",
                            "description": "Create and atomically edit project documents using versioned operations.",
                            "subcommands": [
                                {
                                    "name": "init",
                                    "description": "Create an empty project with an exact rational timebase.",
                                    "arguments": [
                                        {"name": "--id", "type": "string", "required": true},
                                        {"name": "--timebase-numerator", "type": "i64", "required": true},
                                        {"name": "--timebase-denominator", "type": "u64", "required": true},
                                        {"name": "--output", "type": "new_path", "required": true}
                                    ]
                                },
                                {
                                    "name": "edit",
                                    "description": "Apply a versioned transaction and write a validated project to a new path.",
                                    "arguments": [
                                        {"name": "--project", "type": "path", "required": true},
                                        {"name": "--operations", "type": "project_edit_transaction", "required": true},
                                        {"name": "--registry", "type": "path", "required": true},
                                        {"name": "--capabilities", "type": "path", "required": true},
                                        {"name": "--output", "type": "new_path", "required": true},
                                        {"name": "--max-operations", "type": "positive_integer", "required": false}
                                    ]
                                },
                                {"name": "schema", "description": "Print project-edit request and error JSON Schemas."}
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
                        },
                        {
                            "name": "session",
                            "description": "Run a long-lived JSON Lines session with explicit process resource limits, aggregate resource inspection, execution lifecycle, and bounded artifact publication.",
                            "arguments": [
                                {"name": "--project", "type": "path", "required": true},
                                {"name": "--registry", "type": "path", "required": false},
                                {"name": "--capabilities", "type": "path", "required": false},
                                {"name": "--backend", "type": "string", "required": false},
                                {"name": "--max-artifacts", "type": "positive_integer", "required": false},
                                {"name": "--max-retained-bytes", "type": "u64", "required": false},
                                {"name": "--max-process-in-flight", "type": "positive_integer", "required": false, "default": "logical CPU count, capped at 65535"},
                                {"name": "--max-process-cpu-threads", "type": "positive_integer", "required": false, "default": "logical CPU count, capped at 65535"},
                                {"name": "--max-process-memory-bytes", "type": "u64", "required": false, "default": 4294967296u64},
                                {"name": "--max-registered-executions", "type": "positive_integer", "required": false, "default": 64}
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
        Command::Nodes { command } => {
            let (registry_path, capabilities_path, filter, inspect, availability_filter) =
                match command {
                    NodeCommand::Schema => {
                        let schema = schema_for!(NodeDefinition);
                        emit(&Envelope {
                            protocol_version: 1,
                            ok: true,
                            result: Some(schema),
                            error: None::<ErrorObject>,
                        });
                        return ExitCode::SUCCESS;
                    }
                    NodeCommand::List {
                        registry,
                        capabilities,
                        query,
                        domain,
                        tag,
                        capability,
                        input_type,
                        output_type,
                        execution,
                        state_scope,
                        has_temporal_window,
                        capability_availability,
                    } => {
                        let availability = match capability_availability {
                            Some(value) => match value.as_str() {
                                "available" => Some(AvailabilityFilter::Available),
                                "unavailable" => Some(AvailabilityFilter::Unavailable),
                                "unknown" => Some(AvailabilityFilter::Unknown),
                                _ => {
                                    return failure(
                                        "invalid_availability_filter",
                                        format!(
                                            "Unknown capability availability filter '{value}'."
                                        ),
                                        2,
                                    );
                                }
                            },
                            None => None,
                        };
                        let input_type = match input_type {
                            Some(value) => match parse_port_type(&value) {
                                Some(data_type) => Some(data_type),
                                None => {
                                    return failure(
                                        "invalid_port_type_filter",
                                        format!("Unknown input port type '{value}'."),
                                        2,
                                    );
                                }
                            },
                            None => None,
                        };
                        let output_type = match output_type {
                            Some(value) => match parse_port_type(&value) {
                                Some(data_type) => Some(data_type),
                                None => {
                                    return failure(
                                        "invalid_port_type_filter",
                                        format!("Unknown output port type '{value}'."),
                                        2,
                                    );
                                }
                            },
                            None => None,
                        };
                        let execution = match execution {
                            Some(value) => match parse_execution_kind(&value) {
                                Some(kind) => Some(kind),
                                None => {
                                    return failure(
                                        "invalid_execution_filter",
                                        format!("Unknown execution kind '{value}'."),
                                        2,
                                    );
                                }
                            },
                            None => None,
                        };
                        let state_scope = match state_scope {
                            Some(value) => match parse_state_scope(&value) {
                                Some(scope) => Some(scope),
                                None => {
                                    return failure(
                                        "invalid_state_scope_filter",
                                        format!("Unknown state scope '{value}'."),
                                        2,
                                    );
                                }
                            },
                            None => None,
                        };
                        (
                            registry,
                            capabilities,
                            NodeDiscoveryFilter {
                                query,
                                domain,
                                tag,
                                capability,
                                input_type,
                                output_type,
                                execution_kind: execution,
                                state_scope,
                                has_temporal_window,
                            },
                            None,
                            availability,
                        )
                    }
                    NodeCommand::Inspect {
                        kind,
                        version,
                        registry,
                        capabilities,
                    } => (
                        registry,
                        capabilities,
                        NodeDiscoveryFilter::default(),
                        Some((kind, version)),
                        None,
                    ),
                };
            let registry = match load_registry(&registry_path) {
                Ok(registry) => registry,
                Err((code, message)) => return failure(code, message, 2),
            };
            let available = match load_available_capabilities(capabilities_path.as_deref()) {
                Ok(available) => available,
                Err((code, message)) => return failure(code, message, 2),
            };
            if matches!(
                availability_filter,
                Some(AvailabilityFilter::Available | AvailabilityFilter::Unavailable)
            ) && available.is_none()
            {
                return failure(
                    "capability_availability_unknown",
                    "The available and unavailable filters require --capabilities.",
                    2,
                );
            }
            if let Some((kind, version)) = inspect {
                let Some(definition) = registry.inspect(&kind, version) else {
                    return failure(
                        "node_definition_not_found",
                        format!("Node definition '{kind}@{version}' is not registered."),
                        1,
                    );
                };
                emit(&Envelope {
                    protocol_version: 1,
                    ok: true,
                    result: Some(DiscoveredNode {
                        definition,
                        capability_availability: capability_availability(
                            definition,
                            available.as_ref(),
                        ),
                    }),
                    error: None::<ErrorObject>,
                });
            } else {
                let definitions = registry
                    .discover(&filter)
                    .into_iter()
                    .filter_map(|definition| {
                        let capability_availability =
                            capability_availability(definition, available.as_ref());
                        let matches = match availability_filter {
                            Some(AvailabilityFilter::Available) => {
                                capability_availability.available == Some(true)
                            }
                            Some(AvailabilityFilter::Unavailable) => {
                                capability_availability.available == Some(false)
                            }
                            Some(AvailabilityFilter::Unknown) => {
                                capability_availability.available.is_none()
                            }
                            None => true,
                        };
                        matches.then_some(DiscoveredNode {
                            definition,
                            capability_availability,
                        })
                    })
                    .collect::<Vec<_>>();
                emit(&Envelope {
                    protocol_version: 1,
                    ok: true,
                    result: Some(json!({ "definitions": definitions })),
                    error: None::<ErrorObject>,
                });
            }
            ExitCode::SUCCESS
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
        Command::Project { command } => match command {
            ProjectCommand::Init {
                id,
                timebase_numerator,
                timebase_denominator,
                output,
            } => {
                let document = Project::new(
                    id,
                    Rational {
                        numerator: timebase_numerator,
                        denominator: timebase_denominator,
                    },
                );
                let report = validate_project(&document);
                if !report.valid {
                    let details =
                        serde_json::to_value(&report).expect("validation reports must serialize");
                    return failure_with_details(
                        "invalid_project",
                        "The new project did not pass structural validation.",
                        details,
                        1,
                    );
                }
                if let Err((code, message)) = write_new_project(&output, &document) {
                    return failure(code, message, 2);
                }
                emit(&Envelope {
                    protocol_version: 1,
                    ok: true,
                    result: Some(ProjectWriteResult {
                        project_id: document.id,
                        project_format_version: document.format_version,
                        transaction_version: None,
                        operations_applied: 0,
                        output_path: output.display().to_string(),
                        validated: true,
                    }),
                    error: None::<ErrorObject>,
                });
                ExitCode::SUCCESS
            }
            ProjectCommand::Edit {
                project,
                operations,
                registry,
                capabilities,
                output,
                max_operations,
            } => {
                let document = match load_project(&project) {
                    Ok(document) => document,
                    Err((code, message)) => return failure(code, message, 2),
                };
                let transaction: ProjectEditTransaction =
                    match read_json(&operations, "project_edit_transaction") {
                        Ok(transaction) => transaction,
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
                let operations_applied = transaction.operations.len();
                let transaction_version = transaction.transaction_version;
                let candidate = match aevum_core::apply_project_edit_transaction(
                    &document,
                    &transaction,
                    &registry,
                    &available,
                    ProjectEditLimits { max_operations },
                ) {
                    Ok(candidate) => candidate,
                    Err(error) => {
                        let details = serde_json::to_value(&error)
                            .expect("project edit errors must serialize");
                        return failure_with_details(error.code, error.message, details, 1);
                    }
                };
                if let Err((code, message)) = write_new_project(&output, &candidate) {
                    return failure(code, message, 2);
                }
                emit(&Envelope {
                    protocol_version: 1,
                    ok: true,
                    result: Some(ProjectWriteResult {
                        project_id: candidate.id,
                        project_format_version: candidate.format_version,
                        transaction_version: Some(transaction_version),
                        operations_applied,
                        output_path: output.display().to_string(),
                        validated: true,
                    }),
                    error: None::<ErrorObject>,
                });
                ExitCode::SUCCESS
            }
            ProjectCommand::Schema => {
                emit(&Envelope {
                    protocol_version: 1,
                    ok: true,
                    result: Some(json!({
                        "project": schema_for!(Project),
                        "transaction": schema_for!(ProjectEditTransaction),
                        "operation": schema_for!(ProjectEditOperation),
                        "error": schema_for!(ProjectEditError),
                        "validation_issue": schema_for!(aevum_core::ValidationIssue),
                        "validation_report": schema_for!(aevum_core::ValidationReport)
                    })),
                    error: None::<ErrorObject>,
                });
                ExitCode::SUCCESS
            }
        },
        Command::Session {
            project,
            registry,
            capabilities,
            backend,
            max_artifacts,
            max_retained_bytes,
            max_process_in_flight,
            max_process_cpu_threads,
            max_process_memory_bytes,
            max_registered_executions,
        } => {
            let defaults = aevum_runtime::CpuProcessLimits::default();
            session::run_session(session::SessionConfig {
                project,
                registry,
                capabilities,
                backend_id: backend,
                max_artifacts,
                max_retained_bytes,
                process_limits: aevum_runtime::CpuProcessLimits {
                    max_in_flight: max_process_in_flight.unwrap_or(defaults.max_in_flight),
                    max_cpu_threads: max_process_cpu_threads.unwrap_or(defaults.max_cpu_threads),
                    max_memory_bytes: max_process_memory_bytes.unwrap_or(defaults.max_memory_bytes),
                    max_registered_executions: max_registered_executions
                        .unwrap_or(defaults.max_registered_executions),
                },
            })
        }
        Command::Version => {
            emit(&json!({
                "protocol_version": 1,
                "ok": true,
                "result": {
                    "name": "aevum",
                    "version": env!("CARGO_PKG_VERSION"),
                    "project_format_version": aevum_core::PROJECT_FORMAT_VERSION,
                    "project_edit_transaction_version":
                        aevum_core::PROJECT_EDIT_TRANSACTION_VERSION,
                    "target": std::env::consts::ARCH.to_string() + "-" + std::env::consts::OS,
                },
                "error": null
            }));
            ExitCode::SUCCESS
        }
    }
}
