use std::{
    collections::{BTreeMap, HashMap},
    env, fs,
    future::Future,
    num::{NonZeroU16, NonZeroUsize},
    path::PathBuf,
    process::{Command, ExitCode},
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Instant,
};

use aevum_core::{
    Connection, Graph, Node, Output, PROJECT_FORMAT_VERSION, Project, Rational, plan_project,
};
use aevum_runtime::{
    AlphaMode, AudioBlock, AudioChannelLayout, AudioDescriptor, AudioSampleFormat, Buffer,
    CancellationToken, ColorEncoding, ColorPrimaries, ColorRange, ComponentFormat,
    CpuExecutionCoordinator, CpuExecutionLimits, CpuExecutionResult, EvaluationRequest,
    GeometryAttribute, GeometryBuffer, ImageDescriptor, ImageFrame, ImagePlane, KernelExecutor,
    KernelInputs, KernelKey, KernelOutputs, MatrixCoefficients, MediaTime, MediaValue, PixelFormat,
    PrimitiveTopology, REFERENCE_BACKEND_ID, ReferenceKernelCatalog, RequestExpansionLimits,
    RequestWorkState, TransferFunction, bind_execution_plan, expand_execution_request_graph,
    reference_kernel_catalog,
};
use serde::Serialize;
use serde_json::{Map, Value, json};

const WORKLOAD_VERSION: u32 = 1;
const INPUT_SEED: u64 = 0xA3E_2026;
const MAX_INPUT_BYTES: u64 = 512 * 1024 * 1024;
const GRAPH_TEXT_WORKLOAD_ID: &str = "graph.text.source-sink";
const MAX_GRAPH_TEXT_BYTES: u64 = 16 * 1024 * 1024;
const HELP_TEXT: &str = concat!(
    "aevum-bench --workload <id> [--size <dimensions>] [--warmup <count>] ",
    "[--samples <count>] [--repetition <index>] [--output <path>]\n\n",
    "Workloads:\n",
    "  image.rgba8.invert          --size 256x256|1280x720|1920x1080\n",
    "  audio.f32.gain.interleaved  --size 128|1024|8192\n",
    "  audio.f32.gain.planar       --size 128|1024|8192\n",
    "  geometry.f32.translate      --size 1000|100000|1000000\n",
    "  graph.text.source-sink      --size 4096 (UTF-8 payload bytes)\n\n",
    "The harness measures one validated CPU reference-kernel invocation or coordinator run per sample."
);

struct Cli {
    workload: String,
    size: Option<String>,
    warmup: usize,
    samples: usize,
    repetition_index: u32,
    output: Option<PathBuf>,
}

struct WorkloadCase {
    executor: KernelExecutor,
    request: EvaluationRequest,
    inputs: KernelInputs,
    expected: ExpectedOutput,
    id: &'static str,
    parameters: Value,
    dimensions: Value,
    format: &'static str,
    request_description: Value,
    input_bytes: u64,
    output_bytes: u64,
    work_unit: &'static str,
    work_per_invocation: u64,
    secondary_work: Option<(String, u64)>,
    implementation_id: String,
    implementation_version: u32,
    backend_id: String,
}

enum ExpectedOutput {
    Image {
        source: Vec<u8>,
        descriptor: ImageDescriptor,
        width: u32,
        height: u32,
        row_stride: usize,
    },
    Audio {
        source_planes: Vec<Vec<f32>>,
        descriptor: AudioDescriptor,
        frames: u64,
        timestamp: MediaTime,
    },
    Geometry {
        positions: Vec<f32>,
        colors: Vec<u8>,
        vertices: u64,
        offset: [f32; 3],
    },
}

#[derive(Serialize)]
struct BenchmarkReport {
    schema_version: u32,
    workload: WorkloadReport,
    measurement: MeasurementReport,
    environment: EnvironmentReport,
    memory: MemoryReport,
}

#[derive(Serialize)]
struct WorkloadReport {
    id: String,
    version: u32,
    mode: &'static str,
    parameters: Value,
    dimensions: Value,
    format: String,
    input_seed: u64,
    request: Value,
    input_bytes: u64,
    output_bytes: u64,
    logical_processed_bytes_per_invocation: u64,
    work_unit: String,
    work_per_invocation: u64,
    implementation_id: String,
    implementation_version: u32,
    backend_id: String,
    secondary_work_unit: Option<String>,
    secondary_work_per_invocation: Option<u64>,
    resource_limits: Value,
}

#[derive(Serialize)]
struct MeasurementReport {
    repetition_index: u32,
    warmup_samples: usize,
    measured_samples: usize,
    operations_per_sample: usize,
    latency_ns: LatencyReport,
    throughput: ThroughputReport,
    raw_sample_durations_ns: Vec<u128>,
    stage_measurements: BTreeMap<String, StageMeasurementReport>,
}

#[derive(Serialize)]
struct StageMeasurementReport {
    latency_ns: LatencyReport,
    throughput: ThroughputReport,
    raw_sample_durations_ns: Vec<u128>,
}

struct CoordinatorStageDurations {
    planning_ns: u128,
    binding_ns: u128,
    request_expansion_ns: u128,
    coordinator_execution_ns: u128,
    end_to_end_ns: u128,
}

#[derive(Serialize)]
struct LatencyReport {
    minimum: u128,
    p50: u128,
    p95: u128,
    p99: u128,
    maximum: u128,
    mean: f64,
}

#[derive(Serialize)]
struct ThroughputReport {
    total_work: u64,
    work_per_second: f64,
    logical_bytes_per_second: f64,
    secondary_work_unit: Option<String>,
    secondary_work_per_second: Option<f64>,
    total_measured_duration_ns: u128,
}

#[derive(Serialize)]
struct EnvironmentReport {
    commit_sha: Option<String>,
    dirty_tree: Option<bool>,
    rustc_version: Option<String>,
    target_triple: String,
    cargo_profile: String,
    build_flags: Option<String>,
    enabled_features: Vec<String>,
    operating_system: String,
    operating_system_version: Option<String>,
    kernel_version: Option<String>,
    cpu_vendor_model: Option<String>,
    logical_cpu_count: Option<usize>,
    physical_cpu_count: Option<usize>,
    available_parallelism: Option<usize>,
    available_memory_bytes: Option<u64>,
    backend_id: String,
    cpu_threads_used: u16,
    in_flight_operations: usize,
    unavailable_fields: Vec<String>,
}

#[derive(Serialize)]
struct MemoryReport {
    allocation_count: Option<u64>,
    allocated_bytes: Option<u64>,
    peak_resident_set_bytes: Option<u64>,
    retained_media_bytes: Option<u64>,
    unavailable_reasons: Vec<String>,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(2)
        }
    }
}

fn run() -> Result<(), String> {
    if env::args().any(|argument| argument == "--help" || argument == "-h") {
        println!("{HELP_TEXT}");
        return Ok(());
    }
    let cli = parse_cli()?;
    if cli.workload == GRAPH_TEXT_WORKLOAD_ID {
        return run_coordinator_workload(cli);
    }
    let catalog =
        reference_kernel_catalog().map_err(|error| format!("{}: {}", error.code, error.message))?;
    let case = build_case(&catalog, &cli.workload, cli.size.as_deref())?;

    // Correctness is established before any warm-up or measured sample.
    let (correctness_output, _) = execute_once(&case)?;
    case.verify(&correctness_output)?;

    for _ in 0..cli.warmup {
        let _ = execute_once(&case)?;
    }

    let mut durations = Vec::with_capacity(cli.samples);
    for _ in 0..cli.samples {
        let (_, duration) = execute_once(&case)?;
        durations.push(duration);
    }

    let report = build_report(&case, cli.warmup, cli.repetition_index, durations)?;
    write_report(report, cli.output)
}

fn run_coordinator_workload(cli: Cli) -> Result<(), String> {
    let payload_bytes =
        parse_positive_u64(cli.size.as_deref().unwrap_or("4096"), "text_payload_bytes")?;
    if payload_bytes > MAX_GRAPH_TEXT_BYTES {
        return Err("text_payload_bytes_exceed_limit".to_owned());
    }
    let payload_len = usize::try_from(payload_bytes)
        .map_err(|_| "text_payload_bytes_unaddressable".to_owned())?;
    let payload = deterministic_text_payload(payload_len);
    let catalog =
        reference_kernel_catalog().map_err(|error| format!("{}: {}", error.code, error.message))?;
    let project = text_source_sink_project(&payload);
    let requests = BTreeMap::from([(
        "text_output".to_owned(),
        vec![EvaluationRequest::At {
            time: MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        }],
    )]);
    let expansion_limits = RequestExpansionLimits {
        max_items_per_upstream_request: NonZeroUsize::new(8).unwrap(),
        max_requests_per_node: NonZeroUsize::new(8).unwrap(),
        max_total_requests: NonZeroUsize::new(32).unwrap(),
    };
    let execution_limits = CpuExecutionLimits {
        max_in_flight: NonZeroUsize::new(2).unwrap(),
        max_cpu_threads: NonZeroU16::new(2).unwrap(),
        max_memory_bytes: text_working_set_limit(payload.capacity())?,
    };

    // Validate the full graph path before warm-up or measurement.
    let (correctness_result, _) = execute_coordinator_sample(
        &catalog,
        &project,
        &requests,
        expansion_limits,
        execution_limits,
    )?;
    verify_coordinator_result(&correctness_result, &payload)?;

    for _ in 0..cli.warmup {
        let (result, _) = execute_coordinator_sample(
            &catalog,
            &project,
            &requests,
            expansion_limits,
            execution_limits,
        )?;
        verify_coordinator_result(&result, &payload)?;
    }

    let mut stage_samples = BTreeMap::from([
        ("planning", Vec::with_capacity(cli.samples)),
        ("binding", Vec::with_capacity(cli.samples)),
        ("request_expansion", Vec::with_capacity(cli.samples)),
        ("coordinator_execution", Vec::with_capacity(cli.samples)),
        ("end_to_end", Vec::with_capacity(cli.samples)),
    ]);
    for _ in 0..cli.samples {
        let (result, stages) = execute_coordinator_sample(
            &catalog,
            &project,
            &requests,
            expansion_limits,
            execution_limits,
        )?;
        verify_coordinator_result(&result, &payload)?;
        stage_samples
            .get_mut("planning")
            .unwrap()
            .push(stages.planning_ns);
        stage_samples
            .get_mut("binding")
            .unwrap()
            .push(stages.binding_ns);
        stage_samples
            .get_mut("request_expansion")
            .unwrap()
            .push(stages.request_expansion_ns);
        stage_samples
            .get_mut("coordinator_execution")
            .unwrap()
            .push(stages.coordinator_execution_ns);
        stage_samples
            .get_mut("end_to_end")
            .unwrap()
            .push(stages.end_to_end_ns);
    }

    let logical_bytes = payload_bytes
        .checked_mul(2)
        .ok_or_else(|| "benchmark_processed_bytes_overflow".to_owned())?;
    let coordinator_samples = stage_samples
        .get("coordinator_execution")
        .expect("coordinator stage is always collected")
        .to_vec();
    let latency_ns = latency_report(&coordinator_samples);
    let throughput = stage_throughput_report(&coordinator_samples, 1, logical_bytes)?;
    let stage_measurements = stage_samples
        .into_iter()
        .map(|(name, samples)| {
            Ok((
                name.to_owned(),
                build_stage_measurement_report(&samples, 1, logical_bytes)?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>, String>>()?;

    let report = BenchmarkReport {
        schema_version: 1,
        workload: WorkloadReport {
            id: GRAPH_TEXT_WORKLOAD_ID.to_owned(),
            version: WORKLOAD_VERSION,
            mode: "coordinator_execution",
            parameters: json!({"payload_bytes": payload_bytes}),
            dimensions: json!({
                "nodes": 2,
                "connections": 1,
                "root_outputs": 1,
                "payload_bytes": payload_bytes
            }),
            format: "UTF-8 ASCII text".to_owned(),
            input_seed: INPUT_SEED,
            request: json!({
                "kind": "At",
                "time": {
                    "ticks": 0,
                    "timebase": {"numerator": 30, "denominator": 1}
                }
            }),
            input_bytes: payload_bytes,
            output_bytes: payload_bytes,
            logical_processed_bytes_per_invocation: logical_bytes,
            work_unit: "requests".to_owned(),
            work_per_invocation: 1,
            implementation_id: "aevum.runtime.cpu_execution_coordinator".to_owned(),
            implementation_version: 1,
            backend_id: REFERENCE_BACKEND_ID.to_owned(),
            secondary_work_unit: None,
            secondary_work_per_invocation: None,
            resource_limits: json!({
                "max_cpu_threads": execution_limits.max_cpu_threads.get(),
                "max_in_flight": execution_limits.max_in_flight.get(),
                "max_memory_bytes": execution_limits.max_memory_bytes
            }),
        },
        measurement: MeasurementReport {
            repetition_index: cli.repetition_index,
            warmup_samples: cli.warmup,
            measured_samples: cli.samples,
            operations_per_sample: 1,
            latency_ns,
            throughput,
            raw_sample_durations_ns: coordinator_samples,
            stage_measurements,
        },
        environment: environment_report(),
        memory: MemoryReport {
            allocation_count: None,
            allocated_bytes: None,
            peak_resident_set_bytes: None,
            retained_media_bytes: None,
            unavailable_reasons: vec![
                "allocator instrumentation is not enabled for the initial harness".to_owned(),
                "peak RSS is not collected by the portable harness".to_owned(),
                "cache retention is not integrated into this workload".to_owned(),
            ],
        },
    };
    write_report(report, cli.output)
}

fn deterministic_text_payload(byte_len: usize) -> String {
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let seed = usize::try_from(INPUT_SEED).unwrap_or(0);
    let bytes = (0..byte_len)
        .map(|index| ALPHABET[(index.wrapping_mul(37).wrapping_add(seed)) % ALPHABET.len()])
        .collect::<Vec<_>>();
    String::from_utf8(bytes).expect("the benchmark alphabet is ASCII")
}

fn text_source_sink_project(payload: &str) -> Project {
    Project {
        format_version: PROJECT_FORMAT_VERSION,
        id: "benchmark-text-source-sink".to_owned(),
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
        graph: Graph {
            nodes: vec![
                Node {
                    id: "source".to_owned(),
                    kind: "reference.text_source".to_owned(),
                    definition_version: 1,
                    parameters: Map::from_iter([("text".to_owned(), json!(payload))]),
                },
                Node {
                    id: "sink".to_owned(),
                    kind: "reference.text_sink".to_owned(),
                    definition_version: 1,
                    parameters: Map::new(),
                },
            ],
            connections: vec![Connection {
                from_node: "source".to_owned(),
                from_port: "text".to_owned(),
                to_node: "sink".to_owned(),
                to_port: "text".to_owned(),
            }],
            outputs: vec![Output {
                id: "text_output".to_owned(),
                node: "sink".to_owned(),
                port: "text".to_owned(),
            }],
        },
    }
}

fn text_working_set_limit(payload_capacity: usize) -> Result<u64, String> {
    let capacity = u64::try_from(payload_capacity)
        .map_err(|_| "text_payload_capacity_unaddressable".to_owned())?;
    capacity
        .checked_mul(2)
        .ok_or_else(|| "text_payload_working_set_overflow".to_owned())
}

fn execute_coordinator_sample(
    catalog: &ReferenceKernelCatalog,
    project: &Project,
    requests: &BTreeMap<String, Vec<EvaluationRequest>>,
    expansion_limits: RequestExpansionLimits,
    execution_limits: CpuExecutionLimits,
) -> Result<(CpuExecutionResult, CoordinatorStageDurations), String> {
    let overrides = HashMap::new();
    let end_to_end_start = Instant::now();

    let planning_start = Instant::now();
    let planning = plan_project(project, &catalog.node_registry, &overrides);
    let planning_ns = planning_start.elapsed().as_nanos();
    let plan = planning.plan.ok_or_else(|| {
        let issues = planning
            .issues
            .iter()
            .map(|issue| format!("{} at {}: {}", issue.code, issue.path, issue.message))
            .collect::<Vec<_>>()
            .join("; ");
        format!("benchmark_project_plan_failed: {issues}")
    })?;

    let plan_for_binding = plan.clone();
    let binding_start = Instant::now();
    let bound = bind_execution_plan(
        plan_for_binding,
        project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        REFERENCE_BACKEND_ID,
        &overrides,
    )
    .map_err(|error| format!("benchmark_execution_bind_failed: {error:?}"))?;
    let binding_ns = binding_start.elapsed().as_nanos();

    let expansion_start = Instant::now();
    let expansion = expand_execution_request_graph(&plan, requests, expansion_limits)
        .map_err(|error| format!("benchmark_request_expansion_failed: {error:?}"))?;
    let request_expansion_ns = expansion_start.elapsed().as_nanos();

    let expansion_for_execution = expansion.clone();
    let coordinator_start = Instant::now();
    let coordinator =
        CpuExecutionCoordinator::new(&bound, expansion_for_execution, execution_limits)
            .map_err(|error| format!("benchmark_coordinator_create_failed: {error:?}"))?;
    let result = block_on(coordinator);
    let coordinator_execution_ns = coordinator_start.elapsed().as_nanos();
    let end_to_end_ns = end_to_end_start.elapsed().as_nanos();

    Ok((
        result,
        CoordinatorStageDurations {
            planning_ns,
            binding_ns,
            request_expansion_ns,
            coordinator_execution_ns,
            end_to_end_ns,
        },
    ))
}

fn verify_coordinator_result(
    result: &CpuExecutionResult,
    expected_text: &str,
) -> Result<(), String> {
    if result.cancelled {
        return Err("benchmark_coordinator_cancelled".to_owned());
    }
    if !result.diagnostics.is_empty() {
        return Err(format!(
            "benchmark_coordinator_diagnostics: {:#?}",
            result.diagnostics
        ));
    }
    if result.requests.len() != 2
        || result
            .requests
            .iter()
            .any(|request| request.state != RequestWorkState::Succeeded)
    {
        return Err(format!(
            "benchmark_coordinator_request_states: {:#?}",
            result.requests
        ));
    }
    if result.root_outputs.len() != 1 {
        return Err("benchmark_coordinator_root_output_count_mismatch".to_owned());
    }
    let output = result
        .root_outputs
        .iter()
        .find(|output| output.output_id == "text_output")
        .ok_or_else(|| "benchmark_coordinator_root_output_missing".to_owned())?;
    if output.values.len() != 1 {
        return Err("benchmark_coordinator_root_value_count_mismatch".to_owned());
    }
    let MediaValue::Text(actual) = &output.values[0] else {
        return Err("benchmark_coordinator_output_type_mismatch".to_owned());
    };
    if actual != expected_text {
        return Err("benchmark_coordinator_payload_mismatch".to_owned());
    }
    Ok(())
}

fn build_stage_measurement_report(
    samples: &[u128],
    work_per_invocation: u64,
    logical_bytes_per_invocation: u64,
) -> Result<StageMeasurementReport, String> {
    if samples.is_empty() {
        return Err("benchmark_stage_has_no_samples".to_owned());
    }
    Ok(StageMeasurementReport {
        latency_ns: latency_report(samples),
        throughput: stage_throughput_report(
            samples,
            work_per_invocation,
            logical_bytes_per_invocation,
        )?,
        raw_sample_durations_ns: samples.to_vec(),
    })
}

fn stage_throughput_report(
    samples: &[u128],
    work_per_invocation: u64,
    logical_bytes_per_invocation: u64,
) -> Result<ThroughputReport, String> {
    if samples.is_empty() {
        return Err("benchmark_stage_has_no_samples".to_owned());
    }
    let total_duration_ns = samples
        .iter()
        .try_fold(0u128, |total, sample| total.checked_add(*sample))
        .ok_or_else(|| "benchmark_duration_overflow".to_owned())?;
    let sample_count =
        u64::try_from(samples.len()).map_err(|_| "benchmark_sample_count_overflow".to_owned())?;
    let total_work = work_per_invocation
        .checked_mul(sample_count)
        .ok_or_else(|| "benchmark_work_count_overflow".to_owned())?;
    let processed_bytes = logical_bytes_per_invocation
        .checked_mul(sample_count)
        .ok_or_else(|| "benchmark_processed_bytes_overflow".to_owned())?;
    let seconds = total_duration_ns.max(1) as f64 / 1_000_000_000.0;
    Ok(ThroughputReport {
        total_work,
        work_per_second: total_work as f64 / seconds,
        logical_bytes_per_second: processed_bytes as f64 / seconds,
        secondary_work_unit: None,
        secondary_work_per_second: None,
        total_measured_duration_ns: total_duration_ns,
    })
}

fn report_file_content(json: &str) -> String {
    format!("{json}\n")
}

fn write_report(report: BenchmarkReport, output: Option<PathBuf>) -> Result<(), String> {
    let json = serde_json::to_string_pretty(&report)
        .map_err(|error| format!("benchmark_report_serialize_failed: {error}"))?;
    match output {
        Some(path) => {
            fs::write(&path, report_file_content(&json))
                .map_err(|error| format!("{}: {error}", path.display()))?;
        }
        None => println!("{json}"),
    }
    Ok(())
}

fn parse_cli() -> Result<Cli, String> {
    let mut workload = None;
    let mut size = None;
    let mut warmup = 20usize;
    let mut samples = 1_000usize;
    let mut repetition_index = 0u32;
    let mut output = None;
    let mut args = env::args().skip(1);

    while let Some(argument) = args.next() {
        match argument.as_str() {
            "--workload" => workload = Some(next_value(&mut args, "--workload")?),
            "--size" => size = Some(next_value(&mut args, "--size")?),
            "--warmup" => {
                warmup = next_value(&mut args, "--warmup")?
                    .parse()
                    .map_err(|_| "invalid_warmup_count".to_owned())?;
            }
            "--samples" => {
                samples = next_value(&mut args, "--samples")?
                    .parse()
                    .map_err(|_| "invalid_sample_count".to_owned())?;
            }
            "--repetition" => {
                repetition_index = next_value(&mut args, "--repetition")?
                    .parse()
                    .map_err(|_| "invalid_repetition_index".to_owned())?;
            }
            "--output" => output = Some(PathBuf::from(next_value(&mut args, "--output")?)),
            unknown => return Err(format!("unknown_argument: {unknown}")),
        }
    }

    if samples == 0 || samples > 100_000 || warmup > 10_000 {
        return Err("sample_counts_out_of_range".to_owned());
    }
    Ok(Cli {
        workload: workload.ok_or_else(|| "missing_required_argument: --workload".to_owned())?,
        size,
        warmup,
        samples,
        repetition_index,
        output,
    })
}

fn next_value(args: &mut impl Iterator<Item = String>, option: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("missing_argument_value: {option}"))
}

fn build_case(
    catalog: &ReferenceKernelCatalog,
    workload: &str,
    size: Option<&str>,
) -> Result<WorkloadCase, String> {
    match workload {
        "image.rgba8.invert" => {
            let (width, height) = parse_dimensions(size.unwrap_or("1280x720"))?;
            build_image_case(catalog, width, height)
        }
        "audio.f32.gain.interleaved" => {
            let frames = parse_positive_u64(size.unwrap_or("1024"), "audio_frame_count")?;
            build_audio_case(catalog, frames, true)
        }
        "audio.f32.gain.planar" => {
            let frames = parse_positive_u64(size.unwrap_or("1024"), "audio_frame_count")?;
            build_audio_case(catalog, frames, false)
        }
        "geometry.f32.translate" => {
            let vertices = parse_positive_u64(size.unwrap_or("100000"), "vertex_count")?;
            build_geometry_case(catalog, vertices)
        }
        _ => Err(format!("unsupported_workload: {workload}")),
    }
}

fn parse_dimensions(value: &str) -> Result<(u32, u32), String> {
    let (width, height) = value
        .split_once('x')
        .ok_or_else(|| "image_size_must_be_width_x_height".to_owned())?;
    let width = width
        .parse::<u32>()
        .map_err(|_| "invalid_image_width".to_owned())?;
    let height = height
        .parse::<u32>()
        .map_err(|_| "invalid_image_height".to_owned())?;
    if width == 0 || height == 0 {
        return Err("image_dimensions_must_be_positive".to_owned());
    }
    Ok((width, height))
}

fn parse_positive_u64(value: &str, name: &str) -> Result<u64, String> {
    let parsed = value
        .parse::<u64>()
        .map_err(|_| format!("invalid_{name}"))?;
    if parsed == 0 {
        return Err(format!("{name}_must_be_positive"));
    }
    Ok(parsed)
}

fn make_executor(
    catalog: &ReferenceKernelCatalog,
    kind: &str,
    node_id: &str,
    parameters: Map<String, Value>,
) -> Result<(KernelExecutor, aevum_runtime::KernelDescriptor), String> {
    let definition = catalog
        .node_registry
        .inspect(kind, 1)
        .ok_or_else(|| format!("reference_node_definition_missing: {kind}@1"))?
        .clone();
    let factory = catalog
        .kernel_registry
        .resolve(
            &KernelKey {
                node_kind: kind.to_owned(),
                node_definition_version: 1,
            },
            REFERENCE_BACKEND_ID,
            &HashMap::new(),
        )
        .map_err(|error| format!("{}: {}", error.code, error.message))?;
    let descriptor = factory.descriptor().clone();
    let executor =
        KernelExecutor::new(factory, Arc::new(definition), node_id, Arc::new(parameters))
            .map_err(|error| format!("kernel_executor_bind_failed: {error:?}"))?;
    Ok((executor, descriptor))
}

fn cpu_view(bytes: Vec<u8>) -> Result<aevum_runtime::BufferView, String> {
    let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
    buffer
        .view(0, buffer.byte_len())
        .map_err(|error| format!("{}: {}", error.code, error.message))
}

fn at_request() -> EvaluationRequest {
    EvaluationRequest::At {
        time: MediaTime {
            ticks: 0,
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
        },
    }
}

fn image_descriptor_for(width: u32, height: u32) -> ImageDescriptor {
    ImageDescriptor {
        width,
        height,
        pixel_format: PixelFormat::Rgba8,
        color: ColorEncoding {
            primaries: ColorPrimaries::Bt709,
            transfer: TransferFunction::Srgb,
            matrix: MatrixCoefficients::Identity,
            range: ColorRange::Full,
        },
        alpha_mode: AlphaMode::Straight,
    }
}

fn build_image_case(
    catalog: &ReferenceKernelCatalog,
    width: u32,
    height: u32,
) -> Result<WorkloadCase, String> {
    let row_stride_u64 = u64::from(width)
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(16))
        .ok_or_else(|| "image_row_stride_overflow".to_owned())?;
    let byte_len = row_stride_u64
        .checked_mul(u64::from(height))
        .ok_or_else(|| "image_buffer_size_overflow".to_owned())?;
    if byte_len > MAX_INPUT_BYTES {
        return Err("workload_exceeds_max_input_bytes".to_owned());
    }
    let row_stride =
        usize::try_from(row_stride_u64).map_err(|_| "image_row_stride_unaddressable".to_owned())?;
    let byte_len =
        usize::try_from(byte_len).map_err(|_| "image_buffer_unaddressable".to_owned())?;
    let mut source = vec![0xCD; byte_len];
    for y in 0..height as usize {
        for x in 0..width as usize {
            let base = y * row_stride + x * 4;
            for channel in 0..4 {
                source[base + channel] =
                    ((x as u64 * 17 + y as u64 * 29 + channel as u64 * 61 + INPUT_SEED) % 256)
                        as u8;
            }
        }
    }

    let descriptor = image_descriptor_for(width, height);
    let image = ImageFrame::new(
        descriptor,
        vec![ImagePlane {
            buffer: cpu_view(source.clone())?,
            width,
            height,
            row_stride: row_stride_u64,
            pixel_stride: 4,
        }],
    )
    .map_err(|error| format!("{}: {}", error.code, error.message))?;
    let (executor, kernel_descriptor) = make_executor(
        catalog,
        "reference.image_invert",
        "benchmark-image",
        Map::new(),
    )?;
    let inputs =
        std::collections::BTreeMap::from([("image".to_owned(), vec![MediaValue::Image(image)])]);
    let pixels = u64::from(width)
        .checked_mul(u64::from(height))
        .ok_or_else(|| "image_pixel_count_overflow".to_owned())?;

    Ok(WorkloadCase {
        executor,
        request: at_request(),
        inputs,
        expected: ExpectedOutput::Image {
            source,
            descriptor: image_descriptor_for(width, height),
            width,
            height,
            row_stride,
        },
        id: "image.rgba8.invert",
        parameters: json!({}),
        dimensions: json!({
            "width": width,
            "height": height,
            "row_stride_bytes": row_stride_u64,
            "pixel_stride_bytes": 4
        }),
        format: "rgba8",
        request_description: json!({
            "kind": "at",
            "time": { "ticks": 0, "timebase": { "numerator": 30, "denominator": 1 } }
        }),
        input_bytes: byte_len as u64,
        output_bytes: byte_len as u64,
        work_unit: "pixels",
        work_per_invocation: pixels,
        secondary_work: None,
        implementation_id: kernel_descriptor.implementation_id,
        implementation_version: kernel_descriptor.implementation_version,
        backend_id: kernel_descriptor.backend_id,
    })
}

fn build_audio_case(
    catalog: &ReferenceKernelCatalog,
    frames: u64,
    interleaved: bool,
) -> Result<WorkloadCase, String> {
    let channels = 2u64;
    let plane_count = if interleaved { 1 } else { 2 };
    let samples_per_plane = if interleaved {
        frames.checked_mul(channels)
    } else {
        Some(frames)
    }
    .ok_or_else(|| "audio_sample_count_overflow".to_owned())?;
    let bytes_per_plane = samples_per_plane
        .checked_mul(4)
        .ok_or_else(|| "audio_buffer_size_overflow".to_owned())?;
    let total_bytes = bytes_per_plane
        .checked_mul(plane_count)
        .ok_or_else(|| "audio_buffer_size_overflow".to_owned())?;
    if total_bytes > MAX_INPUT_BYTES {
        return Err("workload_exceeds_max_input_bytes".to_owned());
    }

    let mut source_planes = Vec::with_capacity(plane_count as usize);
    let mut buffers = Vec::with_capacity(plane_count as usize);
    for plane_index in 0..plane_count {
        let mut samples = Vec::with_capacity(
            usize::try_from(samples_per_plane)
                .map_err(|_| "audio_sample_count_unaddressable".to_owned())?,
        );
        let mut bytes = Vec::with_capacity(
            usize::try_from(bytes_per_plane)
                .map_err(|_| "audio_buffer_unaddressable".to_owned())?,
        );
        for index in 0..samples_per_plane {
            let channel = if interleaved {
                index % channels
            } else {
                plane_index
            };
            let frame = if interleaved { index / channels } else { index };
            let sample = (((frame * 5 + channel * 3 + INPUT_SEED) % 17) as i32 - 8) as f32 / 4.0;
            samples.push(sample);
            bytes.extend_from_slice(&sample.to_le_bytes());
        }
        source_planes.push(samples);
        buffers.push(cpu_view(bytes)?);
    }

    let timestamp = MediaTime {
        ticks: 0,
        timebase: Rational {
            numerator: 48_000,
            denominator: 1,
        },
    };
    let descriptor = AudioDescriptor {
        sample_rate: 48_000,
        channel_layout: AudioChannelLayout::Stereo,
        sample_format: AudioSampleFormat::F32,
        interleaved,
    };
    let audio = AudioBlock::new(descriptor, frames, timestamp.clone(), buffers)
        .map_err(|error| format!("{}: {}", error.code, error.message))?;
    let (executor, kernel_descriptor) = make_executor(
        catalog,
        "reference.audio_gain",
        "benchmark-audio",
        Map::from_iter([("gain".to_owned(), json!(0.5))]),
    )?;
    let inputs = std::collections::BTreeMap::from([(
        "audio".to_owned(),
        vec![MediaValue::AudioBlock(audio)],
    )]);
    let samples = frames
        .checked_mul(channels)
        .ok_or_else(|| "audio_sample_count_overflow".to_owned())?;

    Ok(WorkloadCase {
        executor,
        request: EvaluationRequest::AudioSamples {
            timestamp: timestamp.clone(),
            sample_rate: 48_000,
            frames,
        },
        inputs,
        expected: ExpectedOutput::Audio {
            source_planes,
            descriptor,
            frames,
            timestamp,
        },
        id: if interleaved {
            "audio.f32.gain.interleaved"
        } else {
            "audio.f32.gain.planar"
        },
        parameters: json!({ "gain": 0.5 }),
        dimensions: json!({
            "sample_rate": 48_000,
            "channels": 2,
            "frames_per_block": frames,
            "planes": plane_count
        }),
        format: if interleaved {
            "f32_interleaved_stereo"
        } else {
            "f32_planar_stereo"
        },
        request_description: json!({
            "kind": "audio_samples",
            "timestamp": { "ticks": 0, "timebase": { "numerator": 48_000, "denominator": 1 } },
            "sample_rate": 48_000,
            "frames": frames
        }),
        input_bytes: total_bytes,
        output_bytes: total_bytes,
        work_unit: "audio_frames",
        work_per_invocation: frames,
        secondary_work: Some(("audio_samples".to_owned(), samples)),
        implementation_id: kernel_descriptor.implementation_id,
        implementation_version: kernel_descriptor.implementation_version,
        backend_id: kernel_descriptor.backend_id,
    })
}

fn build_geometry_case(
    catalog: &ReferenceKernelCatalog,
    vertices: u64,
) -> Result<WorkloadCase, String> {
    let position_bytes = vertices
        .checked_mul(12)
        .ok_or_else(|| "geometry_buffer_size_overflow".to_owned())?;
    let color_bytes = vertices
        .checked_mul(4)
        .ok_or_else(|| "geometry_buffer_size_overflow".to_owned())?;
    let total_bytes = position_bytes
        .checked_add(color_bytes)
        .ok_or_else(|| "geometry_buffer_size_overflow".to_owned())?;
    if total_bytes > MAX_INPUT_BYTES {
        return Err("workload_exceeds_max_input_bytes".to_owned());
    }
    let vertex_count =
        usize::try_from(vertices).map_err(|_| "geometry_vertex_count_unaddressable".to_owned())?;
    let mut positions = Vec::with_capacity(vertex_count * 3);
    let mut position_data = Vec::with_capacity(
        usize::try_from(position_bytes).map_err(|_| "geometry_buffer_unaddressable".to_owned())?,
    );
    let mut colors = Vec::with_capacity(vertex_count * 4);
    for vertex in 0..vertices {
        let base = vertex as f32;
        let value = [base * 0.125, base * 0.25, base * 0.5];
        positions.extend_from_slice(&value);
        for component in value {
            position_data.extend_from_slice(&component.to_le_bytes());
        }
        colors.extend_from_slice(&[
            (vertex % 251) as u8,
            ((vertex + 73) % 251) as u8,
            ((vertex + 149) % 251) as u8,
            255,
        ]);
    }

    let geometry = GeometryBuffer::new(
        PrimitiveTopology::Points,
        vertices,
        vec![
            GeometryAttribute {
                semantic: aevum_runtime::AttributeSemantic::Position,
                components: 3,
                format: ComponentFormat::F32,
                offset: 0,
                stride: 12,
                buffer: cpu_view(position_data)?,
            },
            GeometryAttribute {
                semantic: aevum_runtime::AttributeSemantic::Color(0),
                components: 4,
                format: ComponentFormat::U8,
                offset: 0,
                stride: 4,
                buffer: cpu_view(colors.clone())?,
            },
        ],
        None,
    )
    .map_err(|error| format!("{}: {}", error.code, error.message))?;
    let (executor, kernel_descriptor) = make_executor(
        catalog,
        "reference.geometry_translate",
        "benchmark-geometry",
        Map::from_iter([("offset".to_owned(), json!([1.0, -2.0, 0.5]))]),
    )?;
    let inputs = std::collections::BTreeMap::from([(
        "geometry".to_owned(),
        vec![MediaValue::Geometry(geometry)],
    )]);

    Ok(WorkloadCase {
        executor,
        request: at_request(),
        inputs,
        expected: ExpectedOutput::Geometry {
            positions,
            colors,
            vertices,
            offset: [1.0, -2.0, 0.5],
        },
        id: "geometry.f32.translate",
        parameters: json!({ "offset": [1.0, -2.0, 0.5] }),
        dimensions: json!({
            "vertices": vertices,
            "position_components": 3,
            "color_components": 4
        }),
        format: "f32_position_u8_color",
        request_description: json!({
            "kind": "at",
            "time": { "ticks": 0, "timebase": { "numerator": 30, "denominator": 1 } }
        }),
        input_bytes: total_bytes,
        output_bytes: total_bytes,
        work_unit: "vertices",
        work_per_invocation: vertices,
        secondary_work: None,
        implementation_id: kernel_descriptor.implementation_id,
        implementation_version: kernel_descriptor.implementation_version,
        backend_id: kernel_descriptor.backend_id,
    })
}

impl WorkloadCase {
    fn verify(&self, outputs: &KernelOutputs) -> Result<(), String> {
        match &self.expected {
            ExpectedOutput::Image {
                source,
                descriptor,
                width,
                height,
                row_stride,
            } => {
                let image = single_output(outputs, "image")?;
                let MediaValue::Image(image) = image else {
                    return Err("image_workload_output_type_mismatch".to_owned());
                };
                if image.descriptor() != descriptor || image.planes().len() != 1 {
                    return Err("image_workload_output_descriptor_mismatch".to_owned());
                }
                let plane = &image.planes()[0];
                if plane.row_stride != *row_stride as u64
                    || plane.pixel_stride != 4
                    || plane.width != *width
                    || plane.height != *height
                {
                    return Err("image_workload_output_layout_mismatch".to_owned());
                }
                let actual = plane
                    .buffer
                    .cpu_bytes()
                    .ok_or_else(|| "image_workload_output_not_cpu_readable".to_owned())?;
                let mut expected = source.clone();
                for y in 0..*height as usize {
                    for x in 0..*width as usize {
                        let base = y * row_stride + x * 4;
                        for channel in 0..3 {
                            expected[base + channel] = 255 - expected[base + channel];
                        }
                    }
                }
                if actual != expected {
                    return Err("image_workload_pixel_or_padding_mismatch".to_owned());
                }
            }
            ExpectedOutput::Audio {
                source_planes,
                descriptor,
                frames,
                timestamp,
            } => {
                let audio = single_output(outputs, "audio")?;
                let MediaValue::AudioBlock(audio) = audio else {
                    return Err("audio_workload_output_type_mismatch".to_owned());
                };
                if audio.descriptor() != *descriptor
                    || audio.frames() != *frames
                    || audio.timestamp() != timestamp
                    || audio.planes().len() != source_planes.len()
                {
                    return Err("audio_workload_output_descriptor_mismatch".to_owned());
                }
                for (plane_index, (plane, source)) in
                    audio.planes().iter().zip(source_planes).enumerate()
                {
                    let actual = plane
                        .cpu_bytes()
                        .ok_or_else(|| "audio_workload_output_not_cpu_readable".to_owned())?;
                    if actual.len() != source.len() * 4 {
                        return Err(format!("audio_workload_plane_{plane_index}_size_mismatch"));
                    }
                    for (sample_index, (bytes, input)) in
                        actual.chunks_exact(4).zip(source).enumerate()
                    {
                        let value =
                            f32::from_le_bytes(bytes.try_into().expect("four-byte F32 sample"));
                        if value.to_bits() != (*input * 0.5).to_bits() {
                            return Err(format!(
                                "audio_workload_sample_mismatch: plane={}, sample={}",
                                plane_index, sample_index
                            ));
                        }
                    }
                }
            }
            ExpectedOutput::Geometry {
                positions,
                colors,
                vertices,
                offset,
            } => {
                let geometry = single_output(outputs, "geometry")?;
                let MediaValue::Geometry(geometry) = geometry else {
                    return Err("geometry_workload_output_type_mismatch".to_owned());
                };
                if geometry.vertex_count() != *vertices
                    || geometry.topology() != PrimitiveTopology::Points
                    || geometry.attributes().len() != 2
                    || geometry.indices().is_some()
                {
                    return Err("geometry_workload_output_descriptor_mismatch".to_owned());
                }
                let position = geometry
                    .attributes()
                    .iter()
                    .find(|attribute| {
                        attribute.semantic == aevum_runtime::AttributeSemantic::Position
                    })
                    .ok_or_else(|| "geometry_workload_position_missing".to_owned())?;
                let color = geometry
                    .attributes()
                    .iter()
                    .find(|attribute| {
                        attribute.semantic == aevum_runtime::AttributeSemantic::Color(0)
                    })
                    .ok_or_else(|| "geometry_workload_color_missing".to_owned())?;
                if position.format != ComponentFormat::F32
                    || position.components != 3
                    || position.offset != 0
                    || position.stride != 12
                    || color.format != ComponentFormat::U8
                    || color.components != 4
                    || color.stride != 4
                {
                    return Err("geometry_workload_attribute_layout_mismatch".to_owned());
                }
                let actual_positions = position
                    .buffer
                    .cpu_bytes()
                    .ok_or_else(|| "geometry_workload_position_not_cpu_readable".to_owned())?;
                if actual_positions.len() != positions.len() * 4 {
                    return Err("geometry_workload_position_size_mismatch".to_owned());
                }
                for (index, (bytes, input)) in
                    actual_positions.chunks_exact(4).zip(positions).enumerate()
                {
                    let actual = f32::from_le_bytes(bytes.try_into().expect("four-byte F32"));
                    let axis = index % 3;
                    if actual.to_bits() != (*input + offset[axis]).to_bits() {
                        return Err(format!(
                            "geometry_workload_position_mismatch: component={index}"
                        ));
                    }
                }
                let actual_colors = color
                    .buffer
                    .cpu_bytes()
                    .ok_or_else(|| "geometry_workload_color_not_cpu_readable".to_owned())?;
                if actual_colors != colors {
                    return Err("geometry_workload_non_position_attribute_changed".to_owned());
                }
            }
        }
        Ok(())
    }
}

fn single_output<'a>(outputs: &'a KernelOutputs, port: &str) -> Result<&'a MediaValue, String> {
    let values = outputs
        .get(port)
        .ok_or_else(|| format!("benchmark_output_port_missing: {port}"))?;
    if values.len() != 1 {
        return Err(format!("benchmark_output_cardinality_mismatch: {port}"));
    }
    Ok(&values[0])
}

fn execute_once(case: &WorkloadCase) -> Result<(KernelOutputs, u128), String> {
    let inputs = case.inputs.clone();
    let request = case.request.clone();
    let cancellation = CancellationToken::new();
    let start = Instant::now();
    let outputs = block_on(
        case.executor
            .execute(request, inputs, None, None, cancellation),
    )
    .map_err(|error| format!("benchmark_kernel_execution_failed: {error:?}"))?;
    Ok((outputs, start.elapsed().as_nanos()))
}

fn block_on<F: Future>(future: F) -> F::Output {
    let mut context = Context::from_waker(Waker::noop());
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

fn build_report(
    case: &WorkloadCase,
    warmup_samples: usize,
    repetition_index: u32,
    durations: Vec<u128>,
) -> Result<BenchmarkReport, String> {
    if durations.is_empty() {
        return Err("benchmark_has_no_samples".to_owned());
    }
    let latency = latency_report(&durations);
    let total_duration_ns = durations
        .iter()
        .try_fold(0u128, |total, sample| total.checked_add(*sample))
        .ok_or_else(|| "benchmark_duration_overflow".to_owned())?;
    let total_work = case
        .work_per_invocation
        .checked_mul(durations.len() as u64)
        .ok_or_else(|| "benchmark_work_count_overflow".to_owned())?;
    let processed_bytes = case
        .input_bytes
        .checked_add(case.output_bytes)
        .and_then(|bytes| bytes.checked_mul(durations.len() as u64))
        .ok_or_else(|| "benchmark_processed_bytes_overflow".to_owned())?;
    let seconds = total_duration_ns.max(1) as f64 / 1_000_000_000.0;
    let throughput = ThroughputReport {
        total_work,
        work_per_second: total_work as f64 / seconds,
        logical_bytes_per_second: processed_bytes as f64 / seconds,
        secondary_work_unit: case.secondary_work.as_ref().map(|(unit, _)| unit.clone()),
        secondary_work_per_second: case
            .secondary_work
            .as_ref()
            .map(|(_, count)| *count as f64 * durations.len() as f64 / seconds),
        total_measured_duration_ns: total_duration_ns,
    };

    Ok(BenchmarkReport {
        schema_version: 1,
        workload: WorkloadReport {
            id: case.id.to_owned(),
            version: WORKLOAD_VERSION,
            mode: "kernel_invocation",
            parameters: case.parameters.clone(),
            dimensions: case.dimensions.clone(),
            format: case.format.to_owned(),
            input_seed: INPUT_SEED,
            request: case.request_description.clone(),
            input_bytes: case.input_bytes,
            output_bytes: case.output_bytes,
            logical_processed_bytes_per_invocation: case.input_bytes + case.output_bytes,
            work_unit: case.work_unit.to_owned(),
            work_per_invocation: case.work_per_invocation,
            implementation_id: case.implementation_id.clone(),
            implementation_version: case.implementation_version,
            backend_id: case.backend_id.clone(),
            secondary_work_unit: case.secondary_work.as_ref().map(|(unit, _)| unit.clone()),
            secondary_work_per_invocation: case.secondary_work.as_ref().map(|(_, count)| *count),
            resource_limits: json!({
                "max_cpu_threads": 1,
                "max_in_flight": 1,
                "max_memory_bytes": 0
            }),
        },
        measurement: MeasurementReport {
            repetition_index,
            warmup_samples,
            measured_samples: durations.len(),
            operations_per_sample: 1,
            latency_ns: latency,
            throughput,
            raw_sample_durations_ns: durations,
            stage_measurements: BTreeMap::new(),
        },
        environment: environment_report(),
        memory: MemoryReport {
            allocation_count: None,
            allocated_bytes: None,
            peak_resident_set_bytes: None,
            retained_media_bytes: None,
            unavailable_reasons: vec![
                "allocator instrumentation is not enabled for this harness".to_owned(),
                "peak RSS is not collected by the portable initial harness".to_owned(),
                "cache retention is not integrated into this workload".to_owned(),
            ],
        },
    })
}

fn latency_report(samples: &[u128]) -> LatencyReport {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let sum = samples.iter().map(|sample| *sample as f64).sum::<f64>();
    LatencyReport {
        minimum: sorted[0],
        p50: nearest_rank(&sorted, 0.50),
        p95: nearest_rank(&sorted, 0.95),
        p99: nearest_rank(&sorted, 0.99),
        maximum: *sorted.last().expect("non-empty samples"),
        mean: sum / samples.len() as f64,
    }
}

fn nearest_rank(sorted: &[u128], percentile: f64) -> u128 {
    let rank = (percentile * sorted.len() as f64).ceil() as usize;
    sorted[rank.saturating_sub(1).min(sorted.len() - 1)]
}

fn environment_report() -> EnvironmentReport {
    let available_memory = available_memory_bytes();
    let logical_cpus = logical_cpu_count();
    let physical_cpus = physical_cpu_count();
    let available_parallelism = std::thread::available_parallelism()
        .ok()
        .map(|count| count.get());
    let os_version = operating_system_version();
    let kernel = kernel_version();
    let cpu_model = cpu_vendor_model();
    let commit = optional_build_value(option_env!("AEVUM_BENCH_COMMIT"));
    let rustc = optional_build_value(option_env!("AEVUM_BENCH_RUSTC"));
    let mut unavailable_fields = Vec::new();
    for (name, available) in [
        ("commit_sha", commit.is_some()),
        ("rustc_version", rustc.is_some()),
        ("operating_system_version", os_version.is_some()),
        ("kernel_version", kernel.is_some()),
        ("cpu_vendor_model", cpu_model.is_some()),
        ("logical_cpu_count", logical_cpus.is_some()),
        ("physical_cpu_count", physical_cpus.is_some()),
        ("available_parallelism", available_parallelism.is_some()),
        ("available_memory_bytes", available_memory.is_some()),
    ] {
        if !available {
            unavailable_fields.push(name.to_owned());
        }
    }
    EnvironmentReport {
        commit_sha: commit,
        dirty_tree: option_env!("AEVUM_BENCH_DIRTY").and_then(|value| value.parse().ok()),
        rustc_version: rustc,
        target_triple: option_env!("AEVUM_BENCH_TARGET")
            .unwrap_or("unknown")
            .to_owned(),
        cargo_profile: option_env!("AEVUM_BENCH_PROFILE")
            .unwrap_or("unknown")
            .to_owned(),
        build_flags: optional_build_value(option_env!("AEVUM_BENCH_FLAGS")),
        enabled_features: Vec::new(),
        operating_system: env::consts::OS.to_owned(),
        operating_system_version: os_version,
        kernel_version: kernel,
        cpu_vendor_model: cpu_model,
        logical_cpu_count: logical_cpus,
        physical_cpu_count: physical_cpus,
        available_parallelism,
        available_memory_bytes: available_memory,
        backend_id: REFERENCE_BACKEND_ID.to_owned(),
        cpu_threads_used: 1,
        in_flight_operations: 1,
        unavailable_fields,
    }
}

fn optional_build_value(value: Option<&str>) -> Option<String> {
    value
        .filter(|value| !value.is_empty() && *value != "unknown")
        .map(str::to_owned)
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

#[cfg(target_os = "linux")]
fn kernel_version() -> Option<String> {
    command_output("uname", &["-r"])
}

#[cfg(target_os = "macos")]
fn kernel_version() -> Option<String> {
    command_output("uname", &["-r"])
}

#[cfg(target_os = "windows")]
fn kernel_version() -> Option<String> {
    command_output(
        "powershell",
        &[
            "-NoProfile",
            "-Command",
            "[System.Environment]::OSVersion.Version.ToString()",
        ],
    )
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn kernel_version() -> Option<String> {
    None
}

#[cfg(target_os = "linux")]
fn operating_system_version() -> Option<String> {
    fs::read_to_string("/etc/os-release")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("PRETTY_NAME="))
        .map(|value| value.trim_matches('"').to_owned())
}

#[cfg(target_os = "macos")]
fn operating_system_version() -> Option<String> {
    command_output("sw_vers", &["-productVersion"])
}

#[cfg(target_os = "windows")]
fn operating_system_version() -> Option<String> {
    command_output(
        "powershell",
        &[
            "-NoProfile",
            "-Command",
            "(Get-CimInstance Win32_OperatingSystem).Version",
        ],
    )
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn operating_system_version() -> Option<String> {
    None
}

#[cfg(target_os = "linux")]
fn cpu_vendor_model() -> Option<String> {
    let contents = fs::read_to_string("/proc/cpuinfo").ok()?;
    let vendor = contents
        .lines()
        .find_map(|line| {
            line.strip_prefix("vendor_id")
                .and_then(|value| value.split_once(':'))
        })
        .map(|(_, value)| value.trim());
    let model = contents
        .lines()
        .find_map(|line| {
            line.strip_prefix("model name")
                .and_then(|value| value.split_once(':'))
        })
        .map(|(_, value)| value.trim());
    match (vendor, model) {
        (Some(vendor), Some(model)) => Some(format!("{vendor} {model}")),
        (None, Some(model)) => Some(model.to_owned()),
        _ => None,
    }
}

#[cfg(target_os = "macos")]
fn cpu_vendor_model() -> Option<String> {
    command_output("sysctl", &["-n", "machdep.cpu.brand_string"])
}

#[cfg(target_os = "windows")]
fn cpu_vendor_model() -> Option<String> {
    command_output(
        "powershell",
        &[
            "-NoProfile",
            "-Command",
            "(Get-CimInstance Win32_Processor | Select-Object -First 1 -ExpandProperty Name)",
        ],
    )
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn cpu_vendor_model() -> Option<String> {
    None
}

#[cfg(target_os = "linux")]
fn logical_cpu_count() -> Option<usize> {
    let contents = fs::read_to_string("/proc/cpuinfo").ok()?;
    let count = contents
        .lines()
        .filter(|line| line.starts_with("processor\t") || line.starts_with("processor "))
        .count();
    (count > 0).then_some(count)
}

#[cfg(target_os = "macos")]
fn logical_cpu_count() -> Option<usize> {
    command_output("sysctl", &["-n", "hw.logicalcpu"])?
        .parse()
        .ok()
}

#[cfg(target_os = "windows")]
fn logical_cpu_count() -> Option<usize> {
    command_output(
        "powershell",
        &[
            "-NoProfile",
            "-Command",
            "(Get-CimInstance Win32_ComputerSystem).NumberOfLogicalProcessors",
        ],
    )?
    .parse()
    .ok()
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn logical_cpu_count() -> Option<usize> {
    None
}

#[cfg(target_os = "linux")]
fn physical_cpu_count() -> Option<usize> {
    let contents = fs::read_to_string("/proc/cpuinfo").ok()?;
    let mut physical_cores = std::collections::BTreeSet::new();
    let mut physical_id = None;
    let mut core_id = None;
    for line in contents.lines().chain(std::iter::once("")) {
        if line.is_empty() {
            if let (Some(physical), Some(core)) = (physical_id.take(), core_id.take()) {
                physical_cores.insert((physical, core));
            }
            continue;
        }
        if let Some((_, value)) = line
            .strip_prefix("physical id")
            .and_then(|value| value.split_once(':'))
        {
            physical_id = Some(value.trim().to_owned());
        } else if let Some((_, value)) = line
            .strip_prefix("core id")
            .and_then(|value| value.split_once(':'))
        {
            core_id = Some(value.trim().to_owned());
        }
    }
    (!physical_cores.is_empty()).then_some(physical_cores.len())
}

#[cfg(target_os = "macos")]
fn physical_cpu_count() -> Option<usize> {
    command_output("sysctl", &["-n", "hw.physicalcpu"])?
        .parse()
        .ok()
}

#[cfg(target_os = "windows")]
fn physical_cpu_count() -> Option<usize> {
    command_output(
        "powershell",
        &[
            "-NoProfile",
            "-Command",
            "(Get-CimInstance Win32_Processor | Measure-Object -Property NumberOfCores -Sum).Sum",
        ],
    )?
    .parse()
    .ok()
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn physical_cpu_count() -> Option<usize> {
    None
}

#[cfg(target_os = "linux")]
fn available_memory_bytes() -> Option<u64> {
    let contents = fs::read_to_string("/proc/meminfo").ok()?;
    let available_kib = contents.lines().find_map(|line| {
        line.strip_prefix("MemAvailable:")
            .and_then(|value| value.split_whitespace().next())
            .and_then(|value| value.parse::<u64>().ok())
    })?;
    available_kib.checked_mul(1024)
}

#[cfg(target_os = "windows")]
fn available_memory_bytes() -> Option<u64> {
    let value = command_output(
        "powershell",
        &[
            "-NoProfile",
            "-Command",
            "(Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory",
        ],
    )?;
    value.trim().parse::<u64>().ok()?.checked_mul(1024)
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn available_memory_bytes() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn help_text_uses_actual_line_breaks() {
        assert!(HELP_TEXT.contains('\n'));
        assert!(!HELP_TEXT.contains("\\n"));
    }

    #[test]
    fn report_file_content_ends_with_a_real_newline() {
        assert_eq!(report_file_content("{}"), "{}\n");
        assert!(!report_file_content("{}").ends_with("\\n"));
    }

    #[test]
    fn nearest_rank_percentiles_use_one_based_ranks() {
        let samples = (1u128..=100).collect::<Vec<_>>();
        assert_eq!(nearest_rank(&samples, 0.50), 50);
        assert_eq!(nearest_rank(&samples, 0.95), 95);
        assert_eq!(nearest_rank(&samples, 0.99), 99);
    }

    #[test]
    fn nearest_rank_handles_single_sample() {
        assert_eq!(nearest_rank(&[42], 0.99), 42);
    }

    #[test]
    fn reference_image_workload_passes_its_pre_timing_correctness_assertion() {
        let catalog = reference_kernel_catalog().unwrap();
        let case = build_image_case(&catalog, 2, 2).unwrap();
        let (outputs, _) = execute_once(&case).unwrap();
        case.verify(&outputs).unwrap();
    }

    #[test]
    fn reference_audio_workloads_pass_for_both_layouts() {
        let catalog = reference_kernel_catalog().unwrap();
        for interleaved in [true, false] {
            let case = build_audio_case(&catalog, 8, interleaved).unwrap();
            let (outputs, _) = execute_once(&case).unwrap();
            case.verify(&outputs).unwrap();
        }
    }

    #[test]
    fn reference_geometry_workload_preserves_non_position_attributes() {
        let catalog = reference_kernel_catalog().unwrap();
        let case = build_geometry_case(&catalog, 8).unwrap();
        let (outputs, _) = execute_once(&case).unwrap();
        case.verify(&outputs).unwrap();
    }

    #[test]
    fn image_size_parser_rejects_zero_and_malformed_dimensions() {
        assert!(parse_dimensions("0x720").is_err());
        assert!(parse_dimensions("1280").is_err());
        assert_eq!(parse_dimensions("256x256").unwrap(), (256, 256));
    }

    #[test]
    fn coordinator_sample_executes_and_preserves_exact_text_payload() {
        let payload = deterministic_text_payload(4_096);
        let catalog = reference_kernel_catalog().unwrap();
        let project = text_source_sink_project(&payload);
        let requests = BTreeMap::from([(
            "text_output".to_owned(),
            vec![EvaluationRequest::At {
                time: MediaTime {
                    ticks: 0,
                    timebase: Rational {
                        numerator: 30,
                        denominator: 1,
                    },
                },
            }],
        )]);
        let expansion_limits = RequestExpansionLimits {
            max_items_per_upstream_request: NonZeroUsize::new(8).unwrap(),
            max_requests_per_node: NonZeroUsize::new(8).unwrap(),
            max_total_requests: NonZeroUsize::new(32).unwrap(),
        };
        let execution_limits = CpuExecutionLimits {
            max_in_flight: NonZeroUsize::new(2).unwrap(),
            max_cpu_threads: NonZeroU16::new(2).unwrap(),
            max_memory_bytes: text_working_set_limit(payload.capacity()).unwrap(),
        };

        let (result, stages) = execute_coordinator_sample(
            &catalog,
            &project,
            &requests,
            expansion_limits,
            execution_limits,
        )
        .unwrap();
        verify_coordinator_result(&result, &payload).unwrap();
        assert_eq!(result.requests.len(), 2);
        assert!(stages.planning_ns > 0);
        assert!(stages.binding_ns > 0);
        assert!(stages.request_expansion_ns > 0);
        assert!(stages.coordinator_execution_ns > 0);
        assert!(stages.end_to_end_ns >= stages.coordinator_execution_ns);
    }

    #[test]
    fn stage_report_uses_nearest_rank_and_total_duration_throughput() {
        let report = build_stage_measurement_report(&[10, 20, 30, 40], 1, 8_192).unwrap();
        assert_eq!(report.latency_ns.minimum, 10);
        assert_eq!(report.latency_ns.p50, 20);
        assert_eq!(report.latency_ns.p95, 40);
        assert_eq!(report.latency_ns.p99, 40);
        assert_eq!(report.latency_ns.maximum, 40);
        assert_eq!(report.latency_ns.mean, 25.0);
        assert_eq!(report.throughput.total_work, 4);
        assert_eq!(report.throughput.total_measured_duration_ns, 100);
        assert_eq!(report.raw_sample_durations_ns, vec![10, 20, 30, 40]);
    }
}
