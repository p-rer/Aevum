use std::{
    collections::BTreeMap,
    io::{self, BufRead, BufReader, Write},
    num::{NonZeroU16, NonZeroUsize},
    path::PathBuf,
    process::ExitCode,
    task::{Context, Poll, Waker},
};

use aevum_core::{Rational, plan_project};
use aevum_runtime::{
    ArtifactId, ArtifactIngestReport, ArtifactStore, ArtifactStoreLimits, BoundExecutionPlan,
    CpuExecutionLimits, CpuExecutionResult, CpuProcessLimits, EvaluationRequest,
    EvaluationRequestKind, ExecutionId, ExecutionRequest, ExecutionService, ExecutionState,
    KernelError, MediaTime, RequestExpansionLimits, RequestWorkState, TimeInterval,
    bind_execution_plan, reference_kernel_catalog, terminal_state,
};
use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use serde::Deserialize;
use serde_json::{Value, json};

const PROTOCOL_VERSION: u32 = 1;
const MAX_PROTOCOL_LINE_BYTES: usize = 1024 * 1024;

pub struct SessionConfig {
    pub project: PathBuf,
    pub registry: Option<PathBuf>,
    pub capabilities: Option<PathBuf>,
    pub backend_id: String,
    pub max_artifacts: NonZeroUsize,
    pub max_retained_bytes: u64,
    pub process_limits: CpuProcessLimits,
}

struct SessionState<'plan> {
    bound_plan: &'plan BoundExecutionPlan,
    service: ExecutionService<'plan>,
    artifacts: ArtifactStore,
    max_pending_result_artifacts: usize,
    max_pending_result_bytes: u64,
    active_execution: Option<ExecutionId>,
    pending_result: Option<(ExecutionId, CpuExecutionResult)>,
}

#[derive(Debug)]
struct SessionError {
    code: String,
    message: String,
    result_discarded: bool,
    details: Option<Box<Value>>,
}

impl SessionError {
    fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            result_discarded: false,
            details: None,
        }
    }
}

impl From<KernelError> for SessionError {
    fn from(error: KernelError) -> Self {
        Self::new(error.code, error.message)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionRequest {
    protocol_version: u32,
    request_id: String,
    op: String,
    #[serde(default)]
    execution_id: Option<ExecutionId>,
    #[serde(default)]
    outputs: Option<BTreeMap<String, Vec<EvaluationRequestInput>>>,
    #[serde(default)]
    expansion_limits: Option<ExpansionLimitsInput>,
    #[serde(default)]
    execution_limits: Option<ExecutionLimitsInput>,
    #[serde(default)]
    artifact_id: Option<ArtifactId>,
    #[serde(default)]
    cursor: Option<ArtifactId>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    segment_index: Option<usize>,
    #[serde(default)]
    offset: Option<u64>,
    #[serde(default)]
    length: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum EvaluationRequestInput {
    At {
        time: MediaTimeInput,
    },
    Interval {
        start: MediaTimeInput,
        end: MediaTimeInput,
        max_items: usize,
    },
    Frame {
        timestamp: MediaTimeInput,
        duration: MediaTimeInput,
    },
    AudioSamples {
        timestamp: MediaTimeInput,
        sample_rate: u32,
        frames: u64,
    },
    Stream {
        start: Option<MediaTimeInput>,
        end: Option<MediaTimeInput>,
        max_items: usize,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MediaTimeInput {
    ticks: i64,
    timebase: Rational,
}

impl MediaTimeInput {
    fn into_media_time(self) -> MediaTime {
        MediaTime {
            ticks: self.ticks,
            timebase: self.timebase,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpansionLimitsInput {
    max_items_per_upstream_request: usize,
    max_requests_per_node: usize,
    max_total_requests: usize,
}

impl ExpansionLimitsInput {
    fn into_limits(self) -> Result<RequestExpansionLimits, SessionError> {
        Ok(RequestExpansionLimits {
            max_items_per_upstream_request: NonZeroUsize::new(self.max_items_per_upstream_request)
                .ok_or_else(|| {
                    SessionError::new(
                        "invalid_expansion_limits",
                        "max_items_per_upstream_request must be greater than zero.",
                    )
                })?,
            max_requests_per_node: NonZeroUsize::new(self.max_requests_per_node).ok_or_else(
                || {
                    SessionError::new(
                        "invalid_expansion_limits",
                        "max_requests_per_node must be greater than zero.",
                    )
                },
            )?,
            max_total_requests: NonZeroUsize::new(self.max_total_requests).ok_or_else(|| {
                SessionError::new(
                    "invalid_expansion_limits",
                    "max_total_requests must be greater than zero.",
                )
            })?,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecutionLimitsInput {
    max_in_flight: usize,
    max_cpu_threads: u16,
    max_memory_bytes: u64,
}

impl ExecutionLimitsInput {
    fn into_limits(self) -> Result<CpuExecutionLimits, SessionError> {
        Ok(CpuExecutionLimits {
            max_in_flight: NonZeroUsize::new(self.max_in_flight).ok_or_else(|| {
                SessionError::new(
                    "invalid_execution_limits",
                    "max_in_flight must be greater than zero.",
                )
            })?,
            max_cpu_threads: NonZeroU16::new(self.max_cpu_threads).ok_or_else(|| {
                SessionError::new(
                    "invalid_execution_limits",
                    "max_cpu_threads must be greater than zero.",
                )
            })?,
            max_memory_bytes: self.max_memory_bytes,
        })
    }
}

impl EvaluationRequestInput {
    fn into_request(self) -> Result<EvaluationRequest, SessionError> {
        let request = match self {
            Self::At { time } => EvaluationRequest::At {
                time: time.into_media_time(),
            },
            Self::Interval {
                start,
                end,
                max_items,
            } => EvaluationRequest::Interval {
                interval: TimeInterval::new(start.into_media_time(), end.into_media_time())
                    .map_err(|error| SessionError::new(error.code, error.message))?,
                max_items: NonZeroUsize::new(max_items).ok_or_else(|| {
                    SessionError::new(
                        "invalid_evaluation_request_limit",
                        "Interval max_items must be greater than zero.",
                    )
                })?,
            },
            Self::Frame {
                timestamp,
                duration,
            } => EvaluationRequest::Frame {
                timestamp: timestamp.into_media_time(),
                duration: duration.into_media_time(),
            },
            Self::AudioSamples {
                timestamp,
                sample_rate,
                frames,
            } => EvaluationRequest::AudioSamples {
                timestamp: timestamp.into_media_time(),
                sample_rate,
                frames,
            },
            Self::Stream {
                start,
                end,
                max_items,
            } => EvaluationRequest::Stream {
                start: start.map(MediaTimeInput::into_media_time),
                end: end.map(MediaTimeInput::into_media_time),
                max_items: NonZeroUsize::new(max_items).ok_or_else(|| {
                    SessionError::new(
                        "invalid_evaluation_request_limit",
                        "Stream max_items must be greater than zero.",
                    )
                })?,
            },
        };
        request
            .validate()
            .map_err(|error| SessionError::new(error.code, error.message))?;
        Ok(request)
    }
}

enum ProtocolLine {
    Data(Vec<u8>),
    TooLong,
}

fn read_protocol_line<R: BufRead>(reader: &mut R) -> io::Result<Option<ProtocolLine>> {
    let mut line = Vec::new();
    let mut too_long = false;

    loop {
        let (consumed, newline) = {
            let available = reader.fill_buf()?;
            if available.is_empty() {
                if line.is_empty() && !too_long {
                    return Ok(None);
                }
                return Ok(Some(if too_long {
                    ProtocolLine::TooLong
                } else {
                    ProtocolLine::Data(line)
                }));
            }

            let newline_position = available.iter().position(|byte| *byte == b'\n');
            let content_length = newline_position.unwrap_or(available.len());
            if !too_long {
                if line.len().saturating_add(content_length) > MAX_PROTOCOL_LINE_BYTES {
                    too_long = true;
                } else {
                    line.extend_from_slice(&available[..content_length]);
                }
            }
            (
                content_length + if newline_position.is_some() { 1 } else { 0 },
                newline_position.is_some(),
            )
        };
        reader.consume(consumed);

        if newline {
            if too_long {
                return Ok(Some(ProtocolLine::TooLong));
            }
            if line.last() == Some(&b'\r') {
                let _ = line.pop();
            }
            return Ok(Some(ProtocolLine::Data(line)));
        }
    }
}

fn emit_response<W: Write>(
    writer: &mut W,
    request_id: Option<&str>,
    result: Result<Value, SessionError>,
) -> io::Result<()> {
    let response = match result {
        Ok(result) => json!({
            "protocol_version": PROTOCOL_VERSION,
            "request_id": request_id,
            "ok": true,
            "result": result,
            "error": null
        }),
        Err(error) => json!({
            "protocol_version": PROTOCOL_VERSION,
            "request_id": request_id,
            "ok": false,
            "result": null,
            "error": {
                "code": error.code,
                "message": error.message,
                "result_discarded": error.result_discarded,
                "details": error.details
            }
        }),
    };
    serde_json::to_writer(&mut *writer, &response)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

fn load_bound_plan(config: &SessionConfig) -> Result<BoundExecutionPlan, SessionError> {
    let project = super::load_project(&config.project)
        .map_err(|(code, message)| SessionError::new(code, message))?;
    let mut catalog =
        reference_kernel_catalog().map_err(|error| SessionError::new(error.code, error.message))?;

    if let Some(path) = config.registry.as_deref() {
        let additional = super::load_registry(path)
            .map_err(|(code, message)| SessionError::new(code, message))?;
        for definition in additional.definitions() {
            catalog
                .node_registry
                .register(definition.clone())
                .map_err(|error| SessionError::new(error.code, error.message))?;
        }
    }

    let available_capabilities = super::load_available_capabilities(config.capabilities.as_deref())
        .map_err(|(code, message)| SessionError::new(code, message))?
        .unwrap_or_default();
    let report = plan_project(&project, &catalog.node_registry, &available_capabilities);
    if !report.valid {
        let detail = report
            .issues
            .first()
            .map(|issue| format!("{} at {}: {}", issue.code, issue.path, issue.message))
            .unwrap_or_else(|| "Project validation failed without a diagnostic.".to_owned());
        return Err(SessionError::new("project_validation_failed", detail));
    }
    let plan = report.plan.ok_or_else(|| {
        SessionError::new(
            "execution_plan_missing",
            "A valid project produced no execution plan.",
        )
    })?;
    bind_execution_plan(
        plan,
        &project,
        &catalog.node_registry,
        &catalog.kernel_registry,
        &config.backend_id,
        &available_capabilities,
    )
    .map_err(Into::into)
}

fn is_terminal(state: ExecutionState) -> bool {
    matches!(
        state,
        ExecutionState::Succeeded | ExecutionState::Failed | ExecutionState::Cancelled
    )
}

fn state_name(state: ExecutionState) -> &'static str {
    match state {
        ExecutionState::Accepted => "accepted",
        ExecutionState::Running => "running",
        ExecutionState::WaitingForResources => "waiting_for_resources",
        ExecutionState::Cancelling => "cancelling",
        ExecutionState::Succeeded => "succeeded",
        ExecutionState::Failed => "failed",
        ExecutionState::Cancelled => "cancelled",
    }
}

fn work_state_name(state: RequestWorkState) -> &'static str {
    match state {
        RequestWorkState::Pending => "pending",
        RequestWorkState::Ready => "ready",
        RequestWorkState::Running => "running",
        RequestWorkState::Succeeded => "succeeded",
        RequestWorkState::Failed => "failed",
        RequestWorkState::Cancelled => "cancelled",
        RequestWorkState::Blocked => "blocked",
    }
}

fn request_kind_name(kind: EvaluationRequestKind) -> &'static str {
    match kind {
        aevum_runtime::EvaluationRequestKind::At => "at",
        aevum_runtime::EvaluationRequestKind::Interval => "interval",
        aevum_runtime::EvaluationRequestKind::Frame => "frame",
        aevum_runtime::EvaluationRequestKind::AudioSamples => "audio_samples",
        aevum_runtime::EvaluationRequestKind::Stream => "stream",
    }
}

fn media_time_json(time: &MediaTime) -> Value {
    json!({
        "ticks": time.ticks,
        "timebase": {
            "numerator": time.timebase.numerator,
            "denominator": time.timebase.denominator
        }
    })
}

fn evaluation_request_json(request: &EvaluationRequest) -> Value {
    match request {
        EvaluationRequest::At { time } => json!({
            "kind": "at",
            "time": media_time_json(time)
        }),
        EvaluationRequest::Interval {
            interval,
            max_items,
        } => json!({
            "kind": "interval",
            "start": media_time_json(&interval.start),
            "end": media_time_json(&interval.end),
            "max_items": max_items.get()
        }),
        EvaluationRequest::Frame {
            timestamp,
            duration,
        } => json!({
            "kind": "frame",
            "timestamp": media_time_json(timestamp),
            "duration": media_time_json(duration)
        }),
        EvaluationRequest::AudioSamples {
            timestamp,
            sample_rate,
            frames,
        } => json!({
            "kind": "audio_samples",
            "timestamp": media_time_json(timestamp),
            "sample_rate": sample_rate,
            "frames": frames
        }),
        EvaluationRequest::Stream {
            start,
            end,
            max_items,
        } => json!({
            "kind": "stream",
            "start": start.as_ref().map(media_time_json),
            "end": end.as_ref().map(media_time_json),
            "max_items": max_items.get()
        }),
    }
}

fn ingest_report_json(report: ArtifactIngestReport) -> Value {
    let requests = report
        .requests
        .into_iter()
        .map(|status| {
            json!({
                "node_id": status.key.node_id,
                "root_request_id": status.key.request.root_request_id,
                "origin_output_id": status.key.request.origin_output_id,
                "request": evaluation_request_json(&status.key.request.request),
                "state": work_state_name(status.state)
            })
        })
        .collect::<Vec<_>>();
    let diagnostics = report
        .diagnostics
        .into_iter()
        .map(|error| {
            json!({
                "code": error.code,
                "message": error.message,
                "node_id": error.node_id,
                "port": error.port,
                "retryable": error.retryable,
                "request_kind": error.request_kind.map(request_kind_name)
            })
        })
        .collect::<Vec<_>>();
    json!({
        "execution_state": state_name(report.execution_state),
        "cancelled": report.cancelled,
        "artifact_ids": report
            .artifact_ids
            .into_iter()
            .map(|id| id.to_string())
            .collect::<Vec<_>>(),
        "requests": requests,
        "diagnostics": diagnostics
    })
}

fn terminal_result_details(result: &CpuExecutionResult) -> Value {
    let requests = result
        .requests
        .iter()
        .map(|status| {
            json!({
                "node_id": status.key.node_id,
                "root_request_id": status.key.request.root_request_id,
                "origin_output_id": status.key.request.origin_output_id,
                "request": evaluation_request_json(&status.key.request.request),
                "state": work_state_name(status.state)
            })
        })
        .collect::<Vec<_>>();
    let diagnostics = result
        .diagnostics
        .iter()
        .map(|error| {
            json!({
                "code": error.code,
                "message": error.message,
                "node_id": error.node_id,
                "port": error.port,
                "retryable": error.retryable,
                "request_kind": error.request_kind.map(request_kind_name)
            })
        })
        .collect::<Vec<_>>();
    json!({
        "execution_state": state_name(terminal_state(result)),
        "cancelled": result.cancelled,
        "artifact_ids": [],
        "requests": requests,
        "diagnostics": diagnostics
    })
}

struct TerminalIngestError {
    error: KernelError,
    retained_result: Option<Box<CpuExecutionResult>>,
    details: Option<Box<Value>>,
}

fn ingest_terminal_result(
    store: &mut ArtifactStore,
    execution_id: &ExecutionId,
    bound_plan: &BoundExecutionPlan,
    max_pending_result_artifacts: usize,
    max_pending_result_bytes: u64,
    result: CpuExecutionResult,
) -> Result<ArtifactIngestReport, TerminalIngestError> {
    if result
        .root_outputs
        .iter()
        .all(|root| root.values.is_empty())
    {
        let execution_state = terminal_state(&result);
        let CpuExecutionResult {
            root_outputs: _,
            requests,
            diagnostics,
            cancelled,
        } = result;
        return Ok(ArtifactIngestReport {
            artifact_ids: Vec::new(),
            execution_state,
            requests,
            diagnostics,
            cancelled,
        });
    }

    let estimated_artifacts =
        ArtifactStore::estimate_result_artifact_count(&result).map_err(|error| {
            TerminalIngestError {
                error,
                retained_result: None,
                details: Some(Box::new(terminal_result_details(&result))),
            }
        })?;
    if estimated_artifacts > max_pending_result_artifacts {
        return Err(TerminalIngestError {
            error: KernelError::new(
                "artifact_pending_result_count_limit_exceeded",
                format!(
                    "Count {estimated_artifacts} > cap {max_pending_result_artifacts}; discarded."
                ),
            ),
            retained_result: None,
            details: Some(Box::new(terminal_result_details(&result))),
        });
    }

    let estimated_bytes =
        ArtifactStore::estimate_result_bytes(&result).map_err(|error| TerminalIngestError {
            error,
            retained_result: None,
            details: Some(Box::new(terminal_result_details(&result))),
        })?;
    if estimated_bytes > max_pending_result_bytes {
        return Err(TerminalIngestError {
            error: KernelError::new(
                "artifact_pending_result_limit_exceeded",
                format!(
                    "Result {estimated_bytes}B exceeds cap {max_pending_result_bytes}B; discarded."
                ),
            ),
            retained_result: None,
            details: Some(Box::new(terminal_result_details(&result))),
        });
    }

    let mut slot = Some(result);
    match store.ingest(execution_id, bound_plan, &mut slot) {
        Ok(report) => Ok(report),
        Err(error) => {
            if slot.is_none() {
                return Err(TerminalIngestError {
                    error: KernelError::new(
                        "artifact_result_lost",
                        "ArtifactStore consumed a result while returning an ingestion error.",
                    ),
                    retained_result: None,
                    details: None,
                });
            }
            let details = slot
                .as_ref()
                .map(|result| Box::new(terminal_result_details(result)));
            Err(TerminalIngestError {
                error,
                retained_result: slot.map(Box::new),
                details,
            })
        }
    }
}

fn handle_request(
    request: SessionRequest,
    session: &mut SessionState<'_>,
) -> Result<Value, SessionError> {
    match request.op.as_str() {
        "inspect_cache" => {
            ensure_no_submit_fields(&request)?;
            ensure_no_artifact_fields(&request)?;
            if request.execution_id.is_some() {
                return Err(SessionError::new(
                    "unexpected_request_fields",
                    "inspect_cache does not accept execution_id.",
                ));
            }
            Ok(json!({
                "cache": session.service.cache_snapshot()
            }))
        }
        "inspect_resources" => {
            ensure_no_submit_fields(&request)?;
            ensure_no_artifact_fields(&request)?;
            if request.execution_id.is_some() {
                return Err(SessionError::new(
                    "unexpected_request_fields",
                    "inspect_resources does not accept execution_id.",
                ));
            }
            Ok(json!({
                "resources": session.service.process_resources()
            }))
        }
        "submit" => {
            ensure_no_artifact_fields(&request)?;
            if request.execution_id.is_some() {
                return Err(SessionError::new(
                    "unexpected_request_fields",
                    "submit does not accept execution_id.",
                ));
            }
            let outputs = request.outputs.ok_or_else(|| {
                SessionError::new("execution_outputs_required", "submit requires outputs.")
            })?;
            let expansion_limits = request
                .expansion_limits
                .ok_or_else(|| {
                    SessionError::new(
                        "execution_expansion_limits_required",
                        "submit requires expansion_limits.",
                    )
                })?
                .into_limits()?;
            let execution_limits = request
                .execution_limits
                .ok_or_else(|| {
                    SessionError::new(
                        "execution_limits_required",
                        "submit requires execution_limits.",
                    )
                })?
                .into_limits()?;
            let requested_outputs = outputs
                .into_iter()
                .map(|(output_id, requests)| {
                    requests
                        .into_iter()
                        .map(EvaluationRequestInput::into_request)
                        .collect::<Result<Vec<_>, _>>()
                        .map(|requests| (output_id, requests))
                })
                .collect::<Result<BTreeMap<_, _>, _>>()?;
            if session.pending_result.is_some() {
                return Err(SessionError::new(
                    "execution_result_pending_publication",
                    "Publish or discard the pending result before another submit.",
                ));
            }
            if let Some(active_id) = session.active_execution.as_ref() {
                let snapshot = session.service.inspect(active_id)?;
                if !is_terminal(snapshot.state) {
                    return Err(SessionError::new(
                        "execution_active_limit_exceeded",
                        "This session permits one active execution.",
                    ));
                }
                session.active_execution = None;
            }
            let execution_id = session.service.submit(
                session.bound_plan,
                ExecutionRequest {
                    requested_outputs,
                    expansion_limits,
                    execution_limits,
                },
            )?;
            session.active_execution = Some(execution_id.clone());
            let snapshot = session.service.inspect(&execution_id)?;
            Ok(json!({
                "execution_id": execution_id.to_string(),
                "snapshot": snapshot
            }))
        }
        "inspect" => {
            ensure_no_submit_fields(&request)?;
            ensure_no_artifact_fields(&request)?;
            let execution_id = required_execution_id(&request)?;
            let snapshot = session.service.inspect(&execution_id)?;
            Ok(json!({
                "snapshot": snapshot,
                "result_pending_publication": session.pending_result
                    .as_ref()
                    .is_some_and(|(pending_id, _)| pending_id == &execution_id)
            }))
        }
        "poll" => {
            ensure_no_submit_fields(&request)?;
            ensure_no_artifact_fields(&request)?;
            let execution_id = required_execution_id(&request)?;
            if session
                .pending_result
                .as_ref()
                .is_some_and(|(pending_id, _)| pending_id == &execution_id)
            {
                return Err(SessionError::new(
                    "execution_result_pending_publication",
                    "The terminal result is retained for retry; use publish or discard_result.",
                ));
            }
            let mut context = Context::from_waker(Waker::noop());
            match session.service.poll(&execution_id, &mut context) {
                Poll::Pending => {
                    let snapshot = session.service.inspect(&execution_id)?;
                    Ok(json!({
                        "completed": false,
                        "snapshot": snapshot
                    }))
                }
                Poll::Ready(Err(error)) => Err(error.into()),
                Poll::Ready(Ok(Some(result))) => {
                    if session.active_execution.as_ref() == Some(&execution_id) {
                        session.active_execution = None;
                    }
                    match ingest_terminal_result(
                        &mut session.artifacts,
                        &execution_id,
                        session.bound_plan,
                        session.max_pending_result_artifacts,
                        session.max_pending_result_bytes,
                        result,
                    ) {
                        Ok(report) => {
                            let snapshot = session.service.inspect(&execution_id)?;
                            Ok(json!({
                                "completed": true,
                                "snapshot": snapshot,
                                "terminal": ingest_report_json(report)
                            }))
                        }
                        Err(error) => {
                            let TerminalIngestError {
                                error,
                                retained_result,
                                details,
                            } = error;
                            let result_discarded = retained_result.is_none();
                            if let Some(result) = retained_result {
                                session.pending_result = Some((execution_id, *result));
                            }
                            let mut session_error = SessionError::from(error);
                            session_error.result_discarded = result_discarded;
                            session_error.details = details;
                            Err(session_error)
                        }
                    }
                }
                Poll::Ready(Ok(None)) => {
                    if session.active_execution.as_ref() == Some(&execution_id) {
                        session.active_execution = None;
                    }
                    let snapshot = session.service.inspect(&execution_id)?;
                    Ok(json!({
                        "completed": true,
                        "result_transferred": true,
                        "snapshot": snapshot
                    }))
                }
            }
        }
        "cancel" => {
            ensure_no_submit_fields(&request)?;
            ensure_no_artifact_fields(&request)?;
            let execution_id = required_execution_id(&request)?;
            let accepted = session.service.cancel(&execution_id)?;
            let snapshot = session.service.inspect(&execution_id)?;
            Ok(json!({
                "accepted": accepted,
                "snapshot": snapshot
            }))
        }
        "remove" => {
            ensure_no_submit_fields(&request)?;
            ensure_no_artifact_fields(&request)?;
            let execution_id = required_execution_id(&request)?;
            if session
                .pending_result
                .as_ref()
                .is_some_and(|(pending_id, _)| pending_id == &execution_id)
            {
                return Err(SessionError::new(
                    "execution_result_pending_publication",
                    "A pending terminal result must be published or discarded before removal.",
                ));
            }
            let snapshot = session.service.inspect(&execution_id)?;
            if !is_terminal(snapshot.state) {
                return Err(SessionError::new(
                    "execution_not_terminal",
                    "An active execution must reach a terminal state before removal.",
                ));
            }
            let artifacts_removed = session.artifacts.remove_execution(&execution_id)?;
            session.service.remove(&execution_id)?;
            if session.active_execution.as_ref() == Some(&execution_id) {
                session.active_execution = None;
            }
            Ok(json!({
                "removed": true,
                "artifacts_removed": artifacts_removed
            }))
        }
        "publish" => {
            ensure_no_artifact_fields(&request)?;
            if request.execution_id.is_some()
                || request.outputs.is_some()
                || request.expansion_limits.is_some()
                || request.execution_limits.is_some()
            {
                return Err(SessionError::new(
                    "unexpected_request_fields",
                    "publish does not accept execution or submission fields.",
                ));
            }
            let (execution_id, result) = session.pending_result.take().ok_or_else(|| {
                SessionError::new(
                    "no_pending_execution_result",
                    "There is no terminal result awaiting publication.",
                )
            })?;
            match ingest_terminal_result(
                &mut session.artifacts,
                &execution_id,
                session.bound_plan,
                session.max_pending_result_artifacts,
                session.max_pending_result_bytes,
                result,
            ) {
                Ok(report) => Ok(json!({
                    "execution_id": execution_id.to_string(),
                    "terminal": ingest_report_json(report)
                })),
                Err(error) => {
                    let TerminalIngestError {
                        error,
                        retained_result,
                        details,
                    } = error;
                    let result_discarded = retained_result.is_none();
                    if let Some(result) = retained_result {
                        session.pending_result = Some((execution_id, *result));
                    }
                    let mut session_error = SessionError::from(error);
                    session_error.result_discarded = result_discarded;
                    session_error.details = details;
                    Err(session_error)
                }
            }
        }
        "list_artifacts" => {
            ensure_no_submit_fields(&request)?;
            if request.execution_id.is_some()
                || request.artifact_id.is_some()
                || request.segment_index.is_some()
                || request.offset.is_some()
                || request.length.is_some()
            {
                return Err(SessionError::new(
                    "unexpected_request_fields",
                    "list_artifacts accepts only an optional cursor and page limit.",
                ));
            }
            let limit = NonZeroUsize::new(request.limit.unwrap_or(64)).ok_or_else(|| {
                SessionError::new(
                    "invalid_artifact_page_limit",
                    "limit must be greater than zero.",
                )
            })?;
            let page = session
                .artifacts
                .list_descriptors(request.cursor.as_ref(), limit)?;
            Ok(json!({ "page": page }))
        }
        "get_artifact" => {
            ensure_no_submit_fields(&request)?;
            let artifact_id = required_artifact_id(&request)?;
            if request.execution_id.is_some()
                || request.cursor.is_some()
                || request.limit.is_some()
                || request.segment_index.is_some()
                || request.offset.is_some()
                || request.length.is_some()
            {
                return Err(SessionError::new(
                    "unexpected_request_fields",
                    "get_artifact accepts only artifact_id.",
                ));
            }
            let descriptor = session.artifacts.get_descriptor(&artifact_id)?;
            Ok(json!({ "descriptor": descriptor }))
        }
        "read_artifact_range" => {
            ensure_no_submit_fields(&request)?;
            let artifact_id = required_artifact_id(&request)?;
            if request.execution_id.is_some() || request.cursor.is_some() || request.limit.is_some()
            {
                return Err(SessionError::new(
                    "unexpected_request_fields",
                    "read_artifact_range does not accept cursor or limit.",
                ));
            }
            let segment_index = request.segment_index.ok_or_else(|| {
                SessionError::new(
                    "artifact_segment_index_required",
                    "read_artifact_range requires segment_index.",
                )
            })?;
            let offset = request.offset.ok_or_else(|| {
                SessionError::new(
                    "artifact_range_offset_required",
                    "read_artifact_range requires offset.",
                )
            })?;
            let length = request.length.ok_or_else(|| {
                SessionError::new(
                    "artifact_range_length_required",
                    "read_artifact_range requires length.",
                )
            })?;
            let bytes = session.artifacts.read_segment_range(
                &artifact_id,
                segment_index,
                offset,
                length,
            )?;
            let data = BASE64.encode(&bytes);
            Ok(json!({
                "artifact_id": artifact_id.to_string(),
                "segment_index": segment_index,
                "offset": offset,
                "length": bytes.len(),
                "encoding": "base64",
                "data": data
            }))
        }
        "remove_artifact" => {
            ensure_no_submit_fields(&request)?;
            let artifact_id = required_artifact_id(&request)?;
            if request.execution_id.is_some()
                || request.cursor.is_some()
                || request.limit.is_some()
                || request.segment_index.is_some()
                || request.offset.is_some()
                || request.length.is_some()
            {
                return Err(SessionError::new(
                    "unexpected_request_fields",
                    "remove_artifact accepts only artifact_id.",
                ));
            }
            session.artifacts.remove(&artifact_id)?;
            Ok(json!({
                "removed": true,
                "artifact_id": artifact_id.to_string(),
                "retained_artifacts": session.artifacts.len(),
                "retained_bytes": session.artifacts.retained_bytes()
            }))
        }
        "discard_result" => {
            ensure_no_submit_fields(&request)?;
            ensure_no_artifact_fields(&request)?;
            let execution_id = required_execution_id(&request)?;
            match session.pending_result.as_ref() {
                Some((pending_id, result)) if pending_id == &execution_id => {
                    let details = terminal_result_details(result);
                    let _ = session.pending_result.take();
                    Ok(json!({
                        "discarded": true,
                        "execution_id": execution_id.to_string(),
                        "terminal": details
                    }))
                }
                Some(_) => Err(SessionError::new(
                    "pending_result_id_mismatch",
                    "The pending terminal result belongs to a different execution ID.",
                )),
                None => Err(SessionError::new(
                    "no_pending_execution_result",
                    "There is no terminal result awaiting discard.",
                )),
            }
        }
        _ => Err(SessionError::new(
            "unknown_operation",
            format!("Unknown session operation '{}'.", request.op),
        )),
    }
}

fn ensure_no_artifact_fields(request: &SessionRequest) -> Result<(), SessionError> {
    if request.artifact_id.is_some()
        || request.cursor.is_some()
        || request.limit.is_some()
        || request.segment_index.is_some()
        || request.offset.is_some()
        || request.length.is_some()
    {
        return Err(SessionError::new(
            "unexpected_request_fields",
            "This operation does not accept artifact fields.",
        ));
    }
    Ok(())
}

fn required_artifact_id(request: &SessionRequest) -> Result<ArtifactId, SessionError> {
    request.artifact_id.clone().ok_or_else(|| {
        SessionError::new(
            "artifact_id_required",
            format!("{} requires artifact_id.", request.op),
        )
    })
}

fn ensure_no_submit_fields(request: &SessionRequest) -> Result<(), SessionError> {
    if request.outputs.is_some()
        || request.expansion_limits.is_some()
        || request.execution_limits.is_some()
    {
        return Err(SessionError::new(
            "unexpected_request_fields",
            "This operation does not accept submit fields.",
        ));
    }
    Ok(())
}

fn required_execution_id(request: &SessionRequest) -> Result<ExecutionId, SessionError> {
    request.execution_id.clone().ok_or_else(|| {
        SessionError::new(
            "execution_id_required",
            format!("{} requires execution_id.", request.op),
        )
    })
}

fn parse_and_handle_line(
    line: &[u8],
    writer: &mut impl Write,
    session: &mut SessionState<'_>,
) -> io::Result<()> {
    let value: Value = match serde_json::from_slice(line) {
        Ok(value) => value,
        Err(error) => {
            return emit_response(
                writer,
                None,
                Err(SessionError::new("invalid_json", error.to_string())),
            );
        }
    };
    let request_id = value
        .get("request_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let request: SessionRequest = match serde_json::from_value(value) {
        Ok(request) => request,
        Err(error) => {
            return emit_response(
                writer,
                request_id.as_deref(),
                Err(SessionError::new("invalid_request", error.to_string())),
            );
        }
    };
    if request.protocol_version != PROTOCOL_VERSION {
        return emit_response(
            writer,
            Some(&request.request_id),
            Err(SessionError::new(
                "unsupported_protocol_version",
                format!(
                    "Protocol version {} is not supported; this session implements version {}.",
                    request.protocol_version, PROTOCOL_VERSION
                ),
            )),
        );
    }
    if request.request_id.is_empty() || request.request_id.len() > 128 {
        return emit_response(
            writer,
            request_id.as_deref(),
            Err(SessionError::new(
                "invalid_request_id",
                "request_id must contain between 1 and 128 UTF-8 bytes.",
            )),
        );
    }

    let request_id = request.request_id.clone();
    let result = handle_request(request, session);
    emit_response(writer, Some(&request_id), result)
}

pub fn run_session(config: SessionConfig) -> ExitCode {
    let bound_plan = match load_bound_plan(&config) {
        Ok(plan) => plan,
        Err(error) => {
            let stdout = io::stdout();
            let mut writer = stdout.lock();
            if let Err(write_error) = emit_response(&mut writer, None, Err(error)) {
                eprintln!("Failed to write session startup error: {write_error}");
                return ExitCode::FAILURE;
            }
            return ExitCode::from(2);
        }
    };

    let defaults = ArtifactStoreLimits::default();
    let artifact_limits = ArtifactStoreLimits {
        max_artifacts: config.max_artifacts,
        max_retained_bytes: config.max_retained_bytes,
        ..defaults
    };
    let mut session = SessionState {
        bound_plan: &bound_plan,
        service: ExecutionService::with_process_limits(config.process_limits),
        artifacts: ArtifactStore::with_limits(artifact_limits),
        max_pending_result_artifacts: config.max_artifacts.get(),
        max_pending_result_bytes: config.max_retained_bytes,
        active_execution: None,
        pending_result: None,
    };
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin.lock());
    let mut writer = stdout.lock();

    loop {
        let line = match read_protocol_line(&mut reader) {
            Ok(Some(ProtocolLine::Data(line))) => {
                if line.iter().all(|byte| byte.is_ascii_whitespace()) {
                    continue;
                }
                line
            }
            Ok(Some(ProtocolLine::TooLong)) => {
                if let Err(error) = emit_response(
                    &mut writer,
                    None,
                    Err(SessionError::new(
                        "request_too_large",
                        format!(
                            "A session request line cannot exceed {MAX_PROTOCOL_LINE_BYTES} bytes."
                        ),
                    )),
                ) {
                    eprintln!("Failed to write session response: {error}");
                    return ExitCode::FAILURE;
                }
                continue;
            }
            Ok(None) => {
                if let Some(execution_id) = session.active_execution.as_ref() {
                    let _ = session.service.cancel(execution_id);
                }
                return ExitCode::SUCCESS;
            }
            Err(error) => {
                eprintln!("Failed to read session input: {error}");
                return ExitCode::FAILURE;
            }
        };

        if let Err(error) = parse_and_handle_line(&line, &mut writer, &mut session) {
            eprintln!("Failed to write session response: {error}");
            return ExitCode::FAILURE;
        }
    }
}
