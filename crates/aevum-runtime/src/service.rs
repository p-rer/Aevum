use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
};

use serde::{Deserialize, Serialize};

use crate::{
    BoundExecutionPlan, CancellationToken, CpuExecutionCoordinator, CpuExecutionLimits,
    CpuExecutionResult, CpuResourceUsage, KernelError, RequestExpansion, RequestWorkState,
};

static NEXT_EXECUTION_ID: AtomicU64 = AtomicU64::new(1);

/// Process-local identity for one accepted execution.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ExecutionId(String);

impl ExecutionId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ExecutionId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Observable lifecycle state of an accepted execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionState {
    Accepted,
    Running,
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
}

/// Bounded aggregate progress; it deliberately contains no media payloads or diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionProgress {
    pub total: usize,
    pub pending: usize,
    pub ready: usize,
    pub running: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub blocked: usize,
    pub cancelled: usize,
}

impl ExecutionProgress {
    fn include(&mut self, state: RequestWorkState) {
        self.total += 1;
        match state {
            RequestWorkState::Pending => self.pending += 1,
            RequestWorkState::Ready => self.ready += 1,
            RequestWorkState::Running => self.running += 1,
            RequestWorkState::Succeeded => self.succeeded += 1,
            RequestWorkState::Failed => self.failed += 1,
            RequestWorkState::Blocked => self.blocked += 1,
            RequestWorkState::Cancelled => self.cancelled += 1,
        }
    }
}

/// CPU resources currently reserved by the execution.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionResourceUsage {
    pub in_flight: usize,
    pub cpu_threads: u16,
    pub memory_bytes: u64,
}

/// Snapshot of lifecycle and resource state at the time of inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSnapshot {
    pub id: ExecutionId,
    pub state: ExecutionState,
    pub progress: ExecutionProgress,
    pub resources: ExecutionResourceUsage,
}

/// Process-local application service for submitting and inspecting CPU executions.
///
/// The service retains execution handles so callers can address them by ID. It does not spawn
/// threads or require an async runtime; callers poll individual executions using their executor.
/// Bound plans must outlive the service entries that reference them.
pub struct ExecutionService<'a> {
    executions: BTreeMap<ExecutionId, ExecutionHandle<'a>>,
}

impl<'a> Default for ExecutionService<'a> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'a> ExecutionService<'a> {
    pub fn new() -> Self {
        Self {
            executions: BTreeMap::new(),
        }
    }

    /// Accepts a fully bound plan and bounded request expansion.
    ///
    /// Coordinator construction/admission errors are returned before an execution ID is issued.
    pub fn submit(
        &mut self,
        bound_plan: &'a BoundExecutionPlan,
        expansion: RequestExpansion,
        limits: CpuExecutionLimits,
    ) -> Result<ExecutionId, KernelError> {
        let coordinator = CpuExecutionCoordinator::new(bound_plan, expansion, limits)?;
        let sequence = NEXT_EXECUTION_ID
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .map_err(|_| {
                KernelError::new(
                    "execution_id_exhausted",
                    "The process-local execution identifier space is exhausted.",
                )
            })?;
        let id = ExecutionId(format!("exec-{}-{sequence}", std::process::id()));
        let cancellation = coordinator.cancellation_token();
        self.executions.insert(
            id.clone(),
            ExecutionHandle {
                coordinator: Some(coordinator),
                cancellation,
                result: None,
                started: false,
                cancel_requested: false,
            },
        );
        Ok(id)
    }

    /// Returns a bounded, side-effect-free snapshot for an accepted execution.
    pub fn inspect(&self, id: &ExecutionId) -> Result<ExecutionSnapshot, KernelError> {
        self.executions
            .get(id)
            .map(|execution| execution.snapshot(id))
            .ok_or_else(|| {
                KernelError::new(
                    "execution_not_found",
                    "The process-local execution ID is not registered.",
                )
            })
    }

    /// Requests cooperative cancellation for a non-terminal execution.
    pub fn cancel(&mut self, id: &ExecutionId) -> Result<bool, KernelError> {
        let Some(execution) = self.executions.get_mut(id) else {
            return Err(KernelError::new(
                "execution_not_found",
                "The process-local execution ID is not registered.",
            ));
        };
        Ok(execution.cancel())
    }

    /// Polls one execution. Unknown IDs produce a stable structured error.
    pub fn poll(
        &mut self,
        id: &ExecutionId,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), KernelError>> {
        let Some(execution) = self.executions.get_mut(id) else {
            return Poll::Ready(Err(KernelError::new(
                "execution_not_found",
                "The process-local execution ID is not registered.",
            )));
        };
        execution.poll(context).map(|()| Ok(()))
    }

    /// Returns a completed result while retaining the execution record.
    pub fn result(&self, id: &ExecutionId) -> Result<Option<&CpuExecutionResult>, KernelError> {
        self.executions
            .get(id)
            .map(|execution| execution.result.as_ref())
            .ok_or_else(|| {
                KernelError::new(
                    "execution_not_found",
                    "The process-local execution ID is not registered.",
                )
            })
    }

    /// Removes a terminal execution and transfers its result to the caller.
    pub fn take_result(&mut self, id: &ExecutionId) -> Result<CpuExecutionResult, KernelError> {
        let Some(execution) = self.executions.get(id) else {
            return Err(KernelError::new(
                "execution_not_found",
                "The process-local execution ID is not registered.",
            ));
        };
        if execution.result.is_none() {
            return Err(KernelError::new(
                "execution_not_terminal",
                "An execution result is available only after terminal completion.",
            ));
        }
        let mut execution = self.executions.remove(id).expect("execution was inspected");
        Ok(execution.result.take().expect("terminal result was inspected"))
    }

    pub fn len(&self) -> usize {
        self.executions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.executions.is_empty()
    }
}

struct ExecutionHandle<'a> {
    coordinator: Option<CpuExecutionCoordinator<'a>>,
    cancellation: CancellationToken,
    result: Option<CpuExecutionResult>,
    started: bool,
    cancel_requested: bool,
}

impl ExecutionHandle<'_> {
    fn cancel(&mut self) -> bool {
        if self.result.is_some() || self.cancel_requested {
            return false;
        }
        self.cancel_requested = true;
        self.cancellation.cancel();
        true
    }

    fn snapshot(&self, id: &ExecutionId) -> ExecutionSnapshot {
        let (progress, resources) = match (&self.coordinator, &self.result) {
            (Some(coordinator), _) => {
                let mut progress = ExecutionProgress::default();
                for item in coordinator.work_graph().items() {
                    progress.include(item.state);
                }
                (progress, resource_snapshot(coordinator.work_graph().resource_usage()))
            }
            (None, Some(result)) => {
                let mut progress = ExecutionProgress::default();
                for request in &result.requests {
                    progress.include(request.state);
                }
                (progress, ExecutionResourceUsage::default())
            }
            (None, None) => (ExecutionProgress::default(), ExecutionResourceUsage::default()),
        };
        ExecutionSnapshot {
            id: id.clone(),
            state: self.state(),
            progress,
            resources,
        }
    }

    fn state(&self) -> ExecutionState {
        if let Some(result) = &self.result {
            if result.cancelled {
                ExecutionState::Cancelled
            } else if !result.diagnostics.is_empty()
                || result.requests.iter().any(|request| {
                    matches!(
                        request.state,
                        RequestWorkState::Failed | RequestWorkState::Blocked
                    )
                })
            {
                ExecutionState::Failed
            } else {
                ExecutionState::Succeeded
            }
        } else if self.cancel_requested {
            ExecutionState::Cancelling
        } else if self.started {
            ExecutionState::Running
        } else {
            ExecutionState::Accepted
        }
    }

    fn poll(&mut self, context: &mut Context<'_>) -> Poll<()> {
        if self.result.is_some() {
            return Poll::Ready(());
        }
        self.started = true;
        let outcome = match self.coordinator.as_mut() {
            Some(coordinator) => Pin::new(coordinator).poll(context),
            None => return Poll::Ready(()),
        };
        match outcome {
            Poll::Ready(result) => {
                self.result = Some(result);
                self.coordinator = None;
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for ExecutionHandle<'_> {
    fn drop(&mut self) {
        if self.coordinator.is_some() && self.result.is_none() {
            self.cancellation.cancel();
        }
    }
}

fn resource_snapshot(usage: CpuResourceUsage) -> ExecutionResourceUsage {
    ExecutionResourceUsage {
        in_flight: usage.in_flight,
        cpu_threads: usage.cpu_threads,
        memory_bytes: usage.memory_bytes,
    }
}
