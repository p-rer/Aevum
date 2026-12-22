use std::{
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
};

use crate::{
    BoundExecutionPlan, CancellationToken, CpuExecutionCoordinator, CpuExecutionLimits,
    CpuExecutionResult, CpuResourceUsage, KernelError, RequestExpansion, RequestWorkState,
};

static NEXT_EXECUTION_ID: AtomicU64 = AtomicU64::new(1);

/// Process-local identity for one accepted execution.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionState {
    Accepted,
    Running,
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
}

/// Bounded aggregate progress; it deliberately contains no media payloads or diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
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

/// Snapshot of lifecycle and resource state at the time of inspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionSnapshot {
    pub id: ExecutionId,
    pub state: ExecutionState,
    pub progress: ExecutionProgress,
    pub resources: CpuResourceUsage,
}

/// Transport-neutral entry point for submitting CPU executions.
///
/// The returned handle owns the in-process lifecycle. Callers must retain it while they need
/// inspection or cancellation; execution state and IDs do not survive process termination.
#[derive(Debug, Default, Clone, Copy)]
pub struct ExecutionService;

impl ExecutionService {
    /// Accepts a fully bound plan and bounded request expansion.
    ///
    /// Construction/admission errors are returned before an execution ID is issued. The caller
    /// must poll the returned future to drive work; no executor thread or async runtime is spawned.
    pub fn submit<'a>(
        &self,
        bound_plan: &'a BoundExecutionPlan,
        expansion: RequestExpansion,
        limits: CpuExecutionLimits,
    ) -> Result<ExecutionHandle<'a>, KernelError> {
        let coordinator = CpuExecutionCoordinator::new(bound_plan, expansion, limits)?;
        let sequence = NEXT_EXECUTION_ID
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| next.checked_add(1))
            .map_err(|_| {
                KernelError::new(
                    "execution_id_exhausted",
                    "The process-local execution identifier space is exhausted.",
                )
            })?;
        let id = ExecutionId(format!("exec-{}-{sequence}", std::process::id()));
        let cancellation = coordinator.cancellation_token();
        Ok(ExecutionHandle {
            id,
            coordinator: Some(coordinator),
            cancellation,
            result: None,
            started: false,
            cancel_requested: false,
        })
    }
}

/// In-process execution object. Polling drives the coordinator; inspection is side-effect free.
pub struct ExecutionHandle<'a> {
    id: ExecutionId,
    coordinator: Option<CpuExecutionCoordinator<'a>>,
    cancellation: CancellationToken,
    result: Option<CpuExecutionResult>,
    started: bool,
    cancel_requested: bool,
}

impl ExecutionHandle<'_> {
    pub fn id(&self) -> &ExecutionId {
        &self.id
    }

    /// Requests cooperative cancellation. Returns false after a prior request or terminal state.
    pub fn cancel(&mut self) -> bool {
        if self.result.is_some() || self.cancel_requested {
            return false;
        }
        self.cancel_requested = true;
        self.cancellation.cancel();
        true
    }

    pub fn snapshot(&self) -> ExecutionSnapshot {
        let (progress, resources) = match (&self.coordinator, &self.result) {
            (Some(coordinator), _) => {
                let mut progress = ExecutionProgress::default();
                for item in coordinator.work_graph().items() {
                    progress.include(item.state);
                }
                (progress, coordinator.work_graph().resource_usage())
            }
            (None, Some(result)) => {
                let mut progress = ExecutionProgress::default();
                for request in &result.requests {
                    progress.include(request.state);
                }
                (progress, CpuResourceUsage::default())
            }
            (None, None) => (ExecutionProgress::default(), CpuResourceUsage::default()),
        };
        ExecutionSnapshot {
            id: self.id.clone(),
            state: self.state(),
            progress,
            resources,
        }
    }

    pub fn state(&self) -> ExecutionState {
        if let Some(result) = &self.result {
            if result.cancelled {
                ExecutionState::Cancelled
            } else if !result.diagnostics.is_empty()
                || result.requests.iter().any(|request| {
                    matches!(request.state, RequestWorkState::Failed | RequestWorkState::Blocked)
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

    /// Returns the terminal result without transferring ownership.
    pub fn result(&self) -> Option<&CpuExecutionResult> {
        self.result.as_ref()
    }
}

impl Future for ExecutionHandle<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.result.is_some() {
            return Poll::Ready(());
        }
        this.started = true;
        let outcome = match this.coordinator.as_mut() {
            Some(coordinator) => Pin::new(coordinator).poll(context),
            None => return Poll::Ready(()),
        };
        match outcome {
            Poll::Ready(result) => {
                this.result = Some(result);
                this.coordinator = None;
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for ExecutionHandle<'_> {
    fn drop(&mut self) {
        if self.result.is_none() {
            self.cancellation.cancel();
        }
    }
}
