use std::{collections::HashMap, sync::Arc};

use aevum_core::StateScope;

use crate::{
    EvaluationRequest, KernelError, KernelExecutor, KernelKey, KernelStateCheckpoint,
    KernelStateHandle, KernelStateScopeKey, MediaTime, TemporalDemand, TimeInterval,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SessionStateKey {
    node_id: String,
    scope_key: KernelStateScopeKey,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RequestPosition {
    Point(MediaTime),
    Interval(TimeInterval),
}

#[derive(Debug, Clone)]
enum PendingRequestKind {
    Position(RequestPosition),
    Stream {
        cursor_key: (String, String),
        start: Option<MediaTime>,
        end: Option<MediaTime>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct KernelStateIdentity {
    kernel_key: KernelKey,
    implementation_id: String,
    implementation_version: u32,
    backend_id: String,
    scope: StateScope,
}

/// Reservation token for one stateful request. It must be committed after successful
/// execution or aborted after failure, and it cannot be reused by another session.
#[derive(Debug)]
pub struct PendingStatefulRequest {
    session_id: Arc<()>,
    ticket_id: u64,
    key: SessionStateKey,
    identity: KernelStateIdentity,
}

impl PendingStatefulRequest {
    pub fn node_id(&self) -> &str {
        &self.key.node_id
    }

    pub fn scope_key(&self) -> &KernelStateScopeKey {
        &self.key.scope_key
    }
}

#[derive(Debug, Clone)]
struct PendingRequest {
    ticket_id: u64,
    kind: PendingRequestKind,
    execution_started: bool,
}

/// Checkpoint tagged with the node, kernel implementation, backend, and state-scope identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerStateCheckpoint {
    node_id: String,
    kernel_key: KernelKey,
    implementation_id: String,
    implementation_version: u32,
    backend_id: String,
    scope: StateScope,
    scope_key: KernelStateScopeKey,
    checkpoint: KernelStateCheckpoint,
    progress: Option<RequestPosition>,
    stream_cursors: Vec<(String, MediaTime)>,
}

impl SchedulerStateCheckpoint {
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn scope_key(&self) -> &KernelStateScopeKey {
        &self.scope_key
    }

    pub fn format_version(&self) -> u32 {
        self.checkpoint.format_version()
    }

    pub fn payload(&self) -> &[u8] {
        self.checkpoint.payload()
    }
}

/// Owns persistent kernel state and stream cursors for one independent evaluation session.
///
/// A session is the isolation boundary: state and cursors in separate instances are never shared.
/// Per-frame and per-request state is intentionally excluded because its lifetime is one request;
/// callers create those handles directly through the corresponding executor.
pub struct SchedulerSession {
    states: HashMap<SessionStateKey, KernelStateHandle>,
    stream_cursors: HashMap<(String, String), MediaTime>,
    last_positions: HashMap<SessionStateKey, RequestPosition>,
    pending: HashMap<SessionStateKey, PendingRequest>,
    session_id: Arc<()>,
    next_ticket_id: u64,
}

impl Default for SchedulerSession {
    fn default() -> Self {
        Self {
            states: HashMap::new(),
            stream_cursors: HashMap::new(),
            last_positions: HashMap::new(),
            pending: HashMap::new(),
            session_id: Arc::new(()),
            next_ticket_id: 1,
        }
    }
}

impl SchedulerSession {
    pub fn new() -> Self {
        Self::default()
    }

    /// Low-level state access for session unit tests.
    #[cfg(test)]
    fn state_handle(
        &mut self,
        executor: &KernelExecutor,
        scope_key: KernelStateScopeKey,
    ) -> Result<&mut KernelStateHandle, KernelError> {
        validate_persistent_scope(executor, &scope_key)?;
        let key = SessionStateKey {
            node_id: executor.node_id().to_owned(),
            scope_key: scope_key.clone(),
        };
        if self.pending.contains_key(&key) {
            return Err(KernelError::new(
                "stateful_request_in_progress",
                "Another request already owns this persistent state scope.",
            ));
        }
        self.get_or_create_state_handle(executor, scope_key)
    }

    fn get_or_create_state_handle(
        &mut self,
        executor: &KernelExecutor,
        scope_key: KernelStateScopeKey,
    ) -> Result<&mut KernelStateHandle, KernelError> {
        validate_persistent_scope(executor, &scope_key)?;
        let key = SessionStateKey {
            node_id: executor.node_id().to_owned(),
            scope_key: scope_key.clone(),
        };
        let replace_existing = self
            .states
            .get(&key)
            .is_some_and(|handle| !handle_matches_executor(handle, executor, &scope_key));
        if replace_existing {
            let _ = self.states.remove(&key);
            let _ = self.last_positions.remove(&key);
            match &scope_key {
                KernelStateScopeKey::Node => {
                    self.stream_cursors
                        .retain(|(node_id, _), _| node_id != executor.node_id());
                }
                KernelStateScopeKey::Stream(stream_id) => {
                    let _ = self
                        .stream_cursors
                        .remove(&(executor.node_id().to_owned(), stream_id.clone()));
                }
                KernelStateScopeKey::Request(_) => {}
            }
        }

        match self.states.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                if !entry.get().is_usable() {
                    return Err(KernelError::new(
                        "kernel_state_invalidated",
                        "The persistent state was invalidated by an unsuccessful execution and must be reset or restored.",
                    ));
                }
                Ok(entry.into_mut())
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                let handle = executor.create_state(Some(scope_key))?.ok_or_else(|| {
                    KernelError::new(
                        "scheduler_state_creation_failed",
                        "A stateful executor did not create its required state handle.",
                    )
                })?;
                Ok(entry.insert(handle))
            }
        }
    }

    /// Reserves the next stateful request for one persistent node/stream scope.
    ///
    /// The reservation prevents another request from interleaving with the same state until
    /// commit_stateful_request, cancel_stateful_request, or abort_stateful_request is called. Stream requests require a
    /// per-stream scope, whose key identifies the stream.
    pub fn begin_stateful_request(
        &mut self,
        executor: &KernelExecutor,
        scope_key: KernelStateScopeKey,
        request: &EvaluationRequest,
        project_timebase: &aevum_core::Rational,
    ) -> Result<PendingStatefulRequest, KernelError> {
        validate_persistent_scope(executor, &scope_key)?;
        let key = SessionStateKey {
            node_id: executor.node_id().to_owned(),
            scope_key: scope_key.clone(),
        };
        if self.pending.contains_key(&key) {
            return Err(KernelError::new(
                "stateful_request_in_progress",
                "Another request already owns this persistent state scope.",
            ));
        }
        let identity = kernel_state_identity(executor)?;
        let replace_existing = self
            .states
            .get(&key)
            .is_some_and(|handle| !handle_matches_executor(handle, executor, &scope_key));
        if replace_existing {
            let _ = self.states.remove(&key);
            let _ = self.last_positions.remove(&key);
            match &scope_key {
                KernelStateScopeKey::Node => {
                    self.stream_cursors
                        .retain(|(node_id, _), _| node_id != executor.node_id());
                }
                KernelStateScopeKey::Stream(stream_id) => {
                    let _ = self
                        .stream_cursors
                        .remove(&(executor.node_id().to_owned(), stream_id.clone()));
                }
                KernelStateScopeKey::Request(_) => {}
            }
        }
        if !executor
            .descriptor()
            .request_kinds
            .contains(&request.kind())
        {
            return Err(KernelError::new(
                "unsupported_request_kind",
                "The kernel implementation does not support this evaluation request kind.",
            ));
        }
        if self
            .states
            .get(&key)
            .is_some_and(|handle| !handle.is_usable())
        {
            return Err(KernelError::new(
                "kernel_state_invalidated",
                "The persistent state was invalidated by an unsuccessful execution and must be reset or restored.",
            ));
        }
        let demand = request
            .temporal_demand(aevum_core::TemporalWindow::default(), project_timebase)
            .map_err(time_error_to_kernel)?;
        let kind = match demand {
            TemporalDemand::Point { time } => {
                let position = RequestPosition::Point(time);
                if let Some(previous) = self.last_positions.get(&key) {
                    validate_request_position(previous, &position)?;
                }
                validate_position_after_stream_cursor(&self.stream_cursors, &key, &position)?;
                PendingRequestKind::Position(position)
            }
            TemporalDemand::Interval { interval } => {
                let position = RequestPosition::Interval(interval);
                if let Some(previous) = self.last_positions.get(&key) {
                    validate_request_position(previous, &position)?;
                }
                validate_position_after_stream_cursor(&self.stream_cursors, &key, &position)?;
                PendingRequestKind::Position(position)
            }
            TemporalDemand::Stream { start, end } => {
                let stream_id = match &scope_key {
                    KernelStateScopeKey::Stream(scope_stream_id) => scope_stream_id.clone(),
                    KernelStateScopeKey::Node => {
                        return Err(KernelError::new(
                            "stateful_stream_scope_required",
                            "Stream requests require per-stream state so independent streams cannot share one state history.",
                        ));
                    }
                    KernelStateScopeKey::Request(_) => {
                        return Err(KernelError::new(
                            "scheduler_ephemeral_state_not_persistent",
                            "Stream ordering cannot be reserved in an ephemeral request scope.",
                        ));
                    }
                };
                validate_stream_identity(executor.node_id(), &stream_id)?;
                let cursor_key = (executor.node_id().to_owned(), stream_id);
                let current = self.stream_cursors.get(&cursor_key);
                if let (Some(request_start), Some(current)) = (&start, current) {
                    match compare_media_times(request_start, current)? {
                        std::cmp::Ordering::Less => {
                            return Err(KernelError::new(
                                "stateful_request_out_of_order",
                                "The requested stream start precedes the committed stream cursor.",
                            ));
                        }
                        std::cmp::Ordering::Greater => {
                            return Err(KernelError::new(
                                "stream_cursor_discontinuity",
                                "A stream request cannot skip beyond the committed cursor without an explicit reset.",
                            ));
                        }
                        std::cmp::Ordering::Equal => {}
                    }
                }
                let effective_start = start.or_else(|| current.cloned());
                if let (Some(start), Some(end)) = (&effective_start, &end) {
                    if compare_media_times(end, start)? != std::cmp::Ordering::Greater {
                        return Err(KernelError::new(
                            "invalid_stateful_stream_range",
                            "The stream request end must be later than its effective start.",
                        ));
                    }
                }
                if let (Some(end), Some(current)) = (&end, current) {
                    if compare_media_times(end, current)? != std::cmp::Ordering::Greater {
                        return Err(KernelError::new(
                            "stateful_request_repeated",
                            "The requested stream range is already at or before the committed cursor.",
                        ));
                    }
                }
                if let Some(start) = &effective_start {
                    let position = if let Some(end) = &end {
                        RequestPosition::Interval(
                            TimeInterval::new(start.clone(), end.clone())
                                .map_err(time_error_to_kernel)?,
                        )
                    } else {
                        RequestPosition::Point(start.clone())
                    };
                    if let Some(previous) = self.last_positions.get(&key) {
                        validate_request_position(previous, &position)?;
                    }
                } else if self.last_positions.contains_key(&key) {
                    return Err(KernelError::new(
                        "stateful_stream_start_required",
                        "A stream must provide an explicit start after prior stateful point progress when no cursor is available.",
                    ));
                }
                PendingRequestKind::Stream {
                    cursor_key,
                    start: effective_start,
                    end,
                }
            }
            TemporalDemand::Union { .. } => {
                return Err(KernelError::new(
                    "unsupported_stateful_request_extent",
                    "A request with a composite temporal extent cannot be used as one stateful execution position.",
                ));
            }
        };

        let ticket_id = self.next_ticket_id;
        self.next_ticket_id = self.next_ticket_id.checked_add(1).ok_or_else(|| {
            KernelError::new(
                "stateful_request_ticket_exhausted",
                "The scheduler session exhausted its request reservation identifiers.",
            )
        })?;
        let _ = self.pending.insert(
            key.clone(),
            PendingRequest {
                ticket_id,
                kind,
                execution_started: false,
            },
        );
        Ok(PendingStatefulRequest {
            session_id: self.session_id.clone(),
            ticket_id,
            key,
            identity,
        })
    }

    /// Obtains the persistent state handle associated with a live request reservation.
    pub fn state_handle_for_request(
        &mut self,
        executor: &KernelExecutor,
        ticket: &PendingStatefulRequest,
    ) -> Result<&mut KernelStateHandle, KernelError> {
        self.validate_pending_ticket(ticket)?;
        if executor.node_id() != ticket.key.node_id
            || kernel_state_identity(executor)? != ticket.identity
        {
            return Err(KernelError::new(
                "stateful_request_kernel_mismatch",
                "The request reservation belongs to a different node or kernel implementation.",
            ));
        }
        if self
            .states
            .get(&ticket.key)
            .is_some_and(KernelStateHandle::is_execution_active)
        {
            return Err(KernelError::new(
                "stateful_request_execution_active",
                "The state handle cannot be accessed while its kernel future is active.",
            ));
        }
        if self
            .pending
            .get(&ticket.key)
            .is_some_and(|pending| pending.execution_started)
        {
            return Err(KernelError::new(
                "stateful_request_already_started",
                "The state handle cannot be accessed after kernel execution has started.",
            ));
        }
        self.get_or_create_state_handle(executor, ticket.key.scope_key.clone())
    }

    /// Creates an owned state handle for an asynchronous request and marks its reservation started.
    ///
    /// The returned lease shares the session-owned state cell and lifecycle flags, but does not
    /// borrow the session. The kernel future holds an active-execution guard until it completes or
    /// is dropped; session access and ticket completion are rejected while that guard is active.
    /// The pending ticket continues to exclude another request for the same persistent scope.
    pub fn execution_lease_for_request(
        &mut self,
        executor: &KernelExecutor,
        ticket: &PendingStatefulRequest,
    ) -> Result<KernelStateHandle, KernelError> {
        let lease = self
            .state_handle_for_request(executor, ticket)?
            .execution_lease();
        self.mark_stateful_request_started(ticket)?;
        Ok(lease)
    }

    /// Marks the reserved request as entering kernel execution.
    ///
    /// The state handle must already have been obtained with state_handle_for_request.
    pub fn mark_stateful_request_started(
        &mut self,
        ticket: &PendingStatefulRequest,
    ) -> Result<(), KernelError> {
        self.validate_pending_ticket(ticket)?;
        let handle = self.states.get(&ticket.key).ok_or_else(|| {
            KernelError::new(
                "stateful_request_state_handle_missing",
                "The persistent state handle must be obtained before execution starts.",
            )
        })?;
        if !handle.is_usable() {
            return Err(KernelError::new(
                "kernel_state_invalidated",
                "The persistent state was invalidated and must be reset or restored.",
            ));
        }
        let pending = self.pending.get_mut(&ticket.key).ok_or_else(|| {
            KernelError::new(
                "stateful_request_reservation_missing",
                "The stateful request reservation no longer exists.",
            )
        })?;
        if pending.execution_started {
            return Err(KernelError::new(
                "stateful_request_already_started",
                "The stateful request has already entered kernel execution.",
            ));
        }
        pending.execution_started = true;
        Ok(())
    }

    /// Commits request progress after successful kernel execution.
    ///
    /// Stream requests require the next cursor. Non-stream requests must not supply one.
    pub fn commit_stateful_request(
        &mut self,
        ticket: &PendingStatefulRequest,
        next_cursor: Option<MediaTime>,
    ) -> Result<(), KernelError> {
        self.validate_pending_ticket(ticket)?;
        let pending = self.pending.get(&ticket.key).ok_or_else(|| {
            KernelError::new(
                "stateful_request_reservation_missing",
                "The stateful request reservation no longer exists.",
            )
        })?;
        if !pending.execution_started {
            return Err(KernelError::new(
                "stateful_request_not_started",
                "A request must enter kernel execution before its progress can be committed.",
            ));
        }
        if self
            .states
            .get(&ticket.key)
            .is_some_and(KernelStateHandle::is_execution_active)
        {
            return Err(KernelError::new(
                "stateful_request_execution_active",
                "A stateful request cannot be committed while its kernel future is still active.",
            ));
        }

        match &pending.kind {
            PendingRequestKind::Position(position) => {
                if next_cursor.is_some() {
                    return Err(KernelError::new(
                        "unexpected_stream_cursor",
                        "A non-stream request cannot commit a stream cursor.",
                    ));
                }
                let position = position.clone();
                let _ = self.pending.remove(&ticket.key);
                let _ = self.last_positions.insert(ticket.key.clone(), position);
            }
            PendingRequestKind::Stream {
                cursor_key,
                start,
                end,
            } => {
                let next = next_cursor.ok_or_else(|| {
                    KernelError::new(
                        "stream_cursor_required",
                        "A successful stream request must commit its next cursor.",
                    )
                })?;
                validate_cursor_advance(&self.stream_cursors, cursor_key, &next)?;
                if let Some(start) = start {
                    if compare_media_times(&next, start)? != std::cmp::Ordering::Greater {
                        return Err(KernelError::new(
                            "stream_cursor_not_advanced",
                            "The next stream cursor must be later than the effective request start.",
                        ));
                    }
                }
                if let Some(end) = end {
                    if compare_media_times(&next, end)? == std::cmp::Ordering::Greater {
                        return Err(KernelError::new(
                            "stream_cursor_exceeds_request_end",
                            "The committed stream cursor cannot exceed the request's exclusive end.",
                        ));
                    }
                }
                let position = start
                    .as_ref()
                    .map(|start| {
                        TimeInterval::new(start.clone(), next.clone())
                            .map(RequestPosition::Interval)
                            .map_err(time_error_to_kernel)
                    })
                    .transpose()?;
                let cursor_key = cursor_key.clone();
                let _ = self.pending.remove(&ticket.key);
                let _ = self.stream_cursors.insert(cursor_key, next);
                if let Some(position) = position {
                    let _ = self.last_positions.insert(ticket.key.clone(), position);
                }
            }
        }
        Ok(())
    }

    /// Releases a reservation before execution starts, without changing persistent state.
    pub fn cancel_stateful_request(
        &mut self,
        ticket: &PendingStatefulRequest,
    ) -> Result<(), KernelError> {
        self.validate_pending_ticket(ticket)?;
        let pending = self.pending.get(&ticket.key).ok_or_else(|| {
            KernelError::new(
                "stateful_request_reservation_missing",
                "The stateful request reservation no longer exists.",
            )
        })?;
        if self
            .states
            .get(&ticket.key)
            .is_some_and(KernelStateHandle::is_execution_active)
        {
            return Err(KernelError::new(
                "stateful_request_execution_active",
                "A stateful request must stop its kernel future before it can be cancelled.",
            ));
        }
        if pending.execution_started {
            return Err(KernelError::new(
                "stateful_request_already_started",
                "An execution that has started must be aborted, not canceled.",
            ));
        }
        let _ = self.pending.remove(&ticket.key);
        Ok(())
    }

    /// Aborts an attempted execution and invalidates its state until reset or restoration.
    ///
    /// This prevents an uncommitted kernel mutation from being reused as if it had not occurred.
    pub fn abort_stateful_request(
        &mut self,
        ticket: &PendingStatefulRequest,
    ) -> Result<(), KernelError> {
        self.validate_pending_ticket(ticket)?;
        let pending = self.pending.get(&ticket.key).ok_or_else(|| {
            KernelError::new(
                "stateful_request_reservation_missing",
                "The stateful request reservation no longer exists.",
            )
        })?;
        if !pending.execution_started {
            return Err(KernelError::new(
                "stateful_request_not_started",
                "A request must enter kernel execution before it can be aborted.",
            ));
        }
        if self
            .states
            .get(&ticket.key)
            .is_some_and(KernelStateHandle::is_execution_active)
        {
            return Err(KernelError::new(
                "stateful_request_execution_active",
                "A stateful request must stop its kernel future before it can be aborted.",
            ));
        }
        if let Some(handle) = self.states.get_mut(&ticket.key) {
            handle.invalidate();
        }
        let _ = self.pending.remove(&ticket.key);
        Ok(())
    }

    fn validate_pending_ticket(&self, ticket: &PendingStatefulRequest) -> Result<(), KernelError> {
        if !Arc::ptr_eq(&ticket.session_id, &self.session_id) {
            return Err(KernelError::new(
                "stateful_request_session_mismatch",
                "The request reservation belongs to a different scheduler session.",
            ));
        }
        let pending = self.pending.get(&ticket.key).ok_or_else(|| {
            KernelError::new(
                "stateful_request_reservation_missing",
                "The stateful request reservation no longer exists.",
            )
        })?;
        if pending.ticket_id != ticket.ticket_id {
            return Err(KernelError::new(
                "stateful_request_reservation_stale",
                "The request reservation has already been superseded or consumed.",
            ));
        }
        Ok(())
    }

    pub fn reset_node_state(&mut self, node_id: &str) -> Result<(), KernelError> {
        let key = SessionStateKey {
            node_id: node_id.to_owned(),
            scope_key: KernelStateScopeKey::Node,
        };
        if self
            .pending
            .keys()
            .any(|pending_key| pending_key.node_id == node_id)
        {
            return Err(KernelError::new(
                "stateful_request_in_progress",
                "Cannot reset node state while a request is in flight.",
            ));
        }
        let handle = self.states.get_mut(&key).ok_or_else(|| {
            KernelError::new(
                "scheduler_state_not_found",
                format!("No per-node state exists for node '{node_id}'."),
            )
        })?;
        handle.reset()?;
        self.last_positions
            .retain(|position_key, _| position_key.node_id != node_id);
        self.stream_cursors
            .retain(|(cursor_node_id, _), _| cursor_node_id != node_id);
        Ok(())
    }

    /// Resets one node's state for a stream and clears that stream's committed cursor.
    pub fn reset_stream(&mut self, node_id: &str, stream_id: &str) -> Result<(), KernelError> {
        validate_stream_identity(node_id, stream_id)?;
        let key = SessionStateKey {
            node_id: node_id.to_owned(),
            scope_key: KernelStateScopeKey::Stream(stream_id.to_owned()),
        };
        let cursor_key = (node_id.to_owned(), stream_id.to_owned());
        let has_pending = self.pending.keys().any(|pending_key| {
            if pending_key.node_id != node_id {
                return false;
            }
            match &pending_key.scope_key {
                KernelStateScopeKey::Node => true,
                KernelStateScopeKey::Stream(pending_stream_id) => pending_stream_id == stream_id,
                KernelStateScopeKey::Request(_) => false,
            }
        });
        if has_pending {
            return Err(KernelError::new(
                "stateful_request_in_progress",
                "Cannot reset a stream while a request is in flight.",
            ));
        }
        if let Some(handle) = self.states.get_mut(&key) {
            handle.reset()?;
        }
        let _ = self.stream_cursors.remove(&cursor_key);
        let _ = self.last_positions.remove(&key);
        Ok(())
    }

    pub fn checkpoint_state(
        &self,
        executor: &KernelExecutor,
        scope_key: &KernelStateScopeKey,
    ) -> Result<Option<SchedulerStateCheckpoint>, KernelError> {
        validate_persistent_scope(executor, scope_key)?;
        let key = SessionStateKey {
            node_id: executor.node_id().to_owned(),
            scope_key: scope_key.clone(),
        };
        if self.pending.contains_key(&key) {
            return Err(KernelError::new(
                "stateful_request_in_progress",
                "Cannot checkpoint state while a request is in flight.",
            ));
        }
        let handle = self.states.get(&key).ok_or_else(|| {
            KernelError::new(
                "scheduler_state_not_found",
                "No persistent state exists for the requested node and scope identity.",
            )
        })?;
        if !handle_matches_executor(handle, executor, scope_key) {
            return Err(KernelError::new(
                "kernel_state_identity_mismatch",
                "The stored state belongs to a different node or kernel implementation.",
            ));
        }
        let Some(checkpoint) = handle.checkpoint()? else {
            return Ok(None);
        };
        let mut stream_cursors: Vec<_> = self
            .stream_cursors
            .iter()
            .filter(|((node_id, stream_id), _)| {
                node_id == executor.node_id()
                    && match scope_key {
                        KernelStateScopeKey::Node => true,
                        KernelStateScopeKey::Stream(scope_stream_id) => {
                            stream_id == scope_stream_id
                        }
                        KernelStateScopeKey::Request(_) => false,
                    }
            })
            .map(|((_, stream_id), cursor)| (stream_id.clone(), cursor.clone()))
            .collect();
        stream_cursors.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(Some(SchedulerStateCheckpoint {
            node_id: executor.node_id().to_owned(),
            kernel_key: executor.descriptor().key.clone(),
            implementation_id: executor.descriptor().implementation_id.clone(),
            implementation_version: executor.descriptor().implementation_version,
            backend_id: executor.descriptor().backend_id.clone(),
            scope: handle.scope().clone(),
            scope_key: scope_key.clone(),
            checkpoint,
            progress: self.last_positions.get(&key).cloned(),
            stream_cursors,
        }))
    }

    pub fn restore_state(
        &mut self,
        executor: &KernelExecutor,
        scope_key: KernelStateScopeKey,
        checkpoint: &SchedulerStateCheckpoint,
    ) -> Result<(), KernelError> {
        validate_persistent_scope(executor, &scope_key)?;
        if checkpoint.node_id != executor.node_id()
            || checkpoint.kernel_key != executor.descriptor().key
            || checkpoint.implementation_id != executor.descriptor().implementation_id
            || checkpoint.implementation_version != executor.descriptor().implementation_version
            || checkpoint.backend_id != executor.descriptor().backend_id
            || executor.definition().state_scope() != Some(&checkpoint.scope)
            || checkpoint.scope_key != scope_key
        {
            return Err(KernelError::new(
                "scheduler_checkpoint_identity_mismatch",
                "The checkpoint belongs to a different node, kernel implementation, backend, or state scope.",
            ));
        }

        let key = SessionStateKey {
            node_id: executor.node_id().to_owned(),
            scope_key: scope_key.clone(),
        };
        if self.pending.contains_key(&key) {
            return Err(KernelError::new(
                "stateful_request_in_progress",
                "Cannot restore state while a request is in flight.",
            ));
        }
        let replace_existing = self
            .states
            .get(&key)
            .is_some_and(|handle| !handle_matches_executor(handle, executor, &scope_key));
        if replace_existing {
            let _ = self.states.remove(&key);
        }
        let handle = match self.states.entry(key.clone()) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let handle = executor
                    .create_state(Some(scope_key.clone()))?
                    .ok_or_else(|| {
                        KernelError::new(
                            "scheduler_state_creation_failed",
                            "A stateful executor did not create its required state handle.",
                        )
                    })?;
                entry.insert(handle)
            }
        };
        handle.restore(&checkpoint.checkpoint)?;
        let _ = self.last_positions.remove(&key);
        if let Some(progress) = checkpoint.progress.clone() {
            let _ = self.last_positions.insert(key.clone(), progress);
        }
        match &scope_key {
            KernelStateScopeKey::Node => self
                .stream_cursors
                .retain(|(cursor_node_id, _), _| cursor_node_id != executor.node_id()),
            KernelStateScopeKey::Stream(stream_id) => {
                let _ = self
                    .stream_cursors
                    .remove(&(executor.node_id().to_owned(), stream_id.clone()));
            }
            KernelStateScopeKey::Request(_) => {}
        }
        for (stream_id, cursor) in &checkpoint.stream_cursors {
            let _ = self.stream_cursors.insert(
                (executor.node_id().to_owned(), stream_id.clone()),
                cursor.clone(),
            );
        }
        Ok(())
    }

    pub fn stream_cursor(&self, node_id: &str, stream_id: &str) -> Option<&MediaTime> {
        self.stream_cursors
            .get(&(node_id.to_owned(), stream_id.to_owned()))
    }

    /// Commits a cursor for a stateless stream after a successful pull.
    ///
    /// Stateful streams must commit their cursor through commit_stateful_request.
    pub fn advance_stream_cursor(
        &mut self,
        node_id: &str,
        stream_id: &str,
        next: MediaTime,
    ) -> Result<(), KernelError> {
        validate_stream_identity(node_id, stream_id)?;
        let key = (node_id.to_owned(), stream_id.to_owned());
        if self
            .pending
            .keys()
            .any(|pending_key| pending_key.node_id == node_id)
        {
            return Err(KernelError::new(
                "stateful_request_in_progress",
                "A stream cursor cannot advance while a request for the node is in flight.",
            ));
        }
        if self.states.keys().any(|state_key| {
            state_key.node_id == node_id
                && matches!(
                    &state_key.scope_key,
                    KernelStateScopeKey::Node | KernelStateScopeKey::Stream(_)
                )
        }) || self
            .last_positions
            .keys()
            .any(|position_key| position_key.node_id == node_id)
        {
            return Err(KernelError::new(
                "stateful_stream_requires_reservation",
                "A stateful stream cursor must be committed through a request reservation.",
            ));
        }
        validate_cursor_advance(&self.stream_cursors, &key, &next)?;
        let _ = self.stream_cursors.insert(key, next);
        Ok(())
    }

    /// Drops every state handle and cursor owned by this session.
    pub fn clear(&mut self) {
        self.states.clear();
        self.stream_cursors.clear();
        self.last_positions.clear();
        self.pending.clear();
    }
}

fn kernel_state_identity(executor: &KernelExecutor) -> Result<KernelStateIdentity, KernelError> {
    let scope = executor.definition().state_scope().ok_or_else(|| {
        KernelError::new(
            "scheduler_state_for_stateless_node",
            "A stateless node cannot reserve a stateful request.",
        )
    })?;
    Ok(KernelStateIdentity {
        kernel_key: executor.descriptor().key.clone(),
        implementation_id: executor.descriptor().implementation_id.clone(),
        implementation_version: executor.descriptor().implementation_version,
        backend_id: executor.descriptor().backend_id.clone(),
        scope: scope.clone(),
    })
}

fn time_error_to_kernel(error: crate::TimeError) -> KernelError {
    KernelError::new(error.code, error.message)
}

fn compare_media_times(
    left: &MediaTime,
    right: &MediaTime,
) -> Result<std::cmp::Ordering, KernelError> {
    left.cmp_exact(right).map_err(time_error_to_kernel)
}

fn validate_position_after_stream_cursor(
    cursors: &HashMap<(String, String), MediaTime>,
    state_key: &SessionStateKey,
    position: &RequestPosition,
) -> Result<(), KernelError> {
    let KernelStateScopeKey::Stream(stream_id) = &state_key.scope_key else {
        return Ok(());
    };
    let cursor_key = (state_key.node_id.clone(), stream_id.clone());
    let Some(cursor) = cursors.get(&cursor_key) else {
        return Ok(());
    };

    use std::cmp::Ordering;

    match position {
        RequestPosition::Point(time) => match compare_media_times(time, cursor)? {
            Ordering::Less => Err(KernelError::new(
                "stateful_request_out_of_order",
                "The point request precedes the committed stream cursor.",
            )),
            Ordering::Equal => Ok(()),
            Ordering::Greater => Err(KernelError::new(
                "stateful_request_gap",
                "The point request skips beyond the committed stream cursor.",
            )),
        },
        RequestPosition::Interval(interval) => {
            match compare_media_times(&interval.start, cursor)? {
                Ordering::Equal => Ok(()),
                Ordering::Greater => Err(KernelError::new(
                    "stateful_request_gap",
                    "The interval request skips beyond the committed stream cursor.",
                )),
                Ordering::Less => {
                    if compare_media_times(&interval.end, cursor)? != Ordering::Greater {
                        Err(KernelError::new(
                            "stateful_request_out_of_order",
                            "The interval request lies before the committed stream cursor.",
                        ))
                    } else {
                        Err(KernelError::new(
                            "stateful_request_overlap",
                            "The interval request overlaps the committed stream cursor.",
                        ))
                    }
                }
            }
        }
    }
}

fn validate_cursor_advance(
    cursors: &HashMap<(String, String), MediaTime>,
    key: &(String, String),
    next: &MediaTime,
) -> Result<(), KernelError> {
    if !next.is_valid() {
        return Err(KernelError::new(
            "invalid_stream_cursor",
            "A stream cursor must contain a valid rational timestamp.",
        ));
    }
    if let Some(current) = cursors.get(key) {
        match compare_media_times(next, current)? {
            std::cmp::Ordering::Greater => {}
            std::cmp::Ordering::Equal => {
                return Err(KernelError::new(
                    "stream_cursor_not_advanced",
                    "A committed stream cursor must be strictly later than its current value.",
                ));
            }
            std::cmp::Ordering::Less => {
                return Err(KernelError::new(
                    "stream_cursor_regression",
                    "A stream cursor cannot move backwards without an explicit stream reset.",
                ));
            }
        }
    }
    Ok(())
}

fn validate_request_position(
    previous: &RequestPosition,
    next: &RequestPosition,
) -> Result<(), KernelError> {
    use std::cmp::Ordering;

    match (previous, next) {
        (RequestPosition::Point(previous), RequestPosition::Point(next)) => {
            match compare_media_times(next, previous)? {
                Ordering::Greater => Ok(()),
                Ordering::Equal => Err(KernelError::new(
                    "stateful_request_repeated",
                    "A point request cannot be evaluated twice against the same persistent state.",
                )),
                Ordering::Less => Err(KernelError::new(
                    "stateful_request_out_of_order",
                    "A point request precedes the last committed stateful request.",
                )),
            }
        }
        (RequestPosition::Point(previous), RequestPosition::Interval(next)) => {
            match compare_media_times(&next.start, previous)? {
                Ordering::Greater => Err(KernelError::new(
                    "stateful_request_gap",
                    "An interval request cannot skip beyond the last committed point without an explicit reset or replay.",
                )),
                Ordering::Equal => Err(KernelError::new(
                    "stateful_request_repeated",
                    "The interval includes a point already evaluated by the persistent state.",
                )),
                Ordering::Less => Err(KernelError::new(
                    "stateful_request_out_of_order",
                    "The interval request begins before the last committed point.",
                )),
            }
        }
        (RequestPosition::Interval(previous), RequestPosition::Point(next)) => {
            if compare_media_times(next, &previous.start)? == Ordering::Less {
                return Err(KernelError::new(
                    "stateful_request_out_of_order",
                    "The point request precedes the last committed interval.",
                ));
            }
            match compare_media_times(next, &previous.end)? {
                Ordering::Less => Err(KernelError::new(
                    "stateful_request_overlap",
                    "The point request overlaps the last committed half-open interval.",
                )),
                Ordering::Equal => Ok(()),
                Ordering::Greater => Err(KernelError::new(
                    "stateful_request_gap",
                    "The point request skips beyond the last committed interval without an explicit reset or replay.",
                )),
            }
        }
        (RequestPosition::Interval(previous), RequestPosition::Interval(next)) => {
            if compare_media_times(&next.start, &previous.start)? == Ordering::Less {
                return Err(KernelError::new(
                    "stateful_request_out_of_order",
                    "The interval request begins before the last committed interval.",
                ));
            }
            match compare_media_times(&next.start, &previous.end)? {
                Ordering::Less => Err(KernelError::new(
                    "stateful_request_overlap",
                    "The interval request overlaps the last committed half-open interval.",
                )),
                Ordering::Equal => Ok(()),
                Ordering::Greater => Err(KernelError::new(
                    "stateful_request_gap",
                    "The interval request skips beyond the last committed interval without an explicit reset or replay.",
                )),
            }
        }
    }
}

fn validate_persistent_scope(
    executor: &KernelExecutor,
    scope_key: &KernelStateScopeKey,
) -> Result<(), KernelError> {
    let scope = executor.definition().state_scope().ok_or_else(|| {
        KernelError::new(
            "scheduler_state_for_stateless_node",
            "A stateless node cannot be assigned scheduler-owned state.",
        )
    })?;
    scope_key.validate_for_scope(scope)?;
    if matches!(scope, StateScope::PerFrame | StateScope::PerRequest) {
        return Err(KernelError::new(
            "scheduler_ephemeral_state_not_persistent",
            "Per-frame and per-request state must remain local to one evaluation request.",
        ));
    }
    Ok(())
}

fn handle_matches_executor(
    handle: &KernelStateHandle,
    executor: &KernelExecutor,
    scope_key: &KernelStateScopeKey,
) -> bool {
    handle.node_id() == executor.node_id()
        && handle.kernel_key() == &executor.descriptor().key
        && handle.implementation_id() == executor.descriptor().implementation_id.as_str()
        && handle.implementation_version() == executor.descriptor().implementation_version
        && handle.backend_id() == executor.descriptor().backend_id.as_str()
        && handle.scope_key() == scope_key
        && executor
            .definition()
            .state_scope()
            .is_some_and(|scope| handle.scope() == scope)
}

fn validate_stream_identity(node_id: &str, stream_id: &str) -> Result<(), KernelError> {
    if node_id.trim().is_empty() || stream_id.trim().is_empty() {
        return Err(KernelError::new(
            "invalid_stream_identity",
            "Node and stream identifiers must not be empty.",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::{
        collections::{BTreeMap, BTreeSet},
        num::NonZeroUsize,
        task::{Context, Poll, Waker},
    };

    use aevum_core::{ExecutionSemantics, NodeDefinition, ResourceRequirements, TemporalWindow};
    use serde_json::Map;

    use crate::{
        CancellationToken, EvaluationRequestKind, KernelContext, KernelDescriptor,
        KernelDeterminism, KernelFactory, KernelFuture, KernelInputs, KernelInstance, KernelKey,
        KernelOutputs, KernelState,
    };

    struct TestFactory {
        descriptor: KernelDescriptor,
    }

    impl KernelFactory for TestFactory {
        fn descriptor(&self) -> &KernelDescriptor {
            &self.descriptor
        }

        fn create_instance(
            &self,
            _node_id: &str,
            _parameters: Arc<Map<String, serde_json::Value>>,
        ) -> Result<Box<dyn KernelInstance>, KernelError> {
            Ok(Box::new(TestInstance))
        }
    }

    struct TestInstance;

    impl KernelInstance for TestInstance {
        fn create_state(&self) -> Result<Option<Box<dyn KernelState>>, KernelError> {
            Ok(Some(Box::new(TestState { value: 7 })))
        }

        fn execute<'a>(
            &'a self,
            _context: KernelContext,
            _inputs: KernelInputs,
            state: Option<&'a std::sync::Mutex<Box<dyn KernelState>>>,
        ) -> KernelFuture<'a> {
            Box::pin(async move {
                if let Some(state) = state {
                    let mut state = state.lock().map_err(|_| {
                        KernelError::new("test_state_lock_failed", "Test state lock failed.")
                    })?;
                    let state =
                        state
                            .as_any_mut()
                            .downcast_mut::<TestState>()
                            .ok_or_else(|| {
                                KernelError::new(
                                    "test_state_type_mismatch",
                                    "The test kernel received an unexpected state type.",
                                )
                            })?;
                    state.value += 1;
                }
                Ok(KernelOutputs::new())
            })
        }
    }

    struct TestState {
        value: u64,
    }

    impl KernelState for TestState {
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }

        fn reset(&mut self) -> Result<(), KernelError> {
            self.value = 0;
            Ok(())
        }

        fn checkpoint(&self) -> Result<Option<KernelStateCheckpoint>, KernelError> {
            Ok(Some(KernelStateCheckpoint::new(
                1,
                self.value.to_le_bytes().to_vec(),
            )?))
        }

        fn restore(&mut self, checkpoint: &KernelStateCheckpoint) -> Result<(), KernelError> {
            if checkpoint.format_version() != 1 || checkpoint.payload().len() != 8 {
                return Err(KernelError::new(
                    "invalid_test_checkpoint",
                    "Test checkpoints must use version 1 and contain 8 bytes.",
                ));
            }
            self.value = u64::from_le_bytes(
                checkpoint
                    .payload()
                    .try_into()
                    .expect("length was validated"),
            );
            Ok(())
        }
    }

    fn executor(node_id: &str, scope: StateScope, implementation_id: &str) -> KernelExecutor {
        let definition = Arc::new(NodeDefinition {
            kind: "test.stateful".to_owned(),
            version: 1,
            inputs: Vec::new(),
            outputs: Vec::new(),
            parameters_schema: serde_json::json!({"type": "object"}),
            metadata: aevum_core::NodeMetadata {
                metadata_version: 1,
                summary: "Test stateful session operation.".to_owned(),
                description: "A stateful node used to verify session request lifecycle behavior."
                    .to_owned(),
                domain: "test.session".to_owned(),
                tags: vec!["test".to_owned(), "stateful".to_owned()],
                parameters: BTreeMap::new(),
                inputs: BTreeMap::new(),
                outputs: BTreeMap::new(),
                examples: vec![aevum_core::NodeExample {
                    id: "basic".to_owned(),
                    title: "Stateful operation".to_owned(),
                    description: "Create a stateful test instance with no parameters.".to_owned(),
                    parameters: BTreeMap::new(),
                }],
                limitations: vec!["This definition is used only by session tests.".to_owned()],
            },
            execution: ExecutionSemantics::Stateful { scope },
            temporal_window: TemporalWindow::default(),
            capabilities: Vec::new(),
            resources: ResourceRequirements {
                cpu_threads: 0,
                memory_bytes: 0,
                gpu_memory_bytes: 0,
                gpu_required: false,
            },
        });
        let descriptor = KernelDescriptor {
            key: KernelKey {
                node_kind: definition.kind.clone(),
                node_definition_version: definition.version,
            },
            implementation_id: implementation_id.to_owned(),
            implementation_version: 1,
            backend_id: "cpu.reference".to_owned(),
            capabilities: Vec::new(),
            request_kinds: BTreeSet::from([
                EvaluationRequestKind::At,
                EvaluationRequestKind::Interval,
                EvaluationRequestKind::Frame,
                EvaluationRequestKind::AudioSamples,
                EvaluationRequestKind::Stream,
            ]),
            determinism: KernelDeterminism::Deterministic,
        };
        let factory: Arc<dyn KernelFactory> = Arc::new(TestFactory { descriptor });
        KernelExecutor::new(factory, definition, node_id, Arc::new(Map::new())).unwrap()
    }

    fn time(ticks: i64, numerator: i64, denominator: u64) -> MediaTime {
        MediaTime {
            ticks,
            timebase: aevum_core::Rational {
                numerator,
                denominator,
            },
        }
    }

    fn project_timebase() -> aevum_core::Rational {
        aevum_core::Rational {
            numerator: 30,
            denominator: 1,
        }
    }

    fn at(ticks: i64) -> EvaluationRequest {
        EvaluationRequest::At {
            time: time(ticks, 30, 1),
        }
    }

    fn interval_request(start: i64, end: i64) -> EvaluationRequest {
        EvaluationRequest::Interval {
            interval: TimeInterval::new(time(start, 30, 1), time(end, 30, 1)).unwrap(),
            max_items: NonZeroUsize::new(100).unwrap(),
        }
    }

    fn stream_request(start: Option<i64>, end: Option<i64>) -> EvaluationRequest {
        EvaluationRequest::Stream {
            start: start.map(|ticks| time(ticks, 30, 1)),
            end: end.map(|ticks| time(ticks, 30, 1)),
            max_items: NonZeroUsize::new(100).unwrap(),
        }
    }

    fn start_request(
        session: &mut SchedulerSession,
        executor: &KernelExecutor,
        ticket: &PendingStatefulRequest,
    ) {
        session.state_handle_for_request(executor, ticket).unwrap();
        session.mark_stateful_request_started(ticket).unwrap();
    }

    #[test]
    fn persistent_state_is_scoped_by_node_and_stream_and_isolated_by_session() {
        let node_executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let key = KernelStateScopeKey::Stream("stream-a".to_owned());
        let mut first_session = SchedulerSession::new();
        let mut second_session = SchedulerSession::new();

        let first = first_session
            .state_handle(&node_executor, key.clone())
            .unwrap() as *mut _;
        let reused = first_session
            .state_handle(&node_executor, key.clone())
            .unwrap() as *mut _;
        assert!(std::ptr::eq(first, reused));

        first_session
            .state_handle(
                &node_executor,
                KernelStateScopeKey::Stream("stream-b".to_owned()),
            )
            .unwrap();
        let other_node_executor = executor("node-b", StateScope::PerStream, "test.kernel");
        first_session
            .state_handle(&other_node_executor, key.clone())
            .unwrap();

        let first_after_insert = first_session
            .state_handle(&node_executor, key.clone())
            .unwrap() as *mut _;
        let other_stream = first_session
            .state_handle(
                &node_executor,
                KernelStateScopeKey::Stream("stream-b".to_owned()),
            )
            .unwrap() as *mut _;
        let other_node = first_session
            .state_handle(&other_node_executor, key.clone())
            .unwrap() as *mut _;
        let other_session = second_session.state_handle(&node_executor, key).unwrap() as *mut _;

        assert!(!std::ptr::eq(first_after_insert, other_stream));
        assert!(!std::ptr::eq(first_after_insert, other_node));
        assert!(!std::ptr::eq(first_after_insert, other_session));
    }

    #[test]
    fn state_is_not_reused_across_kernel_implementation_changes() {
        let first_executor = executor("node-a", StateScope::PerNode, "test.kernel.v1");
        let replacement_executor = executor("node-a", StateScope::PerNode, "test.kernel.v2");
        let mut session = SchedulerSession::new();

        session
            .state_handle(&first_executor, KernelStateScopeKey::Node)
            .unwrap();
        let replacement = session
            .state_handle(&replacement_executor, KernelStateScopeKey::Node)
            .unwrap();

        assert_eq!(replacement.implementation_id(), "test.kernel.v2");
    }

    #[test]
    fn rejects_persistent_storage_for_ephemeral_state_scopes() {
        let executor = executor("node-a", StateScope::PerRequest, "test.kernel");
        let error = SchedulerSession::new()
            .state_handle(
                &executor,
                KernelStateScopeKey::Request("request-a".to_owned()),
            )
            .err()
            .unwrap();
        assert_eq!(error.code, "scheduler_ephemeral_state_not_persistent");
    }

    #[test]
    fn stream_cursors_are_exact_monotonic_and_session_local() {
        let mut first_session = SchedulerSession::new();
        let second_session = SchedulerSession::new();

        first_session
            .advance_stream_cursor("node-a", "stream-a", time(10, 30, 1))
            .unwrap();
        first_session
            .advance_stream_cursor("node-a", "stream-a", time(22, 60, 1))
            .unwrap();
        assert_eq!(
            first_session
                .stream_cursor("node-a", "stream-a")
                .unwrap()
                .cmp_exact(&time(11, 30, 1))
                .unwrap(),
            std::cmp::Ordering::Equal
        );
        assert_eq!(
            first_session
                .advance_stream_cursor("node-a", "stream-a", time(11, 30, 1))
                .unwrap_err()
                .code,
            "stream_cursor_not_advanced"
        );
        assert_eq!(
            first_session
                .advance_stream_cursor("node-a", "stream-a", time(9, 30, 1))
                .unwrap_err()
                .code,
            "stream_cursor_regression"
        );
        assert!(second_session.stream_cursor("node-a", "stream-a").is_none());
    }

    #[test]
    fn resetting_a_stream_resets_its_state_and_cursor_together() {
        let executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let key = KernelStateScopeKey::Stream("stream-a".to_owned());
        let mut session = SchedulerSession::new();
        let ticket = session
            .begin_stateful_request(
                &executor,
                key.clone(),
                &stream_request(Some(0), Some(20)),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &ticket);
        session
            .commit_stateful_request(&ticket, Some(time(10, 30, 1)))
            .unwrap();
        let before_reset = session
            .checkpoint_state(
                &executor,
                &KernelStateScopeKey::Stream("stream-a".to_owned()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            u64::from_le_bytes(before_reset.payload().try_into().unwrap()),
            7
        );

        session.reset_stream("node-a", "stream-a").unwrap();

        assert!(session.stream_cursor("node-a", "stream-a").is_none());
        let checkpoint = session
            .checkpoint_state(
                &executor,
                &KernelStateScopeKey::Stream("stream-a".to_owned()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint.format_version(), 1);
        assert_eq!(
            u64::from_le_bytes(checkpoint.payload().try_into().unwrap()),
            0
        );
        let replay = session
            .begin_stateful_request(
                &executor,
                key,
                &stream_request(Some(0), Some(20)),
                &project_timebase(),
            )
            .unwrap();
        session.cancel_stateful_request(&replay).unwrap();
    }

    #[test]
    fn clear_drops_all_session_state_and_cursors() {
        let executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let scope_key = KernelStateScopeKey::Stream("stream-a".to_owned());
        let mut session = SchedulerSession::new();
        let ticket = session
            .begin_stateful_request(
                &executor,
                scope_key.clone(),
                &stream_request(None, Some(20)),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &ticket);
        session
            .commit_stateful_request(&ticket, Some(time(10, 30, 1)))
            .unwrap();

        session.clear();

        assert!(session.stream_cursor("node-a", "stream-a").is_none());
        assert_eq!(
            session
                .checkpoint_state(&executor, &scope_key)
                .unwrap_err()
                .code,
            "scheduler_state_not_found"
        );
    }

    #[test]
    fn restore_creates_missing_persistent_state() {
        let source_executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut source_session = SchedulerSession::new();
        source_session
            .state_handle(&source_executor, KernelStateScopeKey::Node)
            .unwrap();
        let checkpoint = source_session
            .checkpoint_state(&source_executor, &KernelStateScopeKey::Node)
            .unwrap()
            .unwrap();

        let target_executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut target_session = SchedulerSession::new();
        target_session
            .restore_state(&target_executor, KernelStateScopeKey::Node, &checkpoint)
            .unwrap();

        let restored = target_session
            .checkpoint_state(&target_executor, &KernelStateScopeKey::Node)
            .unwrap()
            .unwrap();
        assert_eq!(restored.payload(), &7u64.to_le_bytes());
    }

    #[test]
    fn checkpoint_cannot_be_restored_into_another_kernel_identity() {
        let source_executor = executor("node-a", StateScope::PerNode, "test.kernel.v1");
        let mut source_session = SchedulerSession::new();
        source_session
            .state_handle(&source_executor, KernelStateScopeKey::Node)
            .unwrap();
        let checkpoint = source_session
            .checkpoint_state(&source_executor, &KernelStateScopeKey::Node)
            .unwrap()
            .unwrap();

        let replacement_executor = executor("node-a", StateScope::PerNode, "test.kernel.v2");
        let mut target_session = SchedulerSession::new();
        assert_eq!(
            target_session
                .restore_state(
                    &replacement_executor,
                    KernelStateScopeKey::Node,
                    &checkpoint,
                )
                .unwrap_err()
                .code,
            "scheduler_checkpoint_identity_mismatch"
        );
    }

    #[test]
    fn stateful_request_reservations_serialize_commit_and_abort_progress() {
        let node_executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut session = SchedulerSession::new();
        let request = at(10);
        let ticket = session
            .begin_stateful_request(
                &node_executor,
                KernelStateScopeKey::Node,
                &request,
                &project_timebase(),
            )
            .unwrap();

        assert_eq!(
            session
                .begin_stateful_request(
                    &node_executor,
                    KernelStateScopeKey::Node,
                    &request,
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_request_in_progress"
        );
        let mut other_session = SchedulerSession::new();
        assert_eq!(
            other_session
                .abort_stateful_request(&ticket)
                .unwrap_err()
                .code,
            "stateful_request_session_mismatch"
        );
        let replacement_executor = executor("node-a", StateScope::PerNode, "test.kernel.v2");
        assert_eq!(
            session
                .state_handle_for_request(&replacement_executor, &ticket)
                .err()
                .unwrap()
                .code,
            "stateful_request_kernel_mismatch"
        );
        assert_eq!(
            session.reset_node_state("node-a").unwrap_err().code,
            "stateful_request_in_progress"
        );
        assert_eq!(
            session
                .checkpoint_state(&node_executor, &KernelStateScopeKey::Node)
                .unwrap_err()
                .code,
            "stateful_request_in_progress"
        );
        assert_eq!(
            session
                .state_handle(&node_executor, KernelStateScopeKey::Node)
                .err()
                .unwrap()
                .code,
            "stateful_request_in_progress"
        );
        assert_eq!(
            session
                .advance_stream_cursor("node-a", "stream-a", time(1, 30, 1))
                .unwrap_err()
                .code,
            "stateful_request_in_progress"
        );
        let handle = session
            .state_handle_for_request(&node_executor, &ticket)
            .unwrap();
        assert_eq!(handle.node_id(), "node-a");
        assert_eq!(
            session
                .commit_stateful_request(&ticket, None)
                .unwrap_err()
                .code,
            "stateful_request_not_started"
        );
        session.cancel_stateful_request(&ticket).unwrap();

        let retry = session
            .begin_stateful_request(
                &node_executor,
                KernelStateScopeKey::Node,
                &request,
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &node_executor, &retry);
        session.commit_stateful_request(&retry, None).unwrap();
        assert_eq!(
            session
                .begin_stateful_request(
                    &node_executor,
                    KernelStateScopeKey::Node,
                    &request,
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_request_repeated"
        );

        let forward = session
            .begin_stateful_request(
                &node_executor,
                KernelStateScopeKey::Node,
                &at(11),
                &project_timebase(),
            )
            .unwrap();
        session.cancel_stateful_request(&forward).unwrap();
        let forward_retry = session
            .begin_stateful_request(
                &node_executor,
                KernelStateScopeKey::Node,
                &at(11),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &node_executor, &forward_retry);
        session
            .commit_stateful_request(&forward_retry, None)
            .unwrap();
    }

    #[test]
    fn aborting_attempted_execution_invalidates_state_until_reset() {
        let executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut session = SchedulerSession::new();
        let ticket = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Node,
                &at(10),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &ticket);
        session.abort_stateful_request(&ticket).unwrap();

        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    KernelStateScopeKey::Node,
                    &at(11),
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "kernel_state_invalidated"
        );

        session.reset_node_state("node-a").unwrap();
        let replay = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Node,
                &at(10),
                &project_timebase(),
            )
            .unwrap();
        session.cancel_stateful_request(&replay).unwrap();
    }

    #[test]
    fn point_ordering_uses_exact_equivalence_across_rational_timebases() {
        let executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut session = SchedulerSession::new();
        let first = EvaluationRequest::At {
            time: time(10, 30, 1),
        };
        let ticket = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Node,
                &first,
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &ticket);
        session.commit_stateful_request(&ticket, None).unwrap();

        let equivalent = EvaluationRequest::At {
            time: time(1, 3, 1),
        };
        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    KernelStateScopeKey::Node,
                    &equivalent,
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_request_repeated"
        );
    }

    #[test]
    fn interval_requests_require_contiguous_non_overlapping_progress() {
        let executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut session = SchedulerSession::new();
        let first = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Node,
                &interval_request(0, 10),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &first);
        session.commit_stateful_request(&first, None).unwrap();

        let contiguous = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Node,
                &interval_request(10, 20),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &contiguous);
        session.commit_stateful_request(&contiguous, None).unwrap();

        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    KernelStateScopeKey::Node,
                    &interval_request(19, 21),
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_request_overlap"
        );
        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    KernelStateScopeKey::Node,
                    &interval_request(21, 30),
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_request_gap"
        );
        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    KernelStateScopeKey::Node,
                    &interval_request(5, 8),
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_request_out_of_order"
        );
    }

    #[test]
    fn per_stream_reservations_are_independent() {
        let executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let mut session = SchedulerSession::new();
        let first = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Stream("stream-a".to_owned()),
                &at(10),
                &project_timebase(),
            )
            .unwrap();
        let second = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Stream("stream-b".to_owned()),
                &at(10),
                &project_timebase(),
            )
            .unwrap();
        session.cancel_stateful_request(&first).unwrap();
        session.cancel_stateful_request(&second).unwrap();
    }

    #[test]
    fn resetting_one_stream_does_not_block_an_independent_stream_request() {
        let executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let mut session = SchedulerSession::new();

        let first = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Stream("stream-a".to_owned()),
                &stream_request(None, Some(20)),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &first);
        session
            .commit_stateful_request(&first, Some(time(10, 30, 1)))
            .unwrap();

        let other = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Stream("stream-b".to_owned()),
                &stream_request(None, Some(20)),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &other);

        session.reset_stream("node-a", "stream-a").unwrap();
        assert!(session.stream_cursor("node-a", "stream-a").is_none());

        session
            .commit_stateful_request(&other, Some(time(10, 30, 1)))
            .unwrap();
        assert_eq!(
            session
                .stream_cursor("node-a", "stream-b")
                .unwrap()
                .cmp_exact(&time(10, 30, 1))
                .unwrap(),
            std::cmp::Ordering::Equal
        );
    }

    #[test]
    fn stream_requests_require_per_stream_state_scope() {
        let executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut session = SchedulerSession::new();
        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    KernelStateScopeKey::Node,
                    &stream_request(None, Some(20)),
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_stream_scope_required"
        );
    }

    #[test]
    fn stream_reservations_commit_cursor_and_require_exact_continuation() {
        let executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let scope_key = KernelStateScopeKey::Stream("stream-a".to_owned());
        let mut session = SchedulerSession::new();
        let first = session
            .begin_stateful_request(
                &executor,
                scope_key.clone(),
                &stream_request(None, Some(20)),
                &project_timebase(),
            )
            .unwrap();
        assert_eq!(
            session.reset_stream("node-a", "stream-a").unwrap_err().code,
            "stateful_request_in_progress"
        );
        start_request(&mut session, &executor, &first);
        assert_eq!(
            session.cancel_stateful_request(&first).unwrap_err().code,
            "stateful_request_already_started"
        );
        assert_eq!(
            session
                .commit_stateful_request(&first, None)
                .unwrap_err()
                .code,
            "stream_cursor_required"
        );
        session.abort_stateful_request(&first).unwrap();
        session.reset_stream("node-a", "stream-a").unwrap();

        let first = session
            .begin_stateful_request(
                &executor,
                scope_key.clone(),
                &stream_request(None, Some(20)),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &first);
        session
            .commit_stateful_request(&first, Some(time(10, 30, 1)))
            .unwrap();
        assert_eq!(
            session
                .stream_cursor("node-a", "stream-a")
                .unwrap()
                .cmp_exact(&time(10, 30, 1))
                .unwrap(),
            std::cmp::Ordering::Equal
        );

        let next = session
            .begin_stateful_request(
                &executor,
                scope_key.clone(),
                &stream_request(Some(10), Some(20)),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &next);
        session
            .commit_stateful_request(&next, Some(time(20, 30, 1)))
            .unwrap();

        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    scope_key.clone(),
                    &stream_request(Some(15), Some(25)),
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_request_out_of_order"
        );
        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    scope_key,
                    &stream_request(Some(25), Some(30)),
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stream_cursor_discontinuity"
        );
    }

    #[test]
    fn checkpoints_restore_request_order_and_stream_cursors() {
        let executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let scope_key = KernelStateScopeKey::Stream("stream-a".to_owned());
        let mut source = SchedulerSession::new();
        let ticket = source
            .begin_stateful_request(
                &executor,
                scope_key.clone(),
                &stream_request(Some(10), Some(30)),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut source, &executor, &ticket);
        source
            .commit_stateful_request(&ticket, Some(time(20, 30, 1)))
            .unwrap();
        let checkpoint = source
            .checkpoint_state(&executor, &scope_key)
            .unwrap()
            .unwrap();

        let mut restored = SchedulerSession::new();
        restored
            .restore_state(&executor, scope_key.clone(), &checkpoint)
            .unwrap();
        assert_eq!(
            restored
                .stream_cursor("node-a", "stream-a")
                .unwrap()
                .cmp_exact(&time(20, 30, 1))
                .unwrap(),
            std::cmp::Ordering::Equal
        );
        assert_eq!(
            restored
                .begin_stateful_request(&executor, scope_key.clone(), &at(15), &project_timebase(),)
                .unwrap_err()
                .code,
            "stateful_request_overlap"
        );
        let forward = restored
            .begin_stateful_request(&executor, scope_key, &at(20), &project_timebase())
            .unwrap();
        restored.cancel_stateful_request(&forward).unwrap();
    }

    #[test]
    fn node_reset_clears_committed_request_order() {
        let executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let mut session = SchedulerSession::new();
        let ticket = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Node,
                &at(10),
                &project_timebase(),
            )
            .unwrap();
        start_request(&mut session, &executor, &ticket);
        session.commit_stateful_request(&ticket, None).unwrap();

        session.reset_node_state("node-a").unwrap();

        let replay = session
            .begin_stateful_request(
                &executor,
                KernelStateScopeKey::Node,
                &at(10),
                &project_timebase(),
            )
            .unwrap();
        session.cancel_stateful_request(&replay).unwrap();
    }

    #[test]
    fn rejects_empty_stream_id_and_invalid_cursor_time() {
        let mut session = SchedulerSession::new();
        assert_eq!(
            session
                .advance_stream_cursor("node-a", " ", time(0, 30, 1))
                .unwrap_err()
                .code,
            "invalid_stream_identity"
        );
        assert_eq!(
            session
                .advance_stream_cursor("node-a", "stream-a", time(0, 0, 1))
                .unwrap_err()
                .code,
            "invalid_stream_cursor"
        );
    }

    #[test]
    fn owned_state_leases_allow_independent_streams_and_guard_session_lifecycle() {
        let executor = executor("node-a", StateScope::PerStream, "test.kernel");
        let scope_a = KernelStateScopeKey::Stream("stream-a".to_owned());
        let scope_b = KernelStateScopeKey::Stream("stream-b".to_owned());
        let mut session = SchedulerSession::new();
        let ticket_a = session
            .begin_stateful_request(
                &executor,
                scope_a.clone(),
                &stream_request(Some(10), Some(20)),
                &project_timebase(),
            )
            .unwrap();
        let ticket_b = session
            .begin_stateful_request(
                &executor,
                scope_b.clone(),
                &stream_request(Some(10), Some(20)),
                &project_timebase(),
            )
            .unwrap();
        let mut lease_a = session
            .execution_lease_for_request(&executor, &ticket_a)
            .unwrap();
        let mut lease_b = session
            .execution_lease_for_request(&executor, &ticket_b)
            .unwrap();

        let future_a = executor.execute(
            stream_request(Some(10), Some(20)),
            KernelInputs::new(),
            Some(&mut lease_a),
            Some(&scope_a),
            CancellationToken::new(),
        );
        let future_b = executor.execute(
            stream_request(Some(10), Some(20)),
            KernelInputs::new(),
            Some(&mut lease_b),
            Some(&scope_b),
            CancellationToken::new(),
        );

        assert_eq!(
            session
                .begin_stateful_request(
                    &executor,
                    scope_a.clone(),
                    &stream_request(Some(20), Some(30)),
                    &project_timebase(),
                )
                .unwrap_err()
                .code,
            "stateful_request_in_progress"
        );
        assert_eq!(
            session
                .commit_stateful_request(&ticket_a, Some(time(20, 30, 1)))
                .unwrap_err()
                .code,
            "stateful_request_execution_active"
        );
        assert_eq!(
            session.abort_stateful_request(&ticket_a).unwrap_err().code,
            "stateful_request_execution_active"
        );
        assert_eq!(
            session.cancel_stateful_request(&ticket_a).unwrap_err().code,
            "stateful_request_execution_active"
        );
        assert_eq!(
            session
                .state_handle_for_request(&executor, &ticket_a)
                .err()
                .unwrap()
                .code,
            "stateful_request_execution_active"
        );

        drop(future_a);
        drop(future_b);
        assert!(!lease_a.is_execution_active());
        assert!(!lease_b.is_execution_active());
        session.abort_stateful_request(&ticket_a).unwrap();
        session.abort_stateful_request(&ticket_b).unwrap();
        assert!(!lease_a.is_usable());
        assert!(!lease_b.is_usable());
    }

    #[test]
    fn owned_state_lease_can_commit_after_successful_kernel_future() {
        let executor = executor("node-a", StateScope::PerNode, "test.kernel");
        let scope_key = KernelStateScopeKey::Node;
        let mut session = SchedulerSession::new();
        let ticket = session
            .begin_stateful_request(&executor, scope_key.clone(), &at(10), &project_timebase())
            .unwrap();
        let mut lease = session
            .execution_lease_for_request(&executor, &ticket)
            .unwrap();
        let mut future = executor.execute(
            at(10),
            KernelInputs::new(),
            Some(&mut lease),
            Some(&scope_key),
            CancellationToken::new(),
        );
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);

        assert!(matches!(
            future.as_mut().poll(&mut context),
            Poll::Ready(Ok(_))
        ));
        drop(future);

        assert!(lease.is_usable());
        assert!(!lease.is_execution_active());
        let checkpoint = lease.checkpoint().unwrap().unwrap();
        assert_eq!(
            u64::from_le_bytes(checkpoint.payload().try_into().unwrap()),
            8
        );
        session.commit_stateful_request(&ticket, None).unwrap();
        let session_checkpoint = session
            .checkpoint_state(&executor, &scope_key)
            .unwrap()
            .unwrap();
        assert_eq!(
            u64::from_le_bytes(session_checkpoint.payload().try_into().unwrap()),
            8
        );
    }
}
