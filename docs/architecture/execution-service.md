# Application execution service

## Purpose and boundary

The application execution service is the transport-neutral boundary between a validated, kernel-bound execution plan and callers such as the CLI or a future MCP adapter. It delegates graph scheduling and kernel invocation to the existing CPU runtime coordinator. It does not parse CLI arguments, own a second scheduler, or expose coordinator internals as a transport contract.

The current service is intentionally in-process. It retains bounded lifecycle records in a process-local registry and returns a serializable execution ID. Callers use that ID to inspect, cancel, and poll. The poll that completes an execution transfers its terminal result to the caller exactly once; the registry retains only bounded status metadata afterward. Lifecycle snapshots are serializable data transfer objects with stable snake-case state names. The service does not spawn threads or require an async runtime: callers poll an individual execution through their own executor, which drives the coordinator's standard Rust future. A completed result is delivered once; subsequent polls return no result while inspection continues to expose the terminal summary.

## Submission and admission

A caller supplies a `BoundExecutionPlan` and an `ExecutionRequest` containing the requested output IDs and evaluation requests, expansion limits, and CPU execution limits. The request uses public evaluation semantics rather than a pre-expanded scheduler work graph. Project validation, planning, and kernel resolution remain explicit prerequisites. The service expands requested outputs under the supplied request limits and constructs the coordinator; expansion or coordinator-construction errors are returned synchronously, before an execution ID is issued.

The service returns a process-local `ExecutionId`. The identifier is unique within the lifetime of the process and is not a persistent job identifier. It must not be used to imply that work can be recovered after process termination. The registry has a configurable maximum number of retained execution records (64 by default). Submission is rejected with `execution_registry_full` when the limit is reached. The caller removes a terminal record explicitly after consuming its result. The CPU and memory limits in an `ExecutionRequest` apply to that execution only; the service also enforces a shared process budget across all coordinators created with the same budget owner. The default process budget uses available logical CPUs, a 4 GiB declared-memory cap, and a bounded 64-coordinator registration limit; callers can supply explicit limits or share one budget across service instances.

### Process-wide resource admission

Each `ExecutionService::new` call creates an independent `CpuProcessResourceBudget`. Applications that create more than one service, or manage coordinators directly, must create one `CpuProcessResourceBudget` and share it through `with_shared_budget` or `CpuExecutionCoordinator::new_with_process_budget`. `with_process_limits` creates a service with explicit limits. The default uses the host's available logical CPU count for both aggregate in-flight work and CPU threads, a 4 GiB declared-memory cap, and at most 64 registered executions. These defaults are policy values, not detected free memory; applications should override them for their deployment and workload.

Each request must satisfy both its `CpuExecutionLimits` and the process budget. The execution-local values remain ceilings and are never raised to fit the process. A work item whose declared CPU-thread or memory requirement cannot fit the process budget is rejected synchronously with `process_resource_request_exceeds_budget` before an execution ID is issued. The coordinator first selects exactly one item using the existing graph's local ready order, dependency state, and persistent-scope rules. If process capacity is temporarily exhausted, that item remains ready and no local reservation is taken; later locally ready items are not tried as a bypass.

Admission is FIFO by first wait registration (the first poll that encounters process contention). Once queued, a coordinator keeps its place until it acquires a reservation, cancels, or drops; later waiters cannot bypass it. After acquiring one work item, its next request rejoins the tail, preventing a continuously ready execution from monopolizing capacity. The front waiter is woken only when its complete reservation fits current availability. Strict head-of-line ordering may leave smaller capacity unused, but prevents starvation provided active reservations eventually release and woken coordinators are polled. Every accepted coordinator registers before an execution ID is issued; the registration limit includes coordinators that are not currently waiting, so the queue is bounded by `max_registered_executions`. Reaching that limit returns `process_waiter_limit_exceeded` before ID issuance. `ExecutionService::cancel` removes its coordinator from the queue immediately; direct coordinator cancellation is cleaned up on its next poll or drop. No background executor is created.

A process reservation is held for the lifetime of the admitted kernel future and released through ownership drop after success, failure, cancellation, coordinator drop, or service shutdown. The process budget snapshot is available through `ExecutionService::process_resources()` and reports limits, reserved usage, available capacity, queued waiters, and registered executions. Per-execution `ExecutionSnapshot.resources` remains separate and reports only that execution's current reservation.

## Lifecycle

The observable execution states are:

| State | Meaning |
|---|---|
| `accepted` | Submission and coordinator construction succeeded; the handle has not yet been polled. |
| `running` | The handle has active request work. It may also have one additional request queued for process resources while its active work continues. |
| `waiting_for_resources` | The handle has no active request work and its next locally admissible item is queued for process-wide CPU/memory admission. |
| `cancelling` | Cooperative cancellation was requested; the coordinator has not yet published its terminal result. |
| `succeeded` | The coordinator completed without cancellation, request failure, blocked work, or diagnostics. Required root outputs have been transferred into the terminal result. |
| `failed` | The coordinator terminated without cancellation but reported diagnostics, failed work, or blocked work. |
| `cancelled` | The coordinator observed the cancellation request and completed cancellation cleanup. |

The state machine is:

`accepted -> running | waiting_for_resources -> succeeded | failed`

`accepted | running | waiting_for_resources -> cancelling -> cancelled`

Cancellation is cooperative and is not reported as a terminal outcome until the coordinator has processed it and released its internal output/state resources. A cancellation request made before the first poll moves the handle to `cancelling`; polling is still required to complete cleanup. A handle with no active work and ready work blocked by aggregate CPU or memory capacity is reported as `waiting_for_resources`. If it still has active requests, its state remains `running` while its next admission waits. Repeated cancellation requests and cancellation after terminal completion return false.

Dropping the service with unfinished executions requests cancellation and drops their coordinators and active futures. Since the service registry no longer exists, no terminal results are published in that case. Callers requiring an observable cancelled result must retain the service and poll the execution after requesting cancellation.

## Inspection and result visibility

Inspection is side-effect free. An `ExecutionSnapshot` contains the ID, lifecycle state, aggregate request counts, and current CPU resource reservations. Progress counts are derived from the coordinator's request work graph and do not expose media payloads, per-request diagnostic text, or unbounded collections. The poll that completes execution returns requested root outputs, request outcomes, and structured diagnostics to the caller. Subsequent polls return no result, while the bounded terminal summary remains inspectable until its record is removed.

A successful terminal state is published only after the coordinator has completed output transfer into `CpuExecutionResult`. A failed or cancelled execution does not claim successful output publication. Consumers must inspect request outcomes and diagnostics rather than infer success from progress reaching a numeric threshold.

The service reports aggregate counts, not a percentage or time estimate. Request work items have different costs, so a percentage derived from item counts would not represent completed work.

## Ownership and lifetime

The caller must keep each `BoundExecutionPlan` alive for at least as long as the service entries that reference it, because the existing coordinator borrows that plan. Each active registry entry owns its coordinator and cancellation token. On completion, the result is moved directly to the polling caller and is not retained by the registry; only the bounded progress and terminal state remain. The coordinator remains responsible for scheduler-session cleanup and completed-output retention. The service does not copy media buffers or introduce a second output store.

All execution state is process-local and in-memory. There is no persistence, restart recovery, cross-process lookup, or distributed scheduling contract. Those capabilities require a separate storage and ownership design and must not be implied by the execution ID.

## Error semantics

An empty output-request set is rejected with `execution_no_requests` before an ID is issued. A work item whose declared CPU-thread or memory requirement exceeds the process budget is rejected with `process_resource_request_exceeds_budget`; a full registered-execution limit is rejected with `process_waiter_limit_exceeded`. Both are synchronous submission errors and issue no execution ID. Unknown IDs in inspection, polling, cancellation, or record removal return the stable `execution_not_found` code. A known execution that has not reached a terminal state returns `execution_not_terminal` when record removal is attempted. Errors that prevent coordinator construction are returned from submission and do not create an accepted execution. Errors after acceptance are represented in the terminal result and produce the `failed` state unless cancellation was requested and observed. Cancellation takes precedence over failure when the coordinator reports a cancelled result; individual diagnostics remain available for diagnosis.

Stable `KernelError.code` values remain authoritative. Human-readable messages are explanatory and are not identifiers. The service does not collapse cancellation, resource admission, dependency blocking, kernel failure, or output-commit errors into a single success/failure message.

## Verification

The runtime integration tests exercise the service without CLI parsing. They verify the accepted snapshot and bounded progress, service and process registration limits, shared admission across services, FIFO waiter behavior, local ready-order preservation under aggregate contention, impossible-request rejection before ID issuance, reservation release on success/failure/cancellation/service drop, and the distinction between a cancellation request and the terminal cancelled state. The coordinator's existing tests remain responsible for detailed scheduling, state-scope, resource, and output-lifetime invariants.
