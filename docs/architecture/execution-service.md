# Application execution service

## Purpose and boundary

The application execution service is the transport-neutral boundary between a validated, kernel-bound execution plan and callers such as the CLI or a future MCP adapter. It delegates graph scheduling and kernel invocation to the existing CPU runtime coordinator. It does not parse CLI arguments, own a second scheduler, or expose coordinator internals as a transport contract.

The current service is intentionally in-process. It retains bounded lifecycle records in a process-local registry and returns a serializable execution ID. Callers use that ID to inspect, cancel, and poll. The poll that completes an execution transfers its terminal result to the caller exactly once; the registry retains only bounded status metadata afterward. Lifecycle snapshots are serializable data transfer objects with stable snake-case state names. The service does not spawn threads or require an async runtime: callers poll an individual execution through their own executor, which drives the coordinator's standard Rust future. A completed result is delivered once; subsequent polls return no result while inspection continues to expose the terminal summary.

## Submission and admission

A caller supplies a `BoundExecutionPlan` and an `ExecutionRequest` containing the requested output IDs and evaluation requests, expansion limits, and CPU execution limits. The request uses public evaluation semantics rather than a pre-expanded scheduler work graph. Project validation, planning, and kernel resolution remain explicit prerequisites. The service expands requested outputs under the supplied request limits and constructs the coordinator; expansion or coordinator-construction errors are returned synchronously, before an execution ID is issued.

The service returns a process-local `ExecutionId`. The identifier is unique within the lifetime of the process and is not a persistent job identifier. It must not be used to imply that work can be recovered after process termination. The registry has a configurable maximum number of retained execution records (64 by default). Submission is rejected with `execution_registry_full` when the limit is reached. The caller removes a terminal record explicitly after consuming its result. The CPU and memory limits in an `ExecutionRequest` apply to that execution only; the registry retention limit does not aggregate reservations across concurrent coordinators. Callers must serialize active executions or enforce an external process-wide budget until shared admission is implemented in [#68](https://github.com/p-rer/Aevum/issues/68).

## Lifecycle

The observable execution states are:

| State | Meaning |
|---|---|
| `accepted` | Submission and coordinator construction succeeded; the handle has not yet been polled. |
| `running` | The handle has been polled and has not reached a terminal state. |
| `cancelling` | Cooperative cancellation was requested; the coordinator has not yet published its terminal result. |
| `succeeded` | The coordinator completed without cancellation, request failure, blocked work, or diagnostics. Required root outputs have been transferred into the terminal result. |
| `failed` | The coordinator terminated without cancellation but reported diagnostics, failed work, or blocked work. |
| `cancelled` | The coordinator observed the cancellation request and completed cancellation cleanup. |

The state machine is:

`accepted -> running -> succeeded | failed`

`accepted | running -> cancelling -> cancelled`

Cancellation is cooperative and is not reported as a terminal outcome until the coordinator has processed it and released its internal output/state resources. A cancellation request made before the first poll moves the handle to `cancelling`; polling is still required to complete cleanup. Repeated cancellation requests and cancellation after terminal completion return false.

Dropping the service with unfinished executions requests cancellation and drops their coordinators and active futures. Since the service registry no longer exists, no terminal results are published in that case. Callers requiring an observable cancelled result must retain the service and poll the execution after requesting cancellation.

## Inspection and result visibility

Inspection is side-effect free. An `ExecutionSnapshot` contains the ID, lifecycle state, aggregate request counts, and current CPU resource reservations. Progress counts are derived from the coordinator's request work graph and do not expose media payloads, per-request diagnostic text, or unbounded collections. The poll that completes execution returns requested root outputs, request outcomes, and structured diagnostics to the caller. Subsequent polls return no result, while the bounded terminal summary remains inspectable until its record is removed.

A successful terminal state is published only after the coordinator has completed output transfer into `CpuExecutionResult`. A failed or cancelled execution does not claim successful output publication. Consumers must inspect request outcomes and diagnostics rather than infer success from progress reaching a numeric threshold.

The service reports aggregate counts, not a percentage or time estimate. Request work items have different costs, so a percentage derived from item counts would not represent completed work.

## Ownership and lifetime

The caller must keep each `BoundExecutionPlan` alive for at least as long as the service entries that reference it, because the existing coordinator borrows that plan. Each active registry entry owns its coordinator and cancellation token. On completion, the result is moved directly to the polling caller and is not retained by the registry; only the bounded progress and terminal state remain. The coordinator remains responsible for scheduler-session cleanup and completed-output retention. The service does not copy media buffers or introduce a second output store.

All execution state is process-local and in-memory. There is no persistence, restart recovery, cross-process lookup, or distributed scheduling contract. Those capabilities require a separate storage and ownership design and must not be implied by the execution ID.

## Error semantics

An empty output-request set is rejected with `execution_no_requests` before an ID is issued. Unknown IDs in inspection, polling, cancellation, or record removal return the stable `execution_not_found` code. A known execution that has not reached a terminal state returns `execution_not_terminal` when record removal is attempted. Errors that prevent coordinator construction are returned from submission and do not create an accepted execution. Errors after acceptance are represented in the terminal result and produce the `failed` state unless cancellation was requested and observed. Cancellation takes precedence over failure when the coordinator reports a cancelled result; individual diagnostics remain available for diagnosis.

Stable `KernelError.code` values remain authoritative. Human-readable messages are explanatory and are not identifiers. The service does not collapse cancellation, resource admission, dependency blocking, kernel failure, or output-commit errors into a single success/failure message.

## Verification

The runtime integration tests exercise the service without CLI parsing. They verify the accepted snapshot and bounded progress, registry admission limits, successful terminal output visibility and one-shot transfer, kernel failure classification, and the distinction between a cancellation request and the terminal cancelled state. The coordinator's existing tests remain responsible for detailed scheduling, state-scope, resource, and output-lifetime invariants.
