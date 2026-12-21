# Runtime evaluation request contract

## Time representation

Runtime time is represented by `MediaTime`: an integer tick count and a positive rational timebase. The timebase denotes ticks per second, consistent with the project timebase and existing audio/video payloads. The represented instant is therefore:

`seconds = ticks * denominator / numerator`

No floating-point conversion is used for identity or ordering. `MediaTime::cmp_exact` compares rational instants exactly, including values with different but equivalent timebases. Its comparison algorithm avoids overflowing cross-products.

A `TimeInterval` is a non-empty half-open interval `[start, end)`. The start is included and the end is excluded. This convention allows adjacent requests to partition a timeline without double-counting a boundary instant.

## Evaluation request variants

- `At`: evaluate a value at one exact instant.
- `Interval`: evaluate the requested half-open time interval, with a mandatory maximum item count per output port.
- `Frame`: evaluate one frame identified by its timestamp and positive duration. Frame identity is not inferred from a floating-point frame rate.
- `AudioSamples`: evaluate a positive number of sample frames at an explicit sample rate and exact start timestamp. A sample frame contains one sample per channel; channel layout remains part of the resulting audio payload descriptor.
- `Stream`: pull a bounded number of items from a logical stream. Optional start/end bounds restrict the requested time range; omitted bounds mean continue from the stream cursor or continue until the item limit. The maximum item count is mandatory.

The variants intentionally describe demand rather than prescribing a scheduler or a storage layout. A kernel may reject request kinds it does not support; the runtime must not silently reinterpret one request kind as another.

## Validation

Every request must use positive rational timebases. Intervals must have strictly increasing endpoints and a non-zero output-item bound. Frame duration, audio sample rate, and audio frame count must be positive. Stream bounds, when both present, must be strictly increasing; stream demand must carry a non-zero item bound. Interval and stream output limits apply independently to each output port. Invalid requests return stable error codes before kernel execution.

## Per-node request expansion

`expand_execution_requests` converts output-rooted requests into per-node work requests. Each per-node request retains its originating graph output ID and a deterministic root-request lineage ID. Separate requests from the same output remain distinct; the scheduler can use the lineage ID together with the output ID to isolate stream state. Root nodes retain the caller's original request kind and item limit. For upstream nodes, each consumer's temporal window is applied exactly once; point, interval, stream, and union demands are converted into corresponding evaluation requests. Generated interval and stream requests use the configured upstream item limit. Exact duplicate requests are suppressed, and both per-node and total request caps reject expansion before an unbounded amount of work can be created.

This expansion preserves request metadata that is intentionally absent from `TemporalDemand`, including the caller's item limits. It does not merge distinct overlapping requests; that optimization must preserve request-kind and item-limit semantics before being introduced.

## Exact request dependencies

`expand_execution_request_graph` returns both the bounded per-node request map and an ordered list of exact request dependencies. Each dependency records the complete graph connection (source node and port, target node and port), the downstream scheduled request that requires the input, and the upstream scheduled request that supplies it. Both endpoint requests are members of the returned per-node request map.

Connections are sorted by their full endpoint tuple before expansion, so the resulting request map and dependency list do not depend on the order of connections in the input plan. A shared upstream request is inserted and expanded once per root lineage, while a dependency edge is retained for every distinct downstream request and graph connection that consumes it. Different root output lineages remain distinct even when their temporal request values are equal. The legacy `expand_execution_requests` function remains available as a compatibility wrapper that returns only the per-node request map; executors that assemble exact request inputs must use the structured expansion.

## Exact request input assembly

`CompletedRequestOutputs` stores completed output records by node ID and exact `ScheduledNodeRequest` identity. `assemble_kernel_inputs_for_request` selects only dependency edges belonging to the requested downstream identity, resolves the recorded upstream request exactly, and routes each source port to its target input port in deterministic connection order. A missing upstream completion and duplicate completion records are separate stable errors with downstream node/request-kind and target-port context. A completed request that omits a particular output port contributes no values for that connection, matching the existing node-level assembly semantics. The original `assemble_kernel_inputs` remains available for node-level callers.

## Request work graph and CPU admission

`RequestWorkGraph` creates one work item for each exact (node ID, `ScheduledNodeRequest`) pair in plan-node and per-node request order. It retains every connection-level dependency edge for dataflow, but readiness counts each unique upstream work item only once, even when multiple ports connect the same producer request to the same consumer request. A deterministic ordered ready set admits the lowest-index work item that fits the current in-flight, CPU-thread, and memory budgets; temporarily inadmissible larger work does not block a later smaller item. Work items that can never fit the configured CPU budget, or require a GPU, fail graph construction with stable node/request context. Successful completion releases reservations and unblocks dependents only when all unique upstream work items have succeeded. Failure and cancellation block descendants, and unstarted work can be cancelled without releasing reservations held by running work.

## Asynchronous CPU execution coordinator

`CpuExecutionCoordinator` drives a bounded `RequestWorkGraph` as a standard Rust `Future`. It does not spawn tasks or require a specific async runtime. Ready work is admitted through the graph's resource limits and a persistent-state-scope predicate, allowing independent nodes and streams to execute concurrently while requests sharing one per-node or per-stream state remain serialized.

The coordinator assembles inputs for the exact scheduled request, marks each unique upstream work item consumed only after successful assembly, resolves its state scope, and executes through the bound kernel executor. Persistent state requests use owned session leases; per-frame and per-request state use ephemeral handles. A kernel may report an explicit next stream cursor separately from its generic output values. The coordinator commits that cursor only after successful execution and never infers it from arbitrary media payloads.

Successful outputs are retained according to their consumer lifetimes. Failures abort stateful tickets and block dependent work while independent branches continue. Cancellation stops admission, drops active futures before aborting their state tickets, cancels unstarted work, and releases retained outputs. Final root outputs, request terminal states, and diagnostics are emitted in deterministic graph order.

## Completed request output lifetimes

`CompletedRequestOutputStore` derives one consumer reference for each unique upstream/downstream work-item pair in a `RequestWorkGraph`. Multiple connection ports from the same upstream request to one downstream request remain available to exact input assembly, but they decrement the output lifetime only once. Requested root outputs are pinned independently of their downstream consumer count.

A completed request is inserted once by exact `RequestWorkKey`. The store exposes retained records in the existing `CompletedRequestOutputs` format so `assemble_kernel_inputs_for_request` can resolve exact upstream requests. After a downstream request has successfully assembled its inputs, the caller marks each unique upstream/downstream pair as consumed. An intermediate output is released immediately when its final consumer has assembled; a pinned root output remains retained until `take_root_output` transfers it into the final result. Unknown consumers, duplicate consumption, duplicate completion, missing output, and premature root transfer produce stable request-scoped errors. `release_all` provides deterministic cleanup for cancellation and failure paths.

## Owned state execution leases

Persistent `KernelStateHandle` instances share their state cell and lifecycle flags through reference-counted ownership. `SchedulerSession::execution_lease_for_request` creates an owned lease for a reserved request, so the kernel future no longer borrows the session's state map. The session remains authoritative for per-node/per-stream request ordering and same-scope exclusion; independent scopes can therefore hold concurrent leases. Constructing a stateful kernel future acquires a shared active-execution guard, which is released when the future completes or is dropped, including before its first poll. While active, session state access, commit, cancellation, and abort are rejected. After the future stops, successful execution leaves the shared handle usable for commit, while an unsuccessful started execution must be aborted and invalidates the shared state.

## Temporal state

This contract defines request shape and exact time semantics. State scope, reset, checkpoint/restore, lookback/lookahead, and random-access behavior are defined by the node and kernel contracts below. They must not be inferred from request variants or hidden in scheduler behavior.

## Explicit non-goals

This layer does not schedule work, decode media, infer frame rates, convert sample rates, create timestamps from floating-point seconds, or decide whether a kernel is cacheable. Those responsibilities belong to separate runtime contracts.


## Temporal windows and state scope

A node's temporal window is orthogonal to its state behavior. A temporal denoiser can therefore retain per-stream state while requiring upstream lookback and lookahead. The normalized temporal window is expressed in project ticks, using the project's rational timebase; it is not a count of video frames or audio sample frames. The execution plan carries that project timebase explicitly, so a consumer of the plan does not need to recover it from an external project object.

The runtime's `TimeInterval::expand_by` operation expands a finite half-open interval by subtracting lookback ticks from its start and adding lookahead ticks to its end. Window ticks are interpreted using the execution plan's project timebase, even when the interval endpoints use different rational timebases. The operation uses checked integer rational arithmetic and never converts through floating point. If arithmetic exceeds the supported integer range or the resulting exact boundary cannot be encoded in the canonical `MediaTime` representation within its field ranges, it returns a stable error instead of rounding. A zero window preserves the original interval representation after validating its endpoints.

The same exact expansion rules apply to point and stream demands. A point with lookback but no lookahead becomes the exact union `[t - lookback, t) ∪ {t}`; when lookahead is positive, the finite interval already includes the requested point. A stream expands only finite bounds and preserves open bounds. Frame and audio-sample requests are first converted to exact finite intervals, using their explicit duration or sample rate.

State scopes are:
- `PerNode`: one persistent state object for a node instance during an evaluation session.
- `PerStream`: one persistent state object per scheduler-assigned logical stream identity.
- `PerFrame`: one ephemeral state object for one `Frame` request only.
- `PerRequest`: one ephemeral state object for one evaluation request of any kind.

The scheduler derives each state key through `resolve_kernel_state_scope_key` from the bound kernel executor and the exact `ScheduledNodeRequest`. Per-node scope maps to the node key; per-stream scope maps to the retained root `origin_output_id`; per-frame scope maps to the frame timestamp as a reduced exact rational number of seconds; and per-request scope combines the root request lineage ID with an explicit encoding of the complete request variant and its parameters. Equivalent timestamps with different rational timebases therefore share one per-frame identity, while distinct request kinds, temporal bounds, item limits, sample rates, frame counts, or root lineages remain distinct per-request identities. The resolver does not use floating point, debug formatting, or collection iteration order. Stateless kernels resolve to no state key, and per-frame kernels reject non-frame requests.

Persistent state must be evaluated in request order unless the state implementation supports checkpoints. On a seek or discontinuity, the scheduler must restore a compatible checkpoint, reset and replay from a known origin, or return a stable error. It must not silently reuse state from a different temporal position.

A checkpoint is scoped to the node definition and concrete kernel implementation that produced it. The runtime must verify the kernel identity/version and checkpoint format version before restoration. Unsupported checkpointing is explicit; the absence of checkpoint support does not imply that arbitrary random-access evaluation is safe.

The legacy `ExecutionSemantics::Temporal` variant is normalized as stateless execution with its embedded temporal window. New node definitions express state and temporal-window declarations independently.


## Bounded output demand

All multi-value evaluation requests are bounded. An interval request is a finite half-open range with a mandatory maximum item count. A stream request is pull-based and may omit one or both temporal bounds, but always carries a maximum item count. The scheduler treats omitted stream start as the current stream cursor and omitted end as open-ended demand.

For each output port, a kernel may return at most the request's item limit. A point, frame, or audio-sample request may return at most one value per output port. Empty output is permitted when the requested value does not exist; output cardinality is validated independently from the port's data type. This prevents a kernel from turning a bounded request into unbounded output allocation.


## Request-to-demand derivation

`EvaluationRequest::temporal_demand` converts an evaluation request into the temporal extent required from upstream nodes:
- A point request remains a point when its temporal window is zero. A lookback-only window becomes the union of a half-open interval and the requested endpoint point; a window with positive lookahead becomes one finite interval.
- A frame request becomes an interval from timestamp through timestamp plus frame duration.
- An audio-sample request becomes an interval whose duration is computed exactly as sample-frame count divided by sample rate.
- A finite interval request is expanded by its temporal window.
- A stream request expands only the bounds that are present; open bounds remain open.

All duration and window calculations use exact rational arithmetic. The resulting `TemporalDemand` deliberately does not carry the original output-item limit: that limit constrains the requested node's outputs, while upstream pull limits and buffering are scheduler resource policies. The original `EvaluationRequest` remains available for output validation.

This conversion is local to one node request. Graph-wide propagation and finite-interval aggregation are defined below. Stream cursor advancement and persistent request ordering are owned by the scheduler session through its reservation lifecycle. The scheduler must commit only after successful execution and abort on failure.


## Graph-wide temporal-demand propagation

The execution plan retains validated connections and graph-output endpoints in addition to its deterministic topological node order. The runtime accepts a set of evaluation requests keyed by graph-output identifier and traverses the plan in reverse topological order. Each output request is converted to its unexpanded temporal extent at the output node. When a node is processed, its temporal window is applied exactly once to each accumulated demand before that demand is forwarded to every source node connected to one of its inputs. Reverse traversal ensures that demands from all downstream consumers reach a node before that node forwards its aggregate upstream.

Demands are aggregated per node. Identical point requests are deduplicated, and overlapping or adjacent finite half-open intervals are replaced by their exact union. Disjoint intervals remain separate. Stream demands are deduplicated only when identical; they are not merged because stream pull limits and cursor semantics are not represented by TemporalDemand. Point and interval demands also remain distinct, even when a point lies inside an interval, so aggregation does not silently change request kind.

The current node contract does not declare which input ports contribute to each output port. Propagation therefore conservatively forwards a node's temporal demand to every connected input. This can over-fetch data for nodes with independent input/output paths, but it does not omit a dependency. A future dependency declaration can narrow this behavior without changing time arithmetic or graph traversal semantics.

Propagation validates execution-plan node indices, connection direction, output identifiers, and output-node references before relying on reverse traversal. Unknown output identifiers and malformed plans produce stable errors. Original EvaluationRequest values remain with the caller for request-kind and output-item-limit enforcement; the propagated map contains temporal extents only. No output-item limit is copied upstream.


## Scheduler session state and stream cursors

A `SchedulerSession` owns persistent state handles and stream cursors for one independent evaluation session. Its state map is keyed by node identity and scheduler scope identity. Per-node state has one handle per node; per-stream state has one handle per `(node, stream)` pair. Separate session instances never share state or cursors. Per-frame and per-request state is ephemeral and must remain local to the corresponding evaluation request rather than entering the persistent session map.

Stored handles are checked against node identity, kernel key, implementation identifier/version, backend, and scope identity. If a node is rebound to a different kernel implementation, the old handle is discarded rather than reused. Scheduler checkpoints carry the same identity metadata; restoration into a different node, implementation, backend, or scope is rejected. Checkpoint format compatibility remains the kernel state's responsibility.

A stream cursor is stored per `(node, stream)` and compared using exact rational time. A committed cursor must be strictly later than its previous value; equal or regressive updates are rejected. The caller commits the next cursor only after a successful bounded pull because generic `MediaValue` payloads do not all expose a common timestamp from which the scheduler could infer progress. `reset_stream` resets the associated per-stream state and removes its cursor together, providing an explicit boundary for seek or discontinuity. `clear` drops all session-owned state and cursor data.

Point-demand expansion preserves right-boundary inclusion exactly. For a lookback-only window, the upstream extent is represented as the union of the half-open lookback interval and the requested point itself. The scheduler flattens this union into separate demands, then coalesces compatible intervals without absorbing the point into an interval that excludes it. No epsilon or floating-point timestamp is introduced; this resolves #24.


## Stateful request ordering and random access

Persistent stateful execution uses a reservation lifecycle. The scheduler calls `begin_stateful_request`, obtains the handle through `state_handle_for_request`, and calls `mark_stateful_request_started` immediately before invoking the kernel. If work is canceled before that transition, it calls `cancel_stateful_request`; after successful execution it calls `commit_stateful_request`; after an attempted execution that cannot be committed, it calls `abort_stateful_request`. Commit and abort are rejected unless execution has been marked as started. A reservation is scoped to one node/state identity and blocks another request for that scope until it is committed or aborted. Failed execution does not advance committed request position or stream cursor. Aborting a reservation releases the scope and invalidates its state handle; it does not roll back kernel mutations. The session rejects reuse until reset or checkpoint restoration. Cancellation before execution releases the reservation without invalidating an unchanged handle.

Point requests must advance strictly in exact timestamp order. Repeating the same instant is rejected. Interval requests must be non-overlapping and contiguous with the previous interval; overlap, backward movement, and gaps return distinct stable errors. A point at the exclusive end of a previous interval is valid, while a point inside the interval is rejected. Point/interval comparisons use exact rational timestamps, including equivalent values expressed with different timebases. Stream requests require per-stream state, must begin at the committed cursor (or establish an initial start), and commit their next cursor only after successful execution. Direct cursor advancement is reserved for nodes without any persistent state handle; stateful streams must use the reservation lifecycle.

Random access never reuses a later state snapshot. An out-of-order or overlapping request is rejected until the scheduler explicitly resets the relevant node/stream state or restores a compatible scheduler checkpoint and replays forward. Checkpoints preserve kernel state, committed point/interval progress, and stream cursors under the same node/kernel/backend/scope identity. Reset and restore are rejected while a request reservation is in flight. Per-frame and per-request state remains ephemeral and does not participate in persistent ordering.
