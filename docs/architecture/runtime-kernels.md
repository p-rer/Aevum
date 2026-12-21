# Executable kernel and backend contract

## Control plane and executable implementation

A serialized node definition remains the authority for node kind, definition version, ports, parameters, execution semantics, and semantic capability requirements. A kernel is an executable implementation of exactly one `KernelKey = (node_kind, node_definition_version)`. Kernel registration never changes project serialization and never substitutes a different node-definition version.

A `KernelDescriptor` identifies the implementation independently from the node contract. It contains a namespaced implementation identifier and version, a backend identifier, backend-specific capability requirements, supported evaluation request kinds, and a determinism declaration. The implementation version identifies the executable implementation for diagnostics and reproducibility; it does not alter the meaning of the serialized node definition.

## Registration and backend resolution

The kernel registry permits at most one implementation for a given node key and backend identifier. Resolution requires an explicit backend identifier and checks all non-optional implementation capabilities against the available capability map. Request-aware resolution additionally verifies that the descriptor declares support for the requested evaluation kind. It does not silently choose the first registered backend or insert a fallback. CPU fallback is an explicit second resolution attempt by the caller, driven by the runtime's backend policy.

Node-definition capabilities and kernel implementation capabilities have distinct meanings. The former describe what the node operation requires semantically; the latter describe what the selected executable implementation requires from its backend. Both must be satisfied before execution.

## Instance and state ownership

A `KernelFactory` creates a node-scoped `KernelInstance` from the node identifier and validated immutable parameters. The instance is shareable across concurrent evaluations. Mutable algorithm state is not implicitly stored in the shared instance: the scheduler obtains separate `KernelState` objects through `create_state` and owns their lifetimes.

The scheduler, not the kernel registry, determines the state-object scope from the node execution contract. A stateless implementation returns no state. A stateful implementation must provide state when the resolved node semantics require it. State scopes are explicit in the node definition. Per-node and per-stream state is persistent and sequential by default; per-frame and per-request state is ephemeral. Reset and versioned checkpoint/restore are part of the temporal lifecycle contract in #7.

## Execution interface

Kernel inputs and outputs are ordered maps from port identifiers to zero or more typed `MediaValue` instances. A vector is used because a stream request can produce multiple values on a port. The executor validates input port existence, cardinality, and payload types before execution, then validates output port existence, payload types, and request-specific item limits after execution. Required input ports accept exactly one value, optional ports accept zero or one, and many ports accept any finite number supplied by the graph. The kernel itself does not mutate the serialized graph or node definition.

The execution method returns a boxed `Send` future. This keeps the trait object-safe and asynchronous without requiring an async-trait macro or committing the runtime to a particular executor. The host executor owns polling, worker scheduling, backpressure, and resource admission.

`KernelFactory::create_instance` receives the node identifier and validated immutable parameter map once when the node-scoped instance is created. `KernelContext` carries only per-evaluation data: an explicit `EvaluationRequest` and a cooperative cancellation token. This avoids copying or repeatedly passing static node parameters for every request. Cancellation is observable and shared across clones; kernels must check it at safe interruption points. Dropping a future is not a substitute for resource cleanup or state lifecycle handling.

## Payload and backend rules

Kernels receive typed payloads and immutable buffer views. CPU-backed bytes are available only for CPU buffers. Backend-backed buffers remain opaque except through their backend resource interface. Backend resource identifiers must match the selected kernel backend exactly. Input resources must be ready before invocation; an unready input produces a retryable structured error. Output resources may be returned before readiness, but the scheduler must await their backend completion futures before dispatching downstream consumers. Completion waits use the backend's native synchronization primitive, are cancellation-aware, and do not require busy polling. No implicit CPU mapping, GPU transfer, format conversion, or copy is performed by the kernel contract.

## Determinism and errors

The descriptor distinguishes deterministic output, deterministic output only within a backend implementation, and nondeterministic output. The scheduler and cache must preserve this distinction; backend-deterministic results cannot be assumed interchangeable across different backends.

Kernel errors expose a stable code, human-readable message, optional port identifier, retryability flag, and optional node/request-kind context. Errors returned by `KernelExecutor::execute` are annotated with the exact node identifier and evaluation request kind, including validation, cancellation, and kernel-future failures. Errors raised before an invocation exists, such as executor construction or scheduler reservation failures, may have no request context. Error messages are diagnostic text; agents and automation must branch on stable codes rather than parsing prose.

## Deliberate non-goals

This contract does not implement a scheduler, backend device manager or checkpoint storage policy, cache, codec adapter, or GPU API. Those components consume the contracts defined here and in the evaluation/temporal design.


## Stateful temporal execution and checkpoint lifecycle

State and temporal requirements are orthogonal. A node can retain per-node or per-stream state while also requesting a finite temporal window. The scheduler owns state-object creation, scope mapping, ordering, reset, and checkpoint storage.

Persistent state scopes (`PerNode` and `PerStream`) are sequential by default. On discontinuity or out-of-order demand, the scheduler must restore a checkpoint compatible with the node definition and concrete kernel implementation, reset and replay from a known origin, or fail with a stable error. It must never reuse a state object at an unrelated timeline position.

Ephemeral scopes (`PerFrame` and `PerRequest`) are discarded after their corresponding request completes. `PerFrame` is valid only for frame requests; `PerRequest` applies to all request kinds.

A `KernelStateCheckpoint` carries a positive format version and opaque payload. The scheduler persists the associated node key, implementation identifier/version, and state scope alongside it. A kernel that does not support checkpointing returns no checkpoint; it must not fabricate a partial snapshot. Restore rejects unsupported or incompatible formats.


## Port-value validation

Each input map key must name a declared input port. The value count is checked against the port's cardinality before any kernel code runs, and every payload's runtime `PortType` must be accepted by the declared port type. Unknown ports, missing required values, excess values, and type mismatches have distinct stable error codes.

Output map keys must name declared output ports, and every payload must match its declared type. A point, frame, or audio-sample request permits at most one value per output port. Interval and stream requests impose their mandatory `max_items` limit independently on each output port. Empty outputs are valid when no value exists at the requested time; output presence is not conflated with port type.

Backend-backed buffers are checked at the invocation boundary. An input resource from a different backend is rejected rather than implicitly transferred. Output resource readiness is left to the scheduler's dependency gate because asynchronous GPU work may legitimately return a resource before its completion fence is signalled.


## Bound execution plans

`bind_execution_plan` validates the project against the node registry, checks that the supplied plan still matches the project topology and registered node semantics, verifies resource/capability aggregates, and resolves one exact kernel factory per planned node for the selected backend. It creates each `KernelExecutor` with an immutable parameter snapshot. The resulting `BoundExecutionPlan` retains the validated plan and node-indexed executors; execution does not read mutable project data. Request-kind support remains checked at invocation time because output requests are supplied after binding.

## Connection input assembly

`assemble_kernel_inputs` collects the completed outputs of all incoming graph connections for one target node. Values are grouped by target input port in the deterministic connection order stored by the execution plan. It clones media values; buffer-backed variants retain shared `Arc` ownership without copying their payloads, while owned scalar/text values are cloned normally. Assembly fails if an upstream node has not completed, while an upstream node that completed without producing an optional output port contributes no values. Port cardinality and type compatibility are enforced by the executor immediately before invocation.

## Unified invocation executor

`KernelExecutor` binds one already-resolved factory to an exact node identifier and `NodeDefinition` kind/version. The factory creates one node-scoped `KernelInstance`; the executor then validates each request, checks declared request-kind support and state scope, validates inputs, invokes the asynchronous kernel, and validates outputs. Node parameter-schema validation and backend capability resolution remain upstream preconditions.

The executor consumes the per-invocation `KernelContext` and `KernelInputs` by value. Buffer views remain reference-counted, so moving the input map does not copy media bytes. The kernel future may borrow the node-scoped instance, but it does not borrow short-lived invocation data.

State is represented by a scheduler-owned `KernelStateHandle`, bound to the node ID, node kind/version, implementation ID/version, backend ID, and state scope. The executor passes a borrowed mutex-protected state cell to the kernel. A kernel may hold the lock only for synchronous state mutation and must not hold a mutex guard across an `await`; the `Send` future contract enforces this for ordinary mutex guards. A kernel must not retain the borrowed state cell after the invocation.

Per-frame and per-request state handles are single-use and cannot be checkpointed or restored. Per-node and per-stream handles are persistent and can be reset or checkpointed when the kernel supports those operations. The executor marks state unusable before invoking the kernel and restores usability only after successful output validation. Kernel failure, cancellation after invocation, or invalid output leaves the state invalidated; the scheduler must reset, restore, or discard it before another request.

The executor validates the immutable parameter map against the node definition's JSON Schema before creating the node-scoped kernel instance. Project-level validation remains useful for collecting all graph issues, but direct executor construction cannot bypass the parameter contract. Backend capability resolution remains an upstream precondition.

The executor does not schedule workers, assign stream identities, expand temporal windows, or wait for backend completion. Those responsibilities remain with the scheduler and backend resource manager.

## Scheduler state-scope identity

State scope is not sufficient by itself to identify a mutable state instance. The scheduler must also provide a runtime-only `KernelStateScopeKey`:
- `Node` for `PerNode`.
- `Stream(id)` for `PerStream`, using a stable non-empty logical stream identifier.
- `Request(id)` for `PerRequest` and `PerFrame`, using a unique non-empty evaluation/request identifier.

The key is not part of the serialized project graph. It is assigned by the scheduler and supplied both when creating a state handle and when invoking the kernel. The executor validates the key against the node's declared scope and the handle's stored key on every invocation. Consequently, state created for one stream or request cannot be accidentally supplied to another stream or request, even when both use the same node and kernel implementation.