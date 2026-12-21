# Executable kernel and backend contract

## Control plane and executable implementation

A serialized node definition remains the authority for node kind, definition version, ports, parameters, execution semantics, and semantic capability requirements. A kernel is an executable implementation of exactly one `KernelKey = (node_kind, node_definition_version)`. Kernel registration never changes project serialization and never substitutes a different node-definition version.

A `KernelDescriptor` identifies the implementation independently from the node contract. It contains a namespaced implementation identifier and version, a backend identifier, backend-specific capability requirements, supported evaluation request kinds, and a determinism declaration. The implementation version identifies the executable implementation for diagnostics and reproducibility; it does not alter the meaning of the serialized node definition.

## Registration and backend resolution

The kernel registry permits at most one implementation for a given node key and backend identifier. Resolution requires an explicit backend identifier and checks all non-optional implementation capabilities against the available capability map. Request-aware resolution additionally verifies that the descriptor declares support for the requested evaluation kind. It does not silently choose the first registered backend or insert a fallback. CPU fallback is an explicit second resolution attempt by the caller, driven by the runtime's backend policy.

Node-definition capabilities and kernel implementation capabilities have distinct meanings. The former describe what the node operation requires semantically; the latter describe what the selected executable implementation requires from its backend. Both must be satisfied before execution.

## Instance and state ownership

A `KernelFactory` creates a node-scoped `KernelInstance` from the node identifier and validated immutable parameters. The instance is shareable across concurrent evaluations. Mutable algorithm state is not implicitly stored in the shared instance: the scheduler obtains separate `KernelState` objects through `create_state` and owns their lifetimes.

The scheduler, not the kernel registry, determines the state-object scope from the node execution contract. A stateless implementation returns no state. A stateful implementation must provide state when the resolved node semantics require it. The exact mapping of per-node, per-stream, and per-frame scopes, as well as reset and checkpoint/restore semantics, remains part of the temporal lifecycle design in #7.

## Execution interface

Kernel inputs and outputs are ordered maps from port identifiers to zero or more typed `MediaValue` instances. A vector is used because a stream request can produce multiple values on a port. The executor validates input cardinality and payload types before execution, then validates output port existence, cardinality, and payload types after execution. The kernel itself does not mutate the serialized graph or node definition.

The execution method returns a boxed `Send` future. This keeps the trait object-safe and asynchronous without requiring an async-trait macro or committing the runtime to a particular executor. The host executor owns polling, worker scheduling, backpressure, and resource admission.

`KernelFactory::create_instance` receives the node identifier and validated immutable parameter map once when the node-scoped instance is created. `KernelContext` carries only per-evaluation data: an explicit `EvaluationRequest` and a cooperative cancellation token. This avoids copying or repeatedly passing static node parameters for every request. Cancellation is observable and shared across clones; kernels must check it at safe interruption points. Dropping a future is not a substitute for resource cleanup or state lifecycle handling.

## Payload and backend rules

Kernels receive typed payloads and immutable buffer views. CPU-backed bytes are available only for CPU buffers. Backend-backed buffers remain opaque except through their backend resource interface. A kernel must verify backend identity and resource readiness before using a backend-specific handle. No implicit CPU mapping, GPU transfer, format conversion, or copy is performed by the kernel contract.

## Determinism and errors

The descriptor distinguishes deterministic output, deterministic output only within a backend implementation, and nondeterministic output. The scheduler and cache must preserve this distinction; backend-deterministic results cannot be assumed interchangeable across different backends.

Kernel errors expose a stable code, human-readable message, optional port identifier, and retryability flag. The executor adds node and request context when reporting failures. Error messages are diagnostic text; agents and automation must branch on stable codes rather than parsing prose.

## Deliberate non-goals

This contract does not implement a scheduler, backend device manager, state checkpoint format, cache, codec adapter, or GPU API. Those components consume the contracts defined here and in the evaluation/temporal design.
