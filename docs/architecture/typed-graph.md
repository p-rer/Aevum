# Typed graph and execution contract

## Node identity and versioning

A node kind is a namespaced lowercase identifier such as `media.decode` or `composite.over`. Its executable contract is identified by the pair `(kind, definition_version)`. The project stores both values explicitly. A new incompatible contract increments the definition version; an implementation must never reinterpret an existing version.

A registry contains immutable definitions. Duplicate registrations for the same kind and version are rejected. Multiple versions of one kind may coexist so project migration can be explicit. Each definition is validated when registered, including compilation of its JSON Schema parameter contract.

## Semantic node metadata and discovery

A node definition includes a semantic metadata contract in addition to its executable type contract. Metadata version 1 describes the operation's purpose and domain, documents every declared top-level parameter and port, supplies valid configuration examples, and records known limitations. Parameter descriptions never replace JSON Schema: the schema remains authoritative for required properties, types, ranges, defaults, and structural validation. Registration checks that metadata covers exactly the declared top-level schema properties and ports, and validates each example against the schema.

`NodeDefinition.version` identifies the operation contract and must change when executable semantics, parameters, or ports become incompatible. `NodeMetadata.metadata_version` identifies the metadata schema; version 1 is the only accepted metadata shape. Metadata text is English in version 1 and has no localization negotiation. A future localization contract requires a metadata schema version change rather than overloading these fields. The project format version remains independent: projects reference exact node-definition versions, while registries validate metadata before those definitions can be used.

The registry exposes deterministic discovery filters over operation text, domain, tags, capability requirements, input/output types, execution kind, state scope, and temporal-window presence. Inspection always addresses an exact `(kind, version)` pair. Capability availability is environment-dependent and is reported separately from static node metadata; a capability map does not prove that a backend kernel is installed or selected.

## Port type system

Ports declare a stable identifier and a data type. The initial built-in types cover scalar values, rational values, vectors, colors, text, images, video, audio, geometry, masks, and events. Custom types use a namespaced identifier and explicit version. `Any` is an explicit dynamic escape hatch and accepts any source type; all other compatibility is exact in this version. Implicit conversions are deliberately excluded because they can change color, precision, timing, or media semantics.

Input cardinality has three meanings: `one` requires exactly one incoming connection; `optional` permits zero or one; `many` permits any number. Output ports may fan out to any number of consumers. Fan-out does not imply that the underlying resource is copied.

## Parameters

Each node definition carries a JSON Schema object for its parameter object. Semantic validation applies the complete JSON Schema, not an ad-hoc subset. Validators are compiled once per node definition during a validation pass. Diagnostics use stable codes and JSON Pointer-like paths. Schemas may use local JSON Pointer references but cannot fetch remote or file-based references; validation must not perform network or filesystem access based on registry content.

## Execution semantics

- `stateless`: output depends only on declared inputs and parameters.
- `stateful`: the node retains state with an explicit scope (`per_node`, `per_stream`, `per_frame`, or `per_request`).
- `temporal_window`: independently declares finite lookback and lookahead durations in project ticks. It can be combined with either stateless or stateful execution.

The legacy `execution: { kind: "temporal", ... }` form remains readable as shorthand for stateless execution with a temporal window. New definitions should use `execution: { kind: "stateless" }` or `execution: { kind: "stateful", scope: ... }` and specify `temporal_window` separately.

State scopes have distinct lifetimes. `per_node` retains one state object for a node instance during an evaluation session. `per_stream` retains independent state for each scheduler-assigned logical stream identity. `per_frame` creates state for one frame request and is invalid for non-frame requests. `per_request` creates state for one evaluation request of any kind and discards it when that request completes.

Temporal-window values are timeline durations, not frame counts or audio sample counts. Their units are the project's rational ticks-per-second timebase. The scheduler must convert them exactly when expanding upstream demand; floating-point time conversion is not permitted.

These declarations do not permit implicit graph cycles. Stateful and temporal evaluation is scheduled by the runtime using explicit state and time-window requests. The graph remains a DAG for dependency planning; feedback must be represented by runtime state, not a hidden cyclic edge.

## Capabilities and resources

Node definitions declare capability identifiers and versions. Required capabilities must be present in the execution environment at an equal or higher version. Optional capabilities are hints and do not block planning. Resource requirements explicitly describe CPU thread demand and memory estimates; they are estimates, not reservations. GPU memory and a hard GPU requirement are separate fields.

## Deterministic planning

The planner validates the project against the registry and available capabilities before producing a plan. Topological ordering uses lexicographic node identifiers to break ties, so equivalent graphs produce the same order regardless of node-array order. Resource totals use saturating arithmetic to avoid integer overflow. The execution plan carries the project's rational ticks-per-second timebase, and each planned node carries normalized execution semantics, its effective temporal window, capability declarations, definition version, and resource requirements.

The plan also preserves the validated graph topology: connections retain their source and destination node/port identities, and graph outputs retain their endpoint identities. Connections are sorted by source node, source port, destination node, and destination port; outputs are sorted by output identifier. This makes the plan deterministic independently of the order of these arrays in the project file while retaining the information required for reverse dependency traversal, multi-consumer demand aggregation, and output-rooted scheduling. The project format itself is unchanged; these fields are runtime planning data.

## CLI contract

The `validate` command performs structural validation by default. Supplying `--registry registry.json` enables node-kind/version, parameter-schema, port, cardinality, graph-output, and capability validation. The registry file is a JSON array of node definitions; the capability file is a JSON object mapping capability identifiers to integer versions. The `plan` command requires both files and emits a deterministic plan or structured diagnostics. Neither command executes media operations.

## Scope and compatibility

The registry is implementation-independent data. It does not bind project files to Rust, a codec, a GPU API, or a particular backend. Backend-specific capability discovery and kernel execution are separate runtime responsibilities. Unknown node kinds, definition-version mismatches, unknown ports, type mismatches, cardinality violations, invalid parameters, missing capabilities, and invalid graph outputs have distinct machine-readable diagnostic codes.
