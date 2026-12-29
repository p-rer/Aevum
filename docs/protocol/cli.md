# CLI protocol

The CLI is a machine interface. Unless a command explicitly documents a streaming mode, standard output contains exactly one JSON document and no human-oriented progress text. Diagnostics intended for operators go to standard error.

## Response envelope

Commands return:

```json
{
  "protocol_version": 1,
  "ok": true,
  "result": {},
  "error": null
}
```

Failures use `ok: false`, `result: null`, and an error object containing a stable `code` and a descriptive `message`. Invalid command lines are also returned as JSON with the `invalid_invocation` code. Consumers must branch on `error.code`, not parse the message. The built-in human-oriented help and version flags are disabled; use the `help` and `version` subcommands.

## Exit codes

| Code | Meaning |
|---:|---|
| 0 | Command completed successfully |
| 1 | Command ran and the requested validation or operation failed |
| 2 | Input, parsing, or invocation failure |
| 3 | Execution/backend failure (reserved) |
| 4 | Cancelled (reserved) |

## Commands

- `aevum help`: machine-readable command descriptions and argument metadata.
- `aevum version`: build and project-format metadata.
- `aevum schema`: JSON Schema for the current project document.
- `aevum validate <project.json>`: parse and semantically validate a project.
- `aevum plan <project.json> --registry <registry.json> --capabilities <capabilities.json>`: validate and produce a deterministic plan.
- `aevum nodes list --registry <registry.json>`: enumerate registered node definitions.
- `aevum nodes inspect <kind> <version> --registry <registry.json>`: inspect one exact definition version.
- `aevum nodes schema`: emit the JSON Schema for a complete node definition and metadata contract.

- `aevum project init --id <id> --timebase-numerator <i64> --timebase-denominator <u64> --output <new-project.json>`: create and structurally validate an empty project with an exact rational timebase.
- `aevum project edit --project <project.json> --operations <transaction.json> --registry <registry.json> --capabilities <capabilities.json> --output <new-project.json> [--max-operations <n>]`: apply one versioned project-edit transaction and validate the final candidate against the supplied registry and capability map.
- `aevum project schema`: emit JSON Schemas for the project, edit transaction, operations, structured edit errors, and validation diagnostics.

### Project authoring

Project authoring is explicit and create-only. Both `init` and `edit` require an output path that does not already exist; the CLI never overwrites an existing project. A transaction is fully applied and validated before the output file is created. A failed operation or final validation returns `ok: false`, a stable error code, and structured `error.details`; no output file is created and the input project remains unchanged. File creation uses exclusive creation, and an ordinary write/sync failure triggers cleanup of the incomplete destination.

`project init` accepts an integer numerator and positive denominator rather than a floating-point frame rate. The resulting project uses the current project-format version and starts with empty node, connection, and output arrays. Structural validation runs before the file is written.

`project edit` requires a transaction envelope with `transaction_version: 1` and an ordered `operations` array. The default operation limit is 256; `--max-operations` can lower or raise it. The transaction API is defined by `aevum-core`; the CLI does not duplicate mutation logic. Its operation variants include project ID/timebase updates, node addition and definition updates, full parameter replacement and individual parameter set/removal, exact connection/disconnection, output addition/update/removal, and reference-safe node removal.

The core applies operations in array order to a private project clone. Intermediate graphs may be incomplete, but the final candidate must pass the authoritative project, registry, and capability validator. Node and output IDs remain stable during updates. Node removal is rejected while a connection or graph output still references it; callers must disconnect or remove references explicitly. No implicit node insertion, type conversion, parameter coercion, port remapping, ID generation, or cascading deletion is performed.

Operation-local errors include a zero-based `operation_index`. Final validation errors include all `ValidationIssue` values, each with a stable code and project path; they have no single operation index because multiple operations can jointly produce the invalid final state. Repeated set/replace operations with identical values are idempotent. Duplicate additions and removals of missing targets return errors rather than silently succeeding.

The success result reports `project_id`, `project_format_version`, `transaction_version` (for edits), `operations_applied`, `output_path`, and `validated: true`. To revise an existing project, write to a new path and explicitly choose when to promote that file; the CLI does not perform in-place replacement.

## Node discovery

The registry is a JSON array of complete `NodeDefinition` objects. Every definition includes its authoritative parameter JSON Schema and a semantic metadata object with `metadata_version: 1`. Metadata documents the operation purpose and domain, every declared top-level parameter and port, examples, and known limitations. Registry definitions without metadata are rejected during deserialization and must be migrated; the runtime does not silently synthesize semantic descriptions. Registration also rejects incomplete metadata and examples that do not satisfy the parameter schema. `NodeDefinition.version` versions the executable operation contract; `metadata_version` versions the metadata schema independently. Version 1 metadata text is English-only and does not imply localization support.

`nodes list` supports the following conjunctive filters: `--query` (case-insensitive substring over kind, summary, description, and tags), `--domain`, `--tag`, `--capability`, `--input-type`, `--output-type`, `--execution` (`stateless` or `stateful`), `--state-scope`, `--has-temporal-window` (`true` or `false`), and `--capability-availability` (`available`, `unavailable`, or `unknown`). Port types use their lowercase identifiers; custom types use `custom:<namespaced-id>@<version>`. Availability filters other than `unknown` require `--capabilities`.

Both list and inspect responses include `capability_availability`. Without `--capabilities`, `known` is false and `available` is null; no capability availability is inferred. With a capability map, `available` is true only when every required capability meets its declared version. Optional capability gaps are reported but do not make the node unavailable. This is capability-map evaluation, not a claim that an executable backend kernel is installed or selected.

Missing exact definitions return `node_definition_not_found`. Invalid filter values return stable codes such as `invalid_port_type_filter`, `invalid_execution_filter`, and `invalid_state_scope_filter`.

## Output discipline

- Machine-readable output is the default and only output format in protocol version 1.
- Do not write progress bars, ANSI decoration, or status messages to standard output.
- Stable error codes are API; human-readable messages are not.
- Protocol changes require an explicit protocol-version policy.

## Long-lived execution session

`aevum session` starts one process-local execution session. It loads the project, the built-in reference kernel catalog, optional additional node definitions, and optional capabilities; validates the project; and binds the selected backend before reading requests. The default backend is `cpu.reference`. An additional registry file contributes definitions to the built-in registry; it does not replace the reference definitions, and a definition without a matching selected-backend kernel cannot be executed.

```text
aevum session --project examples/reference-text-project.json
```

The process budget can be configured explicitly at startup:

```text
aevum session --project examples/reference-text-project.json --max-process-in-flight 8 --max-process-cpu-threads 8 --max-process-memory-bytes 4294967296 --max-registered-executions 64
```

`--max-process-in-flight` and `--max-process-cpu-threads` default to the host logical CPU count, clamped to 65,535 (minimum one). `--max-process-memory-bytes` defaults to 4 GiB, and `--max-registered-executions` defaults to 64. The in-flight and registration options accept positive platform `usize` values; CPU threads accept 1 through 65,535; memory bytes accept 0 through `u64::MAX`. A zero memory budget disables all work with positive declared-memory requirements. The reported values are the effective limits used by the session. These limits bound scheduler reservations, not operating-system RSS or actual thread creation. The session still permits at most one active execution; the process-level budget remains the authoritative aggregate cap for all work owned by its service.

The session uses JSON Lines on stdin and stdout. Each non-empty input line is one JSON request, and each request receives exactly one JSON response line. Responses are flushed immediately. Standard output is reserved for protocol messages; process diagnostics are written to standard error. The maximum request-line payload is 1 MiB. Malformed JSON, unknown operations, unsupported protocol versions, and invalid requests produce machine-readable errors without terminating the session.

Every request has `protocol_version: 1`, a non-empty `request_id` of at most 128 UTF-8 bytes, and an `op`. Every response contains the protocol version, the echoed request ID (or null when the request could not be decoded), `ok`, `result`, and `error`.

### Submit request

A submit request names root output IDs and one or more evaluation requests for each output. Expansion and execution limits are required; the session does not silently invent resource limits.

```json
{
  "protocol_version": 1,
  "request_id": "submit-1",
  "op": "submit",
  "outputs": {
    "text": [
      {
        "kind": "at",
        "time": {
          "ticks": 0,
          "timebase": { "numerator": 30, "denominator": 1 }
        }
      }
    ]
  },
  "expansion_limits": {
    "max_items_per_upstream_request": 16,
    "max_requests_per_node": 32,
    "max_total_requests": 64
  },
  "execution_limits": {
    "max_in_flight": 1,
    "max_cpu_threads": 1,
    "max_memory_bytes": 1048576
  }
}
```

Supported evaluation request kinds are `at`, `interval`, `frame`, `audio_samples`, and `stream`. All times are exact integer ticks with a positive rational timebase. Interval and stream requests require a positive `max_items`; frame requests provide timestamp and positive duration in the same timebase; audio requests provide a positive sample rate and frame count.

### Cache inspection

`inspect_cache` accepts no operation-specific fields and returns the configured limits and aggregate statistics for the cache store shared by the session's execution service. Counters and retained usage are store-scoped, not execution-scoped. The snapshot is synchronized with cache operations and does not include cache keys or media payloads.

```json
{
  "protocol_version": 1,
  "request_id": "cache-1",
  "op": "inspect_cache"
}
```

The result contains `cache.schema_version: 1`, `cache.scope: "shared_store"`, `cache.limits.max_entries`, `cache.limits.max_retained_bytes`, and `cache.stats` fields for hits, misses, insertions, evictions, rejected insertions, current entries, and retained bytes. This aggregate inspection does not expose per-request lookup/insertion decisions or invalidation reasons; those remain part of the broader #124 contract.

### Resource inspection

`inspect_resources` accepts no operation-specific fields and returns the process-wide aggregate budget snapshot. The response separates configured limits, currently reserved usage, the lifetime process-wide reservation peak, remaining capacity, queued executions, and registered executions; it never includes media payload bytes. The peak is a component-wise high-water mark of simultaneous scheduler reservations since the process budget was created, not actual allocation or RSS. Older protocol-version-1 clients may ignore this additive field.

```json
{
  "protocol_version": 1,
  "request_id": "resources-1",
  "op": "inspect_resources"
}
```

The successful result has the following shape (values reflect the effective startup configuration and current reservations):

```json
{
  "resources": {
    "limits": {
      "max_in_flight": 8,
      "max_cpu_threads": 8,
      "max_memory_bytes": 4294967296,
      "max_registered_executions": 64
    },
    "reserved": {
      "in_flight": 0,
      "cpu_threads": 0,
      "memory_bytes": 0
    },
    "peak_reserved": {
      "in_flight": 2,
      "cpu_threads": 4,
      "memory_bytes": 2097152
    },
    "available": {
      "in_flight": 8,
      "cpu_threads": 8,
      "memory_bytes": 4294967296
    },
    "waiting_executions": 0,
    "registered_executions": 0
  }
}
```

Per-execution `inspect` continues to report only that execution's resources. The aggregate snapshot is a separate view and must not be inferred by summing client-side snapshots that may have been observed at different times.

### Lifecycle operations

- `inspect` requires `execution_id` and returns the current execution snapshot. Its `resources` object includes current execution-local reservations and a `peak` object containing the component-wise maximum simultaneous reservations observed for that execution, including after terminal completion. These are scheduler declarations, not allocator telemetry or RSS. It never includes media payload bytes.
- `poll` requires `execution_id` and advances the poll-driven coordinator once. A pending response has `completed: false`; clients issue another poll to advance it. A completed response includes terminal state, artifact IDs, every request outcome, diagnostics, and cancellation state.
- `cancel` requires `execution_id` and requests cooperative cancellation. The client continues polling until a terminal response is returned.
- `remove` requires a terminal `execution_id`; it removes the execution record and all artifacts retained for that execution.
- `publish` retries publication of the single terminal result retained after an artifact-store admission error.
- `discard_result` requires the pending result's `execution_id` and explicitly drops that uncommitted result.

### Artifact inspection operations

Artifact operations address values retained by the current session's bounded `ArtifactStore`; artifact IDs are process-local and become invalid after removal or process exit.

- `list_artifacts` accepts an optional `cursor` and a positive `limit` (default 64), and returns one insertion-ordered descriptor page plus `next_cursor`. Pass that cursor to retrieve the next page. A cursor must still identify a retained artifact.
- `get_artifact` requires `artifact_id` and returns its complete metadata descriptor without reading payload bytes.
- `read_artifact_range` requires `artifact_id`, `segment_index`, `offset`, and `length`. It returns exactly the requested CPU-readable segment range as `encoding: "base64"` and a base64 `data` string. Offsets are relative to the segment, not its backing buffer. The runtime's configured chunk limit (1 MiB by default) applies before encoding.
- `remove_artifact` requires `artifact_id` and releases that value's retained ownership. It does not remove the execution lifecycle record or other artifacts from the same execution.

Unknown IDs, cursors, and segment indices, invalid ranges, and over-limit pages/chunks return stable errors. Opaque backend resources remain unreadable through this generic operation: no wait, map, transfer, conversion, or implicit readback is attempted. Base64 is only the transport encoding; the returned bytes are unchanged.

Example range request:

```json
{
  "protocol_version": 1,
  "request_id": "read-1",
  "op": "read_artifact_range",
  "artifact_id": "artifact:exec-1234-1:0:0",
  "segment_index": 0,
  "offset": 0,
  "length": 16
}
```

The session permits at most one active execution and retains at most 64 execution lifecycle records; terminal records must be removed before the registry fills. A terminal result is transferred once into the bounded process-local `ArtifactStore`. If admission fails and the payload estimate is within `--max-retained-bytes`, the result remains owned by the session as one pending result; another execution cannot be submitted until it is published or explicitly discarded. The pending-result estimate uses the store's exact artifact-count, backing-buffer, and text-capacity accounting. The pending result is retained only when both estimates fit their respective startup caps, so stored artifacts plus one pending result are bounded by at most twice `--max-artifacts` and twice `--max-retained-bytes`. If either pending cap is exceeded, the result is explicitly discarded, the error response sets `result_discarded: true`, and `error.details` preserves terminal state, request outcomes, and diagnostics. Explicit `discard_result` returns the same terminal metadata while releasing the pending payload. A terminal execution with no committed output values is reported with an empty artifact-ID list and its diagnostics/request outcomes are still preserved.

The artifact-store defaults are 512 retained artifacts, 512 MiB of retained payload accounting, 64 descriptors per page, and 1 MiB per range-read chunk. The session exposes `--max-artifacts` and `--max-retained-bytes`; descriptor-page and range-chunk limits retain their runtime defaults.

Polling is explicit: the session does not start a hidden asynchronous runtime or background worker. Each `poll` request drives the coordinator. On stdin EOF or process shutdown, active work is cancelled and all in-memory execution and artifact state is dropped. The session does not persist results or recover work after restart; execution and artifact IDs are valid only for the current process.
