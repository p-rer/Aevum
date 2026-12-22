# Execution artifact metadata

## Purpose and versioning

Artifact metadata is the bounded, machine-readable description of one value emitted by a requested graph output. Metadata version 1 is represented by `ArtifactDescriptor` and is produced from a terminal `CpuExecutionResult` by `describe_execution_result`. The descriptor contains no media payload bytes. The `metadata_version` field identifies the descriptor schema independently of the project, node-definition, and CLI protocol versions. Consumers must check this field; incompatible descriptor changes require a new metadata version.

The descriptor is a transport DTO. It records typed semantics already established by the runtime; it does not infer codec properties, color transforms, channel names, geometry conventions, or custom payload schemas that the underlying media value does not declare. The kernel and node fields identify the selected implementation and definition, but do not constitute a serialized snapshot of project parameters or a guarantee of reproducibility.

## Identity and provenance

An artifact identifies one value in one requested root output. Its descriptor records:

- process-local execution ID and overall terminal execution state;
- project timebase, graph output ID, node ID/kind/definition version, and port ID;
- selected kernel implementation ID/version, backend ID, and determinism as reported by the bound executor;
- root request ID and originating output ID;
- the exact evaluation request and its request-level terminal state;
- the value index within that root output.

Artifact IDs use the form `artifact:<execution-id>:<root-output-index>:<value-index>`. Root-output and value indices follow the deterministic order of the terminal result. IDs are stable when describing the same result again, but they are not persistent identifiers and are valid only for the associated execution/result lifetime. The caller must supply the exact `BoundExecutionPlan` used for the execution; descriptor creation verifies that the output, node definition, and bound kernel match the plan. `CpuExecutionResult` does not carry a plan fingerprint, so the caller remains responsible for retaining the matching plan.

A failed or cancelled execution may contain root outputs that were committed successfully before another request failed or cancellation was observed. Such descriptors retain the overall `execution_state` while reporting `request_state: succeeded` for the exact root request whose output was committed. A descriptor is not evidence that the whole execution succeeded.

## Exact time

Evaluation requests and video-frame timestamps/durations are serialized as integer ticks plus a rational timebase:

```json
{
  "ticks": 7,
  "timebase": {
    "numerator": 24,
    "denominator": 1
  }
}
```

This representation preserves the exact value without converting to floating-point seconds. The evaluation request is a tagged object with `kind` equal to `at`, `interval`, `frame`, `audio_samples`, or `stream`. Optional stream bounds remain `null`/absent values rather than invented timestamps.

## Typed media metadata

`media.kind` distinguishes the supported variants:

- `image` and `mask`: dimensions, pixel format, color primaries, transfer function, matrix coefficients, range, alpha mode, and each plane's dimensions and strides.
- `video_frame`: image metadata plus exact timestamp and duration.
- `audio_block`: sample rate, channel layout, sample format, interleaving, frame count, exact timestamp, and plane references.
- `geometry`: primitive topology, vertex count, attribute semantics/formats/offsets/strides, and optional index-buffer format/count.
- `vector_scene`: version and command-buffer segment.
- `text`: UTF-8 byte length and text segment.
- `event`: opaque payload segment; no event schema is inferred.
- `custom`: caller-defined type ID/version and opaque payload segment.

Enum values use stable snake-case names. Enums with parameterized variants use an explicit `{ "kind": "...", "value": ... }` representation; for example, a custom color primaries code or a discrete audio channel count remains explicit.

## Payload segments

Payload bytes are referenced by `segments`. A segment records its index, semantic kind, offset, logical view length, optional backend ID, non-blocking readiness state, and whether direct CPU byte access is available. Image planes, audio planes, geometry attributes/indices, vector commands, text, events, and custom payloads are represented as separate segments.

For a buffer-backed segment, `offset` is the checked `BufferView` offset into its backing buffer and `byte_length` is the view length. Metadata inspection only queries the view's existing readiness and CPU-accessibility properties; it does not wait, map, copy, or transfer the resource. `cpu_readable: false` means generic CPU range retrieval is unavailable through the current contract. Backend-specific readback requires a separate explicit capability and transfer operation.

Text is represented as UTF-8 bytes with offset zero, direct CPU readability, and a byte length equal to its encoded length. Segment metadata does not include the bytes themselves.

## Example

The following is a shortened video-frame descriptor; plane and segment indices connect the typed image layout to its payload range:

```json
{
  "metadata_version": 1,
  "id": "artifact:exec-1234-1:0:0",
  "execution_id": "exec-1234-1",
  "execution_state": "succeeded",
  "project_timebase": { "numerator": 30, "denominator": 1 },
  "output_id": "rendered",
  "node_id": "source",
  "node_kind": "media.video_source",
  "node_definition_version": 1,
  "kernel": {
    "implementation_id": "aevum.media.video_source.cpu",
    "implementation_version": 1,
    "backend_id": "cpu.example",
    "determinism": "deterministic"
  },
  "port_id": "video",
  "root_request_id": 12,
  "origin_output_id": "rendered",
  "request": {
    "kind": "frame",
    "timestamp": { "ticks": 7, "timebase": { "numerator": 24, "denominator": 1 } },
    "duration": { "ticks": 1, "timebase": { "numerator": 24, "denominator": 1 } }
  },
  "request_state": "succeeded",
  "value_index": 0,
  "media": {
    "kind": "video_frame",
    "descriptor": {
      "width": 1920,
      "height": 1080,
      "pixel_format": "rgba8",
      "color": {
        "primaries": { "kind": "bt709" },
        "transfer": { "kind": "srgb" },
        "matrix": { "kind": "identity" },
        "range": "full"
      },
      "alpha_mode": "straight"
    },
    "planes": [
      { "segment_index": 0, "width": 1920, "height": 1080, "row_stride": 7680, "pixel_stride": 4 }
    ],
    "timestamp": { "ticks": 7, "timebase": { "numerator": 24, "denominator": 1 } },
    "duration": { "ticks": 1, "timebase": { "numerator": 24, "denominator": 1 } }
  },
  "segments": [
    {
      "index": 0,
      "kind": { "kind": "image_plane", "index": 0 },
      "offset": 0,
      "byte_length": 8294400,
      "backend_id": null,
      "ready": true,
      "cpu_readable": true
    }
  ]
}
```

The example illustrates the schema shape only. Actual values must always be taken from the corresponding runtime media object.

## Boundaries

Metadata version 1 does not provide payload storage, chunk retrieval, file export, backend readback, persistence, or restart recovery. Those behaviors are defined separately by the bounded artifact store. Metadata remains valid only as a description of the exact value and backing resource from which it was produced.

## Process-local artifact store

ArtifactStore owns completed artifact values independently of execution-status records. Its default limits are 512 artifacts, 512 MiB of retained payload accounting, 64 descriptors per page, and 1 MiB per range-read chunk. Limits can be changed when constructing a store.

Ingestion accepts a mutable optional terminal result. On success, the result is moved into the store and the option becomes empty; on any validation or admission error, the option remains populated and ownership stays with the caller. The store moves each MediaValue alongside its descriptor and does not copy media buffers. The returned ingest report transfers diagnostics, all request statuses, the overall terminal state, and the committed artifact IDs back to the caller; these diagnostics/status records are not retained by the store.

Retained-byte accounting sums the full declared backing-resource length for every retained BufferView and the allocated capacity of text strings. Shared backing resources are deliberately overcounted per view, preventing underestimation without requiring storage-identity tracking. The limit covers payload backing lengths and text capacities, not descriptor/object overhead or physical allocator overhead reported by a backend.

Descriptor lookup returns metadata only. Descriptor enumeration is insertion-ordered and paginated with an artifact-ID cursor; a requested page cannot exceed the configured maximum. Individual artifacts and all artifacts for one execution can be removed explicitly. Unknown artifact IDs return a stable not-found error, while removing an execution with no retained artifacts is an idempotent no-op.

The configured limits apply to one ArtifactStore instance, not to the aggregate process; process-wide CPU/memory admission remains tracked in #68. The store is process-local and in-memory. Dropping it releases all retained values; no persistence or restart recovery is implied. Bounded segment range reads are specified separately in #75.

## Bounded segment range reads

`ArtifactStore::read_segment_range` accepts an artifact ID, segment index, segment-relative byte offset, and requested byte length. The default maximum response chunk is 1 MiB and is configurable through `ArtifactStoreLimits::max_chunk_bytes`. Checked addition and segment-length validation occur before copying; the returned allocation contains no more than the requested range. A zero-length range is valid at any offset from zero through the segment's exact end, including the end position itself.

Image and mask planes, video-frame planes, audio planes, geometry attributes and indices, vector commands, event payloads, and custom payloads resolve to their retained `BufferView`; text resolves to its UTF-8 bytes. Buffer-view reads are relative to the logical view, even when the view begins at a nonzero backing-resource offset. Only CPU-readable bytes are returned. Opaque backend resources produce an explicit unsupported-read error; range access never waits, maps, transfers, converts, or re-encodes them. Invalid IDs, segment indices, ranges, and chunk sizes produce stable errors without mutating the store.

Before attempting ingestion, `ArtifactStore::estimate_result_artifact_count` and `ArtifactStore::estimate_result_bytes` compute the exact artifact-count and payload-byte estimates used for admission without taking ownership. It sums the full declared backing-resource length for every BufferView and String capacity for text; shared resources are conservatively charged per view. The estimate excludes descriptor/object overhead and physical allocator overhead.
