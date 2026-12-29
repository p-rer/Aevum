# Resource admission observability contract

This document specifies the agent-facing resource metadata follow-up tracked by [#116](https://github.com/p-rer/Aevum/issues/116). The full request-provenance and versioned execution metadata contract remains incomplete. PR #127 implements one part of the contract: process-wide peak scheduler reservations in `CpuProcessResourceSnapshot.peak_reserved`, sampled from the authoritative process budget and retained for the budget lifetime.

## Existing boundary

The CPU coordinator already computes request-specific estimates before admission and reserves the resulting total working set against execution-local and process-wide budgets. A request-specific estimate is a total peak active working-set requirement, including the node's static baseline and newly allocated output/temporary memory; borrowed upstream backing allocations are excluded. RequestWorkGraph currently retains the effective ResourceRequirements and lifecycle state for each request. `CpuProcessResourceSnapshot` now exposes current and lifetime peak process-wide CPU reservations; execution-local peak reservations and per-request estimate provenance remain future work.

Completed-output retention and evaluation-cache retention are separate accounting domains. The retained-output budget introduced by #115 must not be added to active working-set reservations. Cache retained bytes likewise must not be described as active request memory. None of these declared accounting values is allocator telemetry or operating-system process RSS.

## Implemented process-wide peak field

`CpuProcessResourceSnapshot.peak_reserved` reports the component-wise maximum of simultaneously reserved `in_flight`, `cpu_threads`, and `memory_bytes` values since the shared process budget was created. It is updated under the same mutex as successful reservation accounting, not when a request is merely queued or rejected. Releasing a reservation reduces `reserved` but never reduces `peak_reserved`. The field is additive and uses a serde default so older serialized snapshots that omit it deserialize with a zero peak. It is a scheduler-reservation high-water mark, not allocator telemetry or process RSS. This field does not provide execution-local peaks, per-request provenance, truncation metadata, or a complete schema-versioned execution-observability object.

## Contract shape

Add an optional, versioned resource-observability object to execution inspection and terminal execution results. The field is additive so clients that ignore it remain compatible with protocol version 1. The object uses schema_version: 1; an unknown future version must be preserved or rejected explicitly by the client rather than interpreted as version 1.

The snapshot has three layers:

1. **Aggregate usage**: current and peak execution-local reservations, plus the process-wide snapshot supplied by the shared process budget. `ExecutionSnapshot.resources` reports the current execution-local reservation and its component-wise `peak` value; the service preserves this peak when the coordinator is released at terminal completion. `CpuProcessResourceSnapshot` separately reports process-wide current and peak reservations. Each usage value contains in-flight request count, CPU-thread reservations, and memory-byte reservations. The process-wide view is sampled from the process budget and must not be reconstructed by summing independently sampled execution snapshots.
2. **Request estimate records**: deterministic, bounded records keyed by the stable request identity already represented by node ID, root request ID, origin output ID, and exact evaluation request.
3. **Truncation metadata**: total record count, included record count, omitted record count, and stable aggregate counts by estimator policy, estimate outcome, and lifecycle state.

A request record contains:

- Stable node and request identity; do not serialize vector indices, pointer values, or internal allocation identities.
- Estimator policy: static_only or request_specific.
- Estimate outcome: static, bounded, or unknown.
- Static baseline, dynamic increment, and total peak reservation for CPU threads and memory bytes. For a static-only estimate the dynamic increment is zero. For a request-specific estimate the total is the value used for admission; the dynamic increment is the checked non-negative difference from the static baseline.
- A bounded input summary containing input-port identifiers, value counts, and stable media-type identifiers only. It must not contain media payloads, filesystem paths, pointer values, allocator addresses, or implementation-private handles.
- Admission lifecycle: estimate_pending, rejected, waiting, reserved, released, or cancelled.
- Stable reason code when estimation or admission is rejected. Human-readable messages remain explanatory and are not identifiers.

The aggregate resource fields are declared scheduler reservations, not measurements of actual allocation or RSS. Output logical-byte observations, if added, must be a separately named field and must not be merged into peak working-set reservation values.

## Lifecycle semantics

A static-only request obtains its complete estimate from the validated node definition. A request-specific request records the estimator's bounded total before attempting admission. An unknown estimate is rejected before kernel execution and before a process wait-queue reservation is acquired. An estimate that cannot fit the execution-local or process-wide configured budget is rejected with the existing stable admission error code and leaves accounting unchanged.

A successful reservation transitions to reserved only after both local and process admission have succeeded. It transitions to released when the active request reservation is dropped after success, failure, or cancellation. A request rejected before reservation never reports a transient reservation. A process-waiting request reports waiting only while it is actually registered in the bounded process wait queue. The request lifecycle state and resource-reservation lifecycle are distinct: for example, a request can be scheduler-ready while its process admission is waiting.

The snapshot is observational only. Adding or serializing metadata must not acquire reservations, alter scheduler ordering, retain media payloads, or change cancellation behavior.

## Bounds and deterministic ordering

Request records are emitted in the request work graph's stable construction order. The per-execution record cap is 256 by default. If the graph contains more records, include the first 256 and report exact included/omitted counts plus aggregate counts over the complete graph. The cap must be a named runtime limit if configurability is introduced; it must not be inferred from output payload size.

No per-frame event log is required. The snapshot reports the current state of each included request and aggregate counts, not an unbounded history of every transition. Any future transition history requires a separate byte/count budget and an explicit truncation contract.

All counters use checked arithmetic. Overflow must produce a stable diagnostic or fail snapshot construction explicitly; it must never wrap or silently saturate into a plausible value.

## Compatibility and validation

The new field is optional in serialized execution snapshots and terminal results. Existing fields and their meanings remain unchanged. The process resource snapshot remains the authoritative aggregate process reservation view. Retained-output and cache snapshots remain separate fields with separate units and lifecycle semantics.

Tests must prove that reported totals equal the values used by admission, local and process current/peak values track controlled reservation transitions, and every terminal path releases active reservations exactly once. Additional tests must cover unknown estimates, impossible requests, process waiting, cancellation, deterministic ordering, truncation counts, integer overflow, and deserialization by clients that omit the optional field.

The CLI protocol documentation must state explicitly that these values are scheduler declarations rather than allocator telemetry or RSS. Generated schemas and examples must use stable snake-case enum values and preserve protocol-version-1 compatibility.
