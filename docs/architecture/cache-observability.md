# Evaluation cache observability contract

This document specifies the agent-facing cache metadata follow-up tracked by [#105](https://github.com/p-rer/Aevum/issues/105). It is a protocol and runtime design contract; it does not claim that the fields described here are already implemented.

## Existing boundary

The bounded evaluation cache is integrated with CPU coordinators and execution services. Cache identity includes the bound executor descriptor and declared cache policy, parameter snapshot, execution semantics, effective temporal window, project timebase, exact request, input values, and deterministically ordered upstream provenance. Cache hits still pass through normal output validation, dependency consumption, output-store insertion, request completion, and resource-reservation release. Cache capacity rejection is non-fatal, and stateful kernels are not eligible for reuse.

Cache decisions are distinct from request execution outcomes. A miss is not a failure; an ineligible request is not a miss; an insertion skipped because of capacity is not a kernel failure. Cache-retained bytes are not active working-set reservations, completed-output retention, allocator telemetry, or process RSS.

## Decision vocabulary

Expose one stable decision per eligible request phase, with the following version-1 values:

- hit: a valid entry was found and reused.
- miss: lookup was attempted and no valid entry existed.
- ineligible: lookup was not attempted because the kernel or request did not satisfy the cache contract. Include a stable reason code such as policy_never, stateful_kernel, unsupported_request, or identity_unavailable.
- inserted: successful execution output was accepted into the cache.
- insertion_skipped: execution succeeded but no entry was retained. Include a reason code such as capacity_rejected or entry_too_large.
- invalidated: an existing entry was removed because a dependency or identity became invalid.
- evicted: an existing entry was removed by the cache's bounded retention policy.

Lookup and insertion are separate phases. A request can therefore have a lookup decision and a subsequent insertion decision; the schema must not collapse them into one ambiguous status. Invalidation and eviction are entry lifecycle events and may not have a one-to-one request correspondence. Their aggregate counters belong to the cache snapshot, while any per-request association is included only when the coordinator has an exact stable request identity.

## Snapshot shape

Add an optional, versioned cache-observability object to execution inspection and terminal execution results. Use schema_version: 1 and additive optional fields so existing protocol-version-1 clients can ignore the metadata.

Each bounded request decision contains:

- Stable node and request identity: node ID, root request ID, origin output ID, and exact evaluation request.
- Phase: lookup or insertion.
- Decision: one of the stable values above.
- A stable reason code when the decision is ineligible or insertion_skipped.

The aggregate cache snapshot contains current entry count and retained-byte usage, configured entry and byte limits, and counters for hits, misses, ineligible lookups, inserted entries, skipped insertions, invalidations, and evictions. The runtime now exposes the shared store's current aggregate `EvaluationCacheStats` and configured `EvaluationCacheLimits` through `ExecutionService::cache_snapshot()`. The snapshot has `schema_version: 1` and an explicit `scope: shared_store` marker. It is captured under the store mutex; its current usage and counters therefore refer to one store state. The CLI `inspect_cache` operation exposes this aggregate snapshot. The current API does not yet include per-request decision records, invalidation counters, or versioned/truncated decision metadata. Counters are scoped to the cache store represented by the snapshot. When multiple services share one store, the aggregate snapshot describes that shared store; it must not be presented as execution-local usage.

Do not serialize cache keys, media payloads, raw pointers, backing-allocation identities, or unstable internal identifiers. Entry identities remain private implementation details.

## Bounds and deterministic ordering

Per-execution decision records are emitted in stable request-work-graph order, with lookup before insertion for the same request. The default per-execution record cap is 256. If more records exist, report included and omitted counts and aggregate counters over all decisions. Cache-wide counters are monotonic for the lifetime of the store unless an explicit reset operation is introduced; snapshots must identify the store scope and must not imply persistence across process restart.

The cache itself remains bounded by its existing entry and retained-byte limits. Observability must not retain additional media values or extend cache-entry lifetimes. Counter updates must be synchronized with the corresponding cache operation so a snapshot cannot report an insertion that was not committed or an eviction that did not occur.

## Semantics and compatibility

A lookup miss followed by successful execution may be followed by inserted or insertion_skipped. A cache hit must not increment miss or insertion counters. An ineligible request has no lookup result and must not increment hit/miss counters. Invalid cache entries removed during lookup must be represented consistently: the lookup result is a miss, with an invalidation counter/event recorded separately. Capacity rejection remains non-fatal and does not change successful execution semantics.

The new snapshot field is optional and additive. It must remain separate from resource-admission and retained-output snapshots. Existing clients that ignore the field must continue to deserialize and operate normally.

Tests must exercise every decision category, invalidation and eviction accounting, shared-store aggregation across services, deterministic ordering, bounded record truncation, and exact counter changes under concurrent lookup/insertion. CLI documentation and generated schemas must use the stable enum values and explain the distinction between a cache miss and execution failure.
