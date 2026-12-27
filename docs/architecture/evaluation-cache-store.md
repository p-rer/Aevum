# Bounded CPU evaluation cache store

## Ownership and scope

`EvaluationCacheStore` is a process-local owner of validated kernel output values indexed by `EvaluationCacheKey`. It is not persistent and does not participate in execution scheduling or working-memory reservations. The coordinator integration is tracked separately in #92.

The store clones the output structure and retains the underlying immutable CPU buffer allocations through the existing `Arc` ownership in `BufferView`. It never copies media payload bytes. Text and custom type identifiers remain ordinary owned strings and their post-clone capacities are included in retained-byte accounting.

All media values are inspected recursively before insertion. Image and mask planes, video-frame images, audio planes, geometry attributes and indices, vector-scene commands, event buffers, and custom payload buffers must all be CPU-readable. A backend-owned resource causes the entire candidate to be rejected; the store does not wait for, map, or transfer it.

## Retained-byte accounting

The retained-byte counter represents the union of cache-owned CPU backing allocations plus owned string capacities, including output port identifiers. It is not process RSS and does not include hash-map/deque metadata, allocator bookkeeping, or external references held by callers.

A backing allocation is identified by its CPU allocation pointer only while the store retains strong references to it. This process-local identity is used exclusively for accounting; it is never serialized, included in a cache key, or exposed through the API. Every `BufferView` into the same `Arc<[u8]>` allocation maps to the same accounting identity, regardless of offset or logical view length. The full backing allocation length is counted once, not once per view.

Each cache entry records each unique backing allocation at most once. The store maintains an entry reference count per allocation. Removing or evicting an entry decrements those references; the backing length is subtracted only when the final cache entry stops retaining that allocation. Empty CPU allocations contribute zero payload bytes.

Text, custom type identifiers, custom geometry semantic names, and output port identifiers are cloned with the entry. Their actual cloned `String::capacity()` values are counted independently because those allocations are not shared. Hash-map/deque bookkeeping is excluded from the retained payload-byte metric. Each entry is also limited to 65,536 output items, counting ports, values, and buffer views, so zero-byte values cannot create unbounded per-entry metadata.

## Admission and eviction

Insertion is non-fatal to the execution that produced the outputs. The result is one of:

- `Inserted`: the candidate was retained.
- `AlreadyPresent`: the key already exists; the original entry and FIFO age are unchanged.
- `CapacityRejected`: the candidate cannot fit within configured entry and retained-byte limits.
- `OpaqueBackendResource`: at least one output buffer is not CPU-readable.
- `ItemLimitExceeded`: the candidate exceeds the fixed per-entry output-item bound.
- `AccountingOverflow`: a checked size/reference calculation cannot be represented.

Before mutating the store, insertion clones the output structure, inventories every media value, deduplicates backing allocations, and simulates the required FIFO evictions against a copy of the allocation-reference index. An entry whose own newly retained payload would exceed the byte limit is rejected without evicting existing entries. Otherwise, the store evicts the oldest entries until both the entry-count and projected retained-byte limits can be satisfied. If no valid plan exists, no existing entry is evicted.

Lookup increments hit/miss counters but does not refresh FIFO age. Explicit removal is available for future coordinator invalidation; it releases the entry's ownership and accounting without incrementing the eviction counter. `clear` releases all entries while preserving lifetime counters.

## Counters

The bounded snapshot reports hit, miss, successful insertion, FIFO eviction, rejected insertion, current entry count, and current retained payload bytes. Counters saturate rather than wrapping. These are store-local counters; coordinator-level decisions and invalidation reasons are part of #92.

## Limits

The default store limit is 512 entries and 512 MiB of retained payload bytes. Applications may provide smaller or larger explicit limits. These limits are independent from the CPU coordinator's per-execution and process-wide resource reservations.
