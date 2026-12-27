# Evaluation cache identity

## Contract version

The current identity format is version `1`, exposed as `EVALUATION_CACHE_IDENTITY_VERSION`. The key is a SHA-256 digest of a canonical, length-prefixed byte stream. The encoder updates the digest incrementally, so large CPU media payloads are not copied into a second full-size key buffer. The digest is stable across processes and platforms.

Any incompatible change to field ordering, enum tags, numeric representation, media descriptor encoding, or digest algorithm requires an identity-version increment. The complete 256-bit digest is compared for key equality. Cache entries are process-local and must never be persisted across identity versions without an explicit migration.

## Eligibility

Kernel caching is independent of determinism. `KernelFactory::cache_policy` defaults to `Never`; an implementation may return `Pure` only when it has no external dependency, state transition, observable side effect, or other behavior whose omission would change execution semantics. Nondeterministic and stateful kernels are always rejected. Backend-deterministic results include the selected backend ID and implementation version in their identity.

Unknown or unrepresentable inputs fail closed. Stream requests are currently ineligible because `EvaluationRequest::Stream` has no cursor identity. Opaque backend resources are ineligible because the runtime cannot derive a stable content identity or lifetime guarantee from their process-local handle.

## Identity fields

Version 1 encodes, in a fixed big-endian and length-prefixed representation:

- Node ID, node kind and definition version.
- Kernel implementation ID/version, backend ID, determinism declaration, and sorted capability requirements.
- Canonical recursively ordered JSON parameters. Number tokens are preserved without conversion through `f64` (`serde_json/arbitrary_precision`).
- Exact request variant and all of its parameters, including interval item limits, frame duration, audio sample rate and frame count.
- Temporal lookback/lookahead and the normalized project timebase.
- Input port IDs and ordered values, with every supported `MediaValue` variant, its complete descriptor, logical buffer-view offset/length, backing length, and CPU-visible view bytes.
- Target input ports and ordered upstream source node/port/request provenance.

Media times are reduced to exact signed rational seconds before encoding. No floating-point conversion or epsilon comparison is used. Equivalent timebases therefore produce identical temporal identity bytes.

## Media payload policy

CPU-readable image, video, audio, geometry, mask, vector-scene, text, event, and custom payloads are encoded with explicit variant tags. CPU custom payload identity consists of its declared type ID/version and immutable view bytes. Backend-backed views are rejected; debug strings, pointers, and process-local object addresses are never identity inputs.

## Deliberate boundaries

The identity contract does not itself provide a cache store, eviction, output retention, or dependency invalidation. Those are separate responsibilities tracked by #91 and #92. Callers must assemble the complete input/provenance set and must not infer missing provenance from payload equality.
