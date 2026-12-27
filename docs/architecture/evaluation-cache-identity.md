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


## Version 1 byte schema

All fixed-width integers are big-endian. Strings and byte slices are prefixed by their byte length as an unsigned 64-bit integer. Collection lengths use the same unsigned 64-bit encoding. Booleans are one byte (0 or 1). The encoder streams these fields into SHA-256 in this order:

1. Identity version (u32).
2. Node ID, node kind, node-definition version.
3. Kernel implementation ID/version, backend ID, determinism tag.
4. Capability count and capabilities sorted by (id, version, optional).
5. Execution-semantics tag and temporal lookback/lookahead when applicable.
6. Canonical parameter object.
7. Evaluation request.
8. Temporal-window lookback/lookahead and normalized project timebase.
9. Input-port count; each sorted port ID, ordered value count, and values.
10. Provenance-port count; each sorted target port ID, ordered source count, and each source node ID, source port ID, and upstream request.

JSON value tags are null=0, bool=1, number=2, string=3, array=4, and object=5. Object entries are sorted by UTF-8 key bytes; arrays retain their original order. Number tokens are encoded as their exact serde_json::Number::to_string() output with arbitrary precision enabled. This intentionally preserves exact decimal/exponent spelling rather than converting through binary floating point.

Request tags are At=0, Interval=1, Frame=2, and AudioSamples=3. Their payloads are, respectively: exact time; exact start/end and item limit; exact timestamp and duration; exact timestamp, sample rate, and frame count. Stream has no tag in version 1 because it is rejected before encoding.

Media-value tags are Image=0, VideoFrame=1, AudioBlock=2, Geometry=3, Mask=4, VectorScene=5, Text=6, Event=7, and Custom=8. Each tag is followed by the variant's descriptor and payload fields in the implementation's declaration order. CPU buffer views encode logical offset, logical byte length, backing byte length, and the exact view bytes. Backend-backed views are rejected.

Exact media time is reduced as a rational number of seconds. Its numerator is signed 128-bit and its denominator unsigned 128-bit. The project timebase is reduced using the same rational normalization before encoding. This makes mathematically equivalent timebases byte-identical without floating-point conversion.

Enum tags in version 1 are fixed as follows:

| Domain | Tags |
|---|---|
| Kernel determinism | Deterministic 0; BackendDeterministic 1; Nondeterministic 2 (rejected) |
| Execution semantics | Stateless 0; Temporal 1 followed by lookback/lookahead; Stateful (rejected) |
| Pixel format | R8 0; Rg8 1; Rgb8 2; Rgba8 3; Rgba16Float 4; Rgba32Float 5; Nv12 6; P010 7; Yuv420p8 8 |
| Color primaries | Bt709 0; Bt2020 1; DisplayP3 2; AcesCg 3; Custom 4 followed by u32 |
| Transfer function | Linear 0; Srgb 1; Bt1886 2; Pq 3; Hlg 4; Custom 5 followed by u32 |
| Matrix coefficients | Identity 0; Bt601 1; Bt709 2; Bt2020Ncl 3; Custom 4 followed by u32 |
| Color range | Full 0; Limited 1 |
| Alpha mode | None 0; Straight 1; Premultiplied 2 |
| Audio channel layout | Mono 0; Stereo 1; Surround51 2; Surround71 3; Discrete 4 followed by u32 channel count |
| Audio sample format | F32 0; F64 1; I16 2; I24 3; I32 4 |
| Primitive topology | Points 0; Lines 1; LineStrip 2; Triangles 3; TriangleStrip 4 |
| Attribute semantic | Position 0; Normal 1; Tangent 2; TexCoord 3 followed by u8; Color 4 followed by u8; Custom 5 followed by a string |
| Component format | F16 0; F32 1; F64 2; I8 3; U8 4; I16 5; U16 6; I32 7; U32 8 |
| Index format | U16 0; U32 1 |

The implementation and this table must be changed together. Any change to a tag, field order, integer width, number-token policy, normalization rule, or digest algorithm requires a version increment.
