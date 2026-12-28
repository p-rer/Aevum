# Media I/O adapter decision record

**Status:** Proposed architecture decision; implementation binding remains subject to the prototype acceptance criteria below.  
**Date:** 2026-12-28  
**Related issue:** [#11](https://github.com/p-rer/Aevum/issues/11)

## Context

Aevum needs file-backed media ingestion and output without putting codec identities, native handles, or library-specific types into the project format or backend-neutral execution contracts. The adapter must expose demux/decode, encode/mux, stream metadata, seeking, and exact timestamps while preserving the runtime's typed payload descriptors. Windows, macOS, and Linux are first-class targets. Native media dependencies must remain optional and independently distributable.

The existing runtime models rational media time, image plane layout and color/alpha descriptors, audio sample rate/channel layout/sample format, and immutable CPU buffers. The adapter must map native metadata into those existing contracts rather than normalizing media silently.

## Candidate evaluation

| Candidate | Coverage and integration | License and distribution | Assessment |
|---|---|---|---|
| FFmpeg libraries (libavformat, libavcodec, libavutil, libswscale, libswresample) | Broad audiovisual demux/decode/encode/mux support, stream metadata, packet/frame timestamps, and seeking. Native C API; requires a maintained FFI boundary and per-platform runtime libraries. | FFmpeg is LGPL 2.1+ by default; optional GPL components change the effective license, and --enable-nonfree builds are not redistributable. Build configuration and every enabled external dependency must be audited. | Primary candidate for the first audiovisual file path. |
| GStreamer | Cross-platform plugin pipeline with demuxers, decoders, encoders, muxers, synchronization, and seeking. Its plugin inventory and per-plugin dependencies must be inspected at runtime/build time. | Core and official packages are LGPL-oriented, but individual plugins can depend on GPL or patent-encumbered components. The effective plugin license is not inferred from the framework license. | Strong alternative for live/capture and complex pipeline integration; broader plugin deployment and negotiation semantics are unnecessary for the first file path. |
| Symphonia | Pure-Rust demuxing, metadata, and audio decoding. Current documented support includes WAV, OGG, FLAC, MP3, AAC, ALAC, AIFF, CAF, MP4, and MKV/WebM subsets; it does not provide a complete video decode/encode path. | MPL-2.0; feature flags permit selecting formats and codecs. | Attractive optional audio-only backend, but a separate audio path would increase behavioral and test surface without replacing the audiovisual backend. |
| Rust image crate | Pure-Rust still-image decoding/encoding for common formats including BMP, JPEG, PNG, TIFF, WebP, GIF, HDR, and others. It is not a video/container solution; AVIF decoding uses native dav1d, and WebP encoding support is currently limited. | MIT OR Apache-2.0; format features can be explicitly selected. | Suitable candidate for a later still-image adapter, subject to proving metadata, orientation, bit-depth, and color-profile preservation. |

The assessment is based on the projects' official documentation and current package metadata, linked under References. Codec patent status is separate from copyright licensing and must be evaluated for the actual enabled codec set and distribution jurisdictions.

## Decision

Use FFmpeg's native libraries as the primary audiovisual adapter implementation, behind a separate optional adapter crate and a project-owned Rust interface. Do not expose FFmpeg structures or enum values through aevum-core, serialized project documents, node definitions, or the stable agent protocol.

The initial adapter should use the library APIs rather than shelling out to the ffmpeg executable. Direct API access is required for structured stream discovery, packet/frame timestamps, seeking, decoder flushing, and explicit error reporting without parsing human-oriented command output. The exact Rust binding strategy (existing bindings versus a narrow project-owned C shim) remains a prototype decision: it must support the selected FFmpeg release, avoid leaking unstable native types, and be buildable on all three target operating systems.

Keep the adapter optional at build and runtime. The default workspace build must not require FFmpeg headers or libraries. The adapter must report its availability, native library versions, enabled demuxer/decoder/encoder capabilities, and build configuration. It must fail with a structured unavailable/unsupported diagnostic when the adapter or requested codec is absent; it must not silently fall back to a different codec or conversion path.

For still images, retain the image crate as the leading candidate but do not add it to the first vertical slice. First prove that the chosen decoder path can preserve or explicitly report orientation, bit depth, alpha, color primaries/transfer/profile, and metadata. Symphonia remains a possible separately selectable audio adapter only if measured format coverage or deployment requirements justify maintaining two decode stacks. GStreamer is not selected for the initial file path; it may be reconsidered for capture, live sources, or platform pipeline integration.

## Adapter contract

The native adapter boundary should provide the following transport-neutral operations:

- **Probe:** enumerate streams, container metadata, duration when known, native stream time bases, codec identifiers, dimensions, sample rate, channel layout, pixel/sample format, and color metadata without decoding the full source.
- **Demux:** emit bounded encoded packets with stream identity, exact integer PTS/DTS/duration in the stream's rational time base, keyframe/discontinuity flags, and side data needed by the decoder.
- **Decode:** accept packets and explicit flush/end-of-stream signals; emit typed media values with exact presentation timestamps and preserved descriptors. Delayed frames and decoder reordering must be represented explicitly.
- **Seek:** accept an exact rational target and a documented seek mode; report the actual landing packet/frame timestamp. Seeking must not claim frame-exact positioning unless verified by decode-forward.
- **Encode/mux:** accept typed frames/blocks and explicit codec/container settings; return structured packet/mux errors and preserve the chosen stream time bases.
- **Capabilities/diagnostics:** expose adapter/library versions, available formats and codecs, unsupported features, and structured errors with stream/packet/frame context.

The adapter must use bounded packet and frame queues. Backpressure and cancellation must stop reads/decodes/encodes promptly and release native resources deterministically. Native contexts, packets, frames, and I/O handles must have explicit ownership and drop behavior; no native pointer may escape into serialized data or outlive its owning adapter session.

## Semantic invariants

1. Preserve source PTS, DTS, duration, and stream time base as exact integer/rational values. Do not convert timestamps through floating point or round them to the project timebase during import.
2. Preserve stream identity and metadata, including language, disposition, codec parameters, channel layout, pixel format, color primaries, transfer function, matrix, range, alpha mode, and orientation when available. Unknown metadata must remain explicitly unknown rather than receive guessed defaults.
3. Do not silently apply scaling, pixel-format conversion, color conversion, alpha premultiplication, sample-rate conversion, channel remixing, clipping, or resampling. Any conversion must be represented by an explicit graph operation with declared input/output descriptors.
4. Decoder output may use a native format not represented by the current media descriptor model. Such a stream must produce an actionable unsupported-format diagnostic until the model or an explicit conversion path is extended; it must not be coerced into a superficially compatible format.
5. A seek result is a decoder starting position, not proof that the requested presentation timestamp was returned. Reordered video frames, preroll, and codec delay must be handled and tested.
6. Malformed, truncated, unsupported, and partially readable inputs must produce structured diagnostics that distinguish probe, demux, decode, seek, encode, and mux failures.

## Initial implementation sequence

1. Create a separate optional FFmpeg adapter crate and a narrow internal interface for probe, packet demux, decode, seek, encode, and mux. Keep the workspace's default feature set free of native requirements.
2. Prototype one MP4 file containing a supported video stream and audio stream. Probe metadata, decode a bounded frame/audio interval, and map outputs into existing typed CPU media values without implicit conversion.
3. Pass decoded values through a small existing CPU graph and encode/mux the result to a new file. Verify exact timestamp mapping, stream metadata, pixel/sample descriptors, and output decodability.
4. Add fixtures for variable frame rate, non-zero stream start time, reordered frames, audio priming/delay, missing duration, and truncated input. Test seek landing and decode-forward behavior separately.
5. Add platform packaging and license manifests only after the exact native build configuration, linked dependencies, and redistribution model are selected. Record the FFmpeg configure flags and library versions in build provenance.

## Acceptance gates

The FFmpeg choice is accepted for production integration only after:

- the adapter builds and runs on Windows, macOS, and Linux without making the core/default build depend on FFmpeg;
- the same input produces equivalent stream descriptors and exact timestamp sequences on all three platforms;
- a video/audio file can be probed, decoded, processed through the CPU graph, encoded, muxed, and decoded again;
- no implicit conversion occurs, and unsupported native formats fail explicitly;
- cancellation, truncated packets, decoder flush, seeking, and resource destruction are tested;
- the shipped native binaries and enabled codec set have a reviewed license and patent inventory.

This record selects an adapter direction, not a universal codec entitlement. Supported formats are determined by the actual deployed FFmpeg build and must be queried rather than assumed.

## References

- [FFmpeg downloads and release/library versions](https://ffmpeg.org/download.html)
- [FFmpeg license and LGPL/GPL/nonfree configuration requirements](https://ffmpeg.org/legal.html)
- [FFmpeg format (demuxer/muxer) documentation](https://ffmpeg.org/ffmpeg-formats.html)
- [GStreamer platform and framework overview](https://gstreamer.freedesktop.org/)
- [GStreamer licensing FAQ and per-plugin licensing guidance](https://gstreamer.freedesktop.org/documentation/frequently-asked-questions/licensing.html)
- [Symphonia 0.6.1 format and codec support](https://docs.rs/symphonia/0.6.1/symphonia/)
- [Symphonia 0.6.1 package metadata and license](https://crates.io/crates/symphonia/0.6.1)
- [image 0.25.10 supported formats and feature flags](https://docs.rs/image/0.25.10/image/codecs/index.html)
- [image 0.25.10 package metadata and license](https://crates.io/crates/image/0.25.10)
