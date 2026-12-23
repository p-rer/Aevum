# Reference CPU kernels

The runtime exposes a small reference kernel catalog through `reference_kernel_catalog()`. It returns a matching `NodeRegistry` and `KernelRegistry` for the `cpu.reference` backend. The catalog is intended for deterministic correctness tests, executable examples, and validation of the runtime contracts. It is not a media codec backend and is not a production performance implementation.

## Operations

| Node kind | Inputs | Outputs | Supported requests | Behavior |
|---|---|---|---|---|
| `reference.text_source` | — | `text` | At | Emits the configured literal string. |
| `reference.text_sink` | `text` | `text` | At | Passes one text value through as a graph output. |
| `reference.image_invert` | `image` | `image` | At, Frame | Inverts the RGB bytes of a single-plane RGBA8 image and preserves alpha. |
| `reference.audio_gain` | `audio` | `audio` | AudioSamples | Multiplies each F32 sample by the `gain` parameter. |
| `reference.geometry_translate` | `geometry` | `geometry` | At | Adds the three-component `offset` to every F32 position. |
| `reference.timecode` | — | `time` | At, Interval, Frame, AudioSamples | Emits the request start timestamp as `ticks@numerator/denominator`. |
| `reference.stateful_counter` | — | `value` | At | Increments a per-node counter for each successful point request and emits `count@ticks/numerator/denominator`. |

All definitions use version 1 metadata and deterministic kernel descriptors. The catalog contains no external capabilities and requires the `cpu.reference` backend identifier.

## Data and precision semantics

`reference.image_invert` operates on the stored RGBA8 bytes. It does not decode or linearize the transfer function, convert primaries, change matrix coefficients, or alter alpha. Row padding and pixel stride are retained. Only CPU-backed, single-plane RGBA8 images are supported.

`reference.audio_gain` supports F32 samples in interleaved or planar layout. It preserves sample rate, channel layout, frame count, interleaving, and timestamp. Samples are interpreted as little-endian IEEE-754 values. The operation multiplies samples without clipping, normalization, resampling, or channel conversion.

`reference.geometry_translate` modifies only the first three components of the F32 position attribute. Other components, attributes, topology, vertex count, and indices are retained. The position attribute and all buffers accessed by the operation must be CPU-backed.

`reference.timecode` preserves the exact input tick count and rational timebase. It does not convert through floating point or infer a frame rate. Stream requests are excluded because an open stream may not provide an explicit start timestamp.

`reference.stateful_counter` uses persistent `PerNode` state and accepts `At` requests only. Each successful invocation increments the counter once and emits `count@ticks/numerator/denominator`; timestamp ordering is evaluated by the scheduler using exact rational comparisons. A repeated point returns `stateful_request_repeated`, and an earlier point returns `stateful_request_out_of_order`. `SchedulerSession::reset_node_state` resets both the counter and its committed temporal position. A failed or cancelled invocation invalidates the persistent state until it is explicitly reset or restored. This operation exists to verify temporal-state contracts and is not a production effect.

## Ownership, cancellation, and limitations

Transform kernels allocate a new CPU buffer for the data they modify. They do not mutate input buffers or reinterpret opaque backend resources. Unmodified geometry attributes and index buffers remain shared through their existing `BufferView` ownership.

The image, audio, and geometry reference operations check cancellation while processing their payloads. Cancellation returns the stable `kernel_cancelled` error code. The operations are synchronous CPU reference implementations; they do not spawn worker threads or yield during the actual sample/pixel/vertex loops.

The reference catalog is designed for small deterministic fixtures. Its resource declarations do not provide payload-size-dependent memory estimates, and these kernels should not be used for unbounded or production-sized media until dynamic resource estimation and admission are defined.