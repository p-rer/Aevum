# Runtime media buffer contract

## Separation of control and data planes

The project graph and node registry are the control plane. Runtime payloads are the data plane and are not serialized into project JSON. A project references assets and operations; the runtime owns decoded frames, audio blocks, geometry buffers, and backend resources.

## Buffer ownership

A `Buffer` is an immutable shared resource. Cloning it clones an `Arc`, not the payload. A `BufferView` is a checked byte range over that resource and preserves the same ownership. CPU-backed buffers expose a byte slice; backend-backed buffers expose a borrowed `BackendResource` interface with a backend identifier, byte length, non-blocking readiness query, asynchronous completion wait, and `Any` downcast hook for backend-specific resource access. Backend implementations retain their resource lifetime through an `Arc<dyn BackendResource>`, and a view preserves access to that same resource without transferring ownership.

A buffer view cannot exceed its parent buffer or overflow its address range. No implicit CPU mapping, GPU download, format conversion, or copy occurs when creating a view. Backend resources implement `wait_ready` using their native completion primitive; the returned future must not busy-wait and must observe the supplied cancellation token. Waiting changes neither ownership nor resource contents. CPU-backed buffers are immediately ready and require no wait.

## Image and video

An image descriptor includes dimensions, pixel format, color primaries, transfer function, matrix coefficients, range, and alpha representation. Supported initial layouts include packed R/RG/RGB/RGBA integer and floating-point pixels, NV12, P010, and planar YUV420. Each plane declares its own dimensions, row stride, and pixel stride. Subsampled plane dimensions use ceiling division, including odd image dimensions.

A video frame is an image plus an exact timestamp and positive duration. Timestamp and duration use the same rational timebase. Floating-point seconds are not used for canonical timing.

## Audio

An audio block declares sample rate, channel layout, sample format, interleaving, frame count, exact start timestamp, and one or more buffer planes. Interleaved blocks use one plane; planar blocks use one plane per channel. The constructor validates required byte lengths before exposing the block.

## Geometry

A geometry buffer declares primitive topology, vertex count, typed attributes, and an optional index buffer. Attribute components, component format, byte offset, stride, and storage range are explicit. The constructor checks that every vertex attribute and index range is addressable before the geometry is accepted.

## Extensibility

Custom payloads carry a namespaced type identifier and version. Vector scenes, events, masks, and domain-specific data can be represented without changing the project graph format. Their semantics are defined by the node registry and runtime backend contracts.

## Deliberate non-goals

This layer does not decode media, schedule kernels, perform color conversion, allocate GPU resources, or synchronize command queues. It establishes immutable ownership and typed metadata so those services can be implemented without hidden copies or ambiguous media interpretation.
