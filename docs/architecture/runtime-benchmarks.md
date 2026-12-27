# CPU runtime benchmark methodology

## Purpose and boundaries

This document defines how to measure the existing CPU execution path without conflating kernel work, graph scheduling, project planning, media I/O, or machine-specific effects. It is a measurement contract, not a performance claim or a timing gate. The benchmark harness is tracked separately in #95; mixed-media graph fixtures are tracked in #89.

The initial benchmark scope is the deterministic CPU reference catalog and the CPU coordinator. Synthetic inputs are generated in memory. Codec I/O and GPU execution are excluded until those backends have explicit, testable contracts. Cache measurements are excluded until cache identity, bounded storage, and coordinator integration (#90–#92) are accepted.

## Measurement modes

Measurements must label one of the following modes; results from different modes are not interchangeable.

| Mode | Timed boundary | Excluded work |
|---|---|---|
| Kernel invocation | A bound `KernelExecutor::execute` invocation through output validation | Input construction, project planning, graph expansion, coordinator scheduling, file I/O |
| Coordinator execution | One `CpuExecutionCoordinator` run through committed root outputs | Project parsing, validation/planning, kernel binding, request expansion, file I/O |
| Planning | `plan_project` for a fixed project and registry | Binding and execution |
| Binding | `bind_execution_plan` for a fixed validated plan | Planning and execution |
| Request expansion | `expand_execution_request_graph` for a fixed plan and request | Planning, binding, and execution |
| End-to-end synthetic workflow | Explicitly declared composition of planning, binding, expansion, and coordinator execution | Media file I/O unless the workload explicitly declares it |

The primary execution measurements are kernel invocation and coordinator execution. Planning, binding, and expansion are reported separately so their costs remain attributable. A combined end-to-end value may be reported only when its included stages are enumerated in the report.

Input construction and immutable source-buffer creation occur outside the timed region unless allocation/input-construction is the explicit subject of the benchmark. Output validation, output allocation, and output lifetime are part of the kernel/coordinator operation and must not be removed from the timed path.

## Workload matrix

Every workload has a stable ID and version, deterministic input generator, exact request parameters, declared output size, and a correctness assertion executed before timing. The harness must report exact dimensions and counts rather than only a tier name.

| Workload ID | Operation and default input sizes | Default measurement units | Correctness assertion |
|---|---|---|---|
| `image.rgba8.invert` | Single-plane CPU-backed RGBA8 image through `reference.image_invert`; 256×256, 1280×720, and 1920×1080 tiers; larger tiers opt-in | pixels/s, bytes/s, invocation latency | RGB channels are inverted exactly; alpha, padding bytes, descriptor, and plane layout are preserved |
| `audio.f32.gain.interleaved` | CPU-backed interleaved stereo F32 through `reference.audio_gain`, 48 kHz; 128, 1024, and 8192 frames per block | audio frames/s, samples/s, bytes/s | Every sample equals the specified unclipped gain result; descriptor and timestamp are unchanged |
| `audio.f32.gain.planar` | CPU-backed planar stereo F32 through `reference.audio_gain`, 48 kHz; 128, 1024, and 8192 frames per block | audio frames/s, samples/s, bytes/s | Each channel plane contains the exact expected values and remains planar |
| `geometry.f32.translate` | CPU-backed F32 position attributes and an independent color attribute through `reference.geometry_translate`; 1,000, 100,000, and 1,000,000 vertices | vertices/s, bytes/s, invocation latency | Position components receive the declared offset; other components, attributes, topology, and indices are unchanged |
| `graph.text.source-sink` | Deterministic source-to-sink graph with a 4 KiB text payload through one coordinator invocation | requests/s, graph latency | The committed root output exactly equals the source payload |
| `graph.mixed-media` | Image, audio, and geometry branches in one project and coordinator invocation; default branch inputs use 1280×720 RGBA8, 1024 stereo audio frames, and 100,000 geometry vertices | branch outputs/s, graph latency, bytes/s | Each typed branch produces its expected payload; no cross-domain conversion occurs; changing one branch does not alter the others |
| `video.frame-sequence` | 120 deterministic RGBA8 frames at 30 fps, evaluated as exact `Frame` requests once a source fixture supports the complete graph path | frames/s, pixels/s, frame latency distribution | Frame timestamps/durations and output image semantics match every exact request |

The mixed-media workload depends on #89. The frame-sequence workload must not be represented as a video codec benchmark: it measures in-memory graph execution only. Workloads that are not yet executable must remain marked planned rather than emitting placeholder results.

### Input and request parameters

- Image data uses RGBA8 with explicitly stated dimensions, row stride, pixel stride, color encoding, alpha mode, and backing-buffer length. Padding bytes are initialized to deterministic sentinel values.
- Audio data uses F32 with an explicitly stated channel layout, planar/interleaved mode, sample rate, frame count, timestamp, and sample generator. Values include positive, negative, and magnitude-above-one samples so clipping is not silently assumed.
- Geometry data declares topology, vertex count, semantic, component count, component format, offset, stride, and optional index layout. Position and non-position attributes use distinct deterministic patterns.
- Every timed request uses the exact rational `MediaTime` representation and request variant. The frame-sequence workload uses a 30/1 ticks-per-second project timebase and integer frame timestamps. No floating-point timestamp generation or conversion is permitted.
- Resource limits, CPU-thread limits, in-flight limits, and request-expansion limits are explicit report fields. The same settings must be used across compared runs.

## Timing and statistics

Use a monotonic clock. Record raw sample durations in nanoseconds, not only pre-aggregated summaries. Each report records warm-up count, measured sample count, operations per sample, and total processed work.

The default protocol is 20 untimed warm-up samples followed by at least 1,000 measured samples for latency distributions. Each sample measures one invocation. If a workload is measured as a batch for practical reasons, the report must label its latency as batch latency; dividing a batch duration by its operation count may be used for throughput normalization but must not be presented as an individual-operation p50/p95/p99. Warm-up results are discarded. Each measured sample must execute the same declared workload and correctness-preserving operation.

Report the nearest-rank p50, p95, and p99 latency, minimum, maximum, and arithmetic mean. The primary latency comparison uses p50 and p95; p99 is descriptive unless the sample count and run-to-run stability support stronger interpretation. Throughput is computed as total completed work divided by total measured wall-clock duration, not as the inverse of median latency. State the work unit explicitly (pixels, samples, audio frames, vertices, frames, requests, or bytes).

Run at least five independent process-level repetitions for a baseline candidate. Preserve each raw report. A summary across repetitions must report the median of each run's statistic and the observed range; do not merge raw samples from unlike runs or hide run-to-run variance. If confidence intervals are added, document the resampling method and seed.

## Memory and allocation metrics

Memory measurements must identify the mechanism and its scope.

- Allocation count and allocated bytes may be reported only when collected through a documented allocator/instrumentation layer. Report whether the measurement includes all threads and whether instrumentation changes allocator behavior.
- Peak resident set size is process-wide and platform-specific. Report the operating-system source and units; do not treat it as per-request memory.
- Retained media bytes are derived from declared backing allocations and ownership, not the sum of logical view lengths. Shared backing allocations must not be counted repeatedly.
- Bytes processed are a workload-derived quantity. Label it as logical input/output bytes and do not present it as measured memory traffic.
- Queue depth, in-flight requests, CPU-thread reservations, and coordinator resource reservations are runtime counters, not hardware utilization measurements.
- If a metric cannot be measured reliably on a platform, emit `null` plus a machine-readable unavailable reason. Never substitute an estimate without labeling it as derived.

Instrumentation must be disabled for the primary latency run unless its overhead is measured separately. Allocation/RSS diagnostics may use a separate pass with identical workload parameters.

## Reproducibility metadata

Every report must include:

- Report schema version and workload ID/version.
- Exact repository commit SHA and dirty-tree state; benchmark reports from uncommitted source must be labeled non-reproducible.
- Rust compiler version and verbose target information (`rustc -Vv`), target triple, Cargo profile, enabled features, and relevant build flags.
- Operating system name/version/kernel, CPU vendor/model, physical/logical core counts, and available memory.
- Backend ID, selected device information when applicable, and implementation version.
- Workload dimensions, data formats/layouts, deterministic input seed, request variants and exact rational times.
- Warm-up count, sample count, operations per sample, repetition index, and execution/resource limits.
- Measurement mode, timing boundary, metric mechanisms, and unavailable metric reasons.

Power-management state, CPU affinity, background load, virtualization/container status, and thermal conditions should be recorded when available. These are contextual metadata, not proof that two machines are equivalent.

## Initial harness usage

The opt-in `aevum-bench` executable implements both kernel-invocation workloads and one coordinator-level synthetic graph workload. Kernel workloads cover RGBA8 image inversion, interleaved and planar stereo F32 gain, and F32 geometry translation. The `graph.text.source-sink` workload measures planning, binding, request expansion, and one CPU coordinator run separately.

Run a release build and write a versioned JSON report:

```sh
cargo run -p aevum-bench --release -- --workload image.rgba8.invert --size 1280x720 --warmup 20 --samples 1000 --repetition 0 --output image-1280x720.json
cargo run -p aevum-bench --release -- --workload audio.f32.gain.interleaved --size 1024 --repetition 0 --output audio-interleaved-1024.json
cargo run -p aevum-bench --release -- --workload audio.f32.gain.planar --size 1024 --repetition 0 --output audio-planar-1024.json
cargo run -p aevum-bench --release -- --workload geometry.f32.translate --size 100000 --repetition 0 --output geometry-100000.json
cargo run -p aevum-bench --release -- --workload graph.text.source-sink --size 4096 --warmup 20 --samples 1000 --repetition 0 --output graph-text-4096.json
```

The defaults are 20 warm-up samples and 1,000 measured samples. For the four kernel workloads, each measured sample times exactly one kernel invocation. Input construction, executor binding, and input-map cloning are outside the timed region. A correctness assertion runs before warm-up and timing; the executor's normal output validation remains inside each timed invocation. The report includes raw nanosecond samples, nearest-rank latency percentiles, throughput, logical input/output bytes, exact request parameters, kernel implementation identity, build provenance, and available machine metadata. Allocation counters, allocated bytes, peak RSS, and cache-retained bytes are emitted as `null` with explicit unavailable reasons until reliable instrumentation is added.

For `graph.text.source-sink`, the project is a two-node deterministic text source-to-sink graph with one 4 KiB UTF-8 payload, one exact `At(0)` request on a 30/1 project timebase, and one root output. The default payload size is 4,096 bytes; explicit sizes are bounded to 16 MiB. Project construction, payload generation, registry creation, and request-map construction are outside the timed region. Each sample separately records:

- `planning`: `plan_project` for the fixed project and registry.
- `binding`: `bind_execution_plan` for the validated plan; cloning the plan occurs before the timer.
- `request_expansion`: `expand_execution_request_graph` for the exact root request.
- `coordinator_execution`: coordinator construction and execution through committed root outputs; cloning the expanded request graph occurs before the timer.
- `end_to_end`: the composition of planning, binding, expansion, and coordinator execution, excluding project/request construction and file I/O.

The top-level latency, throughput, and raw sample fields refer to `coordinator_execution`. The versioned `stage_measurements` object contains independent raw samples, latency percentiles, and throughput for all five stages. Correctness is checked once before warm-up and again after each sample, outside each stage's timer. The graph has no media-file or codec I/O. Resource limits are recorded separately from observed CPU utilization.

Use separate process invocations and distinct `--repetition` indices for baseline repetitions. Do not concatenate raw samples from separate reports. The coordinator source-to-sink workload is tracked in #100; mixed-media and frame-sequence workloads remain planned behind their fixture prerequisites.

## Baseline and comparison policy

A baseline is a set of raw reports captured on a named machine/software configuration. Compare revisions only when workload ID/version, dimensions, request semantics, build profile, target, backend, resource limits, and machine configuration are materially equivalent. Otherwise classify the comparison as non-comparable or explicitly describe the changed conditions.

Do not encode absolute duration thresholds in ordinary CI. A regression claim requires repeated measurements, stable workload construction, and a visible distribution rather than a single fastest run. Use relative changes only within a comparable baseline group. Noise, runner contention, thermal throttling, and toolchain changes must be considered before attributing a difference to source code.

Correctness assertions are mandatory but are not timed acceptance thresholds. A faster run with different output, dropped work, altered resource ownership, or weakened validation is invalid.

## Follow-up implementation

Issue #95 implements the opt-in harness and versioned JSON reports from this methodology. Kernel-only workloads and the coordinator-level text graph are tracked in #95 and #100 respectively; the benchmark executable must not run as part of ordinary correctness CI. Cache workloads may be added only after #90–#92 establish and integrate the cache contract; GPU and codec workloads require separate backend-specific extensions.
