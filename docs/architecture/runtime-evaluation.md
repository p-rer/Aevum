# Runtime evaluation request contract

## Time representation

Runtime time is represented by `MediaTime`: an integer tick count and a positive rational timebase. The timebase denotes ticks per second, consistent with the project timebase and existing audio/video payloads. The represented instant is therefore:

`seconds = ticks * denominator / numerator`

No floating-point conversion is used for identity or ordering. `MediaTime::cmp_exact` compares rational instants exactly, including values with different but equivalent timebases. Its comparison algorithm avoids overflowing cross-products.

A `TimeInterval` is a non-empty half-open interval `[start, end)`. The start is included and the end is excluded. This convention allows adjacent requests to partition a timeline without double-counting a boundary instant.

## Evaluation request variants

- `At`: evaluate a value at one exact instant.
- `Interval`: evaluate the requested half-open time interval, with a mandatory maximum item count per output port.
- `Frame`: evaluate one frame identified by its timestamp and positive duration. Frame identity is not inferred from a floating-point frame rate.
- `AudioSamples`: evaluate a positive number of sample frames at an explicit sample rate and exact start timestamp. A sample frame contains one sample per channel; channel layout remains part of the resulting audio payload descriptor.
- `Stream`: pull a bounded number of items from a logical stream. Optional start/end bounds restrict the requested time range; omitted bounds mean continue from the stream cursor or continue until the item limit. The maximum item count is mandatory.

The variants intentionally describe demand rather than prescribing a scheduler or a storage layout. A kernel may reject request kinds it does not support; the runtime must not silently reinterpret one request kind as another.

## Validation

Every request must use positive rational timebases. Intervals must have strictly increasing endpoints and a non-zero output-item bound. Frame duration, audio sample rate, and audio frame count must be positive. Stream bounds, when both present, must be strictly increasing; stream demand must carry a non-zero item bound. Interval and stream output limits apply independently to each output port. Invalid requests return stable error codes before kernel execution.

## Temporal state

This contract defines request shape and exact time semantics. State scope, reset, checkpoint/restore, lookback/lookahead, and random-access behavior are defined by the node and kernel contracts below. They must not be inferred from request variants or hidden in scheduler behavior.

## Explicit non-goals

This layer does not schedule work, decode media, infer frame rates, convert sample rates, create timestamps from floating-point seconds, or decide whether a kernel is cacheable. Those responsibilities belong to separate runtime contracts.


## Temporal windows and state scope

A node's temporal window is orthogonal to its state behavior. A temporal denoiser can therefore retain per-stream state while requiring upstream lookback and lookahead. The normalized temporal window is expressed in project ticks, using the project's rational timebase; it is not a count of video frames or audio sample frames. The execution plan carries that project timebase explicitly, so a consumer of the plan does not need to recover it from an external project object.

The runtime's `TimeInterval::expand_by` operation expands a finite half-open interval by subtracting lookback ticks from its start and adding lookahead ticks to its end. Window ticks are interpreted using the execution plan's project timebase, even when the interval endpoints use different rational timebases. The operation uses checked integer rational arithmetic and never converts through floating point. If arithmetic exceeds the supported integer range or the resulting exact boundary cannot be encoded in the canonical `MediaTime` representation within its field ranges, it returns a stable error instead of rounding. A zero window preserves the original interval representation after validating its endpoints.

This operation defines interval expansion only. Mapping point, frame, audio-sample, and open-ended stream requests to their upstream temporal demands remains scheduler work; those conversions must preserve the same exact rational semantics.

State scopes are:
- `PerNode`: one persistent state object for a node instance during an evaluation session.
- `PerStream`: one persistent state object per scheduler-assigned logical stream identity.
- `PerFrame`: one ephemeral state object for one `Frame` request only.
- `PerRequest`: one ephemeral state object for one evaluation request of any kind.

Persistent state must be evaluated in request order unless the state implementation supports checkpoints. On a seek or discontinuity, the scheduler must restore a compatible checkpoint, reset and replay from a known origin, or return a stable error. It must not silently reuse state from a different temporal position.

A checkpoint is scoped to the node definition and concrete kernel implementation that produced it. The runtime must verify the kernel identity/version and checkpoint format version before restoration. Unsupported checkpointing is explicit; the absence of checkpoint support does not imply that arbitrary random-access evaluation is safe.

The legacy `ExecutionSemantics::Temporal` variant is normalized as stateless execution with its embedded temporal window. New node definitions express state and temporal-window declarations independently.


## Bounded output demand

All multi-value evaluation requests are bounded. An interval request is a finite half-open range with a mandatory maximum item count. A stream request is pull-based and may omit one or both temporal bounds, but always carries a maximum item count. The scheduler treats omitted stream start as the current stream cursor and omitted end as open-ended demand.

For each output port, a kernel may return at most the request's item limit. A point, frame, or audio-sample request may return at most one value per output port. Empty output is permitted when the requested value does not exist; output cardinality is validated independently from the port's data type. This prevents a kernel from turning a bounded request into unbounded output allocation.


## Request-to-demand derivation

`EvaluationRequest::temporal_demand` converts an evaluation request into the temporal extent required from upstream nodes:
- A point request remains a point when its temporal window is zero; otherwise it becomes a finite interval around the point.
- A frame request becomes an interval from timestamp through timestamp plus frame duration.
- An audio-sample request becomes an interval whose duration is computed exactly as sample-frame count divided by sample rate.
- A finite interval request is expanded by its temporal window.
- A stream request expands only the bounds that are present; open bounds remain open.

All duration and window calculations use exact rational arithmetic. The resulting `TemporalDemand` deliberately does not carry the original output-item limit: that limit constrains the requested node's outputs, while upstream pull limits and buffering are scheduler resource policies. The original `EvaluationRequest` remains available for output validation.

This conversion is local to one node request. Propagating the derived demand across graph edges, combining multiple consumers' demands, managing stream cursors, and enforcing stateful sequential ordering remain scheduler responsibilities.
