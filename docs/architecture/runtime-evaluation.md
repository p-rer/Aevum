# Runtime evaluation request contract

## Time representation

Runtime time is represented by `MediaTime`: an integer tick count and a positive rational timebase. The timebase denotes ticks per second, consistent with the project timebase and existing audio/video payloads. The represented instant is therefore:

`seconds = ticks * denominator / numerator`

No floating-point conversion is used for identity or ordering. `MediaTime::cmp_exact` compares rational instants exactly, including values with different but equivalent timebases. Its comparison algorithm avoids overflowing cross-products.

A `TimeInterval` is a non-empty half-open interval `[start, end)`. The start is included and the end is excluded. This convention allows adjacent requests to partition a timeline without double-counting a boundary instant.

## Evaluation request variants

- `At`: evaluate a value at one exact instant.
- `Interval`: evaluate the requested half-open time interval.
- `Frame`: evaluate one frame identified by its timestamp and positive duration. Frame identity is not inferred from a floating-point frame rate.
- `AudioSamples`: evaluate a positive number of sample frames at an explicit sample rate and exact start timestamp. A sample frame contains one sample per channel; channel layout remains part of the resulting audio payload descriptor.
- `Stream`: evaluate a half-open interval as a bounded sequence, with a mandatory maximum item count. This is a demand bound, not a promise that the interval contains that many items.

The variants intentionally describe demand rather than prescribing a scheduler or a storage layout. A kernel may reject request kinds it does not support; the runtime must not silently reinterpret one request kind as another.

## Validation

Every request must use positive rational timebases. Intervals must have strictly increasing endpoints. Frame duration, audio sample rate, and audio frame count must be positive. Stream demand must carry a non-zero item bound. Invalid requests return stable error codes before kernel execution.

## Temporal state

This contract defines request shape and exact time semantics only. Stateful kernel lifecycle, state scope, reset, checkpoint/restore, lookback/lookahead, and random-access guarantees are specified jointly with the executable kernel contract. They must not be inferred from request variants or hidden in scheduler behavior.

## Explicit non-goals

This layer does not schedule work, decode media, infer frame rates, convert sample rates, create timestamps from floating-point seconds, or decide whether a kernel is cacheable. Those responsibilities belong to separate runtime contracts.
