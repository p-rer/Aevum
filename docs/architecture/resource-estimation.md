# Kernel resource estimation

## Purpose

Node definitions currently declare static `ResourceRequirements`. Those values remain appropriate for fixed-cost kernels, but image, audio, geometry, and other data-dependent kernels allocate working memory according to the exact request and input layouts. A static fixture reservation is not a safe bound for arbitrary payload sizes.

The runtime therefore distinguishes a kernel's **estimation policy** from the **estimate for one request**:

- `StaticOnly`: the immutable node-definition reservation is the complete per-request requirement.
- `RequestSpecific`: the bound kernel instance must return a conservative total reservation for the exact request and assembled inputs, or explicitly return `Unknown`.

A request-specific estimate is a total, not a delta. It includes the node's static baseline, newly allocated output buffers, and temporary working allocations. The scheduler must not add the static baseline a second time.

## API contract

`KernelFactory::resource_estimation_policy` selects the policy captured by `KernelExecutor` at binding time. Existing factories default to `StaticOnly`, preserving fixed-cost implementations.

For `RequestSpecific`, `KernelInstance::estimate_resources` receives:

- the exact `EvaluationRequest` that will be executed;
- a borrowed `KernelInputView` over the exact upstream values that will be supplied to execution;
- the same immutable parameter snapshot captured when the executor was bound (through the instance itself).

The borrowed view is assembled in the same dependency order as owned execution inputs. It does not clone text or media payloads before admission; the coordinator creates owned `KernelInputs` only after the estimate has been admitted.

It returns one of:

- `Bounded { requirements }`: a conservative finite reservation;
- `Unknown { code, message }`: no safe finite bound is available.

Returning `Static` from a request-specific instance is a policy error. An absent implementation uses an explicit unknown result; it is never interpreted as zero bytes.

## Estimation rules

1. Estimation is synchronous, deterministic, and side-effect-free. It must not execute the kernel, allocate media payloads, wait for backend resources, or mutate kernel state.
2. Estimation may inspect validated media descriptors, plane layouts, buffer lengths, request intervals, and the bound immutable parameters.
3. Borrowed or shared input backing allocations are not counted as newly allocated working memory. Newly allocated output and temporary buffers are included.
4. CPU threads, CPU memory, GPU memory, and GPU-required status use the same fields and meanings as `ResourceRequirements`.
5. Byte counts use integer arithmetic with checked addition and multiplication. Overflow, invalid layouts, unsupported formats, and unavailable bounds must produce explicit machine-readable outcomes.
6. An estimate is valid only for the exact implementation version, parameters, request, and input descriptors from which it was derived.

## Admission boundary

The CPU coordinator prepares each newly ready request after its dependencies complete and before local or process-wide admission. It builds a borrowed input view in the same dependency order as execution, so estimating does not clone media payloads before a reservation is acquired. A bounded estimate replaces the node's static reservation for that request. Unknown estimates and requests that can never fit either local or process limits fail before entering an admission wait queue.

The reservation represents the peak active working set while the kernel request is executing, including newly allocated output and temporary buffers. The reservation is released when the request commits. Output buffers retained after commit are governed by the completed-output lifetime store and are not charged to the active-request reservation; a separate retained-output memory budget remains a distinct follow-up concern.

## Initial reference coverage

The CPU reference text source/sink, interval-based audio source, audio gain, image inversion, and geometry translation operations use request-specific estimates. Estimates use actual text lengths, sample frames, and plane/attribute buffer lengths with checked integer arithmetic. Fixed-size reference sources and small temporal/stateful text outputs retain conservative static reservations.
