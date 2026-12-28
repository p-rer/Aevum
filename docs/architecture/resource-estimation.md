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

This API defines estimation only. The coordinator must call it after a request's dependencies have completed and its inputs can be assembled, but before local or process-wide admission. That preparation/admission lifecycle is implemented separately in #112. Until that integration is complete, request-specific estimates are not yet used to reserve runtime resources.

## Initial reference coverage

The first consumers are the CPU reference image inversion, audio gain, and geometry translation kernels. Their estimates must scale with actual plane/buffer layouts and must include output/temporary allocations without double-counting borrowed input buffers.
