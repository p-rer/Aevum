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

The reservation represents the peak active working set while the kernel request is executing, including newly allocated output and temporary buffers. The reservation is released when the request commits. Output buffers retained after commit are governed by the completed-output lifetime store and are not charged to the active-request reservation; a separate retained-output memory budget remains tracked by #115.

## Initial reference coverage

The CPU reference text source/sink, audio gain, image inversion, and geometry translation operations use request-specific estimates. Text estimates use allocated string capacities; a text sink accounts for both the post-admission input-assembly copy and the output copy. Audio, image, and geometry estimates use sample frames and plane/attribute buffer lengths with checked integer arithmetic. Fixed-size reference sources and small temporal/stateful text outputs retain conservative static reservations.

## Retained completed-output budget

Active request reservations cover the peak working set while a kernel is running. Completed outputs that remain available to downstream requests are tracked by a separate retained-output budget; they are not added to active reservations, cache-retained bytes, allocator telemetry, or process RSS.

The runtime maintains an execution-local retained-output budget (default 512 MiB) and a process-wide retained-output budget (default 1 GiB). Both can be configured independently. A completed output is inventoried before it is inserted into the output store:

- CPU-backed buffer views contribute their logical view lengths to the logical-view total.
- Shared CPU backing allocations are charged once per budget by in-process backing identity, using the backing allocation's byte length.
- Owned text and metadata strings contribute allocated capacity.
- Opaque non-CPU backend resources are not charged by this CPU budget; backend-specific resource accounting is separate.

The retained-output reservation remains active until every downstream consumer reaches a terminal state (success, failure, blocked, or cancelled), or until a requested root output is transferred out of the runtime. Input assembly alone does not release the reservation: cloned buffer views retain the same CPU backing allocation through shared ownership, and the active request estimate deliberately does not charge that borrowed backing allocation as a new copy. Text values are different because input assembly clones the owned string; request-specific text-sink estimates therefore include both the input and output copies.

If a completed output cannot fit either retained-output budget, the producing request fails with an explicit resource diagnostic. Values still needed by pending or active consumers are never silently dropped. The process resource snapshot reports retained-output bytes, logical-view bytes, owned bytes, record count, and unique backing-allocation count separately from active CPU reservations.
