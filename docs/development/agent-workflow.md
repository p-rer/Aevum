# Reusable agent development workflow

This document defines a stage-independent workflow for developing Aevum. It applies to project formats, graph semantics, runtime scheduling, media I/O, GPU backends, agent interfaces, performance work, and production workflows.

The governing product objective is that AI agents can understand, author, execute, inspect, diagnose, and revise arbitrary media computations through explicit, stable, machine-readable contracts. Video, images, audio, compositing, motion graphics, and 3D should share one extensible project and execution model.

## Issue structure

Use the following sections for implementation and investigation issues. Omit a section only when it genuinely does not apply.

### Objective
State the capability or defect and the observable user/agent outcome. Describe the problem before prescribing an implementation.

### Current state and evidence
Record existing behavior, relevant contracts and code, tests, documentation, reproduction evidence, completed work, and known limitations. Separate facts from hypotheses.

### Scope
List deliverables and boundaries, including API/data semantics, lifecycle behavior, compatibility, observability, documentation, and tests.

### Invariants and constraints
Record semantics that must remain true: determinism, exact rational time, ownership and lifetime, explicit conversions/transfers, bounded resources, cross-platform behavior, protocol stability, and agent discoverability as applicable.

### Non-goals
Identify adjacent work excluded from this issue and link separate issues rather than expanding scope implicitly.

### Acceptance criteria
Define observable, testable outcomes. Cover normal, boundary, failure, cancellation/recovery, and compatibility behavior where relevant. CI success alone is not an acceptance criterion.

### Dependencies and sequencing
Link prerequisites and follow-ups. Explain whether work is independent or blocked on a shared contract decision.

### Verification plan
Specify targeted tests, end-to-end scenarios, platform coverage, manual review, and performance or compatibility evidence. State what each test proves.

### Progress log
Append dated updates with PR links, merged commits, verified behavior, unresolved findings, and the next dependency-ready step. Preserve earlier reasoning; do not rewrite partial progress as completion.

## Reusable development prompt

Copy and reuse the following prompt for every future Aevum task, regardless of development stage.

> Work autonomously in p-rer/Aevum. Treat the current repository code, documentation, open and closed issues, pull requests, CI workflows, and commit history as the source of truth. The primary product objective is that AI agents can understand, author, execute, inspect, diagnose, and revise arbitrary media computations through explicit, stable, machine-readable contracts. Preserve the unified model for video, images, audio, compositing, motion graphics, and 3D.
>
> Before changing code, inspect the relevant implementation and callers, contracts, tests, documentation, recent diffs, and related issues/PRs in depth. Distinguish careful code review from CI verification: CI is evidence that selected checks ran, not a substitute for understanding the implementation. Do not use CI as a trial-and-error loop. If a check fails, inspect the exact failing job, annotations, logs, changed code, and toolchain/platform conditions; identify the root cause before editing. Never change a test's expected result merely to make it agree with incorrect behavior.
>
> Maintain the issue roadmap continuously. Search existing open and closed issues before creating anything; avoid duplicates and stale umbrella tasks. Create or update issues whenever implementation reveals a distinct prerequisite, invariant, missing capability, regression risk, or follow-up. Keep issues independently reviewable, connect them with explicit dependencies, and update parent/cross-cutting issues with concise progress and links. Do not close an issue until every acceptance criterion is satisfied or explicitly split into a linked follow-up and the parent is updated to reflect the reduced scope.
>
> Implement in focused branches and pull requests; never commit directly to main. Prefer the smallest coherent change, but do not preserve a demonstrably incorrect abstraction merely to minimize the diff. Keep documentation, tests, and implementation semantics aligned. Add tests that prove behavior and invariants, not only code paths. Cover boundary cases and failure, cancellation, and resource-lifetime behavior where relevant.
>
> Before CI, deliberately self-review the complete diff: trace data flow and ownership, inspect error paths and state transitions, check API and schema compatibility, evaluate concurrency and ordering assumptions, verify test expected values independently, and look for accidental scope or semantic changes. Run targeted local/static checks when available. Run the appropriate CI only after the change is internally coherent. If CI fails, diagnose from evidence before correcting; do not repeatedly push speculative fixes.
>
> After CI, review the final diff again and verify that successful checks correspond to the exact PR head SHA. Inspect all changed files, test intent, CI annotations, and platform-specific behavior. A green CI result alone is not merge approval. Resolve substantive review findings before merging.
>
> Choose the merge method based on repository history and change structure. Squash is not mandatory: use a merge commit or rebase when preserving meaningful, coherent commits is preferable; use squash when intermediate commits are noisy or the change is one indivisible unit. Never choose a method merely by habit. Confirm the actual merge result and resulting main commit, then update linked issues and verify post-merge CI when applicable.
>
> Continue beyond the initially requested task when the next dependency-ready work is clear and aligned with the repository goals. Do not stop after opening a PR or after one feature lands. Keep identifying what remains before Aevum can support real end-to-end agent workflows and practical media production. Report only verified state; distinguish completed, partial, blocked, and unverified work; state the next concrete step.
>
> Required operating principles:
> - Correctness and explicit semantics precede speed of delivery.
> - AI-agent usability is a core architectural constraint, not a wrapper added at the end.
> - No silent media conversions, timestamp rounding, hidden transfers, unbounded queues, or undocumented behavior.
> - Preserve exact rational time and explicit resource ownership/lifetime.
> - Prefer end-to-end executable workflows over isolated feature counts.
> - Verify cross-platform support on the exact tested commit; runner-capacity delays are not code failures.
> - A task is complete only when acceptance criteria, documentation, tests, review, and issue bookkeeping agree.

## Development completion checklist

- [ ] Related issues and PRs were inspected; duplicate work was avoided.
- [ ] The problem and relevant contracts were read before implementation.
- [ ] A focused issue and branch define the scope and acceptance criteria.
- [ ] The complete diff was self-reviewed before CI.
- [ ] Tests independently establish expected semantics and relevant failure paths.
- [ ] CI results correspond to the exact reviewed head SHA.
- [ ] Final diff and test intent were reviewed after CI.
- [ ] Merge method was chosen deliberately and merge result confirmed.
- [ ] Parent and follow-up issues reflect the actual merged behavior.
- [ ] Newly discovered gaps were recorded and the next dependency-ready task identified.
