# Architecture overview

## Product contract

Aevum is an agent-operated media computation system. Its primary interface is a versioned machine contract, not an interactive editing surface. CLI, future MCP servers, language bindings, and any optional GUI must call the same application and engine APIs.

The system must remain general enough to represent timeline editing, compositing, procedural graphics, audio processing, and 3D scenes without making these separate project types.

## Initial layers

1. **Project model:** versioned, serializable description of media computation.
2. **Validation and planning:** schema validation, semantic validation, dependency analysis, capability checks, and execution planning.
3. **Execution planner and runtime:** validates typed ports and parameters, resolves backend capabilities, schedules graph operations, manages memory and resources, supports cancellation and incremental recomputation.
4. **Backend adapters:** codecs, image processing, audio, GPU, and 3D implementations behind explicit capability interfaces.
5. **Agent interface:** stable CLI JSON protocol first; MCP and other transports can be added without duplicating business logic.

## Project graph

The project format represents computation as a directed acyclic graph (DAG). Nodes have stable identifiers, a namespaced kind, an explicit node-definition version, and JSON parameters. Connections identify source and destination ports. Outputs name graph endpoints. The typed node registry defines versioned ports, cardinality, JSON Schema parameters, execution semantics, capability requirements, and resource estimates. See [the typed graph contract](typed-graph.md).

Version 1 rejects graph cycles. Temporal feedback must be represented explicitly by stateful/delay semantics in a later format revision rather than by implicit cyclic evaluation.

## Time model

Time is represented using integer ticks relative to a rational project timebase. Floating-point seconds are not part of the canonical project representation. This avoids accumulated rounding drift and makes frame/sample boundaries explicit.

## Determinism

The same project, input assets, engine version, backend versions, and execution settings should produce equivalent results. Bitwise determinism is a stronger optional property and may not be achievable across all GPU drivers and codec implementations. Any nondeterministic operation must declare that property.

## Performance principles

- Prefer zero-copy or bounded-copy data paths where ownership permits.
- Parallelize independent graph regions while preserving declared ordering constraints.
- Use incremental invalidation based on node inputs and parameters.
- Separate CPU scheduling from backend execution.
- Measure end-to-end throughput, latency, memory use, and quality before selecting specialized dependencies.

## Compatibility

Project format versioning is independent of executable versioning. Readers must reject unsupported major format versions with machine-readable errors. Additive fields require an explicit compatibility policy; version 1 currently rejects unknown fields to prevent silent semantic loss.
