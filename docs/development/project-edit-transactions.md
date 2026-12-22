# Project edit transactions

A project edit transaction is an ordered array of explicit mutations applied to a clone of one project document. The candidate is returned only when every operation succeeds and the final project passes `validate_project_with_registry` against the supplied node registry and capability map. A failed operation or final validation returns a structured error and never changes the input project.

## Creating a project

Create an empty document with `Project::new(id, timebase)`. The constructor sets the current `PROJECT_FORMAT_VERSION`, preserves the supplied ID and exact rational timebase, and initializes empty node, connection, and output arrays. It does not silently invent an ID or repair an invalid timebase; validation remains authoritative.

## Transaction envelope

```json
{
  "transaction_version": 1,
  "operations": [
    {
      "op": "add_node",
      "node": {
        "id": "source",
        "kind": "media.source",
        "definition_version": 1,
        "parameters": { "uri": "input.mov" }
      }
    },
    {
      "op": "add_node",
      "node": {
        "id": "transform",
        "kind": "image.transform",
        "definition_version": 1,
        "parameters": { "scale": 2.0 }
      }
    },
    {
      "op": "connect",
      "connection": {
        "from_node": "source",
        "from_port": "image",
        "to_node": "transform",
        "to_port": "image"
      }
    },
    {
      "op": "add_output",
      "output": {
        "id": "main",
        "node": "transform",
        "port": "image"
      }
    }
  ]
}
```

Operations execute in array order. Intermediate states may temporarily omit required inputs or contain outputs that are not yet connected; only the final candidate is validated. An operation can reference only entities that exist at the point where that operation executes. Port existence, type compatibility, cardinality, required-input coverage, and graph acyclicity are checked against the complete final candidate.

## Operation semantics

- `set_project_id` and `set_timebase` replace the corresponding project fields. Timebases remain exact rational values.
- `add_node` adds a complete node and rejects an existing node ID.
- `update_node_definition` changes a node's kind and definition version while preserving its node ID.
- `replace_node_parameters` replaces the entire parameter map. `set_node_parameter` inserts or replaces one named value. `remove_node_parameter` removes one existing key. No parameter coercion or schema-driven default insertion occurs.
- `connect` adds one exact connection and rejects a duplicate or missing endpoint node. `disconnect` removes one exact existing connection.
- `add_output` adds an output with a unique ID and an already existing target node. `update_output` changes its node and port while preserving its ID; its target node must already exist. `remove_output` removes one existing output.
- `remove_node` is rejected while any connection or graph output references that node. Callers must explicitly disconnect edges and remove or redirect outputs before removal. No cascading deletion occurs.

The transaction envelope requires `transaction_version: 1`; unsupported versions are rejected before any operation runs. `ProjectEditTransaction::new` sets the current version. The operation limit defaults to 256 and can be lowered or raised by the caller through `ProjectEditLimits`. Empty transactions are rejected.

Set/replace operations are idempotent when repeated with identical values. `add_node`, `connect`, and `add_output` reject duplicates rather than treating them as success. `disconnect`, `remove_node`, `remove_node_parameter`, and `remove_output` reject missing targets rather than silently succeeding. These rules make retries observable and prevent an agent from confusing a stale project snapshot with a successful mutation.

## Errors and validation

Operation-local errors contain a stable `code`, the zero-based `operation_index`, an optional project path, and a descriptive message. Examples include `node_id_conflict`, `node_not_found`, `connection_conflict`, `connection_not_found`, `node_still_referenced`, and `output_id_conflict`.

Final validation errors use `project_edit_validation_failed` and include every `ValidationIssue` from the authoritative validator, including its stable code and project path. These issues cover unsupported project versions, invalid rational timebases, node definition/version lookup, parameter schemas, capabilities, port compatibility, cardinality, required inputs, graph outputs, and cycles.

A final-validation error has no single operation index because the invalid state can result from interactions among multiple operations. The original project remains unchanged in all failure cases.

`ProjectEditOperation`, `ProjectEditTransaction`, `ProjectEditError`, `ValidationIssue`, and `ValidationReport` expose JSON Schema through `schemars`, so a transport can publish both request and error contracts without re-declaring them.

## Deliberate non-behavior

The edit API does not generate identifiers, rename nodes or outputs, infer node kinds, insert adapters, convert port types, remap ports, cascade deletion, round time values, or execute media. It mutates only the typed project document. Planning and execution remain separate operations.
