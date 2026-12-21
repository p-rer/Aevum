# CLI protocol

The CLI is a machine interface. Unless a command explicitly documents a streaming mode, standard output contains exactly one JSON document and no human-oriented progress text. Diagnostics intended for operators go to standard error.

## Response envelope

Commands return:

```json
{
  "protocol_version": 1,
  "ok": true,
  "result": {},
  "error": null
}
```

Failures use `ok: false`, `result: null`, and an error object containing a stable `code` and a descriptive `message`. Invalid command lines are also returned as JSON with the `invalid_invocation` code. Consumers must branch on `error.code`, not parse the message. The built-in human-oriented help and version flags are disabled; use the `help` and `version` subcommands.

## Exit codes

| Code | Meaning |
|---:|---|
| 0 | Command completed successfully |
| 1 | Command ran and the requested validation or operation failed |
| 2 | Input, parsing, or invocation failure |
| 3 | Execution/backend failure (reserved) |
| 4 | Cancelled (reserved) |

## Commands

- `aevum help`: machine-readable command descriptions and argument metadata.
- `aevum version`: build and project-format metadata.
- `aevum schema`: JSON Schema for the current project document.
- `aevum validate <project.json>`: parse and semantically validate a project.
- `aevum plan <project.json> --registry <registry.json> --capabilities <capabilities.json>`: validate and produce a deterministic plan.
- `aevum nodes list --registry <registry.json>`: enumerate registered node definitions.
- `aevum nodes inspect <kind> <version> --registry <registry.json>`: inspect one exact definition version.
- `aevum nodes schema`: emit the JSON Schema for a complete node definition and metadata contract.

## Node discovery

The registry is a JSON array of complete `NodeDefinition` objects. Every definition includes its authoritative parameter JSON Schema and a semantic metadata object with `metadata_version: 1`. Metadata documents the operation purpose and domain, every declared top-level parameter and port, examples, and known limitations. Registry definitions without metadata are rejected during deserialization and must be migrated; the runtime does not silently synthesize semantic descriptions. Registration also rejects incomplete metadata and examples that do not satisfy the parameter schema. `NodeDefinition.version` versions the executable operation contract; `metadata_version` versions the metadata schema independently. Version 1 metadata text is English-only and does not imply localization support.

`nodes list` supports the following conjunctive filters: `--query` (case-insensitive substring over kind, summary, description, and tags), `--domain`, `--tag`, `--capability`, `--input-type`, `--output-type`, `--execution` (`stateless` or `stateful`), `--state-scope`, `--has-temporal-window` (`true` or `false`), and `--capability-availability` (`available`, `unavailable`, or `unknown`). Port types use their lowercase identifiers; custom types use `custom:<namespaced-id>@<version>`. Availability filters other than `unknown` require `--capabilities`.

Both list and inspect responses include `capability_availability`. Without `--capabilities`, `known` is false and `available` is null; no capability availability is inferred. With a capability map, `available` is true only when every required capability meets its declared version. Optional capability gaps are reported but do not make the node unavailable. This is capability-map evaluation, not a claim that an executable backend kernel is installed or selected.

Missing exact definitions return `node_definition_not_found`. Invalid filter values return stable codes such as `invalid_port_type_filter`, `invalid_execution_filter`, and `invalid_state_scope_filter`.

## Output discipline

- Machine-readable output is the default and only output format in protocol version 1.
- Do not write progress bars, ANSI decoration, or status messages to standard output.
- Stable error codes are API; human-readable messages are not.
- Protocol changes require an explicit protocol-version policy.
