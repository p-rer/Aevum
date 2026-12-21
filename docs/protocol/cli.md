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

- `aevum help`: machine-readable command descriptions and argument metadata.\n- `aevum version`: build and project-format metadata.
- `aevum schema`: JSON Schema for the current project document.
- `aevum validate <project.json>`: parse and semantically validate a project.

## Output discipline

- Machine-readable output is the default and only output format in protocol version 1.
- Do not write progress bars, ANSI decoration, or status messages to standard output.
- Stable error codes are API; human-readable messages are not.
- Protocol changes require an explicit protocol-version policy.
