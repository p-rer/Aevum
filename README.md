# Aevum

Aevum is an AI-native, cross-platform video processing system. It treats editing as a deterministic, inspectable, machine-operable computation rather than as a sequence of human GUI interactions.

The project prioritizes **generality, capability, and efficiency**. It is not designed around direct human operation. Human-facing interfaces may be built independently, but the primary contract is a stable programmatic interface for agents and automation.

## Design objectives

- **Agent-native:** every operation has a structured input, structured output, explicit errors, and a documented contract.
- **General-purpose:** editing, compositing, motion graphics, audio, and 3D workflows should fit one extensible project and execution model.
- **Efficient:** native execution, parallel scheduling, incremental recomputation, bounded memory, and hardware acceleration where beneficial.
- **Reproducible:** project state and execution parameters are explicit; deterministic behavior is preferred and nondeterminism is documented.
- **Cross-platform:** first-class support for Windows, macOS, and Linux.
- **Composable:** a small stable core, explicit extension points, and adapters for specialized media backends.

## Initial implementation

The core and CLI are written in Rust. The current foundation provides a versioned project graph, a versioned typed node registry, JSON Schema parameter validation, capability checks, deterministic execution planning, a generated project JSON Schema, and a machine-readable CLI protocol. Media codecs, GPU APIs, and other specialized components will be selected behind narrow interfaces based on capability, portability, licensing, and measured performance. The implementation will not assume that all media work must be written in Rust.

## Quick start

Build the CLI:

```sh
cargo build --release
```

Discover the machine interface:

```sh
cargo run -- help
```

Inspect the machine-readable version response:

```sh
cargo run -- version
```

Emit the project JSON Schema:

```sh
cargo run -- schema
```

Validate the included example:

```sh
cargo run -- validate examples/minimal-project.json
```

Discover the available node operations and their semantic contracts:

```sh
cargo run -- nodes list --registry examples/registry.json --capabilities examples/capabilities.json
cargo run -- nodes inspect media.source 1 --registry examples/registry.json --capabilities examples/capabilities.json
```

The CLI writes one JSON response to standard output, including for invalid invocations. Exit codes are documented in [the CLI protocol](docs/protocol/cli.md).

## Project status

Aevum is in its foundational stage. The first milestone establishes the project model, typed node contracts, semantic validation, deterministic planning, and a machine-readable CLI contract before media execution backends are added. The current format is documented in [Project format v1](docs/project-format/v1.md).

## Architecture and contribution

The repository is organized as a Rust workspace. See [the architecture overview](docs/architecture/overview.md), the [typed graph contract](docs/architecture/typed-graph.md), and [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
