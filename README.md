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

## Initial technical direction

The initial implementation uses Rust for the core and CLI. Media codecs, GPU APIs, and other specialized components will be selected behind narrow interfaces based on capability, portability, licensing, and measured performance. The implementation will not assume that all media work must be written in Rust.

## Project status

Aevum is in its foundational stage. The first milestone establishes the project model, schema/versioning rules, validation, and a machine-readable CLI contract before substantial rendering functionality is added.

## Development

The repository is organized as a Rust workspace. See [CONTRIBUTING.md](CONTRIBUTING.md) for development rules and [docs/architecture/overview.md](docs/architecture/overview.md) for the initial architecture.

## License

Apache License 2.0. See [LICENSE](LICENSE).
