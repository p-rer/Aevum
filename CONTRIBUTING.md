# Contributing

## Engineering principles

- Optimize for generality, capability, and efficiency without adding abstraction that has no concrete use.
- Keep the project model and execution semantics explicit. Avoid hidden defaults that change rendered meaning.
- Prefer small, reviewable pull requests with focused tests.
- Do not merge based only on CI. Review the complete diff and reason through behavior, invariants, and failure paths before treating CI as verification.
- Public machine interfaces require documented schemas, stable error codes, and compatibility tests.
- Performance claims require reproducible benchmarks and stated hardware/software conditions.

## Workflow

1. Create a focused branch from `main`.
2. Implement one coherent change and add tests for expected behavior and failure cases.
3. Run formatting, linting, and tests locally where possible.
4. Open a pull request with motivation, design, compatibility impact, and validation evidence.
5. Review the diff and test intent before merging.

## Rust checks

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## Scope discipline

Do not introduce codec, GPU, or media-framework dependencies until a concrete capability requires them and the licensing, portability, maintenance, and performance trade-offs have been evaluated.
