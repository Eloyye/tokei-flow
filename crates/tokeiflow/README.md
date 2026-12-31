# `tokeiflow`

Standalone, safe-Rust (`unsafe_code = "forbid"`) core library for [TokeiFlow](../../README.md) — an embeddable, incremental, and interactive computation engine.

This crate compiles and passes its test suite with zero Python dependencies, no database, and no async runtime requirement.

## Features

| Feature | Default | Description |
|---|---|---|
| `default` | Yes | Core DAG validation, BLAKE3 identity, synchronous `Engine`, interactive `Coordinator`, scheduling, temporal planning, external execution coordination, snapshots, and profiling |
| `serde` | No | `Serialize`/`Deserialize` support for structured identities, plans, explanations, snapshots, and profiles |
| `storage` | No | Enables `serde`, the `StorageAdapter` trait, durable `Storage` orchestration, and (on Unix) the local atomic file store and `FileJournal` |

## Quick Start

Add `tokeiflow` from a local checkout or git dependency (crates currently keep `publish = false` for `0.1.0`):

```rust
use tokeiflow::{
    ComputationDefinition, Engine, GraphBuilder, NodeBuilder, SemanticVersion,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut builder = GraphBuilder::new();
    let a = builder.add_input_with_value("A", 5_i64)?;
    let b = builder.add_input_with_value("B", 10_i64)?;

    builder.register_computation(
        ComputationDefinition::builder::<i64>("double", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
    );
    builder.register_computation(
        ComputationDefinition::builder::<i64>("add_five", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? + 5))?,
    );
    builder.register_computation(
        ComputationDefinition::builder::<i64>("sum", SemanticVersion::new(1, 0, 0))
            .input::<i64>("lhs")
            .input::<i64>("rhs")
            .build(|inv| Ok(*inv.get::<i64>("lhs")? + *inv.get::<i64>("rhs")?))?,
    );

    let c = builder.add_typed_node::<i64>(NodeBuilder::new("C", "double").bind_ref("x", &a));
    let d = builder.add_typed_node::<i64>(NodeBuilder::new("D", "add_five").bind_ref("x", &b));
    let e = builder.add_typed_node::<i64>(
        NodeBuilder::new("E", "sum")
            .bind_ref("lhs", &c)
            .bind_ref("rhs", &d),
    );

    let mut engine = Engine::new(builder.build()?);
    assert_eq!(engine.evaluate_typed(&e)?.value, 25);

    engine.set_typed_input(&a, 7)?;
    let updated = engine.evaluate_typed(&e)?;
    assert_eq!(updated.value, 29);
    assert_eq!(updated.explanation.executed_count, 2); // C and E; D reused

    engine.set_typed_input(&a, 5)?;
    let restored = engine.evaluate_typed(&e)?;
    assert_eq!(restored.value, 25);
    assert_eq!(restored.explanation.executed_count, 0); // Historical undo reuse
    Ok(())
}
```

## Testing, Examples & Benchmarks

Run from the workspace root (requires Rust 1.88+):

```sh
cargo test --locked -p tokeiflow --no-default-features
cargo test --locked -p tokeiflow --all-features
cargo doc --locked -p tokeiflow --no-deps --all-features --open

cargo run --locked --example basic_incremental
cargo run --locked --example video_pipeline
cargo run --locked --example interactive_trial
cargo run --locked --release --example temporal_trial
cargo run --locked --release --example scheduling_trial
cargo run --locked --release --all-features --example external_trial

cargo bench --locked --bench engine_benchmarks
```

## Documentation

- [Core Engine Architecture](../../docs/architecture/core-engine.md)
- [Interactive Coordinator & Previews](../../docs/guides/interactive-coordinator.md)
- [Durable Result Storage](../../docs/guides/persistence.md)
- [Temporal Planning & Assembly](../../docs/guides/temporal.md)
- [Advanced Interactive Scheduling](../../docs/guides/scheduling.md)
- [Authorized External Execution](../../docs/guides/external-execution.md)
- [Developer Tooling](../../docs/guides/tooling.md)

## License

Licensed under the [MIT License](../../LICENSE).
