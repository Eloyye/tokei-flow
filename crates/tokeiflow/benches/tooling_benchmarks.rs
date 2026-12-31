//! M8 tooling cost: what profiling adds to normal work, and what a snapshot of a large graph
//! costs to capture and compare.

use std::hint::black_box;
use std::time::Instant;

use tokeiflow::{
    ComputationDefinition, Coordinator, DependencyGraph, Engine, GraphBuilder, NodeBuilder,
    ReadMode, SemanticVersion,
};

type BenchResult<T> = Result<T, Box<dyn std::error::Error>>;

const NODES: i64 = 1_000;

/// 100 inputs feeding a 10-deep lattice of 1,000 computations. `out` depends on all of it.
fn lattice() -> BenchResult<DependencyGraph> {
    let mut b = GraphBuilder::with_workspace("m8-bench");
    for column in 0..100_i64 {
        b.add_input_with_value(format!("n-1-{column}"), column)?;
    }
    b.register_computation(
        ComputationDefinition::builder::<i64>("mix", SemanticVersion::default())
            .input::<i64>("a")
            .input::<i64>("b")
            .build(|inv| {
                let mixed = inv.get::<i64>("a")?.wrapping_mul(31) ^ inv.get::<i64>("b")?;
                Ok(mixed.wrapping_add(*inv.param::<i64>("n")?))
            })?,
    );
    for n in 0..NODES {
        let (row, column) = (n / 100, n % 100);
        b.add_node(
            NodeBuilder::new(format!("n{row}-{column}"), "mix")
                .param("n", n)?
                .bind("a", format!("n{}-{column}", row - 1))
                .bind(
                    "b",
                    format!("n{}-{}", row - 1, (column + 1 + row * 7) % 100),
                ),
        );
    }
    Ok(b.build()?)
}

/// Milliseconds at the median and 95th percentile for each variant. The variants take turns, so
/// a slow moment on the machine affects all of them. `prepare` runs outside the timed part.
fn measure<T, const N: usize>(
    samples: usize,
    mut prepare: impl FnMut(usize) -> BenchResult<T>,
    mut run: impl FnMut(T) -> BenchResult<()>,
) -> BenchResult<[[f64; 2]; N]> {
    let mut times = [const { Vec::new() }; N];
    for round in 0..samples + samples / 10 {
        for (variant, times) in times.iter_mut().enumerate() {
            let state = prepare(variant)?;
            let start = Instant::now();
            run(state)?;
            // The first tenth is warm-up.
            if round >= samples / 10 {
                times.push(start.elapsed().as_secs_f64() * 1e3);
            }
        }
    }
    Ok(times.map(|mut times| {
        times.sort_by(f64::total_cmp);
        [times[samples / 2], times[samples * 95 / 100]]
    }))
}

fn row(name: &str, [p50, p95]: [f64; 2]) {
    println!("| {name} | {p50:.3} ms | {p95:.3} ms |");
}

fn main() -> BenchResult<()> {
    let graph = lattice()?;
    let targets: Vec<_> = (0..100).map(|column| format!("n9-{column}")).collect();
    println!("| Operation | p50 | p95 |\n|---|---:|---:|");

    let [off, on] = measure(
        60,
        |variant| {
            let mut engine = Engine::new(graph.clone());
            if variant == 1 {
                engine.start_profiling();
            }
            Ok(engine)
        },
        |mut engine| {
            for target in &targets {
                black_box(engine.evaluate(target.as_str())?);
            }
            Ok(())
        },
    )?;
    row(&format!("Engine, {NODES} runs, profiling off"), off);
    row(&format!("Engine, {NODES} runs, profiling on"), on);
    let [off, on] = measure(
        40,
        |variant| {
            let coord = Coordinator::new(graph.clone())?;
            if variant == 1 {
                coord.start_profiling();
            }
            Ok(coord)
        },
        |coord| {
            black_box(coord.request("n9-0", ReadMode::Strict)?);
            Ok(())
        },
    )?;
    row("Coordinator, one request, profiling off", off);
    row("Coordinator, one request, profiling on", on);

    let mut engine = Engine::new(graph);
    for target in &targets {
        engine.evaluate(target.as_str())?;
    }
    let before = engine.capture_snapshot("before")?;
    engine.set_input("n-1-0", -1_i64)?;
    for target in &targets {
        engine.evaluate(target.as_str())?;
    }
    let after = engine.capture_snapshot("after")?;
    let [capture] = measure(
        200,
        |_| Ok(()),
        |()| {
            black_box(engine.capture_snapshot("capture")?);
            Ok(())
        },
    )?;
    row("Capture a snapshot of 1,100 nodes", capture);
    let [compare] = measure(
        200,
        |_| Ok(()),
        |()| {
            black_box(before.compare(&after));
            Ok(())
        },
    )?;
    row("Compare two of them", compare);
    Ok(())
}
