//! Scenario A runnable example: basic incremental evaluation, planning, and historical reuse.
//!
//! Run with:
//! `cargo run --example basic_incremental`

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokeiflow::{ComputationDefinition, Engine, GraphBuilder, NodeBuilder, SemanticVersion};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let c_runs = Arc::new(AtomicUsize::new(0));
    let d_runs = Arc::new(AtomicUsize::new(0));
    let e_runs = Arc::new(AtomicUsize::new(0));

    let mut builder = GraphBuilder::new();
    let in_a = builder.add_input_with_value("A", 5_i64)?;
    let in_b = builder.add_input_with_value("B", 10_i64)?;

    let c_cnt = Arc::clone(&c_runs);
    builder.register_computation(
        ComputationDefinition::builder::<i64>("double", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(move |inv| {
                c_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 2)
            })?,
    );

    let d_cnt = Arc::clone(&d_runs);
    builder.register_computation(
        ComputationDefinition::builder::<i64>("add_five", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(move |inv| {
                d_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? + 5)
            })?,
    );

    let e_cnt = Arc::clone(&e_runs);
    builder.register_computation(
        ComputationDefinition::builder::<i64>("sum", SemanticVersion::new(1, 0, 0))
            .input::<i64>("lhs")
            .input::<i64>("rhs")
            .build(move |inv| {
                e_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("lhs")? + *inv.get::<i64>("rhs")?)
            })?,
    );

    let node_c =
        builder.add_typed_node::<i64>(NodeBuilder::new("C", "double").bind_ref("x", &in_a));
    let node_d =
        builder.add_typed_node::<i64>(NodeBuilder::new("D", "add_five").bind_ref("x", &in_b));
    let node_e = builder.add_typed_node::<i64>(
        NodeBuilder::new("E", "sum")
            .bind_ref("lhs", &node_c)
            .bind_ref("rhs", &node_d),
    );

    let mut engine = Engine::new(builder.build()?);

    // Side-effect-free planning before any execution:
    let cold_plan = engine.plan("E")?;
    println!(
        "Cold plan: outcome={:?}, execute={:?}, deferred={:?}",
        cold_plan.outcome,
        cold_plan.executable_nodes(),
        cold_plan.deferred_nodes()
    );

    let step1 = engine.evaluate_typed(&node_e)?;
    println!(
        "Step 1 (A=5, B=10): E={} | executed={} reused={} | calls(C={}, D={}, E={})",
        step1.value,
        step1.explanation.executed_count,
        step1.explanation.reused_count,
        c_runs.load(Ordering::SeqCst),
        d_runs.load(Ordering::SeqCst),
        e_runs.load(Ordering::SeqCst),
    );

    engine.set_typed_input(&in_a, 7)?;
    let step2 = engine.evaluate_typed(&node_e)?;
    println!(
        "Step 2 (A=7, B=10): E={} | executed={} reused={} | calls(C={}, D={}, E={})",
        step2.value,
        step2.explanation.executed_count,
        step2.explanation.reused_count,
        c_runs.load(Ordering::SeqCst),
        d_runs.load(Ordering::SeqCst),
        e_runs.load(Ordering::SeqCst),
    );

    engine.set_typed_input(&in_a, 5)?;
    let step3 = engine.evaluate_typed(&node_e)?;
    println!(
        "Step 3 (Undo A=5):  E={} | executed={} reused={} | calls(C={}, D={}, E={})",
        step3.value,
        step3.explanation.executed_count,
        step3.explanation.reused_count,
        c_runs.load(Ordering::SeqCst),
        d_runs.load(Ordering::SeqCst),
        e_runs.load(Ordering::SeqCst),
    );

    Ok(())
}
