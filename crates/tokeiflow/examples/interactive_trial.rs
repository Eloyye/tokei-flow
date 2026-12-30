//! Standalone Rust M3 interactive coordinator walkthrough (RFC 0001 §2 worked edit).
//!
//! Demonstrates shared freshness, publication, provisional previews, bounce isolation,
//! strict exports, undo recovery, and clean verification across ball flights and
//! automatic events with zero Python or host dependencies.
//!
//! Run with:
//! `cargo run --example interactive_trial`

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokeiflow::{
    ComputationDefinition, Coordinator, CoordinatorConfig, ExecutionPolicy, GraphBuilder,
    InputState, NodeBuilder, NodePolicy, PreviewRule, ReadMode, Scope, SemanticVersion,
    SupersessionPolicy,
};

fn build_demo_coordinator(
    flight_runs: &Arc<AtomicUsize>,
    event_runs: &Arc<AtomicUsize>,
) -> Result<Coordinator, Box<dyn std::error::Error>> {
    let fc = Arc::clone(flight_runs);
    let ec = Arc::clone(event_runs);

    let mut b = GraphBuilder::with_workspace("demo-match");
    b.add_input_with_value("ball_path", 100_i64)?;
    b.add_input_with_value("mapping", 10_i64)?;
    b.add_input_with_value("recorded_shots", 11_i64)?;
    b.add_input_with_value("repeated_frames", 2_i64)?;
    b.add_input_with_value("players", 7_i64)?;

    b.register_computation(
        ComputationDefinition::builder::<i64>("ball_flight", SemanticVersion::new(1, 0, 0))
            .input::<i64>("ball_path")
            .input::<i64>("mapping")
            .input::<i64>("recorded_shots")
            .optional_input::<i64>("players")
            .build(move |inv| {
                fc.fetch_add(1, Ordering::SeqCst);
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("ball_path")?
                    + *inv.get::<i64>("mapping")?
                    + *inv.get::<i64>("recorded_shots")? * 100
                    + p)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("automatic_events", SemanticVersion::new(1, 0, 0))
            .input::<i64>("ball_path")
            .input::<i64>("repeated_frames")
            .optional_input::<i64>("players")
            .build(move |inv| {
                ec.fetch_add(1, Ordering::SeqCst);
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("ball_path")? + *inv.get::<i64>("repeated_frames")? * 1000 + p)
            })?,
    );
    b.add_node(
        NodeBuilder::new("seg145/flight", "ball_flight")
            .selection("segment:145")
            .scope(Scope::keyed("segment", "145")?)
            .bind("ball_path", "ball_path")
            .bind("mapping", "mapping")
            .bind("recorded_shots", "recorded_shots")
            .bind("players", "players"),
    );
    b.add_node(
        NodeBuilder::new("seg145/events", "automatic_events")
            .selection("segment:145")
            .scope(Scope::keyed("segment", "145")?)
            .bind("ball_path", "ball_path")
            .bind("repeated_frames", "repeated_frames")
            .bind("players", "players"),
    );

    let policy = NodePolicy::new()
        .execution(ExecutionPolicy::OnDemand)
        .supersession(SupersessionPolicy::CompleteForReuse)
        .preview(PreviewRule::for_ports(["players"]));
    let config = CoordinatorConfig::new()
        .node_policy("seg145/flight", policy.clone())
        .node_policy("seg145/events", policy);
    Ok(Coordinator::with_config(b.build()?, config)?)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let flight_runs = Arc::new(AtomicUsize::new(0));
    let event_runs = Arc::new(AtomicUsize::new(0));
    let coord = build_demo_coordinator(&flight_runs, &event_runs)?;

    let f1 = coord.request("seg145/flight", ReadMode::Strict)?;
    let e1 = coord.request("seg145/events", ReadMode::Strict)?;
    println!(
        "1. Current (P7, S11):  flight={:?} ({:?})  events={:?} ({:?})",
        f1.value_as::<i64>(),
        f1.freshness,
        e1.value_as::<i64>(),
        e1.freshness
    );

    // Hold P8 pending and correct bounce to S12.
    coord.set_input_state("players", InputState::pending(Some("P8")))?;
    coord.set_input("recorded_shots", 12_i64)?;
    let p1 = coord.request("seg145/flight", ReadMode::Preview)?;
    let p2 = coord.request("seg145/flight", ReadMode::Preview)?;
    let strict_export = coord.status("seg145/flight", ReadMode::Strict)?;
    println!(
        "2. Preview (P7 + S12): flight={:?} ({:?}, 2nd reused={})  strict={:?}",
        p1.value_as::<i64>(),
        p1.freshness,
        p2.provisional.as_ref().is_some_and(|i| i.reused_preview),
        strict_export.freshness
    );

    // P9 completes -> current validated outputs.
    coord.set_input("players", 9_i64)?;
    let f_final = coord.request("seg145/flight", ReadMode::Strict)?;
    let e_final = coord.request("seg145/events", ReadMode::Strict)?;
    println!(
        "3. Final (P9, S12):    flight={:?} ({:?})  events={:?} ({:?})  clean_ok={}",
        f_final.value_as::<i64>(),
        f_final.freshness,
        e_final.value_as::<i64>(),
        e_final.freshness,
        coord.verify_clean("seg145/flight")?.matches
    );

    // Undo back to P7, S11 -> historical catalog reuse with 0 executions.
    let runs_before = flight_runs.load(Ordering::SeqCst) + event_runs.load(Ordering::SeqCst);
    coord.set_input("players", 7_i64)?;
    coord.set_input("recorded_shots", 11_i64)?;
    let f_undo = coord.request("seg145/flight", ReadMode::Strict)?;
    let e_undo = coord.request("seg145/events", ReadMode::Strict)?;
    let runs_after = flight_runs.load(Ordering::SeqCst) + event_runs.load(Ordering::SeqCst);
    println!(
        "4. Undo (P7, S11):     flight={:?} (gen={}, reused={})  events={:?} (reused={})  new_runs={}",
        f_undo.value_as::<i64>(),
        f_undo.generation,
        f_undo.reused,
        e_undo.value_as::<i64>(),
        e_undo.reused,
        runs_after - runs_before
    );

    coord.shutdown();
    Ok(())
}
