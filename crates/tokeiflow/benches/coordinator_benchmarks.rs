//! Reproducible M3 interactive coordinator benchmark suite.
//!
//! Validates the M3 performance budget hypothesis from `docs/verification/strategy.md`:
//! - In-memory status or preview during blocked work: p95 <= 50 ms
//! - 24-segment repeated pending preview reads (comparison against M0 finding)
//! - 50-way concurrent compatible request coalescing

use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use tokeiflow::{
    Catalog, ComputationDefinition, Coordinator, CoordinatorConfig, ExecutionPolicy, GraphBuilder,
    InputState, ManualClock, ManualExecutor, NodeBuilder, NodePolicy, PreviewRule, ReadMode, Scope,
    SemanticVersion,
};

const WARMUP_ITERS: usize = 10;
const MEASURED_ITERS: usize = 200;

struct BenchRow {
    name: &'static str,
    executions_per_iter: usize,
    p50_us: f64,
    p95_us: f64,
    max_us: f64,
}

fn measure<F: FnMut()>(
    name: &'static str,
    counter: Option<&Arc<AtomicUsize>>,
    mut f: F,
) -> BenchRow {
    for _ in 0..WARMUP_ITERS {
        f();
    }
    if let Some(c) = counter {
        c.store(0, Ordering::SeqCst);
    }
    let mut samples = Vec::with_capacity(MEASURED_ITERS);
    for _ in 0..MEASURED_ITERS {
        let start = Instant::now();
        f();
        samples.push(start.elapsed().as_nanos());
    }
    let execs = counter.map_or(0, |c| c.load(Ordering::SeqCst) / MEASURED_ITERS);
    samples.sort_unstable();
    let to_us = |ns: u128| {
        #[allow(clippy::cast_precision_loss)]
        {
            ns as f64 / 1_000.0
        }
    };
    BenchRow {
        name,
        executions_per_iter: execs,
        p50_us: to_us(samples[(MEASURED_ITERS / 2) - 1]),
        p95_us: to_us(samples[((MEASURED_ITERS * 95) / 100) - 1]),
        max_us: to_us(samples[MEASURED_ITERS - 1]),
    }
}

fn build_multi_segment_coordinator(
    segments: usize,
    counter: &Arc<AtomicUsize>,
) -> Result<(Coordinator, Arc<ManualExecutor>), Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::with_workspace("m3-bench");
    b.add_input_with_value("players", 7_i64)?;
    b.add_input_with_value("mapping", 10_i64)?;

    let c1 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("ball_flight", SemanticVersion::new(1, 0, 0))
            .input::<i64>("path")
            .input::<i64>("mapping")
            .input::<i64>("shots")
            .optional_input::<i64>("players")
            .build(move |inv| {
                c1.fetch_add(1, Ordering::SeqCst);
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("path")?
                    + *inv.get::<i64>("mapping")?
                    + *inv.get::<i64>("shots")? * 100
                    + p)
            })?,
    );
    let c2 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("auto_events", SemanticVersion::new(1, 0, 0))
            .input::<i64>("path")
            .input::<i64>("repeated")
            .optional_input::<i64>("players")
            .build(move |inv| {
                c2.fetch_add(1, Ordering::SeqCst);
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("path")? + *inv.get::<i64>("repeated")? * 1000 + p)
            })?,
    );

    let mut config = CoordinatorConfig::new().max_preview_entries(segments * 2 + 16);
    let policy = NodePolicy::new()
        .execution(ExecutionPolicy::OnDemand)
        .preview(PreviewRule::for_ports(["players"]));

    for i in 0..segments {
        let p_in = format!("path_{i}");
        let s_in = format!("shots_{i}");
        let r_in = format!("rep_{i}");
        let f_id = format!("flight_{i}");
        let e_id = format!("events_{i}");
        b.add_input_with_value(p_in.clone(), 100 + i64::try_from(i).unwrap_or(0))?;
        b.add_input_with_value(s_in.clone(), 11_i64)?;
        b.add_input_with_value(r_in.clone(), 2_i64)?;
        b.add_node(
            NodeBuilder::new(f_id.clone(), "ball_flight")
                .selection(format!("seg:{i}"))
                .scope(Scope::keyed("segment", i.to_string())?)
                .bind("path", p_in.clone())
                .bind("mapping", "mapping")
                .bind("shots", s_in)
                .bind("players", "players"),
        );
        b.add_node(
            NodeBuilder::new(e_id.clone(), "auto_events")
                .selection(format!("seg:{i}"))
                .scope(Scope::keyed("segment", i.to_string())?)
                .bind("path", p_in)
                .bind("repeated", r_in)
                .bind("players", "players"),
        );
        config = config
            .node_policy(f_id, policy.clone())
            .node_policy(e_id, policy.clone());
    }

    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        config,
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;
    // Prime current state across all segments.
    for i in 0..segments {
        let rf = coord.request_async(format!("flight_{i}"), ReadMode::Strict)?;
        let re = coord.request_async(format!("events_{i}"), ReadMode::Strict)?;
        exec.run_all();
        let _ = rf.wait()?;
        let _ = re.wait()?;
    }
    Ok((coord, exec))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut rows = Vec::new();

    // 1. Single-segment strict status & warm preview while player solve is blocked/pending.
    let counter1 = Arc::new(AtomicUsize::new(0));
    let (coord1, exec1) = build_multi_segment_coordinator(1, &counter1)?;
    coord1.set_input_state("players", InputState::pending(Some("P8")))?;
    let prime_p = coord1.request_async("flight_0", ReadMode::Preview)?;
    exec1.run_all();
    let _ = prime_p.wait()?;

    rows.push(measure("status_strict_during_blocked_1seg", None, || {
        let _ = black_box(coord1.status("flight_0", ReadMode::Strict));
    }));
    rows.push(measure(
        "preview_warm_during_blocked_1seg",
        Some(&counter1),
        || {
            let _ = black_box(coord1.request("flight_0", ReadMode::Preview));
        },
    ));

    // 2. 24-segment repeated pending preview sweep (M0 §2 24-segment working-set scenario).
    let counter24 = Arc::new(AtomicUsize::new(0));
    let (coord24, exec24) = build_multi_segment_coordinator(24, &counter24)?;
    coord24.set_input_state("players", InputState::pending(Some("P8")))?;
    for i in 0..24 {
        let rf = coord24.request_async(format!("flight_{i}"), ReadMode::Preview)?;
        let re = coord24.request_async(format!("events_{i}"), ReadMode::Preview)?;
        exec24.run_all();
        let _ = rf.wait()?;
        let _ = re.wait()?;
    }
    rows.push(measure(
        "preview_warm_sweep_24seg_both_stages",
        Some(&counter24),
        || {
            for i in 0..24 {
                let _ = black_box(coord24.request(format!("flight_{i}"), ReadMode::Preview));
                let _ = black_box(coord24.request(format!("events_{i}"), ReadMode::Preview));
            }
        },
    ));

    // 3. Single bounce edit + preview recompute while player solve is held pending.
    let mut shot_val = 12_i64;
    rows.push(measure(
        "bounce_edit_and_preview_1seg",
        Some(&counter1),
        || {
            shot_val = if shot_val == 12 { 13 } else { 12 };
            let _ = coord1.set_input("shots_0", shot_val);
            if let Ok(req) = coord1.request_async("flight_0", ReadMode::Preview) {
                exec1.run_all();
                let _ = black_box(req.wait());
            }
        },
    ));

    // 4. 50-way compatible request coalescing (1 worker run for 50 requests).
    let counter50 = Arc::new(AtomicUsize::new(0));
    let (coord50, exec50) = build_multi_segment_coordinator(1, &counter50)?;
    let mut seq = 100_i64;
    rows.push(measure(
        "coalesce_50_compatible_requests",
        Some(&counter50),
        || {
            seq += 1;
            let _ = coord50.set_input("shots_0", seq);
            let mut handles = Vec::with_capacity(50);
            for _ in 0..50 {
                if let Ok(h) = coord50.request_async("flight_0", ReadMode::Strict) {
                    handles.push(h);
                }
            }
            exec50.run_all();
            for h in handles {
                let _ = black_box(h.wait());
            }
        },
    ));

    println!("| Workload | Execs/iter | p50 (µs) | p95 (µs) | Max (µs) |");
    println!("|---|---:|---:|---:|---:|");
    for r in rows {
        println!(
            "| `{}` | {} | {:.2} | {:.2} | {:.2} |",
            r.name, r.executions_per_iter, r.p50_us, r.p95_us, r.max_us
        );
    }

    Ok(())
}
