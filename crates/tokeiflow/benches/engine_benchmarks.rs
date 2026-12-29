//! Reproducible M1 benchmark suite following `docs/verification/strategy.md#measurement-protocol`.
//!
//! Protocol:
//! - Deterministic seeded fixtures (no randomness, no external media, no network).
//! - Release build (`cargo bench --bench engine_benchmarks`).
//! - 10 warm-up iterations + 200 measured iterations per workload.
//! - Reports workload dimensions, execution counts, p50 (median), p95, min, max,
//!   and process peak RSS (`VmHWM` on Linux).

use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use tokeiflow::{
    ComputationDefinition, DependencyGraph, Engine, GraphBuilder, NodeBuilder, Scope,
    SemanticVersion,
};

const WARMUP_ITERS: usize = 10;
const MEASURED_ITERS: usize = 200;

struct BenchResult {
    name: &'static str,
    nodes: usize,
    edges: usize,
    executions_per_iter: usize,
    p50_ns: u128,
    p95_ns: u128,
    min_ns: u128,
    max_ns: u128,
}

fn measure<F>(
    name: &'static str,
    nodes: usize,
    edges: usize,
    counter: Option<&Arc<AtomicUsize>>,
    mut f: F,
) -> BenchResult
where
    F: FnMut(),
{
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

    let executions_per_iter = counter.map_or(0, |c| c.load(Ordering::SeqCst) / MEASURED_ITERS);
    samples.sort_unstable();
    // Exact 50th and 95th percentile indices over 200 sorted samples (0-indexed).
    let p50_ns = samples[(MEASURED_ITERS / 2) - 1];
    let p95_ns = samples[((MEASURED_ITERS * 95) / 100) - 1];
    let min_ns = samples[0];
    let max_ns = samples[MEASURED_ITERS - 1];

    BenchResult {
        name,
        nodes,
        edges,
        executions_per_iter,
        p50_ns,
        p95_ns,
        min_ns,
        max_ns,
    }
}

fn register_video_bench_defs(
    b: &mut GraphBuilder,
    counter: &Arc<AtomicUsize>,
) -> Result<(), Box<dyn std::error::Error>> {
    let c1 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("raw_detections", SemanticVersion::new(1, 0, 0))
            .input::<String>("video")
            .input::<String>("model")
            .build(move |inv| {
                c1.fetch_add(1, Ordering::SeqCst);
                let v = i64::try_from(inv.get::<String>("video")?.len()).unwrap_or(0);
                let m = i64::try_from(inv.get::<String>("model")?.len()).unwrap_or(0);
                Ok(v * 10 + m)
            })?,
    );

    let c2 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("court_cal", SemanticVersion::new(1, 0, 0))
            .input::<i64>("landmarks")
            .build(move |inv| {
                c2.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("landmarks")? / 2)
            })?,
    );

    let c3 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("player_track", SemanticVersion::new(1, 0, 0))
            .input::<i64>("raw")
            .input::<i64>("cal")
            .input::<i64>("anchors")
            .build(move |inv| {
                c3.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("raw")?
                    + *inv.get::<i64>("cal")? * 3
                    + *inv.get::<i64>("anchors")? * 5)
            })?,
    );

    let c4 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("ball_path", SemanticVersion::new(1, 0, 0))
            .input::<i64>("candidates")
            .input::<i64>("cal")
            .input::<String>("model")
            .build(move |inv| {
                c4.fetch_add(1, Ordering::SeqCst);
                let m = i64::try_from(inv.get::<String>("model")?.len()).unwrap_or(0);
                Ok(*inv.get::<i64>("candidates")? + *inv.get::<i64>("cal")? * 10 + m)
            })?,
    );

    let c5 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("ball_flight", SemanticVersion::new(1, 0, 0))
            .input::<i64>("path")
            .input::<i64>("cal")
            .input::<i64>("shots")
            .optional_input::<i64>("players")
            .build(move |inv| {
                c5.fetch_add(1, Ordering::SeqCst);
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("path")?
                    + *inv.get::<i64>("cal")?
                    + *inv.get::<i64>("shots")? * 100
                    + p)
            })?,
    );

    let c6 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("auto_events", SemanticVersion::new(1, 0, 0))
            .input::<i64>("path")
            .input::<i64>("repeats")
            .optional_input::<i64>("players")
            .input::<String>("model")
            .build(move |inv| {
                c6.fetch_add(1, Ordering::SeqCst);
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                let m = i64::try_from(inv.get::<String>("model")?.len()).unwrap_or(0);
                Ok(*inv.get::<i64>("path")? + *inv.get::<i64>("repeats")? * 1000 + p + m)
            })?,
    );

    Ok(())
}

/// Build a synthetic N-segment video analysis graph (8 stages/inputs per segment + shared globals).
fn build_video_graph(
    segments: usize,
    counter: &Arc<AtomicUsize>,
) -> Result<DependencyGraph, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::with_workspace("bench-match");

    b.add_input_with_value("video", "cam_main_v1".to_owned())?;
    b.add_input_with_value("det_model", "pose_v2".to_owned())?;
    b.add_input_with_value("landmarks", 20_i64)?;
    b.add_input_with_value("ball_model", "ball_v1".to_owned())?;
    b.add_input_with_value("event_model", "evt_v1".to_owned())?;

    register_video_bench_defs(&mut b, counter)?;

    b.add_node(
        NodeBuilder::new("raw_detections", "raw_detections")
            .scope(Scope::Global)
            .bind("video", "video")
            .bind("model", "det_model"),
    );
    b.add_node(
        NodeBuilder::new("court_cal", "court_cal")
            .scope(Scope::Global)
            .bind("landmarks", "landmarks"),
    );
    b.add_input_with_value("match_anchors", 10_i64)?;
    b.add_node(
        NodeBuilder::new("player_track", "player_track")
            .scope(Scope::Global)
            .bind("raw", "raw_detections")
            .bind("cal", "court_cal")
            .bind("anchors", "match_anchors"),
    );

    for i in 0..segments {
        let seg = format!("seg{i}");
        b.add_input_with_value(
            format!("{seg}/candidates"),
            100_i64 + i64::try_from(i).unwrap_or(0),
        )?;
        b.add_input_with_value(format!("{seg}/shots"), 1_i64)?;
        b.add_input_with_value(format!("{seg}/repeats"), 0_i64)?;

        b.add_node(
            NodeBuilder::new(format!("{seg}/ball_path"), "ball_path")
                .selection(seg.clone())
                .scope(Scope::keyed("segment", &seg)?)
                .bind("candidates", format!("{seg}/candidates"))
                .bind("cal", "court_cal")
                .bind("model", "ball_model"),
        );
        b.add_node(
            NodeBuilder::new(format!("{seg}/flight"), "ball_flight")
                .selection(seg.clone())
                .scope(Scope::keyed("segment", &seg)?)
                .bind("path", format!("{seg}/ball_path"))
                .bind("cal", "court_cal")
                .bind("shots", format!("{seg}/shots"))
                .bind("players", "player_track"),
        );
        b.add_node(
            NodeBuilder::new(format!("{seg}/events"), "auto_events")
                .selection(seg.clone())
                .scope(Scope::keyed("segment", &seg)?)
                .bind("path", format!("{seg}/ball_path"))
                .bind("repeats", format!("{seg}/repeats"))
                .bind("players", "player_track")
                .bind("model", "event_model"),
        );
    }

    Ok(b.build()?)
}

/// Build a diamond/fan-out graph with 1 shared expensive node feeding `fanout` consumers and 1 join.
fn build_shared_fanout_graph(
    fanout: usize,
    counter: &Arc<AtomicUsize>,
) -> Result<DependencyGraph, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::with_workspace("bench-diamond");
    b.add_input_with_value("root", 7_i64)?;

    let c1 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("shared_op", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(move |inv| {
                c1.fetch_add(1, Ordering::SeqCst);
                let x = *inv.get::<i64>("x")?;
                Ok(x * x + 1)
            })?,
    );
    let c2 = Arc::clone(counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("branch_op", SemanticVersion::new(1, 0, 0))
            .input::<i64>("s")
            .build(move |inv| {
                c2.fetch_add(1, Ordering::SeqCst);
                let k = *inv.param::<i64>("k")?;
                Ok(*inv.get::<i64>("s")? + k)
            })?,
    );

    let mut join_builder =
        ComputationDefinition::builder::<i64>("join_all", SemanticVersion::new(1, 0, 0));
    for i in 0..fanout {
        join_builder = join_builder.input::<i64>(format!("p{i}"));
    }
    let c3 = Arc::clone(counter);
    b.register_computation(join_builder.build(move |inv| {
        c3.fetch_add(1, Ordering::SeqCst);
        let mut total = 0_i64;
        for i in 0..fanout {
            total += *inv.get::<i64>(&format!("p{i}"))?;
        }
        Ok(total)
    })?);

    b.add_node(NodeBuilder::new("shared", "shared_op").bind("x", "root"));
    let mut join_node = NodeBuilder::new("join", "join_all");
    for i in 0..fanout {
        let name = format!("branch_{i}");
        b.add_node(
            NodeBuilder::new(name.as_str(), "branch_op")
                .param("k", i64::try_from(i).unwrap_or(0))?
                .bind("s", "shared"),
        );
        join_node = join_node.bind(format!("p{i}"), name);
    }
    b.add_node(join_node);

    Ok(b.build()?)
}

fn read_peak_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let num = rest.split_whitespace().next()?;
            return num.parse().ok();
        }
    }
    None
}

#[allow(clippy::too_many_lines)]
fn run_benchmarks() -> Result<(), Box<dyn std::error::Error>> {
    let counter = Arc::new(AtomicUsize::new(0));
    let mut results = Vec::new();

    // 1. Graph construction (1, 32, 300 segments)
    let g1 = build_video_graph(1, &counter)?;
    results.push(measure(
        "graph_build_1seg",
        g1.node_count(),
        g1.edge_count(),
        None,
        || {
            let g = build_video_graph(1, &counter);
            let _ = black_box(g);
        },
    ));

    let g32 = build_video_graph(32, &counter)?;
    results.push(measure(
        "graph_build_32seg",
        g32.node_count(),
        g32.edge_count(),
        None,
        || {
            let g = build_video_graph(32, &counter);
            let _ = black_box(g);
        },
    ));

    let g300 = build_video_graph(300, &counter)?;
    results.push(measure(
        "graph_build_300seg",
        g300.node_count(),
        g300.edge_count(),
        None,
        || {
            let g = build_video_graph(300, &counter);
            let _ = black_box(g);
        },
    ));

    // 2. Cold evaluation (1 segment: flight + events)
    results.push(measure(
        "cold_eval_1seg_pair",
        g1.node_count(),
        g1.edge_count(),
        Some(&counter),
        || {
            let mut eng = Engine::new(g1.clone());
            let _ = black_box(eng.evaluate("seg0/flight"));
            let _ = black_box(eng.evaluate("seg0/events"));
        },
    ));

    // 3. Warm evaluation (1 segment: flight + events)
    let mut eng1 = Engine::new(g1.clone());
    let _ = eng1.evaluate("seg0/flight")?;
    let _ = eng1.evaluate("seg0/events")?;
    results.push(measure(
        "warm_eval_1seg_pair",
        g1.node_count(),
        g1.edge_count(),
        Some(&counter),
        || {
            let _ = black_box(eng1.evaluate("seg0/flight"));
            let _ = black_box(eng1.evaluate("seg0/events"));
        },
    ));

    // 4. Planning without execution (warm + dirty deferred)
    results.push(measure(
        "plan_warm_1seg_pair",
        g1.node_count(),
        g1.edge_count(),
        Some(&counter),
        || {
            let _ = black_box(eng1.plan("seg0/flight"));
            let _ = black_box(eng1.plan("seg0/events"));
        },
    ));
    let _ = eng1.set_input("landmarks", 40_i64)?;
    results.push(measure(
        "plan_dirty_deferred_1seg",
        g1.node_count(),
        g1.edge_count(),
        Some(&counter),
        || {
            let _ = black_box(eng1.plan("seg0/flight"));
            let _ = black_box(eng1.plan("seg0/events"));
        },
    ));
    let _ = eng1.set_input("landmarks", 20_i64)?;
    let _ = eng1.evaluate("seg0/flight")?;

    // 5. Single-input invalidation (unique shot edit -> flight recomputes, events reused)
    let mut shot_val = 100_i64;
    results.push(measure(
        "single_input_invalidation_1seg",
        g1.node_count(),
        g1.edge_count(),
        Some(&counter),
        || {
            shot_val += 1;
            let _ = eng1.set_input("seg0/shots", shot_val);
            let _ = black_box(eng1.evaluate("seg0/flight"));
            let _ = black_box(eng1.evaluate("seg0/events"));
        },
    ));

    // 6. Historical reuse (undo/redo alternating between two previously evaluated shots)
    let _ = eng1.set_input("seg0/shots", 1_i64)?;
    let _ = eng1.evaluate("seg0/flight")?;
    let _ = eng1.set_input("seg0/shots", 2_i64)?;
    let _ = eng1.evaluate("seg0/flight")?;
    let mut toggle = false;
    results.push(measure(
        "historical_reuse_undo_1seg",
        g1.node_count(),
        g1.edge_count(),
        Some(&counter),
        || {
            toggle = !toggle;
            let _ = eng1.set_input("seg0/shots", if toggle { 1_i64 } else { 2_i64 });
            let _ = black_box(eng1.evaluate("seg0/flight"));
        },
    ));

    // 7. Change pruning (equivalent landmark edits producing identical court_cal)
    let mut cal_eng = Engine::new(g1.clone());
    let _ = cal_eng.evaluate("seg0/flight")?;
    let mut cal_step = 0_i64;
    results.push(measure(
        "change_pruning_equiv_geometry_1seg",
        g1.node_count(),
        g1.edge_count(),
        Some(&counter),
        || {
            // Invalidate court_cal only so court_cal executes each iteration with equal output 10,
            // proving downstream pruning skips player_track, ball_path, and flight!
            let _ = cal_eng.invalidate_node("court_cal");
            cal_step = 1 - cal_step;
            let _ = cal_eng.set_input("landmarks", 20_i64 + cal_step);
            let _ = black_box(cal_eng.evaluate("seg0/flight"));
        },
    ));

    // 8. Shared dependencies (1 shared upstream -> 16 branches -> 1 join)
    let g_diamond = build_shared_fanout_graph(16, &counter)?;
    let mut d_eng = Engine::new(g_diamond.clone());
    let mut d_val = 10_i64;
    results.push(measure(
        "shared_diamond_16way_invalidate",
        g_diamond.node_count(),
        g_diamond.edge_count(),
        Some(&counter),
        || {
            d_val += 1;
            let _ = d_eng.set_input("root", d_val);
            let _ = black_box(d_eng.evaluate("join"));
        },
    ));

    // 9. Larger computation graph (300 segments = 1,809 nodes):
    //    9a) Single-target warm query (reachable-only traversal)
    let mut eng300 = Engine::new(g300.clone());
    for i in 0..300 {
        let _ = eng300.evaluate(format!("seg{i}/flight"))?;
        let _ = eng300.evaluate(format!("seg{i}/events"))?;
    }
    results.push(measure(
        "large_300seg_single_target_warm",
        g300.node_count(),
        g300.edge_count(),
        Some(&counter),
        || {
            let _ = black_box(eng300.evaluate("seg0/flight"));
        },
    ));

    //    9b) Single-segment edit in 300-segment graph
    let mut s300 = 1000_i64;
    results.push(measure(
        "large_300seg_single_edit",
        g300.node_count(),
        g300.edge_count(),
        Some(&counter),
        || {
            s300 += 1;
            let _ = eng300.set_input("seg0/shots", s300);
            let _ = black_box(eng300.evaluate("seg0/flight"));
        },
    ));

    //    9c) Full 300-segment warm sweep (all 600 targets)
    let _ = eng300.set_input("seg0/shots", 1_i64)?;
    let _ = eng300.evaluate("seg0/flight")?;
    results.push(measure(
        "large_300seg_full_sweep_warm",
        g300.node_count(),
        g300.edge_count(),
        Some(&counter),
        || {
            for i in 0..300 {
                let _ = black_box(eng300.evaluate(format!("seg{i}/flight")));
                let _ = black_box(eng300.evaluate(format!("seg{i}/events")));
            }
        },
    ));

    //    9d) Full 300-segment planning sweep without execution (all 600 targets)
    results.push(measure(
        "large_300seg_full_sweep_plan",
        g300.node_count(),
        g300.edge_count(),
        Some(&counter),
        || {
            for i in 0..300 {
                let _ = black_box(eng300.plan(format!("seg{i}/flight")));
                let _ = black_box(eng300.plan(format!("seg{i}/events")));
            }
        },
    ));

    println!("benchmark,nodes,edges,execs_per_iter,p50_ns,p95_ns,min_ns,max_ns");
    for r in &results {
        println!(
            "{},{},{},{},{},{},{},{}",
            r.name, r.nodes, r.edges, r.executions_per_iter, r.p50_ns, r.p95_ns, r.min_ns, r.max_ns
        );
    }
    if let Some(rss_kib) = read_peak_rss_kib() {
        println!("peak_rss_kib,{rss_kib}");
    }

    Ok(())
}

fn main() {
    if let Err(err) = run_benchmarks() {
        eprintln!("benchmark suite failed: {err}");
        std::process::exit(1);
    }
}
