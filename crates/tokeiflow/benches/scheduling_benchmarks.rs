//! Reproducible M6 advanced interactive scheduling benchmark suite.
//!
//! Evaluates the M6 adoption criteria from `docs/roadmap.md`:
//! - Interactive latency isolation under heavy background load (shared vs dedicated pools)
//! - Dynamic priority & starvation-free aging dispatch overhead across mixed-priority queues
//! - Rapid 100-step transient preview scrubbing responsiveness and bounded preview cache memory
//! - Bounded speculative prefetch hit savings and declarative prefetch window updates

use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tokeiflow::{
    Catalog, ComputationDefinition, Coordinator, CoordinatorConfig, ExecutionPolicy, GraphBuilder,
    ManualClock, ManualExecutor, NodeBuilder, NodePolicy, PoolConfig, PoolId, PrefetchStatus,
    Priority, ReadMode, SemanticVersion,
};

struct BenchRow {
    name: &'static str,
    executions_per_iter: usize,
    p50_us: f64,
    p95_us: f64,
    max_us: f64,
}

fn measure<F: FnMut()>(
    name: &'static str,
    warmup: usize,
    iters: usize,
    counter: Option<&Arc<AtomicUsize>>,
    mut f: F,
) -> BenchRow {
    for _ in 0..warmup {
        f();
    }
    if let Some(c) = counter {
        c.store(0, Ordering::SeqCst);
    }
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let start = Instant::now();
        f();
        samples.push(start.elapsed().as_nanos());
    }
    let execs = counter.map_or(0, |c| c.load(Ordering::SeqCst) / iters);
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
        p50_us: to_us(samples[(iters / 2).saturating_sub(1)]),
        p95_us: to_us(samples[((iters * 95) / 100).saturating_sub(1)]),
        max_us: to_us(samples[iters - 1]),
    }
}

#[allow(clippy::too_many_lines)]
fn bench_pool_isolation(dedicated_pools: bool) -> Result<BenchRow, Box<dyn std::error::Error>> {
    let bg_active = Arc::new((Mutex::new(0usize), Condvar::new()));
    let bg_release = Arc::new(AtomicBool::new(false));
    let ui_calls = Arc::new(AtomicUsize::new(0));

    let bg_active_c = Arc::clone(&bg_active);
    let bg_release_c = Arc::clone(&bg_release);
    let ui_calls_c = Arc::clone(&ui_calls);

    let mut b = GraphBuilder::with_workspace("m6-bench-pools");
    b.add_input_with_value("ui_in", 1_i64)?;
    for i in 0..2 {
        b.add_input_with_value(format!("bg_in_{i}"), i64::from(i + 1))?;
    }
    b.register_computation(
        ComputationDefinition::builder::<i64>("ui_op", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                ui_calls_c.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 2)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("bg_op", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                {
                    let mut n = bg_active_c
                        .0
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *n += 1;
                    bg_active_c.1.notify_all();
                }
                if dedicated_pools {
                    while !bg_release_c.load(Ordering::Acquire) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                } else {
                    // Simulate a 2 ms background compute chunk occupying the shared pool.
                    std::thread::sleep(Duration::from_millis(2));
                }
                Ok(*inv.get::<i64>("x")? + 1)
            })?,
    );
    b.add_node(NodeBuilder::new("ui", "ui_op").bind("x", "ui_in"));
    for i in 0..2 {
        b.add_node(NodeBuilder::new(format!("bg_{i}"), "bg_op").bind("x", format!("bg_in_{i}")));
    }

    let cfg = if dedicated_pools {
        CoordinatorConfig::new()
            .pool(PoolId::new("interactive")?, PoolConfig::new(1, 64))
            .pool(PoolId::new("background")?, PoolConfig::new(2, 64))
            .node_policy(
                "ui",
                NodePolicy::new()
                    .pool(PoolId::new("interactive")?)
                    .priority(Priority::Critical),
            )
            .node_policy(
                "bg_0",
                NodePolicy::new()
                    .pool(PoolId::new("background")?)
                    .priority(Priority::Background),
            )
            .node_policy(
                "bg_1",
                NodePolicy::new()
                    .pool(PoolId::new("background")?)
                    .priority(Priority::Background),
            )
    } else {
        CoordinatorConfig::new()
            .max_concurrency(2)
            .node_policy("ui", NodePolicy::new().priority(Priority::Critical))
            .node_policy("bg_0", NodePolicy::new().priority(Priority::Background))
            .node_policy("bg_1", NodePolicy::new().priority(Priority::Background))
    };

    let coord = Coordinator::with_config(b.build()?, cfg)?;
    let row = if dedicated_pools {
        let h0 = coord.request_async("bg_0", ReadMode::Strict)?;
        let h1 = coord.request_async("bg_1", ReadMode::Strict)?;
        {
            let mut n = bg_active
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while *n < 2 {
                n = bg_active
                    .1
                    .wait(n)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
        let mut seq = 10_i64;
        let r = measure(
            "interactive_under_blocked_bg_dedicated_pool",
            10,
            100,
            Some(&ui_calls),
            || {
                seq += 1;
                let _ = coord.set_input("ui_in", seq);
                let _ = black_box(coord.request("ui", ReadMode::Strict));
            },
        );
        bg_release.store(true, Ordering::Release);
        let _ = h0.wait();
        let _ = h1.wait();
        r
    } else {
        let mut seq = 10_i64;
        let mut bg_seq = 100_i64;
        measure(
            "interactive_under_2ms_bg_burst_shared_pool",
            5,
            40,
            Some(&ui_calls),
            || {
                bg_seq += 1;
                let _ = coord.set_input("bg_in_0", bg_seq);
                let _ = coord.set_input("bg_in_1", bg_seq + 10_000);
                let h0 = coord.request_async("bg_0", ReadMode::Strict);
                let h1 = coord.request_async("bg_1", ReadMode::Strict);
                seq += 1;
                let _ = coord.set_input("ui_in", seq);
                let _ = black_box(coord.request("ui", ReadMode::Strict));
                if let Ok(h) = h0 {
                    let _ = h.wait();
                }
                if let Ok(h) = h1 {
                    let _ = h.wait();
                }
            },
        )
    };
    coord.shutdown();
    Ok(row)
}

fn bench_priority_dispatch_64() -> Result<BenchRow, Box<dyn std::error::Error>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);

    let mut b = GraphBuilder::with_workspace("m6-bench-prio");
    for i in 0..64 {
        b.add_input_with_value(format!("in_{i}"), i64::from(i))?;
    }
    b.register_computation(
        ComputationDefinition::builder::<i64>("work", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? + 1)
            })?,
    );
    let mut cfg = CoordinatorConfig::new()
        .max_concurrency(1)
        .max_queue_size(128)
        .fairness_aging_steps(4);
    for i in 0..64 {
        let name = format!("n_{i}");
        b.add_node(NodeBuilder::new(name.clone(), "work").bind("x", format!("in_{i}")));
        let prio = match i % 4 {
            0 => Priority::Background,
            1 => Priority::Normal,
            2 => Priority::High,
            _ => Priority::Critical,
        };
        cfg = cfg.node_policy(name, NodePolicy::new().priority(prio));
    }

    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        cfg,
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;
    let mut round = 1_i64;
    let row = measure(
        "priority_aging_dispatch_64_mixed_jobs",
        5,
        80,
        Some(&calls),
        || {
            round += 1;
            let mut handles = Vec::with_capacity(64);
            for i in 0..64 {
                let _ = coord.set_input(format!("in_{i}"), round * 1000 + i64::from(i));
            }
            for i in 0..64 {
                if let Ok(h) = coord.request_async(format!("n_{i}"), ReadMode::Strict) {
                    handles.push(h);
                }
            }
            exec.run_all();
            for h in handles {
                let _ = black_box(h.wait());
            }
        },
    );
    coord.shutdown();
    Ok(row)
}

fn bench_transient_scrub_100() -> Result<(BenchRow, BenchRow), Box<dyn std::error::Error>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);

    let mut b = GraphBuilder::with_workspace("m6-bench-scrub");
    b.add_input_with_value("x", 0_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("stage1", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 3 + 7)
            })?,
    );
    b.add_node(NodeBuilder::new("out", "stage1").bind("x", "x"));

    let cfg = CoordinatorConfig::new()
        .max_preview_entries(16)
        .node_policy(
            "out",
            NodePolicy::new().execution(ExecutionPolicy::LatestOnly),
        );

    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        cfg,
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;

    let mut base = 0_i64;
    let scrub_row = measure(
        "transient_scrub_100_unique_edits_bounded16",
        3,
        40,
        Some(&calls),
        || {
            base += 100;
            if let Ok(scope) = coord.begin_transient_scope() {
                for step in 0..100_i64 {
                    let _ = scope.set_input("x", base + step);
                    if let Ok(h) = scope.request_async("out", ReadMode::Strict) {
                        exec.run_all();
                        let _ = black_box(h.wait());
                    }
                }
                debug_assert!(coord.inspect_previews().entry_count <= 16);
                debug_assert_eq!(coord.inspect_catalog().validated_count, 0);
                scope.discard();
            }
        },
    );

    let warm_scope = coord.begin_transient_scope()?;
    warm_scope.set_input("x", 42_i64)?;
    let h_init = warm_scope.request_async("out", ReadMode::Strict)?;
    exec.run_all();
    let _ = h_init.wait()?;

    let warm_row = measure(
        "transient_scrub_preview_cache_hit_1step",
        10,
        200,
        Some(&calls),
        || {
            let _ = black_box(warm_scope.request("out", ReadMode::Strict));
        },
    );
    warm_scope.discard();
    coord.shutdown();
    Ok((scrub_row, warm_row))
}

fn bench_speculative_prefetch_window() -> Result<(BenchRow, BenchRow), Box<dyn std::error::Error>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);

    let mut b = GraphBuilder::with_workspace("m6-bench-spec");
    for i in 0..24 {
        b.add_input_with_value(format!("in_{i}"), i64::from(i + 1))?;
    }
    b.register_computation(
        ComputationDefinition::builder::<i64>("seg", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 5)
            })?,
    );
    let mut cfg = CoordinatorConfig::new()
        .max_concurrency(2)
        .max_speculative_in_flight(2)
        .max_speculative_queued(16);
    for i in 0..24 {
        let name = format!("seg_{i}");
        b.add_node(NodeBuilder::new(name.clone(), "seg").bind("x", format!("in_{i}")));
        cfg = cfg.node_policy(name, NodePolicy::new().allow_speculative(true));
    }

    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        cfg,
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;

    // Warm via speculative prefetch window, then measure hit latency on interactive request.
    let receipts = coord.set_prefetch_window(["seg_0", "seg_1", "seg_2", "seg_3"])?;
    exec.run_all();
    assert!(
        receipts
            .iter()
            .all(|r| r.status() == PrefetchStatus::Completed)
    );

    let hit_row = measure(
        "speculative_prefetched_warm_hit_1seg",
        10,
        200,
        Some(&calls),
        || {
            let _ = black_box(coord.request("seg_0", ReadMode::Strict));
        },
    );

    // Measure rapid jump-away navigation (`set_prefetch_window` cancelling old window without executing).
    let mut rev = 100_i64;
    let nav_row = measure(
        "prefetch_window_slide_and_cancel_24seg",
        5,
        80,
        Some(&calls),
        || {
            rev += 1;
            for i in 0..8 {
                let _ = coord.set_input(format!("in_{i}"), rev * 100 + i64::from(i));
            }
            let _ = black_box(coord.set_prefetch_window(["seg_0", "seg_1", "seg_2", "seg_3"]));
            let _ = black_box(coord.set_prefetch_window(["seg_4", "seg_5", "seg_6", "seg_7"]));
            let _ = black_box(coord.cancel_all_speculative());
            exec.run_all();
        },
    );

    coord.shutdown();
    Ok((hit_row, nav_row))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut rows = Vec::new();
    rows.push(bench_pool_isolation(false)?);
    rows.push(bench_pool_isolation(true)?);
    rows.push(bench_priority_dispatch_64()?);
    let (scrub, warm_scrub) = bench_transient_scrub_100()?;
    rows.push(scrub);
    rows.push(warm_scrub);
    let (spec_hit, spec_nav) = bench_speculative_prefetch_window()?;
    rows.push(spec_hit);
    rows.push(spec_nav);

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
