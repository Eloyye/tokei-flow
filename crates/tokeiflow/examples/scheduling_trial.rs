//! Deterministic synthetic M6 trial covering pool isolation, starvation-free dynamic
//! priority aging, 100-step isolated transient preview scrubbing, and bounded speculative
//! prefetch window navigation.
//!
//! Run with:
//! `cargo run --locked --release --example scheduling_trial`

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokeiflow::{
    CachePolicy, Catalog, ComputationDefinition, Coordinator, CoordinatorConfig, ExecutionPolicy,
    GraphBuilder, ManualClock, ManualExecutor, NodeBuilder, NodePolicy, PoolConfig, PoolId,
    PrefetchStatus, Priority, ReadMode, SemanticVersion,
};

#[allow(clippy::too_many_lines)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Starvation-free dynamic priority aging trial under continuous Critical load.
    let dispatch_order = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut b_prio = GraphBuilder::with_workspace("m6-trial-fairness");
    b_prio.add_input_with_value("hold_in", 9000_i64)?;
    b_prio.add_input_with_value("bg_in", 8000_i64)?;
    for i in 0..12 {
        b_prio.add_input_with_value(format!("crit_in_{i}"), i64::from(i + 1))?;
    }
    let ord_c = Arc::clone(&dispatch_order);
    b_prio.register_computation(
        ComputationDefinition::builder::<i64>("work", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                ord_c
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(inv.target().node.to_string());
                Ok(*inv.get::<i64>("x")?)
            })?,
    );
    b_prio.add_node(NodeBuilder::new("hold", "work").bind("x", "hold_in"));
    b_prio.add_node(NodeBuilder::new("bg_task", "work").bind("x", "bg_in"));
    let mut cfg_prio = CoordinatorConfig::new()
        .max_concurrency(1)
        .fairness_aging_steps(2)
        .node_policy("bg_task", NodePolicy::new().priority(Priority::Background));
    for i in 0..12 {
        let id = format!("crit_{i}");
        b_prio.add_node(NodeBuilder::new(id.clone(), "work").bind("x", format!("crit_in_{i}")));
        cfg_prio = cfg_prio.node_policy(id, NodePolicy::new().priority(Priority::Critical));
    }
    let exec_prio = ManualExecutor::new();
    let coord_prio = Coordinator::with_adapters(
        b_prio.build()?,
        Catalog::new(),
        cfg_prio,
        Arc::clone(&exec_prio) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;
    let h_hold = coord_prio.request_async("hold", ReadMode::Strict)?;
    let h_bg = coord_prio.request_async("bg_task", ReadMode::Strict)?;
    let mut h_crits = Vec::new();
    for i in 0..12 {
        h_crits.push(coord_prio.request_async(format!("crit_{i}"), ReadMode::Strict)?);
    }
    exec_prio.run_all();
    let _ = h_hold.wait()?;
    let _ = h_bg.wait()?;
    for h in h_crits {
        let _ = h.wait()?;
    }
    let bg_index = dispatch_order
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .position(|n| n == "bg_task")
        .ok_or("bg_task missing")?;
    assert!(
        bg_index <= 7,
        "bg_task starved at dispatch index {bg_index}"
    );
    coord_prio.shutdown();

    // 2. 100-step isolated transient preview scrub + bounded PreviewCache + zero catalog pollution.
    let scrub_execs = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&scrub_execs);
    let mut b_scrub = GraphBuilder::with_workspace("m6-trial-scrub");
    b_scrub.add_input_with_value("slider", 10_i64)?;
    b_scrub.register_computation(
        ComputationDefinition::builder::<i64>("render", SemanticVersion::default())
            .input::<i64>("x")
            .cache_policy(CachePolicy::Combined)
            .build(move |inv| {
                sc.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 10)
            })?,
    );
    b_scrub.add_node(NodeBuilder::new("frame", "render").bind("x", "slider"));
    let cfg_scrub = CoordinatorConfig::new()
        .pool(PoolId::new("ui")?, PoolConfig::new(2, 32))
        .max_preview_entries(16)
        .node_policy(
            "frame",
            NodePolicy::new()
                .pool(PoolId::new("ui")?)
                .execution(ExecutionPolicy::LatestOnly)
                .priority(Priority::Critical),
        );
    let coord_scrub = Coordinator::with_config(b_scrub.build()?, cfg_scrub)?;
    let committed_before = coord_scrub.request("frame", ReadMode::Strict)?;
    assert_eq!(committed_before.value_as::<i64>(), Some(&100));
    let catalog_before = coord_scrub.inspect_catalog().validated_count;

    let scope = coord_scrub.begin_transient_scope()?;
    for step in 1..=100_i64 {
        scope.set_input("slider", step)?;
        let snap = scope.request("frame", ReadMode::Strict)?;
        assert!(snap.is_transient());
        assert_eq!(snap.value_as::<i64>(), Some(&(step * 10)));
    }
    let preview_insp = coord_scrub.inspect_previews();
    assert!(preview_insp.entry_count <= 16);
    assert!(preview_insp.eviction_count >= 80);
    scope.discard();
    assert_eq!(
        coord_scrub.inspect_catalog().validated_count,
        catalog_before
    );
    assert_eq!(
        coord_scrub
            .status("frame", ReadMode::Strict)?
            .value_as::<i64>(),
        Some(&100)
    );
    assert!(coord_scrub.verify_clean("frame")?.matches);
    coord_scrub.shutdown();

    // 3. Bounded speculative prefetch window navigation (sequential hits vs jump-away cancellation).
    let spec_execs = Arc::new(AtomicUsize::new(0));
    let spe = Arc::clone(&spec_execs);
    let mut b_nav = GraphBuilder::with_workspace("m6-trial-nav");
    for i in 0..10 {
        b_nav.add_input_with_value(format!("in_{i}"), i64::from(i + 1))?;
    }
    b_nav.register_computation(
        ComputationDefinition::builder::<i64>("segment", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                spe.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 100)
            })?,
    );
    let mut cfg_nav = CoordinatorConfig::new()
        .pool(
            PoolId::new("prefetch")?,
            PoolConfig::new(1, 16).max_speculative_concurrency(1),
        )
        .max_speculative_in_flight(1)
        .max_speculative_queued(4);
    for i in 0..10 {
        let id = format!("seg_{i}");
        b_nav.add_node(NodeBuilder::new(id.clone(), "segment").bind("x", format!("in_{i}")));
        cfg_nav = cfg_nav.node_policy(
            id,
            NodePolicy::new()
                .pool(PoolId::new("prefetch")?)
                .allow_speculative(true),
        );
    }
    let exec_nav = ManualExecutor::new();
    let coord_nav = Coordinator::with_adapters(
        b_nav.build()?,
        Catalog::new(),
        cfg_nav,
        Arc::clone(&exec_nav) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;

    // Sequential forward scan: window predicts next 2 segments -> 100% cache hit on arrival.
    let mut seq_hits = 0usize;
    for i in 0..4 {
        let win = [format!("seg_{}", i + 1), format!("seg_{}", i + 2)];
        let _ = coord_nav.set_prefetch_window(win)?;
        exec_nav.run_all();
        let snap = coord_nav.request(format!("seg_{}", i + 1), ReadMode::Strict)?;
        if snap.reused {
            seq_hits += 1;
        }
    }
    assert_eq!(seq_hits, 4);

    // Jump-away navigation cancels unstarted speculative work immediately (zero wasted executions).
    let before_jump = spec_execs.load(Ordering::SeqCst);
    let r_old = coord_nav.set_prefetch_window(["seg_6", "seg_7"])?;
    let r_new = coord_nav.set_prefetch_window(["seg_8", "seg_9"])?;
    assert!(
        r_old
            .iter()
            .all(|r| r.status() == PrefetchStatus::Cancelled)
    );
    exec_nav.run_all();
    assert!(
        r_new
            .iter()
            .all(|r| r.status() == PrefetchStatus::Completed)
    );
    // Only seg_8 and seg_9 ran (seg_6 and seg_7 were cancelled before execution!).
    assert_eq!(spec_execs.load(Ordering::SeqCst) - before_jump, 2);
    coord_nav.shutdown();

    println!(
        "fairness: bg_task dispatched at index {bg_index}/13 under 12 critical tasks (aging_steps=2)"
    );
    println!(
        "scrub: 100 transient steps, preview_entries={}/{}, evictions={}, committed_catalog_growth=0",
        preview_insp.entry_count, preview_insp.capacity, preview_insp.eviction_count
    );
    println!(
        "prefetch: sequential_hits={seq_hits}/4, jump_away_cancelled=2/2, wasted_execs_after_jump=0"
    );
    Ok(())
}

#[test]
fn scheduling_trial_verifies_m6_guarantees() -> Result<(), Box<dyn std::error::Error>> {
    main()
}
