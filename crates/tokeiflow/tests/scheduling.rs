//! Comprehensive M6 advanced interactive scheduling integration tests:
//! - Configurable named execution pools and pool isolation (Q43)
//! - Dynamic priorities, priority inheritance, and starvation-free aging fairness (Q40)
//! - Isolated transient preview scopes, commit/discard semantics, and zero persistent writes (Q37, A17)
//! - Bounded speculative prefetch, authorization gates, demand eviction, promotion, and navigation (Q41, A17)

#![allow(clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokeiflow::decision::PrefetchAuthDecision;
use tokeiflow::{
    CachePolicy, Catalog, ComputationDefinition, ComputationError, Coordinator, CoordinatorConfig,
    CoordinatorError, ExecutionAdapter, ExecutionPolicy, Freshness, GraphBuilder, ManualClock,
    ManualExecutor, NodeBuilder, NodePolicy, PoolConfig, PoolId, PrefetchStatus, Priority,
    ProvisionalReason, ReadMode, RequestOptions, SemanticVersion, ValueEnvelope, WorkStatus,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn make_dual_pool_graph(
    calls_fast: Arc<AtomicUsize>,
    calls_slow: Arc<AtomicUsize>,
) -> TestResult<tokeiflow::DependencyGraph> {
    let mut b = GraphBuilder::with_workspace("m6-pools");
    b.add_input_with_value("a", 10_i64)?;
    b.add_input_with_value("b", 20_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("fast_op", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                calls_fast.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 2)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("slow_op", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                calls_slow.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? + 100)
            })?,
    );
    b.add_node(NodeBuilder::new("fast", "fast_op").bind("x", "a"));
    b.add_node(NodeBuilder::new("slow", "slow_op").bind("x", "b"));
    Ok(b.build()?)
}

#[test]
fn m6_pool_config_validation_and_isolation() -> TestResult {
    // 1. Invalid pool configurations must fail validation cleanly.
    let mut b = GraphBuilder::new();
    b.add_input_with_value("x", 1_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("id", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")?))?,
    );
    b.add_node(NodeBuilder::new("n", "id").bind("x", "x"));
    let graph = b.build()?;

    let bad_undeclared =
        CoordinatorConfig::new().node_policy("n", NodePolicy::new().pool(PoolId::new("ghost")?));
    assert!(matches!(
        Coordinator::with_config(graph.clone(), bad_undeclared),
        Err(CoordinatorError::InvalidConfig { .. })
    ));

    let bad_zero_conc = CoordinatorConfig::new().pool(PoolId::new("bg")?, PoolConfig::new(0, 8));
    assert!(matches!(
        Coordinator::with_config(graph.clone(), bad_zero_conc),
        Err(CoordinatorError::InvalidConfig { .. })
    ));

    let bad_adapter_pool = Coordinator::with_pool_adapters(
        graph,
        Catalog::new(),
        CoordinatorConfig::new(),
        ManualExecutor::new(),
        BTreeMap::from([(
            PoolId::new("unknown")?,
            ManualExecutor::new() as Arc<dyn ExecutionAdapter>,
        )]),
        Arc::new(ManualClock::new()),
    );
    assert!(matches!(
        bad_adapter_pool,
        Err(CoordinatorError::InvalidConfig { .. })
    ));

    // 2. Real ThreadPoolExecutor per-pool isolation: a blocked background pool NEVER stalls interactive pool.
    let bg_started = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let bg_release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let bg_started_c = Arc::clone(&bg_started);
    let bg_release_c = Arc::clone(&bg_release);

    let mut gb = GraphBuilder::with_workspace("pool-iso");
    gb.add_input_with_value("x", 7_i64)?;
    gb.add_input_with_value("y1", 9_i64)?;
    gb.add_input_with_value("y2", 10_i64)?;
    gb.add_input_with_value("y3", 11_i64)?;
    gb.register_computation(
        ComputationDefinition::builder::<i64>("interactive_fn", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? * 3))?,
    );
    gb.register_computation(
        ComputationDefinition::builder::<i64>("blocking_bg_fn", SemanticVersion::default())
            .input::<i64>("y")
            .build_interactive(move |inv, _ctx| {
                {
                    let mut started = bg_started_c
                        .0
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    *started = true;
                    bg_started_c.1.notify_all();
                }
                let mut rel = bg_release_c
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                while !*rel {
                    rel = bg_release_c
                        .1
                        .wait(rel)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
                Ok(*inv.get::<i64>("y")? + 1)
            })?,
    );
    gb.add_node(NodeBuilder::new("ui", "interactive_fn").bind("x", "x"));
    gb.add_node(NodeBuilder::new("bg1", "blocking_bg_fn").bind("y", "y1"));
    gb.add_node(NodeBuilder::new("bg2", "blocking_bg_fn").bind("y", "y2"));
    gb.add_node(NodeBuilder::new("bg3", "blocking_bg_fn").bind("y", "y3"));

    let config = CoordinatorConfig::new()
        .pool(PoolId::new("interactive")?, PoolConfig::new(1, 8))
        .pool(PoolId::new("background")?, PoolConfig::new(1, 1))
        .node_policy("ui", NodePolicy::new().pool(PoolId::new("interactive")?))
        .node_policy("bg1", NodePolicy::new().pool(PoolId::new("background")?))
        .node_policy("bg2", NodePolicy::new().pool(PoolId::new("background")?))
        .node_policy("bg3", NodePolicy::new().pool(PoolId::new("background")?));

    let coord = Coordinator::with_config(gb.build()?, config)?;
    let bg_handle = coord.request_async("bg1", ReadMode::Strict)?;
    {
        let mut started = bg_started
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*started {
            started = bg_started
                .1
                .wait(started)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    // Interactive pool completes immediately while background pool is 100% blocked!
    let ui_snap = coord
        .request_async("ui", ReadMode::Strict)?
        .wait_timeout(Duration::from_secs(2))?;
    assert!(ui_snap.is_current());
    assert_eq!(ui_snap.value_as::<i64>(), Some(&21));

    // Saturating the background pool (max_queue_size=1) does not affect interactive pool.
    let bg_queued = coord.request_async("bg2", ReadMode::Strict)?;
    let sat = coord.request_async("bg3", ReadMode::Strict);
    assert!(matches!(
        sat,
        Err(CoordinatorError::QueueSaturated {
            capacity: 1,
            queued: 1
        })
    ));

    coord.set_input("x", 100_i64)?;
    let ui_snap2 = coord
        .request_async("ui", ReadMode::Strict)?
        .wait_timeout(Duration::from_secs(2))?;
    assert_eq!(ui_snap2.value_as::<i64>(), Some(&300));

    // Release background worker and shut down cleanly.
    {
        let mut rel = bg_release
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *rel = true;
        bg_release.1.notify_all();
    }
    assert_eq!(bg_handle.wait()?.value_as::<i64>(), Some(&10));
    assert_eq!(bg_queued.wait()?.value_as::<i64>(), Some(&11));
    coord.shutdown();

    // 3. Dedicated ManualExecutors per pool via with_pool_adapters.
    let fast_exec = ManualExecutor::new();
    let slow_exec = ManualExecutor::new();
    let cf = Arc::new(AtomicUsize::new(0));
    let cs = Arc::new(AtomicUsize::new(0));
    let g2 = make_dual_pool_graph(Arc::clone(&cf), Arc::clone(&cs))?;
    let cfg2 = CoordinatorConfig::new()
        .pool(PoolId::new("fast_pool")?, PoolConfig::new(1, 8))
        .pool(PoolId::new("slow_pool")?, PoolConfig::new(1, 8))
        .node_policy("fast", NodePolicy::new().pool(PoolId::new("fast_pool")?))
        .node_policy("slow", NodePolicy::new().pool(PoolId::new("slow_pool")?));
    let mut adapters: BTreeMap<PoolId, Arc<dyn ExecutionAdapter>> = BTreeMap::new();
    adapters.insert(PoolId::new("fast_pool")?, Arc::clone(&fast_exec) as Arc<_>);
    adapters.insert(PoolId::new("slow_pool")?, Arc::clone(&slow_exec) as Arc<_>);

    let c2 = Coordinator::with_pool_adapters(
        g2,
        Catalog::new(),
        cfg2,
        ManualExecutor::new(),
        adapters,
        Arc::new(ManualClock::new()),
    )?;
    let h_slow = c2.request_async("slow", ReadMode::Strict)?;
    let h_fast = c2.request_async("fast", ReadMode::Strict)?;
    assert_eq!(slow_exec.pending_count(), 1);
    assert_eq!(fast_exec.pending_count(), 1);
    assert_eq!(fast_exec.pending_jobs()[0].pool, PoolId::new("fast_pool")?);
    assert_eq!(slow_exec.pending_jobs()[0].pool, PoolId::new("slow_pool")?);

    // Run only fast_exec: fast completes while slow remains pending.
    assert!(fast_exec.run_next().is_some());
    assert_eq!(h_fast.wait()?.value_as::<i64>(), Some(&20));
    assert!(!h_slow.is_done());

    assert!(slow_exec.run_next().is_some());
    assert_eq!(h_slow.wait()?.value_as::<i64>(), Some(&120));
    c2.shutdown();
    Ok(())
}

#[test]
fn m6_dynamic_priorities_inheritance_and_starvation_free_fairness() -> TestResult {
    // Part A: Strict priority ordering + dynamic reprioritization + RequestHandle/Subscription set_priority.
    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut b = GraphBuilder::with_workspace("m6-prio");
    for (idx, name) in ["blocker", "bg", "norm", "high", "crit"].iter().enumerate() {
        b.add_input_with_value(format!("in_{name}"), i64::try_from(idx + 1).unwrap_or(1))?;
    }
    let ord_c = Arc::clone(&order);
    b.register_computation(
        ComputationDefinition::builder::<i64>("track", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                ord_c
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(inv.target().node.to_string());
                Ok(*inv.get::<i64>("x")?)
            })?,
    );
    for name in ["blocker", "bg", "norm", "high", "crit"] {
        b.add_node(NodeBuilder::new(name, "track").bind("x", format!("in_{name}")));
    }

    let config = CoordinatorConfig::new()
        .max_concurrency(1)
        .fairness_aging_steps(100) // disable aging for strict order test
        .node_policy("bg", NodePolicy::new().priority(Priority::Background))
        .node_policy("norm", NodePolicy::new().priority(Priority::Normal))
        .node_policy("high", NodePolicy::new().priority(Priority::High))
        .node_policy("crit", NodePolicy::new().priority(Priority::Critical));

    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        config,
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;

    // Occupy the single slot with blocker.
    let h_block = coord.request_async("blocker", ReadMode::Strict)?;
    assert_eq!(exec.pending_count(), 1);

    // Enqueue in reverse priority order: bg, norm, high, crit.
    let h_bg = coord.request_async("bg", ReadMode::Strict)?;
    let h_norm = coord.request_async("norm", ReadMode::Strict)?;
    let h_high = coord.request_async("high", ReadMode::Strict)?;
    let h_crit = coord.request_async("crit", ReadMode::Strict)?;

    // Dynamically promote `bg` to Critical via handle.set_priority AND demote `crit` via target priority!
    assert!(h_bg.set_priority(Priority::Critical));
    coord.set_target_priority("crit", Priority::Background)?;
    // Note: h_bg was enqueued before h_high/h_norm, so at Critical it should run first!
    exec.run_all();
    let _ = h_block.wait()?;
    let _ = h_bg.wait()?;
    let _ = h_norm.wait()?;
    let _ = h_high.wait()?;
    let _ = h_crit.wait()?;

    let recorded = order
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert_eq!(recorded, vec!["blocker", "bg", "high", "norm", "crit"]);
    coord.clear_target_priority("crit")?;
    assert_eq!(coord.target_priority("crit")?, Priority::Critical);
    coord.shutdown();

    // Part B: Priority inheritance onto upstream dependency + Subscription::set_priority.
    let inh_order = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut b2 = GraphBuilder::with_workspace("m6-inherit");
    b2.add_input_with_value("x0", 10_i64)?;
    b2.add_input_with_value("x1", 20_i64)?;
    b2.add_input_with_value("x2", 30_i64)?;
    let inh_c = Arc::clone(&inh_order);
    b2.register_computation(
        ComputationDefinition::builder::<i64>("step", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                inh_c
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(inv.target().node.to_string());
                Ok(*inv.get::<i64>("x")? + 1)
            })?,
    );
    b2.add_node(NodeBuilder::new("hold", "step").bind("x", "x0"));
    b2.add_node(NodeBuilder::new("mid_low", "step").bind("x", "x1"));
    b2.add_node(NodeBuilder::new("leaf", "step").bind("x", "mid_low"));
    b2.add_node(NodeBuilder::new("competing_high", "step").bind("x", "x2"));

    let cfg2 = CoordinatorConfig::new()
        .max_concurrency(1)
        .fairness_aging_steps(100)
        .node_policy("mid_low", NodePolicy::new().priority(Priority::Background))
        .node_policy("leaf", NodePolicy::new().priority(Priority::Background))
        .node_policy("competing_high", NodePolicy::new().priority(Priority::High));
    let exec2 = ManualExecutor::new();
    let coord2 = Coordinator::with_adapters(
        b2.build()?,
        Catalog::new(),
        cfg2,
        Arc::clone(&exec2) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;

    let h_hold = coord2.request_async("hold", ReadMode::Strict)?;
    let sub_leaf = coord2.subscribe("leaf", ReadMode::Strict)?;
    let h_high2 = coord2.request_async("competing_high", ReadMode::Strict)?;
    // Bump downstream subscription `leaf` to Critical -> queued upstream `mid_low` inherits Critical!
    sub_leaf.set_priority(Priority::Critical);
    exec2.run_all();
    let _ = h_hold.wait()?;
    let _ = h_high2.wait()?;
    let inh_rec = inh_order
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    // mid_low runs immediately after hold (ahead of competing_high!) thanks to priority inheritance.
    assert_eq!(inh_rec[0], "hold");
    assert_eq!(inh_rec[1], "mid_low");
    assert_eq!(inh_rec[2], "leaf");
    assert_eq!(inh_rec[3], "competing_high");
    coord2.shutdown();

    // Part C: Starvation-free aging fairness under continuous Critical load (Q40).
    let fair_order = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut b3 = GraphBuilder::with_workspace("m6-fair");
    b3.add_input_with_value("b_in", 1000_i64)?;
    b3.add_input_with_value("bg_in", 2000_i64)?;
    for i in 0..10 {
        b3.add_input_with_value(format!("c_in_{i}"), i64::from(i + 1))?;
    }
    let fc = Arc::clone(&fair_order);
    b3.register_computation(
        ComputationDefinition::builder::<i64>("work", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                fc.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(inv.target().node.to_string());
                Ok(*inv.get::<i64>("x")?)
            })?,
    );
    b3.add_node(NodeBuilder::new("hold", "work").bind("x", "b_in"));
    b3.add_node(NodeBuilder::new("bg_victim", "work").bind("x", "bg_in"));
    for i in 0..10 {
        b3.add_node(NodeBuilder::new(format!("crit_{i}"), "work").bind("x", format!("c_in_{i}")));
    }

    let mut cfg3 = CoordinatorConfig::new()
        .max_concurrency(1)
        .fairness_aging_steps(2)
        .node_policy(
            "bg_victim",
            NodePolicy::new().priority(Priority::Background),
        );
    for i in 0..10 {
        cfg3 = cfg3.node_policy(
            format!("crit_{i}"),
            NodePolicy::new().priority(Priority::Critical),
        );
    }
    let exec3 = ManualExecutor::new();
    let coord3 = Coordinator::with_adapters(
        b3.build()?,
        Catalog::new(),
        cfg3,
        Arc::clone(&exec3) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;
    let h0 = coord3.request_async("hold", ReadMode::Strict)?;
    let h_bg_victim = coord3.request_async("bg_victim", ReadMode::Strict)?;
    let mut crit_handles = Vec::new();
    for i in 0..10 {
        crit_handles.push(coord3.request_async(format!("crit_{i}"), ReadMode::Strict)?);
    }
    exec3.run_all();
    let _ = h0.wait()?;
    let _ = h_bg_victim.wait()?;
    for h in crit_handles {
        let _ = h.wait()?;
    }
    let fair_rec = fair_order
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let bg_pos = fair_rec
        .iter()
        .position(|n| n == "bg_victim")
        .ok_or("bg_victim not executed")?;
    // Background (rank 0) reaches Critical (rank 3) after 3 * aging_steps(2) = 6 dispatches
    // and wins FIFO tie-break over newly arrived Critical items (so well before all 10 crit jobs).
    assert!(
        bg_pos <= 7,
        "bg_victim starved too long: dispatched at index {bg_pos} in {fair_rec:?}"
    );
    coord3.shutdown();
    Ok(())
}

#[test]
fn m6_transient_preview_scope_isolation_commit_discard_and_policies() -> TestResult {
    let calls_mid = Arc::new(AtomicUsize::new(0));
    let calls_out = Arc::new(AtomicUsize::new(0));
    let calls_uncached = Arc::new(AtomicUsize::new(0));

    let cm = Arc::clone(&calls_mid);
    let co = Arc::clone(&calls_out);
    let cu = Arc::clone(&calls_uncached);

    let mut b = GraphBuilder::with_workspace("m6-transient");
    b.add_input_with_value("x", 10_i64)?;
    b.add_input_with_value("y", 5_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("mul2", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                cm.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 2)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("add", SemanticVersion::default())
            .input::<i64>("a")
            .input::<i64>("b")
            .build(move |inv| {
                co.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("a")? + *inv.get::<i64>("b")?)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("uncached_mul", SemanticVersion::default())
            .input::<i64>("x")
            .cache_policy(CachePolicy::Disabled)
            .build(move |inv| {
                cu.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 3)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("manual_mul", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("latest_mul", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
    );
    b.add_node(NodeBuilder::new("mid", "mul2").bind("x", "x"));
    b.add_node(
        NodeBuilder::new("out", "add")
            .bind("a", "mid")
            .bind("b", "y"),
    );
    b.add_node(NodeBuilder::new("manual_out", "manual_mul").bind("x", "x"));
    b.add_node(NodeBuilder::new("latest_out", "latest_mul").bind("x", "x"));
    b.add_node(NodeBuilder::new("uncached_chain", "uncached_mul").bind("x", "x"));

    let config = CoordinatorConfig::new()
        .max_preview_entries(8)
        .node_policy(
            "manual_out",
            NodePolicy::new().execution(ExecutionPolicy::Manual),
        )
        .node_policy(
            "latest_out",
            NodePolicy::new().execution(ExecutionPolicy::LatestOnly),
        );

    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        config,
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;

    // Prime committed state: x=10, y=5 -> mid=20, out=25.
    let sub_strict = coord.subscribe("out", ReadMode::Strict)?;
    exec.run_all();
    let committed = coord.request("out", ReadMode::Strict)?;
    assert!(committed.is_current());
    assert!(!committed.is_transient());
    assert_eq!(committed.value_as::<i64>(), Some(&25));
    let catalog_before = coord.inspect_catalog().validated_count;
    // Drain initial subscription events.
    while sub_strict.try_recv().is_some() {}

    // Open transient scope and scrub 20 temporary values of x.
    let scope = coord.begin_transient_scope()?;
    assert_eq!(coord.active_transient_scope_count(), 1);
    assert!(!scope.is_closed());

    // Unaffected committed node read inside scope returns committed Current.
    let unaffected = scope.request("out", ReadMode::Strict)?;
    assert!(unaffected.is_current());
    assert!(!unaffected.is_transient());
    assert_eq!(unaffected.value_as::<i64>(), Some(&25));

    for v in 1..=20_i64 {
        scope.set_input("x", v)?;
        let h = scope.request_async("out", ReadMode::Strict)?;
        exec.run_all();
        let snap = h.wait()?;
        assert_eq!(snap.freshness, Freshness::Provisional);
        assert!(snap.is_transient());
        assert_eq!(snap.transient_scope, Some(scope.id()));
        assert_eq!(snap.value_as::<i64>(), Some(&(v * 2 + 5)));
        let pinfo = snap
            .provisional
            .as_ref()
            .ok_or("missing provisional info")?;
        assert_eq!(pinfo.reason, ProvisionalReason::TransientOverride);
    }

    // Revisiting the most recent preview value hits PreviewCache with zero recomputation.
    let before_revisit = calls_out.load(Ordering::SeqCst);
    let revisit = scope.request("out", ReadMode::Strict)?;
    assert_eq!(revisit.value_as::<i64>(), Some(&45));
    assert!(revisit.reused);
    assert_eq!(calls_out.load(Ordering::SeqCst), before_revisit);

    // Bounded preview cache never exceeds capacity (8), with evictions recorded.
    let prev_insp = coord.inspect_previews();
    assert!(prev_insp.entry_count <= 8);
    assert!(prev_insp.eviction_count > 0);

    // CachePolicy::Disabled node works inside transient scope without entering Catalog or PreviewCache.
    let h_unc = scope.request_async("uncached_chain", ReadMode::Strict)?;
    exec.run_all();
    let s_unc = h_unc.wait()?;
    assert_eq!(s_unc.value_as::<i64>(), Some(&60));
    assert!(s_unc.is_transient());

    // Manual policy is respected inside transient scope.
    let manual_idle = scope.request("manual_out", ReadMode::Strict)?;
    assert_eq!(manual_idle.freshness, Freshness::Unavailable);
    assert_eq!(manual_idle.work_status, WorkStatus::Idle);
    let h_manual =
        scope.request_async_with("manual_out", RequestOptions::strict().trigger_manual(true))?;
    exec.run_all();
    assert_eq!(h_manual.wait()?.value_as::<i64>(), Some(&40));

    // LatestOnly policy in transient scope cancels superseded attempts and converges to latest scrub.
    scope.set_input("x", 101_i64)?;
    let h_l1 = scope.request_async("latest_out", ReadMode::Strict)?;
    assert_eq!(exec.pending_count(), 1);
    scope.set_input("x", 102_i64)?; // cancels h_l1 and its attempt
    assert!(matches!(
        h_l1.wait(),
        Err(CoordinatorError::RequestCancelled { .. })
    ));
    let h_l2 = scope.request_async("latest_out", ReadMode::Strict)?;
    exec.run_all();
    assert_eq!(h_l2.wait()?.value_as::<i64>(), Some(&204));

    // Authoritative committed state, catalog, clean verification, and strict subscriber are 100% untouched!
    assert_eq!(coord.inspect_catalog().validated_count, catalog_before);
    let committed_still = coord.status("out", ReadMode::Strict)?;
    assert!(committed_still.is_current());
    assert_eq!(committed_still.value_as::<i64>(), Some(&25));
    assert!(coord.verify_clean("out")?.matches);
    assert!(sub_strict.try_recv().is_none());

    // clear_override reverts scope view back to committed input cleanly.
    scope.clear_override("x")?;
    assert!(scope.overrides()?.is_empty());
    let reverted = scope.request("out", ReadMode::Strict)?;
    assert!(reverted.is_current());
    assert_eq!(reverted.value_as::<i64>(), Some(&25));

    // Discard closes scope and rejects further operations with TransientScopeClosed.
    scope.set_input("x", 999_i64)?;
    scope.discard();
    assert!(scope.is_closed());
    assert_eq!(coord.active_transient_scope_count(), 0);
    assert!(matches!(
        scope.set_input("x", 1_i64),
        Err(CoordinatorError::TransientScopeClosed { .. })
    ));
    assert_eq!(
        coord.status("out", ReadMode::Strict)?.value_as::<i64>(),
        Some(&25)
    );

    // Dropping an open scope auto-discards without mutating committed state.
    {
        let temp_scope = coord.begin_transient_scope()?;
        temp_scope.set_input("x", 500_i64)?;
        assert_eq!(coord.active_transient_scope_count(), 1);
    }
    assert_eq!(coord.active_transient_scope_count(), 0);
    assert_eq!(
        coord.status("out", ReadMode::Strict)?.value_as::<i64>(),
        Some(&25)
    );

    // Commit atomically promotes multiple overrides and notifies strict subscribers.
    let commit_scope = coord.begin_transient_scope()?;
    commit_scope.set_input("x", 30_i64)?;
    commit_scope.set_input("y", 7_i64)?;
    let h_pre = commit_scope.request_async("out", ReadMode::Strict)?;
    exec.run_all();
    assert_eq!(h_pre.wait()?.value_as::<i64>(), Some(&67));
    // Committed state still 25 before commit!
    assert_eq!(
        coord.status("out", ReadMode::Strict)?.value_as::<i64>(),
        Some(&25)
    );

    commit_scope.commit()?;
    assert!(commit_scope.is_closed());
    let h_after = coord.request_async("out", ReadMode::Strict)?;
    exec.run_all();
    let after_commit = h_after.wait()?;
    assert!(after_commit.is_current());
    assert!(!after_commit.is_transient());
    assert_eq!(after_commit.value_as::<i64>(), Some(&67));
    assert!(coord.verify_clean("out")?.matches);
    // Strict subscriber was notified after commit.
    assert!(sub_strict.try_recv().is_some());

    coord.shutdown();
    Ok(())
}

#[cfg(feature = "storage")]
#[test]
fn m6_transient_and_speculative_never_write_persistent_storage() -> TestResult {
    use tokeiflow::Storage;

    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let storage = Storage::open(&root, 1024 * 1024)?;

    let calls = Arc::new(AtomicUsize::new(0));
    let c = Arc::clone(&calls);

    let mut b = GraphBuilder::with_workspace("m6-storage-iso");
    b.add_input_with_value("x", 10_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("durable_op", SemanticVersion::default())
            .input::<i64>("x")
            .cache_policy(CachePolicy::Combined)
            .build(move |inv| {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 10)
            })?,
    );
    b.add_node(NodeBuilder::new("t", "durable_op").bind("x", "x"));

    let config = CoordinatorConfig::new()
        .max_preview_entries(16)
        .node_policy("t", NodePolicy::new().allow_speculative(true));

    let coord = Coordinator::with_storage(b.build()?, config, storage.clone())?;

    // 1. 50-step transient scrubbing must write ZERO entries to persistent storage.
    let scope = coord.begin_transient_scope()?;
    for step in 1..=50_i64 {
        scope.set_input("x", step)?;
        let snap = scope.request("t", ReadMode::Strict)?;
        assert!(snap.is_transient());
        assert_eq!(snap.value_as::<i64>(), Some(&(step * 10)));
    }
    scope.discard();
    assert_eq!(
        storage.inspect().entries.len(),
        0,
        "transient preview scrubbing must NEVER write to persistent storage"
    );
    assert_eq!(coord.inspect_catalog().validated_count, 0);

    // 2. Purely speculative prefetch on a Combined node must write ZERO entries to persistent storage,
    //    while warming the in-memory catalog so subsequent real demand gets an instant cache hit.
    let receipt = coord.prefetch("t")?;
    assert_eq!(receipt.initial_status(), PrefetchStatus::Admitted);
    // Wait for speculative attempt to finish.
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while receipt.status() != PrefetchStatus::Completed {
        assert!(
            std::time::Instant::now() < deadline,
            "prefetch timed out in status {:?}",
            receipt.status()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        storage.inspect().entries.len(),
        0,
        "purely speculative prefetch must NEVER write to persistent storage"
    );
    assert_eq!(coord.inspect_catalog().validated_count, 1);

    let before_hit = calls.load(Ordering::SeqCst);
    let hit = coord.request("t", ReadMode::Strict)?;
    assert!(hit.is_current());
    assert!(hit.reused);
    assert_eq!(hit.value_as::<i64>(), Some(&100));
    assert_eq!(calls.load(Ordering::SeqCst), before_hit);

    // 3. Real committed demand on a new input DOES write to persistent storage as normal.
    coord.set_input("x", 42_i64)?;
    let real = coord.request("t", ReadMode::Strict)?;
    assert!(real.is_current());
    assert_eq!(real.value_as::<i64>(), Some(&420));
    assert_eq!(storage.inspect().entries.len(), 1);

    coord.shutdown();
    Ok(())
}

#[test]
fn m6_speculative_prefetch_gates_eviction_promotion_and_navigation() -> TestResult {
    let fail_once = Arc::new(AtomicBool::new(true));
    let f_clone = Arc::clone(&fail_once);

    let mut b = GraphBuilder::with_workspace("m6-spec");
    for (name, val) in [
        ("x", 5_i64),
        ("y", 6),
        ("z", 7),
        ("w", 8),
        ("v", 9),
        ("u", 10),
    ] {
        b.add_input_with_value(name, val)?;
    }
    b.register_computation(
        ComputationDefinition::builder::<i64>("mem_op", SemanticVersion::default())
            .input::<i64>("x")
            .cache_policy(CachePolicy::InMemory)
            .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("disabled_op", SemanticVersion::default())
            .input::<i64>("x")
            .cache_policy(CachePolicy::Disabled)
            .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("persistent_only_op", SemanticVersion::default())
            .input::<i64>("x")
            .cache_policy(CachePolicy::Persistent)
            .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("flaky_op", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                if f_clone.swap(false, Ordering::SeqCst) {
                    return Err(ComputationError::execution_failed(
                        "spec_boom",
                        "transient boom",
                    ));
                }
                Ok(*inv.get::<i64>("x")? + 1)
            })?,
    );

    b.add_node(NodeBuilder::new("opt_out", "mem_op").bind("x", "x"));
    b.add_node(NodeBuilder::new("manual_node", "mem_op").bind("x", "x"));
    b.add_node(NodeBuilder::new("disabled_node", "disabled_op").bind("x", "x"));
    b.add_node(NodeBuilder::new("persist_only", "persistent_only_op").bind("x", "x"));
    b.add_node(NodeBuilder::new("flaky", "flaky_op").bind("x", "x"));
    b.add_node(NodeBuilder::new("hold", "mem_op").bind("x", "y"));
    b.add_node(NodeBuilder::new("s1", "mem_op").bind("x", "z"));
    b.add_node(NodeBuilder::new("s2", "mem_op").bind("x", "w"));
    b.add_node(NodeBuilder::new("s3", "mem_op").bind("x", "v"));
    b.add_node(NodeBuilder::new("s4", "mem_op").bind("x", "u"));

    let config = CoordinatorConfig::new()
        .max_concurrency(1)
        .max_queue_size(2)
        .max_speculative_in_flight(1)
        .max_speculative_queued(2)
        .node_policy(
            "manual_node",
            NodePolicy::new()
                .execution(ExecutionPolicy::Manual)
                .allow_speculative(true),
        )
        .node_policy("disabled_node", NodePolicy::new().allow_speculative(true))
        .node_policy("persist_only", NodePolicy::new().allow_speculative(true))
        .node_policy("flaky", NodePolicy::new().allow_speculative(true))
        .node_policy("s1", NodePolicy::new().allow_speculative(true))
        .node_policy("s2", NodePolicy::new().allow_speculative(true))
        .node_policy("s3", NodePolicy::new().allow_speculative(true))
        .node_policy("s4", NodePolicy::new().allow_speculative(true));

    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        config,
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;

    // 1. Strict authorization gates.
    assert_eq!(
        coord.prefetch("opt_out")?.status(),
        PrefetchStatus::Skipped(PrefetchAuthDecision::DeniedNotAuthorized)
    );
    assert_eq!(
        coord.prefetch("manual_node")?.status(),
        PrefetchStatus::Skipped(PrefetchAuthDecision::DeniedManualPolicy)
    );
    assert_eq!(
        coord.prefetch("disabled_node")?.status(),
        PrefetchStatus::Skipped(PrefetchAuthDecision::DeniedNotMemoryCached)
    );
    assert_eq!(
        coord.prefetch("persist_only")?.status(),
        PrefetchStatus::Skipped(PrefetchAuthDecision::DeniedNotMemoryCached)
    );
    assert_eq!(exec.pending_count(), 0);

    // 2. Speculative failure does NOT latch or poison subsequent interactive demand.
    let pf_flaky = coord.prefetch("flaky")?;
    assert_eq!(pf_flaky.status(), PrefetchStatus::Admitted);
    exec.run_all();
    assert_eq!(pf_flaky.status(), PrefetchStatus::Cancelled);
    let h_flaky = coord.request_async("flaky", ReadMode::Strict)?;
    exec.run_all();
    assert_eq!(h_flaky.wait()?.value_as::<i64>(), Some(&6));

    // 3. Demand dominance + speculative eviction when pool queue is full.
    let h_hold = coord.request_async("hold", ReadMode::Strict)?;
    assert_eq!(exec.pending_count(), 1);
    let p1 = coord.prefetch("s1")?;
    let p2 = coord.prefetch("s2")?;
    let p3 = coord.prefetch("s3")?;
    assert_eq!(p1.status(), PrefetchStatus::Admitted);
    assert_eq!(p2.status(), PrefetchStatus::Admitted);
    // Queue is now full (max_queue_size=2, max_speculative_queued=2) -> s3 dropped cleanly!
    assert_eq!(
        p3.status(),
        PrefetchStatus::Skipped(PrefetchAuthDecision::DroppedBudget)
    );

    // Real demand arrives on a full queue filled with speculative work -> evicts newest speculative (s2),
    // does NOT return QueueSaturated, and runs ahead of remaining speculative s1!
    let h_real = coord.request_async("opt_out", ReadMode::Strict)?;
    assert_eq!(p2.status(), PrefetchStatus::Cancelled);
    assert_eq!(p1.status(), PrefetchStatus::Admitted);
    let sched = coord.inspect_scheduler();
    assert_eq!(sched.pools[0].speculative_evicted, 1);

    // Finish `hold`: next dispatched MUST be `opt_out` (real demand), NOT `s1` (speculative)!
    assert!(exec.run_next().is_some());
    assert_eq!(h_hold.wait()?.value_as::<i64>(), Some(&12));
    assert_eq!(exec.pending_jobs()[0].node_id.as_str(), "opt_out");
    assert!(!exec.pending_jobs()[0].is_speculative);

    assert!(exec.run_next().is_some());
    assert_eq!(h_real.wait()?.value_as::<i64>(), Some(&10));

    // Now `s1` is dispatched as speculative. Promote it via interactive demand before it completes!
    assert_eq!(exec.pending_jobs()[0].node_id.as_str(), "s1");
    assert!(exec.pending_jobs()[0].is_speculative);
    let s1_att = exec.pending_jobs()[0].attempt_id;
    let h_s1 = coord.request_async("s1", ReadMode::Strict)?;
    assert_eq!(h_s1.attempt_id(), Some(s1_att));
    assert_eq!(p1.status(), PrefetchStatus::Promoted);

    // cancel_all_speculative MUST NOT cancel promoted `s1`!
    let _ = coord.cancel_all_speculative();
    assert!(!exec.pending_jobs()[0].is_cancelled);
    exec.run_all();
    assert_eq!(h_s1.wait()?.value_as::<i64>(), Some(&14));

    // 4. Declarative prefetch window navigation (`set_prefetch_window`) cancels unvisited items
    //    and preserves overlapping items without thrashing.
    coord.set_input("w", 11_i64)?;
    coord.set_input("v", 12_i64)?;
    coord.set_input("u", 13_i64)?;
    let w1 = coord.set_prefetch_window(["s2", "s3"])?;
    assert_eq!(w1.len(), 2);
    assert_eq!(w1[0].status(), PrefetchStatus::Admitted);
    assert_eq!(w1[1].status(), PrefetchStatus::Admitted);
    let s3_id = w1[1].id();

    // Navigate forward: drop s2, keep s3, add s4.
    let w2 = coord.set_prefetch_window(["s3", "s4"])?;
    assert_eq!(w1[0].status(), PrefetchStatus::Cancelled);
    assert_eq!(w2[0].id(), s3_id); // s3 preserved without thrashing!
    assert_eq!(w2[1].status(), PrefetchStatus::Admitted);
    exec.run_all();
    assert_eq!(w2[0].status(), PrefetchStatus::Completed);
    assert_eq!(w2[1].status(), PrefetchStatus::Completed);

    // Both s3 and s4 are now warm hits in memory.
    let s3_hit = coord.request("s3", ReadMode::Strict)?;
    let s4_hit = coord.request("s4", ReadMode::Strict)?;
    assert!(s3_hit.reused && s3_hit.value_as::<i64>() == Some(&24));
    assert!(s4_hit.reused && s4_hit.value_as::<i64>() == Some(&26));

    // 5. Conflicted key denies speculative prefetch.
    let key_s3 = s3_hit.computation_key.ok_or("missing key")?;
    let mut deps = BTreeMap::new();
    let v_env = ValueEnvelope::new(12_i64)?;
    deps.insert(
        "x".into(),
        tokeiflow::DependencyEvidence::Available {
            upstream: Some("v".into()),
            artifact_id: v_env.artifact_id(),
            content_digest: v_env.content_digest(),
            equivalence_digest: tokeiflow::EquivalenceContract::Exact.equivalence_digest(&v_env)?,
            equivalence_contract: tokeiflow::EquivalenceContract::Exact.descriptor(),
        },
    );
    let _ = coord.record_external_evidence("s3", key_s3, ValueEnvelope::new(999_i64)?, deps);
    assert_eq!(
        coord.prefetch("s3")?.status(),
        PrefetchStatus::Skipped(PrefetchAuthDecision::DeniedConflicted)
    );

    coord.shutdown();
    Ok(())
}

#[test]
fn m6_concurrent_scrub_and_prefetch_navigation_stress() -> TestResult {
    let mut b = GraphBuilder::with_workspace("m6-stress");
    b.add_input_with_value("slider", 10_i64)?;
    for i in 0..8 {
        b.add_input_with_value(format!("seg_in_{i}"), i64::from(i + 1))?;
    }
    b.register_computation(
        ComputationDefinition::builder::<i64>("compute", SemanticVersion::default())
            .input::<i64>("x")
            .build_interactive(|inv, ctx| {
                if ctx.is_cancelled() {
                    return Err(ComputationError::Cancelled);
                }
                Ok(*inv.get::<i64>("x")? * 7 + 3)
            })?,
    );
    b.add_node(NodeBuilder::new("live", "compute").bind("x", "slider"));
    for i in 0..8 {
        b.add_node(
            NodeBuilder::new(format!("seg_{i}"), "compute").bind("x", format!("seg_in_{i}")),
        );
    }

    let mut cfg = CoordinatorConfig::new()
        .pool(PoolId::new("ui")?, PoolConfig::new(2, 64))
        .pool(
            PoolId::new("bg")?,
            PoolConfig::new(2, 64).max_speculative_concurrency(2),
        )
        .max_speculative_in_flight(2)
        .max_speculative_queued(16)
        .max_preview_entries(16)
        .node_policy(
            "live",
            NodePolicy::new()
                .pool(PoolId::new("ui")?)
                .priority(Priority::Critical)
                .execution(ExecutionPolicy::LatestOnly),
        );
    for i in 0..8 {
        cfg = cfg.node_policy(
            format!("seg_{i}"),
            NodePolicy::new()
                .pool(PoolId::new("bg")?)
                .priority(Priority::Background)
                .allow_speculative(true),
        );
    }

    let coord = Coordinator::with_config(b.build()?, cfg)?;
    let baseline = coord.request("live", ReadMode::Strict)?;
    assert_eq!(baseline.value_as::<i64>(), Some(&73));

    let c_scrub = coord.clone();
    let c_nav = coord.clone();
    let c_reader = coord.clone();

    let t_scrub = std::thread::spawn(move || -> Result<(), CoordinatorError> {
        let scope = c_scrub.begin_transient_scope()?;
        for step in 1..=40_i64 {
            scope.set_input("slider", step)?;
            let snap = scope.request("live", ReadMode::Strict)?;
            assert!(snap.is_transient());
            assert_eq!(snap.value_as::<i64>(), Some(&(step * 7 + 3)));
        }
        scope.discard();
        Ok(())
    });

    let t_nav = std::thread::spawn(move || -> Result<(), CoordinatorError> {
        for start in 0..6 {
            let win = [format!("seg_{start}"), format!("seg_{}", start + 1)];
            let _ = c_nav.set_prefetch_window(win)?;
            let _ = c_nav.request(format!("seg_{start}"), ReadMode::Strict)?;
        }
        let _ = c_nav.set_prefetch_window(std::iter::empty::<&str>())?;
        Ok(())
    });

    let t_reader = std::thread::spawn(move || -> Result<(), CoordinatorError> {
        for _ in 0..40 {
            let s = c_reader.status("live", ReadMode::Strict)?;
            assert!(s.is_current());
            assert!(!s.is_transient());
            assert_eq!(s.value_as::<i64>(), Some(&73));
        }
        Ok(())
    });

    t_scrub.join().map_err(|_| "scrub panicked")??;
    t_nav.join().map_err(|_| "nav panicked")??;
    t_reader.join().map_err(|_| "reader panicked")??;

    assert_eq!(coord.active_transient_scope_count(), 0);
    assert!(coord.inspect_previews().entry_count <= 16);
    assert!(coord.verify_clean("live")?.matches);
    coord.shutdown();
    Ok(())
}
