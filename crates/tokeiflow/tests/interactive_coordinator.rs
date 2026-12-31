//! Comprehensive M3 interactive coordinator acceptance, concurrency, policy, and race tests.
//!
//! Covers acceptance cases A06, A07, A08, A09, A13, A14, A15, A16, and A17 using
//! controlled executors (`ManualExecutor`), virtual clocks (`ManualClock`), real
//! worker pools (`ThreadPoolExecutor`), and Rust `std::future::Future` polling.

mod common;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use common::reference_oracle::{CleanOutcome, evaluate_clean};
use tokeiflow::{
    Catalog, ComputationDefinition, ComputationError, Coordinator, CoordinatorConfig,
    CoordinatorError, EventKind, ExecutionOutcome, ExecutionPolicy, ForceMode, Freshness,
    GraphBuilder, ManualClock, ManualExecutor, NodeBuilder, NodeId, NodePolicy, PreviewRule,
    ProvisionalReason, ReadMode, RequestOptions, RetryPolicy, Scope, SemanticVersion, SessionEpoch,
    StrictReadStatus, SupersessionPolicy, ThreadPoolExecutor, UnavailabilityReason, ValueEnvelope,
    WorkStatus, exact_dependency_evidence,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Minimal zero-dependency `std::future::Future` poller backed by a `Waker` + thread parker.
struct ThreadWaker(thread::Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = Box::pin(fut);
    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        match Pin::as_mut(&mut fut).poll(&mut cx) {
            Poll::Ready(val) => return val,
            Poll::Pending => thread::park_timeout(Duration::from_millis(20)),
        }
    }
}

fn build_unary_graph(
    runs: Arc<AtomicUsize>,
) -> Result<tokeiflow::DependencyGraph, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::with_workspace("ws");
    b.add_input_with_value("x", 1_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("mul10", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(move |inv| {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 10)
            })?,
    );
    b.add_node(NodeBuilder::new("y", "mul10").bind("x", "x"));
    Ok(b.build()?)
}

// ============================================================================
// A08 — A -> B -> A with out-of-order late completions never publishes stale state
// ============================================================================

#[test]
fn a08_aba_out_of_order_cancel_cooperative_never_publishes_stale() -> TestResult {
    let runs = Arc::new(AtomicUsize::new(0));
    let graph = build_unary_graph(Arc::clone(&runs))?;
    let exec = ManualExecutor::new();
    let clock = Arc::new(ManualClock::new());
    let config = CoordinatorConfig::new().node_policy(
        "y",
        NodePolicy::new()
            .execution(ExecutionPolicy::Immediate)
            .supersession(SupersessionPolicy::CancelCooperative),
    );
    let coord = Coordinator::with_adapters(
        graph,
        Catalog::new(),
        config,
        Arc::clone(&exec) as Arc<_>,
        clock,
    )?;

    let sub = coord.subscribe("y", ReadMode::Strict)?;
    // Generation 1 (A: x=1) -> Attempt 1 held in worker.
    assert_eq!(exec.pending_count(), 1);
    let a1 = exec.pending_jobs()[0].attempt_id;
    let gen1 = coord.generation("y")?;

    // Edit A -> B (x=2): advances generation, cancels Attempt 1, starts Attempt 2.
    coord.set_input("x", 2_i64)?;
    let gen2 = coord.generation("y")?;
    assert!(gen2 > gen1);
    let jobs = exec.pending_jobs();
    assert_eq!(jobs.len(), 2);
    assert!(jobs[0].is_cancelled);
    let a2 = jobs[1].attempt_id;
    assert!(!jobs[1].is_cancelled);

    // Undo B -> A (x=1): advances generation AGAIN (gen3 > gen2), cancels Attempt 2, starts Attempt 3.
    coord.set_input("x", 1_i64)?;
    let gen3 = coord.generation("y")?;
    assert!(gen3 > gen2);
    let jobs = exec.pending_jobs();
    assert_eq!(jobs.len(), 3);
    assert!(jobs[1].is_cancelled);
    let a3 = jobs[2].attempt_id;
    assert!(!jobs[2].is_cancelled);

    // Simulate workers ignoring cancellation and delivering synthetic outputs OUT OF ORDER:
    // First Attempt 2 (B: 20), then Attempt 1 (stale A: 999) -> NEITHER may publish or pollute catalog!
    let drain_published = |s: &tokeiflow::Subscription| -> usize {
        let mut count = 0;
        while let Some(ev) = s.try_recv() {
            if matches!(ev.kind, EventKind::ResultPublished { .. }) {
                count += 1;
            }
        }
        count
    };
    assert_eq!(drain_published(&sub), 0);

    assert!(exec.complete_attempt(a2, ExecutionOutcome::Completed(ValueEnvelope::new(20_i64)?)));
    assert_eq!(drain_published(&sub), 0);
    assert_eq!(sub.snapshot()?.freshness, Freshness::Unavailable);
    assert_eq!(coord.inspect_catalog().validated_count, 0);

    assert!(exec.complete_attempt(
        a1,
        ExecutionOutcome::Completed(ValueEnvelope::new(999_i64)?)
    ));
    assert_eq!(drain_published(&sub), 0);
    assert_eq!(sub.snapshot()?.freshness, Freshness::Unavailable);
    assert_eq!(coord.inspect_catalog().validated_count, 0);

    // Now Attempt 3 finishes legitimately -> publishes 10 under gen3!
    assert!(exec.run_attempt(a3));
    assert_eq!(drain_published(&sub), 1);
    let snap = sub.snapshot()?;
    assert_eq!(snap.freshness, Freshness::Current);
    assert_eq!(snap.generation, gen3);
    assert_eq!(snap.attempt_id, Some(a3));
    assert_eq!(snap.value_as::<i64>(), Some(&10));
    assert!(coord.verify_clean("y")?.matches);
    Ok(())
}

#[test]
fn a08_aba_complete_for_reuse_retains_without_stale_publication() -> TestResult {
    let runs = Arc::new(AtomicUsize::new(0));
    let graph = build_unary_graph(Arc::clone(&runs))?;
    let exec = ManualExecutor::new();
    let clock = Arc::new(ManualClock::new());
    let config = CoordinatorConfig::new().node_policy(
        "y",
        NodePolicy::new()
            .execution(ExecutionPolicy::Immediate)
            .supersession(SupersessionPolicy::CompleteForReuse),
    );
    let coord = Coordinator::with_adapters(
        graph,
        Catalog::new(),
        config,
        Arc::clone(&exec) as Arc<_>,
        clock,
    )?;

    let sub = coord.subscribe("y", ReadMode::Strict)?;
    let a1 = exec.pending_jobs()[0].attempt_id;

    // A (x=1) -> B (x=2) -> C (x=3): superseded attempts are NOT cancelled under CompleteForReuse.
    coord.set_input("x", 2_i64)?;
    let a2 = exec.pending_jobs()[1].attempt_id;
    coord.set_input("x", 3_i64)?;
    let a3 = exec.pending_jobs()[2].attempt_id;
    let gen3 = coord.generation("y")?;
    assert!(exec.pending_jobs().iter().all(|j| !j.is_cancelled));

    // Late completion of Attempt 2 (x=2 -> 20) MUST NOT publish as current for gen3 (x=3),
    // yet IS retained in catalog for future compatible undo!
    assert!(exec.run_attempt(a2));
    assert_eq!(sub.snapshot()?.freshness, Freshness::Unavailable);
    assert_eq!(coord.inspect_catalog().validated_count, 1);

    // Late completion of Attempt 1 (x=1 -> 10) also cannot publish for gen3.
    assert!(exec.run_attempt(a1));
    assert_eq!(sub.snapshot()?.freshness, Freshness::Unavailable);
    assert_eq!(coord.inspect_catalog().validated_count, 2);

    // Attempt 3 completes -> publishes 30 under gen3.
    assert!(exec.run_attempt(a3));
    let s3 = sub.snapshot()?;
    assert_eq!(s3.freshness, Freshness::Current);
    assert_eq!(s3.generation, gen3);
    assert_eq!(s3.value_as::<i64>(), Some(&30));

    // Undo back to x=2: fresh generation (gen4 > gen3), selects retained 20 with ZERO executions!
    let before = runs.load(Ordering::SeqCst);
    coord.set_input("x", 2_i64)?;
    let gen4 = coord.generation("y")?;
    assert!(gen4 > gen3);
    assert_eq!(exec.pending_count(), 0);
    let s4 = sub.snapshot()?;
    assert_eq!(s4.freshness, Freshness::Current);
    assert_eq!(s4.generation, gen4);
    assert_eq!(s4.value_as::<i64>(), Some(&20));
    assert!(s4.reused);
    assert_eq!(runs.load(Ordering::SeqCst), before);
    Ok(())
}

// ============================================================================
// A09 & RFC §2 — Worked edit, shared provisional preview, strict export, failure coexistence
// ============================================================================

struct WorkedEditFixture {
    coord: Coordinator,
    exec: Arc<ManualExecutor>,
    raw_runs: Arc<AtomicUsize>,
    player_runs: Arc<AtomicUsize>,
    flight_runs: Arc<AtomicUsize>,
    fail_player: Arc<Mutex<bool>>,
}

impl WorkedEditFixture {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let raw_runs = Arc::new(AtomicUsize::new(0));
        let player_runs = Arc::new(AtomicUsize::new(0));
        let flight_runs = Arc::new(AtomicUsize::new(0));
        let event_runs = Arc::new(AtomicUsize::new(0));
        let fail_player = Arc::new(Mutex::new(false));

        let mut b = GraphBuilder::with_workspace("match-145");
        b.add_input_with_value("video", "cam_main".to_owned())?;
        b.add_input_with_value("landmarks", 20_i64)?;
        b.add_input_with_value("anchors", 7_i64)?;
        b.add_input_with_value("ball_path", 40_i64)?;
        b.add_input_with_value("recorded_shots", 11_i64)?;
        b.add_input_with_value("repeated_frames", 2_i64)?;
        Self::register_computations(
            &mut b,
            &raw_runs,
            &player_runs,
            &flight_runs,
            &event_runs,
            &fail_player,
        )?;
        Self::add_worked_edit_nodes(&mut b)?;

        let exec = ManualExecutor::new();
        let config = CoordinatorConfig::new()
            .node_policy(
                "players",
                NodePolicy::new()
                    .execution(ExecutionPolicy::Immediate)
                    .supersession(SupersessionPolicy::CompleteForReuse),
            )
            .node_policy(
                "flight_145",
                NodePolicy::new()
                    .execution(ExecutionPolicy::OnDemand)
                    .preview(PreviewRule::for_ports(["players"])),
            )
            .node_policy(
                "events_145",
                NodePolicy::new()
                    .execution(ExecutionPolicy::OnDemand)
                    .preview(PreviewRule::for_ports(["players"])),
            );
        let coord = Coordinator::with_adapters(
            b.build()?,
            Catalog::new(),
            config,
            Arc::clone(&exec) as Arc<_>,
            Arc::new(ManualClock::new()),
        )?;
        Ok(Self {
            coord,
            exec,
            raw_runs,
            player_runs,
            flight_runs,
            fail_player,
        })
    }

    fn register_computations(
        b: &mut GraphBuilder,
        raw_runs: &Arc<AtomicUsize>,
        player_runs: &Arc<AtomicUsize>,
        flight_runs: &Arc<AtomicUsize>,
        event_runs: &Arc<AtomicUsize>,
        fail_player: &Arc<Mutex<bool>>,
    ) -> TestResult {
        let rr = Arc::clone(raw_runs);
        b.register_computation(
            ComputationDefinition::builder::<i64>("raw_det", SemanticVersion::new(1, 0, 0))
                .input::<String>("video")
                .build(move |inv| {
                    rr.fetch_add(1, Ordering::SeqCst);
                    Ok(i64::try_from(inv.get::<String>("video")?.len()).unwrap_or(0))
                })?,
        );
        b.register_computation(
            ComputationDefinition::builder::<i64>("court_map", SemanticVersion::new(1, 0, 0))
                .input::<i64>("landmarks")
                .build(|inv| Ok(*inv.get::<i64>("landmarks")? / 2))?,
        );
        let pr = Arc::clone(player_runs);
        let fp = Arc::clone(fail_player);
        b.register_computation(
            ComputationDefinition::builder::<i64>("player_solve", SemanticVersion::new(1, 0, 0))
                .input::<i64>("raw")
                .input::<i64>("anchors")
                .build(move |inv| {
                    pr.fetch_add(1, Ordering::SeqCst);
                    if *fp.lock().unwrap_or_else(std::sync::PoisonError::into_inner) {
                        return Err(ComputationError::execution_failed(
                            "player_solver_failed",
                            "tracker diverged",
                        ));
                    }
                    Ok(*inv.get::<i64>("raw")? + *inv.get::<i64>("anchors")?)
                })?,
        );
        let fr = Arc::clone(flight_runs);
        b.register_computation(
            ComputationDefinition::builder::<i64>("flight", SemanticVersion::new(1, 0, 0))
                .input::<i64>("path")
                .input::<i64>("mapping")
                .input::<i64>("shots")
                .optional_input::<i64>("players")
                .build(move |inv| {
                    fr.fetch_add(1, Ordering::SeqCst);
                    let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                    Ok(*inv.get::<i64>("path")?
                        + *inv.get::<i64>("mapping")?
                        + *inv.get::<i64>("shots")? * 100
                        + p)
                })?,
        );
        let er = Arc::clone(event_runs);
        b.register_computation(
            ComputationDefinition::builder::<i64>("auto_events", SemanticVersion::new(1, 0, 0))
                .input::<i64>("path")
                .input::<i64>("repeated")
                .optional_input::<i64>("players")
                .build(move |inv| {
                    er.fetch_add(1, Ordering::SeqCst);
                    let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                    Ok(*inv.get::<i64>("path")? + *inv.get::<i64>("repeated")? * 1000 + p)
                })?,
        );
        Ok(())
    }

    fn add_worked_edit_nodes(b: &mut GraphBuilder) -> TestResult {
        b.add_node(NodeBuilder::new("raw", "raw_det").bind("video", "video"));
        b.add_node(NodeBuilder::new("mapping", "court_map").bind("landmarks", "landmarks"));
        b.add_node(
            NodeBuilder::new("players", "player_solve")
                .scope(Scope::Global)
                .bind("raw", "raw")
                .bind("anchors", "anchors"),
        );
        b.add_node(
            NodeBuilder::new("flight_145", "flight")
                .selection("segment:145")
                .scope(Scope::keyed("segment", "145")?)
                .bind("path", "ball_path")
                .bind("mapping", "mapping")
                .bind("shots", "recorded_shots")
                .bind("players", "players"),
        );
        b.add_node(
            NodeBuilder::new("events_145", "auto_events")
                .selection("segment:145")
                .scope(Scope::keyed("segment", "145")?)
                .bind("path", "ball_path")
                .bind("repeated", "repeated_frames")
                .bind("players", "players"),
        );
        b.add_node(
            NodeBuilder::new("strict_only_flight", "flight")
                .selection("segment:145:strict")
                .scope(Scope::keyed("segment", "145")?)
                .bind("path", "ball_path")
                .bind("mapping", "mapping")
                .bind("shots", "recorded_shots")
                .bind("players", "players"),
        );
        Ok(())
    }
}

fn verify_a09_supersession_undo_and_failure(
    fx: &WorkedEditFixture,
    p8_attempt: tokeiflow::AttemptId,
) -> TestResult {
    // Step 5: Another anchor edit requests P9 (anchors=9), then P8 finishes late!
    fx.coord.set_input("anchors", 9_i64)?;
    let p9_attempt = fx
        .exec
        .pending_jobs()
        .into_iter()
        .find(|j| j.attempt_id != p8_attempt)
        .ok_or("missing p9")?
        .attempt_id;
    assert!(fx.exec.run_attempt(p8_attempt));
    assert_eq!(
        fx.coord.status("players", ReadMode::Strict)?.freshness,
        Freshness::Unavailable
    );

    // Step 6: P9 finishes -> strict flight resolves against P9 (8+9=17) and S12 -> 1267 Current!
    let strict_export = fx.coord.request_async("flight_145", ReadMode::Strict)?;
    assert!(fx.exec.run_attempt(p9_attempt));
    fx.exec.run_all();
    let final_flight = strict_export.wait()?;
    assert_eq!(final_flight.freshness, Freshness::Current);
    assert_eq!(final_flight.value_as::<i64>(), Some(&1267));
    assert!(final_flight.provisional.is_none());
    assert!(fx.coord.verify_clean("flight_145")?.matches);

    let clean = evaluate_clean(
        &fx.coord.graph(),
        &fx.coord.snapshot(),
        &NodeId::from("flight_145"),
    );
    assert_eq!(
        clean,
        CleanOutcome::Available(ValueEnvelope::new(1267_i64)?)
    );

    // Step 7: Undo anchors back to 8 (retained P8!) -> players hits HistoricalCatalog with 0 runs!
    let player_runs_before_undo = fx.player_runs.load(Ordering::SeqCst);
    fx.coord.set_input("anchors", 8_i64)?;
    let p8_reused = fx.coord.request("players", ReadMode::Strict)?;
    assert_eq!(p8_reused.freshness, Freshness::Current);
    assert_eq!(p8_reused.value_as::<i64>(), Some(&16));
    assert!(p8_reused.reused);
    assert_eq!(
        fx.player_runs.load(Ordering::SeqCst),
        player_runs_before_undo
    );

    // Step 8 (RFC §5 failure + preview coexistence): Trigger a failing player solve (anchors=10)!
    *fx.fail_player
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
    fx.coord.set_input("anchors", 10_i64)?;
    fx.exec.run_all();
    let strict_after_fail = fx.coord.request("flight_145", ReadMode::Strict)?;
    assert_eq!(strict_after_fail.freshness, Freshness::Unavailable);
    assert_eq!(
        strict_after_fail.failure.as_ref().map(|f| f.code.as_str()),
        Some("player_solver_failed")
    );
    let preview_after_fail_req = fx.coord.request_async("flight_145", ReadMode::Preview)?;
    fx.exec.run_all();
    let preview_after_fail = preview_after_fail_req.wait()?;
    assert_eq!(preview_after_fail.freshness, Freshness::Provisional);
    assert!(preview_after_fail.value.is_some());
    assert_eq!(
        preview_after_fail.failure.as_ref().map(|f| f.code.as_str()),
        Some("player_solver_failed")
    );
    assert_eq!(
        preview_after_fail
            .provisional
            .as_ref()
            .map(|p| (p.reason, p.strict_status)),
        Some((ProvisionalReason::UpstreamFailed, StrictReadStatus::Failed))
    );
    Ok(())
}

#[test]
fn a09_worked_edit_shared_preview_strict_export_and_failure_coexistence() -> TestResult {
    let fx = WorkedEditFixture::new()?;

    // Step 1: Establish P7 current (raw=8, mapping=10, players=8+7=15, shots=11 -> flight=1165).
    let req_f = fx.coord.request_async("flight_145", ReadMode::Strict)?;
    let req_e = fx.coord.request_async("events_145", ReadMode::Strict)?;
    fx.exec.run_all();
    let f1 = req_f.wait()?;
    let e1 = req_e.wait()?;
    assert_eq!(f1.freshness, Freshness::Current);
    assert_eq!(f1.value_as::<i64>(), Some(&1165));
    assert_eq!(e1.value_as::<i64>(), Some(&2055));
    assert_eq!(fx.raw_runs.load(Ordering::SeqCst), 1);

    let _player_sub = fx.coord.subscribe("players", ReadMode::Strict)?;

    // Step 2: Anchor edit requests P8 (anchors=8). Raw detections reused (raw_runs stays 1)!
    fx.coord.set_input("anchors", 8_i64)?;
    assert_eq!(fx.raw_runs.load(Ordering::SeqCst), 1);
    assert_eq!(fx.exec.pending_count(), 1);
    let p8_attempt = fx.exec.pending_jobs()[0].attempt_id;
    assert_eq!(fx.exec.pending_jobs()[0].node_id, NodeId::from("players"));

    // Step 3: Bounce corrected (recorded_shots = 12). Automatic events untouched by bounce!
    let events_gen_before_bounce = fx.coord.generation("events_145")?;
    fx.coord.set_input("recorded_shots", 12_i64)?;
    assert_eq!(fx.coord.generation("events_145")?, events_gen_before_bounce);

    // Step 4: Two concurrent preview requests during held P8 share ONE provisional fit (P7=15, S12)!
    let flights_before = fx.flight_runs.load(Ordering::SeqCst);
    let p_req1 = fx.coord.request_async("flight_145", ReadMode::Preview)?;
    let p_req2 = fx.coord.request_async("flight_145", ReadMode::Preview)?;
    let prov_jobs: Vec<_> = fx
        .exec
        .pending_jobs()
        .into_iter()
        .filter(|j| j.is_provisional)
        .collect();
    assert_eq!(prov_jobs.len(), 1);
    assert!(fx.exec.run_attempt(prov_jobs[0].attempt_id));
    let pr1 = p_req1.wait()?;
    let pr2 = p_req2.wait()?;
    assert_eq!(fx.flight_runs.load(Ordering::SeqCst), flights_before + 1);
    for pr in [&pr1, &pr2] {
        assert_eq!(pr.freshness, Freshness::Provisional);
        assert_eq!(pr.value_as::<i64>(), Some(&1265));
        let info = pr.provisional.as_ref().ok_or("missing provisional info")?;
        assert_eq!(info.strict_status, StrictReadStatus::Pending);
        assert_eq!(info.desired_inputs.len(), 1);
        assert_eq!(info.desired_inputs[0].upstream, NodeId::from("players"));
        assert!(info.actual_inputs[&"players".into()].is_provisional);
        assert!(!info.actual_inputs[&"shots".into()].is_provisional);
    }
    let pr3 = fx.coord.request("flight_145", ReadMode::Preview)?;
    assert_eq!(fx.flight_runs.load(Ordering::SeqCst), flights_before + 1);
    assert_eq!(pr3.freshness, Freshness::Provisional);
    assert!(pr3.provisional.as_ref().is_some_and(|i| i.reused_preview));

    let strict_status = fx.coord.status("flight_145", ReadMode::Strict)?;
    assert_eq!(strict_status.freshness, Freshness::Unavailable);
    assert!(strict_status.value.is_none());
    assert!(matches!(
        strict_status.work_status,
        WorkStatus::PendingUpstream { .. }
    ));
    let no_rule_status = fx.coord.status("strict_only_flight", ReadMode::Preview)?;
    assert_eq!(no_rule_status.freshness, Freshness::Unavailable);

    verify_a09_supersession_undo_and_failure(&fx, p8_attempt)
}

// ============================================================================
// A15 — 50 concurrent compatible requests, partial & final cancellation, retry coalescing
// ============================================================================

#[test]
fn a15_fifty_concurrent_requests_coalesce_and_cancellation_semantics() -> TestResult {
    let runs = Arc::new(AtomicUsize::new(0));
    let graph = build_unary_graph(Arc::clone(&runs))?;
    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        graph,
        Catalog::new(),
        CoordinatorConfig::new(),
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;

    // Launch 50 concurrent compatible requests -> MUST start exactly ONE attempt!
    let barrier = Arc::new(Barrier::new(50));
    let handles: Vec<_> = (0..50)
        .map(|_| {
            let c = coord.clone();
            let b = Arc::clone(&barrier);
            thread::spawn(move || {
                b.wait();
                c.request_async("y", ReadMode::Strict)
            })
        })
        .collect();

    let mut reqs = Vec::with_capacity(50);
    for h in handles {
        reqs.push(h.join().map_err(|_| "thread panicked")??);
    }
    assert_eq!(exec.pending_count(), 1);
    let only_attempt = exec.pending_jobs()[0].attempt_id;
    assert!(reqs.iter().all(|r| r.attempt_id() == Some(only_attempt)));

    // Cancel 10 of the 50 requests -> remaining 40 keep the attempt alive (NOT cancelled)!
    for r in reqs.drain(..10) {
        assert!(r.cancel());
        assert!(matches!(
            r.wait(),
            Err(CoordinatorError::RequestCancelled { .. })
        ));
    }
    assert!(!exec.pending_jobs()[0].is_cancelled);

    // Complete the single attempt -> all 40 remaining consumers receive 10 from ONE execution!
    assert!(exec.run_attempt(only_attempt));
    for r in reqs {
        let snap = r.wait()?;
        assert_eq!(snap.freshness, Freshness::Current);
        assert_eq!(snap.value_as::<i64>(), Some(&10));
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // Now test FINAL cancellation: edit x=2, start 2 consumers, cancel both -> prevents publication!
    coord.set_input("x", 2_i64)?;
    let r1 = coord.request_async("y", ReadMode::Strict)?;
    let r2 = coord.request_async("y", ReadMode::Strict)?;
    assert_eq!(exec.pending_count(), 1);
    let att2 = exec.pending_jobs()[0].attempt_id;
    assert!(r1.cancel());
    assert!(!exec.pending_jobs()[0].is_cancelled);
    assert!(r2.cancel());
    assert!(exec.pending_jobs()[0].is_cancelled);

    // Even if worker ignores cancellation and returns a value, it MUST NOT publish or cache!
    assert!(exec.complete_attempt(
        att2,
        ExecutionOutcome::Completed(ValueEnvelope::new(20_i64)?)
    ));
    assert_eq!(
        coord.status("y", ReadMode::Strict)?.freshness,
        Freshness::Unavailable
    );
    assert_eq!(coord.inspect_catalog().validated_count, 1); // Only x=1 from before
    Ok(())
}

#[test]
fn a15_failure_preservation_bounded_auto_retry_and_explicit_retry_coalescing() -> TestResult {
    let attempts = Arc::new(AtomicUsize::new(0));
    let mode = Arc::new(Mutex::new("permanent"));

    let mut b = GraphBuilder::with_workspace("ws");
    b.add_input_with_value("x", 5_i64)?;
    let att_cnt = Arc::clone(&attempts);
    let m = Arc::clone(&mode);
    b.register_computation(
        ComputationDefinition::builder::<i64>("flaky", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(move |inv| {
                let n = att_cnt.fetch_add(1, Ordering::SeqCst) + 1;
                let cur = *m.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                match cur {
                    "permanent" => Err(ComputationError::execution_failed("fatal", "bad input")),
                    "temp_twice" if n < 3 => {
                        Err(ComputationError::temporary_failure("busy", "try again"))
                    }
                    _ => Ok(*inv.get::<i64>("x")? * 3),
                }
            })?,
    );
    b.add_node(NodeBuilder::new("y", "flaky").bind("x", "x"));

    let exec = ManualExecutor::new();
    let clock = Arc::new(ManualClock::new());
    let config = CoordinatorConfig::new().node_policy(
        "y",
        NodePolicy::new().retry(RetryPolicy::bounded(2, Duration::from_millis(50))),
    );
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        config,
        Arc::clone(&exec) as Arc<_>,
        Arc::clone(&clock) as Arc<_>,
    )?;

    // 1. Non-retryable failure stays failed across repeated reads without restarting work!
    let r1 = coord.request_async("y", ReadMode::Strict)?;
    assert_eq!(exec.run_all(), 1);
    let s1 = r1.wait()?;
    assert_eq!(s1.freshness, Freshness::Unavailable);
    assert_eq!(s1.failure.as_ref().map(|f| f.code.as_str()), Some("fatal"));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    // Second request for unchanged inputs MUST NOT re-execute!
    let s2 = coord.request("y", ReadMode::Strict)?;
    assert_eq!(s2.failure.as_ref().map(|f| f.code.as_str()), Some("fatal"));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(exec.pending_count(), 0);

    // 2. Concurrent explicit retries start AT MOST ONE new attempt (coalescing; A15)!
    *mode
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = "ok";
    let retry1 = coord.retry("y")?;
    let retry2 = coord.retry("y")?;
    assert_eq!(exec.pending_count(), 1);
    assert_eq!(retry1.attempt_id(), retry2.attempt_id());
    assert_eq!(exec.run_all(), 1);
    assert_eq!(retry1.wait()?.value_as::<i64>(), Some(&15));
    assert_eq!(retry2.wait()?.value_as::<i64>(), Some(&15));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);

    // 3. Safe temporary failure with bounded auto-retry + virtual-clock backoff succeeds on 3rd try!
    attempts.store(0, Ordering::SeqCst);
    *mode
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = "temp_twice";
    coord.set_input("x", 6_i64)?;
    let r_auto = coord.request_async("y", ReadMode::Strict)?;
    assert_eq!(exec.run_all(), 1); // Try 1 fails (retryable), schedules backoff at t=50ms.
    assert!(!r_auto.is_done());
    assert_eq!(exec.pending_count(), 0);

    clock.advance(Duration::from_millis(49));
    assert_eq!(coord.poll_timers(), 0);
    clock.advance(Duration::from_millis(1));
    assert_eq!(coord.poll_timers(), 1);
    assert_eq!(exec.run_all(), 1); // Try 2 fails (retryable), schedules backoff at t=100ms.
    assert!(!r_auto.is_done());

    clock.advance(Duration::from_millis(50));
    assert_eq!(coord.poll_timers(), 1);
    assert_eq!(exec.run_all(), 1); // Try 3 succeeds (18)!
    assert_eq!(r_auto.wait()?.value_as::<i64>(), Some(&18));
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    Ok(())
}

// ============================================================================
// A17 — All 5 execution policies: Immediate, OnDemand, Manual, LatestOnly, Debounced
// ============================================================================

#[test]
fn a17_manual_on_demand_and_latest_only_policies() -> TestResult {
    // 1. Manual: subscribe + edits run ZERO work; explicit trigger runs once.
    {
        let runs = Arc::new(AtomicUsize::new(0));
        let exec = ManualExecutor::new();
        let coord = Coordinator::with_adapters(
            build_unary_graph(Arc::clone(&runs))?,
            Catalog::new(),
            CoordinatorConfig::new()
                .node_policy("y", NodePolicy::new().execution(ExecutionPolicy::Manual)),
            Arc::clone(&exec) as Arc<_>,
            Arc::new(ManualClock::new()),
        )?;
        let sub = coord.subscribe("y", ReadMode::Strict)?;
        coord.set_input("x", 2_i64)?;
        coord.set_input("x", 3_i64)?;
        assert_eq!(exec.pending_count(), 0);
        assert_eq!(sub.snapshot()?.work_status, WorkStatus::Idle);
        let trig = coord.trigger("y")?;
        assert_eq!(exec.pending_count(), 1);
        exec.run_all();
        assert_eq!(trig.wait()?.value_as::<i64>(), Some(&30));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    // 2. OnDemand: edits notify subscriber stale without launching background work.
    {
        let runs = Arc::new(AtomicUsize::new(0));
        let exec = ManualExecutor::new();
        let coord = Coordinator::with_adapters(
            build_unary_graph(Arc::clone(&runs))?,
            Catalog::new(),
            CoordinatorConfig::new()
                .node_policy("y", NodePolicy::new().execution(ExecutionPolicy::OnDemand)),
            Arc::clone(&exec) as Arc<_>,
            Arc::new(ManualClock::new()),
        )?;
        let sub = coord.subscribe("y", ReadMode::Strict)?;
        exec.run_all();
        assert_eq!(sub.snapshot()?.value_as::<i64>(), Some(&10));
        coord.set_input("x", 4_i64)?;
        assert_eq!(exec.pending_count(), 0);
        let req = coord.request_async("y", ReadMode::Strict)?;
        assert_eq!(exec.pending_count(), 1);
        exec.run_all();
        assert_eq!(req.wait()?.value_as::<i64>(), Some(&40));
    }

    // 3. LatestOnly: 50 rapid edits while 1st attempt is running collapse into ONLY 2 jobs!
    {
        let runs = Arc::new(AtomicUsize::new(0));
        let exec = ManualExecutor::new();
        let coord = Coordinator::with_adapters(
            build_unary_graph(Arc::clone(&runs))?,
            Catalog::new(),
            CoordinatorConfig::new().node_policy(
                "y",
                NodePolicy::new().execution(ExecutionPolicy::LatestOnly),
            ),
            Arc::clone(&exec) as Arc<_>,
            Arc::new(ManualClock::new()),
        )?;
        let sub = coord.subscribe("y", ReadMode::Strict)?;
        assert_eq!(exec.pending_count(), 1);
        for v in 2..=50_i64 {
            coord.set_input("x", v)?;
        }
        assert_eq!(exec.pending_count(), 1);
        exec.run_next();
        assert_eq!(exec.pending_count(), 1);
        exec.run_next();
        assert_eq!(exec.pending_count(), 0);
        assert_eq!(sub.snapshot()?.value_as::<i64>(), Some(&500));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    Ok(())
}

#[test]
fn a17_debounced_virtual_and_realtime_policies() -> TestResult {
    // 4. Debounced: burst of edits resets quiet window; fires ONCE after delay elapses!
    {
        let runs = Arc::new(AtomicUsize::new(0));
        let exec = ManualExecutor::new();
        let clock = Arc::new(ManualClock::new());
        let coord = Coordinator::with_adapters(
            build_unary_graph(Arc::clone(&runs))?,
            Catalog::new(),
            CoordinatorConfig::new().node_policy(
                "y",
                NodePolicy::new().execution(ExecutionPolicy::Debounced {
                    delay: Duration::from_millis(100),
                }),
            ),
            Arc::clone(&exec) as Arc<_>,
            Arc::clone(&clock) as Arc<_>,
        )?;
        let sub = coord.subscribe("y", ReadMode::Strict)?;
        assert_eq!(exec.pending_count(), 0);
        clock.advance(Duration::from_millis(60));
        coord.set_input("x", 2_i64)?;
        clock.advance(Duration::from_millis(60));
        assert_eq!(coord.poll_timers(), 0);
        assert_eq!(exec.pending_count(), 0);
        assert!(matches!(
            sub.snapshot()?.work_status,
            WorkStatus::Debouncing { .. }
        ));

        clock.advance(Duration::from_millis(40));
        assert_eq!(coord.poll_timers(), 1);
        assert_eq!(exec.pending_count(), 1);
        exec.run_all();
        assert_eq!(sub.snapshot()?.value_as::<i64>(), Some(&20));
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    // 5. Real-time SystemClock debounce wakes automatically without manual poll_timers().
    {
        let runs = Arc::new(AtomicUsize::new(0));
        let coord = Coordinator::with_config(
            build_unary_graph(Arc::clone(&runs))?,
            CoordinatorConfig::new().node_policy(
                "y",
                NodePolicy::new().execution(ExecutionPolicy::Debounced {
                    delay: Duration::from_millis(25),
                }),
            ),
        )?;
        let sub = coord.subscribe("y", ReadMode::Strict)?;
        coord.set_input("x", 9_i64)?;
        let mut saw_published = false;
        while let Some(ev) = sub.recv_timeout(Duration::from_secs(2)) {
            if matches!(ev.kind, EventKind::ResultPublished { .. }) {
                saw_published = true;
                break;
            }
        }
        assert!(saw_published);
        assert_eq!(sub.snapshot()?.value_as::<i64>(), Some(&90));
        coord.shutdown();
    }

    Ok(())
}

// ============================================================================
// A14 — Bounded queues, preview cache LRU eviction, and event buffer lag recovery
// ============================================================================

#[test]
fn a14_bounded_queue_saturation_preview_eviction_and_event_lag_recovery() -> TestResult {
    // 1. Bounded queue saturation (max_concurrency=1, max_queue_size=2).
    let mut b = GraphBuilder::with_workspace("ws");
    for i in 0..4 {
        b.add_input_with_value(format!("in_{i}"), i64::from(i))?;
    }
    b.register_computation(
        ComputationDefinition::builder::<i64>("id", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")?))?,
    );
    for i in 0..4 {
        b.add_node(
            NodeBuilder::new(format!("n_{i}"), "id")
                .scope(Scope::keyed("slot", i.to_string())?)
                .bind("x", format!("in_{i}")),
        );
    }
    let exec = ManualExecutor::new();
    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        CoordinatorConfig::new()
            .max_concurrency(1)
            .max_queue_size(2),
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;
    let _r0 = coord.request_async("n_0", ReadMode::Strict)?; // Running (slot 1/1)
    let _r1 = coord.request_async("n_1", ReadMode::Strict)?; // Queued (1/2)
    let _r2 = coord.request_async("n_2", ReadMode::Strict)?; // Queued (2/2)
    let sat = coord.request_async("n_3", ReadMode::Strict);
    assert!(matches!(
        sat,
        Err(CoordinatorError::QueueSaturated {
            capacity: 2,
            queued: 2
        })
    ));
    assert_eq!(exec.pending_count(), 1);
    exec.run_all();

    // 2. Bounded preview cache LRU eviction (capacity = 2) stays separate from Catalog.
    let mut pb = GraphBuilder::with_workspace("ws");
    pb.add_input_with_value("shot", 1_i64)?;
    pb.add_input_with_value("player", 7_i64)?;
    pb.register_computation(
        ComputationDefinition::builder::<i64>("fit", SemanticVersion::new(1, 0, 0))
            .input::<i64>("shot")
            .optional_input::<i64>("player")
            .build(|inv| {
                Ok(*inv.get::<i64>("shot")? * 10
                    + inv.get_optional::<i64>("player")?.copied().unwrap_or(0))
            })?,
    );
    pb.add_node(
        NodeBuilder::new("flight", "fit")
            .bind("shot", "shot")
            .bind("player", "player"),
    );
    let p_coord = Coordinator::with_config(
        pb.build()?,
        CoordinatorConfig::new()
            .max_preview_entries(2)
            .max_event_buffer(2)
            .node_policy(
                "flight",
                NodePolicy::new().preview(PreviewRule::for_ports(["player"])),
            ),
    )?;
    let _ = p_coord.request("flight", ReadMode::Strict)?;
    assert_eq!(p_coord.inspect_catalog().validated_count, 1);

    // Hold player pending and generate 3 distinct previews -> 1 eviction, catalog STILL 1!
    p_coord.set_input_unavailable(
        "player",
        UnavailabilityReason::Pending {
            desired: Some("P8".to_owned()),
        },
    )?;
    let sub = p_coord.subscribe("flight", ReadMode::Preview)?;
    let init_prev = p_coord.request("flight", ReadMode::Preview)?;
    assert_eq!(init_prev.value_as::<i64>(), Some(&17));
    for shot in [2_i64, 3, 4] {
        p_coord.set_input("shot", shot)?;
        let snap = p_coord.request("flight", ReadMode::Preview)?;
        assert_eq!(snap.freshness, Freshness::Provisional);
        assert_eq!(snap.value_as::<i64>(), Some(&(shot * 10 + 7)));
    }
    let prev_insp = p_coord.inspect_previews();
    assert_eq!(prev_insp.capacity, 2);
    assert_eq!(prev_insp.entry_count, 2);
    assert_eq!(prev_insp.eviction_count, 2);
    assert_eq!(p_coord.inspect_catalog().validated_count, 1); // Zero provisional pollution!

    // 3. Bounded subscriber event buffer overflows gracefully and recovers via snapshot()!
    let mut saw_lagged = false;
    while let Some(ev) = sub.try_recv() {
        if matches!(ev.kind, EventKind::EventsLagged { dropped } if dropped > 0) {
            saw_lagged = true;
        }
    }
    assert!(saw_lagged);
    assert_eq!(sub.snapshot()?.value_as::<i64>(), Some(&47));
    p_coord.shutdown();
    Ok(())
}

// ============================================================================
// A13 & A16 — Async Future polling, progress, redaction, drop safety, clean verification
// ============================================================================

#[test]
fn a13_a16_async_futures_progress_drop_safety_and_clean_verification() -> TestResult {
    let mut b = GraphBuilder::with_workspace("secure-ws");
    b.add_input_with_value("secret", "private-payload-value".to_owned())?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("measure", SemanticVersion::new(1, 0, 0))
            .input::<String>("s")
            .build_interactive(|inv, ctx| {
                ctx.report_progress(0.5, Some("halfway".to_owned()));
                if ctx.is_cancelled() {
                    return Err(ComputationError::Cancelled);
                }
                Ok(i64::try_from(inv.get::<String>("s")?.len()).unwrap_or(0))
            })?,
    );
    b.add_node(NodeBuilder::new("len", "measure").bind("s", "secret"));

    let coord = Coordinator::with_config(
        b.build()?,
        CoordinatorConfig::new()
            .session_epoch(SessionEpoch(42))
            .node_policy(
                "len",
                NodePolicy::new().execution(ExecutionPolicy::Immediate),
            ),
    )?;
    assert_eq!(coord.session_epoch(), SessionEpoch(42));

    let sub = coord.subscribe("len", ReadMode::Strict)?;
    let fut = coord.request_async("len", ReadMode::Strict)?;
    let snap = block_on(fut)?;
    assert_eq!(snap.freshness, Freshness::Current);
    assert_eq!(snap.value_as::<i64>(), Some(&21));

    // Poll async NextEventFuture to observe progress & publication events!
    let mut saw_progress = false;
    let mut saw_published = false;
    while let Some(ev) = sub.try_recv() {
        match ev.kind {
            EventKind::Progress { fraction, .. } if (fraction - 0.5).abs() < 1e-6 => {
                saw_progress = true;
            }
            EventKind::ResultPublished {
                freshness: Freshness::Current,
                ..
            } => {
                saw_published = true;
            }
            _ => {}
        }
    }
    assert!(saw_progress && saw_published);

    // Async next_event resolves to None cleanly when detached!
    let next_fut = sub.next_event();
    sub.detach();
    assert!(block_on(next_fut).is_none());
    assert_eq!(coord.subscription_count(), 0);

    // Verify clean matches AND never leaks raw input payload in metadata/inspections (A13)!
    assert!(coord.verify_clean("len")?.matches);
    #[cfg(feature = "serde")]
    {
        let meta_json = serde_json::to_string(&snap.metadata())?;
        let graph_json = serde_json::to_string(&coord.inspect_graph())?;
        let cat_json = serde_json::to_string(&coord.inspect_catalog())?;
        for blob in [meta_json, graph_json, cat_json] {
            assert!(!blob.contains("private-payload-value"));
        }
    }

    // Verify drop safety on unfinished RequestHandle cancels work cleanly (A16).
    let exec = ManualExecutor::new();
    let coord2 = Coordinator::with_adapters(
        coord.graph(),
        Catalog::new(),
        CoordinatorConfig::new(),
        Arc::clone(&exec) as Arc<_>,
        Arc::new(ManualClock::new()),
    )?;
    {
        let dropped_handle = coord2.request_async("len", ReadMode::Strict)?;
        assert_eq!(exec.pending_count(), 1);
        assert!(!exec.pending_jobs()[0].is_cancelled);
        drop(dropped_handle);
    }
    assert!(exec.pending_jobs()[0].is_cancelled);
    exec.run_all();
    assert_eq!(coord2.active_attempt_count(), 0);

    coord.shutdown();
    Ok(())
}

#[test]
fn a13_verify_clean_detects_mismatch_without_mutating_catalog() -> TestResult {
    let mut b3 = GraphBuilder::with_workspace("v");
    b3.add_input_with_value("a", 5_i64)?;
    b3.register_computation(
        ComputationDefinition::builder::<i64>("dbl", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
    );
    b3.add_node(NodeBuilder::new("c", "dbl").bind("x", "a"));
    let coord3 = Coordinator::new(b3.build()?)?;
    let initial = coord3.request("c", ReadMode::Strict)?;
    let key = initial.computation_key.ok_or("missing key")?;
    coord3.clear_catalog();
    let mut deps = BTreeMap::new();
    deps.insert(
        "x".into(),
        exact_dependency_evidence(Some("a".into()), &ValueEnvelope::new(5_i64)?)?,
    );
    let wrong_art =
        coord3.record_external_evidence("c", key, ValueEnvelope::new(999_i64)?, deps)?;
    let reused_wrong = coord3.request("c", ReadMode::Strict)?;
    assert_eq!(reused_wrong.artifact_id, Some(wrong_art));
    let check = coord3.verify_clean("c")?;
    assert!(!check.matches);
    assert_eq!(check.current_artifact, Some(wrong_art));
    assert_eq!(
        check.clean_artifact,
        Some(ValueEnvelope::new(10_i64)?.artifact_id())
    );
    assert_eq!(
        coord3.inspect_provenance("c").map(|p| p.artifact_id),
        Some(wrong_art)
    );
    coord3.shutdown();
    Ok(())
}

// ============================================================================
// A06 / A07 — Interactive change pruning & multithreaded stress test
// ============================================================================

#[test]
fn a06_interactive_change_pruning_and_multithreaded_stress() -> TestResult {
    let downstream_runs = Arc::new(AtomicUsize::new(0));
    let mut b = GraphBuilder::with_workspace("stress");
    b.add_input_with_value("raw", 20_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("quant", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? / 4))?,
    );
    let dr = Arc::clone(&downstream_runs);
    b.register_computation(
        ComputationDefinition::builder::<i64>("post", SemanticVersion::new(1, 0, 0))
            .input::<i64>("q")
            .build(move |inv| {
                dr.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("q")? * 100)
            })?,
    );
    b.add_node(NodeBuilder::new("q", "quant").bind("x", "raw"));
    b.add_node(NodeBuilder::new("out", "post").bind("q", "q"));

    let coord = Coordinator::with_adapters(
        b.build()?,
        Catalog::new(),
        CoordinatorConfig::new().max_concurrency(4),
        Arc::new(ThreadPoolExecutor::new(4)),
        Arc::new(tokeiflow::SystemClock::new()),
    )?;

    let r1 = coord.request("out", ReadMode::Strict)?;
    assert_eq!(r1.value_as::<i64>(), Some(&500));
    assert_eq!(downstream_runs.load(Ordering::SeqCst), 1);

    // Equivalent edit (20 -> 21, still quant=5): downstream does NOT re-run and records PrunedEdge!
    coord.set_input("raw", 21_i64)?;
    let r2 = coord.request("out", ReadMode::Strict)?;
    assert_eq!(r2.value_as::<i64>(), Some(&500));
    assert_eq!(downstream_runs.load(Ordering::SeqCst), 1);
    assert_eq!(r2.pruned_edges.len(), 1);
    assert_eq!(r2.pruned_edges[0].upstream, NodeId::from("q"));

    // Multi-threaded stress: concurrent edits, strict/preview reads, subscribes, detaches, cancels!
    let mut threads = Vec::new();
    for tid in 0..8_i64 {
        let c = coord.clone();
        threads.push(thread::spawn(move || {
            for step in 0..25_i64 {
                let val = ((tid * 7 + step) % 16) * 4;
                let _ = c.set_input("raw", val);
                let _ = c.status("out", ReadMode::Strict);
                if let Ok(handle) = c.request_async("out", ReadMode::Strict) {
                    if step % 3 == 0 {
                        let _ = handle.cancel();
                    } else {
                        let _ = handle.wait_timeout(Duration::from_secs(2));
                    }
                }
                if let Ok(sub) = c.subscribe("out", ReadMode::Preview) {
                    let _ = sub.snapshot();
                    sub.detach();
                }
            }
        }));
    }
    for t in threads {
        t.join().map_err(|_| "stress thread panicked")?;
    }

    // Final quiescent evaluation MUST match independent clean oracle 100%!
    coord.set_input("raw", 40_i64)?;
    let final_snap = coord.request("out", ReadMode::Strict)?;
    assert_eq!(final_snap.freshness, Freshness::Current);
    assert_eq!(final_snap.value_as::<i64>(), Some(&1000));
    assert!(coord.verify_clean("out")?.matches);
    assert_eq!(coord.subscription_count(), 0);
    coord.shutdown();
    Ok(())
}

/// A forced request runs each reachable node once and then completes, also when several upstream
/// nodes finish at different times, when one fails, and in a transient scope.
#[test]
fn forced_subgraph_requests_run_each_node_once_and_finish() -> TestResult {
    let calls = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
    let fail = Arc::new(AtomicBool::new(false));
    let mut b = GraphBuilder::with_workspace("forced");
    b.add_input_with_value("a", 1_i64)?;
    let (counter, failing) = (Arc::clone(&calls), Arc::clone(&fail));
    b.register_computation(
        ComputationDefinition::builder::<i64>("add", SemanticVersion::default())
            .input::<i64>("x")
            .input::<i64>("y")
            .build(move |inv| {
                let node = inv.target().node.to_string();
                if node == "right" && failing.load(Ordering::SeqCst) {
                    return Err(ComputationError::execution_failed(
                        "broken",
                        "forced failure",
                    ));
                }
                *counter
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .entry(node)
                    .or_default() += 1;
                Ok(*inv.get::<i64>("x")? + *inv.get::<i64>("y")?)
            })?,
    );
    for (node, x, y) in [
        ("left", "a", "a"),
        ("right", "a", "left"),
        ("target", "left", "right"),
    ] {
        b.add_node(NodeBuilder::new(node, "add").bind("x", x).bind("y", y));
    }
    let coord = Coordinator::new(b.build()?)?;
    let force = RequestOptions::strict().force(ForceMode::ReachableSubgraph);
    let limit = Duration::from_secs(20);
    for round in 1..=3 {
        let snapshot = coord
            .request_async_with("target", force)?
            .wait_timeout(limit)?;
        assert!(snapshot.is_current());
        let calls = calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(calls.values().copied().collect::<Vec<_>>(), [round; 3]);
    }

    let scope = coord.begin_transient_scope()?;
    scope.set_input("a", 2_i64)?;
    let options = RequestOptions::preview().force(ForceMode::ReachableSubgraph);
    let snapshot = scope
        .request_async_with("target", options)?
        .wait_timeout(limit)?;
    assert_eq!(
        snapshot
            .value
            .and_then(|v| v.downcast_ref::<i64>().copied()),
        Some(10)
    );
    scope.discard();

    // A failing node is not forced again either.
    fail.store(true, Ordering::SeqCst);
    coord
        .request_async_with("target", force)?
        .wait_timeout(limit)?;
    assert_eq!(coord.active_attempt_count(), 0);
    Ok(())
}

/// A preview request that waited for upstream work completes when that work leaves nothing to
/// show, here because the upstream node failed.
#[test]
fn preview_requests_finish_when_upstream_work_ends_without_a_result() -> TestResult {
    let mut b = GraphBuilder::with_workspace("preview-terminal");
    b.add_input_with_value("a", 1_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("broken", SemanticVersion::default())
            .input::<i64>("x")
            .build(|_| -> Result<i64, _> {
                Err(ComputationError::execution_failed("broken", "always fails"))
            })?,
    );
    b.add_node(NodeBuilder::new("up", "broken").bind("x", "a"));
    b.add_node(NodeBuilder::new("down", "broken").bind("x", "up"));
    let coord = Coordinator::new(b.build()?)?;
    let snapshot = coord
        .request_async("down", ReadMode::Preview)?
        .wait_timeout(Duration::from_secs(5))?;
    assert_eq!(snapshot.freshness, Freshness::Unavailable);
    assert!(snapshot.value.is_none());
    Ok(())
}

/// `verify_clean` must traverse deep dependency chains iteratively so valid graphs cannot
/// trigger a call-stack overflow on bounded worker or host threads.
#[test]
fn verify_clean_handles_deep_chain_without_stack_overflow() -> TestResult {
    const DEPTH: u32 = 3_000;
    let mut b = GraphBuilder::with_workspace("deep-chain");
    b.add_input_with_value("n0", 0_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("inc", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? + 1))?,
    );
    for i in 1..=DEPTH {
        b.add_node(NodeBuilder::new(format!("n{i}"), "inc").bind("x", format!("n{}", i - 1)));
    }
    let graph = b.build()?;
    let target = format!("n{DEPTH}");
    let expected = ValueEnvelope::new(i64::from(DEPTH))?.artifact_id();
    let coord = Coordinator::new(graph)?;

    let handle = thread::Builder::new().stack_size(512 * 1024).spawn(
        move || -> Result<Option<tokeiflow::ArtifactId>, String> {
            let check = coord
                .verify_clean(target.as_str())
                .map_err(|e| e.to_string())?;
            coord.shutdown();
            Ok(check.clean_artifact)
        },
    )?;
    let clean_artifact = handle
        .join()
        .map_err(|_| "verify_clean thread panicked")??;
    assert_eq!(clean_artifact, Some(expected));
    Ok(())
}
