//! M8 local profiling (A18): counts match real calls and times follow the injected clock.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokeiflow::{
    Catalog, ComputationDefinition, ComputationError, Coordinator, CoordinatorConfig,
    DependencyGraph, Engine, EvalOptions, ExecutionOutcome, GraphBuilder, ManualClock,
    ManualExecutor, NodeBuilder, NodePolicy, NodeProfile, ProfileReport, ReadMode, SemanticVersion,
    ValueEnvelope,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const MS: u64 = 1_000_000;

/// `x -> half -> total <- y`. Both computations take the time `cost` puts on the clock.
/// `total` fails for 13 and reports cancellation for 14.
fn graph(clock: Option<(Arc<ManualClock>, Duration)>) -> TestResult<(DependencyGraph, Calls)> {
    let calls = Calls::default();
    let mut b = GraphBuilder::with_workspace("profiling");
    b.add_input_with_value("x", 4_i64)?;
    b.add_input_with_value("y", 1_i64)?;
    let (clock_half, half) = (clock.clone(), Arc::clone(&calls.half));
    b.register_computation(
        ComputationDefinition::builder::<i64>("halve", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                half.fetch_add(1, Ordering::SeqCst);
                if let Some((clock, cost)) = &clock_half {
                    clock.advance(*cost);
                }
                Ok(inv.get::<i64>("x")?.div_euclid(2))
            })?,
    );
    let total = Arc::clone(&calls.total);
    b.register_computation(
        ComputationDefinition::builder::<i64>("add", SemanticVersion::default())
            .input::<i64>("a")
            .input::<i64>("b")
            .build(move |inv| {
                total.fetch_add(1, Ordering::SeqCst);
                if let Some((clock, cost)) = &clock {
                    clock.advance(*cost);
                }
                match inv.get::<i64>("a")? + inv.get::<i64>("b")? {
                    13 => Err(ComputationError::execution_failed("unlucky", "13")),
                    14 => Err(ComputationError::Cancelled),
                    sum => Ok(sum),
                }
            })?,
    );
    b.add_node(NodeBuilder::new("half", "halve").bind("x", "x"));
    b.add_node(
        NodeBuilder::new("total", "add")
            .bind("a", "half")
            .bind("b", "y"),
    );
    Ok((b.build()?, calls))
}

#[derive(Default)]
struct Calls {
    half: Arc<AtomicUsize>,
    total: Arc<AtomicUsize>,
}

fn node<'a>(report: &'a ProfileReport, id: &str) -> TestResult<&'a NodeProfile> {
    Ok(report.node(&id.into()).ok_or("node not profiled")?)
}

/// `[completed, failed, cancelled, previews, speculative, reused]`
fn counts(report: &ProfileReport, id: &str) -> TestResult<[u64; 6]> {
    let n = node(report, id)?;
    Ok([
        n.completed,
        n.failed,
        n.cancelled,
        n.previews,
        n.speculative,
        n.reused,
    ])
}

#[test]
fn engine_counts_runs_and_reuse_and_times_them() -> TestResult {
    let clock = Arc::new(ManualClock::new());
    let (graph, calls) = graph(Some((Arc::clone(&clock), Duration::from_millis(3))))?;
    let mut engine = Engine::new(graph);
    assert_eq!(engine.profile(), None);
    engine.evaluate("total")?; // Not counted: profiling is off.
    assert_eq!(engine.stop_profiling(), None);

    engine.start_profiling_with_clock(clock.clone());
    let empty = engine.profile().ok_or("profiling is on")?;
    assert_eq!((empty.elapsed_ns, empty.nodes.len()), (0, 0));

    // Asking again for an answer that nothing has touched is not a reuse decision.
    engine.evaluate("total")?;
    assert_eq!(engine.profile().ok_or("profiling is on")?.nodes.len(), 0);

    engine.set_input("x", 5_i64)?; // Still halves to 2, so `total` is reused.
    engine.evaluate("total")?;
    engine.set_input("x", 4_i64)?; // Undo: both results come from the catalog.
    engine.evaluate("total")?;
    let report = engine.profile().ok_or("profiling is on")?;
    assert_eq!(counts(&report, "half")?, [1, 0, 0, 0, 0, 1]);
    assert_eq!(node(&report, "total")?.runs(), 0);
    assert!(node(&report, "total")?.reused >= 1);

    clock.advance(Duration::from_millis(10)); // Idle time belongs to no computation.
    engine.set_input("x", 24_i64)?; // 12 + 1 fails.
    assert!(engine.evaluate("total").is_err());
    engine.set_input("x", 26_i64)?; // 13 + 1 cancels.
    assert!(engine.evaluate("total").is_err());
    engine.set_input("x", 30_i64)?;
    engine.evaluate_with("total", EvalOptions::force_target())?;

    let report = engine.stop_profiling().ok_or("profiling is on")?;
    assert_eq!(engine.profile(), None);
    let (half, total) = (node(&report, "half")?, node(&report, "total")?);
    assert_eq!((half.kind.as_str(), half.runs()), ("halve", 4));
    assert_eq!((total.completed, total.failed, total.cancelled), (1, 1, 1));
    assert_eq!(half.run_total_ns, 12 * MS);
    assert_eq!((total.run_total_ns, total.run_max_ns), (9 * MS, 3 * MS));
    assert_eq!((total.queued_total_ns, total.previews), (0, 0));
    assert_eq!(report.elapsed_ns, (12 + 9 + 10) * MS);
    // One call each came before profiling started.
    assert_eq!(calls.half.load(Ordering::SeqCst), 1 + 4);
    assert_eq!(calls.total.load(Ordering::SeqCst), 1 + 3);

    engine.start_profiling();
    assert_eq!(engine.profile().ok_or("restarted")?.nodes.len(), 0);
    Ok(())
}

#[test]
fn profiling_does_not_change_what_the_engine_does() -> TestResult {
    let (mut plain, mut profiled) = (Engine::new(graph(None)?.0), Engine::new(graph(None)?.0));
    profiled.start_profiling();
    for x in [4_i64, 5, 24, 4, 26, 9, 5] {
        for engine in [&mut plain, &mut profiled] {
            engine.set_input("x", x)?;
        }
        assert_eq!(plain.plan("total")?, profiled.plan("total")?);
        let (a, b) = (plain.evaluate("total"), profiled.evaluate("total"));
        assert_eq!(format!("{a:?}"), format!("{b:?}"));
    }
    assert_eq!(plain.inspect_catalog(), profiled.inspect_catalog());
    assert_eq!(
        plain.capture_snapshot("s")?,
        profiled.capture_snapshot("s")?
    );
    Ok(())
}

/// A coordinator whose worker and clock move only when the test says so.
fn manual(
    graph: DependencyGraph,
) -> TestResult<(Coordinator, Arc<ManualExecutor>, Arc<ManualClock>)> {
    let (executor, clock) = (ManualExecutor::new(), Arc::new(ManualClock::new()));
    let coord = Coordinator::with_adapters(
        graph,
        Catalog::new(),
        CoordinatorConfig::new()
            .max_concurrency(1)
            .default_policy(NodePolicy::new().allow_speculative(true)),
        Arc::clone(&executor) as Arc<_>,
        Arc::clone(&clock) as Arc<_>,
    )?;
    Ok((coord, executor, clock))
}

#[test]
fn coordinator_separates_queue_wait_from_run_time() -> TestResult {
    let mut b = GraphBuilder::with_workspace("queue");
    b.add_input_with_value("x", 1_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("copy", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")?))?,
    );
    for (id, scope) in [("first", "1"), ("second", "2")] {
        b.add_node(
            NodeBuilder::new(id, "copy")
                .scope(tokeiflow::Scope::keyed("n", scope)?)
                .bind("x", "x"),
        );
    }
    let (coord, executor, clock) = manual(b.build()?)?;
    coord.start_profiling();
    let first = coord.request_async("first", ReadMode::Strict)?;
    let second = coord.request_async("second", ReadMode::Strict)?;
    clock.advance(Duration::from_millis(5));
    assert_eq!(executor.pending_count(), 1);
    executor.run_next();
    clock.advance(Duration::from_millis(7));
    executor.run_next();
    first.wait()?;
    second.wait()?;

    let report = coord.stop_profiling().ok_or("profiling is on")?;
    assert_eq!(coord.profile(), None);
    let (first, second) = (node(&report, "first")?, node(&report, "second")?);
    assert_eq!((first.queued_total_ns, first.run_total_ns), (0, 5 * MS));
    assert_eq!(
        (second.queued_total_ns, second.run_total_ns),
        (5 * MS, 7 * MS)
    );
    assert_eq!((second.queued_max_ns, second.run_max_ns), (5 * MS, 7 * MS));
    assert_eq!(report.elapsed_ns, 12 * MS);
    Ok(())
}

#[test]
fn coordinator_counts_each_way_a_run_can_end() -> TestResult {
    let (coord, executor, _) = manual(graph(None)?.0)?;
    coord.start_profiling();
    let profile = || coord.profile().ok_or("profiling is on");

    let handle = coord.request_async("total", ReadMode::Strict)?;
    executor.run_all();
    handle.wait()?;
    assert_eq!(counts(&profile()?, "half")?, [1, 0, 0, 0, 0, 0]);
    assert_eq!(counts(&profile()?, "total")?, [1, 0, 0, 0, 0, 0]);

    // `half` runs again and gives the same answer. The coordinator steps the graph several
    // times on the way, but `total` was saved once.
    coord.set_input("x", 5_i64)?;
    let handle = coord.request_async("total", ReadMode::Strict)?;
    executor.run_all();
    handle.wait()?;
    assert_eq!(counts(&profile()?, "half")?, [2, 0, 0, 0, 0, 0]);
    assert_eq!(counts(&profile()?, "total")?, [1, 0, 0, 0, 0, 1]);
    // Reading a current answer again is not another reuse.
    coord.request("total", ReadMode::Strict)?;
    assert_eq!(counts(&profile()?, "total")?, [1, 0, 0, 0, 0, 1]);

    coord.set_input("x", 24_i64)?; // 12 + 1 fails.
    let handle = coord.request_async("total", ReadMode::Strict)?;
    executor.run_all();
    assert!(!handle.wait()?.is_current());
    assert_eq!(counts(&profile()?, "total")?, [1, 1, 0, 0, 0, 1]);

    // An edit supersedes a running attempt. It still ran, so it is counted as cancelled.
    coord.set_input("x", 40_i64)?;
    let _handle = coord.request_async("half", ReadMode::Strict)?;
    assert_eq!(executor.pending_count(), 1);
    coord.set_input("x", 42_i64)?;
    executor.run_all();
    let half = counts(&profile()?, "half")?;
    assert_eq!(half[2], 1, "{half:?}");

    // The same applies to a worker that ignores the cancellation and returns a value.
    coord.set_input("x", 44_i64)?;
    let _handle = coord.request_async("half", ReadMode::Strict)?;
    let attempt = executor.pending_jobs()[0].attempt_id;
    coord.set_input("x", 46_i64)?;
    let late = ExecutionOutcome::Completed(ValueEnvelope::new(22_i64)?);
    assert!(executor.complete_attempt(attempt, late));
    let expected = [half[0], half[1], 2, 0, 0, half[5]];
    assert_eq!(counts(&profile()?, "half")?, expected);
    Ok(())
}

#[test]
fn coordinator_labels_previews_and_speculation() -> TestResult {
    let (coord, executor, _) = manual(graph(None)?.0)?;
    coord.start_profiling();
    coord.prefetch("half")?;
    executor.run_all();
    let report = coord.profile().ok_or("profiling is on")?;
    assert_eq!(counts(&report, "half")?, [1, 0, 0, 0, 1, 0]);

    let scope = coord.begin_transient_scope()?;
    scope.set_input("x", 100_i64)?;
    let handle = scope.request_async("half", ReadMode::Strict)?;
    executor.run_all();
    assert!(handle.wait()?.is_transient());
    let report = coord.profile().ok_or("profiling is on")?;
    assert_eq!(counts(&report, "half")?, [2, 0, 0, 1, 1, 0]);
    Ok(())
}

#[test]
fn attempts_admitted_before_profiling_are_left_out() -> TestResult {
    let (coord, executor, clock) = manual(graph(None)?.0)?;
    let handle = coord.request_async("total", ReadMode::Strict)?;
    clock.advance(Duration::from_millis(50));
    coord.start_profiling(); // `half` is already running.
    executor.run_all();
    handle.wait()?;
    let report = coord.profile().ok_or("profiling is on")?;
    assert!(report.node(&"half".into()).is_none());
    assert_eq!(counts(&report, "total")?, [1, 0, 0, 0, 0, 0]);

    // Stopping while an attempt runs, then starting again, must not mix the two sessions.
    coord.set_input("x", 40_i64)?;
    let handle = coord.request_async("total", ReadMode::Strict)?;
    assert!(coord.stop_profiling().is_some());
    coord.start_profiling();
    executor.run_all();
    handle.wait()?;
    let report = coord.profile().ok_or("profiling is on")?;
    assert!(report.node(&"half".into()).is_none());
    assert_eq!(node(&report, "total")?.runs(), 1);
    Ok(())
}

#[test]
fn concurrent_counts_match_the_calls_that_happened() -> TestResult {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut b = GraphBuilder::with_workspace("concurrent");
    b.add_input_with_value("x", 0_i64)?;
    let counted = Arc::clone(&calls);
    b.register_computation(
        ComputationDefinition::builder::<i64>("spread", SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| {
                counted.fetch_add(1, Ordering::SeqCst);
                Ok(inv.get::<i64>("x")? + inv.param::<i64>("n")?)
            })?,
    );
    for n in 0..12_i64 {
        b.add_node(
            NodeBuilder::new(format!("n{n}"), "spread")
                .param("n", n)?
                .bind("x", "x"),
        );
    }
    let coord = Arc::new(Coordinator::new(b.build()?)?);
    coord.start_profiling();
    for round in 0..8_i64 {
        coord.set_input("x", round)?;
        std::thread::scope(|threads| -> TestResult {
            let workers: Vec<_> = (0..4)
                .map(|_| {
                    let coord = Arc::clone(&coord);
                    threads.spawn(move || {
                        (0..12).try_for_each(|n| {
                            coord.request(format!("n{n}"), ReadMode::Strict).map(|_| ())
                        })
                    })
                })
                .collect();
            for worker in workers {
                worker.join().map_err(|_| "worker panicked")??;
            }
            Ok(())
        })?;
    }
    coord.shutdown();
    let report = coord.profile().ok_or("profiling is on")?;
    let runs: u64 = report.nodes.iter().map(NodeProfile::runs).sum();
    assert_eq!(usize::try_from(runs)?, calls.load(Ordering::SeqCst));
    assert_eq!(runs, 12 * 8);
    Ok(())
}
