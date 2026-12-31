//! Replay the same versioned scenario as the installed Python wheel (A16).
#![cfg(feature = "serde")]

use serde_json::{Value, to_value};
use tokeiflow::{
    ComputationDefinition, Engine, GraphBuilder, InputState, NodeBuilder, SemanticVersion,
};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

fn make_engine() -> TestResult<Engine> {
    let mut graph = GraphBuilder::new();
    graph.add_input::<i64>("A");
    graph.add_input::<i64>("B");
    graph.register_computation(
        ComputationDefinition::builder::<i64>("abs", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(inv.get::<i64>("x")?.abs()))?,
    );
    graph.register_computation(
        ComputationDefinition::builder::<i64>("plus", SemanticVersion::default())
            .input::<i64>("x")
            .optional_input::<i64>("y")
            .build(|inv| Ok(inv.get::<i64>("x")? + inv.get_optional::<i64>("y")?.unwrap_or(&0)))?,
    );
    graph.add_node(NodeBuilder::new("C", "abs").bind("x", "A"));
    graph.add_node(NodeBuilder::new("D", "plus").bind("x", "C").bind("y", "B"));
    Ok(Engine::new(graph.build()?))
}

#[test]
fn shared_incremental_v1() -> TestResult<()> {
    let fixture: Value =
        serde_json::from_str(include_str!("../../../fixtures/incremental-v1.json"))?;
    assert_eq!(fixture["version"], 1);
    let mut engine = make_engine()?;
    for step in fixture["steps"].as_array().ok_or("missing steps")? {
        let a = step["a"].as_i64().ok_or("missing input")?;
        engine.set_input("A", a)?;
        let b = match step["b"].as_str() {
            Some("absent") => InputState::IntentionallyAbsent,
            Some("pending") => InputState::pending(Some("1")),
            Some("failed") => InputState::failed("bad", "oops"),
            _ => InputState::available(step["b"].as_i64().ok_or("unknown state")?)?,
        };
        engine.set_input_state("B", b)?;
        let plan = to_value(engine.plan("D")?)?;
        let status = &plan["nodes"]["D"]["status"];
        assert!(
            status
                .get(step["plan"].as_str().ok_or("missing plan")?)
                .is_some()
        );
        let result = engine.evaluate_as::<i64>("D");
        if let Some(reason) = step["blocked"].as_str() {
            let error = to_value(result.err().ok_or("expected blocked evaluation")?)?;
            assert_eq!(error["Blocked"]["reasons"][0][reason]["upstream"], "B");
            continue;
        }
        let report = result?;
        assert_eq!(
            report.value,
            a.abs() + step["b"].as_i64().unwrap_or_default()
        );
        assert_eq!(step["value"], report.value);
        let identity = &fixture["identity_v1"][report.value.to_string()];
        assert_eq!(identity["artifact"], to_value(report.artifact_id)?);
        assert_eq!(identity["key"], to_value(report.computation_key)?);
        assert_eq!(
            step["calls"],
            to_value(report.explanation.executed_nodes())?
        );
        assert_eq!(step["pruned"], report.explanation.pruned_edge_count);
        let status = &to_value(report.explanation)?["nodes"]["D"]["status"];
        let reason = match status.get("Executed") {
            Some(execution) => &execution["miss_reason"],
            None => &status["Reused"]["source"],
        };
        assert_eq!(&step["reason"], reason);
    }
    Ok(())
}

#[test]
fn shared_tooling_v1() -> TestResult<()> {
    let fixture: Value = serde_json::from_str(include_str!("../../../fixtures/tooling-v1.json"))?;
    assert_eq!(fixture["version"], 1);
    let mut engine = make_engine()?;
    engine.start_profiling();
    let mut before: Option<tokeiflow::ProvenanceSnapshot> = None;
    for step in fixture["steps"].as_array().ok_or("missing steps")? {
        engine.set_input("A", step["a"].as_i64().ok_or("missing input")?)?;
        let b = match step["b"].as_i64() {
            Some(value) => InputState::available(value)?,
            None => InputState::IntentionallyAbsent,
        };
        engine.set_input_state("B", b)?;
        if step["request"] == true {
            engine.evaluate("D")?;
        }
        let after = engine.capture_snapshot(step["name"].as_str().ok_or("missing name")?)?;
        if let Some(before) = &before {
            let mut changes = serde_json::Map::new();
            for entry in before.compare(&after).nodes {
                if entry.outcome != tokeiflow::NodeOutcome::Unchanged {
                    let change = to_value((entry.outcome, entry.causes))?;
                    changes.insert(entry.node.to_string(), change);
                }
            }
            assert_eq!(step["changes"], Value::Object(changes), "{}", step["name"]);
        }
        before = Some(after);
    }
    let last = before.ok_or("missing steps")?;
    assert_eq!(fixture["last_records"], to_value(&last.nodes)?);
    for entry in engine.stop_profiling().ok_or("profiling is on")?.nodes {
        assert_eq!(fixture["completed"][entry.node.as_str()], entry.completed);
        assert_eq!(fixture["reused"][entry.node.as_str()], entry.reused);
    }
    Ok(())
}

fn build_interactive_v1_coordinator(
    workspace: &str,
) -> TestResult<(
    tokeiflow::Coordinator,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
)> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokeiflow::{Coordinator, CoordinatorConfig, NodePolicy, PreviewRule, Scope};

    let flight_calls = Arc::new(AtomicUsize::new(0));
    let events_calls = Arc::new(AtomicUsize::new(0));
    let fc = Arc::clone(&flight_calls);
    let ec = Arc::clone(&events_calls);

    let mut graph = GraphBuilder::with_workspace(workspace);
    for input in [
        "ball_path",
        "court_cal",
        "recorded_shots",
        "repeated_frames",
        "players",
    ] {
        graph.add_input::<i64>(input);
    }
    graph.register_computation(
        ComputationDefinition::builder::<i64>("ball_flight", SemanticVersion::default())
            .input::<i64>("ball_path")
            .input::<i64>("court_cal")
            .input::<i64>("recorded_shots")
            .optional_input::<i64>("players")
            .build(move |inv| {
                fc.fetch_add(1, Ordering::SeqCst);
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("ball_path")?
                    + *inv.get::<i64>("court_cal")?
                    + *inv.get::<i64>("recorded_shots")? * 100
                    + p)
            })?,
    );
    graph.register_computation(
        ComputationDefinition::builder::<i64>("automatic_events", SemanticVersion::default())
            .input::<i64>("ball_path")
            .input::<i64>("repeated_frames")
            .optional_input::<i64>("players")
            .build(move |inv| {
                ec.fetch_add(1, Ordering::SeqCst);
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("ball_path")? + *inv.get::<i64>("repeated_frames")? * 1000 + p)
            })?,
    );
    graph.add_node(
        NodeBuilder::new("flight", "ball_flight")
            .selection("seg:145")
            .scope(Scope::keyed("segment", "145")?)
            .bind("ball_path", "ball_path")
            .bind("court_cal", "court_cal")
            .bind("recorded_shots", "recorded_shots")
            .bind("players", "players"),
    );
    graph.add_node(
        NodeBuilder::new("events", "automatic_events")
            .selection("seg:145")
            .scope(Scope::keyed("segment", "145")?)
            .bind("ball_path", "ball_path")
            .bind("repeated_frames", "repeated_frames")
            .bind("players", "players"),
    );

    let config = CoordinatorConfig::new()
        .node_policy(
            "flight",
            NodePolicy::new().preview(PreviewRule::for_ports(["players"])),
        )
        .node_policy(
            "events",
            NodePolicy::new().preview(PreviewRule::for_ports(["players"])),
        );
    Ok((
        Coordinator::with_config(graph.build()?, config)?,
        flight_calls,
        events_calls,
    ))
}

#[test]
fn shared_interactive_v1() -> TestResult<()> {
    use std::sync::atomic::Ordering;
    use tokeiflow::{Freshness, ReadMode, StrictReadStatus};

    let fixture: Value =
        serde_json::from_str(include_str!("../../../fixtures/interactive-v1.json"))?;
    assert_eq!(fixture["version"], 1);
    let (coord, flight_calls, events_calls) =
        build_interactive_v1_coordinator(fixture["workspace"].as_str().ok_or("ws")?)?;
    let mut prev_flight_gen = coord.generation("flight")?;

    for step in fixture["steps"].as_array().ok_or("missing steps")? {
        flight_calls.store(0, Ordering::SeqCst);
        events_calls.store(0, Ordering::SeqCst);

        let inputs = step["inputs"].as_object().ok_or("missing inputs")?;
        for (name, val) in inputs {
            if let Some(n) = val.as_i64() {
                coord.set_input(name.as_str(), n)?;
            } else if let Some(obj) = val.as_object() {
                if let Some(des) = obj.get("pending").and_then(Value::as_str) {
                    coord.set_input_state(name.as_str(), InputState::pending(Some(des)))?;
                } else if let Some(arr) = obj.get("failed").and_then(Value::as_array) {
                    let code = arr[0].as_str().ok_or("code")?;
                    let msg = arr[1].as_str().ok_or("msg")?;
                    coord.set_input_state(name.as_str(), InputState::failed(code, msg))?;
                }
            }
        }

        let expect = &step["expect"];
        let f_strict = coord.request("flight", ReadMode::Strict)?;
        let e_strict = coord.request("events", ReadMode::Strict)?;

        if step["name"] == "undo_recovers_history_with_new_generation" {
            assert!(f_strict.generation > prev_flight_gen);
        }
        prev_flight_gen = f_strict.generation;

        for (snap, key) in [(&f_strict, "flight_strict"), (&e_strict, "events_strict")] {
            let exp = &expect[key];
            assert_eq!(to_value(snap.freshness)?, exp["freshness"]);
            if let Some(v) = exp.get("value").and_then(Value::as_i64) {
                assert_eq!(snap.value_as::<i64>(), Some(&v));
            }
            if let Some(r) = exp.get("reused").and_then(Value::as_bool) {
                assert_eq!(snap.reused, r);
            }
            if let Some(code) = exp.get("failure_code").and_then(Value::as_str) {
                assert_eq!(snap.failure.as_ref().map(|f| f.code.as_str()), Some(code));
            }
        }

        let repeats = usize::try_from(step["repeat_preview_reads"].as_u64().unwrap_or(1))?;
        for (target, key) in [("flight", "flight_preview"), ("events", "events_preview")] {
            let Some(exp) = expect.get(key) else {
                continue;
            };
            let mut last = None;
            for idx in 0..repeats {
                let p = coord.request(target, ReadMode::Preview)?;
                assert_eq!(p.freshness, Freshness::Provisional);
                assert_eq!(p.value_as::<i64>(), exp["value"].as_i64().as_ref());
                let info = p.provisional.as_ref().ok_or("missing provisional")?;
                if let Some(des) = exp.get("desired").and_then(Value::as_str) {
                    assert_eq!(info.desired_inputs[0].desired.as_deref(), Some(des));
                }
                if let Some(ss) = exp.get("strict_status").and_then(Value::as_str) {
                    let expected_ss = match ss {
                        "Pending" => StrictReadStatus::Pending,
                        "Failed" => StrictReadStatus::Failed,
                        _ => StrictReadStatus::Blocked,
                    };
                    assert_eq!(info.strict_status, expected_ss);
                }
                if let Some(code) = exp.get("failure_code").and_then(Value::as_str) {
                    assert_eq!(p.failure.as_ref().map(|f| f.code.as_str()), Some(code));
                }
                if idx > 0 && exp["second_read_reused"].as_bool() == Some(true) {
                    assert!(info.reused_preview);
                }
                last = Some(p);
            }
            assert!(last.is_some());
        }

        assert_eq!(
            flight_calls.load(Ordering::SeqCst),
            usize::try_from(expect["flight_calls"].as_u64().ok_or("fc")?)?
        );
        assert_eq!(
            events_calls.load(Ordering::SeqCst),
            usize::try_from(expect["events_calls"].as_u64().ok_or("ec")?)?
        );
    }

    coord.shutdown();
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn shared_scheduling_v1() -> TestResult<()> {
    use std::time::{Duration, Instant};
    use tokeiflow::{
        CachePolicy, Coordinator, CoordinatorConfig, ExecutionPolicy, Freshness, NodePolicy,
        PoolConfig, PoolId, PrefetchStatus, Priority, ProvisionalReason, ReadMode, WorkStatus,
    };

    let fixture: Value =
        serde_json::from_str(include_str!("../../../fixtures/scheduling-v1.json"))?;
    assert_eq!(fixture["version"], 1);

    let parse_prio = |s: &str| -> Result<Priority, &'static str> {
        match s {
            "background" => Ok(Priority::Background),
            "normal" => Ok(Priority::Normal),
            "high" => Ok(Priority::High),
            "critical" => Ok(Priority::Critical),
            _ => Err("unknown priority"),
        }
    };

    let mut gb =
        GraphBuilder::with_workspace(fixture["workspace"].as_str().ok_or("missing workspace")?);
    let init = fixture["initial_inputs"]
        .as_object()
        .ok_or("missing initial_inputs")?;
    for (k, v) in init {
        gb.add_input_with_value(k.as_str(), v.as_i64().ok_or("input int")?)?;
    }
    gb.register_computation(
        ComputationDefinition::builder::<i64>("double", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? * 2))?,
    );
    gb.register_computation(
        ComputationDefinition::builder::<i64>("shift", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? + 5))?,
    );
    gb.register_computation(
        ComputationDefinition::builder::<i64>("manual_op", SemanticVersion::default())
            .input::<i64>("x")
            .build(|inv| Ok(*inv.get::<i64>("x")? + 100))?,
    );
    gb.register_computation(
        ComputationDefinition::builder::<i64>("uncached", SemanticVersion::default())
            .input::<i64>("x")
            .cache_policy(CachePolicy::Disabled)
            .build(|inv| Ok(*inv.get::<i64>("x")? * 3))?,
    );
    gb.add_node(NodeBuilder::new("interactive_out", "double").bind("x", "x"));
    gb.add_node(NodeBuilder::new("bg_out", "shift").bind("x", "y"));
    gb.add_node(NodeBuilder::new("opt_out", "shift").bind("x", "z"));
    gb.add_node(NodeBuilder::new("manual_out", "manual_op").bind("x", "x"));
    gb.add_node(NodeBuilder::new("uncached_out", "uncached").bind("x", "x"));

    let mut cfg = CoordinatorConfig::new();
    for (pool_name, raw) in fixture["pools"].as_object().ok_or("missing pools")? {
        let mut pc = PoolConfig::new(
            usize::try_from(raw["max_concurrency"].as_u64().ok_or("mc")?)?,
            usize::try_from(raw["max_queue_size"].as_u64().ok_or("mq")?)?,
        );
        if let Some(aging) = raw.get("fairness_aging_steps").and_then(Value::as_u64) {
            pc = pc.fairness_aging_steps(aging);
        }
        if let Some(spec) = raw
            .get("max_speculative_concurrency")
            .and_then(Value::as_u64)
        {
            pc = pc.max_speculative_concurrency(usize::try_from(spec)?);
        }
        cfg = cfg.pool(PoolId::new(pool_name.as_str())?, pc);
    }
    cfg = cfg
        .node_policy(
            "interactive_out",
            NodePolicy::new()
                .pool(PoolId::new("interactive")?)
                .priority(Priority::High)
                .allow_speculative(true),
        )
        .node_policy(
            "bg_out",
            NodePolicy::new()
                .pool(PoolId::new("background")?)
                .priority(Priority::Background)
                .allow_speculative(true),
        )
        .node_policy(
            "opt_out",
            NodePolicy::new()
                .pool(PoolId::new("background")?)
                .priority(Priority::Normal)
                .allow_speculative(false),
        )
        .node_policy(
            "manual_out",
            NodePolicy::new()
                .pool(PoolId::new("interactive")?)
                .execution(ExecutionPolicy::Manual)
                .allow_speculative(true),
        )
        .node_policy(
            "uncached_out",
            NodePolicy::new()
                .pool(PoolId::new("background")?)
                .allow_speculative(true),
        );

    let coord = Coordinator::with_config(gb.build()?, cfg)?;

    for step in fixture["steps"].as_array().ok_or("missing steps")? {
        match step["name"].as_str().ok_or("missing step name")? {
            "verify_initial_pools_and_priorities" => {
                let sched = coord.inspect_scheduler();
                let pool_names: Vec<String> =
                    sched.pools.iter().map(|p| p.pool.to_string()).collect();
                assert_eq!(to_value(&pool_names)?, step["expect_pools"]);
                for (node, prio) in step["expect_priorities"]
                    .as_object()
                    .ok_or("expect_priorities")?
                {
                    assert_eq!(
                        coord.target_priority(node.as_str())?,
                        parse_prio(prio.as_str().ok_or("prio")?)?
                    );
                }
            }
            "dynamic_priority_update_and_clear" => {
                let target = step["target"].as_str().ok_or("target")?;
                coord.set_target_priority(
                    target,
                    parse_prio(step["set_priority"].as_str().ok_or("sp")?)?,
                )?;
                assert_eq!(
                    coord.target_priority(target)?,
                    parse_prio(step["expect_after_set"].as_str().ok_or("eas")?)?
                );
                let prev = coord.clear_target_priority(target)?;
                assert_eq!(
                    prev,
                    Some(parse_prio(step["expect_cleared"].as_str().ok_or("ec")?)?)
                );
                assert_eq!(
                    coord.target_priority(target)?,
                    parse_prio(step["expect_after_clear"].as_str().ok_or("eac")?)?
                );
            }
            "prefetch_authorization_gates" => {
                for item in step["denied"].as_array().ok_or("denied")? {
                    let target = item["target"].as_str().ok_or("t")?;
                    let r = coord.prefetch(target)?;
                    assert_eq!(
                        to_value(r.status())?,
                        serde_json::json!({ "Skipped": item["reason"] })
                    );
                }
                let allowed = step["allowed_target"].as_str().ok_or("at")?;
                let receipt = coord.prefetch(allowed)?;
                let deadline = Instant::now() + Duration::from_secs(3);
                while receipt.status() != PrefetchStatus::Completed {
                    assert!(Instant::now() < deadline, "prefetch did not complete");
                    std::thread::sleep(Duration::from_millis(2));
                }
                let snap = coord.request(allowed, ReadMode::Strict)?;
                assert!(snap.is_current());
                assert!(snap.reused);
                assert_eq!(
                    snap.value_as::<i64>(),
                    step["expect_value"].as_i64().as_ref()
                );
            }
            "transient_scope_isolated_scrub_and_discard" => {
                let target = step["prime_target"].as_str().ok_or("pt")?;
                let primed = coord.request(target, ReadMode::Strict)?;
                assert_eq!(
                    primed.value_as::<i64>(),
                    step["expect_committed"].as_i64().as_ref()
                );
                let scope = coord.begin_transient_scope()?;
                let inp = step["scrub_input"].as_str().ok_or("si")?;
                for item in step["scrub_values"].as_array().ok_or("sv")? {
                    scope.set_input(inp, item["input"].as_i64().ok_or("inp")?)?;
                    let snap = scope.request(target, ReadMode::Strict)?;
                    assert_eq!(snap.freshness, Freshness::Provisional);
                    assert!(snap.is_transient());
                    assert_eq!(
                        snap.provisional.as_ref().map(|p| p.reason),
                        Some(ProvisionalReason::TransientOverride)
                    );
                    assert_eq!(
                        snap.value_as::<i64>(),
                        item["expect_preview"].as_i64().as_ref()
                    );
                    let committed = coord.status(target, ReadMode::Strict)?;
                    assert!(committed.is_current());
                    assert!(!committed.is_transient());
                    assert_eq!(
                        committed.value_as::<i64>(),
                        step["expect_committed"].as_i64().as_ref()
                    );
                }
                let manual = scope.request(
                    step["manual_target"].as_str().ok_or("mt")?,
                    ReadMode::Strict,
                )?;
                assert_eq!(manual.work_status, WorkStatus::Idle);
                scope.discard();
                assert!(scope.is_closed());
                assert_eq!(coord.active_transient_scope_count(), 0);
                assert_eq!(
                    coord.status(target, ReadMode::Strict)?.value_as::<i64>(),
                    step["expect_committed_after_discard"].as_i64().as_ref()
                );
                assert!(coord.verify_clean(target)?.matches);
            }
            "transient_scope_commit_promotes_atomically" => {
                let target = step["target"].as_str().ok_or("t")?;
                let scope = coord.begin_transient_scope()?;
                scope.set_input(
                    step["override_input"].as_str().ok_or("oi")?,
                    step["override_value"].as_i64().ok_or("ov")?,
                )?;
                let preview = scope.request(target, ReadMode::Strict)?;
                assert!(preview.is_transient());
                assert_eq!(
                    preview.value_as::<i64>(),
                    step["expect_preview"].as_i64().as_ref()
                );
                assert_eq!(
                    coord.status(target, ReadMode::Strict)?.value_as::<i64>(),
                    step["expect_committed_before"].as_i64().as_ref()
                );
                scope.commit()?;
                let after = coord.request(target, ReadMode::Strict)?;
                assert!(after.is_current());
                assert!(!after.is_transient());
                assert_eq!(
                    after.value_as::<i64>(),
                    step["expect_committed_after"].as_i64().as_ref()
                );
                assert!(coord.verify_clean(target)?.matches);
            }
            "prefetch_window_declarative_replacement" => {
                let upd = &step["update_input"];
                coord.set_input(
                    upd["node"].as_str().ok_or("n")?,
                    upd["value"].as_i64().ok_or("v")?,
                )?;
                let win: Vec<String> = step["window"]
                    .as_array()
                    .ok_or("w")?
                    .iter()
                    .map(|v| v.as_str().map(str::to_owned).ok_or("str"))
                    .collect::<Result<_, _>>()?;
                let receipts = coord.set_prefetch_window(win.clone())?;
                assert_eq!(receipts.len(), win.len());
                let snap = coord.request(win[0].as_str(), ReadMode::Strict)?;
                assert_eq!(
                    snap.value_as::<i64>(),
                    step["expect_value"].as_i64().as_ref()
                );
                assert!(
                    coord
                        .set_prefetch_window(std::iter::empty::<&str>())?
                        .is_empty()
                );
            }
            other => return Err(format!("unknown step {other}").into()),
        }
    }

    coord.shutdown();
    Ok(())
}
