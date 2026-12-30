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
