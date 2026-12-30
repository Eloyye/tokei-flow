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
