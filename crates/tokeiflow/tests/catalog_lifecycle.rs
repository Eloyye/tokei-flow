//! Regression tests for evidence lifetime across edits, invalidation and graph rebuilds.
use tokeiflow::{
    ComputationDefinition, DependencyEvidence, DependencyGraph, Engine, EvalError, EvalOptions,
    GraphBuilder, NodeBuilder, NodeEvaluationStatus, NodeId, PlanOutcome, PortName, Scope,
    SemanticVersion, ValueEnvelope,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn graph() -> Result<DependencyGraph, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::with_workspace("ws");
    b.add_input_with_value("source", 2_i64)?;
    b.add_input_with_value("other", 0_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("double", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(|inv| Ok(2 * inv.get::<i64>("x")?))?,
    );
    for (id, scope) in [("a", "1"), ("alias", "1"), ("b", "2")] {
        b.add_node(
            NodeBuilder::new(id, "double")
                .bind("x", "source")
                .scope(Scope::keyed("segment", scope)?),
        );
    }
    b.add_node(NodeBuilder::new("out", "double").bind("x", "alias"));
    Ok(b.build()?)
}

#[test]
fn artifact_is_available_until_the_last_validated_reference_disappears() -> TestResult {
    let mut engine = Engine::new(graph()?);
    let a = engine.evaluate("a")?;
    let b = engine.evaluate("b")?;
    assert_ne!(a.computation_key, b.computation_key);
    assert_eq!(a.artifact_id, b.artifact_id);
    let mut cloned = engine.catalog().clone();
    assert!(engine.invalidate_key(&a.computation_key.ok_or("key")?));
    assert!(engine.catalog().get_artifact(&a.artifact_id).is_some());
    assert_eq!(engine.invalidate_node("b")?, 1);
    assert!(engine.catalog().is_empty());
    assert!(engine.catalog().get_artifact(&a.artifact_id).is_none());
    assert!(cloned.get_artifact(&a.artifact_id).is_some());
    cloned.invalidate_node(&NodeId::from("b"));
    cloned.invalidate_key(&a.computation_key.ok_or("key")?);
    assert!(cloned.get_artifact(&a.artifact_id).is_none());
    Ok(())
}

#[test]
fn conflict_withdraws_artifact_and_dependent_provenance() -> TestResult {
    let mut engine = Engine::new(graph()?);
    let a = engine.evaluate("a")?;
    engine.evaluate("out")?;
    let provenance = engine.inspect_provenance("a").ok_or("provenance")?;
    assert!(matches!(
        engine.record_external_evidence(
            "a",
            provenance.computation_key,
            ValueEnvelope::new(9_i64)?,
            provenance.dependencies
        ),
        Err(EvalError::ConflictingEvidence { .. })
    ));
    assert!(engine.catalog().get_artifact(&a.artifact_id).is_none());
    for node in ["a", "alias", "out"] {
        assert!(engine.inspect_provenance(node).is_none(), "{node}");
        assert_eq!(engine.plan(node)?.outcome, PlanOutcome::Blocked);
    }
    Ok(())
}

#[test]
fn exact_evidence_cannot_mix_artifacts_with_another_inputs_effective_digest() -> TestResult {
    let mut engine = Engine::new(graph()?);
    engine.evaluate("a")?;
    let mut p = engine.inspect_provenance("a").ok_or("provenance")?;
    engine.clear_catalog();
    let Some(DependencyEvidence::Available { artifact_id, .. }) =
        p.dependencies.get_mut(&PortName::from("x"))
    else {
        return Err("expected available dependency".into());
    };
    *artifact_id = ValueEnvelope::new(99_i64)?.artifact_id();
    engine.record_external_evidence(
        "a",
        p.computation_key,
        ValueEnvelope::new(4_i64)?,
        p.dependencies,
    )?;
    assert_eq!(engine.plan("a")?.outcome, PlanOutcome::NeedsExecution);
    assert_eq!(engine.evaluate("a")?.explanation.executed_count, 1);
    assert_eq!(engine.evaluate("a")?.explanation.executed_count, 0);
    Ok(())
}

#[test]
fn carried_catalog_remembers_attempts_even_after_forcing_and_clearing() -> TestResult {
    let mut engine = Engine::new(graph()?);
    engine.evaluate("a")?;
    let forced = engine.evaluate_with("a", EvalOptions::force_target())?;
    let attempt = |report: &tokeiflow::EvaluationReport| match report.explanation.nodes
        [&NodeId::from("a")]
        .status
    {
        NodeEvaluationStatus::Executed { attempt_id, .. } => Some(attempt_id.0),
        _ => None,
    };
    engine.clear_catalog();
    let mut rebuilt = Engine::with_catalog(graph()?, engine.into_catalog());
    assert!(attempt(&rebuilt.evaluate("a")?).ok_or("rebuilt")? > attempt(&forced).ok_or("forced")?);
    Ok(())
}

#[test]
fn inspection_checks_only_reachable_current_bindings() -> TestResult {
    let mut engine = Engine::new(graph()?);
    engine.evaluate("a")?;
    engine.evaluate("out")?;
    engine.set_input("other", 3_i64)?;
    assert!(engine.inspect_provenance("out").is_some());
    engine.set_input("source", 5_i64)?;
    assert!(engine.inspect_provenance("out").is_none());
    engine.evaluate("alias")?;
    assert!(engine.inspect_provenance("out").is_none());
    engine.evaluate("out")?;
    assert!(engine.inspect_provenance("out").is_some());
    engine.set_input_absent("source")?;
    assert!(engine.inspect_provenance("out").is_none());
    engine.set_input("source", 5_i64)?;
    assert!(engine.inspect_provenance("out").is_some());
    assert_eq!(engine.invalidate_node("alias")?, 1);
    assert!(engine.inspect_provenance("out").is_none());
    Ok(())
}
