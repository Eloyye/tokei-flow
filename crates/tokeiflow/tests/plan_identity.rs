//! A plan describes a specific proposal even when downstream values are unknown.
use tokeiflow::{
    ComputationDefinition, Engine, GraphBuilder, NodeBuilder, PlanOutcome, SemanticVersion,
    UnavailabilityReason,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn engine(offset: i64, swap: bool, reverse: bool) -> Result<Engine, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::new();
    let version = SemanticVersion::new(1, 0, 0);
    b.register_computation(
        ComputationDefinition::builder::<i64>("step", version)
            .input::<i64>("x")
            .build(|inv| Ok(inv.get::<i64>("x")? + 1))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("difference", version)
            .input::<i64>("lhs")
            .input::<i64>("rhs")
            .build(|inv| {
                Ok(inv.get::<i64>("lhs")? - inv.get::<i64>("rhs")? + inv.param::<i64>("offset")?)
            })?,
    );
    b.add_input_with_value("src", 1_i64)?;
    let (lhs, rhs) = if swap { ("src", "up") } else { ("up", "src") };
    let up = NodeBuilder::new("up", "step").bind("x", "src");
    let out = NodeBuilder::new("out", "difference").param("offset", offset)?;
    if reverse {
        b.add_node(out.bind("rhs", rhs).bind("lhs", lhs));
        b.add_node(up);
    } else {
        b.add_node(up);
        b.add_node(out.bind("lhs", lhs).bind("rhs", rhs));
    }
    Ok(Engine::new(b.build()?))
}

#[test]
fn deferred_plan_binds_parameters_and_wiring_in_canonical_order() -> TestResult {
    let cold = engine(1, false, false)?.plan("out")?;
    assert_eq!(cold.outcome, PlanOutcome::NeedsExecution);
    assert_eq!(cold.plan_id, engine(1, false, true)?.plan("out")?.plan_id);
    assert_ne!(cold.plan_id, engine(2, false, false)?.plan("out")?.plan_id);
    assert_ne!(cold.plan_id, engine(1, true, false)?.plan("out")?.plan_id);
    Ok(())
}

#[test]
fn undo_changes_reviewed_snapshot_but_preserves_computation_identity() -> TestResult {
    let mut e = engine(1, false, false)?;
    let initial = e.evaluate("out")?;
    let plan = e.plan("out")?;
    e.set_input("src", 2_i64)?;
    e.set_input("src", 1_i64)?;
    assert_ne!(plan.plan_id, e.plan("out")?.plan_id);
    let restored = e.evaluate("out")?;
    assert_eq!(restored.computation_key, initial.computation_key);
    assert_eq!(restored.explanation.executed_count, 0);
    Ok(())
}

#[test]
fn blocked_plans_distinguish_pending_requests_at_equal_revisions() -> TestResult {
    let pending = |desired: &str| -> Result<_, Box<dyn std::error::Error>> {
        let mut e = engine(1, false, false)?;
        e.set_input_unavailable(
            "src",
            UnavailabilityReason::Pending {
                desired: Some(desired.into()),
            },
        )?;
        Ok(e.plan("out")?)
    };
    let a = pending("model-a")?;
    let b = pending("model-b")?;
    assert_eq!(a.snapshot_revision, b.snapshot_revision);
    assert_eq!(a.outcome, PlanOutcome::Blocked);
    assert_ne!(a.plan_id, b.plan_id);
    Ok(())
}
