//! M8 provenance snapshots and comparison (A18).
//! `proptest_differential.rs` checks the same types against clean runs on random graphs.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use tokeiflow::{
    ArtifactId, CachePolicy, CanonicalEncoder, ChangeCause, ComputationDefinition,
    ComputationError, Coordinator, Engine, EquivalenceContract, GraphBuilder, IdentityError,
    InputStateKind, NodeBuilder, NodeComparison, NodeOutcome, NodeRecord, ProvenanceSnapshot,
    ReadMode, ResultRecord, ResultStatus, Scope, SemanticVersion, SnapshotComparison,
    TypedCanonicalizer, ValueEnvelope,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const V1: SemanticVersion = SemanticVersion::new(1, 0, 0);
const V2: SemanticVersion = SemanticVersion::new(2, 0, 0);

/// `x -> half`, then `half + y + offset -> total`. Each field changes one thing.
struct Workflow {
    workspace: &'static str,
    version: SemanticVersion,
    policy: CachePolicy,
    scope: Scope,
    offset: i64,
    x: i64,
    second: &'static str,
}

impl Default for Workflow {
    fn default() -> Self {
        Self {
            workspace: "snapshots",
            version: V1,
            policy: CachePolicy::InMemory,
            scope: Scope::Global,
            offset: 1,
            x: 4,
            second: "y",
        }
    }
}

impl Workflow {
    fn engine(self) -> TestResult<Engine> {
        let mut b = GraphBuilder::with_workspace(self.workspace);
        b.add_input_with_value("x", self.x)?;
        b.add_input_with_value("y", 10_i64)?;
        b.add_input_with_value("z", 20_i64)?;
        b.register_computation(
            ComputationDefinition::builder::<i64>("halve", V1)
                .input::<i64>("value")
                .build(|inv| Ok(inv.get::<i64>("value")?.div_euclid(2)))?,
        );
        b.register_computation(
            ComputationDefinition::builder::<i64>("add", self.version)
                .input::<i64>("first")
                .input::<i64>("second")
                .cache_policy(self.policy)
                .build(|inv| {
                    Ok(inv.get::<i64>("first")?
                        + inv.get::<i64>("second")?
                        + inv.param::<i64>("offset")?)
                })?,
        );
        b.add_node(NodeBuilder::new("half", "halve").bind("value", "x"));
        b.add_node(
            NodeBuilder::new("total", "add")
                .scope(self.scope)
                .param("offset", self.offset)?
                .bind("first", "half")
                .bind("second", self.second),
        );
        Ok(Engine::new(b.build()?))
    }

    fn snapshot(self, name: &str) -> TestResult<ProvenanceSnapshot> {
        let mut engine = self.engine()?;
        engine.evaluate("total")?;
        Ok(engine.capture_snapshot(name)?)
    }
}

fn entry<'a>(comparison: &'a SnapshotComparison, node: &str) -> TestResult<&'a NodeComparison> {
    Ok(comparison.node(&node.into()).ok_or("node not compared")?)
}

fn result(snapshot: &ProvenanceSnapshot, node: &str) -> TestResult<ResultRecord> {
    match snapshot.nodes.get(&node.into()) {
        Some(NodeRecord::Computation { result, .. }) => Ok(*result),
        _ => Err("no computation record".into()),
    }
}

fn input_cause(port: &str, upstream: &str) -> ChangeCause {
    ChangeCause::Input {
        port: port.into(),
        upstream: Some(upstream.into()),
    }
}

#[test]
fn results_are_recorded_only_while_they_answer_the_inputs() -> TestResult {
    let mut engine = Workflow::default().engine()?;
    let status = |engine: &Engine| -> TestResult<_> {
        let snapshot = engine.capture_snapshot("now")?;
        Ok([
            result(&snapshot, "half")?.status(),
            result(&snapshot, "total")?.status(),
        ])
    };
    assert_eq!(status(&engine)?, [ResultStatus::Missing; 2]);

    let report = engine.evaluate("total")?;
    let first = engine.capture_snapshot("first")?;
    let provenance = engine.inspect_provenance("total").ok_or("no provenance")?;
    assert_eq!(
        result(&first, "total")?,
        ResultRecord::Current {
            computation_key: provenance.computation_key,
            artifact_id: report.value.artifact_id(),
            equivalence_digest: provenance.equivalence_digest,
        }
    );
    let NodeRecord::Input { state, artifact_id } = &first.nodes[&"x".into()] else {
        return Err("x is an input".into());
    };
    assert_eq!(*state, InputStateKind::Available);
    assert_eq!(*artifact_id, Some(ValueEnvelope::new(4_i64)?.artifact_id()));

    // An edit makes both results stale even though only one of them reads `x` directly.
    engine.set_input("x", 40_i64)?;
    assert_eq!(status(&engine)?, [ResultStatus::Stale; 2]);
    // Undo makes the same results valid again, so the snapshot is identical.
    engine.set_input("x", 4_i64)?;
    assert_eq!(engine.capture_snapshot("first")?, first);

    engine.set_input_absent("y")?;
    let absent = engine.capture_snapshot("absent")?;
    assert_eq!(
        absent.nodes[&"y".into()],
        NodeRecord::Input {
            state: InputStateKind::IntentionallyAbsent,
            artifact_id: None
        }
    );
    assert_eq!(
        status(&engine)?,
        [ResultStatus::Current, ResultStatus::Stale]
    );
    let comparison = first.compare(&absent);
    assert_eq!(
        entry(&comparison, "y")?.outcome,
        NodeOutcome::InputChanged {
            before: InputStateKind::Available,
            after: InputStateKind::IntentionallyAbsent,
        }
    );
    assert_eq!(
        *entry(&comparison, "total")?,
        NodeComparison {
            node: "total".into(),
            outcome: NodeOutcome::Unresolved {
                before: ResultStatus::Current,
                after: ResultStatus::Stale,
            },
            causes: vec![input_cause("second", "y")],
        }
    );
    Ok(())
}

#[test]
fn capturing_and_comparing_leave_the_engine_alone() -> TestResult {
    let mut engine = Workflow::default().engine()?;
    engine.evaluate("total")?;
    let before = (engine.inspect_catalog(), engine.snapshot().revision());
    let snapshot = engine.capture_snapshot("a")?;
    assert!(
        snapshot
            .compare(&snapshot)
            .nodes
            .iter()
            .all(|node| node.outcome == NodeOutcome::Unchanged && node.causes.is_empty())
    );
    assert_eq!(
        before,
        (engine.inspect_catalog(), engine.snapshot().revision())
    );
    for bad in ["", "  ", "a\nb"] {
        assert!(matches!(
            engine.capture_snapshot(bad),
            Err(IdentityError::InvalidIdentifier { .. })
        ));
    }
    Ok(())
}

#[test]
fn each_kind_of_change_names_its_own_cause() -> TestResult {
    let base = Workflow::default().snapshot("base")?;
    let definition = |after_version| ChangeCause::Definition {
        before_kind: "add".into(),
        before_version: V1,
        after_kind: "add".into(),
        after_version,
    };
    let cases = [
        // 4 and 5 both halve to 2, so the change stops at `half`.
        (
            Workflow {
                x: 5,
                ..Workflow::default()
            },
            (NodeOutcome::SameResult, vec![input_cause("value", "x")]),
            (NodeOutcome::Unchanged, vec![]),
        ),
        (
            Workflow {
                x: 8,
                ..Workflow::default()
            },
            (NodeOutcome::ResultChanged, vec![input_cause("value", "x")]),
            (
                NodeOutcome::ResultChanged,
                vec![input_cause("first", "half")],
            ),
        ),
        (
            Workflow {
                offset: 2,
                ..Workflow::default()
            },
            (NodeOutcome::Unchanged, vec![]),
            (
                NodeOutcome::ResultChanged,
                vec![ChangeCause::Parameter("offset".into())],
            ),
        ),
        (
            Workflow {
                version: V2,
                ..Workflow::default()
            },
            (NodeOutcome::Unchanged, vec![]),
            (NodeOutcome::SameResult, vec![definition(V2)]),
        ),
        (
            Workflow {
                scope: Scope::keyed("ball", "7")?,
                ..Workflow::default()
            },
            (NodeOutcome::Unchanged, vec![]),
            (NodeOutcome::SameResult, vec![ChangeCause::Scope]),
        ),
        (
            Workflow {
                second: "z",
                ..Workflow::default()
            },
            (NodeOutcome::Unchanged, vec![]),
            (NodeOutcome::ResultChanged, vec![input_cause("second", "z")]),
        ),
        (
            Workflow {
                workspace: "elsewhere",
                ..Workflow::default()
            },
            (NodeOutcome::SameResult, vec![ChangeCause::Workspace]),
            (NodeOutcome::SameResult, vec![ChangeCause::Workspace]),
        ),
        // Cache policy is an operational choice, so it is not a difference.
        (
            Workflow {
                policy: CachePolicy::Disabled,
                ..Workflow::default()
            },
            (NodeOutcome::Unchanged, vec![]),
            (NodeOutcome::Unchanged, vec![]),
        ),
    ];
    for (index, (workflow, half, total)) in cases.into_iter().enumerate() {
        let comparison = base.compare(&workflow.snapshot("changed")?);
        for (node, expected) in [("half", half), ("total", total)] {
            let found = entry(&comparison, node)?;
            assert_eq!(
                (found.outcome, found.causes.clone()),
                expected,
                "case {index}, {node}"
            );
        }
    }
    Ok(())
}

#[test]
fn added_removed_and_replaced_nodes_are_reported_in_order() -> TestResult {
    let before = Workflow::default().snapshot("before")?;
    let mut b = GraphBuilder::with_workspace("snapshots");
    b.add_input_with_value("half", 2_i64)?;
    b.add_input_with_value("fresh", 1_i64)?;
    let after = Engine::new(b.build()?).capture_snapshot("after")?;

    let comparison = before.compare(&after);
    assert_eq!(
        (comparison.before.as_str(), comparison.after.as_str()),
        ("before", "after")
    );
    let found: Vec<_> = comparison
        .nodes
        .iter()
        .map(|entry| (entry.node.as_str(), entry.outcome))
        .collect();
    let later: Vec<_> = after.graph.nodes.iter().map(|n| n.id.as_str()).collect();
    assert_eq!(
        found[..2].iter().map(|entry| entry.0).collect::<Vec<_>>(),
        later
    );
    for expected in [
        ("half", NodeOutcome::Replaced),
        ("fresh", NodeOutcome::Added),
        ("x", NodeOutcome::Removed),
        ("y", NodeOutcome::Removed),
        ("z", NodeOutcome::Removed),
        ("total", NodeOutcome::Removed),
    ] {
        assert!(found.contains(&expected), "{expected:?} not in {found:?}");
    }
    assert_eq!(found.len(), 6);
    Ok(())
}

#[test]
fn a_nondeterministic_result_is_disputed() -> TestResult {
    let ticks = Arc::new(AtomicI64::new(0));
    let build = || -> TestResult<Engine> {
        let ticks = Arc::clone(&ticks);
        let mut b = GraphBuilder::with_workspace("disputed");
        b.add_input_with_value("x", 1_i64)?;
        b.register_computation(
            ComputationDefinition::builder::<i64>("undeclared_state", V1)
                .input::<i64>("x")
                .build(move |_| Ok(ticks.fetch_add(1, Ordering::SeqCst)))?,
        );
        b.register_computation(
            ComputationDefinition::builder::<i64>("copy", V1)
                .input::<i64>("x")
                .build(|inv| Ok(*inv.get::<i64>("x")?))?,
        );
        b.add_node(NodeBuilder::new("odd", "undeclared_state").bind("x", "x"));
        b.add_node(NodeBuilder::new("copy", "copy").bind("x", "odd"));
        let mut engine = Engine::new(b.build()?);
        engine.evaluate("copy")?;
        Ok(engine)
    };
    let comparison = build()?
        .capture_snapshot("a")?
        .compare(&build()?.capture_snapshot("b")?);
    let odd = entry(&comparison, "odd")?;
    assert_eq!((odd.outcome, odd.causes.len()), (NodeOutcome::Disputed, 0));
    let copy = entry(&comparison, "copy")?;
    assert_eq!(copy.outcome, NodeOutcome::ResultChanged);
    assert_eq!(copy.causes, [input_cause("x", "odd")]);
    Ok(())
}

/// `x -> rounded -> copy`, where `rounded` treats values in the same `step` as equivalent.
fn rounded(step: i64, x: i64, copy_version: SemanticVersion) -> TestResult<ProvenanceSnapshot> {
    let canonicalizer = TypedCanonicalizer::<i64, _>::new(
        format!("step_{step}"),
        V1,
        move |value: &i64, encoder: &mut CanonicalEncoder| {
            encoder.write_i64(value.div_euclid(step));
            Ok(())
        },
    )?;
    let mut b = GraphBuilder::with_workspace("canonical");
    b.add_input_with_value("x", x)?;
    let copy = |inv: &tokeiflow::Invocation<'_>| Ok(*inv.get::<i64>("x")?);
    b.register_computation(
        ComputationDefinition::builder::<i64>("rounded", V1)
            .input::<i64>("x")
            .equivalence(EquivalenceContract::canonicalized(canonicalizer))
            .build(copy)?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("copy", copy_version)
            .input::<i64>("x")
            .build(copy)?,
    );
    b.add_node(NodeBuilder::new("rounded", "rounded").bind("x", "x"));
    b.add_node(NodeBuilder::new("copy", "copy").bind("x", "rounded"));
    let mut engine = Engine::new(b.build()?);
    engine.evaluate("copy")?;
    Ok(engine.capture_snapshot(format!("step {step}, x {x}"))?)
}

#[test]
fn equivalence_contracts_decide_what_counts_as_the_same_result() -> TestResult {
    let base = rounded(10, 12, V1)?;
    let near = base.compare(&rounded(10, 13, V1)?);
    assert_eq!(entry(&near, "rounded")?.outcome, NodeOutcome::SameResult);
    // The contract gave both engines the same work, yet `copy` returns the detail it ignores.
    assert_eq!(entry(&near, "copy")?.outcome, NodeOutcome::Disputed);
    // Its input counts as the same, so only the new version is a cause.
    let newer = base.compare(&rounded(10, 13, V2)?);
    assert!(matches!(
        entry(&newer, "copy")?.causes.as_slice(),
        [ChangeCause::Definition { .. }]
    ));
    let far = base.compare(&rounded(10, 25, V1)?);
    assert_eq!(entry(&far, "rounded")?.outcome, NodeOutcome::ResultChanged);

    // A new contract without a version bump is still a definition change, and the digests of
    // two contracts are never compared with each other.
    let other = base.compare(&rounded(5, 13, V1)?);
    let node = entry(&other, "rounded")?;
    assert_eq!(node.outcome, NodeOutcome::ResultChanged);
    assert!(matches!(
        node.causes.as_slice(),
        [
            ChangeCause::Definition { before_version, after_version, .. },
            ChangeCause::Input { .. }
        ] if before_version == after_version
    ));
    assert_eq!(entry(&other, "copy")?.causes, [input_cause("x", "rounded")]);
    Ok(())
}

#[test]
fn a_new_definition_is_noticed_without_a_new_version() -> TestResult {
    let snapshot = |variant: &str| -> TestResult<ProvenanceSnapshot> {
        let mut b = GraphBuilder::with_workspace("unbumped");
        b.add_input_with_value("x", 1_i64)?;
        let copy = |inv: &tokeiflow::Invocation<'_>| Ok(*inv.get::<i64>("x")?);
        let builder = ComputationDefinition::builder::<i64>("same", V1).input::<i64>("x");
        b.register_computation(match variant {
            "extra port" => builder.optional_input::<i64>("extra").build(copy)?,
            "output" => ComputationDefinition::builder::<String>("same", V1)
                .input::<i64>("x")
                .build(|inv| Ok(inv.get::<i64>("x")?.to_string()))?,
            "external" => builder.build_external("gpu.v1")?,
            _ => builder.build(copy)?,
        });
        b.add_node(NodeBuilder::new("out", "same").bind("x", "x"));
        let mut engine = Engine::new(b.build()?);
        // External work stays blocked. Its definition differs all the same.
        assert_eq!(engine.evaluate("out").is_err(), variant == "external");
        Ok(engine.capture_snapshot(variant)?)
    };
    let base = snapshot("base")?;
    for variant in ["extra port", "output", "external"] {
        let comparison = base.compare(&snapshot(variant)?);
        assert!(
            matches!(
                entry(&comparison, "out")?.causes.as_slice(),
                [ChangeCause::Definition { before_version, after_version, .. }]
                    if before_version == after_version
            ),
            "{variant}: {comparison:?}"
        );
    }
    Ok(())
}

#[test]
fn a_failed_attempt_leaves_no_result() -> TestResult {
    let mut b = GraphBuilder::with_workspace("failed");
    b.add_input_with_value("x", 1_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("positive", V1)
            .input::<i64>("x")
            .build(|inv| match *inv.get::<i64>("x")? {
                x if x > 0 => Ok(x),
                _ => Err(ComputationError::execution_failed("negative", "no")),
            })?,
    );
    b.add_node(NodeBuilder::new("out", "positive").bind("x", "x"));
    let mut engine = Engine::new(b.build()?);
    engine.evaluate("out")?;
    let good = engine.capture_snapshot("good")?;
    engine.set_input("x", -1_i64)?;
    assert!(engine.evaluate("out").is_err());
    let bad = engine.capture_snapshot("bad")?;
    let comparison = good.compare(&bad);
    let out = entry(&comparison, "out")?;
    assert_eq!(
        out.outcome,
        NodeOutcome::Unresolved {
            before: ResultStatus::Current,
            after: ResultStatus::Missing
        }
    );
    assert_eq!(out.causes, [input_cause("x", "x")]);
    Ok(())
}

#[test]
fn a_coordinator_snapshot_covers_committed_state_only() -> TestResult {
    let expected = Workflow::default().snapshot("same")?;
    let coord = Coordinator::new(Workflow::default().engine()?.graph().clone())?;
    coord.request("total", ReadMode::Strict)?;
    assert_eq!(coord.capture_snapshot("same")?, expected);

    // A preview of another value leaves the committed state as it was.
    let scope = coord.begin_transient_scope()?;
    scope.set_input("x", 100_i64)?;
    let preview = scope.request("total", ReadMode::Strict)?;
    assert_eq!(preview.value_as::<i64>(), Some(&61));
    assert_eq!(coord.capture_snapshot("same")?, expected);
    scope.commit()?;
    assert_ne!(coord.capture_snapshot("same")?, expected);
    Ok(())
}

#[test]
fn comparing_inconsistent_data_does_not_panic() -> TestResult {
    let good = Workflow::default().snapshot("good")?;
    let mut bad = good.clone();
    bad.nodes.clear();
    bad.graph.definitions.clear();
    bad.graph.edges.clear();
    assert_eq!(
        entry(&good.compare(&bad), "x")?.outcome,
        NodeOutcome::Replaced
    );

    let mut odd = good.clone();
    odd.nodes.insert(
        "x".into(),
        NodeRecord::Input {
            state: InputStateKind::Available,
            artifact_id: None::<ArtifactId>,
        },
    );
    for pair in [(&bad, &good), (&good, &odd), (&odd, &bad)] {
        assert_eq!(pair.0.compare(pair.1).nodes.len(), 5);
    }
    Ok(())
}
