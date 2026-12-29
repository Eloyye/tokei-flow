//! Exhaustive tests for identity semantics (A05), canonical encoding, cache policies,
//! forced recomputation, targeted invalidation, computation failures, and serde export.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokeiflow::{
    ByteBlob, CachePolicy, ComputationDefinition, ComputationError, DynamicValue, Engine,
    EvalError, EvalOptions, GraphBuilder, InputState, MissReason, NodeBuilder,
    NodeEvaluationStatus, Parameters, PortKind, Scope, SemanticVersion, ValueEnvelope, ValueSchema,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct KeyConfig<'a> {
    workspace: &'a str,
    kind: &'a str,
    version: SemanticVersion,
    scope: Scope,
    params: Parameters,
    ports_reversed: bool,
    x: i64,
    y: Option<i64>,
}

fn eval_key_for_config(
    cfg: KeyConfig<'_>,
) -> Result<tokeiflow::ComputationKey, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::with_workspace(cfg.workspace);
    b.add_input_with_value("in_x", cfg.x)?;
    if let Some(yv) = cfg.y {
        b.add_input_with_value("in_y", yv)?;
    } else {
        b.add_input_node(
            b.input_builder::<i64>("in_y")
                .initial_state(InputState::IntentionallyAbsent),
        );
    }

    let mut cb = ComputationDefinition::builder::<i64>(cfg.kind, cfg.version);
    if cfg.ports_reversed {
        cb = cb.optional_input::<i64>("y").input::<i64>("x");
    } else {
        cb = cb.input::<i64>("x").optional_input::<i64>("y");
    }
    b.register_computation(cb.build(|inv| {
        Ok(*inv.get::<i64>("x")? + inv.get_optional::<i64>("y")?.copied().unwrap_or(0))
    })?);

    let mut nb = NodeBuilder::new("node", cfg.kind)
        .scope(cfg.scope)
        .parameters(cfg.params);
    if cfg.ports_reversed {
        nb = nb.bind("y", "in_y").bind("x", "in_x");
    } else {
        nb = nb.bind("x", "in_x").bind("y", "in_y");
    }
    b.add_node(nb);

    let mut engine = Engine::new(b.build()?);
    let rep = engine.evaluate_as::<i64>("node")?;
    Ok(rep.computation_key.ok_or("missing key")?)
}

/// Verify A05: mutating every semantic field alters `ComputationKey`, while reordering
/// named ports/parameters and changing non-semantic metadata (revisions, attempts) do not.
#[test]
fn a05_computation_key_sensitivity_and_invariance() -> TestResult {
    let base_params = Parameters::new()
        .with("alpha", 1_i64)?
        .with("beta", 2_i64)?;
    let reordered_params = Parameters::new()
        .with("beta", 2_i64)?
        .with("alpha", 1_i64)?;
    let base = || KeyConfig {
        workspace: "ws1",
        kind: "op",
        version: SemanticVersion::new(1, 0, 0),
        scope: Scope::Agnostic,
        params: base_params.clone(),
        ports_reversed: false,
        x: 10,
        y: Some(20),
    };

    let k_base = eval_key_for_config(base())?;
    let k_reordered = eval_key_for_config(KeyConfig {
        params: reordered_params,
        ports_reversed: true,
        ..base()
    })?;
    assert_eq!(k_base, k_reordered);

    let mutations = [
        k_base,
        eval_key_for_config(KeyConfig {
            workspace: "ws2",
            ..base()
        })?,
        eval_key_for_config(KeyConfig {
            kind: "op_v2",
            ..base()
        })?,
        eval_key_for_config(KeyConfig {
            version: SemanticVersion::new(1, 0, 1),
            ..base()
        })?,
        eval_key_for_config(KeyConfig {
            scope: Scope::Global,
            ..base()
        })?,
        eval_key_for_config(KeyConfig {
            scope: Scope::keyed("segment", "1")?,
            ..base()
        })?,
        eval_key_for_config(KeyConfig {
            params: Parameters::new()
                .with("alpha", 99_i64)?
                .with("beta", 2_i64)?,
            ..base()
        })?,
        eval_key_for_config(KeyConfig { x: 11, ..base() })?,
        eval_key_for_config(KeyConfig { y: None, ..base() })?,
        eval_key_for_config(KeyConfig {
            y: Some(0),
            ..base()
        })?,
    ];
    let unique: BTreeSet<_> = mutations.into_iter().collect();
    assert_eq!(
        unique.len(),
        mutations.len(),
        "every semantic mutation must yield a distinct key"
    );

    Ok(())
}

/// Ordered collections retain order; prefix-free encoding prevents concatenation collisions;
/// numeric types and option absence are strictly distinguished.
#[test]
fn canonical_encoding_order_and_type_separation() -> TestResult {
    // Sequence order matters
    let v12 = ValueEnvelope::new(vec![1_i64, 2_i64])?;
    let v21 = ValueEnvelope::new(vec![2_i64, 1_i64])?;
    assert_ne!(v12.content_digest(), v21.content_digest());

    // Prefix-free string tuple separation ("ab", "c") != ("a", "bc")
    let t1 = ValueEnvelope::new(("ab".to_owned(), "c".to_owned()))?;
    let t2 = ValueEnvelope::new(("a".to_owned(), "bc".to_owned()))?;
    assert_ne!(t1.content_digest(), t2.content_digest());

    // Numeric types carry distinct schemas & tags
    let signed32 = ValueEnvelope::new(42_i32)?;
    let signed64 = ValueEnvelope::new(42_i64)?;
    let unsigned64 = ValueEnvelope::new(42_u64)?;
    let single_float = ValueEnvelope::new(42.0_f32)?;
    let double_float = ValueEnvelope::new(42.0_f64)?;
    let distinct: BTreeSet<_> = [
        signed32.content_digest(),
        signed64.content_digest(),
        unsigned64.content_digest(),
        single_float.content_digest(),
        double_float.content_digest(),
    ]
    .into_iter()
    .collect();
    assert_eq!(distinct.len(), 5);

    // -0.0 and +0.0 are conservatively distinct under exact IEEE-754 bits
    let pos_zero = ValueEnvelope::new(0.0_f64)?;
    let neg_zero = ValueEnvelope::new(-0.0_f64)?;
    assert_ne!(pos_zero.content_digest(), neg_zero.content_digest());

    // Option::None != Option::Some(0)
    let opt_none = ValueEnvelope::new(Option::<i64>::None)?;
    let opt_zero = ValueEnvelope::new(Some(0_i64))?;
    assert_ne!(opt_none.content_digest(), opt_zero.content_digest());

    // DynamicValue map order invariance & byte blobs
    let mut m1 = BTreeMap::new();
    m1.insert("a".to_owned(), DynamicValue::Int(1));
    m1.insert("b".to_owned(), DynamicValue::Bytes(vec![1, 2, 3]));
    let mut m2 = BTreeMap::new();
    m2.insert("b".to_owned(), DynamicValue::Bytes(vec![1, 2, 3]));
    m2.insert("a".to_owned(), DynamicValue::Int(1));
    assert_eq!(
        ValueEnvelope::new(DynamicValue::Map(m1))?.content_digest(),
        ValueEnvelope::new(DynamicValue::Map(m2))?.content_digest()
    );
    assert_ne!(
        ValueEnvelope::new(ByteBlob::new(vec![1, 2]))?.content_digest(),
        ValueEnvelope::new(ByteBlob::new(vec![2, 1]))?.content_digest()
    );

    Ok(())
}

/// Test `CachePolicy::Disabled`, `ForceMode::TargetOnly`, `ForceMode::ReachableSubgraph`,
/// targeted invalidation, and computation failure propagation + recovery.
#[test]
fn cache_policies_force_invalidation_and_failures() -> TestResult {
    let up_runs = Arc::new(AtomicUsize::new(0));
    let down_runs = Arc::new(AtomicUsize::new(0));
    let uc = Arc::clone(&up_runs);
    let dc = Arc::clone(&down_runs);

    let mut b = GraphBuilder::new();
    let x = b.add_input_with_value("x", 10_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("uncached_up", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .cache_policy(CachePolicy::Disabled)
            .build(move |inv| {
                uc.fetch_add(1, Ordering::SeqCst);
                let v = *inv.get::<i64>("x")?;
                if v < 0 {
                    return Err(ComputationError::execution_failed(
                        "negative_input",
                        "x must be non-negative",
                    ));
                }
                Ok(v / 2)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("cached_down", SemanticVersion::new(1, 0, 0))
            .input::<i64>("u")
            .build(move |inv| {
                dc.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("u")? * 100)
            })?,
    );
    let up = b.add_typed_node::<i64>(NodeBuilder::new("up", "uncached_up").bind_ref("x", &x));
    let down = b.add_typed_node::<i64>(NodeBuilder::new("down", "cached_down").bind_ref("u", &up));

    let mut engine = Engine::new(b.build()?);

    // First eval: both run.
    let r1 = engine.evaluate_typed(&down)?;
    assert_eq!(r1.value, 500);
    assert_eq!(up_runs.load(Ordering::SeqCst), 1);
    assert_eq!(down_runs.load(Ordering::SeqCst), 1);

    // Second eval with same x: uncached_up runs again (CacheDisabled), produces 5 -> cached_down PRUNES & reuses!
    let r2 = engine.evaluate_typed(&down)?;
    assert_eq!(r2.value, 500);
    assert_eq!(up_runs.load(Ordering::SeqCst), 2);
    assert_eq!(down_runs.load(Ordering::SeqCst), 1);
    assert!(matches!(
        r2.explanation.nodes[up.id()].status,
        NodeEvaluationStatus::Executed {
            miss_reason: MissReason::CacheDisabled,
            ..
        }
    ));
    assert_eq!(r2.explanation.pruned_edge_count, 1);

    // ForceMode::TargetOnly forces down to execute.
    let r3 = engine.evaluate_typed_with::<i64>("down", EvalOptions::force_target())?;
    assert_eq!(r3.value, 500);
    assert_eq!(down_runs.load(Ordering::SeqCst), 2);

    // Targeted invalidation of "down" removes its cache entry without deleting input x.
    assert_eq!(engine.invalidate_node("down")?, 1);
    let r4 = engine.evaluate_typed(&down)?;
    assert_eq!(r4.value, 500);
    assert_eq!(down_runs.load(Ordering::SeqCst), 3);

    // Computation failure propagates to downstream as Blocked, then recovers when input changes!
    engine.set_typed_input(&x, -5)?;
    assert!(matches!(
        engine.evaluate("up"),
        Err(EvalError::ComputationFailed { .. })
    ));
    assert!(matches!(
        engine.evaluate("down"),
        Err(EvalError::Blocked { .. })
    ));

    // Restoring x=10 recovers cached_down immediately from historical catalog!
    engine.set_typed_input(&x, 10)?;
    let r5 = engine.evaluate_typed(&down)?;
    assert_eq!(r5.value, 500);
    assert_eq!(down_runs.load(Ordering::SeqCst), 3); // Reused!

    Ok(())
}

/// Verify custom dynamic schema registration (cross-language M2 readiness) & graph/catalog inspection.
#[test]
fn dynamic_schema_and_inspection_contract() -> TestResult {
    let custom_in = ValueSchema::new("ext.frame_meta", SemanticVersion::new(1, 0, 0))?;
    let custom_out = ValueSchema::new("ext.summary", SemanticVersion::new(1, 0, 0))?;

    let mut b = GraphBuilder::with_workspace("py-ready");
    let init = ValueEnvelope::with_schema(DynamicValue::Int(42), custom_in.clone())?;
    b.add_input_schema("meta", custom_in.clone(), InputState::Available(init));

    let out_schema_clone = custom_out.clone();
    b.register_computation(
        ComputationDefinition::builder_with_schema(
            "summarize",
            SemanticVersion::new(1, 0, 0),
            custom_out.clone(),
        )
        .input_schema("meta", custom_in, PortKind::Required)
        .build_raw(move |inv| {
            let env = inv.get_envelope("meta")?;
            let Some(DynamicValue::Int(n)) = env.downcast_ref::<DynamicValue>() else {
                return Err(ComputationError::execution_failed(
                    "bad_type",
                    "expected int",
                ));
            };
            let out =
                ValueEnvelope::with_schema(DynamicValue::Int(n + 1), out_schema_clone.clone())?;
            Ok(out)
        })?,
    );
    b.add_node(NodeBuilder::new("sum", "summarize").bind("meta", "meta"));

    let mut engine = Engine::new(b.build()?);
    let graph_view = engine.inspect_graph();
    assert_eq!(graph_view.node_count, 2);
    assert_eq!(graph_view.edge_count, 1);

    let plan = engine.plan("sum")?;
    let report = engine.evaluate("sum")?;
    assert_eq!(report.value.schema(), &custom_out);
    assert_eq!(
        report.value.downcast_ref::<DynamicValue>(),
        Some(&DynamicValue::Int(43))
    );

    let catalog_view = engine.inspect_catalog();
    assert_eq!(catalog_view.validated_count, 1);
    assert_eq!(catalog_view.conflict_count, 0);

    let prov = engine
        .inspect_provenance("sum")
        .ok_or("expected provenance after eval")?;
    assert_eq!(prov.artifact_id, report.artifact_id);

    #[cfg(feature = "serde")]
    {
        let graph_json = serde_json::to_string(&graph_view)?;
        let plan_json = serde_json::to_string(&plan)?;
        let eval_json = serde_json::to_string(&report.explanation)?;
        let catalog_json = serde_json::to_string(&catalog_view)?;
        let provenance_json = serde_json::to_string(&prov)?;
        assert_eq!(
            serde_json::from_str::<tokeiflow::GraphInspection>(&graph_json)?,
            graph_view
        );
        assert_eq!(serde_json::from_str::<tokeiflow::Plan>(&plan_json)?, plan);
        assert_eq!(
            serde_json::from_str::<tokeiflow::EvaluationExplanation>(&eval_json)?,
            report.explanation
        );
        assert_eq!(
            serde_json::from_str::<tokeiflow::CatalogInspection>(&catalog_json)?,
            catalog_view
        );
        assert_eq!(
            serde_json::from_str::<tokeiflow::TargetProvenance>(&provenance_json)?,
            prov
        );
    }

    let _ = plan;
    Ok(())
}

/// Test conflict quarantine via `record_external_evidence` (both clean restore and conflict),
/// deterministic recovery via `invalidate_key`, and `clear_catalog` preserving authoritative inputs.
#[test]
fn external_evidence_conflict_recovery_and_catalog_clear() -> TestResult {
    let runs = Arc::new(AtomicUsize::new(0));
    let cnt = Arc::clone(&runs);

    let mut b = GraphBuilder::with_workspace("ws-rec");
    let src = b.add_input_with_value("src", 7_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<i64>("triple", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(move |inv| {
                cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 3)
            })?,
    );
    b.add_node(NodeBuilder::new("out", "triple").bind_ref("x", &src));
    let mut engine = Engine::new(b.build()?);

    assert_eq!(engine.revision().get(), 0);
    assert_eq!(engine.catalog_version(), 0);

    // Evaluate once to obtain key, then clear catalog and inject restored external evidence.
    let first = engine.evaluate_as::<i64>("out")?;
    let key = first.computation_key.ok_or("missing computation key")?;
    assert_eq!(first.value, 21);
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    engine.clear_catalog();
    assert_eq!(engine.inspect_catalog().validated_count, 0);

    let mut deps = BTreeMap::new();
    deps.insert(
        tokeiflow::PortName::from("x"),
        tokeiflow::exact_dependency_evidence(Some(src.id().clone()), &ValueEnvelope::new(7_i64)?)?,
    );
    // Clean external restoration succeeds and allows subsequent evaluation to hit cache!
    let restored_art =
        engine.record_external_evidence("out", key, ValueEnvelope::new(21_i64)?, deps.clone())?;
    assert_eq!(restored_art, first.artifact_id);
    let reused = engine.evaluate_as::<i64>("out")?;
    assert_eq!(reused.value, 21);
    assert_eq!(runs.load(Ordering::SeqCst), 1); // Reused restored evidence!

    // Recording identical evidence again is idempotent.
    let _ =
        engine.record_external_evidence("out", key, ValueEnvelope::new(21_i64)?, deps.clone())?;

    // Recording conflicting output for the SAME key quarantines it.
    let err = engine.record_external_evidence("out", key, ValueEnvelope::new(999_i64)?, deps);
    assert!(matches!(err, Err(EvalError::ConflictingEvidence { .. })));
    assert_eq!(engine.inspect_catalog().conflict_count, 1);
    assert!(matches!(
        engine.evaluate("out"),
        Err(EvalError::Blocked { .. })
    ));

    // Invalidating the conflicted key lifts quarantine and recomputes cleanly!
    assert!(engine.invalidate_key(&key));
    assert!(!engine.invalidate_key(&key));
    let recovered = engine.evaluate_as::<i64>("out")?;
    assert_eq!(recovered.value, 21);
    assert_eq!(runs.load(Ordering::SeqCst), 2);

    // M9 behavioral test: external evidence with matching ComputationKey but mismatched
    // recorded dependencies MUST be rejected as IncompatibleEvidence (no false hit!).
    engine.clear_catalog();
    let mut wrong_deps = BTreeMap::new();
    wrong_deps.insert(
        tokeiflow::PortName::from("x"),
        tokeiflow::exact_dependency_evidence(
            Some(src.id().clone()),
            &ValueEnvelope::new(999_i64)?,
        )?,
    );
    let _ = engine.record_external_evidence("out", key, ValueEnvelope::new(21_i64)?, wrong_deps)?;
    let plan = engine.plan("out")?;
    assert!(matches!(
        plan.nodes[&tokeiflow::NodeId::from("out")].status,
        tokeiflow::NodePlanStatus::Execute {
            miss_reason: MissReason::IncompatibleEvidence,
            ..
        }
    ));
    let recomputed = engine.evaluate_as::<i64>("out")?;
    assert_eq!(recomputed.value, 21);
    assert_eq!(runs.load(Ordering::SeqCst), 3); // Executed rather than falsely hitting!
    assert_eq!(engine.evaluate("out")?.explanation.executed_count, 0);

    Ok(())
}

/// Verify direct input evaluation, typed downcast errors, runtime schema errors,
/// and graph structural inspection queries.
#[test]
fn runtime_error_boundaries_and_graph_queries() -> TestResult {
    let mut b = GraphBuilder::with_workspace("ws-api");
    let custom_in = b
        .input_builder::<i64>("in_a")
        .workspace("ws-api")
        .selection("sel-1")
        .initial_value(10_i64)?;
    let in_a_id = b.add_input_node(custom_in);

    // Optional port intentionally omitted on NodeBuilder defaults to IntentionallyAbsent.
    b.register_computation(
        ComputationDefinition::builder::<i64>("inspect_op", SemanticVersion::new(1, 0, 0))
            .input::<i64>("a")
            .optional_input::<i64>("opt")
            .build(|inv| {
                assert_eq!(inv.selection().as_str(), "default");
                assert_eq!(inv.scope(), &Scope::Agnostic);
                assert!(inv.parameters().is_empty());
                assert_eq!(inv.param_optional::<i64>("missing")?, None);
                let opt = inv.get_optional::<i64>("opt")?.copied().unwrap_or(5);
                Ok(*inv.get::<i64>("a")? + opt)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("bad_schema_op", SemanticVersion::new(1, 0, 0))
            .input::<i64>("a")
            .build_raw(|_| Ok(ValueEnvelope::new("not_an_i64".to_owned())?))?,
    );
    b.add_node(NodeBuilder::new("comp", "inspect_op").bind("a", in_a_id.clone()));
    b.add_node(NodeBuilder::new("bad_out", "bad_schema_op").bind("a", in_a_id.clone()));

    let graph = b.build()?;
    assert_eq!(graph.topological_order().len(), 3);
    assert_eq!(graph.nodes().count(), 3);
    assert!(
        graph
            .upstream_dependencies(&tokeiflow::NodeId::from("comp"))
            .is_some()
    );
    assert_eq!(
        graph.downstream_consumers(&in_a_id),
        Some(vec![
            tokeiflow::NodeId::from("bad_out"),
            tokeiflow::NodeId::from("comp"),
        ])
    );

    let mut engine = Engine::new(graph);
    assert_eq!(engine.evaluate_as::<i64>("comp")?.value, 15);
    assert_eq!(engine.evaluate_as::<i64>("in_a")?.value, 10);

    // Wrong downcast type -> EvalError::TypeMismatch
    assert!(matches!(
        engine.evaluate_as::<String>("comp"),
        Err(EvalError::TypeMismatch { .. })
    ));
    // Raw computation returning wrong schema -> EvalError::OutputSchemaMismatch
    assert!(matches!(
        engine.evaluate("bad_out"),
        Err(EvalError::OutputSchemaMismatch { .. })
    ));
    // Mutating a computation node as an input -> EvalError::NotAnInputNode
    assert!(matches!(
        engine.set_input("comp", 1_i64),
        Err(EvalError::NotAnInputNode { .. })
    ));
    assert!(matches!(
        engine.set_input("missing", 1_i64),
        Err(EvalError::UnknownNode { .. })
    ));
    assert!(matches!(
        engine.invalidate_node("missing"),
        Err(EvalError::UnknownNode { .. })
    ));

    // Evaluating an input node directly when unavailable, failed, or absent blocks cleanly.
    engine.set_input_unavailable("in_a", tokeiflow::UnavailabilityReason::NotProvided)?;
    assert!(matches!(
        engine.evaluate("in_a"),
        Err(EvalError::Blocked { .. })
    ));
    engine.set_input_failed("in_a", tokeiflow::FailureInfo::new("e", "boom"))?;
    assert!(matches!(
        engine.evaluate("in_a"),
        Err(EvalError::Blocked { .. })
    ));
    engine.set_input_absent("in_a")?;
    assert!(matches!(
        engine.evaluate("in_a"),
        Err(EvalError::Blocked { .. })
    ));

    Ok(())
}

/// Exercise remaining built-in `FlowValue` types, identifier validation, and `f32::NAN` rejection.
#[test]
fn builtin_values_identifiers_and_canonicalizer_errors() -> TestResult {
    // Built-in FlowValue types
    let _ = ValueEnvelope::new(())?;
    let _ = ValueEnvelope::new(true)?;
    let _ = ValueEnvelope::new(7_u8)?;
    let _ = ValueEnvelope::new(7_u32)?;
    let mut set = BTreeSet::new();
    set.insert(1_i64);
    set.insert(2_i64);
    let _ = ValueEnvelope::new(set)?;
    let mut map = BTreeMap::new();
    map.insert("k".to_owned(), 3_i64);
    let _ = ValueEnvelope::new(map)?;
    let _ = ValueEnvelope::new(DynamicValue::List(vec![
        DynamicValue::Null,
        DynamicValue::Bool(false),
        DynamicValue::Uint(5),
        DynamicValue::Float32(1.5),
        DynamicValue::Float64(2.5),
        DynamicValue::String("ok".to_owned()),
    ]))?;
    assert_eq!(ByteBlob::new(vec![9]).as_slice(), &[9]);

    // f32 NaN rejected
    assert!(matches!(
        ValueEnvelope::new(f32::NAN),
        Err(tokeiflow::IdentityError::AmbiguousFloat {
            issue: tokeiflow::FloatIssue::Nan
        })
    ));

    // Empty and control-character identifiers rejected
    assert!(tokeiflow::NodeId::new("   ").is_err());
    assert!(tokeiflow::NodeId::new("bad\nid").is_err());
    assert!(ValueSchema::new("", SemanticVersion::default()).is_err());

    // TypedCanonicalizer reports clear error if applied to mismatched Rust type
    let canon = tokeiflow::TypedCanonicalizer::<i64, _>::new(
        "i64_only",
        SemanticVersion::new(1, 0, 0),
        |v, enc| {
            enc.write_i64(*v);
            Ok(())
        },
    )?;
    let contract = tokeiflow::EquivalenceContract::canonicalized(canon);
    assert!(matches!(
        contract.equivalence_digest(&ValueEnvelope::new("str".to_owned())?),
        Err(tokeiflow::IdentityError::CanonicalizationFailed { .. })
    ));

    // Initial input value schema mismatch rejected by GraphBuilder::build
    let mut b = GraphBuilder::new();
    b.add_input_schema(
        "bad_init",
        ValueSchema::new("custom.int", SemanticVersion::new(1, 0, 0))?,
        InputState::Available(ValueEnvelope::new("str".to_owned())?),
    );
    assert!(matches!(
        b.build(),
        Err(tokeiflow::GraphError::IncompatiblePortSchema { .. })
    ));

    // Display formatting smoke checks on identities & errors
    let _ = format!(
        "{} {} {} {} {}",
        tokeiflow::Revision(1),
        tokeiflow::Generation(2),
        tokeiflow::AttemptId(3),
        Scope::Global,
        tokeiflow::UnavailabilityReason::NotProvided
    );

    Ok(())
}

fn build_segmented_graph(
    up_calls: &Arc<AtomicUsize>,
    seg_calls: &Arc<AtomicUsize>,
    segments: &[(&str, i64)],
) -> Result<tokeiflow::DependencyGraph, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::new();
    let uc = Arc::clone(up_calls);
    b.register_computation(
        ComputationDefinition::builder::<i64>("shared_upstream", SemanticVersion::new(1, 0, 0))
            .input::<i64>("src")
            .build(move |inv| {
                uc.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("src")? * 10)
            })?,
    );
    let sc = Arc::clone(seg_calls);
    b.register_computation(
        ComputationDefinition::builder::<i64>("segment_metric", SemanticVersion::new(1, 0, 0))
            .input::<i64>("up")
            .input::<i64>("local")
            .build(move |inv| {
                sc.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("up")? + *inv.get::<i64>("local")?)
            })?,
    );

    let src = b.add_input_with_value("src", 5_i64)?;
    b.add_node(
        NodeBuilder::new("upstream", "shared_upstream")
            .scope(Scope::Global)
            .bind_ref("src", &src),
    );

    for (seg_name, local_val) in segments {
        let local_id = format!("{seg_name}_in");
        let local_ref = b.add_input_with_value(local_id, *local_val)?;
        b.add_node(
            NodeBuilder::new(*seg_name, "segment_metric")
                .selection(*seg_name)
                .scope(Scope::keyed("segment", *seg_name)?)
                .bind("up", "upstream")
                .bind_ref("local", &local_ref),
        );
    }

    Ok(b.build()?)
}

/// `Engine::with_catalog` + `into_catalog` / `catalog()` preserves compatible historical
/// entries across graph topology rebuilds (e.g., segment splits) and keeps `AttemptId`s
/// strictly monotonic without colliding with carried-over entries.
#[test]
fn engine_with_catalog_preserves_compatible_entries_across_topology_rebuild() -> TestResult {
    let up_calls = Arc::new(AtomicUsize::new(0));
    let seg_calls = Arc::new(AtomicUsize::new(0));

    // Initial 2-segment graph.
    let g1 = build_segmented_graph(&up_calls, &seg_calls, &[("seg0", 1), ("seg1", 2)])?;
    let mut e1 = Engine::new(g1);
    assert_eq!(e1.evaluate_as::<i64>("seg0")?.value, 51);
    assert_eq!(e1.evaluate_as::<i64>("seg1")?.value, 52);
    assert_eq!(up_calls.swap(0, Ordering::SeqCst), 1);
    assert_eq!(seg_calls.swap(0, Ordering::SeqCst), 2);
    assert_eq!(e1.catalog().len(), 3);
    let max_attempt_v1 = e1
        .inspect_catalog()
        .validated
        .iter()
        .map(|entry| entry.attempt_id.0)
        .max()
        .unwrap_or(0);
    assert_eq!(max_attempt_v1, 3);

    // Rebuild topology: seg0 unchanged, seg1 split into seg1a and seg1b.
    let catalog = e1.into_catalog();
    let g2 = build_segmented_graph(
        &up_calls,
        &seg_calls,
        &[("seg0", 1), ("seg1a", 20), ("seg1b", 21)],
    )?;
    let mut e2 = Engine::with_catalog(g2, catalog);

    // Side-effect-free plan on unchanged seg0 sees complete reuse.
    let plan_seg0 = e2.plan("seg0")?;
    assert_eq!(plan_seg0.outcome, tokeiflow::PlanOutcome::ReadyToReuse);
    assert_eq!(up_calls.load(Ordering::SeqCst), 0);
    assert_eq!(seg_calls.load(Ordering::SeqCst), 0);

    // Evaluating unchanged seg0 executes zero computations and reuses from HistoricalCatalog.
    let r_seg0 = e2.evaluate_as::<i64>("seg0")?;
    assert_eq!(r_seg0.value, 51);
    assert_eq!(r_seg0.explanation.executed_count, 0);
    assert_eq!(up_calls.load(Ordering::SeqCst), 0);
    assert_eq!(seg_calls.load(Ordering::SeqCst), 0);
    assert!(matches!(
        &r_seg0.explanation.nodes[&tokeiflow::NodeId::new("seg0")?].status,
        NodeEvaluationStatus::Reused {
            source: tokeiflow::ReuseSource::HistoricalCatalog,
            ..
        }
    ));

    // Evaluating newly split seg1a and seg1b reuses shared upstream and runs only the new segments.
    let first_split = e2.evaluate_as::<i64>("seg1a")?;
    let second_split = e2.evaluate_as::<i64>("seg1b")?;
    assert_eq!(first_split.value, 70);
    assert_eq!(second_split.value, 71);
    assert_eq!(up_calls.load(Ordering::SeqCst), 0);
    assert_eq!(seg_calls.swap(0, Ordering::SeqCst), 2);

    // AttemptIds continue strictly monotonically above carried-over catalog entries.
    let first_attempt =
        match &first_split.explanation.nodes[&tokeiflow::NodeId::new("seg1a")?].status {
            NodeEvaluationStatus::Executed { attempt_id, .. } => attempt_id.0,
            other => return Err(format!("expected seg1a Executed, got {other:?}").into()),
        };
    let second_attempt =
        match &second_split.explanation.nodes[&tokeiflow::NodeId::new("seg1b")?].status {
            NodeEvaluationStatus::Executed { attempt_id, .. } => attempt_id.0,
            other => return Err(format!("expected seg1b Executed, got {other:?}").into()),
        };
    assert!(first_attempt > max_attempt_v1);
    assert!(second_attempt > first_attempt);

    // Read-only `catalog().clone()` seeds an independent engine without mutating `e2`.
    let cloned_catalog = e2.catalog().clone();
    let g3 = build_segmented_graph(&up_calls, &seg_calls, &[("seg1a", 20)])?;
    let mut e3 = Engine::with_catalog(g3, cloned_catalog);
    let r3 = e3.evaluate_as::<i64>("seg1a")?;
    assert_eq!(r3.value, 70);
    assert_eq!(r3.explanation.executed_count, 0);
    assert_eq!(up_calls.load(Ordering::SeqCst), 0);
    assert_eq!(seg_calls.load(Ordering::SeqCst), 0);

    Ok(())
}

/// Carried-over catalogs reject version-incompatible entries on rebuilt graphs and
/// preserve quarantined conflicts instead of silently clearing them.
#[test]
fn engine_with_catalog_rejects_incompatible_versions_and_preserves_conflicts() -> TestResult {
    let calls = Arc::new(AtomicUsize::new(0));

    let make_graph = |ver: SemanticVersion,
                      factor: i64|
     -> Result<tokeiflow::DependencyGraph, Box<dyn std::error::Error>> {
        let mut b = GraphBuilder::new();
        let c = Arc::clone(&calls);
        b.register_computation(
            ComputationDefinition::builder::<i64>("stage", ver)
                .input::<i64>("x")
                .build(move |inv| {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(*inv.get::<i64>("x")? * factor)
                })?,
        );
        let x = b.add_input_with_value("x", 4_i64)?;
        b.add_node(NodeBuilder::new("out", "stage").bind_ref("x", &x));
        Ok(b.build()?)
    };

    // Populate v1 and quarantine its key with conflicting restored evidence.
    let mut e1 = Engine::new(make_graph(SemanticVersion::new(1, 0, 0), 2)?);
    let first = e1.evaluate_as::<i64>("out")?;
    assert_eq!(first.value, 8);
    assert_eq!(calls.swap(0, Ordering::SeqCst), 1);

    let prov = e1.inspect_provenance("out").ok_or("missing provenance")?;
    let conflicting_val = ValueEnvelope::new(999_i64)?;
    assert!(
        e1.record_external_evidence(
            "out",
            prov.computation_key,
            conflicting_val,
            prov.dependencies.clone(),
        )
        .is_err()
    );

    // 1) Same version on a rebuilt graph must STILL see the quarantined conflict.
    let carried_for_v1 = e1.catalog().clone();
    let mut e_v1_rebuilt = Engine::with_catalog(
        make_graph(SemanticVersion::new(1, 0, 0), 2)?,
        carried_for_v1,
    );
    assert_eq!(
        e_v1_rebuilt.plan("out")?.outcome,
        tokeiflow::PlanOutcome::Blocked
    );
    assert!(matches!(
        e_v1_rebuilt.evaluate_as::<i64>("out"),
        Err(EvalError::Blocked { .. })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // 2) Upgraded version (2.0.0) on a rebuilt graph computes cleanly without hitting v1's entry.
    let carried_for_v2 = e1.into_catalog();
    let mut e_v2 = Engine::with_catalog(
        make_graph(SemanticVersion::new(2, 0, 0), 3)?,
        carried_for_v2,
    );
    assert_eq!(
        e_v2.plan("out")?.outcome,
        tokeiflow::PlanOutcome::NeedsExecution
    );
    let r_v2 = e_v2.evaluate_as::<i64>("out")?;
    assert_eq!(r_v2.value, 12);
    assert_eq!(r_v2.explanation.executed_count, 1);
    assert_eq!(calls.swap(0, Ordering::SeqCst), 1);

    Ok(())
}
