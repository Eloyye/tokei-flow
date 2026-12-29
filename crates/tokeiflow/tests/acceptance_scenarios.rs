//! Acceptance scenarios A–G and the M0 13-step trace replay for TokeiFlow M1.
//!
//! Every deterministic scenario verifies incremental evaluation against the
//! independent clean-run reference oracle (`common::reference_oracle`).

mod common;

use std::collections::BTreeMap;
use std::f64::consts::{E as EULER, PI};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::reference_oracle::{CleanOutcome, evaluate_clean};
use tokeiflow::{
    BlockReason, CanonicalEncoder, ComputationDefinition, Engine, EquivalenceContract, EvalError,
    EvalOptions, FailureInfo, FloatIssue, FlowValue, GraphBuilder, GraphError, IdentityError,
    InputState, InputStateKind, NodeBuilder, NodeEvaluationStatus, NodeId, NodePlanStatus,
    PlanOutcome, PortName, ReuseSource, Scope, SemanticVersion, TypedCanonicalizer,
    UnavailabilityReason, ValueEnvelope, ValueSchema, exact_dependency_evidence,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Verify that `engine.evaluate(target)` agrees exactly with `evaluate_clean`.
///
/// `evaluate_clean` invokes registered closures directly, so tests tracking
/// call counts take deltas strictly around `engine.evaluate` calls.
fn assert_matches_clean_oracle(engine: &Engine, target: &NodeId, actual: &ValueEnvelope) {
    let clean = evaluate_clean(engine.graph(), engine.snapshot(), target);
    assert_eq!(clean, CleanOutcome::Available(actual.clone()));
}

fn take(counter: &AtomicUsize) -> usize {
    counter.swap(0, Ordering::SeqCst)
}

/// Intentionally simulate disk float32 serialization rounding (M0 §3 finding).
#[allow(clippy::cast_possible_truncation)]
fn simulate_f32_disk_roundtrip(value: f64) -> f64 {
    f64::from(value as f32)
}

/// Quantize a finite coordinate to integer millimeters for explicit canonicalization tests.
#[allow(clippy::cast_possible_truncation)]
fn quantize_millimeters(value: f64) -> i64 {
    (value * 1000.0).round() as i64
}

// ============================================================================
// Scenario A — Basic incremental evaluation
// ============================================================================

#[test]
fn scenario_a_basic_incremental_evaluation() -> TestResult {
    let c_runs = Arc::new(AtomicUsize::new(0));
    let d_runs = Arc::new(AtomicUsize::new(0));
    let e_runs = Arc::new(AtomicUsize::new(0));

    let c_cnt = Arc::clone(&c_runs);
    let d_cnt = Arc::clone(&d_runs);
    let e_cnt = Arc::clone(&e_runs);

    let mut builder = GraphBuilder::new();
    let in_a = builder.add_input_with_value("A", 5_i64)?;
    let in_b = builder.add_input_with_value("B", 10_i64)?;

    builder.register_computation(
        ComputationDefinition::builder::<i64>("double", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(move |inv| {
                c_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? * 2)
            })?,
    );
    builder.register_computation(
        ComputationDefinition::builder::<i64>("add_five", SemanticVersion::new(1, 0, 0))
            .input::<i64>("x")
            .build(move |inv| {
                d_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("x")? + 5)
            })?,
    );
    builder.register_computation(
        ComputationDefinition::builder::<i64>("sum", SemanticVersion::new(1, 0, 0))
            .input::<i64>("lhs")
            .input::<i64>("rhs")
            .build(move |inv| {
                e_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("lhs")? + *inv.get::<i64>("rhs")?)
            })?,
    );

    let node_c =
        builder.add_typed_node::<i64>(NodeBuilder::new("C", "double").bind_ref("x", &in_a));
    let node_d =
        builder.add_typed_node::<i64>(NodeBuilder::new("D", "add_five").bind_ref("x", &in_b));
    let node_e = builder.add_typed_node::<i64>(
        NodeBuilder::new("E", "sum")
            .bind_ref("lhs", &node_c)
            .bind_ref("rhs", &node_d),
    );

    let mut engine = Engine::new(builder.build()?);

    // 1. Initial request: A=5, B=10 -> C=10, D=15, E=25 (all computed once).
    let r1 = engine.evaluate_typed(&node_e)?;
    assert_eq!(r1.value, 25);
    assert_eq!((take(&c_runs), take(&d_runs), take(&e_runs)), (1, 1, 1));
    assert_eq!(r1.explanation.executed_count, 3);
    assert_eq!(r1.explanation.reused_count, 0);
    assert_matches_clean_oracle(&engine, node_e.id(), &ValueEnvelope::new(r1.value)?);
    let _ = (take(&c_runs), take(&d_runs), take(&e_runs));

    // Intermediate values are cached (0 executions).
    assert_eq!(engine.evaluate_typed(&node_c)?.value, 10);
    assert_eq!(engine.evaluate_typed(&node_d)?.value, 15);
    assert_eq!((take(&c_runs), take(&d_runs), take(&e_runs)), (0, 0, 0));

    // 2. Change A to 7 -> C=14 (recomputed), D=15 (reused), E=29 (recomputed).
    engine.set_typed_input(&in_a, 7)?;
    assert_eq!((take(&c_runs), take(&d_runs), take(&e_runs)), (0, 0, 0));

    let r2 = engine.evaluate_typed(&node_e)?;
    assert_eq!(r2.value, 29);
    assert_eq!((take(&c_runs), take(&d_runs), take(&e_runs)), (1, 0, 1));
    assert_eq!(r2.explanation.executed_count, 2);
    assert_eq!(r2.explanation.reused_count, 1);
    assert!(matches!(
        r2.explanation.nodes[node_d.id()].status,
        NodeEvaluationStatus::Reused {
            source: ReuseSource::CurrentBinding,
            ..
        }
    ));
    assert_matches_clean_oracle(&engine, node_e.id(), &ValueEnvelope::new(r2.value)?);
    let _ = (take(&c_runs), take(&d_runs), take(&e_runs));

    // 3. Restore A to 5 -> C=10, D=15, E=25, ALL reused from historical catalog!
    engine.set_typed_input(&in_a, 5)?;
    let r3 = engine.evaluate_typed(&node_e)?;
    assert_eq!(r3.value, 25);
    assert_eq!((take(&c_runs), take(&d_runs), take(&e_runs)), (0, 0, 0));
    assert_eq!(r3.explanation.executed_count, 0);
    assert_eq!(r3.explanation.reused_count, 3);
    assert!(matches!(
        r3.explanation.nodes[node_c.id()].status,
        NodeEvaluationStatus::Reused {
            source: ReuseSource::HistoricalCatalog,
            ..
        }
    ));
    assert!(matches!(
        r3.explanation.nodes[node_e.id()].status,
        NodeEvaluationStatus::Reused {
            source: ReuseSource::HistoricalCatalog,
            ..
        }
    ));
    assert_eq!(r3.artifact_id, r1.artifact_id);
    assert_matches_clean_oracle(&engine, node_e.id(), &ValueEnvelope::new(r3.value)?);

    Ok(())
}

// ============================================================================
// Scenario B — Change pruning and independent propagation
// ============================================================================

#[test]
fn scenario_b_change_pruning_and_independent_propagation() -> TestResult {
    let quantize_runs = Arc::new(AtomicUsize::new(0));
    let downstream_runs = Arc::new(AtomicUsize::new(0));
    let q_cnt = Arc::clone(&quantize_runs);
    let d_cnt = Arc::clone(&downstream_runs);

    let mut builder = GraphBuilder::new();
    let raw_cal = builder.add_input_with_value("raw_cal", 20_i64)?;
    let extra = builder.add_input_with_value("extra", 3_i64)?;

    builder.register_computation(
        ComputationDefinition::builder::<i64>("effective_geometry", SemanticVersion::new(1, 0, 0))
            .input::<i64>("raw")
            .build(move |inv| {
                q_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("raw")? / 4)
            })?,
    );
    builder.register_computation(
        ComputationDefinition::builder::<i64>("combine", SemanticVersion::new(1, 0, 0))
            .input::<i64>("geom")
            .input::<i64>("extra")
            .build(move |inv| {
                d_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("geom")? * 10 + *inv.get::<i64>("extra")?)
            })?,
    );

    let geom = builder.add_typed_node::<i64>(
        NodeBuilder::new("geom", "effective_geometry").bind_ref("raw", &raw_cal),
    );
    let out = builder.add_typed_node::<i64>(
        NodeBuilder::new("out", "combine")
            .bind_ref("geom", &geom)
            .bind_ref("extra", &extra),
    );

    let mut engine = Engine::new(builder.build()?);

    let r1 = engine.evaluate_typed(&out)?;
    assert_eq!(r1.value, 53);
    assert_eq!((take(&quantize_runs), take(&downstream_runs)), (1, 1));

    // Change raw_cal 20 -> 21: geom recomputes to 5 (identical output), out prunes & reuses!
    engine.set_typed_input(&raw_cal, 21)?;
    let r2 = engine.evaluate_typed(&out)?;
    assert_eq!(r2.value, 53);
    assert_eq!((take(&quantize_runs), take(&downstream_runs)), (1, 0));
    assert_eq!(r2.explanation.pruned_edge_count, 1);

    match &r2.explanation.nodes[geom.id()].status {
        NodeEvaluationStatus::Executed {
            output_equivalent_to_previous,
            ..
        } => assert!(*output_equivalent_to_previous),
        other => return Err(format!("expected geom Executed, got {other:?}").into()),
    }
    match &r2.explanation.nodes[out.id()].status {
        NodeEvaluationStatus::Reused {
            pruned_edges,
            source,
            ..
        } => {
            assert_eq!(*source, ReuseSource::CurrentBinding);
            assert_eq!(pruned_edges.len(), 1);
            assert_eq!(pruned_edges[0].port, PortName::from("geom"));
            assert_eq!(pruned_edges[0].upstream, *geom.id());
        }
        other => return Err(format!("expected out Reused with pruned edge, got {other:?}").into()),
    }
    assert_matches_clean_oracle(&engine, out.id(), &ValueEnvelope::new(r2.value)?);
    let _ = (take(&quantize_runs), take(&downstream_runs));

    // Compound edit: raw_cal 21 -> 22 (still geom=5, prunes) AND extra 3 -> 7 (must propagate!).
    engine.set_typed_input(&raw_cal, 22)?;
    engine.set_typed_input(&extra, 7)?;
    let r3 = engine.evaluate_typed(&out)?;
    assert_eq!(r3.value, 57);
    assert_eq!((take(&quantize_runs), take(&downstream_runs)), (1, 1));
    match &r3.explanation.nodes[out.id()].status {
        NodeEvaluationStatus::Executed {
            pruned_edges,
            changed_inputs,
            ..
        } => {
            assert_eq!(pruned_edges.len(), 1);
            assert_eq!(pruned_edges[0].port, PortName::from("geom"));
            assert_eq!(changed_inputs.len(), 1);
            assert_eq!(changed_inputs[0].port, PortName::from("extra"));
        }
        other => return Err(format!("expected out Executed, got {other:?}").into()),
    }
    assert_matches_clean_oracle(&engine, out.id(), &ValueEnvelope::new(r3.value)?);

    Ok(())
}

// ============================================================================
// Scenario C — Shared dependencies (diamond DAG + cross-target sharing)
// ============================================================================

struct DiamondFixture {
    engine: Engine,
    shared_runs: Arc<AtomicUsize>,
    left_runs: Arc<AtomicUsize>,
    right_runs: Arc<AtomicUsize>,
    join_runs: Arc<AtomicUsize>,
}

fn build_diamond_fixture() -> Result<DiamondFixture, Box<dyn std::error::Error>> {
    let shared_runs = Arc::new(AtomicUsize::new(0));
    let left_runs = Arc::new(AtomicUsize::new(0));
    let right_runs = Arc::new(AtomicUsize::new(0));
    let join_runs = Arc::new(AtomicUsize::new(0));

    let s_cnt = Arc::clone(&shared_runs);
    let l_cnt = Arc::clone(&left_runs);
    let r_cnt = Arc::clone(&right_runs);
    let j_cnt = Arc::clone(&join_runs);

    let mut b = GraphBuilder::new();
    let root = b.add_input_with_value("root", 6_i64)?;
    let twin_root = b.add_input_with_value("twin_root", 6_i64)?;

    b.register_computation(
        ComputationDefinition::builder::<i64>("expensive", SemanticVersion::new(1, 0, 0))
            .input::<i64>("v")
            .build(move |inv| {
                s_cnt.fetch_add(1, Ordering::SeqCst);
                let v = *inv.get::<i64>("v")?;
                Ok(v * v)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("left_op", SemanticVersion::new(1, 0, 0))
            .input::<i64>("s")
            .build(move |inv| {
                l_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("s")? + 1)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("right_op", SemanticVersion::new(1, 0, 0))
            .input::<i64>("s")
            .build(move |inv| {
                r_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("s")? * 2)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("join", SemanticVersion::new(1, 0, 0))
            .input::<i64>("l")
            .input::<i64>("r")
            .build(move |inv| {
                j_cnt.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("l")? + *inv.get::<i64>("r")?)
            })?,
    );

    let shared = b.add_typed_node::<i64>(
        NodeBuilder::new("shared", "expensive")
            .scope(Scope::Agnostic)
            .bind_ref("v", &root),
    );
    b.add_node(
        NodeBuilder::new("shared_twin", "expensive")
            .selection("twin")
            .scope(Scope::Agnostic)
            .bind_ref("v", &twin_root),
    );
    let left = b.add_typed_node::<i64>(NodeBuilder::new("left", "left_op").bind_ref("s", &shared));
    let right =
        b.add_typed_node::<i64>(NodeBuilder::new("right", "right_op").bind_ref("s", &shared));
    b.add_node(
        NodeBuilder::new("join", "join")
            .bind_ref("l", &left)
            .bind_ref("r", &right),
    );

    Ok(DiamondFixture {
        engine: Engine::new(b.build()?),
        shared_runs,
        left_runs,
        right_runs,
        join_runs,
    })
}

#[test]
fn scenario_c_shared_diamond_and_cross_target_reuse() -> TestResult {
    let mut fx = build_diamond_fixture()?;

    let res = fx.engine.evaluate_as::<i64>("join")?;
    assert_eq!(res.value, 109);
    assert_eq!(
        (
            take(&fx.shared_runs),
            take(&fx.left_runs),
            take(&fx.right_runs),
            take(&fx.join_runs),
        ),
        (1, 1, 1, 1)
    );
    assert_matches_clean_oracle(
        &fx.engine,
        &NodeId::from("join"),
        &ValueEnvelope::new(res.value)?,
    );
    let _ = (
        take(&fx.shared_runs),
        take(&fx.left_runs),
        take(&fx.right_runs),
        take(&fx.join_runs),
    );

    // Cross-target sharing: evaluating shared_twin reuses shared's validated result!
    let twin_res = fx.engine.evaluate_as::<i64>("shared_twin")?;
    assert_eq!(twin_res.value, 36);
    assert_eq!(take(&fx.shared_runs), 0);
    match &twin_res.explanation.nodes[&NodeId::from("shared_twin")].status {
        NodeEvaluationStatus::Reused {
            source: ReuseSource::SharedFromTarget(origin),
            ..
        } => assert_eq!(origin.node, NodeId::from("shared")),
        other => return Err(format!("expected SharedFromTarget reuse, got {other:?}").into()),
    }

    // Mutate root: shared runs once; all diamond consumers run once.
    fx.engine.set_input("root", 7_i64)?;
    let res2 = fx.engine.evaluate_as::<i64>("join")?;
    assert_eq!(res2.value, 148);
    assert_eq!(
        (
            take(&fx.shared_runs),
            take(&fx.left_runs),
            take(&fx.right_runs),
            take(&fx.join_runs),
        ),
        (1, 1, 1, 1)
    );
    assert_matches_clean_oracle(
        &fx.engine,
        &NodeId::from("join"),
        &ValueEnvelope::new(res2.value)?,
    );

    Ok(())
}

// ============================================================================
// Scenario D — Representative 8-stage video analysis workflow + M0 13-step trace
// ============================================================================

#[derive(Clone, Debug, Default)]
struct StageCounters {
    raw_detections: Arc<AtomicUsize>,
    court_calibration: Arc<AtomicUsize>,
    player_tracking: Arc<AtomicUsize>,
    solved_ball: Arc<AtomicUsize>,
    ball_flight: Arc<AtomicUsize>,
    auto_events: Arc<AtomicUsize>,
}

impl StageCounters {
    fn take_all(&self) -> (usize, usize, usize, usize, usize, usize) {
        (
            take(&self.raw_detections),
            take(&self.court_calibration),
            take(&self.player_tracking),
            take(&self.solved_ball),
            take(&self.ball_flight),
            take(&self.auto_events),
        )
    }
}

fn register_video_definitions(
    b: &mut GraphBuilder,
    counts: &StageCounters,
    flight_version: SemanticVersion,
) -> Result<(), Box<dyn std::error::Error>> {
    let c_raw = Arc::clone(&counts.raw_detections);
    b.register_computation(
        ComputationDefinition::builder::<i64>(
            "raw_player_detections",
            SemanticVersion::new(1, 0, 0),
        )
        .input::<String>("video")
        .input::<String>("model")
        .build(move |inv| {
            c_raw.fetch_add(1, Ordering::SeqCst);
            let v = i64::try_from(inv.get::<String>("video")?.len()).unwrap_or(0);
            let m = i64::try_from(inv.get::<String>("model")?.len()).unwrap_or(0);
            let seg_idx = *inv.param::<i64>("seg_index")?;
            Ok(v * 10 + m + seg_idx)
        })?,
    );

    let c_cal = Arc::clone(&counts.court_calibration);
    b.register_computation(
        ComputationDefinition::builder::<i64>("court_calibration", SemanticVersion::new(1, 0, 0))
            .input::<i64>("landmarks")
            .build(move |inv| {
                c_cal.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("landmarks")? / 2)
            })?,
    );

    let c_trk = Arc::clone(&counts.player_tracking);
    b.register_computation(
        ComputationDefinition::builder::<i64>("player_tracking", SemanticVersion::new(1, 0, 0))
            .input::<i64>("raw_seg1")
            .input::<i64>("raw_seg2")
            .input::<i64>("calibration")
            .input::<i64>("anchors_seg1")
            .input::<i64>("anchors_seg2")
            .build(move |inv| {
                c_trk.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("raw_seg1")?
                    + *inv.get::<i64>("raw_seg2")?
                    + *inv.get::<i64>("calibration")? * 3
                    + *inv.get::<i64>("anchors_seg1")? * 5
                    + *inv.get::<i64>("anchors_seg2")? * 7)
            })?,
    );

    let c_ball = Arc::clone(&counts.solved_ball);
    b.register_computation(
        ComputationDefinition::builder::<i64>("solved_ball_path", SemanticVersion::new(1, 0, 0))
            .input::<i64>("candidates")
            .input::<i64>("calibration")
            .input::<String>("model")
            .build(move |inv| {
                c_ball.fetch_add(1, Ordering::SeqCst);
                let model_len = i64::try_from(inv.get::<String>("model")?.len()).unwrap_or(0);
                Ok(*inv.get::<i64>("candidates")?
                    + *inv.get::<i64>("calibration")? * 10
                    + model_len)
            })?,
    );

    let c_flight = Arc::clone(&counts.ball_flight);
    b.register_computation(
        ComputationDefinition::builder::<i64>("ball_flight", flight_version)
            .input::<i64>("ball_path")
            .input::<i64>("calibration")
            .input::<i64>("recorded_shots")
            .optional_input::<i64>("player_tracking")
            .build(move |inv| {
                c_flight.fetch_add(1, Ordering::SeqCst);
                let tracking = inv
                    .get_optional::<i64>("player_tracking")?
                    .copied()
                    .unwrap_or(0);
                Ok(*inv.get::<i64>("ball_path")?
                    + *inv.get::<i64>("calibration")?
                    + *inv.get::<i64>("recorded_shots")? * 100
                    + tracking)
            })?,
    );

    let c_evt = Arc::clone(&counts.auto_events);
    b.register_computation(
        ComputationDefinition::builder::<i64>("automatic_events", SemanticVersion::new(1, 0, 0))
            .input::<i64>("ball_path")
            .input::<i64>("repeated_frames")
            .optional_input::<i64>("player_tracking")
            .input::<String>("event_model")
            .build(move |inv| {
                c_evt.fetch_add(1, Ordering::SeqCst);
                let tracking = inv
                    .get_optional::<i64>("player_tracking")?
                    .copied()
                    .unwrap_or(0);
                let model_len = i64::try_from(inv.get::<String>("event_model")?.len()).unwrap_or(0);
                Ok(*inv.get::<i64>("ball_path")?
                    + *inv.get::<i64>("repeated_frames")? * 1000
                    + tracking
                    + model_len)
            })?,
    );

    Ok(())
}

fn build_video_workflow_engine(
    flight_version: SemanticVersion,
) -> Result<(Engine, StageCounters), Box<dyn std::error::Error>> {
    let counts = StageCounters::default();
    let mut b = GraphBuilder::with_workspace("match-001");

    b.add_input_with_value("video_source", "broadcast_cam_a_v1".to_owned())?;
    b.add_input_with_value("detector_model", "yolo_pose_v2".to_owned())?;
    b.add_input_with_value("raw_landmarks", 20_i64)?;
    b.add_input_with_value("ball_model", "ball_net_v1".to_owned())?;
    b.add_input_with_value("event_model", "event_det_v1".to_owned())?;

    for seg in ["seg1", "seg2"] {
        b.add_input_with_value(format!("{seg}/anchors"), 10_i64)?;
        b.add_input_with_value(format!("{seg}/ball_candidates"), 100_i64)?;
        b.add_input_with_value(format!("{seg}/recorded_shots"), 1_i64)?;
        b.add_input_with_value(format!("{seg}/repeated_frames"), 0_i64)?;
    }

    register_video_definitions(&mut b, &counts, flight_version)?;

    for (idx, seg) in ["seg1", "seg2"].iter().enumerate() {
        b.add_node(
            NodeBuilder::new(format!("{seg}/raw_detections"), "raw_player_detections")
                .selection(*seg)
                .scope(Scope::keyed("segment", *seg)?)
                .param("seg_index", i64::try_from(idx + 1).unwrap_or(1))?
                .bind("video", "video_source")
                .bind("model", "detector_model"),
        );
    }

    b.add_node(
        NodeBuilder::new("court_calibration", "court_calibration")
            .selection("match")
            .scope(Scope::Global)
            .bind("landmarks", "raw_landmarks"),
    );

    b.add_node(
        NodeBuilder::new("player_tracking", "player_tracking")
            .selection("match")
            .scope(Scope::Global)
            .bind("raw_seg1", "seg1/raw_detections")
            .bind("raw_seg2", "seg2/raw_detections")
            .bind("calibration", "court_calibration")
            .bind("anchors_seg1", "seg1/anchors")
            .bind("anchors_seg2", "seg2/anchors"),
    );

    for seg in ["seg1", "seg2"] {
        b.add_node(
            NodeBuilder::new(format!("{seg}/solved_ball_path"), "solved_ball_path")
                .selection(seg)
                .scope(Scope::keyed("segment", seg)?)
                .bind("candidates", format!("{seg}/ball_candidates"))
                .bind("calibration", "court_calibration")
                .bind("model", "ball_model"),
        );
        b.add_node(
            NodeBuilder::new(format!("{seg}/ball_flight"), "ball_flight")
                .selection(seg)
                .scope(Scope::keyed("segment", seg)?)
                .bind("ball_path", format!("{seg}/solved_ball_path"))
                .bind("calibration", "court_calibration")
                .bind("recorded_shots", format!("{seg}/recorded_shots"))
                .bind("player_tracking", "player_tracking"),
        );
        b.add_node(
            NodeBuilder::new(format!("{seg}/automatic_events"), "automatic_events")
                .selection(seg)
                .scope(Scope::keyed("segment", seg)?)
                .bind("ball_path", format!("{seg}/solved_ball_path"))
                .bind("repeated_frames", format!("{seg}/repeated_frames"))
                .bind("player_tracking", "player_tracking")
                .bind("event_model", "event_model"),
        );
    }

    Ok((Engine::new(b.build()?), counts))
}

#[test]
fn scenario_d_representative_video_analysis_workflow() -> TestResult {
    let (mut engine, counts) = build_video_workflow_engine(SemanticVersion::new(1, 0, 0))?;

    let f1 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    let e1 = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    assert_eq!(counts.take_all(), (2, 1, 1, 1, 1, 1));
    assert_matches_clean_oracle(
        &engine,
        &NodeId::from("seg1/ball_flight"),
        &ValueEnvelope::new(f1.value)?,
    );
    assert_matches_clean_oracle(
        &engine,
        &NodeId::from("seg1/automatic_events"),
        &ValueEnvelope::new(e1.value)?,
    );
    let _ = counts.take_all();

    // 1. Calibration edit (20 -> 22): preserves raw_player_detections!
    engine.set_input("raw_landmarks", 22_i64)?;
    let f2 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    let e2 = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    assert_ne!(f2.value, f1.value);
    assert_eq!(counts.take_all(), (0, 1, 1, 1, 1, 1));
    assert_matches_clean_oracle(
        &engine,
        &NodeId::from("seg1/ball_flight"),
        &ValueEnvelope::new(f2.value)?,
    );
    assert_matches_clean_oracle(
        &engine,
        &NodeId::from("seg1/automatic_events"),
        &ValueEnvelope::new(e2.value)?,
    );
    let _ = counts.take_all();

    // 2. Equivalent resolved geometry (22 -> 23): court_calibration prunes!
    engine.set_input("raw_landmarks", 23_i64)?;
    let f3 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    let e3 = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    assert_eq!(f3.value, f2.value);
    assert_eq!(e3.value, e2.value);
    assert_eq!(counts.take_all(), (0, 1, 0, 0, 0, 0));
    assert!(f3.explanation.pruned_edge_count >= 1);

    // 3. Recorded bounce edit affects ball_flight independently of automatic_events.
    engine.set_input("seg1/recorded_shots", 2_i64)?;
    let f4 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    let e4 = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    assert_ne!(f4.value, f3.value);
    assert_eq!(e4.value, e3.value);
    assert_eq!(counts.take_all(), (0, 0, 0, 0, 1, 0));

    // 4. Repeated-frame edit affects automatic_events independently of ball_flight.
    engine.set_input("seg1/repeated_frames", 1_i64)?;
    let f5 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    let e5 = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    assert_eq!(f5.value, f4.value);
    assert_ne!(e5.value, e4.value);
    assert_eq!(counts.take_all(), (0, 0, 0, 0, 0, 1));

    // 5. Undo recovers prior compatible results with 0 executions.
    engine.set_input("seg1/recorded_shots", 1_i64)?;
    engine.set_input("raw_landmarks", 20_i64)?;
    let f_undo = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    assert_eq!(f_undo.value, f1.value);
    assert_eq!(f_undo.explanation.executed_count, 0);
    assert_eq!(counts.take_all(), (0, 0, 0, 0, 0, 0));

    // 6. Global dependency: late seg2/anchors edit invalidates match-wide tracking and earlier seg1!
    engine.set_input("seg2/anchors", 99_i64)?;
    let f_global = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    let e_global = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    assert_ne!(f_global.value, f_undo.value);
    assert_eq!(counts.take_all(), (0, 0, 1, 0, 1, 1));
    assert_matches_clean_oracle(
        &engine,
        &NodeId::from("seg1/ball_flight"),
        &ValueEnvelope::new(f_global.value)?,
    );
    assert_matches_clean_oracle(
        &engine,
        &NodeId::from("seg1/automatic_events"),
        &ValueEnvelope::new(e_global.value)?,
    );
    let _ = counts.take_all();

    // 7. Model switch & restore + SemanticVersion bump.
    engine.set_input("event_model", "event_det_v2_large".to_owned())?;
    let e_model = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    assert_ne!(e_model.value, e_global.value);
    assert_eq!(counts.take_all(), (0, 0, 0, 0, 0, 1));

    engine.set_input("event_model", "event_det_v1".to_owned())?;
    let e_restored = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    assert_eq!(e_restored.value, e_global.value);
    assert_eq!(e_restored.explanation.executed_count, 0);

    let (mut engine_v2, _) = build_video_workflow_engine(SemanticVersion::new(2, 0, 0))?;
    let f_v2 = engine_v2.evaluate_as::<i64>("seg1/ball_flight")?;
    assert_ne!(f_v2.computation_key, f1.computation_key);

    Ok(())
}

fn build_m0_trace_engine() -> Result<Engine, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::with_workspace("m0-trace");
    b.add_input::<u32>("calibration");
    b.add_input::<u32>("shot");
    b.add_input::<u32>("repeats");
    b.add_input::<u32>("model");
    b.add_input::<u32>("player");

    b.register_computation(
        ComputationDefinition::builder::<u32>("geometry", SemanticVersion::new(1, 0, 0))
            .input::<u32>("calibration")
            .build(|inv| Ok(*inv.get::<u32>("calibration")? / 2))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<Vec<u32>>("flight", SemanticVersion::new(1, 0, 0))
            .input::<u32>("geometry")
            .input::<u32>("shot")
            .input::<u32>("model")
            .optional_input::<u32>("player")
            .build(|inv| {
                Ok(vec![
                    *inv.get::<u32>("geometry")?,
                    *inv.get::<u32>("shot")?,
                    *inv.get::<u32>("model")?,
                    inv.get_optional::<u32>("player")?.copied().unwrap_or(0),
                ])
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<Vec<u32>>("event", SemanticVersion::new(1, 0, 0))
            .input::<u32>("geometry")
            .input::<u32>("repeats")
            .input::<u32>("model")
            .optional_input::<u32>("player")
            .build(|inv| {
                Ok(vec![
                    *inv.get::<u32>("geometry")?,
                    *inv.get::<u32>("repeats")?,
                    *inv.get::<u32>("model")?,
                    inv.get_optional::<u32>("player")?.copied().unwrap_or(0),
                ])
            })?,
    );

    b.add_node(NodeBuilder::new("geometry", "geometry").bind("calibration", "calibration"));
    b.add_node(
        NodeBuilder::new("flight", "flight")
            .bind("geometry", "geometry")
            .bind("shot", "shot")
            .bind("model", "model")
            .bind("player", "player"),
    );
    b.add_node(
        NodeBuilder::new("event", "event")
            .bind("geometry", "geometry")
            .bind("repeats", "repeats")
            .bind("model", "model")
            .bind("player", "player"),
    );

    Ok(Engine::new(b.build()?))
}

/// Replay all 13 scripted steps from `experiments/m0/trace.tsv` through the production M1 Engine.
#[test]
fn scenario_d_m0_13_step_trace_replay() -> TestResult {
    let trace_tsv = include_str!("../../../experiments/m0/trace.tsv");
    let mut engine = build_m0_trace_engine()?;

    for line in trace_tsv.lines().skip(1).filter(|l| !l.trim().is_empty()) {
        let cols: Vec<&str> = line.split('\t').collect();
        let edit_name = cols[0];
        let cal: u32 = cols[1].parse()?;
        let shot: u32 = cols[2].parse()?;
        let repeats: u32 = cols[3].parse()?;
        let model: u32 = cols[4].parse()?;
        let desired_player: u32 = cols[5].parse()?;
        let actual_player: u32 = cols[6].parse()?;
        let expected_flight = cols[7];
        let expected_event = cols[8];

        engine.set_input("calibration", cal)?;
        engine.set_input("shot", shot)?;
        engine.set_input("repeats", repeats)?;
        engine.set_input("model", model)?;

        if desired_player == actual_player {
            engine.set_input("player", actual_player)?;
            let f_rep = engine.evaluate_as::<Vec<u32>>("flight")?;
            let e_rep = engine.evaluate_as::<Vec<u32>>("event")?;

            let observed_flight = match f_rep.explanation.nodes[&NodeId::from("flight")].status {
                NodeEvaluationStatus::Reused { .. } => "hit",
                NodeEvaluationStatus::Executed { .. } => "miss",
                _ => "other",
            };
            let observed_event = match e_rep.explanation.nodes[&NodeId::from("event")].status {
                NodeEvaluationStatus::Reused { .. } => "hit",
                NodeEvaluationStatus::Executed { .. } => "miss",
                _ => "other",
            };
            assert_eq!(
                observed_flight, expected_flight,
                "flight step '{edit_name}'"
            );
            assert_eq!(observed_event, expected_event, "event step '{edit_name}'");
            assert_eq!(f_rep.value, vec![cal / 2, shot, model, actual_player]);
            assert_eq!(e_rep.value, vec![cal / 2, repeats, model, actual_player]);
        } else {
            engine.set_input_unavailable(
                "player",
                UnavailabilityReason::Pending {
                    desired: Some(format!("P{desired_player}")),
                },
            )?;
            assert_eq!(expected_flight, "deferred", "step {edit_name}");
            assert_eq!(expected_event, "deferred", "step {edit_name}");
            assert_eq!(engine.plan("flight")?.outcome, PlanOutcome::Blocked);
            assert_eq!(engine.plan("event")?.outcome, PlanOutcome::Blocked);
            assert!(matches!(
                engine.evaluate("flight"),
                Err(EvalError::Blocked { .. })
            ));
            assert!(matches!(
                engine.evaluate("event"),
                Err(EvalError::Blocked { .. })
            ));
        }
    }

    Ok(())
}

// ============================================================================
// Scenario E — Numerical identity regression & explicit canonicalization (M0-Q2)
// ============================================================================

#[derive(Clone, Debug, PartialEq)]
struct BallPath {
    coords: Vec<(f64, f64)>,
}

impl FlowValue for BallPath {
    fn schema() -> ValueSchema {
        ValueSchema {
            name: "demo.ball_path".to_owned(),
            version: SemanticVersion::new(1, 0, 0),
        }
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_struct_header("BallPath", 1);
        encoder.write_seq_header(self.coords.len());
        for &(x, y) in &self.coords {
            encoder.write_tuple_header(2);
            encoder.write_f64(x)?;
            encoder.write_f64(y)?;
        }
        Ok(())
    }
}

#[test]
fn scenario_e_numerical_identity_conflict_and_threshold_regression() -> TestResult {
    // 1. Fresh f64 vs float32-restored coordinates (reproducing M0 §3 finding).
    let fresh_path = BallPath {
        coords: vec![(PI, EULER)],
    };
    let restored_f32_path = BallPath {
        coords: fresh_path
            .coords
            .iter()
            .map(|&(x, y)| {
                (
                    simulate_f32_disk_roundtrip(x),
                    simulate_f32_disk_roundtrip(y),
                )
            })
            .collect(),
    };
    assert_ne!(fresh_path.coords, restored_f32_path.coords);

    let fresh_env = ValueEnvelope::new(fresh_path.clone())?;
    let restored_env = ValueEnvelope::new(restored_f32_path)?;
    assert_ne!(fresh_env.content_digest(), restored_env.content_digest());
    assert_ne!(fresh_env.artifact_id(), restored_env.artifact_id());

    // 2. Matching ComputationKey conflict quarantine: fresh vs disk-restored for SAME key!
    let mut b = GraphBuilder::new();
    let seed = b.add_input_with_value("seed", 1_i64)?;
    b.register_computation(
        ComputationDefinition::builder::<BallPath>("solve_ball", SemanticVersion::new(1, 0, 0))
            .input::<i64>("seed")
            .build(move |_| Ok(fresh_path.clone()))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<String>("classify", SemanticVersion::new(1, 0, 0))
            .input::<BallPath>("path")
            .build(|inv| {
                let p = inv.get::<BallPath>("path")?;
                let label = if p.coords[0].0 >= 0.5_f64 {
                    "in"
                } else {
                    "out"
                };
                Ok(label.to_owned())
            })?,
    );
    let solve = b.add_typed_node::<BallPath>(
        NodeBuilder::new("solve", "solve_ball").bind_ref("seed", &seed),
    );
    b.add_node(NodeBuilder::new("classify", "classify").bind_ref("path", &solve));
    let mut engine = Engine::new(b.build()?);

    let solved_fresh = engine.evaluate_typed(&solve)?;
    let key = solved_fresh
        .computation_key
        .ok_or("expected computation key on solve")?;

    let mut deps = BTreeMap::new();
    deps.insert(
        PortName::from("seed"),
        exact_dependency_evidence(Some(seed.id().clone()), &ValueEnvelope::new(1_i64)?)?,
    );
    let conflict_err = engine.record_external_evidence("solve", key, restored_env, deps);
    assert!(matches!(
        conflict_err,
        Err(EvalError::ConflictingEvidence {
            existing_artifact,
            observed_artifact,
            ..
        }) if existing_artifact == fresh_env.artifact_id()
            && observed_artifact != existing_artifact
    ));
    assert_eq!(engine.plan("classify")?.outcome, PlanOutcome::Blocked);
    assert!(matches!(
        engine.evaluate("classify"),
        Err(EvalError::Blocked { .. })
    ));

    Ok(())
}

#[test]
fn scenario_e_threshold_crossing_prevents_false_hit() -> TestResult {
    // 0.49999999_f64 (< 0.5 -> "out") rounds to 0.5_f64 (>= 0.5 -> "in") in f32!
    let x_fresh = 0.499_999_99_f64;
    let x_restored = simulate_f32_disk_roundtrip(x_fresh);
    assert!(x_fresh < 0.5_f64);
    assert!(x_restored >= 0.5_f64);

    let classify_runs = Arc::new(AtomicUsize::new(0));
    let c_cnt = Arc::clone(&classify_runs);
    let mut tb = GraphBuilder::new();
    let ball_in = tb.add_input_with_value(
        "ball_in",
        BallPath {
            coords: vec![(x_fresh, 0.0)],
        },
    )?;
    tb.register_computation(
        ComputationDefinition::builder::<String>("threshold_event", SemanticVersion::new(1, 0, 0))
            .input::<BallPath>("path")
            .build(move |inv| {
                c_cnt.fetch_add(1, Ordering::SeqCst);
                let x = inv.get::<BallPath>("path")?.coords[0].0;
                Ok(if x >= 0.5_f64 { "in" } else { "out" }.to_owned())
            })?,
    );
    let thresh = tb.add_typed_node::<String>(
        NodeBuilder::new("thresh", "threshold_event").bind_ref("path", &ball_in),
    );
    let mut t_engine = Engine::new(tb.build()?);

    let fresh_class = t_engine.evaluate_typed(&thresh)?;
    assert_eq!(fresh_class.value, "out");
    assert_eq!(classify_runs.load(Ordering::SeqCst), 1);

    t_engine.set_typed_input(
        &ball_in,
        BallPath {
            coords: vec![(x_restored, 0.0)],
        },
    )?;
    let restored_class = t_engine.evaluate_typed(&thresh)?;
    assert_eq!(restored_class.value, "in");
    assert_eq!(classify_runs.load(Ordering::SeqCst), 2);
    assert_ne!(fresh_class.computation_key, restored_class.computation_key);

    Ok(())
}

#[test]
fn scenario_e_explicit_versioned_canonicalization() -> TestResult {
    let canonicalizer = TypedCanonicalizer::<BallPath, _>::new(
        "quantize_court_mm",
        SemanticVersion::new(1, 0, 0),
        |path, enc| {
            enc.write_seq_header(path.coords.len());
            for &(x, y) in &path.coords {
                if x.is_nan() || y.is_nan() {
                    return Err(IdentityError::AmbiguousFloat {
                        issue: FloatIssue::Nan,
                    });
                }
                enc.write_i64(quantize_millimeters(x));
                enc.write_i64(quantize_millimeters(y));
            }
            Ok(())
        },
    )?;

    let down_runs = Arc::new(AtomicUsize::new(0));
    let dc = Arc::clone(&down_runs);
    let mut cb = GraphBuilder::new();
    let raw_coord = cb.add_input_with_value("raw_coord", PI)?;
    cb.register_computation(
        ComputationDefinition::builder::<BallPath>("path_stage", SemanticVersion::new(1, 0, 0))
            .input::<f64>("x")
            .equivalence(EquivalenceContract::canonicalized(canonicalizer))
            .build(|inv| {
                let x = *inv.get::<f64>("x")?;
                Ok(BallPath {
                    coords: vec![(x, 1.0)],
                })
            })?,
    );
    cb.register_computation(
        ComputationDefinition::builder::<i64>("coarse_summary", SemanticVersion::new(1, 0, 0))
            .input::<BallPath>("path")
            .build(move |inv| {
                dc.fetch_add(1, Ordering::SeqCst);
                let x = inv.get::<BallPath>("path")?.coords[0].0;
                Ok(quantize_millimeters(x))
            })?,
    );
    let p_node = cb.add_typed_node::<BallPath>(
        NodeBuilder::new("p_node", "path_stage").bind_ref("x", &raw_coord),
    );
    let s_node = cb.add_typed_node::<i64>(
        NodeBuilder::new("s_node", "coarse_summary").bind_ref("path", &p_node),
    );
    let mut c_engine = Engine::new(cb.build()?);

    let c1 = c_engine.evaluate_typed(&s_node)?;
    assert_eq!(c1.value, 3142);
    assert_eq!(down_runs.load(Ordering::SeqCst), 1);
    let p1_art = c_engine
        .inspect_provenance("p_node")
        .ok_or("missing provenance")?
        .artifact_id;

    // Float32-rounded input: exact ArtifactId differs, yet declared quantize_court_mm@1.0.0
    // EquivalenceDigest matches -> downstream prunes explicitly!
    c_engine.set_typed_input(&raw_coord, simulate_f32_disk_roundtrip(PI))?;
    let c2 = c_engine.evaluate_typed(&s_node)?;
    assert_eq!(c2.value, 3142);
    assert_eq!(down_runs.load(Ordering::SeqCst), 1);
    let p2_art = c_engine
        .inspect_provenance("p_node")
        .ok_or("missing provenance")?
        .artifact_id;
    assert_ne!(p1_art, p2_art);
    assert_eq!(c2.explanation.pruned_edge_count, 1);
    let (_, pruned) = c2.explanation.pruned_edges()[0];
    assert_eq!(pruned.equivalence_contract.contract_id, "quantize_court_mm");
    assert_eq!(
        pruned.equivalence_contract.version,
        SemanticVersion::new(1, 0, 0)
    );
    assert!(!pruned.equivalence_contract.is_exact);

    Ok(())
}

// ============================================================================
// Scenario F — Invalid graph configurations and invalid inputs
// ============================================================================

#[test]
fn scenario_f_invalid_graph_topology_and_ports() -> TestResult {
    let id_def = ComputationDefinition::builder::<i64>("id", SemanticVersion::new(1, 0, 0))
        .input::<i64>("x")
        .build(|inv| Ok(*inv.get::<i64>("x")?))?;

    // 1. 3-node cycle (A -> B -> C -> A)
    let mut b = GraphBuilder::new();
    b.register_computation(id_def.clone());
    b.add_node(NodeBuilder::new("A", "id").bind("x", "C"));
    b.add_node(NodeBuilder::new("B", "id").bind("x", "A"));
    b.add_node(NodeBuilder::new("C", "id").bind("x", "B"));
    match b.build() {
        Err(GraphError::CycleDetected { path }) => {
            assert!(path.len() >= 4, "expected 3-node cycle path, got {path:?}");
            assert_eq!(path.first(), path.last());
        }
        other => return Err(format!("expected CycleDetected, got {other:?}").into()),
    }

    // 2. Self-loop cycle (S -> S)
    let mut b = GraphBuilder::new();
    b.register_computation(id_def.clone());
    b.add_node(NodeBuilder::new("S", "id").bind("x", "S"));
    assert!(matches!(
        b.build(),
        Err(GraphError::CycleDetected { path }) if path == vec![NodeId::from("S"), NodeId::from("S")]
    ));

    // 3. Dangling dependency
    let mut b = GraphBuilder::new();
    b.register_computation(id_def.clone());
    b.add_node(NodeBuilder::new("A", "id").bind("x", "missing_upstream"));
    assert!(matches!(
        b.build(),
        Err(GraphError::DanglingDependency { consumer, missing_upstream, .. })
            if consumer == NodeId::from("A") && missing_upstream == NodeId::from("missing_upstream")
    ));

    // 4. Duplicate node, duplicate kind, duplicate port
    let mut b = GraphBuilder::new();
    b.add_input::<i64>("dup");
    b.add_input::<i64>("dup");
    assert!(matches!(
        b.build(),
        Err(GraphError::DuplicateNode { node }) if node == NodeId::from("dup")
    ));

    let mut b = GraphBuilder::new();
    b.register_computation(id_def.clone());
    b.register_computation(id_def.clone());
    assert!(matches!(
        b.build(),
        Err(GraphError::DuplicateComputationKind { .. })
    ));

    let dup_port = ComputationDefinition::builder::<i64>("bad", SemanticVersion::new(1, 0, 0))
        .input::<i64>("p")
        .input::<i64>("p")
        .build(|_| Ok(0_i64));
    assert!(matches!(dup_port, Err(GraphError::DuplicatePort { .. })));

    // 5. Unknown computation kind, missing required port, unknown port
    let mut b = GraphBuilder::new();
    b.add_node(NodeBuilder::new("n1", "nonexistent"));
    assert!(matches!(
        b.build(),
        Err(GraphError::UnknownComputationKind { .. })
    ));

    let mut b = GraphBuilder::new();
    b.register_computation(id_def.clone());
    b.add_node(NodeBuilder::new("n1", "id"));
    assert!(matches!(
        b.build(),
        Err(GraphError::MissingRequiredPort { .. })
    ));

    let mut b = GraphBuilder::new();
    b.register_computation(id_def);
    b.add_input::<i64>("src");
    b.add_node(
        NodeBuilder::new("n1", "id")
            .bind("x", "src")
            .bind("bogus", "src"),
    );
    assert!(matches!(b.build(), Err(GraphError::UnknownPort { .. })));

    Ok(())
}

#[test]
fn scenario_f_invalid_schemas_workspaces_and_runtime_inputs() -> TestResult {
    let id_def = ComputationDefinition::builder::<i64>("id", SemanticVersion::new(1, 0, 0))
        .input::<i64>("x")
        .build(|inv| Ok(*inv.get::<i64>("x")?))?;

    // Incompatible port schema
    let mut b = GraphBuilder::new();
    b.register_computation(id_def.clone());
    b.add_input::<String>("str_in");
    b.add_node(NodeBuilder::new("n1", "id").bind("x", "str_in"));
    assert!(matches!(
        b.build(),
        Err(GraphError::IncompatiblePortSchema { .. })
    ));

    // Required port explicitly bound as IntentionallyAbsent
    let mut b = GraphBuilder::new();
    b.register_computation(id_def.clone());
    b.add_node(NodeBuilder::new("n1", "id").bind_absent("x"));
    assert!(matches!(
        b.build(),
        Err(GraphError::RequiredPortCannotBeAbsent { .. })
    ));

    // Cross-workspace dependency rejected
    let mut b = GraphBuilder::with_workspace("ws_a");
    b.register_computation(id_def);
    b.add_input::<i64>("in_a");
    b.add_node(
        NodeBuilder::new("node_b", "id")
            .workspace("ws_b")
            .bind("x", "in_a"),
    );
    assert!(matches!(
        b.build(),
        Err(GraphError::CrossWorkspaceDependency { .. })
    ));

    // Non-canonical NaN float rejected + runtime schema & unknown node diagnostics
    let mut b = GraphBuilder::new();
    b.add_input::<f64>("num");
    let mut engine = Engine::new(b.build()?);
    assert!(matches!(
        engine.set_input("num", f64::NAN),
        Err(EvalError::Identity(IdentityError::AmbiguousFloat {
            issue: FloatIssue::Nan
        }))
    ));
    assert!(matches!(
        engine.set_input("num", "wrong_type".to_owned()),
        Err(EvalError::InputSchemaMismatch { .. })
    ));
    assert!(matches!(
        engine.plan("unknown"),
        Err(EvalError::UnknownNode { .. })
    ));

    Ok(())
}

// ============================================================================
// Scenario G — Planning without execution & deferred downstream decisions
// ============================================================================

fn build_planning_fixture() -> Result<(Engine, Arc<AtomicUsize>), Box<dyn std::error::Error>> {
    let exec_count = Arc::new(AtomicUsize::new(0));
    let c1 = Arc::clone(&exec_count);
    let c2 = Arc::clone(&exec_count);
    let c3 = Arc::clone(&exec_count);

    let mut b = GraphBuilder::new();
    let in_a = b.add_input_with_value("A", 5_i64)?;
    let opt = b.add_input_with_value("OPT", 10_i64)?;

    b.register_computation(
        ComputationDefinition::builder::<i64>("step1", SemanticVersion::new(1, 0, 0))
            .input::<i64>("a")
            .build(move |inv| {
                c1.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("a")? * 2)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("step2", SemanticVersion::new(1, 0, 0))
            .input::<i64>("s1")
            .optional_input::<i64>("opt")
            .build(move |inv| {
                c2.fetch_add(1, Ordering::SeqCst);
                let opt_val = inv.get_optional::<i64>("opt")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("s1")? + opt_val)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("step3", SemanticVersion::new(1, 0, 0))
            .input::<i64>("s2")
            .build(move |inv| {
                c3.fetch_add(1, Ordering::SeqCst);
                Ok(*inv.get::<i64>("s2")? + 1)
            })?,
    );

    let s1 = b.add_typed_node::<i64>(NodeBuilder::new("S1", "step1").bind_ref("a", &in_a));
    let s2 = b.add_typed_node::<i64>(
        NodeBuilder::new("S2", "step2")
            .bind_ref("s1", &s1)
            .bind_ref("opt", &opt),
    );
    b.add_node(NodeBuilder::new("S3", "step3").bind_ref("s2", &s2));

    Ok((Engine::new(b.build()?), exec_count))
}

#[test]
fn scenario_g_planning_without_execution_and_deferred_decisions() -> TestResult {
    let (mut engine, exec_count) = build_planning_fixture()?;
    let s1 = NodeId::from("S1");
    let s2 = NodeId::from("S2");
    let s3 = NodeId::from("S3");
    let opt = NodeId::from("OPT");
    let empty: [&NodeId; 0] = [];

    // 1. Cold plan: ZERO executions! S1=Execute, S2=Deferred(S1), S3=Deferred(S2).
    let p_cold = engine.plan("S3")?;
    assert_eq!(exec_count.load(Ordering::SeqCst), 0);
    assert_eq!(p_cold.outcome, PlanOutcome::NeedsExecution);
    assert_eq!(p_cold.executable_nodes(), vec![&s1]);
    assert_eq!(p_cold.deferred_nodes(), vec![&s2, &s3]);
    assert_eq!(p_cold.plan_id, engine.plan("S3")?.plan_id);

    // 2. Evaluate, then warm plan: ZERO additional executions, all Reuse!
    let r1 = engine.evaluate_as::<i64>("S3")?;
    assert_eq!(r1.value, 21);
    assert_eq!(exec_count.load(Ordering::SeqCst), 3);

    let p_warm = engine.plan("S3")?;
    assert_eq!(exec_count.load(Ordering::SeqCst), 3);
    assert_eq!(p_warm.outcome, PlanOutcome::ReadyToReuse);
    assert_eq!(p_warm.reusable_nodes(), vec![&s1, &s2, &s3]);
    assert_eq!(p_warm.executable_nodes(), empty);
    assert_eq!(p_warm.deferred_nodes(), empty);
    assert_ne!(p_warm.plan_id, p_cold.plan_id);

    // 3. Edit A -> 9 then undo A -> 5 before evaluating: both plans invoke ZERO closures!
    engine.set_input("A", 9_i64)?;
    let p_edit = engine.plan("S3")?;
    assert_eq!(exec_count.load(Ordering::SeqCst), 3);
    assert_eq!(p_edit.executable_nodes(), vec![&s1]);
    assert_eq!(p_edit.deferred_nodes(), vec![&s2, &s3]);

    engine.set_input("A", 5_i64)?;
    let p_undo = engine.plan("S3")?;
    assert_eq!(exec_count.load(Ordering::SeqCst), 3);
    assert_eq!(p_undo.outcome, PlanOutcome::ReadyToReuse);

    // 4. Optional states: Unavailable blocks (dominates deferral!), Failed blocks, Absent succeeds!
    engine.set_input("A", 9_i64)?;
    engine.set_input_unavailable(
        "OPT",
        UnavailabilityReason::Pending {
            desired: Some("tracking_v2".to_owned()),
        },
    )?;
    let p_blocked = engine.plan("S3")?;
    assert_eq!(exec_count.load(Ordering::SeqCst), 3);
    assert_eq!(p_blocked.outcome, PlanOutcome::Blocked);
    assert!(matches!(
        p_blocked.nodes[&s2].status,
        NodePlanStatus::Blocked { ref reasons }
            if reasons.iter().any(|r| matches!(r, BlockReason::UnavailableDependency { .. }))
    ));

    engine.set_input_failed("OPT", FailureInfo::new("io_err", "disk timeout"))?;
    assert_eq!(engine.plan("S3")?.outcome, PlanOutcome::Blocked);
    assert!(matches!(
        engine.evaluate("S3"),
        Err(EvalError::Blocked { .. })
    ));

    engine.set_input("A", 5_i64)?;
    engine.set_input_absent("OPT")?;
    let p_absent = engine.plan("S3")?;
    assert_eq!(p_absent.outcome, PlanOutcome::NeedsExecution);
    assert!(matches!(
        p_absent.nodes[&opt].status,
        NodePlanStatus::Input {
            state: InputStateKind::IntentionallyAbsent,
            ..
        }
    ));
    let r_absent = engine.evaluate_as::<i64>("S3")?;
    assert_eq!(r_absent.value, 11);
    assert_ne!(r_absent.computation_key, r1.computation_key);

    // 5. Force target plan & InputState::available helper
    let p_force = engine.plan_with("S3", EvalOptions::force_target())?;
    assert!(matches!(
        p_force.nodes[&s1].status,
        NodePlanStatus::Reuse { .. }
    ));
    assert!(matches!(
        p_force.nodes[&s3].status,
        NodePlanStatus::Execute { .. }
    ));

    engine.set_input_state("OPT", InputState::available(10_i64)?)?;
    assert_eq!(engine.evaluate_as::<i64>("S3")?.value, 21);

    Ok(())
}
