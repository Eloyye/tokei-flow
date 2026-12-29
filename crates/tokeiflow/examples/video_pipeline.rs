//! Scenario D runnable example: representative 8-stage video analysis pipeline.
//!
//! Demonstrates calibration preservation, equivalent-geometry change pruning,
//! independent flight vs event invalidation, global match-wide tracking dependencies,
//! optional inputs, and undo reuse without any external application or media files.
//!
//! Run with:
//! `cargo run --example video_pipeline`

use tokeiflow::{ComputationDefinition, Engine, GraphBuilder, NodeBuilder, Scope, SemanticVersion};

fn register_demo_stages(b: &mut GraphBuilder) -> Result<(), Box<dyn std::error::Error>> {
    b.register_computation(
        ComputationDefinition::builder::<i64>("raw_detections", SemanticVersion::new(1, 0, 0))
            .input::<String>("video")
            .input::<String>("model")
            .build(|inv| {
                let total_len =
                    inv.get::<String>("video")?.len() + inv.get::<String>("model")?.len();
                Ok(i64::try_from(total_len).unwrap_or(0))
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("court_calibration", SemanticVersion::new(1, 0, 0))
            .input::<i64>("landmarks")
            .build(|inv| Ok(*inv.get::<i64>("landmarks")? / 2))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("player_tracking", SemanticVersion::new(1, 0, 0))
            .input::<i64>("raw")
            .input::<i64>("cal")
            .input::<i64>("anchors_seg1")
            .input::<i64>("anchors_seg2")
            .build(|inv| {
                Ok(*inv.get::<i64>("raw")?
                    + *inv.get::<i64>("cal")? * 3
                    + *inv.get::<i64>("anchors_seg1")? * 5
                    + *inv.get::<i64>("anchors_seg2")? * 7)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("solved_ball_path", SemanticVersion::new(1, 0, 0))
            .input::<i64>("candidates")
            .input::<i64>("cal")
            .build(|inv| Ok(*inv.get::<i64>("candidates")? + *inv.get::<i64>("cal")? * 10))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("ball_flight", SemanticVersion::new(1, 0, 0))
            .input::<i64>("ball_path")
            .input::<i64>("cal")
            .input::<i64>("recorded_shots")
            .optional_input::<i64>("players")
            .build(|inv| {
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("ball_path")?
                    + *inv.get::<i64>("cal")?
                    + *inv.get::<i64>("recorded_shots")? * 100
                    + p)
            })?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("automatic_events", SemanticVersion::new(1, 0, 0))
            .input::<i64>("ball_path")
            .input::<i64>("repeated_frames")
            .optional_input::<i64>("players")
            .build(|inv| {
                let p = inv.get_optional::<i64>("players")?.copied().unwrap_or(0);
                Ok(*inv.get::<i64>("ball_path")? + *inv.get::<i64>("repeated_frames")? * 1000 + p)
            })?,
    );
    Ok(())
}

fn build_demo_engine() -> Result<Engine, Box<dyn std::error::Error>> {
    let mut b = GraphBuilder::with_workspace("demo-match");

    b.add_input_with_value("video", "match_cam_main".to_owned())?;
    b.add_input_with_value("detector_model", "pose_v1".to_owned())?;
    b.add_input_with_value("landmarks", 20_i64)?;
    b.add_input_with_value("ball_candidates", 100_i64)?;
    b.add_input_with_value("recorded_shots", 1_i64)?;
    b.add_input_with_value("repeated_frames", 0_i64)?;
    b.add_input_with_value("anchors_seg1", 5_i64)?;
    b.add_input_with_value("anchors_seg2", 8_i64)?;

    register_demo_stages(&mut b)?;

    b.add_node(
        NodeBuilder::new("raw_detections", "raw_detections")
            .bind("video", "video")
            .bind("model", "detector_model"),
    );
    b.add_node(
        NodeBuilder::new("court_calibration", "court_calibration")
            .scope(Scope::Global)
            .bind("landmarks", "landmarks"),
    );
    b.add_node(
        NodeBuilder::new("player_tracking", "player_tracking")
            .scope(Scope::Global)
            .bind("raw", "raw_detections")
            .bind("cal", "court_calibration")
            .bind("anchors_seg1", "anchors_seg1")
            .bind("anchors_seg2", "anchors_seg2"),
    );
    b.add_node(
        NodeBuilder::new("solved_ball_path", "solved_ball_path")
            .scope(Scope::keyed("segment", "seg1")?)
            .bind("candidates", "ball_candidates")
            .bind("cal", "court_calibration"),
    );
    b.add_node(
        NodeBuilder::new("seg1/ball_flight", "ball_flight")
            .selection("seg1")
            .scope(Scope::keyed("segment", "seg1")?)
            .bind("ball_path", "solved_ball_path")
            .bind("cal", "court_calibration")
            .bind("recorded_shots", "recorded_shots")
            .bind("players", "player_tracking"),
    );
    b.add_node(
        NodeBuilder::new("seg1/automatic_events", "automatic_events")
            .selection("seg1")
            .scope(Scope::keyed("segment", "seg1")?)
            .bind("ball_path", "solved_ball_path")
            .bind("repeated_frames", "repeated_frames")
            .bind("players", "player_tracking"),
    );

    Ok(Engine::new(b.build()?))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut engine = build_demo_engine()?;

    let f1 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    let e1 = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    println!(
        "Initial:            flight={} (exec={}), events={} (exec={})",
        f1.value, f1.explanation.executed_count, e1.value, e1.explanation.executed_count
    );

    // Equivalent landmark edit (20 -> 21, same effective geometry 10): change pruning stops cascade!
    engine.set_input("landmarks", 21_i64)?;
    let f2 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    println!(
        "Equivalent cal=21:  flight={} (exec={}, reused={}, pruned_edges={})",
        f2.value,
        f2.explanation.executed_count,
        f2.explanation.reused_count,
        f2.explanation.pruned_edge_count
    );

    // Bounce edit: recomputes flight only, leaves automatic_events reusable.
    engine.set_input("recorded_shots", 2_i64)?;
    let f3 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    let e3 = engine.evaluate_as::<i64>("seg1/automatic_events")?;
    println!(
        "Bounce edit:        flight={} (exec={}), events={} (exec={})",
        f3.value, f3.explanation.executed_count, e3.value, e3.explanation.executed_count
    );

    // Late segment anchor edit affects match-wide tracking and earlier seg1 flight.
    engine.set_input("anchors_seg2", 12_i64)?;
    let f4 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    println!(
        "Late anchor edit:   flight={} (exec={}, reused={} [raw_detections preserved!])",
        f4.value, f4.explanation.executed_count, f4.explanation.reused_count
    );

    // Undo restores earlier validated flight with 0 executions.
    engine.set_input("anchors_seg2", 8_i64)?;
    engine.set_input("recorded_shots", 1_i64)?;
    engine.set_input("landmarks", 20_i64)?;
    let f5 = engine.evaluate_as::<i64>("seg1/ball_flight")?;
    println!(
        "Undo to initial:    flight={} (exec={}, reused={})",
        f5.value, f5.explanation.executed_count, f5.explanation.reused_count
    );

    Ok(())
}
