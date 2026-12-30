//! M3 Two-Stage Integration Trial (Roadmap §M3 Integration Sequence).
//!
//! Exercises all four steps of the M3 integration sequence against a synthetic host
//! modeling pb-tokei's ball-flights and automatic-events lifecycle:
//! 1. Shadow read-only planner replay against the host's saved inputs before allowing writes.
//! 2. Reversible stage 1 (flights), then stage 2 (automatic events), sharing one coordinator
//!    while keeping the host's authoritative durable cache isolated from experimental artifacts.
//! 3. Held player solve pending (P7 -> P8 -> P9), repeated preview reads, bounce edit S12,
//!    superseded solve, undo, and strict export.
//! 4. Feature rollback: disable TokeiFlow and confirm the host resumes with all user edits
//!    intact, zero experimental cache leakage, and zero duplicated work.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokeiflow::{
    Catalog, ComputationDefinition, Coordinator, CoordinatorConfig, ExecutionPolicy, Freshness,
    GraphBuilder, InputState, ManualClock, ManualExecutor, NodeBuilder, NodePolicy, PlanOutcome,
    PreviewRule, ReadMode, Scope, SemanticVersion, SupersessionPolicy,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Unchanged host domain algorithm #1: ball flight fitting.
fn host_solve_ball_flight(path: i64, mapping: i64, shots: i64, players: Option<i64>) -> i64 {
    path + mapping + shots * 100 + players.unwrap_or(0)
}

/// Unchanged host domain algorithm #2: automatic ball event detection.
fn host_detect_ball_events(path: i64, repeated_frames: i64, players: Option<i64>) -> i64 {
    path + repeated_frames * 1000 + players.unwrap_or(0)
}

/// Reversible rollout mode matching M3 Integration Sequence steps 1–4.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RolloutMode {
    LegacyOnly,
    ShadowPlanOnly,
    FlightsEnabled,
    FlightsAndEventsEnabled,
}

/// Synthetic host owning authoritative inputs, edits, durable final cache, and legacy paths.
struct SyntheticHost {
    mode: RolloutMode,
    ball_path: i64,
    mapping: i64,
    recorded_shots: i64,
    repeated_frames: i64,
    player_state: HostPlayerState,
    /// Host-owned authoritative durable cache (written ONLY on validated final results!).
    durable_final_cache: BTreeMap<(String, i64, i64, i64), i64>,
    /// Legacy host counters.
    flight_runs: Arc<AtomicUsize>,
    event_runs: Arc<AtomicUsize>,
    /// Experimental TokeiFlow coordinator (completely isolated from `durable_final_cache`).
    coordinator: Coordinator,
}

#[derive(Clone, Debug)]
enum HostPlayerState {
    Current(i64),
    Solving { last_known: i64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HostResponse {
    value: i64,
    provisional: bool,
    player_solve: &'static str,
}

impl SyntheticHost {
    fn new(
        mode: RolloutMode,
        exec: Arc<ManualExecutor>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let flight_runs = Arc::new(AtomicUsize::new(0));
        let event_runs = Arc::new(AtomicUsize::new(0));
        let fc = Arc::clone(&flight_runs);
        let ec = Arc::clone(&event_runs);

        let mut b = GraphBuilder::with_workspace("pb-tokei-trial");
        b.add_input_with_value("ball_path", 100_i64)?;
        b.add_input_with_value("mapping", 10_i64)?;
        b.add_input_with_value("recorded_shots", 11_i64)?;
        b.add_input_with_value("repeated_frames", 2_i64)?;
        b.add_input_with_value("players", 7_i64)?;

        b.register_computation(
            ComputationDefinition::builder::<i64>("ball_flight", SemanticVersion::new(1, 0, 0))
                .input::<i64>("ball_path")
                .input::<i64>("mapping")
                .input::<i64>("recorded_shots")
                .optional_input::<i64>("players")
                .build(move |inv| {
                    fc.fetch_add(1, Ordering::SeqCst);
                    Ok(host_solve_ball_flight(
                        *inv.get::<i64>("ball_path")?,
                        *inv.get::<i64>("mapping")?,
                        *inv.get::<i64>("recorded_shots")?,
                        inv.get_optional::<i64>("players")?.copied(),
                    ))
                })?,
        );
        b.register_computation(
            ComputationDefinition::builder::<i64>(
                "automatic_events",
                SemanticVersion::new(1, 0, 0),
            )
            .input::<i64>("ball_path")
            .input::<i64>("repeated_frames")
            .optional_input::<i64>("players")
            .build(move |inv| {
                ec.fetch_add(1, Ordering::SeqCst);
                Ok(host_detect_ball_events(
                    *inv.get::<i64>("ball_path")?,
                    *inv.get::<i64>("repeated_frames")?,
                    inv.get_optional::<i64>("players")?.copied(),
                ))
            })?,
        );

        b.add_node(
            NodeBuilder::new("flight", "ball_flight")
                .selection("segment:145")
                .scope(Scope::keyed("segment", "145")?)
                .bind("ball_path", "ball_path")
                .bind("mapping", "mapping")
                .bind("recorded_shots", "recorded_shots")
                .bind("players", "players"),
        );
        b.add_node(
            NodeBuilder::new("events", "automatic_events")
                .selection("segment:145")
                .scope(Scope::keyed("segment", "145")?)
                .bind("ball_path", "ball_path")
                .bind("repeated_frames", "repeated_frames")
                .bind("players", "players"),
        );

        let shared_policy = NodePolicy::new()
            .execution(ExecutionPolicy::OnDemand)
            .supersession(SupersessionPolicy::CompleteForReuse)
            .preview(PreviewRule::for_ports(["players"]));
        let config = CoordinatorConfig::new()
            .max_preview_entries(32)
            .node_policy("flight", shared_policy.clone())
            .node_policy("events", shared_policy);
        let coordinator = Coordinator::with_adapters(
            b.build()?,
            Catalog::new(),
            config,
            exec,
            Arc::new(ManualClock::new()),
        )?;

        Ok(Self {
            mode,
            ball_path: 100,
            mapping: 10,
            recorded_shots: 11,
            repeated_frames: 2,
            player_state: HostPlayerState::Current(7),
            durable_final_cache: BTreeMap::new(),
            flight_runs,
            event_runs,
            coordinator,
        })
    }

    fn edit_shots(&mut self, shots: i64) -> TestResult {
        self.recorded_shots = shots;
        self.coordinator.set_input("recorded_shots", shots)?;
        Ok(())
    }

    fn start_player_solve(&mut self, desired: &str) -> TestResult {
        let last_known = match self.player_state {
            HostPlayerState::Current(p) | HostPlayerState::Solving { last_known: p } => p,
        };
        self.player_state = HostPlayerState::Solving { last_known };
        self.coordinator
            .set_input_state("players", InputState::pending(Some(desired)))?;
        Ok(())
    }

    fn finish_player_solve(&mut self, value: i64) -> TestResult {
        self.player_state = HostPlayerState::Current(value);
        self.coordinator.set_input("players", value)?;
        Ok(())
    }

    fn read_flight(
        &mut self,
        exec: &ManualExecutor,
    ) -> Result<HostResponse, Box<dyn std::error::Error>> {
        match self.mode {
            RolloutMode::LegacyOnly | RolloutMode::ShadowPlanOnly => {
                if self.mode == RolloutMode::ShadowPlanOnly {
                    // Step 1: read-only planner runs ZERO callbacks!
                    let _plan = self.coordinator.plan("flight")?;
                }
                Ok(self.legacy_flight())
            }
            RolloutMode::FlightsEnabled | RolloutMode::FlightsAndEventsEnabled => {
                self.managed_stage("flight", exec)
            }
        }
    }

    fn read_events(
        &mut self,
        exec: &ManualExecutor,
    ) -> Result<HostResponse, Box<dyn std::error::Error>> {
        match self.mode {
            RolloutMode::LegacyOnly | RolloutMode::ShadowPlanOnly | RolloutMode::FlightsEnabled => {
                if self.mode == RolloutMode::ShadowPlanOnly {
                    let _plan = self.coordinator.plan("events")?;
                }
                Ok(self.legacy_events())
            }
            RolloutMode::FlightsAndEventsEnabled => self.managed_stage("events", exec),
        }
    }

    fn strict_export_flight(&self) -> Result<Option<i64>, Box<dyn std::error::Error>> {
        let snap = self.coordinator.status("flight", ReadMode::Strict)?;
        if snap.freshness == Freshness::Current {
            Ok(snap.value_as::<i64>().copied())
        } else {
            Ok(None)
        }
    }

    /// Unified managed adapter shared verbatim by BOTH stages (zero duplicated lifecycle glue!).
    fn managed_stage(
        &mut self,
        stage: &str,
        exec: &ManualExecutor,
    ) -> Result<HostResponse, Box<dyn std::error::Error>> {
        let req = self.coordinator.request_async(stage, ReadMode::Preview)?;
        exec.run_all();
        let snap = req.wait()?;
        let val = *snap.value_as::<i64>().ok_or("missing value")?;
        let provisional = snap.is_provisional();
        if snap.is_current() {
            // Host's durable final cache is written ONLY on validated current outputs!
            let p = match self.player_state {
                HostPlayerState::Current(p) => p,
                HostPlayerState::Solving { .. } => return Err("current during solving".into()),
            };
            let stage_input = if stage == "flight" {
                self.recorded_shots
            } else {
                self.repeated_frames
            };
            self.durable_final_cache
                .insert((stage.to_owned(), self.ball_path, stage_input, p), val);
        }
        Ok(HostResponse {
            value: val,
            provisional,
            player_solve: if provisional { "solving" } else { "idle" },
        })
    }

    fn legacy_flight(&mut self) -> HostResponse {
        match self.player_state {
            HostPlayerState::Current(p) => {
                let key = ("flight".to_owned(), self.ball_path, self.recorded_shots, p);
                let val = *self.durable_final_cache.entry(key).or_insert_with(|| {
                    self.flight_runs.fetch_add(1, Ordering::SeqCst);
                    host_solve_ball_flight(
                        self.ball_path,
                        self.mapping,
                        self.recorded_shots,
                        Some(p),
                    )
                });
                HostResponse {
                    value: val,
                    provisional: false,
                    player_solve: "idle",
                }
            }
            HostPlayerState::Solving { last_known, .. } => {
                self.flight_runs.fetch_add(1, Ordering::SeqCst);
                let val = host_solve_ball_flight(
                    self.ball_path,
                    self.mapping,
                    self.recorded_shots,
                    Some(last_known),
                );
                HostResponse {
                    value: val,
                    provisional: true,
                    player_solve: "solving",
                }
            }
        }
    }

    fn legacy_events(&mut self) -> HostResponse {
        // Reproduces M0 finding: legacy events re-runs local detector on every pending poll!
        match self.player_state {
            HostPlayerState::Current(p) => {
                let key = ("events".to_owned(), self.ball_path, self.repeated_frames, p);
                let val = *self.durable_final_cache.entry(key).or_insert_with(|| {
                    self.event_runs.fetch_add(1, Ordering::SeqCst);
                    host_detect_ball_events(self.ball_path, self.repeated_frames, Some(p))
                });
                HostResponse {
                    value: val,
                    provisional: false,
                    player_solve: "idle",
                }
            }
            HostPlayerState::Solving { last_known, .. } => {
                self.event_runs.fetch_add(1, Ordering::SeqCst);
                let val =
                    host_detect_ball_events(self.ball_path, self.repeated_frames, Some(last_known));
                HostResponse {
                    value: val,
                    provisional: true,
                    player_solve: "solving",
                }
            }
        }
    }
}

#[test]
fn m3_two_stage_integration_sequence_end_to_end() -> TestResult {
    let exec = ManualExecutor::new();
    let mut host = SyntheticHost::new(RolloutMode::ShadowPlanOnly, Arc::clone(&exec))?;

    // ---- Step 1: Shadow read-only planner replay (ZERO experimental writes or executions) ----
    let plan_f = host.coordinator.plan("flight")?;
    let plan_e = host.coordinator.plan("events")?;
    assert_eq!(plan_f.outcome, PlanOutcome::NeedsExecution);
    assert_eq!(plan_e.outcome, PlanOutcome::NeedsExecution);
    assert_eq!(exec.pending_count(), 0);
    assert_eq!(host.flight_runs.load(Ordering::SeqCst), 0);
    let legacy_flight0 = host.read_flight(&exec)?;
    let legacy_events0 = host.read_events(&exec)?;
    assert_eq!(legacy_flight0.value, 1217);
    assert_eq!(legacy_events0.value, 2107);
    assert_eq!(host.durable_final_cache.len(), 2);

    // ---- Step 2a: Enable reversible flight stage FIRST (events remains legacy) ----
    host.mode = RolloutMode::FlightsEnabled;
    host.flight_runs.store(0, Ordering::SeqCst);
    host.event_runs.store(0, Ordering::SeqCst);
    let mf0 = host.read_flight(&exec)?;
    let le0 = host.read_events(&exec)?;
    assert_eq!(mf0, legacy_flight0);
    assert_eq!(le0, legacy_events0);
    assert_eq!(host.flight_runs.load(Ordering::SeqCst), 1);
    assert_eq!(host.event_runs.load(Ordering::SeqCst), 0); // Legacy durable cache hit

    // ---- Step 2b: Enable automatic events on the SAME shared coordinator ----
    host.mode = RolloutMode::FlightsAndEventsEnabled;
    let me0 = host.read_events(&exec)?;
    assert_eq!(me0, legacy_events0);
    assert_eq!(host.event_runs.load(Ordering::SeqCst), 1);

    // ---- Step 3: Hold player solve pending (P8), repeat reads, bounce S12, supersede P9, undo, strict export ----
    host.flight_runs.store(0, Ordering::SeqCst);
    host.event_runs.store(0, Ordering::SeqCst);
    host.start_player_solve("P8")?;

    // Strict export MUST NOT promote preview while P8 is solving!
    assert_eq!(host.strict_export_flight()?, None);

    // Repeat pending reads 5 times for BOTH stages:
    // Shared preview cache runs EACH stage ONCE (eliminating M0's 5x repeated preview_detect!).
    for _ in 0..5 {
        let f_prev = host.read_flight(&exec)?;
        let e_prev = host.read_events(&exec)?;
        assert!(f_prev.provisional && e_prev.provisional);
        assert_eq!(f_prev.value, 1217);
        assert_eq!(e_prev.value, 2107);
    }
    assert_eq!(host.flight_runs.load(Ordering::SeqCst), 1);
    assert_eq!(host.event_runs.load(Ordering::SeqCst), 1);
    // Durable final cache was NOT polluted with provisional results!
    assert_eq!(host.durable_final_cache.len(), 2);

    // Edit recorded bounce S11 -> S12 while P8 is STILL solving!
    host.edit_shots(12)?;
    let f_s12_1 = host.read_flight(&exec)?;
    let f_s12_2 = host.read_flight(&exec)?;
    let e_after_bounce = host.read_events(&exec)?;
    assert_eq!(f_s12_1.value, 1317); // Uses P7 + corrected S12!
    assert_eq!(f_s12_2.value, 1317); // Reused preview!
    assert_eq!(e_after_bounce.value, 2107); // Events untouched by bounce edit!
    assert_eq!(host.flight_runs.load(Ordering::SeqCst), 2); // Only 1 new fit for S12
    assert_eq!(host.event_runs.load(Ordering::SeqCst), 1); // Zero extra event detections!

    // Supersede P8 -> P9 and complete P9 -> BOTH stages compute current final results and write durable cache!
    host.start_player_solve("P9")?;
    host.finish_player_solve(9)?;
    let f_final = host.read_flight(&exec)?;
    let e_final = host.read_events(&exec)?;
    assert!(!f_final.provisional && !e_final.provisional);
    assert_eq!(f_final.value, 1319);
    assert_eq!(e_final.value, 2109);
    assert_eq!(host.strict_export_flight()?, Some(1319));
    assert!(host.coordinator.verify_clean("flight")?.matches);
    assert!(host.coordinator.verify_clean("events")?.matches);
    assert_eq!(host.durable_final_cache.len(), 4);

    // Undo back to P7 + S11 -> recovers validated historical results with ZERO executions!
    let f_before_undo = host.flight_runs.load(Ordering::SeqCst);
    let e_before_undo = host.event_runs.load(Ordering::SeqCst);
    host.edit_shots(11)?;
    host.finish_player_solve(7)?;
    assert_eq!(host.read_flight(&exec)?.value, 1217);
    assert_eq!(host.read_events(&exec)?.value, 2107);
    assert_eq!(host.flight_runs.load(Ordering::SeqCst), f_before_undo);
    assert_eq!(host.event_runs.load(Ordering::SeqCst), e_before_undo);

    // ---- Step 4: Disable feature flag (rollback to LegacyOnly) ----
    // User's latest edit (S12, P9) stays owned by host; legacy path resumes with ZERO lost edits,
    // ZERO experimental preview leakage, and hits host's authoritative durable_final_cache!
    host.edit_shots(12)?;
    host.finish_player_solve(9)?;
    host.mode = RolloutMode::LegacyOnly;
    let f_before_rollback = host.flight_runs.load(Ordering::SeqCst);
    let e_before_rollback = host.event_runs.load(Ordering::SeqCst);
    let rolled_f = host.read_flight(&exec)?;
    let rolled_e = host.read_events(&exec)?;
    assert_eq!(rolled_f.value, 1319);
    assert_eq!(rolled_e.value, 2109);
    assert!(!rolled_f.provisional && !rolled_e.provisional);
    assert_eq!(host.flight_runs.load(Ordering::SeqCst), f_before_rollback);
    assert_eq!(host.event_runs.load(Ordering::SeqCst), e_before_rollback);

    Ok(())
}
