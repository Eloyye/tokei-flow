//! M7 external execution: authorization, lost receipts, restarts, cancellation, workspace and
//! model switches, against a simulated provider. Nothing here can start real external work.

#![allow(clippy::panic, clippy::too_many_lines)]

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use proptest::prelude::*;
use tokeiflow::{
    Approval, BackendCapabilities, BlockReason, CachePolicy, CancelReply, ComputationDefinition,
    Coordinator, CoordinatorConfig, CostEstimate, DependencyGraph, DispatchAuthDecision, EventKind,
    ExclusionReason, ExecutionPolicy, ExternalBackend, ExternalCoordinator, ExternalDelivery,
    ExternalError, ExternalProposal, ExternalReport, ExternalStatus, ExternalWork, FailureInfo,
    ForceMode, Freshness, GraphBuilder, HostResolution, JobLookup, JobState, JournalAdapter,
    LeavePolicy, ManualClock, MemoryJournal, NodeBuilder, NodePlanStatus, NodePolicy,
    ObligationPhase, ObligationRecord, PlanOutcome, PrefetchAuthDecision, PrefetchStatus,
    ProposalOptions, ReadMode, ReconcileIssue, RemoteJobId, RequestOptions, ResourceEstimate,
    SemanticVersion, SubmissionId, SubmitReply, SupersessionPolicy, UnavailabilityReason,
    ValueEnvelope, WorkStatus,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROFILE: &str = "sim.gpu.v1";

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How the simulated provider treats the next submissions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum SubmitMode {
    #[default]
    Accept,
    /// The job starts, but the reply is lost.
    LoseReply,
    /// The request never arrives, and the caller cannot tell.
    LoseRequest,
    Reject,
    Panic,
}

#[derive(Clone, Debug)]
struct Job {
    remote_id: RemoteJobId,
    work: ExternalWork,
    state: JobState,
}

#[derive(Debug, Default)]
struct Provider {
    jobs: BTreeMap<SubmissionId, Job>,
    submit: SubmitMode,
    /// Lookups cannot reach the provider.
    offline: bool,
    revision: u32,
    profiles: BTreeSet<&'static str>,
    submit_calls: usize,
    estimate_calls: usize,
    cancel_calls: usize,
    /// Most jobs that were ever running at once for one key.
    peak_per_key: usize,
}

/// Provider that outlives coordinators, as a real service would. Clones share it.
#[derive(Clone, Debug)]
struct Sim(Arc<Mutex<Provider>>);

impl Sim {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Provider {
            profiles: BTreeSet::from([PROFILE]),
            ..Provider::default()
        })))
    }

    fn provider(&self) -> MutexGuard<'_, Provider> {
        lock(&self.0)
    }

    fn set_submit(&self, mode: SubmitMode) {
        self.provider().submit = mode;
    }

    fn finish(&self, submission: SubmissionId) {
        let mut provider = self.provider();
        if let Some(job) = provider.jobs.get_mut(&submission)
            && matches!(job.state, JobState::Running)
        {
            job.state = run(&job.work);
        }
    }

    fn finish_all(&self) {
        for job in self.provider().jobs.values_mut() {
            if matches!(job.state, JobState::Running) {
                job.state = run(&job.work);
            }
        }
    }

    fn set_state(&self, submission: SubmissionId, state: JobState) {
        if let Some(job) = self.provider().jobs.get_mut(&submission) {
            job.state = state;
        }
    }
}

/// Every simulated model multiplies its input by its major version times ten.
fn run(work: &ExternalWork) -> JobState {
    let Ok(x) = work.invocation().get::<i64>("x").copied() else {
        return JobState::Failed(FailureInfo::new("bad_input", "expected an integer"));
    };
    ValueEnvelope::new(x * 10 * i64::from(work.version.major)).map_or_else(
        |err| JobState::Failed(FailureInfo::new("bad_output", err.to_string())),
        JobState::Succeeded,
    )
}

impl ExternalBackend for Sim {
    fn capabilities(&self) -> Result<BackendCapabilities, String> {
        let provider = self.provider();
        Ok(BackendCapabilities {
            revision: format!("terms-{}", provider.revision),
            profiles: provider
                .profiles
                .iter()
                .map(|p| tokeiflow::ExecutionProfile::new(*p).map_err(|e| e.to_string()))
                .collect::<Result<_, _>>()?,
        })
    }

    fn estimate(&self, _work: &ExternalWork) -> Result<ResourceEstimate, String> {
        self.provider().estimate_calls += 1;
        Ok(ResourceEstimate {
            wall_time_ms: Some(1_500),
            transfer_bytes: Some(4_096),
            resources: BTreeMap::from([("gpu_seconds".to_owned(), 2)]),
            cost: Some(CostEstimate {
                currency: "USD".to_owned(),
                micros: 250_000,
            }),
        })
    }

    fn submit(&self, submission: SubmissionId, work: &ExternalWork) -> SubmitReply {
        let mut provider = self.provider();
        provider.submit_calls += 1;
        let mode = provider.submit;
        match mode {
            SubmitMode::Reject => {
                return SubmitReply::Rejected(FailureInfo::new("quota", "no credit left"));
            }
            SubmitMode::LoseRequest => return SubmitReply::Uncertain,
            SubmitMode::Panic => {
                drop(provider);
                panic!("transport crashed");
            }
            SubmitMode::Accept | SubmitMode::LoseReply => {}
        }
        let Ok(remote_id) = RemoteJobId::new(format!("job-{}", provider.jobs.len() + 1)) else {
            return SubmitReply::Uncertain;
        };
        let remote_id = provider
            .jobs
            .entry(submission)
            .or_insert_with(|| Job {
                remote_id,
                work: work.clone(),
                state: JobState::Running,
            })
            .remote_id
            .clone();
        let running = provider
            .jobs
            .values()
            .filter(|job| {
                matches!(job.state, JobState::Running)
                    && job.work.computation_key == work.computation_key
                    && job.work.target.workspace == work.target.workspace
            })
            .count();
        provider.peak_per_key = provider.peak_per_key.max(running);
        if mode == SubmitMode::LoseReply {
            SubmitReply::Uncertain
        } else {
            SubmitReply::Accepted(remote_id)
        }
    }

    fn lookup(&self, submission: SubmissionId, _remote_id: Option<&RemoteJobId>) -> JobLookup {
        let provider = self.provider();
        if provider.offline {
            return JobLookup::Unknown;
        }
        provider
            .jobs
            .get(&submission)
            .map_or(JobLookup::Absent, |job| JobLookup::Found {
                remote_id: job.remote_id.clone(),
                state: job.state.clone(),
            })
    }

    fn cancel(&self, submission: SubmissionId, _remote_id: &RemoteJobId) -> CancelReply {
        let mut provider = self.provider();
        provider.cancel_calls += 1;
        if provider.offline {
            return CancelReply::Unknown;
        }
        if let Some(job) = provider.jobs.get_mut(&submission)
            && matches!(job.state, JobState::Running)
        {
            job.state = JobState::Cancelled;
        }
        CancelReply::Accepted
    }
}

/// a → prep (local, +1) → segment (external, ×10) → report (local, +5), plus a second external
/// `track` over `b`, and `both` over the two external results.
fn graph(workspace: &str, major: u32) -> TestResult<DependencyGraph> {
    graph_with(workspace, major, CachePolicy::InMemory)
}

fn graph_with(workspace: &str, major: u32, cache: CachePolicy) -> TestResult<DependencyGraph> {
    let mut b = GraphBuilder::with_workspace(workspace);
    b.add_input_with_value("a", 1_i64)?;
    b.add_input_with_value("b", 7_i64)?;
    let local = |kind: &str, add: i64| {
        ComputationDefinition::builder::<i64>(kind, SemanticVersion::default())
            .input::<i64>("x")
            .build(move |inv| Ok(*inv.get::<i64>("x")? + add))
    };
    b.register_computation(local("prep", 1)?);
    b.register_computation(local("report", 5)?);
    b.register_computation(
        ComputationDefinition::builder::<i64>("sum", SemanticVersion::default())
            .input::<i64>("x")
            .input::<i64>("y")
            .build(|inv| Ok(*inv.get::<i64>("x")? + *inv.get::<i64>("y")?))?,
    );
    b.register_computation(
        ComputationDefinition::builder::<i64>("segment", SemanticVersion::new(major, 0, 0))
            .input::<i64>("x")
            .cache_policy(cache)
            .build_external(PROFILE)?,
    );
    b.add_node(NodeBuilder::new("prep", "prep").bind("x", "a"));
    b.add_node(NodeBuilder::new("segment", "segment").bind("x", "prep"));
    b.add_node(NodeBuilder::new("report", "report").bind("x", "segment"));
    b.add_node(NodeBuilder::new("track", "segment").bind("x", "b"));
    b.add_node(
        NodeBuilder::new("both", "sum")
            .bind("x", "segment")
            .bind("y", "track"),
    );
    Ok(b.build()?)
}

struct Host {
    coord: Coordinator,
    external: ExternalCoordinator,
    clock: Arc<ManualClock>,
    journal: MemoryJournal,
    sim: Sim,
}

impl Host {
    fn start() -> TestResult<Self> {
        Self::resume(MemoryJournal::new(), Sim::new(), "project", 1)
    }

    /// Start a new process against the same journal and provider.
    fn resume(journal: MemoryJournal, sim: Sim, workspace: &str, major: u32) -> TestResult<Self> {
        let clock = Arc::new(ManualClock::new());
        let external = ExternalCoordinator::with_clock(
            journal.clone(),
            |_: &ExternalProposal, _: &Approval| Ok(()),
            Arc::clone(&clock) as Arc<_>,
        )?;
        external.register_backend("sim", Arc::new(sim.clone()))?;
        Ok(Self {
            coord: Coordinator::new(graph(workspace, major)?)?,
            external,
            clock,
            journal,
            sim,
        })
    }

    fn propose(&self, target: &str) -> TestResult<ExternalProposal> {
        Ok(self
            .external
            .propose(&self.coord, target, "sim", ProposalOptions::default())?)
    }

    fn dispatch(&self, proposal: &ExternalProposal) -> Result<ExternalReport, ExternalError> {
        self.external
            .dispatch(&self.coord, &proposal.approve("user:42"))
    }

    fn submit(&self, target: &str) -> TestResult<SubmissionId> {
        let report = self.dispatch(&self.propose(target)?)?;
        Ok(report
            .updates
            .first()
            .ok_or("nothing submitted")?
            .submission)
    }

    /// Compute the local prerequisites and submit `segment`.
    fn submit_segment(&self) -> TestResult<SubmissionId> {
        self.coord.request("prep", ReadMode::Strict)?;
        self.submit("segment")
    }

    fn value(&self, target: &str) -> TestResult<Option<i64>> {
        let snapshot = self.coord.request(target, ReadMode::Strict)?;
        Ok(snapshot
            .value
            .as_ref()
            .and_then(|v| v.downcast_ref::<i64>().copied()))
    }

    fn phase(&self, submission: SubmissionId) -> Option<ObligationPhase> {
        self.external
            .inspect()
            .submissions
            .into_iter()
            .find(|r| r.submission == submission)
            .map(|r| r.phase)
    }

    fn submit_calls(&self) -> usize {
        self.sim.provider().submit_calls
    }
}

fn status_of(host: &Host, target: &str) -> TestResult<Option<ExternalStatus>> {
    let snapshot = host.coord.request(target, ReadMode::Strict)?;
    Ok(snapshot
        .block_reasons
        .iter()
        .find_map(|reason| match reason {
            BlockReason::ExternalResultRequired { status, .. } => Some(*status),
            _ => None,
        }))
}

#[allow(clippy::needless_pass_by_value)]
fn decision(result: Result<ExternalReport, ExternalError>) -> Option<DispatchAuthDecision> {
    match result {
        Err(ExternalError::Denied { decision, .. }) => Some(decision),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------------
// A11: nothing except an approved dispatch starts external work
// ---------------------------------------------------------------------------------------------

#[test]
fn no_ordinary_operation_starts_external_work() -> TestResult {
    let sim = Sim::new();
    let external = ExternalCoordinator::open(
        MemoryJournal::new(),
        |_: &ExternalProposal, _: &Approval| Ok(()),
    )?;
    external.register_backend("sim", Arc::new(sim.clone()))?;
    let config = CoordinatorConfig::new()
        .node_policy("segment", NodePolicy::new().allow_speculative(true))
        .node_policy(
            "track",
            NodePolicy::new()
                .execution(ExecutionPolicy::Manual)
                .allow_speculative(true),
        );
    let coord = Coordinator::with_config(graph("project", 1)?, config)?;
    let subscription = coord.subscribe("report", ReadMode::Preview)?;
    let watchers = [
        coord.subscribe("segment", ReadMode::Strict)?,
        coord.subscribe("track", ReadMode::Strict)?,
    ];
    coord.request("prep", ReadMode::Strict)?;

    for target in ["segment", "track", "report", "both"] {
        for mode in [ReadMode::Strict, ReadMode::Preview] {
            for force in [
                ForceMode::None,
                ForceMode::TargetOnly,
                ForceMode::ReachableSubgraph,
            ] {
                let options = if mode == ReadMode::Strict {
                    RequestOptions::strict()
                } else {
                    RequestOptions::preview()
                };
                let snapshot =
                    coord.request_with(target, options.force(force).trigger_manual(true))?;
                assert!(snapshot.value.is_none(), "{target} {mode:?} {force:?}");
                assert_eq!(snapshot.freshness, Freshness::Unavailable);
                // It is reported as missing authorization, not tried and failed.
                assert!(snapshot.failure.is_none());
                assert!(snapshot.block_reasons.iter().any(|reason| matches!(
                    reason,
                    BlockReason::ExternalResultRequired { .. }
                        | BlockReason::UnavailableDependency { .. }
                        | BlockReason::UpstreamBlocked { .. }
                )));
            }
        }
        assert!(coord.retry(target)?.wait()?.value.is_none());
        assert!(coord.trigger(target)?.wait()?.value.is_none());
        assert_eq!(
            coord.plan(target)?.outcome,
            PlanOutcome::NeedsExternalExecution
        );
        let _ = coord.verify_clean(target)?;
    }
    for target in ["segment", "track"] {
        let receipt = coord.prefetch(target)?;
        assert!(matches!(
            receipt.status(),
            PrefetchStatus::Skipped(
                PrefetchAuthDecision::DeniedRequiresAuthorization
                    | PrefetchAuthDecision::DeniedManualPolicy
            )
        ));
    }
    let scope = coord.begin_transient_scope()?;
    scope.set_input("a", 99_i64)?;
    assert!(scope.request("report", ReadMode::Preview)?.value.is_none());
    scope.commit()?;
    assert_eq!(coord.active_attempt_count(), 0);
    subscription.detach();
    for watcher in watchers {
        while let Some(event) = watcher.try_recv() {
            assert!(
                matches!(event.kind, EventKind::StateChanged { .. }),
                "{event:?}"
            );
        }
    }

    // Planning asks the provider for terms and estimates only.
    coord.request("prep", ReadMode::Strict)?;
    let proposal = external.propose(&coord, "both", "sim", ProposalOptions::default())?;
    assert_eq!(proposal.items.len(), 2);
    assert_eq!(sim.provider().estimate_calls, 2);
    assert_eq!(sim.provider().submit_calls, 0);
    assert_eq!(
        external.inspect().submissions,
        [] as [tokeiflow::ObligationRecord; 0]
    );
    Ok(())
}

#[test]
fn proposals_describe_exact_work_and_exclude_the_rest() -> TestResult {
    let host = Host::start()?;
    // `prep` has not run, so `segment` cannot be identified yet.
    let proposal = host.propose("both")?;
    assert_eq!(proposal.items.len(), 1);
    assert_eq!(proposal.items[0].target.node.as_str(), "track");
    let reasons: BTreeMap<_, _> = proposal
        .excluded
        .iter()
        .map(|e| (e.target.node.as_str(), e.reason.clone()))
        .collect();
    assert_eq!(reasons["prep"], ExclusionReason::LocalWorkRequired);
    assert_eq!(reasons["segment"], ExclusionReason::InputsNotReady);
    assert_eq!(
        proposal.total.cost.as_ref().map(|c| c.micros),
        Some(250_000)
    );

    // Unchanged facts give the same proposal instead of a second one to approve.
    assert_eq!(host.propose("both")?, proposal);

    host.coord.request("prep", ReadMode::Strict)?;
    let proposal = host.propose("both")?;
    assert_eq!(proposal.items.len(), 2);
    assert_eq!(proposal.total.wall_time_ms, Some(3_000));
    assert_eq!(proposal.total.resources["gpu_seconds"], 4);

    let track = host.submit("track")?;
    let proposal = host.propose("both")?;
    assert_eq!(proposal.items.len(), 1);
    assert_eq!(
        proposal.excluded[0].reason,
        ExclusionReason::ActiveObligation { submission: track }
    );

    // A finished result that was not collected is not offered for sale again.
    host.sim.finish(track);
    let other = Coordinator::new(graph("elsewhere", 1)?)?;
    host.external.reconcile(&other);
    assert_eq!(
        host.propose("track")?.excluded[0].reason,
        ExclusionReason::ResultAvailable { submission: track }
    );
    host.external.reconcile(&host.coord);
    assert!(matches!(
        host.propose("track")?.excluded[0].reason,
        ExclusionReason::VerifiedHit { .. }
    ));
    assert_eq!(host.submit_calls(), 1);

    host.sim.provider().profiles.clear();
    assert!(matches!(
        host.propose("segment")?.excluded[0].reason,
        ExclusionReason::IncompatibleBackend { .. }
    ));
    Ok(())
}

#[test]
fn equal_work_in_two_nodes_is_bought_once_and_serves_both() -> TestResult {
    let host = Host::start()?;
    // a + 1 == b, so `segment` and `track` describe the same computation.
    host.coord.set_input("b", 2_i64)?;
    host.coord.request("prep", ReadMode::Strict)?;
    let subscription = host.coord.subscribe("both", ReadMode::Strict)?;
    let proposal = host.propose("both")?;
    assert_eq!(proposal.items.len(), 1);
    assert_eq!(
        proposal.excluded[0].reason,
        ExclusionReason::SameWork {
            target: proposal.items[0].target.clone()
        }
    );
    host.dispatch(&proposal)?;
    host.sim.finish_all();
    host.external.reconcile(&host.coord);
    assert_eq!(host.value("both")?, Some(40));
    assert_eq!(host.submit_calls(), 1);
    assert!(subscription.snapshot()?.value.is_some());
    Ok(())
}

#[test]
fn dispatch_requires_current_exact_unused_authority() -> TestResult {
    let host = Host::start()?;
    host.coord.request("prep", ReadMode::Strict)?;
    let proposal = host.propose("segment")?;
    let approval = proposal.approve("user:42");
    let try_with = |approval: &Approval| decision(host.external.dispatch(&host.coord, approval));

    // Another session's proposal, workspace or backend.
    let foreign = Host::start()?;
    foreign.coord.request("prep", ReadMode::Strict)?;
    assert_eq!(
        try_with(&foreign.propose("segment")?.approve("user:42")),
        Some(DispatchAuthDecision::DeniedMissingProposal)
    );
    let mut moved = approval.clone();
    moved.workspace = tokeiflow::WorkspaceId::new("elsewhere")?;
    assert_eq!(
        try_with(&moved),
        Some(DispatchAuthDecision::DeniedScopeMismatch)
    );
    let mut switched = approval.clone();
    switched.backend = tokeiflow::BackendId::new("other")?;
    assert_eq!(
        try_with(&switched),
        Some(DispatchAuthDecision::DeniedScopeMismatch)
    );
    // The same proposal cannot be used against another workspace's coordinator.
    let elsewhere = Coordinator::new(graph("elsewhere", 1)?)?;
    assert_eq!(
        decision(host.external.dispatch(&elsewhere, &approval)),
        Some(DispatchAuthDecision::DeniedChanged)
    );

    // Changed inputs, and changed terms.
    host.coord.set_input("a", 2_i64)?;
    assert_eq!(
        try_with(&approval),
        Some(DispatchAuthDecision::DeniedChanged)
    );
    host.coord.set_input("a", 1_i64)?;
    host.sim.provider().revision += 1;
    assert_eq!(
        try_with(&approval),
        Some(DispatchAuthDecision::DeniedBackendChanged)
    );
    host.sim.provider().revision -= 1;

    // Narrowed consent expires first. A forged later expiry cannot outlive the proposal.
    let brief = approval.clone().expiring_at(Duration::from_secs(10));
    host.clock.advance(Duration::from_secs(10));
    assert_eq!(try_with(&brief), Some(DispatchAuthDecision::DeniedExpired));
    assert_eq!(host.submit_calls(), 0);

    assert_eq!(
        host.external
            .dispatch(&host.coord, &approval)?
            .updates
            .len(),
        1
    );
    assert_eq!(
        try_with(&approval),
        Some(DispatchAuthDecision::DeniedAlreadyUsed)
    );

    let track = host.propose("track")?;
    let mut forged = track.approve("user:42");
    forged.expires_at = Duration::MAX;
    host.clock.advance(Duration::from_secs(3_600));
    assert!(matches!(
        try_with(&forged),
        Some(DispatchAuthDecision::DeniedExpired | DispatchAuthDecision::DeniedMissingProposal)
    ));
    assert_eq!(host.submit_calls(), 1);

    // An approval of nothing starts nothing.
    let empty = host.propose("segment")?;
    assert_eq!(empty.items, [] as [tokeiflow::ProposalItem; 0]);
    assert_eq!(
        decision(host.dispatch(&empty)),
        Some(DispatchAuthDecision::DeniedNothingToDispatch)
    );
    Ok(())
}

#[test]
fn an_approval_is_void_once_the_same_work_was_submitted_elsewhere() -> TestResult {
    let host = Host::start()?;
    let first = host.propose("track")?;
    let longer = ProposalOptions::default().valid_for(Duration::from_secs(5_000));
    let second = host.external.propose(&host.coord, "track", "sim", longer)?;
    assert_ne!(first.proposal_id, second.proposal_id);
    let submission = host.dispatch(&first)?.updates[0].submission;
    assert_eq!(
        decision(host.dispatch(&second)),
        Some(DispatchAuthDecision::DeniedActiveObligation)
    );
    // The host approved a first try, not a repetition after a failure it has not seen.
    host.sim.set_state(
        submission,
        JobState::Failed(FailureInfo::new("oom", "out of memory")),
    );
    host.external.reconcile(&host.coord);
    assert_eq!(
        decision(host.dispatch(&second)),
        Some(DispatchAuthDecision::DeniedChanged)
    );
    assert_eq!(host.submit_calls(), 1);
    Ok(())
}

#[test]
fn host_policy_stays_authoritative_and_sees_no_locks() -> TestResult {
    let sim = Sim::new();
    let allowed = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let handle: Arc<Mutex<Option<(ExternalCoordinator, Coordinator)>>> = Arc::default();
    let external = {
        let (allowed, seen, handle) = (allowed.clone(), seen.clone(), handle.clone());
        ExternalCoordinator::open(
            MemoryJournal::new(),
            move |proposal: &ExternalProposal, approval: &Approval| {
                lock(&seen).push((proposal.total.clone(), approval.reference.clone()));
                // Calling back in must not deadlock.
                if let Some((external, coord)) = &*lock(&handle) {
                    let _ = external.inspect();
                    let _ = coord.status("segment", ReadMode::Strict);
                }
                if allowed.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err("budget exhausted".to_owned())
                }
            },
        )?
    };
    external.register_backend("sim", Arc::new(sim.clone()))?;
    let coord = Coordinator::new(graph("project", 1)?)?;
    *lock(&handle) = Some((external.clone(), coord.clone()));

    let proposal = external.propose(&coord, "track", "sim", ProposalOptions::default())?;
    let approval = proposal.approve("ticket-9");
    let Err(ExternalError::Denied { decision, reason }) = external.dispatch(&coord, &approval)
    else {
        return Err("policy was ignored".into());
    };
    assert_eq!(decision, DispatchAuthDecision::DeniedByHost);
    assert_eq!(reason.as_deref(), Some("budget exhausted"));
    assert_eq!(sim.provider().submit_calls, 0);
    assert_eq!(lock(&seen)[0].1, "ticket-9");

    // A refusal does not consume the approval.
    allowed.store(true, Ordering::SeqCst);
    assert_eq!(external.dispatch(&coord, &approval)?.updates.len(), 1);
    assert_eq!(sim.provider().submit_calls, 1);
    *lock(&handle) = None;
    Ok(())
}

#[test]
fn changes_while_the_host_decides_block_dispatch() -> TestResult {
    for (change_terms, expected) in [
        (false, DispatchAuthDecision::DeniedChanged),
        (true, DispatchAuthDecision::DeniedBackendChanged),
    ] {
        let sim = Sim::new();
        let coord = Coordinator::new(graph("project", 1)?)?;
        let external = {
            let (coord, sim) = (coord.clone(), sim.clone());
            ExternalCoordinator::open(
                MemoryJournal::new(),
                move |_: &ExternalProposal, _: &Approval| {
                    if change_terms {
                        sim.provider().revision += 1;
                        return Ok(());
                    }
                    let changed = coord.set_input("b", 8_i64);
                    changed.map(|_| ()).map_err(|e| e.to_string())
                },
            )?
        };
        external.register_backend("sim", Arc::new(sim.clone()))?;
        let proposal = external.propose(&coord, "track", "sim", ProposalOptions::default())?;
        assert_eq!(
            decision(external.dispatch(&coord, &proposal.approve("user:42"))),
            Some(expected)
        );
        assert_eq!(sim.provider().submit_calls, 0);
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Results become ordinary validated evidence
// ---------------------------------------------------------------------------------------------

#[test]
fn verified_results_publish_to_subscribers_and_downstream_work() -> TestResult {
    let host = Host::start()?;
    let subscription = host.coord.subscribe("report", ReadMode::Strict)?;
    assert_eq!(
        status_of(&host, "segment")?,
        Some(ExternalStatus::AuthorizationRequired)
    );
    let submission = host.submit_segment()?;
    assert_eq!(
        status_of(&host, "segment")?,
        Some(ExternalStatus::InProgress { submission })
    );
    assert!(matches!(
        host.coord.status("report", ReadMode::Strict)?.work_status,
        WorkStatus::PendingUpstream { .. }
    ));

    host.sim.finish(submission);
    // Finishing at the provider publishes nothing until the host reconciles.
    assert_eq!(host.value("report")?, None);
    let report = host.external.reconcile(&host.coord);
    let update = &report.updates[0];
    assert_eq!(update.phase, ObligationPhase::Succeeded);
    assert!(matches!(
        update.delivery,
        Some(ExternalDelivery::Published { .. })
    ));
    let mut published = false;
    while let Some(event) = subscription.recv_timeout(Duration::from_secs(5)) {
        if matches!(event.kind, EventKind::ResultPublished { .. }) {
            published = true;
            break;
        }
    }
    assert!(published, "the downstream subscriber was not notified");
    let current = subscription.snapshot()?;
    assert!(current.is_current());
    assert_eq!(
        current.value.and_then(|v| v.downcast_ref::<i64>().copied()),
        Some(25)
    );
    assert_eq!(host.value("segment")?, Some(20));

    // The result is a cache hit for later equivalent work, including after a switch back.
    host.coord.set_input("a", 5_i64)?;
    assert_eq!(host.value("segment")?, None);
    host.coord.set_input("a", 1_i64)?;
    assert_eq!(host.value("report")?, Some(25));
    assert_eq!(
        host.external.reconcile(&host.coord).updates,
        [] as [tokeiflow::SubmissionUpdate; 0]
    );
    assert_eq!(host.submit_calls(), 1);

    // A clean evaluation cannot repeat paid work, and says so.
    let clean = host.coord.verify_clean("segment")?;
    assert_eq!(clean.clean_outcome, "requires_external");
    assert!(!clean.matches);
    assert_eq!(host.submit_calls(), 1);
    Ok(())
}

#[test]
fn late_results_never_become_current_for_changed_inputs() -> TestResult {
    let host = Host::start()?;
    let submission = host.submit_segment()?;
    host.coord.set_input("a", 5_i64)?;
    host.coord.request("prep", ReadMode::Strict)?;
    host.sim.finish(submission);
    let report = host.external.reconcile(&host.coord);
    assert!(matches!(
        report.updates[0].delivery,
        Some(ExternalDelivery::RetainedForReuse { .. })
    ));
    assert_eq!(host.value("segment")?, None);
    assert_eq!(
        status_of(&host, "segment")?,
        Some(ExternalStatus::AuthorizationRequired)
    );
    host.coord.set_input("a", 1_i64)?;
    assert_eq!(host.value("segment")?, Some(20));
    Ok(())
}

#[test]
fn invalid_or_changing_provider_output_is_rejected() -> TestResult {
    let host = Host::start()?;
    let submission = host.submit("track")?;
    host.sim.set_state(
        submission,
        JobState::Succeeded(ValueEnvelope::new("not a number".to_owned())?),
    );
    let report = host.external.reconcile(&host.coord);
    assert_eq!(
        report.updates[0].delivery,
        Some(ExternalDelivery::Rejected {
            code: "invalid_output".to_owned()
        })
    );
    assert_eq!(report.updates[0].phase, ObligationPhase::Failed);
    let snapshot = host.coord.request("track", ReadMode::Strict)?;
    assert!(matches!(snapshot.work_status, WorkStatus::Failed(_)));
    assert_eq!(
        snapshot.failure.map(|f| f.code),
        Some("invalid_output".to_owned())
    );

    // The provider reports one result, then a different one for the same job.
    let host = Host::start()?;
    let submission = host.submit("track")?;
    host.sim.finish(submission);
    let elsewhere = Coordinator::new(graph("elsewhere", 1)?)?;
    assert_eq!(
        host.external.reconcile(&elsewhere).updates[0].delivery,
        Some(ExternalDelivery::Detached)
    );
    host.sim
        .set_state(submission, JobState::Succeeded(ValueEnvelope::new(71_i64)?));
    assert_eq!(
        host.external.reconcile(&host.coord).updates[0].delivery,
        Some(ExternalDelivery::Rejected {
            code: "artifact_changed".to_owned()
        })
    );
    assert_eq!(host.value("track")?, None);
    Ok(())
}

#[test]
fn a_forced_proposal_can_expose_nondeterminism_without_hiding_it() -> TestResult {
    let host = Host::start()?;
    let first = host.submit("track")?;
    host.sim.finish(first);
    host.external.reconcile(&host.coord);
    assert_eq!(
        host.propose("track")?.items,
        [] as [tokeiflow::ProposalItem; 0]
    );

    let forced = host.external.propose(
        &host.coord,
        "track",
        "sim",
        ProposalOptions::default().force(true),
    )?;
    assert!(forced.force);
    let report = host.dispatch(&forced)?;
    let second = report.updates[0].submission;
    // The verified result stays usable while the repetition runs.
    assert_eq!(host.value("track")?, Some(70));
    host.sim
        .set_state(second, JobState::Succeeded(ValueEnvelope::new(71_i64)?));
    assert!(matches!(
        host.external.reconcile(&host.coord).updates[0].delivery,
        Some(ExternalDelivery::Conflicted { .. })
    ));
    let snapshot = host.coord.request("track", ReadMode::Strict)?;
    assert!(snapshot.value.is_none());
    assert!(matches!(snapshot.work_status, WorkStatus::Blocked(_)));
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// A12: lost receipts, restarts, cancellation, workspace and model switches
// ---------------------------------------------------------------------------------------------

#[test]
fn a_lost_reply_stays_uncertain_and_blocks_resubmission_across_restarts() -> TestResult {
    let host = Host::start()?;
    host.sim.set_submit(SubmitMode::LoseReply);
    host.sim.provider().offline = true;
    let submission = host.submit("track")?;
    assert_eq!(host.phase(submission), Some(ObligationPhase::Uncertain));
    host.sim.set_submit(SubmitMode::Accept);

    // Neither a new proposal nor a restart forgets it.
    assert_eq!(
        host.propose("track")?.items,
        [] as [tokeiflow::ProposalItem; 0]
    );
    let host = Host::resume(host.journal.clone(), host.sim.clone(), "project", 1)?;
    assert_eq!(
        host.propose("track")?.excluded[0].reason,
        ExclusionReason::ActiveObligation { submission }
    );
    let report = host.external.reconcile(&host.coord);
    assert_eq!(report.updates[0].issue, Some(ReconcileIssue::Unknown));
    assert_eq!(report.updates[0].phase, ObligationPhase::Uncertain);
    assert_eq!(
        status_of(&host, "track")?,
        Some(ExternalStatus::Uncertain { submission })
    );

    host.sim.provider().offline = false;
    let report = host.external.reconcile(&host.coord);
    assert_eq!(report.updates[0].phase, ObligationPhase::Active);
    assert!(report.updates[0].remote_id.is_some());
    host.sim.finish(submission);
    host.external.reconcile(&host.coord);
    assert_eq!(host.value("track")?, Some(70));
    assert_eq!(host.submit_calls(), 1);
    Ok(())
}

#[test]
fn a_lost_request_needs_definitive_absence_and_a_fresh_approval() -> TestResult {
    let host = Host::start()?;
    host.sim.set_submit(SubmitMode::LoseRequest);
    let proposal = host.propose("track")?;
    let submission = host.dispatch(&proposal)?.updates[0].submission;
    host.sim.set_submit(SubmitMode::Accept);
    let report = host.external.reconcile(&host.coord);
    assert_eq!(report.updates[0].phase, ObligationPhase::Absent);
    assert_eq!(
        decision(host.dispatch(&proposal)),
        Some(DispatchAuthDecision::DeniedAlreadyUsed)
    );
    assert_ne!(host.submit("track")?, submission);
    assert_eq!(host.sim.provider().jobs.len(), 1);
    Ok(())
}

#[test]
fn a_crash_inside_submit_leaves_a_recoverable_obligation() -> TestResult {
    for mode in [SubmitMode::Panic, SubmitMode::LoseReply] {
        let host = Host::start()?;
        host.sim.set_submit(mode);
        let proposal = host.propose("track")?;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            host.dispatch(&proposal).map(|_| ())
        }));
        assert_eq!(result.is_err(), mode == SubmitMode::Panic);
        // The process dies here. Only the journal and the provider survive.
        let host = Host::resume(host.journal.clone(), host.sim.clone(), "project", 1)?;
        host.sim.set_submit(SubmitMode::Accept);
        let records = host.external.inspect().submissions;
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].phase, ObligationPhase::Uncertain);
        assert_eq!(records[0].approval_reference, "user:42");
        assert_eq!(
            host.propose("track")?.items,
            [] as [tokeiflow::ProposalItem; 0]
        );
        host.external.reconcile(&host.coord);
        let expected = if mode == SubmitMode::Panic {
            ObligationPhase::Absent
        } else {
            ObligationPhase::Active
        };
        assert_eq!(host.phase(records[0].submission), Some(expected));
    }
    Ok(())
}

#[test]
fn host_evidence_can_settle_an_uncertain_submission() -> TestResult {
    let host = Host::start()?;
    host.sim.set_submit(SubmitMode::LoseReply);
    host.sim.provider().offline = true;
    let submission = host.submit("track")?;
    assert!(matches!(
        host.external.forget(submission),
        Err(ExternalError::InvalidPhase { .. })
    ));
    let remote = RemoteJobId::new("job-1")?;
    host.external
        .resolve_uncertain(submission, HostResolution::Submitted(remote.clone()))?;
    assert_eq!(host.phase(submission), Some(ObligationPhase::Active));
    assert!(matches!(
        host.external
            .resolve_uncertain(submission, HostResolution::NeverSubmitted),
        Err(ExternalError::InvalidPhase { .. })
    ));
    host.sim.provider().offline = false;
    host.sim.finish(submission);
    host.external.reconcile_one(&host.coord, submission)?;
    assert_eq!(host.value("track")?, Some(70));

    // A different job's answer is not evidence about this one.
    let host = Host::start()?;
    host.sim.set_submit(SubmitMode::LoseReply);
    let submission = host.submit("track")?;
    host.external.resolve_uncertain(
        submission,
        HostResolution::Submitted(RemoteJobId::new("job-other")?),
    )?;
    host.sim.finish(submission);
    let report = host.external.reconcile(&host.coord);
    assert_eq!(report.updates[0].issue, Some(ReconcileIssue::InvalidReply));
    assert_eq!(report.updates[0].phase, ObligationPhase::Active);
    assert_eq!(host.value("track")?, None);
    Ok(())
}

#[test]
fn cancellation_survives_restart_and_prevents_publication() -> TestResult {
    let host = Host::start()?;
    let submission = host.submit("track")?;
    host.sim.provider().offline = true;
    assert_eq!(
        host.external.cancel(submission)?,
        Some(CancelReply::Unknown)
    );
    // The provider finished before the request reached it.
    host.sim.finish(submission);
    host.sim.provider().offline = false;

    let host = Host::resume(host.journal.clone(), host.sim.clone(), "project", 1)?;
    assert!(host.external.inspect().submissions[0].cancel_requested);
    // Until the outcome is known, the same work cannot be bought again.
    assert_eq!(
        host.propose("track")?.items,
        [] as [tokeiflow::ProposalItem; 0]
    );
    let report = host.external.reconcile(&host.coord);
    assert_eq!(report.updates[0].phase, ObligationPhase::Succeeded);
    assert_eq!(
        report.updates[0].delivery,
        Some(ExternalDelivery::Cancelled)
    );
    assert_eq!(host.value("track")?, None);
    assert_eq!(
        host.external.reconcile(&host.coord).updates,
        [] as [tokeiflow::SubmissionUpdate; 0]
    );
    // A new purchase is possible again, with a new approval.
    assert_eq!(host.propose("track")?.items.len(), 1);

    let confirmed = host.submit("track")?;
    assert_eq!(
        host.external.cancel(confirmed)?,
        Some(CancelReply::Accepted)
    );
    assert_eq!(host.phase(confirmed), Some(ObligationPhase::Active));
    host.external.reconcile(&host.coord);
    assert_eq!(host.phase(confirmed), Some(ObligationPhase::Cancelled));
    host.external.forget(confirmed)?;
    assert_eq!(host.phase(confirmed), None);
    Ok(())
}

#[test]
fn cancelling_an_uncertain_submission_waits_for_the_job_to_be_found() -> TestResult {
    let host = Host::start()?;
    host.sim.set_submit(SubmitMode::LoseReply);
    let submission = host.submit("track")?;
    assert_eq!(host.external.cancel(submission)?, None);
    assert_eq!(host.sim.provider().cancel_calls, 0);
    host.external.reconcile(&host.coord);
    assert_eq!(host.sim.provider().cancel_calls, 1);
    host.external.reconcile(&host.coord);
    assert_eq!(host.phase(submission), Some(ObligationPhase::Cancelled));
    Ok(())
}

#[test]
fn workspace_switch_detaches_or_cancels_by_host_policy() -> TestResult {
    for policy in [LeavePolicy::Detach, LeavePolicy::Cancel] {
        let host = Host::start()?;
        let submission = host.submit("track")?;
        let pending = {
            host.coord.request("prep", ReadMode::Strict)?;
            host.propose("segment")?
        };
        let workspace = pending.target.workspace.clone();
        assert_eq!(host.external.leave_workspace(&workspace, policy)?, 1);
        assert_eq!(
            decision(host.dispatch(&pending)),
            Some(DispatchAuthDecision::DeniedMissingProposal)
        );
        host.sim.finish(submission);

        // The other workspace has identical inputs, yet never receives the result.
        let other = Coordinator::new(graph("elsewhere", 1)?)?;
        host.external.reconcile(&other);
        assert!(other.request("track", ReadMode::Strict)?.value.is_none());
        assert_eq!(
            other.inspect_catalog().validated,
            [] as [tokeiflow::CatalogEntrySummary; 0]
        );

        // Opening the first workspace again collects a detached result without buying it twice.
        let again = Coordinator::new(graph("project", 1)?)?;
        host.external.reconcile(&again);
        let value = again
            .request("track", ReadMode::Strict)?
            .value
            .and_then(|v| v.downcast_ref::<i64>().copied());
        match policy {
            LeavePolicy::Detach => assert_eq!(value, Some(70)),
            LeavePolicy::Cancel => {
                assert_eq!(value, None);
                assert_eq!(host.phase(submission), Some(ObligationPhase::Cancelled));
            }
        }
        assert_eq!(host.submit_calls(), 1);
    }
    Ok(())
}

#[test]
fn model_switch_isolates_results_and_follows_the_supersession_policy() -> TestResult {
    for policy in [
        SupersessionPolicy::CompleteForReuse,
        SupersessionPolicy::CancelCooperative,
    ] {
        let host = Host::start()?;
        let proposal = host.external.propose(
            &host.coord,
            "track",
            "sim",
            ProposalOptions::default().supersession(policy),
        )?;
        let old = host.dispatch(&proposal)?.updates[0].submission;

        // Same journal and provider, but the graph now uses model version 2.
        let host = Host::resume(host.journal.clone(), host.sim.clone(), "project", 2)?;
        let new = host.submit("track")?;
        host.external.reconcile(&host.coord);
        host.sim.finish_all();
        let report = host.external.reconcile(&host.coord);
        assert_eq!(host.value("track")?, Some(140));
        let old_phase = host.phase(old);
        if policy == SupersessionPolicy::CancelCooperative {
            assert_eq!(old_phase, Some(ObligationPhase::Cancelled));
        } else {
            assert_eq!(old_phase, Some(ObligationPhase::Succeeded));
            assert!(
                report
                    .updates
                    .iter()
                    .any(|u| u.submission == old && u.delivery == Some(ExternalDelivery::Detached))
            );
            // Switching back collects the finished version 1 result.
            let host = Host::resume(host.journal.clone(), host.sim.clone(), "project", 1)?;
            host.external.reconcile(&host.coord);
            assert_eq!(host.value("track")?, Some(70));
        }
        assert_ne!(old, new);
        assert_eq!(host.submit_calls(), 2);
    }
    Ok(())
}

#[test]
fn supersession_cancels_only_work_that_is_known_to_be_obsolete() -> TestResult {
    let host = Host::start()?;
    let options = ProposalOptions::default().supersession(SupersessionPolicy::CancelCooperative);
    let proposal = host
        .external
        .propose(&host.coord, "track", "sim", options)?;
    let submission = host.dispatch(&proposal)?.updates[0].submission;

    // Another workspace says nothing about this job, and neither does an input that is not ready.
    let other = Coordinator::new(graph("elsewhere", 1)?)?;
    host.external.reconcile(&other);
    host.coord.set_input_unavailable(
        "b",
        UnavailabilityReason::Pending {
            desired: Some("decoding".to_owned()),
        },
    )?;
    host.external.reconcile(&host.coord);
    assert_eq!(host.sim.provider().cancel_calls, 0);
    assert_eq!(host.phase(submission), Some(ObligationPhase::Active));

    // `segment` could need the same result once its inputs are ready. That must not keep an
    // obsolete job alive, but a known need must.
    host.coord.set_input("b", 8_i64)?;
    host.coord.set_input("a", 6_i64)?;
    host.coord.request("prep", ReadMode::Strict)?;
    host.external.reconcile(&host.coord);
    assert_eq!(host.sim.provider().cancel_calls, 0);
    host.coord.set_input("a", 5_i64)?;
    host.external.reconcile(&host.coord);
    assert_eq!(host.sim.provider().cancel_calls, 1);
    host.external.reconcile(&host.coord);
    assert_eq!(host.phase(submission), Some(ObligationPhase::Cancelled));
    Ok(())
}

#[test]
fn one_reconcile_recovers_a_chain_of_finished_results() -> TestResult {
    let chain = || -> TestResult<Coordinator> {
        let mut b = GraphBuilder::with_workspace("project");
        b.add_input_with_value("a", 1_i64)?;
        b.register_computation(
            ComputationDefinition::builder::<i64>("segment", SemanticVersion::default())
                .input::<i64>("x")
                .build_external(PROFILE)?,
        );
        // The second name sorts first, so node order cannot hide a missing pass.
        b.add_node(NodeBuilder::new("second", "segment").bind("x", "a"));
        b.add_node(NodeBuilder::new("first", "segment").bind("x", "second"));
        Ok(Coordinator::new(b.build()?)?)
    };
    let mut host = Host::start()?;
    host.coord = chain()?;
    for target in ["second", "first"] {
        host.submit(target)?;
        host.sim.finish_all();
        host.external.reconcile(&host.coord);
    }
    assert_eq!(host.value("first")?, Some(100));

    let mut host = Host::resume(host.journal.clone(), host.sim.clone(), "project", 1)?;
    host.coord = chain()?;
    let report = host.external.reconcile(&host.coord);
    assert_eq!(report.updates.len(), 2);
    assert_eq!(host.value("first")?, Some(100));
    assert_eq!(host.submit_calls(), 2);
    Ok(())
}

#[test]
fn every_subscriber_of_shared_work_receives_the_result() -> TestResult {
    let host = Host::start()?;
    host.coord.set_input("a", 6_i64)?;
    host.coord.request("prep", ReadMode::Strict)?;
    // Nothing subscribes to `both`, which would pull in the second node by itself.
    let subscriptions = [
        host.coord.subscribe("segment", ReadMode::Strict)?,
        host.coord.subscribe("track", ReadMode::Strict)?,
    ];
    host.submit("segment")?;
    host.sim.finish_all();
    host.external.reconcile(&host.coord);
    for subscription in subscriptions {
        let published = std::iter::from_fn(|| subscription.recv_timeout(Duration::from_secs(5)))
            .any(|event| matches!(event.kind, EventKind::ResultPublished { .. }));
        assert!(published);
    }
    assert_eq!(host.submit_calls(), 1);
    Ok(())
}

#[test]
fn a_missing_backend_keeps_its_obligations() -> TestResult {
    let host = Host::start()?;
    let submission = host.submit("track")?;
    let external = ExternalCoordinator::open(
        host.journal.clone(),
        |_: &ExternalProposal, _: &Approval| Ok(()),
    )?;
    let other = Sim::new();
    external.register_backend("other", Arc::new(other.clone()))?;
    let report = external.reconcile(&host.coord);
    assert_eq!(
        report.updates[0].issue,
        Some(ReconcileIssue::BackendMissing)
    );
    // Work is never moved to another executor, and never bought there while it may be running.
    let proposal = external.propose(&host.coord, "track", "other", ProposalOptions::default())?;
    assert_eq!(proposal.items, [] as [tokeiflow::ProposalItem; 0]);
    assert_eq!(
        external.inspect().submissions[0].phase,
        ObligationPhase::Active
    );
    external.register_backend("sim", Arc::new(host.sim.clone()))?;
    host.sim.finish(submission);
    external.reconcile(&host.coord);
    assert_eq!(host.value("track")?, Some(70));
    assert_eq!(other.provider().submit_calls, 0);
    Ok(())
}

#[test]
fn compatible_backends_share_results_and_distinct_profiles_do_not() -> TestResult {
    let host = Host::start()?;
    let second = Sim::new();
    host.external
        .register_backend("second", Arc::new(second.clone()))?;
    assert!(matches!(
        host.external
            .register_backend("second", Arc::new(second.clone())),
        Err(ExternalError::DuplicateBackend { .. })
    ));
    let submission = host.submit("track")?;
    host.sim.finish(submission);
    host.external.reconcile(&host.coord);
    // Both offer PROFILE, which declares their results interchangeable.
    let proposal =
        host.external
            .propose(&host.coord, "track", "second", ProposalOptions::default())?;
    assert!(matches!(
        proposal.excluded[0].reason,
        ExclusionReason::VerifiedHit { .. }
    ));

    // Another profile is another computation identity.
    let key = |profile: &str| -> TestResult<_> {
        let mut b = GraphBuilder::with_workspace("project");
        b.add_input_with_value("b", 7_i64)?;
        b.register_computation(
            ComputationDefinition::builder::<i64>("segment", SemanticVersion::default())
                .input::<i64>("x")
                .build_external(profile)?,
        );
        b.add_node(NodeBuilder::new("track", "segment").bind("x", "b"));
        let plan = Coordinator::new(b.build()?)?.plan("track")?;
        plan.nodes
            .values()
            .find_map(|node| match &node.status {
                NodePlanStatus::RequiresExternal {
                    computation_key, ..
                } => Some(*computation_key),
                _ => None,
            })
            .ok_or_else(|| "not external".into())
    };
    assert_ne!(key("sim.gpu.v1")?, key("sim.gpu.v2")?);
    Ok(())
}

#[test]
fn rejection_failure_and_loss_need_a_new_approval() -> TestResult {
    let host = Host::start()?;
    host.sim.set_submit(SubmitMode::Reject);
    let report = host.dispatch(&host.propose("track")?)?;
    assert_eq!(report.updates[0].phase, ObligationPhase::Rejected);
    assert_eq!(
        report.updates[0].failure.as_ref().map(|f| f.code.as_str()),
        Some("quota")
    );
    let snapshot = host.coord.request("track", ReadMode::Strict)?;
    assert_eq!(snapshot.failure.map(|f| f.code), Some("quota".to_owned()));
    // Provider text can contain private data, so the journal keeps only the code.
    let journal = format!("{:?}", host.journal.load()?);
    assert!(journal.contains("quota") && !journal.contains("no credit left"));

    host.sim.set_submit(SubmitMode::Accept);
    host.coord.retry("track")?.wait()?;
    assert_eq!(host.submit_calls(), 1);
    let failed = host.submit("track")?;
    host.sim.set_state(
        failed,
        JobState::Failed(FailureInfo::new("bad code\n", "stack trace")),
    );
    host.external.reconcile(&host.coord);
    let record = host
        .external
        .inspect()
        .submissions
        .pop()
        .ok_or("no record")?;
    assert_eq!(record.failure_code.as_deref(), Some("provider_error"));

    let lost = host.submit("track")?;
    host.sim.provider().jobs.remove(&lost);
    host.external.reconcile(&host.coord);
    assert_eq!(host.phase(lost), Some(ObligationPhase::Lost));
    assert_eq!(host.propose("track")?.items.len(), 1);
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Journal faults
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct FaultyJournal {
    inner: MemoryJournal,
    commits: Arc<AtomicUsize>,
    /// Fail this commit and every later one until cleared.
    fail_from: Arc<Mutex<Option<usize>>>,
    /// Keep the data even though the commit reports an error.
    keep: Arc<AtomicBool>,
}

impl JournalAdapter for FaultyJournal {
    fn load(&self) -> io::Result<Vec<ObligationRecord>> {
        self.inner.load()
    }

    fn commit(&self, changed: &[ObligationRecord], removed: &[SubmissionId]) -> io::Result<()> {
        let n = self.commits.fetch_add(1, Ordering::SeqCst) + 1;
        if lock(&self.fail_from).is_some_and(|from| n >= from) {
            if self.keep.load(Ordering::SeqCst) {
                self.inner.commit(changed, removed)?;
            }
            return Err(io::Error::other("disk full"));
        }
        self.inner.commit(changed, removed)
    }
}

#[test]
fn nothing_is_submitted_unless_the_intent_is_durable() -> TestResult {
    for keep in [false, true] {
        let sim = Sim::new();
        let journal = FaultyJournal::default();
        journal.keep.store(keep, Ordering::SeqCst);
        *lock(&journal.fail_from) = Some(1);
        let external = ExternalCoordinator::open(
            journal.clone(),
            |_: &ExternalProposal, _: &Approval| Ok(()),
        )?;
        external.register_backend("sim", Arc::new(sim.clone()))?;
        let coord = Coordinator::new(graph("project", 1)?)?;
        let approval = external
            .propose(&coord, "track", "sim", ProposalOptions::default())?
            .approve("user:42");
        assert!(matches!(
            external.dispatch(&coord, &approval),
            Err(ExternalError::Journal { .. })
        ));
        assert_eq!(sim.provider().submit_calls, 0);
        assert_eq!(
            external.inspect().submissions,
            [] as [tokeiflow::ObligationRecord; 0]
        );

        // The approval was not consumed, and a retry leaves exactly one record.
        *lock(&journal.fail_from) = None;
        external.dispatch(&coord, &approval)?;
        assert_eq!(sim.provider().submit_calls, 1);
        assert_eq!(journal.load()?.len(), 1);
    }
    Ok(())
}

#[test]
fn a_journal_failure_after_submission_halts_the_rest_and_is_repaired() -> TestResult {
    let sim = Sim::new();
    let journal = FaultyJournal::default();
    let external =
        ExternalCoordinator::open(journal.clone(), |_: &ExternalProposal, _: &Approval| Ok(()))?;
    external.register_backend("sim", Arc::new(sim.clone()))?;
    let coord = Coordinator::new(graph("project", 1)?)?;
    coord.request("prep", ReadMode::Strict)?;
    let approval = external
        .propose(&coord, "both", "sim", ProposalOptions::default())?
        .approve("user:42");
    *lock(&journal.fail_from) = Some(2);
    let report = external.dispatch(&coord, &approval)?;
    assert!(report.journal_error.is_some());
    assert_eq!(sim.provider().submit_calls, 1);
    assert_eq!(report.updates[0].phase, ObligationPhase::Active);
    assert_eq!(report.updates[1].phase, ObligationPhase::Absent);
    assert_eq!(external.inspect().unsaved, 2);
    // A crash now still finds both obligations, and neither can be bought blindly.
    assert!(
        journal
            .load()?
            .iter()
            .all(|r| r.phase == ObligationPhase::Uncertain)
    );

    assert!(external.reconcile(&coord).journal_error.is_some());
    *lock(&journal.fail_from) = None;
    assert!(external.reconcile(&coord).journal_error.is_none());
    assert_eq!(external.inspect().unsaved, 0);
    let phases: BTreeSet<_> = journal
        .load()?
        .iter()
        .map(|r| format!("{:?}", r.phase))
        .collect();
    assert_eq!(
        phases,
        BTreeSet::from(["Absent".to_owned(), "Active".to_owned()])
    );
    Ok(())
}

#[test]
fn an_unsaved_cancellation_still_withholds_the_result() -> TestResult {
    let sim = Sim::new();
    let journal = FaultyJournal::default();
    let external =
        ExternalCoordinator::open(journal.clone(), |_: &ExternalProposal, _: &Approval| Ok(()))?;
    external.register_backend("sim", Arc::new(sim.clone()))?;
    let coord = Coordinator::new(graph("project", 1)?)?;
    let approval = external
        .propose(&coord, "track", "sim", ProposalOptions::default())?
        .approve("user:42");
    let submission = external.dispatch(&coord, &approval)?.updates[0].submission;
    *lock(&journal.fail_from) = Some(0);
    assert!(matches!(
        external.cancel(submission),
        Err(ExternalError::Journal { .. })
    ));
    sim.finish(submission);
    external.reconcile(&coord);
    assert!(coord.request("track", ReadMode::Strict)?.value.is_none());
    Ok(())
}

#[test]
fn inconsistent_journals_are_refused() -> TestResult {
    let host = Host::start()?;
    host.submit("track")?;
    let record = host.journal.load()?.pop().ok_or("no record")?;
    let open = |records: &[ObligationRecord]| -> TestResult<bool> {
        let journal = MemoryJournal::new();
        journal.commit(records, &[])?;
        Ok(ExternalCoordinator::open(journal, |_: &ExternalProposal, _: &Approval| Ok(())).is_ok())
    };
    assert!(open(std::slice::from_ref(&record))?);

    let mut no_remote = record.clone();
    no_remote.remote_id = None;
    assert!(!open(&[no_remote])?);
    let mut no_artifact = record.clone();
    no_artifact.phase = ObligationPhase::Succeeded;
    assert!(!open(&[no_artifact])?);
    let mut bad_name = record.clone();
    bad_name.backend = "bad name\n".into();
    assert!(!open(&[bad_name])?);
    let mut repeated = record.clone();
    repeated.submission = SubmissionId::from_digest(tokeiflow::Digest::from_bytes([7; 32]));
    assert!(!open(&[record, repeated])?);
    Ok(())
}

#[cfg(all(feature = "storage", unix))]
mod file_journal {
    use super::*;
    use std::fs;
    use std::path::Path;
    use tokeiflow::{FileJournal, Storage};

    fn open(root: &Path, sim: &Sim) -> TestResult<ExternalCoordinator> {
        let external = ExternalCoordinator::open(
            FileJournal::open(root)?,
            |_: &ExternalProposal, _: &Approval| Ok(()),
        )?;
        external.register_backend("sim", Arc::new(sim.clone()))?;
        Ok(external)
    }

    fn submit(external: &ExternalCoordinator, coord: &Coordinator) -> TestResult<SubmissionId> {
        let approval = external
            .propose(coord, "track", "sim", ProposalOptions::default())?
            .approve("user:42");
        Ok(external.dispatch(coord, &approval)?.updates[0].submission)
    }

    #[test]
    fn restart_recovers_jobs_even_when_the_result_cache_is_deleted() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let sim = Sim::new();
        let budget = 1 << 20;
        let with_cache = || -> TestResult<Coordinator> {
            Ok(Coordinator::with_storage(
                graph_with("project", 1, CachePolicy::Combined)?,
                CoordinatorConfig::new(),
                Storage::open(&root, budget)?,
            )?)
        };
        let submission = {
            let external = open(&root, &sim)?;
            // One owner at a time.
            assert!(FileJournal::open(&root).is_err());
            submit(&external, &with_cache()?)?
        };

        // The cache is disposable. The journal is not part of it.
        let cache = root.join(".tokeiflow");
        assert!(cache.is_dir());
        fs::remove_dir_all(&cache)?;
        sim.finish(submission);
        {
            let external = open(&root, &sim)?;
            let coord = with_cache()?;
            external.reconcile(&coord);
            assert!(coord.request("track", ReadMode::Strict)?.is_current());
        }
        // Collected results are durable evidence like local ones, and stay reusable without the
        // provider or its journal entry.
        sim.provider().jobs.clear();
        let external = open(&root, &sim)?;
        external.forget(submission)?;
        let coord = with_cache()?;
        assert!(coord.request("track", ReadMode::Strict)?.is_current());
        assert_eq!(sim.provider().submit_calls, 1);
        Ok(())
    }

    #[test]
    fn journal_rejects_invalid_updates_and_recovers_after_failed_replace() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let coord = Coordinator::new(graph("project", 1)?)?;
        submit(&open(&root, &Sim::new())?, &coord)?;
        let journal = FileJournal::open(&root)?;
        let original = journal.load()?;
        let mut bad = original[0].clone();
        bad.approval_reference.clear();
        assert!(journal.commit(&[bad], &[]).is_err());
        let mut duplicate = original[0].clone();
        duplicate.submission = SubmissionId::from_digest(tokeiflow::Digest::from_bytes([7; 32]));
        assert!(journal.commit(&[duplicate], &[]).is_err());

        let pending = root.join(".tokeiflow-journal/pending");
        fs::write(&pending, b"busy")?;
        assert!(journal.commit(&[], &[original[0].submission]).is_err());
        fs::remove_file(pending)?;
        assert_eq!(journal.load()?, original);
        drop(journal);
        assert_eq!(FileJournal::open(&root)?.load()?, original);
        Ok(())
    }

    #[test]
    fn damaged_journals_fail_to_open_and_are_never_reset() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let sim = Sim::new();
        let coord = Coordinator::new(graph("project", 1)?)?;
        submit(&open(&root, &sim)?, &coord)?;
        let dir = root.join(".tokeiflow-journal");
        let path = dir.join("journal");
        let good = fs::read(&path)?;

        let flipped = {
            let mut bytes = good.clone();
            let last = bytes.len() - 3;
            bytes[last] ^= 1;
            bytes
        };
        for bad in [
            &flipped[..],
            &good[..good.len() / 2],
            &good[..10],
            b"",
            b"tokeiflow-journal-v9\n",
        ] {
            fs::write(&path, bad)?;
            assert!(FileJournal::open(&root).is_err());
            assert_eq!(fs::read(&path)?, bad, "a damaged journal was modified");
        }

        // A crash while staging leaves the previous snapshot in force.
        fs::write(&path, &good)?;
        fs::write(dir.join("pending"), b"half a snapsh")?;
        let external = open(&root, &sim)?;
        assert_eq!(external.inspect().submissions.len(), 1);
        external.reconcile(&coord);
        sim.finish_all();
        external.reconcile(&coord);
        assert!(coord.request("track", ReadMode::Strict)?.is_current());
        Ok(())
    }

    #[test]
    fn journal_rejects_an_inode_shared_outside_the_directory() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let coord = Coordinator::new(graph("project", 1)?)?;
        submit(&open(&root, &Sim::new())?, &coord)?;
        let alias = root.join("alias");
        fs::hard_link(root.join(".tokeiflow-journal/journal"), &alias)?;
        assert!(FileJournal::open(&root).is_err());
        fs::remove_file(alias)?;
        assert_eq!(FileJournal::open(&root)?.load()?.len(), 1);
        Ok(())
    }

    #[test]
    fn journal_paths_cannot_be_redirected() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let target = tempfile::tempdir()?;
        std::os::unix::fs::symlink(target.path(), root.join(".tokeiflow-journal"))?;
        assert!(FileJournal::open(&root).is_err());

        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        drop(FileJournal::open(&root)?);
        let victim = target.path().join("victim");
        fs::write(&victim, b"keep")?;
        let staging = root.join(".tokeiflow-journal/pending");
        std::os::unix::fs::symlink(&victim, staging)?;
        assert!(FileJournal::open(&root).is_err());
        assert_eq!(fs::read(&victim)?, b"keep");
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// A15: concurrency
// ---------------------------------------------------------------------------------------------

#[test]
fn fifty_concurrent_dispatches_start_one_job() -> TestResult {
    for shared_approval in [true, false] {
        let host = Host::start()?;
        let first = host.propose("track")?;
        let approvals: Vec<_> = (0..50)
            .map(|i| {
                if shared_approval {
                    return Ok(first.approve("user:42"));
                }
                // Distinct validity periods give 50 separately approved proposals.
                let options = ProposalOptions::default()
                    .valid_for(Duration::from_secs(1_000 * 3_u64.pow(i % 8) + u64::from(i)));
                host.external
                    .propose(&host.coord, "track", "sim", options)
                    .map(|p| p.approve("user:42"))
            })
            .collect::<Result<_, _>>()?;
        let barrier = Barrier::new(approvals.len());
        let started: usize = std::thread::scope(|scope| {
            let threads: Vec<_> = approvals
                .iter()
                .map(|approval| {
                    let (host, barrier) = (&host, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        usize::from(host.external.dispatch(&host.coord, approval).is_ok())
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap_or(99)).sum()
        });
        assert_eq!(started, 1);
        assert_eq!(host.submit_calls(), 1);
        assert_eq!(host.sim.provider().peak_per_key, 1);
    }
    Ok(())
}

#[test]
fn concurrent_dispatches_invoke_host_authority_at_most_once() -> TestResult {
    let sim = Sim::new();
    let coord = Coordinator::new(graph("project", 1)?)?;
    let authority_calls = Arc::new(AtomicUsize::new(0));
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<Result<(), String>>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let calls = Arc::clone(&authority_calls);

    let external = ExternalCoordinator::open(
        MemoryJournal::new(),
        move |_: &ExternalProposal, _: &Approval| {
            if calls.fetch_add(1, Ordering::SeqCst) != 0 {
                return Err("unexpected concurrent authorization".to_owned());
            }
            let _ = entered_tx.send(());
            lock(&release_rx)
                .recv_timeout(Duration::from_secs(10))
                .unwrap_or_else(|_| Err("authorization was not released".to_owned()))
        },
    )?;
    external.register_backend("sim", Arc::new(sim.clone()))?;

    let first = external.propose(&coord, "track", "sim", ProposalOptions::default())?;
    let approval = first.approve("user:42");
    let second = external.propose(
        &coord,
        "track",
        "sim",
        ProposalOptions::default().valid_for(Duration::from_secs(3600)),
    )?;
    assert_ne!(first.proposal_id, second.proposal_id);
    let second_approval = second.approve("user:42");

    std::thread::scope(|scope| -> TestResult {
        let holder = scope.spawn(|| external.dispatch(&coord, &approval));
        entered_rx.recv_timeout(Duration::from_secs(5))?;

        // Replaying the same single-use approval while in flight must fail closed before
        // consulting host authority a second time.
        assert!(matches!(
            external.dispatch(&coord, &approval),
            Err(ExternalError::Denied {
                decision: DispatchAuthDecision::DeniedAlreadyUsed,
                ..
            })
        ));
        // A distinct proposal covering the same work must also fail closed before authority.
        assert!(matches!(
            external.dispatch(&coord, &second_approval),
            Err(ExternalError::Denied {
                decision: DispatchAuthDecision::DeniedActiveObligation,
                ..
            })
        ));
        // Proposing while the earlier proposal is in flight must not reuse it.
        let third = external.propose(&coord, "track", "sim", ProposalOptions::default())?;
        assert_ne!(third.proposal_id, first.proposal_id);

        release_tx.send(Ok(()))?;
        assert!(
            holder
                .join()
                .map_err(|_| "dispatch thread panicked")?
                .is_ok()
        );
        Ok(())
    })?;

    assert_eq!(authority_calls.load(Ordering::SeqCst), 1);
    assert_eq!(sim.provider().submit_calls, 1);
    Ok(())
}

#[test]
fn in_flight_dispatch_guard_releases_on_denial_and_panic() -> TestResult {
    let sim = Sim::new();
    let coord = Coordinator::new(graph("project", 1)?)?;
    let attempt = Arc::new(AtomicUsize::new(0));
    let step = Arc::clone(&attempt);

    let external = ExternalCoordinator::open(
        MemoryJournal::new(),
        move |_: &ExternalProposal, _: &Approval| match step.fetch_add(1, Ordering::SeqCst) {
            0 => Err("temporarily paused".to_owned()),
            1 => panic!("simulated authority panic"),
            _ => Ok(()),
        },
    )?;
    external.register_backend("sim", Arc::new(sim.clone()))?;

    let approval = external
        .propose(&coord, "track", "sim", ProposalOptions::default())?
        .approve("user:42");

    // 1. Host denial releases the in-flight reservation.
    assert!(matches!(
        external.dispatch(&coord, &approval),
        Err(ExternalError::Denied {
            decision: DispatchAuthDecision::DeniedByHost,
            ..
        })
    ));
    // 2. Host panic also unwinds and releases the in-flight reservation.
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = external.dispatch(&coord, &approval);
    }));
    assert!(panicked.is_err());
    // 3. A subsequent sequential dispatch succeeds cleanly.
    external.dispatch(&coord, &approval)?;
    assert_eq!(attempt.load(Ordering::SeqCst), 3);
    assert_eq!(sim.provider().submit_calls, 1);
    Ok(())
}

#[test]
fn concurrent_reconciles_and_cancellation_agree_on_one_outcome() -> TestResult {
    for _ in 0..40 {
        let host = Host::start()?;
        let submission = host.submit("track")?;
        host.sim.finish(submission);
        let barrier = Barrier::new(5);
        let cancelled = std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    barrier.wait();
                    host.external.reconcile(&host.coord);
                });
            }
            let cancel = scope.spawn(|| {
                barrier.wait();
                host.external.cancel(submission).is_ok()
            });
            cancel.join().unwrap_or(false)
        });
        host.external.reconcile(&host.coord);
        // A cancellation that was accepted always wins over publication.
        assert_eq!(host.value("track")?.is_none(), cancelled);
        assert_eq!(host.phase(submission), Some(ObligationPhase::Succeeded));
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Shared Rust/Python scenario (A16)
// ---------------------------------------------------------------------------------------------

#[cfg(feature = "serde")]
mod shared {
    use super::*;
    use serde_json::{Value, json, to_value};

    fn start(fixture: &Value, journal: MemoryJournal, sim: Sim) -> TestResult<Host> {
        let name = |key: &str| fixture[key].as_str().ok_or("missing name");
        let mut b = GraphBuilder::with_workspace(name("workspace")?);
        for (node, value) in fixture["inputs"].as_object().ok_or("missing inputs")? {
            b.add_input_with_value(node.as_str(), value.as_i64().ok_or("bad input")?)?;
        }
        b.register_computation(
            ComputationDefinition::builder::<i64>("model", SemanticVersion::new(1, 0, 0))
                .input::<i64>("x")
                .build_external(name("profile")?)?,
        );
        b.register_computation(
            ComputationDefinition::builder::<i64>("report", SemanticVersion::new(1, 0, 0))
                .input::<i64>("x")
                .build(|inv| Ok(*inv.get::<i64>("x")? + 5))?,
        );
        b.register_computation(
            ComputationDefinition::builder::<i64>("sum", SemanticVersion::new(1, 0, 0))
                .input::<i64>("x")
                .input::<i64>("y")
                .build(|inv| Ok(*inv.get::<i64>("x")? + *inv.get::<i64>("y")?))?,
        );
        b.add_node(NodeBuilder::new("segment", "model").bind("x", "a"));
        b.add_node(NodeBuilder::new("track", "model").bind("x", "b"));
        b.add_node(NodeBuilder::new("report", "report").bind("x", "segment"));
        b.add_node(
            NodeBuilder::new("both", "sum")
                .bind("x", "segment")
                .bind("y", "track"),
        );
        Ok(Host {
            coord: Coordinator::new(b.build()?)?,
            ..Host::resume(journal, sim, "unused", 1)?
        })
    }

    /// Name of an externally tagged enum value.
    fn tag(value: &Value) -> Value {
        match value {
            Value::Object(map) => map.keys().next().cloned().map_or(Value::Null, Value::from),
            other => other.clone(),
        }
    }

    fn updates(report: &ExternalReport) -> TestResult<Value> {
        assert_eq!(report.journal_error, None);
        let report = to_value(report)?;
        let updates = report["updates"].as_array().ok_or("missing updates")?;
        Ok(updates
            .iter()
            .map(|u| json!([u["phase"], tag(&u["delivery"])]))
            .collect())
    }

    #[test]
    fn shared_external_v1() -> TestResult {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../fixtures/external-v1.json"))?;
        assert_eq!(fixture["version"], 1);
        let backend = fixture["backend"].as_str().ok_or("missing backend")?;
        let mut host = start(&fixture, MemoryJournal::new(), Sim::new())?;
        let mut inputs: BTreeMap<String, i64> = BTreeMap::new();
        let mut proposals: BTreeMap<String, ExternalProposal> = BTreeMap::new();
        let mut keys = BTreeMap::new();
        for step in fixture["steps"].as_array().ok_or("missing steps")? {
            let text = |key: &str| step[key].as_str().ok_or("missing text");
            match text("op")? {
                "request" => {
                    let value = host.value(text("target")?)?;
                    assert_eq!(json!(value), step["value"], "{step}");
                }
                "status" => {
                    let status = to_value(status_of(&host, text("target")?)?)?;
                    assert_eq!(tag(&status), step["external"], "{step}");
                }
                "propose" => {
                    let mut options = ProposalOptions::default();
                    if let Some(seconds) = step["valid_for"].as_u64() {
                        options = options.valid_for(Duration::from_secs(seconds));
                    }
                    let proposal =
                        host.external
                            .propose(&host.coord, text("target")?, backend, options)?;
                    for item in &proposal.items {
                        keys.entry(item.target.node.to_string())
                            .or_insert_with(|| item.computation_key.to_hex());
                    }
                    let shown = to_value(&proposal)?;
                    let items: Value = shown["items"]
                        .as_array()
                        .ok_or("missing items")?
                        .iter()
                        .map(|item| item["target"]["node"].clone())
                        .collect();
                    assert_eq!(items, step["items"], "{step}");
                    let excluded: serde_json::Map<_, _> = shown["excluded"]
                        .as_array()
                        .ok_or("missing exclusions")?
                        .iter()
                        .filter_map(|e| {
                            let node = e["target"]["node"].as_str()?.to_owned();
                            Some((node, tag(&e["reason"])))
                        })
                        .collect();
                    assert_eq!(Value::Object(excluded), step["excluded"], "{step}");
                    assert_eq!(shown["total"]["cost"]["micros"], step["cost_micros"]);
                    proposals.insert(text("as")?.to_owned(), proposal);
                }
                "dispatch" => {
                    let result = host.dispatch(&proposals[text("proposal")?]);
                    match &step["denied"] {
                        Value::Null => assert_eq!(updates(&result?)?, step["updates"], "{step}"),
                        denied => assert_eq!(&to_value(decision(result))?, denied, "{step}"),
                    }
                }
                "reconcile" => {
                    let report = host.external.reconcile(&host.coord);
                    assert_eq!(updates(&report)?, step["updates"], "{step}");
                }
                "cancel" => {
                    let index = usize::try_from(step["submission"].as_u64().ok_or("index")?)?;
                    let submission = host.external.inspect().submissions[index].submission;
                    let reply = host.external.cancel(submission)?.map(|r| match r {
                        CancelReply::Accepted => "accepted",
                        CancelReply::Unsupported => "unsupported",
                        CancelReply::Unknown => "unknown",
                    });
                    assert_eq!(json!(reply), step["reply"], "{step}");
                }
                "provider" => {
                    host.sim.set_submit(match text("submit")? {
                        "accept" => SubmitMode::Accept,
                        "lose_reply" => SubmitMode::LoseReply,
                        other => return Err(format!("unknown mode {other}").into()),
                    });
                    host.sim.provider().offline = step["offline"].as_bool().ok_or("offline")?;
                }
                "finish" => host.sim.finish_all(),
                "advance" => {
                    let seconds = step["seconds"].as_u64().ok_or("missing seconds")?;
                    host.clock.advance(Duration::from_secs(seconds));
                }
                "set_input" => {
                    let value = step["value"].as_i64().ok_or("missing value")?;
                    host.coord.set_input(text("node")?, value)?;
                    inputs.insert(text("node")?.to_owned(), value);
                }
                "restart" => {
                    host = start(&fixture, host.journal.clone(), host.sim.clone())?;
                    for (node, value) in &inputs {
                        host.coord.set_input(node.as_str(), *value)?;
                    }
                }
                other => return Err(format!("unknown step {other}").into()),
            }
        }
        assert_eq!(json!(host.submit_calls()), fixture["expect_submit_calls"]);
        // Identities are part of the contract between languages and releases.
        assert_eq!(to_value(keys)?, fixture["computation_keys"]);
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// Model-based histories
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Step {
    SetA(i64),
    SetB(i64),
    Prepare,
    Buy(&'static str, SubmitMode, bool),
    ReplayApproval,
    Finish,
    Reconcile,
    Offline(bool),
    Cancel(usize),
    Restart,
    SwitchModel,
    ClearCatalog,
    Request(&'static str),
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let target = prop_oneof![Just("segment"), Just("track"), Just("both"), Just("report")];
    let mode = prop_oneof![
        3 => Just(SubmitMode::Accept),
        1 => Just(SubmitMode::LoseReply),
        1 => Just(SubmitMode::LoseRequest),
        1 => Just(SubmitMode::Reject),
    ];
    let step = prop_oneof![
        2 => (0_i64..3).prop_map(Step::SetA),
        2 => (0_i64..3).prop_map(Step::SetB),
        2 => Just(Step::Prepare),
        5 => (target.clone(), mode, any::<bool>()).prop_map(|(t, m, f)| Step::Buy(t, m, f)),
        1 => Just(Step::ReplayApproval),
        3 => Just(Step::Finish),
        4 => Just(Step::Reconcile),
        1 => any::<bool>().prop_map(Step::Offline),
        1 => (0_usize..8).prop_map(Step::Cancel),
        1 => Just(Step::Restart),
        1 => Just(Step::SwitchModel),
        1 => Just(Step::ClearCatalog),
        2 => target.prop_map(Step::Request),
    ];
    prop::collection::vec(step, 1..40)
}

/// Independent oracle for the fixture graph.
fn expected(target: &str, a: i64, b: i64, major: u32) -> i64 {
    let model = |x: i64| x * 10 * i64::from(major);
    match target {
        "segment" => model(a + 1),
        "track" => model(b),
        "report" => model(a + 1) + 5,
        _ => model(a + 1) + model(b),
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, ..ProptestConfig::default() })]

    #[test]
    fn histories_never_overbuy_forget_jobs_or_publish_wrong_values(history in steps()) {
        let run = || -> TestResult {
            let (mut a, mut b, mut major) = (1_i64, 7_i64, 1_u32);
            let mut host = Host::start()?;
            let mut last: Option<ExternalProposal> = None;
            let mut authorized = 0_usize;
            for step in &history {
                match step {
                    Step::SetA(v) => {
                        a = *v;
                        host.coord.set_input("a", a)?;
                    }
                    Step::SetB(v) => {
                        b = *v;
                        host.coord.set_input("b", b)?;
                    }
                    Step::Prepare => {
                        host.coord.request("prep", ReadMode::Strict)?;
                    }
                    Step::Buy(target, mode, force) => {
                        host.sim.set_submit(*mode);
                        let options = ProposalOptions::default().force(*force);
                        let proposal =
                            host.external.propose(&host.coord, *target, "sim", options)?;
                        if host.dispatch(&proposal).is_ok() {
                            authorized += proposal.items.len();
                        } else {
                            assert_eq!(proposal.items, [] as [tokeiflow::ProposalItem; 0]);
                        }
                        last = Some(proposal);
                    }
                    Step::ReplayApproval => {
                        if let Some(proposal) = &last {
                            assert!(host.dispatch(proposal).is_err());
                        }
                    }
                    Step::Finish => host.sim.finish_all(),
                    Step::Reconcile => {
                        host.external.reconcile(&host.coord);
                    }
                    Step::Offline(offline) => host.sim.provider().offline = *offline,
                    Step::Cancel(index) => {
                        if let Some(record) = host.external.inspect().submissions.get(*index) {
                            let _ = host.external.cancel(record.submission);
                        }
                    }
                    Step::Restart | Step::SwitchModel => {
                        if matches!(step, Step::SwitchModel) {
                            major = 3 - major;
                        }
                        host = Host::resume(
                            host.journal.clone(), host.sim.clone(), "project", major,
                        )?;
                        host.coord.set_input("a", a)?;
                        host.coord.set_input("b", b)?;
                    }
                    Step::ClearCatalog => host.coord.clear_catalog(),
                    Step::Request(target) => {
                        host.coord.request(*target, ReadMode::Strict)?;
                    }
                }
                let provider = host.sim.provider();
                assert!(provider.peak_per_key <= 1, "two jobs ran for one key");
                assert!(provider.submit_calls <= authorized, "unauthorized submission");
                let known: BTreeSet<_> =
                    host.journal.load()?.iter().map(|r| r.submission).collect();
                assert!(
                    provider.jobs.keys().all(|id| known.contains(id)),
                    "a provider job is missing from the journal"
                );
                drop(provider);
                for target in ["segment", "track", "report", "both"] {
                    let snapshot = host.coord.status(target, ReadMode::Strict)?;
                    if snapshot.freshness == Freshness::Current {
                        let value = snapshot.value.and_then(|v| v.downcast_ref::<i64>().copied());
                        assert_eq!(value, Some(expected(target, a, b, major)));
                    }
                }
            }
            // Once the provider is reachable, everything settles without another purchase.
            let before = host.submit_calls();
            host.sim.provider().offline = false;
            host.sim.finish_all();
            host.external.reconcile(&host.coord);
            host.external.reconcile(&host.coord);
            assert!(host.external.inspect().submissions.iter().all(|r| !r.phase.is_open()));
            assert_eq!(host.submit_calls(), before);
            Ok(())
        };
        run().map_err(|e| TestCaseError::fail(e.to_string()))?;
    }
}
