//! Deterministic synthetic M7 trial. Two simulated providers lose requests, lose replies, reject
//! work and go offline while the host restarts after every round. No network, account or money
//! is involved.
//!
//! Run with:
//! `cargo run --locked --release --all-features --example external_trial`

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokeiflow::{
    Approval, BackendCapabilities, CancelReply, ComputationDefinition, ComputationKey, Coordinator,
    CostEstimate, ExecutionProfile, ExternalBackend, ExternalCoordinator, ExternalProposal,
    ExternalWork, FailureInfo, GraphBuilder, JobLookup, JobState, MemoryJournal, NodeBuilder,
    ProposalOptions, ReadMode, RemoteJobId, ResourceEstimate, SemanticVersion, SubmissionId,
    SubmitReply, ValueEnvelope,
};

type TrialResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PROFILE: &str = "trial.gpu.v1";
const BATCHES: usize = 10;
const SEGMENTS: usize = 300;

#[derive(Debug)]
struct Job {
    remote_id: RemoteJobId,
    key: ComputationKey,
    state: JobState,
    result: ValueEnvelope,
}

#[derive(Debug, Default)]
struct Provider {
    seed: u64,
    jobs: BTreeMap<SubmissionId, Job>,
    lost_requests: usize,
    lost_replies: usize,
    rejected: usize,
    failed_lookups: usize,
}

impl Provider {
    /// Seeded percentage roll (`SplitMix64`).
    fn roll(&mut self) -> u64 {
        self.seed = self.seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % 100
    }
}

/// Provider that outlives the host process. Clones share it.
#[derive(Clone, Debug, Default)]
struct Sim {
    provider: Arc<Mutex<Provider>>,
    reliable: bool,
}

impl Sim {
    fn seeded(seed: u64) -> Self {
        let sim = Self::default();
        sim.provider().seed = seed;
        sim
    }

    fn provider(&self) -> MutexGuard<'_, Provider> {
        self.provider.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn finish_all(&self) {
        for job in self.provider().jobs.values_mut() {
            if matches!(job.state, JobState::Running) {
                job.state = JobState::Succeeded(job.result.clone());
            }
        }
    }
}

impl ExternalBackend for Sim {
    fn capabilities(&self) -> Result<BackendCapabilities, String> {
        Ok(BackendCapabilities {
            revision: "trial-terms-1".to_owned(),
            profiles: BTreeSet::from([ExecutionProfile::new(PROFILE).map_err(|e| e.to_string())?]),
        })
    }

    fn estimate(&self, _work: &ExternalWork) -> Result<ResourceEstimate, String> {
        Ok(ResourceEstimate {
            wall_time_ms: Some(2_000),
            transfer_bytes: Some(1 << 20),
            resources: BTreeMap::from([("gpu_seconds".to_owned(), 2)]),
            cost: Some(CostEstimate {
                currency: "USD".to_owned(),
                micros: 1_500,
            }),
        })
    }

    fn submit(&self, submission: SubmissionId, work: &ExternalWork) -> SubmitReply {
        let mut provider = self.provider();
        let roll = if self.reliable { 99 } else { provider.roll() };
        if roll < 10 {
            provider.rejected += 1;
            return SubmitReply::Rejected(FailureInfo::new("busy", "try again later"));
        }
        if roll < 20 {
            provider.lost_requests += 1;
            return SubmitReply::Uncertain;
        }
        let result = work
            .invocation()
            .get::<i64>("x")
            .map(|x| ValueEnvelope::new(x * 10));
        let remote_id = RemoteJobId::new(format!("job-{}", provider.jobs.len() + 1));
        let (Ok(Ok(result)), Ok(remote_id)) = (result, remote_id) else {
            return SubmitReply::Uncertain;
        };
        provider.jobs.insert(
            submission,
            Job {
                remote_id: remote_id.clone(),
                key: work.computation_key,
                state: JobState::Running,
                result,
            },
        );
        if roll < 40 {
            provider.lost_replies += 1;
            return SubmitReply::Uncertain;
        }
        SubmitReply::Accepted(remote_id)
    }

    fn lookup(&self, submission: SubmissionId, _remote_id: Option<&RemoteJobId>) -> JobLookup {
        let mut provider = self.provider();
        if !self.reliable && provider.roll() < 25 {
            provider.failed_lookups += 1;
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

    fn cancel(&self, _submission: SubmissionId, _remote_id: &RemoteJobId) -> CancelReply {
        CancelReply::Unsupported
    }
}

/// `SEGMENTS` external results, summed locally in `BATCHES` groups.
fn coordinator() -> TrialResult<Coordinator> {
    let size = SEGMENTS / BATCHES;
    let mut b = GraphBuilder::with_workspace("m7-trial");
    b.register_computation(
        ComputationDefinition::builder::<i64>("segment", SemanticVersion::default())
            .input::<i64>("x")
            .build_external(PROFILE)?,
    );
    let mut batch = ComputationDefinition::builder::<i64>("batch", SemanticVersion::default());
    for port in 0..size {
        batch = batch.input::<i64>(format!("p{port}"));
    }
    b.register_computation(batch.build(move |inv| {
        let mut sum = 0;
        for port in 0..size {
            sum += *inv.get::<i64>(&format!("p{port}"))?;
        }
        Ok(sum)
    })?);
    for group in 0..BATCHES {
        let mut node = NodeBuilder::new(format!("batch_{group}"), "batch");
        for port in 0..size {
            let index = group * size + port;
            b.add_input_with_value(format!("in_{index}"), i64::try_from(index)?)?;
            b.add_node(
                NodeBuilder::new(format!("segment_{index}"), "segment")
                    .bind("x", format!("in_{index}")),
            );
            node = node.bind(format!("p{port}"), format!("segment_{index}"));
        }
        b.add_node(node);
    }
    Ok(Coordinator::new(b.build()?)?)
}

/// Finish every batch despite faults, restarting the host after every round.
fn fault_trial() -> TrialResult {
    let journal = MemoryJournal::new();
    let backends = [("east", Sim::seeded(1)), ("west", Sim::seeded(2))];
    let (mut rounds, mut submissions, mut finished) = (0, 0, 0);
    while finished < BATCHES {
        rounds += 1;
        assert!(rounds < 100, "the trial does not converge");
        let coord = coordinator()?;
        let external = ExternalCoordinator::open(
            journal.clone(),
            |_: &ExternalProposal, _: &Approval| Ok(()),
        )?;
        for (name, sim) in &backends {
            external.register_backend(*name, Arc::new(sim.clone()))?;
        }
        external.reconcile(&coord);
        for group in 0..BATCHES {
            let proposal = external.propose(
                &coord,
                format!("batch_{group}"),
                backends[group % 2].0,
                ProposalOptions::default(),
            )?;
            if !proposal.items.is_empty() {
                submissions += proposal.items.len();
                external.dispatch(&coord, &proposal.approve("trial"))?;
            }
        }
        for (_, sim) in &backends {
            sim.finish_all();
        }
        // Results are kept in memory only, so each restart fetches them again. Ask repeatedly,
        // because lookups fail too.
        for _ in 0..12 {
            external.reconcile(&coord);
        }
        finished = 0;
        for group in 0..BATCHES {
            let snapshot = coord.request(format!("batch_{group}"), ReadMode::Strict)?;
            finished += usize::from(snapshot.is_current());
        }
        if finished == BATCHES {
            let total: i64 = (0..BATCHES)
                .filter_map(|g| {
                    coord
                        .status(format!("batch_{g}"), ReadMode::Strict)
                        .ok()?
                        .value_as::<i64>()
                        .copied()
                })
                .sum();
            assert_eq!(total, (0..i64::try_from(SEGMENTS)?).sum::<i64>() * 10);
        }
        coord.shutdown();
    }

    let sum = |count: fn(&Provider) -> usize| -> usize {
        backends.iter().map(|(_, sim)| count(&sim.provider())).sum()
    };
    let started = sum(|p| p.jobs.len());
    let distinct: BTreeSet<_> = backends
        .iter()
        .flat_map(|(_, sim)| {
            let provider = sim.provider();
            provider.jobs.values().map(|j| j.key).collect::<Vec<_>>()
        })
        .collect();
    let lost_replies = sum(|p| p.lost_replies);
    assert_eq!((started, distinct.len()), (SEGMENTS, SEGMENTS));
    assert!(lost_replies > 0);
    println!("Fault trial: {SEGMENTS} results, 2 backends, restart after each of {rounds} rounds");
    println!("  submissions attempted      {submissions}");
    println!("  rejected                   {}", sum(|p| p.rejected));
    println!("  requests lost              {}", sum(|p| p.lost_requests));
    println!("  replies lost               {lost_replies}");
    println!("  lookups failed             {}", sum(|p| p.failed_lookups));
    println!("  jobs started               {started}");
    println!("  duplicate jobs             {}", started - distinct.len());
    println!("  duplicates if blindly resubmitted: at least {lost_replies}");
    Ok(())
}

/// Library overhead with a file journal, excluding any provider time.
#[cfg(all(feature = "storage", unix))]
fn overhead_trial() -> TrialResult {
    use std::time::Instant;

    fn report(name: &str, mut samples: Vec<f64>) {
        samples.sort_by(f64::total_cmp);
        let at = |percent: usize| samples[(samples.len() - 1) * percent / 100];
        println!(
            "  {name:<38} n={:<4} p50 {:>8.1} µs  p95 {:>8.1} µs  max {:>8.1} µs",
            samples.len(),
            at(50),
            at(95),
            at(100)
        );
    }

    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let external = ExternalCoordinator::open(
        tokeiflow::FileJournal::open(&root)?,
        |_: &ExternalProposal, _: &Approval| Ok(()),
    )?;
    let sim = Sim {
        reliable: true,
        ..Sim::default()
    };
    external.register_backend("sim", Arc::new(sim.clone()))?;
    let coord = coordinator()?;
    let micros = |start: Instant| start.elapsed().as_secs_f64() * 1e6;

    let mut plan = Vec::new();
    for _ in 0..100 {
        let start = Instant::now();
        external.propose(&coord, "batch_0", "sim", ProposalOptions::default())?;
        plan.push(micros(start));
    }
    let mut dispatch = Vec::new();
    for index in 0..SEGMENTS {
        let proposal = external.propose(
            &coord,
            format!("segment_{index}"),
            "sim",
            ProposalOptions::default(),
        )?;
        let approval = proposal.approve("trial");
        let start = Instant::now();
        external.dispatch(&coord, &approval)?;
        dispatch.push(micros(start));
    }
    let start = Instant::now();
    external.reconcile(&coord);
    let idle = micros(start);
    sim.finish_all();
    let start = Instant::now();
    external.reconcile(&coord);
    let deliver = micros(start);
    println!("Overhead with a file journal growing to {SEGMENTS} records");
    report("propose 30 items", plan);
    report("dispatch 1 item (2 journal commits)", dispatch);
    println!("  reconcile {SEGMENTS} running jobs   {:.2} ms", idle / 1e3);
    println!(
        "  publish {SEGMENTS} results          {:.2} ms",
        deliver / 1e3
    );
    coord.shutdown();
    Ok(())
}

fn main() -> TrialResult {
    fault_trial()?;
    #[cfg(all(feature = "storage", unix))]
    overhead_trial()?;
    Ok(())
}
