use std::collections::HashMap;

use super::{Context, Dependency, Observation, Profile, Request, Sample, TemporalError, Timeline};
use crate::ArtifactId;

/// Capabilities verified by the host for this profile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Worker {
    /// Can compute any missing subset and assemble validated observations.
    Sparse,
    /// Can assemble complete coverage or rerun the entire segment.
    WholeWithAssembly,
    /// Can only produce a complete new result.
    Whole,
    /// Can assemble complete coverage without inference.
    AssemblyOnly,
    /// Neither inference nor assembly is available.
    Unavailable,
}

/// Execution decision. Only `Sparse` and `Whole` submit frames to inference.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub enum Action {
    /// Read one complete compatible original.
    ReadExact(ArtifactId),
    /// Assemble existing observations in request order.
    Assemble,
    /// Compute the gaps, then assemble.
    Sparse,
    /// Replace the whole result with fresh observations.
    Whole,
    /// No compatible path is available.
    Blocked,
}

/// One selected source per covered frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Reuse {
    /// Source artifact.
    pub artifact: ArtifactId,
    /// Processed sample from that source.
    pub sample: Sample,
}

/// Stable reason for a logical miss.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub enum MissReason {
    /// No evidence for this frame on the requested timeline.
    Absent,
    /// Available evidence depends on different context.
    IncompatibleContext,
    /// Compatible observations disagree.
    Conflict,
    /// Another observation invalidated this indivisible result.
    DisputedSegment,
}

/// A required observation without a trustworthy source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Miss {
    /// Absolute presentation frame.
    pub frame: u32,
    /// Explanation of the gap.
    pub reason: MissReason,
}

/// Logical coverage and actual work in absolute frame order.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct Decision {
    /// Complete required set.
    pub required: Vec<u32>,
    /// Logically reusable observations, even if the worker needs a full rerun.
    pub reused: Vec<Reuse>,
    /// Complement of reusable observations.
    pub missing: Vec<Miss>,
    /// Worker-aware execution choice.
    pub action: Action,
    /// Actual inference submissions. Empty for blocked, read and assembly plans.
    pub work: Vec<u32>,
}

/// Immutable proposal retaining the inputs to recheck before dispatch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    request: Request,
    worker: Worker,
    decision: Decision,
}

impl Plan {
    /// Inspect logical coverage and work without launching anything.
    pub fn decision(&self) -> &Decision {
        &self.decision
    }

    /// Original request, including the mapping for locating worker inputs.
    pub fn request(&self) -> &Request {
        &self.request
    }
}

#[derive(Debug)]
struct Manifest {
    request: Request,
    frames: Vec<u32>,
    complete: bool,
}

#[derive(Debug)]
struct Record {
    artifact: ArtifactId,
    position: usize,
    observation: Observation,
}

type Frames = HashMap<u32, Vec<Record>>;

/// An in-memory index for one trusted, versioned profile. Keep manifests
/// synchronized with host availability using [remove](Self::remove).
#[derive(Debug)]
pub struct TemporalIndex {
    profile: Profile,
    dependency: Dependency,
    manifests: HashMap<ArtifactId, Manifest>,
    timelines: HashMap<Timeline, Frames>,
}

impl TemporalIndex {
    /// Register a trusted contract. Requests cannot override it.
    pub fn new(profile: Profile, dependency: Dependency) -> Result<Self, TemporalError> {
        profile.validate()?;
        Ok(Self {
            profile,
            dependency,
            manifests: HashMap::new(),
            timelines: HashMap::new(),
        })
    }

    fn indivisible(&self) -> bool {
        matches!(self.dependency, Dependency::Segment | Dependency::Stateful)
    }

    /// Index a host-verified immutable manifest. Check every sample before
    /// changing the index. Indivisible results must cover the original request.
    pub fn insert(
        &mut self,
        artifact: ArtifactId,
        request: Request,
        mut samples: Vec<Sample>,
    ) -> Result<(), TemporalError> {
        if self.manifests.contains_key(&artifact) {
            return Err(TemporalError::DuplicateArtifact);
        }
        let required = request.validate(&self.profile, self.dependency)?;
        let complete = samples.len() == required.len();
        if samples.is_empty() || samples.len() > required.len() || (self.indivisible() && !complete)
        {
            return Err(TemporalError::InvalidSamples);
        }
        samples.sort_unstable_by_key(|sample| sample.frame);
        if samples
            .windows(2)
            .any(|pair| pair[0].frame == pair[1].frame)
        {
            return Err(TemporalError::InvalidSamples);
        }
        let positions = samples
            .iter()
            .map(|s| {
                required
                    .binary_search(&s.frame)
                    .map_err(|_| TemporalError::InvalidSamples)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let timeline = self.timelines.entry(request.timeline.clone()).or_default();
        let mut frames = Vec::with_capacity(samples.len());
        for (sample, position) in samples.into_iter().zip(positions) {
            frames.push(sample.frame);
            timeline.entry(sample.frame).or_default().push(Record {
                artifact,
                position,
                observation: sample.observation,
            });
        }
        self.manifests.insert(
            artifact,
            Manifest {
                request,
                frames,
                complete,
            },
        );
        Ok(())
    }

    /// Forget an unavailable source, including its frame records.
    pub fn remove(&mut self, artifact: ArtifactId) -> bool {
        let Some(manifest) = self.manifests.remove(&artifact) else {
            return false;
        };
        let key = &manifest.request.timeline;
        if let Some(timeline) = self.timelines.get_mut(key) {
            for frame in manifest.frames {
                if let Some(records) = timeline.get_mut(&frame) {
                    records.retain(|r| r.artifact != artifact);
                    if records.is_empty() {
                        timeline.remove(&frame);
                    }
                }
            }
            if timeline.is_empty() {
                self.timelines.remove(key);
            }
        }
        true
    }

    fn compatible(&self, record: &Record, request: &Request, position: usize) -> bool {
        let source = &self.manifests[&record.artifact].request;
        if self.indivisible() && source.sampling != request.sampling {
            return false;
        }
        match (&source.context, &request.context) {
            (Context::Window(a), Context::Window(b)) => a[record.position] == b[position],
            (a, b) => a == b,
        }
    }

    fn resolve(
        &self,
        records: &[Record],
        request: &Request,
        position: usize,
        frame: u32,
        exact: Option<ArtifactId>,
    ) -> Result<Reuse, MissReason> {
        let mut selected: Option<Reuse> = None;
        let rank = |id| (Some(id) != exact, id);
        for record in records {
            if !self.compatible(record, request, position) {
                continue;
            }
            if let Some(prior) = selected {
                if prior.sample.observation != record.observation {
                    return Err(MissReason::Conflict);
                }
                if rank(prior.artifact) <= rank(record.artifact) {
                    continue;
                }
            }
            selected = Some(Reuse {
                artifact: record.artifact,
                sample: Sample {
                    frame,
                    observation: record.observation,
                },
            });
        }
        selected.ok_or(if records.is_empty() {
            MissReason::Absent
        } else {
            MissReason::IncompatibleContext
        })
    }

    /// Resolve the entire logical partition before considering worker capabilities.
    pub fn plan(&self, request: &Request, worker: Worker) -> Result<Plan, TemporalError> {
        let required = request.validate(&self.profile, self.dependency)?;
        let timeline = self.timelines.get(&request.timeline);
        let records = |frame| {
            timeline
                .and_then(|t| t.get(&frame))
                .map_or(&[][..], Vec::as_slice)
        };
        // Every complete exact result contains the first endpoint. Compare
        // whole window sequences only here, then resolve conflicts per frame.
        let exact = records(request.sampling.start)
            .iter()
            .filter_map(|record| {
                let source = &self.manifests[&record.artifact];
                (source.complete
                    && source.request.sampling == request.sampling
                    && source.request.context == request.context)
                    .then_some(record.artifact)
            })
            .min();
        let mut reused = Vec::new();
        let mut missing = Vec::new();
        let coverage = partition(&required, |position, frame| {
            self.resolve(records(frame), request, position, frame, exact)
        });
        for result in coverage {
            match result {
                Ok(hit) => reused.push(hit),
                Err(miss) => missing.push(miss),
            }
        }
        if self.indivisible() && !missing.is_empty() && !reused.is_empty() {
            missing.extend(reused.drain(..).map(|hit| Miss {
                frame: hit.sample.frame,
                reason: MissReason::DisputedSegment,
            }));
            missing.sort_unstable_by_key(|miss| miss.frame);
        }
        let action = choose_action(worker, exact, missing.is_empty(), self.indivisible());
        let work = match action {
            Action::Whole => required.clone(),
            Action::Sparse => missing.iter().map(|m| m.frame).collect(),
            _ => Vec::new(),
        };
        Ok(Plan {
            request: request.clone(),
            worker,
            decision: Decision {
                required,
                reused,
                missing,
                action,
                work,
            },
        })
    }

    /// Call with current capabilities after refreshing source availability.
    /// A changed proposal requires replanning and any applicable new approval.
    pub fn recheck(&self, plan: &Plan, worker: Worker) -> Result<(), TemporalError> {
        if worker != plan.worker || self.plan(&plan.request, worker)? != *plan {
            return Err(TemporalError::StalePlan);
        }
        if plan.decision.action == Action::Blocked {
            return Err(TemporalError::Blocked);
        }
        Ok(())
    }

    /// Revalidate a proposal and assemble a complete, ordered manifest.
    /// The worker must supply exactly the requested fresh observations.
    /// The host verifies actual bytes against digests and owns publication.
    pub fn assemble(
        &self,
        plan: &Plan,
        worker: Worker,
        mut fresh: Vec<Sample>,
    ) -> Result<Vec<Sample>, TemporalError> {
        self.recheck(plan, worker)?;
        let d = plan.decision();
        if fresh.len() != d.work.len() {
            return Err(TemporalError::InvalidSamples);
        }
        fresh.sort_unstable_by_key(|s| s.frame);
        if fresh.iter().map(|s| s.frame).ne(d.work.iter().copied()) {
            return Err(TemporalError::InvalidSamples);
        }
        if d.action != Action::Whole {
            fresh.extend(d.reused.iter().map(|r| r.sample));
            fresh.sort_unstable_by_key(|s| s.frame);
        }
        Ok(fresh)
    }
}

fn choose_action(
    worker: Worker,
    exact: Option<ArtifactId>,
    covered: bool,
    indivisible: bool,
) -> Action {
    if covered {
        if let Some(id) = exact {
            return Action::ReadExact(id);
        }
        if matches!(
            worker,
            Worker::Sparse | Worker::WholeWithAssembly | Worker::AssemblyOnly
        ) {
            return Action::Assemble;
        }
    }
    match worker {
        Worker::Sparse if !indivisible => Action::Sparse,
        Worker::Sparse | Worker::Whole | Worker::WholeWithAssembly => Action::Whole,
        Worker::Unavailable | Worker::AssemblyOnly => Action::Blocked,
    }
}

fn partition(
    required: &[u32],
    resolve: impl Fn(usize, u32) -> Result<Reuse, MissReason>,
) -> impl Iterator<Item = Result<Reuse, Miss>> {
    required.iter().enumerate().map(move |(position, &frame)| {
        resolve(position, frame).map_err(|reason| Miss { frame, reason })
    })
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(9)]
fn temporal_coverage_partition() {
    let available: u8 = kani::any();
    let coverage = partition(&[0, 1, 2, 3, 4, 5, 6, 7], |position, frame| {
        if available & (1 << position) != 0 {
            Ok(Reuse {
                artifact: ArtifactId::from_digest(crate::Digest::from_bytes([0; 32])),
                sample: Sample {
                    frame,
                    observation: Observation::Empty,
                },
            })
        } else {
            Err(MissReason::Absent)
        }
    });
    let (mut hits, mut misses) = (0_u8, 0_u8);
    for result in coverage {
        match result {
            Ok(hit) => hits |= 1 << hit.sample.frame,
            Err(miss) => misses |= 1 << miss.frame,
        }
    }
    assert!(hits == available && misses == !available);
}
