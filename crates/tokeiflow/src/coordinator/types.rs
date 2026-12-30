//! Public freshness, work status, provisional provenance, event, request, and
//! clean-verification types for the interactive [`super::Coordinator`].

use std::collections::BTreeMap;

use crate::explain::{BlockReason, ForceMode, PrunedEdge, ReuseSource};
use crate::id::{
    ArtifactId, AttemptId, ComputationKey, EquivalenceDigest, Generation, NodeId, PortName,
    Revision, SessionEpoch, TargetId,
};
use crate::input::FailureInfo;
use crate::policy::ReadMode;
use crate::value::{FlowValue, ValueEnvelope};

/// Result freshness classification, strictly independent of [`WorkStatus`] (RFC 0001 §5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Freshness {
    /// Every reachable input and dependency matches the current authoritative snapshot.
    Current,
    /// Marked provisional preview computed using compatible prior evidence for one or more
    /// pending/failed inputs alongside current values for all other inputs. Never eligible
    /// for strict exports.
    Provisional,
    /// No current result (and no eligible provisional preview for this read mode) is available.
    Unavailable,
}

/// Execution lifecycle status for a target, independent of [`Freshness`] (RFC 0001 §5).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum WorkStatus {
    /// No execution is currently active or pending for this target.
    Idle,
    /// Waiting in the bounded admission queue for an available host worker slot.
    Queued {
        /// Attempt queued for execution.
        attempt_id: AttemptId,
    },
    /// Waiting for the configured debounce quiet window to elapse before dispatching.
    Debouncing {
        /// Remaining quiet duration in milliseconds at snapshot time.
        remaining_ms: u64,
    },
    /// Actively executing on a host worker.
    Running {
        /// Running attempt identifier.
        attempt_id: AttemptId,
        /// Latest bounded progress fraction (`0.0..=1.0`), if reported.
        progress: Option<f32>,
        /// Latest safe progress label, if reported.
        progress_message: Option<String>,
    },
    /// Waiting on one or more upstream nodes that are pending, queued, or running.
    PendingUpstream {
        /// Upstream nodes currently awaited.
        waiting_on: Vec<NodeId>,
    },
    /// Latest requested work completed cleanly.
    Completed,
    /// Latest attempt was cancelled or superseded before publishing.
    Cancelled,
    /// Latest update failed (preserved until relevant inputs change or caller retries).
    Failed(FailureInfo),
    /// Cannot proceed due to missing, unavailable, failed, or conflicted evidence.
    Blocked(Vec<BlockReason>),
}

/// How a strict consumer currently observes this target (included in [`ProvisionalInfo`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum StrictReadStatus {
    /// Strict consumer already has a validated current result.
    Current,
    /// Strict consumer is pending upstream or target execution.
    Pending,
    /// Strict consumer sees a failure.
    Failed,
    /// Strict consumer is blocked by missing or conflicted evidence.
    Blocked,
    /// Strict consumer has not yet requested or triggered manual work.
    Idle,
}

/// Why a provisional preview substituted prior validated evidence for an input port.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ProvisionalReason {
    /// Upstream input node is marked `InputState::Unavailable(Pending)`.
    UpstreamPending,
    /// Upstream computation node is currently queued, debouncing, or running.
    UpstreamRunning,
    /// Upstream input or computation failed; preview coexists alongside the visible failure.
    UpstreamFailed,
}

/// Actual input identity actually consumed when producing a provisional preview (RFC 0001 §2).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ActualInputRef {
    /// Bound port name on the target computation.
    pub port: PortName,
    /// Upstream node supplying this port (`None` if statically absent).
    pub upstream: Option<NodeId>,
    /// Exact artifact identity actually used (`None` if intentionally absent).
    pub artifact_id: Option<ArtifactId>,
    /// True if this port used older compatible evidence instead of the desired current state.
    pub is_provisional: bool,
    /// Snapshot revision when this value was last validated.
    pub source_revision: Option<Revision>,
}

/// Desired input that a provisional preview is waiting on before a strict result can publish.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DesiredInput {
    /// Affected port name.
    pub port: PortName,
    /// Upstream node whose new value is desired.
    pub upstream: NodeId,
    /// Opaque desired state descriptor (e.g., `"P8"`), if declared.
    pub desired: Option<String>,
    /// Why this desired input is not yet current.
    pub reason: ProvisionalReason,
    /// Underlying failure when `reason == ProvisionalReason::UpstreamFailed`.
    pub failure: Option<FailureInfo>,
}

/// Structured provenance and explanation accompanying a [`Freshness::Provisional`] read (RFC 0001 §2).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProvisionalInfo {
    /// Exact actual inputs used to compute or reuse this preview (including any current edits).
    pub actual_inputs: BTreeMap<PortName, ActualInputRef>,
    /// Desired upstream states awaited before a strict current result can publish.
    pub desired_inputs: Vec<DesiredInput>,
    /// Oldest snapshot revision among the substituted provisional inputs.
    pub source_revision: Revision,
    /// Revision age (`current_snapshot_revision - source_revision`).
    pub age_revisions: u64,
    /// True if this preview was served directly from the bounded preview cache.
    pub reused_preview: bool,
    /// Primary reason the result is provisional.
    pub reason: ProvisionalReason,
    /// How a strict consumer concurrently sees this same target.
    pub strict_status: StrictReadStatus,
}

/// Serializable metadata view of a [`TargetSnapshot`] (omits raw value payload).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TargetSnapshotMetadata {
    /// Logical target identifier.
    pub target: TargetId,
    /// Read mode requested by the consumer.
    pub read_mode: ReadMode,
    /// Freshness classification (`Current`, `Provisional`, or `Unavailable`).
    pub freshness: Freshness,
    /// Independent execution lifecycle status.
    pub work_status: WorkStatus,
    /// Coordinator session epoch.
    pub session_epoch: SessionEpoch,
    /// Target request generation (advances even on undo).
    pub generation: Generation,
    /// Input snapshot revision reflected by this observation.
    pub snapshot_revision: Revision,
    /// Exact artifact identity of `value`, if present.
    pub artifact_id: Option<ArtifactId>,
    /// Effective equivalence digest of `value`, if present.
    pub equivalence_digest: Option<EquivalenceDigest>,
    /// Semantic (or provisional) computation key, if applicable.
    pub computation_key: Option<ComputationKey>,
    /// Execution attempt that produced this result, if applicable.
    pub attempt_id: Option<AttemptId>,
    /// Structured provisional provenance when `freshness == Freshness::Provisional`.
    pub provisional: Option<ProvisionalInfo>,
    /// Underlying failure (remains visible even when a provisional preview is served).
    pub failure: Option<FailureInfo>,
    /// Structured blocking reasons when blocked.
    pub block_reasons: Vec<BlockReason>,
    /// True if satisfied by reuse without running the target algorithm.
    pub reused: bool,
    /// Where a reused current result originated.
    pub reuse_source: Option<ReuseSource>,
    /// Incoming edges where change propagation stopped due to equivalent upstream output.
    pub pruned_edges: Vec<PrunedEdge>,
}

/// Point-in-time snapshot of a target combining value, freshness, work status,
/// provisional provenance, and any underlying failure (RFC 0001 §5).
#[derive(Clone, Debug)]
pub struct TargetSnapshot {
    /// Logical target identifier.
    pub target: TargetId,
    /// Read mode requested by the consumer.
    pub read_mode: ReadMode,
    /// Freshness classification (`Current`, `Provisional`, or `Unavailable`).
    pub freshness: Freshness,
    /// Independent execution lifecycle status.
    pub work_status: WorkStatus,
    /// Coordinator session epoch.
    pub session_epoch: SessionEpoch,
    /// Target request generation (advances even on undo).
    pub generation: Generation,
    /// Input snapshot revision reflected by this snapshot.
    pub snapshot_revision: Revision,
    /// Immutable output value (`Some` for `Current`, or `Provisional` in `Preview` mode;
    /// always `None` in `Strict` mode when not `Current`).
    pub value: Option<ValueEnvelope>,
    /// Exact artifact identity of `value`, if present.
    pub artifact_id: Option<ArtifactId>,
    /// Effective equivalence digest of `value`, if present.
    pub equivalence_digest: Option<EquivalenceDigest>,
    /// Semantic (or provisional) computation key, if applicable.
    pub computation_key: Option<ComputationKey>,
    /// Attempt that produced `value`, if applicable.
    pub attempt_id: Option<AttemptId>,
    /// Structured provisional metadata when `freshness == Freshness::Provisional`.
    pub provisional: Option<ProvisionalInfo>,
    /// Visible failure information (coexists with `Provisional` previews when allowed).
    pub failure: Option<FailureInfo>,
    /// Structured blocking reasons, if blocked.
    pub block_reasons: Vec<BlockReason>,
    /// True if satisfied from cache/preview cache without executing.
    pub reused: bool,
    /// Where a reused current result came from.
    pub reuse_source: Option<ReuseSource>,
    /// Pruned incoming edges observed on the latest transition.
    pub pruned_edges: Vec<PrunedEdge>,
}

impl TargetSnapshot {
    /// Returns `true` when `freshness == Freshness::Current`.
    pub const fn is_current(&self) -> bool {
        matches!(self.freshness, Freshness::Current)
    }

    /// Returns `true` when `freshness == Freshness::Provisional`.
    pub const fn is_provisional(&self) -> bool {
        matches!(self.freshness, Freshness::Provisional)
    }

    /// Downcast the snapshot's [`ValueEnvelope`] to a typed Rust [`FlowValue`], if present.
    pub fn value_as<T: FlowValue>(&self) -> Option<&T> {
        self.value.as_ref()?.downcast_ref::<T>()
    }

    /// Extract serializable metadata without exposing raw value bytes.
    pub fn metadata(&self) -> TargetSnapshotMetadata {
        TargetSnapshotMetadata {
            target: self.target.clone(),
            read_mode: self.read_mode,
            freshness: self.freshness,
            work_status: self.work_status.clone(),
            session_epoch: self.session_epoch,
            generation: self.generation,
            snapshot_revision: self.snapshot_revision,
            artifact_id: self.artifact_id,
            equivalence_digest: self.equivalence_digest,
            computation_key: self.computation_key,
            attempt_id: self.attempt_id,
            provisional: self.provisional.clone(),
            failure: self.failure.clone(),
            block_reasons: self.block_reasons.clone(),
            reused: self.reused,
            reuse_source: self.reuse_source.clone(),
            pruned_edges: self.pruned_edges.clone(),
        }
    }
}

/// Event kind delivered to reactive [`super::Subscription`] consumers.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum EventKind {
    /// Target state changed (e.g., invalidated by an input edit or policy transition).
    StateChanged {
        /// New freshness status.
        freshness: Freshness,
        /// New work status.
        work_status: WorkStatus,
        /// Current artifact identity, if any.
        artifact_id: Option<ArtifactId>,
    },
    /// A worker attempt was admitted/started.
    WorkStarted {
        /// Attempt identifier.
        attempt_id: AttemptId,
        /// Semantic or provisional key.
        computation_key: ComputationKey,
        /// Whether this attempt computes a provisional preview.
        is_provisional: bool,
    },
    /// Bounded progress notification emitted by an active worker.
    Progress {
        /// Running attempt identifier.
        attempt_id: AttemptId,
        /// Bounded fraction in `0.0..=1.0`.
        fraction: f32,
        /// Optional safe progress label.
        message: Option<String>,
    },
    /// A validated current or provisional result became visible.
    ResultPublished {
        /// Producing attempt identifier (or `None` when reused directly from input/cache).
        attempt_id: Option<AttemptId>,
        /// Computation or provisional key, if applicable.
        computation_key: Option<ComputationKey>,
        /// Exact output artifact identity.
        artifact_id: ArtifactId,
        /// Freshness (`Current` or `Provisional`).
        freshness: Freshness,
        /// True if served from catalog or preview cache.
        reused: bool,
    },
    /// An attempt failed (showing whether bounded auto-retry will run).
    WorkFailed {
        /// Failed attempt identifier.
        attempt_id: AttemptId,
        /// Key of the failed attempt.
        computation_key: ComputationKey,
        /// Failure details.
        failure: FailureInfo,
        /// True if an automatic retry will be scheduled.
        will_retry: bool,
    },
    /// An attempt was explicitly cancelled.
    WorkCancelled {
        /// Cancelled attempt identifier.
        attempt_id: AttemptId,
        /// Key of the cancelled attempt.
        computation_key: ComputationKey,
    },
    /// An attempt was superseded by a newer generation and cannot publish as current.
    WorkSuperseded {
        /// Superseded attempt identifier.
        attempt_id: AttemptId,
        /// Attempt's original generation.
        old_generation: Generation,
        /// Target's newer generation.
        new_generation: Generation,
        /// True if validated output may still be retained in catalog for future reuse.
        retained_for_reuse: bool,
    },
    /// Bounded admission queue was full and rejected new work.
    QueueSaturated {
        /// Configured queue limit.
        capacity: usize,
        /// Number of currently queued items.
        queued: usize,
    },
    /// Subscriber event buffer overflowed; query [`super::Subscription::snapshot`] to recover state.
    EventsLagged {
        /// Number of dropped older events.
        dropped: u64,
    },
}

/// Ordered notification emitted to a reactive [`super::Subscription`].
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CoordinatorEvent {
    /// Monotonic per-coordinator event sequence number.
    pub sequence: u64,
    /// Affected logical target.
    pub target: TargetId,
    /// Target generation when this event was emitted.
    pub generation: Generation,
    /// Coordinator session epoch.
    pub session_epoch: SessionEpoch,
    /// Event payload.
    pub kind: EventKind,
}

/// Options controlling one-shot synchronous or asynchronous coordinator requests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RequestOptions {
    /// Strict versus interactive preview read mode.
    pub mode: ReadMode,
    /// Optional forced recomputation scope.
    pub force: ForceMode,
    /// Explicitly authorize triggering `ExecutionPolicy::Manual` targets on this request.
    pub trigger_manual: bool,
}

impl RequestOptions {
    /// Strict incremental request.
    pub const fn strict() -> Self {
        Self {
            mode: ReadMode::Strict,
            force: ForceMode::None,
            trigger_manual: false,
        }
    }

    /// Preview incremental request.
    pub const fn preview() -> Self {
        Self {
            mode: ReadMode::Preview,
            force: ForceMode::None,
            trigger_manual: false,
        }
    }

    /// Override the [`ForceMode`].
    pub const fn force(mut self, force: ForceMode) -> Self {
        self.force = force;
        self
    }

    /// Explicitly authorize launching `ExecutionPolicy::Manual` work.
    pub const fn trigger_manual(mut self, allow: bool) -> Self {
        self.trigger_manual = allow;
        self
    }
}

/// Outcome of verifying a target against an independent clean-run evaluation
/// WITHOUT mutating or overwriting existing catalog or binding evidence (RFC 0001 §6, Q34).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CleanVerification {
    /// Logical target verified.
    pub target: TargetId,
    /// Snapshot revision evaluated.
    pub snapshot_revision: Revision,
    /// Whether the coordinator's current validated binding matches the clean evaluation.
    pub matches: bool,
    /// Exact artifact identity of the coordinator's current binding, if present.
    pub current_artifact: Option<ArtifactId>,
    /// Exact artifact identity produced by the clean-run evaluation, if available.
    pub clean_artifact: Option<ArtifactId>,
    /// Clean evaluation outcome (`"available"`, `"blocked"`, or `"failed"`).
    pub clean_outcome: String,
    /// Actionable explanation when `matches == false`.
    pub mismatch_detail: Option<String>,
}
