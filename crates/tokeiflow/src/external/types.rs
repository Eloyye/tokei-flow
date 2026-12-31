//! Public vocabulary for external work: estimates, proposals, approvals, provider replies.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

use crate::catalog::DependencyEvidence;
use crate::computation::{Invocation, Parameters, ResolvedPortValue, Scope};
use crate::decision::ObligationPhase;
use crate::error::{CoordinatorError, IdentityError};
use crate::id::{
    ArtifactId, BackendId, ComputationKey, ComputationKind, ExecutionProfile, PortName, ProposalId,
    RemoteJobId, Revision, SemanticVersion, SubmissionId, TargetId, WorkspaceId,
    validate_identifier,
};
use crate::input::FailureInfo;
use crate::policy::SupersessionPolicy;
use crate::value::{CanonicalEncoder, ValueEnvelope, ValueSchema};

use crate::decision::DispatchAuthDecision;

/// Longest failure code kept in the journal.
const MAX_CODE_BYTES: usize = 128;
/// Longest approval reference kept in the journal.
const MAX_REFERENCE_BYTES: usize = 512;
/// Most named resource estimates accepted for one item.
const MAX_RESOURCES: usize = 64;

/// Exact computation handed to a backend. Everything needed to run it is present.
#[derive(Clone, Debug)]
pub struct ExternalWork {
    /// Logical result being computed.
    pub target: TargetId,
    /// Registered computation kind.
    pub computation: ComputationKind,
    /// Semantic algorithm version.
    pub version: SemanticVersion,
    /// Rules the backend must satisfy.
    pub profile: ExecutionProfile,
    /// Semantic identity of the work.
    pub computation_key: ComputationKey,
    /// Declared semantic scope.
    pub scope: Scope,
    /// Node parameters.
    pub parameters: Parameters,
    /// Resolved input values.
    pub inputs: BTreeMap<PortName, ResolvedPortValue>,
    /// Schema the result must have.
    pub output_schema: ValueSchema,
}

impl ExternalWork {
    /// Typed view of the inputs and parameters, as a local computation would receive them.
    pub fn invocation(&self) -> Invocation<'_> {
        Invocation::new(&self.target, &self.scope, &self.parameters, &self.inputs)
    }
}

/// Expected charge in a currency, in millionths of its main unit.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CostEstimate {
    /// Currency or credit unit, such as `USD`.
    pub currency: String,
    /// Amount in millionths, so `1_500_000` is 1.5.
    pub micros: u64,
}

/// Expected use of external resources. A missing value is unknown, never zero.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ResourceEstimate {
    /// Expected running time in milliseconds.
    pub wall_time_ms: Option<u64>,
    /// Bytes to upload and download.
    pub transfer_bytes: Option<u64>,
    /// Named quantities, such as `gpu_seconds`.
    pub resources: BTreeMap<String, u64>,
    /// Expected charge.
    pub cost: Option<CostEstimate>,
}

impl ResourceEstimate {
    fn validate(&self) -> Result<(), IdentityError> {
        if let Some(cost) = &self.cost {
            validate_identifier("currency", &cost.currency)?;
        }
        for name in self.resources.keys() {
            validate_identifier("resource", name)?;
        }
        if self.resources.len() > MAX_RESOURCES {
            return Err(IdentityError::InvalidIdentifier {
                kind: "resource".to_owned(),
                value: self.resources.len().to_string(),
                reason: format!("an estimate may name at most {MAX_RESOURCES} resources"),
            });
        }
        Ok(())
    }

    /// Validate an estimate supplied by a backend.
    pub(super) fn checked(self) -> Result<Self, IdentityError> {
        self.validate()?;
        Ok(self)
    }

    /// Add estimates. A total is stated only when every item states it and it can be added.
    pub(super) fn total(items: &[&Self]) -> Self {
        let sum = |value: &dyn Fn(&Self) -> Option<u64>| {
            items
                .iter()
                .try_fold(0u64, |acc, item| acc.checked_add(value(item)?))
        };
        let names: BTreeSet<&String> = items.iter().flat_map(|e| e.resources.keys()).collect();
        let currency = items
            .iter()
            .find_map(|e| e.cost.as_ref())
            .map(|c| &c.currency);
        Self {
            wall_time_ms: sum(&|e| e.wall_time_ms),
            transfer_bytes: sum(&|e| e.transfer_bytes),
            resources: names
                .into_iter()
                .filter_map(|name| Some((name.clone(), sum(&|e| e.resources.get(name).copied())?)))
                .collect(),
            cost: currency.and_then(|currency| {
                let micros = sum(&|e| {
                    let cost = e.cost.as_ref().filter(|c| &c.currency == currency)?;
                    Some(cost.micros)
                })?;
                Some(CostEstimate {
                    currency: currency.clone(),
                    micros,
                })
            }),
        }
    }

    fn encode_into(&self, enc: &mut CanonicalEncoder) {
        for value in [self.wall_time_ms, self.transfer_bytes] {
            enc.write_option_tag(value.is_some());
            if let Some(value) = value {
                enc.write_u64(value);
            }
        }
        enc.write_map_header(self.resources.len());
        for (name, amount) in &self.resources {
            enc.write_str(name);
            enc.write_u64(*amount);
        }
        enc.write_option_tag(self.cost.is_some());
        if let Some(cost) = &self.cost {
            enc.write_str(&cost.currency);
            enc.write_u64(cost.micros);
        }
    }
}

/// What a backend can do, and under which terms.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackendCapabilities {
    /// Identity of the current terms. It must change whenever price, limits, model weights or
    /// behavior change, because approvals are bound to it.
    pub revision: String,
    /// Profiles this backend satisfies. Offering the same profile as another backend declares
    /// that their results are interchangeable.
    pub profiles: BTreeSet<ExecutionProfile>,
}

/// Provider's reply to a submission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubmitReply {
    /// The job was accepted under this identifier.
    Accepted(RemoteJobId),
    /// The provider definitively refused. No job exists and none will appear.
    Rejected(FailureInfo),
    /// The outcome is unknown, for example after a timeout. The submission stays open.
    Uncertain,
}

/// State of a job the provider holds.
#[derive(Clone, Debug)]
pub enum JobState {
    /// Queued or running.
    Running,
    /// Finished with a result. The provider must return identical content on later lookups.
    Succeeded(ValueEnvelope),
    /// Finished with a failure.
    Failed(FailureInfo),
    /// Cancelled.
    Cancelled,
}

/// Provider's answer about one submission.
#[derive(Clone, Debug)]
pub enum JobLookup {
    /// The provider holds the job.
    Found {
        /// Provider identifier of the job.
        remote_id: RemoteJobId,
        /// Current state.
        state: JobState,
    },
    /// The provider definitively holds no such job and will not create one later. Return
    /// [`JobLookup::Unknown`] when a delayed submission could still appear.
    Absent,
    /// The state could not be determined.
    Unknown,
}

/// Provider's reply to a cancellation request. Only a later lookup confirms the outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelReply {
    /// The provider accepted the request.
    Accepted,
    /// The provider cannot cancel jobs. It runs to completion and the result is withheld.
    Unsupported,
    /// The outcome is unknown. The request is repeated on later reconciliation.
    Unknown,
}

/// Host-supplied connection to one external executor.
///
/// Methods are called without any TokeiFlow lock held and may block. The host owns credentials,
/// pricing, limits and retries at the transport level. A panic or lost connection during
/// `submit` leaves the submission uncertain, never forgotten.
pub trait ExternalBackend: fmt::Debug + Send + Sync + 'static {
    /// Report current terms and supported profiles.
    fn capabilities(&self) -> Result<BackendCapabilities, String>;

    /// Estimate one item without starting, uploading or reserving anything.
    fn estimate(&self, work: &ExternalWork) -> Result<ResourceEstimate, String>;

    /// Start one item. Pass [`SubmissionId::to_hex`] to the provider as its idempotency token,
    /// and store it with the job so [`ExternalBackend::lookup`] can find a job whose reply was
    /// lost. The `Display` form is shortened for diagnostics and must not be used for this.
    fn submit(&self, submission: SubmissionId, work: &ExternalWork) -> SubmitReply;

    /// Find a job. `remote_id` is `None` when no reply to the submission was ever recorded.
    fn lookup(&self, submission: SubmissionId, remote_id: Option<&RemoteJobId>) -> JobLookup;

    /// Ask the provider to stop a job. This can be repeated for the same job.
    fn cancel(&self, submission: SubmissionId, remote_id: &RemoteJobId) -> CancelReply;
}

/// Host policy consulted at every dispatch, after TokeiFlow's own checks pass.
///
/// This is where the host's budget, consent, credential and limit controls stay authoritative.
/// It is called without locks held. Returning an error refuses the dispatch.
pub trait DispatchAuthority: Send + Sync + 'static {
    /// Allow or refuse this exact proposal now.
    fn permit(&self, proposal: &ExternalProposal, approval: &Approval) -> Result<(), String>;
}

impl<F> DispatchAuthority for F
where
    F: Fn(&ExternalProposal, &Approval) -> Result<(), String> + Send + Sync + 'static,
{
    fn permit(&self, proposal: &ExternalProposal, approval: &Approval) -> Result<(), String> {
        self(proposal, approval)
    }
}

/// Choices bound into a proposal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProposalOptions {
    /// How long the proposal can be approved and dispatched.
    pub valid_for: Duration,
    /// Propose the target itself even when a verified result already exists.
    pub force: bool,
    /// What happens to a running job once nothing requires its result.
    pub supersession: SupersessionPolicy,
}

impl Default for ProposalOptions {
    /// Fifteen minutes, no forced repetition, and superseded jobs finish for reuse.
    fn default() -> Self {
        Self {
            valid_for: Duration::from_secs(15 * 60),
            force: false,
            supersession: SupersessionPolicy::CompleteForReuse,
        }
    }
}

impl ProposalOptions {
    /// Limit how long the proposal can be approved and dispatched.
    pub const fn valid_for(mut self, duration: Duration) -> Self {
        self.valid_for = duration;
        self
    }

    /// Propose the target again even when a verified result exists.
    pub const fn force(mut self, force: bool) -> Self {
        self.force = force;
        self
    }

    /// Choose what happens to a running job once nothing requires its result.
    pub const fn supersession(mut self, policy: SupersessionPolicy) -> Self {
        self.supersession = policy;
        self
    }
}

/// One submission a proposal would create.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProposalItem {
    /// Logical result being computed.
    pub target: TargetId,
    /// Registered computation kind.
    pub computation: ComputationKind,
    /// Semantic algorithm version.
    pub version: SemanticVersion,
    /// Rules the backend must satisfy.
    pub profile: ExecutionProfile,
    /// Semantic identity of the work.
    pub computation_key: ComputationKey,
    /// Expected resource use.
    pub estimate: ResourceEstimate,
}

/// Why a proposal leaves a node out.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ExclusionReason {
    /// A verified result already exists.
    VerifiedHit {
        /// Identity of the satisfied work.
        computation_key: ComputationKey,
        /// Existing result.
        artifact_id: ArtifactId,
    },
    /// Another item in the proposal produces the same result.
    SameWork {
        /// Target of that item.
        target: TargetId,
    },
    /// The same work was already submitted and is uncertain or running.
    ActiveObligation {
        /// Existing submission.
        submission: SubmissionId,
    },
    /// The provider already finished this work. Reconcile to collect it without paying again.
    ResultAvailable {
        /// Submission that holds the result.
        submission: SubmissionId,
    },
    /// The chosen backend does not offer the required profile.
    IncompatibleBackend {
        /// Required profile.
        profile: ExecutionProfile,
    },
    /// A local computation must finish before the dependent external work can be identified.
    LocalWorkRequired,
    /// Inputs are missing, failed, or wait for other work. Propose again once they are ready.
    InputsNotReady,
    /// Conflicting results exist for this work.
    Conflicted {
        /// Disputed key.
        computation_key: ComputationKey,
    },
}

/// One node left out of a proposal.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProposalExclusion {
    /// Excluded target.
    pub target: TargetId,
    /// Why it is excluded.
    pub reason: ExclusionReason,
}

/// Immutable description of external work a host may approve (A11).
///
/// Creating one uploads, reserves and starts nothing. It covers only work whose inputs are known
/// now; dependent external work needs its own proposal once these results arrive.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ExternalProposal {
    /// Identity an approval must name.
    pub proposal_id: ProposalId,
    /// Result the caller asked for.
    pub target: TargetId,
    /// Backend that would run the work. It is never switched silently.
    pub backend: BackendId,
    /// Backend terms the estimates are based on.
    pub backend_revision: String,
    /// Input revision inspected.
    pub snapshot_revision: Revision,
    /// Whether the target is repeated despite a verified result.
    pub force: bool,
    /// What happens to a running job once nothing requires its result.
    pub supersession: SupersessionPolicy,
    /// Work to submit, in dependency order.
    pub items: Vec<ProposalItem>,
    /// Combined estimate. A missing value means at least one item did not state it.
    pub total: ResourceEstimate,
    /// Related nodes left out, with reasons.
    pub excluded: Vec<ProposalExclusion>,
    /// When the proposal expires on the external coordinator's clock.
    pub expires_at: Duration,
}

impl ExternalProposal {
    /// Record the host's consent to exactly this proposal. `reference` identifies the decision
    /// in the host's own records and is journaled; do not put secrets in it.
    pub fn approve(&self, reference: impl Into<String>) -> Approval {
        Approval {
            proposal_id: self.proposal_id,
            workspace: self.target.workspace.clone(),
            backend: self.backend.clone(),
            expires_at: self.expires_at,
            reference: reference.into(),
        }
    }

    /// Bind every reviewed fact. `issue` makes each issued proposal unique, so an approval from
    /// another session, or for an earlier try, never matches.
    pub(super) fn identity(&self, nonce: &[u8; 32], issue: u64) -> ProposalId {
        let mut enc = CanonicalEncoder::new(crate::value::domains::PROPOSAL_ID);
        enc.write_bytes(nonce);
        enc.write_u64(issue);
        encode_target(&mut enc, &self.target);
        enc.write_str(self.backend.as_str());
        enc.write_str(&self.backend_revision);
        enc.write_u64(self.snapshot_revision.get());
        enc.write_bool(self.force);
        enc.write_bool(self.supersession == SupersessionPolicy::CompleteForReuse);
        enc.write_seq_header(self.items.len());
        for item in &self.items {
            encode_target(&mut enc, &item.target);
            enc.write_str(item.computation.as_str());
            enc.write_u32(item.version.major);
            enc.write_u32(item.version.minor);
            enc.write_u32(item.version.patch);
            enc.write_str(item.profile.as_str());
            enc.write_bytes(item.computation_key.as_bytes());
            item.estimate.encode_into(&mut enc);
        }
        enc.write_u64(u64::try_from(self.expires_at.as_millis()).unwrap_or(u64::MAX));
        ProposalId::from_digest(enc.finish())
    }

    /// Whether another proposal would show the host the same facts.
    pub(super) fn same_facts(&self, other: &Self) -> bool {
        self.target == other.target
            && self.backend == other.backend
            && self.backend_revision == other.backend_revision
            && self.snapshot_revision == other.snapshot_revision
            && self.force == other.force
            && self.supersession == other.supersession
            && self.items == other.items
            && self.excluded == other.excluded
    }
}

fn encode_target(enc: &mut CanonicalEncoder, target: &TargetId) {
    enc.write_str(target.workspace.as_str());
    enc.write_str(target.node.as_str());
    enc.write_str(target.selection.as_str());
}

/// Host consent to one proposal. It works once, in the session that issued the proposal.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Approval {
    /// Approved proposal.
    pub proposal_id: ProposalId,
    /// Workspace the approval applies to.
    pub workspace: WorkspaceId,
    /// Backend the approval applies to.
    pub backend: BackendId,
    /// When the consent expires on the external coordinator's clock.
    pub expires_at: Duration,
    /// Host reference for the decision. Journaled with each submission.
    pub reference: String,
}

impl Approval {
    /// Shorten the consent. It never outlives the proposal.
    pub fn expiring_at(mut self, at: Duration) -> Self {
        self.expires_at = self.expires_at.min(at);
        self
    }
}

/// Durable record of one submission. The journal owner keeps it until the host forgets it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct ObligationRecord {
    /// Identity assigned before the provider was contacted.
    pub submission: SubmissionId,
    /// Order in which submissions were committed.
    pub sequence: u64,
    /// Approved proposal that authorized it.
    pub proposal: ProposalId,
    /// Host reference for the approval.
    pub approval_reference: String,
    /// Logical result being computed.
    pub target: TargetId,
    /// Registered computation kind.
    pub computation: ComputationKind,
    /// Semantic algorithm version at submission.
    pub version: SemanticVersion,
    /// Execution profile at submission.
    pub profile: ExecutionProfile,
    /// Semantic identity of the work.
    pub computation_key: ComputationKey,
    /// Backend that received the submission.
    pub backend: BackendId,
    /// What happens to the job once nothing requires its result.
    pub supersession: SupersessionPolicy,
    /// Exact inputs, used to verify the result against the current graph.
    pub dependencies: BTreeMap<PortName, DependencyEvidence>,
    /// Current state.
    pub phase: ObligationPhase,
    /// Provider identifier, once confirmed.
    pub remote_id: Option<RemoteJobId>,
    /// Result identity, once the job succeeded.
    pub artifact: Option<ArtifactId>,
    /// Machine-readable reason for a failed or rejected job. Provider text is not journaled.
    pub failure_code: Option<String>,
    /// Whether the host gave up the result. This survives restarts.
    pub cancel_requested: bool,
}

impl ObligationRecord {
    /// Whether this record covers the same work in the same workspace.
    pub(super) fn covers(&self, workspace: &WorkspaceId, key: ComputationKey) -> bool {
        self.computation_key == key && &self.target.workspace == workspace
    }

    /// Whether a finished result can still be collected.
    pub(super) fn has_result(&self) -> bool {
        self.phase == ObligationPhase::Succeeded && !self.cancel_requested
    }

    /// Check a record read from a journal. Journals are external data (A14).
    pub(super) fn validate(&self) -> Result<(), String> {
        let identifiers = [
            ("approval_reference", self.approval_reference.as_str()),
            ("workspace", self.target.workspace.as_str()),
            ("node", self.target.node.as_str()),
            ("selection", self.target.selection.as_str()),
            ("computation_kind", self.computation.as_str()),
            ("execution_profile", self.profile.as_str()),
            ("backend", self.backend.as_str()),
        ];
        let optional = [
            (
                "remote_job",
                self.remote_id.as_ref().map(RemoteJobId::as_str),
            ),
            ("failure_code", self.failure_code.as_deref()),
        ];
        let ports = self.dependencies.keys().map(|p| ("port_name", p.as_str()));
        for (kind, value) in identifiers
            .into_iter()
            .chain(optional.into_iter().filter_map(|(k, v)| Some((k, v?))))
            .chain(ports)
        {
            validate_identifier(kind, value).map_err(|err| err.to_string())?;
        }
        if self.approval_reference.len() > MAX_REFERENCE_BYTES {
            return Err(format!(
                "approval_reference must not exceed {MAX_REFERENCE_BYTES} bytes"
            ));
        }
        if self
            .failure_code
            .as_deref()
            .is_some_and(|code| code.len() > MAX_CODE_BYTES)
        {
            return Err(format!(
                "failure_code must not exceed {MAX_CODE_BYTES} bytes"
            ));
        }
        let confirmed = matches!(
            self.phase,
            ObligationPhase::Active
                | ObligationPhase::Succeeded
                | ObligationPhase::Failed
                | ObligationPhase::Cancelled
                | ObligationPhase::Lost
        );
        if confirmed != self.remote_id.is_some() {
            return Err("remote identifier disagrees with the recorded phase".to_owned());
        }
        if self.phase == ObligationPhase::Succeeded && self.artifact.is_none() {
            return Err("succeeded submission has no result identity".to_owned());
        }
        if self.phase.is_open() && self.artifact.is_some() {
            return Err("unfinished submission has a result identity".to_owned());
        }
        Ok(())
    }
}

/// Keep a provider's failure code only when it is safe to journal and compare.
pub(super) fn journal_code(code: &str) -> String {
    if validate_identifier("failure_code", code).is_ok() && code.len() <= MAX_CODE_BYTES {
        code.to_owned()
    } else {
        "provider_error".to_owned()
    }
}

/// What happened to a provider result (A12, A14, A15).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ExternalDelivery {
    /// Retained and published for the target that requires it.
    Published {
        /// Delivered result.
        artifact_id: ArtifactId,
    },
    /// Retained under its own key. No target requires it now.
    RetainedForReuse {
        /// Retained result.
        artifact_id: ArtifactId,
    },
    /// The coordinator's graph no longer describes this work, for example after a workspace or
    /// model switch. Nothing was retained; the provider still holds the result.
    Detached,
    /// The submission was cancelled, so its result was withheld.
    Cancelled,
    /// The output violated its declared schema or contract, or differed from the result the
    /// provider first reported.
    Rejected {
        /// Machine-readable reason.
        code: String,
    },
    /// The output conflicts with an earlier result for the same key. Both are quarantined.
    Conflicted {
        /// Earlier result.
        existing_artifact: ArtifactId,
        /// Conflicting result.
        observed_artifact: ArtifactId,
    },
}

/// Why reconciliation learned nothing new about a submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ReconcileIssue {
    /// The backend that owns the job is not registered. The obligation is kept.
    BackendMissing,
    /// The provider could not determine the state.
    Unknown,
    /// The provider answered with a different job, or with an invalid identifier.
    InvalidReply,
}

/// State of one submission after a dispatch or reconciliation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SubmissionUpdate {
    /// Submission identity.
    pub submission: SubmissionId,
    /// Logical result being computed.
    pub target: TargetId,
    /// Semantic identity of the work.
    pub computation_key: ComputationKey,
    /// Current state.
    pub phase: ObligationPhase,
    /// Provider identifier, once confirmed.
    pub remote_id: Option<RemoteJobId>,
    /// Provider failure from this call, including its text.
    pub failure: Option<FailureInfo>,
    /// Result handling, when a result was fetched.
    pub delivery: Option<ExternalDelivery>,
    /// Why nothing new was learned.
    pub issue: Option<ReconcileIssue>,
}

/// Outcome of a dispatch or reconciliation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ExternalReport {
    /// Submissions examined, in commit order.
    pub updates: Vec<SubmissionUpdate>,
    /// Set when some state could not be journaled. It is kept in memory and retried by the next
    /// call. No further items were submitted after the failure.
    pub journal_error: Option<String>,
}

/// Host's own evidence about an uncertain submission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostResolution {
    /// The host confirmed with the provider that no job exists or will appear.
    NeverSubmitted,
    /// The host found the job.
    Submitted(RemoteJobId),
}

/// What to do with a workspace's running jobs when the host leaves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LeavePolicy {
    /// Let jobs finish. Results can be collected if the workspace is opened again.
    Detach,
    /// Give up the results and ask providers to stop.
    Cancel,
}

/// Snapshot of proposals and submissions. It contains no payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ExternalInspection {
    /// Current time on the external coordinator's clock.
    pub now: Duration,
    /// Registered backends.
    pub backends: Vec<BackendId>,
    /// Unexpired, undispatched proposals.
    pub proposals: Vec<ExternalProposal>,
    /// Every submission still journaled, in commit order.
    pub submissions: Vec<ObligationRecord>,
    /// Number of submissions whose latest state is not journaled yet.
    pub unsaved: usize,
}

/// Errors from external coordination.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ExternalError {
    /// The coordinator rejected the request.
    #[error(transparent)]
    Coordinator(#[from] CoordinatorError),

    /// An identifier was invalid.
    #[error(transparent)]
    Identity(#[from] IdentityError),

    /// No backend is registered under this identifier.
    #[error("unknown external backend '{backend}'")]
    UnknownBackend {
        /// Requested backend.
        backend: BackendId,
    },

    /// A backend is already registered under this identifier.
    #[error("external backend '{backend}' is already registered")]
    DuplicateBackend {
        /// Requested backend.
        backend: BackendId,
    },

    /// A backend could not report capabilities or an estimate, or reported invalid ones.
    #[error("external backend '{backend}' failed: {message}")]
    Backend {
        /// Failing backend.
        backend: BackendId,
        /// Reported reason.
        message: String,
    },

    /// Dispatch was refused. Nothing was submitted.
    #[error("dispatch refused ({decision:?}){}", reason.as_ref().map(|r| format!(": {r}")).unwrap_or_default())]
    Denied {
        /// Failed condition.
        decision: DispatchAuthDecision,
        /// Reason given by the host's policy.
        reason: Option<String>,
    },

    /// No journaled submission has this identity.
    #[error("unknown submission '{submission}'")]
    UnknownSubmission {
        /// Requested submission.
        submission: SubmissionId,
    },

    /// Another call is currently talking to the provider about this submission.
    #[error("submission '{submission}' is being processed by another call")]
    Busy {
        /// Requested submission.
        submission: SubmissionId,
    },

    /// The operation does not apply to the submission's current phase.
    #[error("submission '{submission}' is {phase:?}")]
    InvalidPhase {
        /// Requested submission.
        submission: SubmissionId,
        /// Its current phase.
        phase: ObligationPhase,
    },

    /// The journal could not be read or written.
    #[error("external journal failed: {message}")]
    Journal {
        /// Reported reason.
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::Digest;

    fn sample_record() -> ObligationRecord {
        let zero = Digest::from_bytes([0; 32]);
        ObligationRecord {
            submission: SubmissionId::from_digest(zero),
            sequence: 1,
            proposal: ProposalId::from_digest(zero),
            approval_reference: "ticket:42".to_owned(),
            target: TargetId::new("ws", "node", "global"),
            computation: ComputationKind::from("model"),
            version: SemanticVersion::default(),
            profile: ExecutionProfile::from("sim.gpu.v1"),
            computation_key: ComputationKey::from_digest(zero),
            backend: BackendId::from("sim"),
            supersession: SupersessionPolicy::CompleteForReuse,
            dependencies: BTreeMap::new(),
            phase: ObligationPhase::Uncertain,
            remote_id: None,
            artifact: None,
            failure_code: None,
            cancel_requested: false,
        }
    }

    #[test]
    fn obligation_record_validates_approval_reference_and_failure_code_bounds() {
        assert!(sample_record().validate().is_ok());

        for bad_ref in [
            String::new(),
            "   ".to_owned(),
            "ok\ninjected".to_owned(),
            "\u{1b}[31mred".to_owned(),
            "a".repeat(MAX_REFERENCE_BYTES + 1),
        ] {
            let mut record = sample_record();
            record.approval_reference = bad_ref;
            assert!(record.validate().is_err());
        }

        let mut max_ok = sample_record();
        max_ok.approval_reference = "a".repeat(MAX_REFERENCE_BYTES);
        assert!(max_ok.validate().is_ok());

        let mut oversized_code = sample_record();
        oversized_code.phase = ObligationPhase::Rejected;
        oversized_code.failure_code = Some("e".repeat(MAX_CODE_BYTES + 1));
        assert!(oversized_code.validate().is_err());

        let mut valid_code = sample_record();
        valid_code.phase = ObligationPhase::Rejected;
        valid_code.failure_code = Some("e".repeat(MAX_CODE_BYTES));
        assert!(valid_code.validate().is_ok());
    }
}
