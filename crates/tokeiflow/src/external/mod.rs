//! Authorized external execution (M7).
//!
//! A computation built with [`crate::ComputationBuilder::build_external`] has no local function.
//! Requests, subscriptions, retries, transient edits and prefetch can only report that it needs
//! authorization. This module is the one path that can start it:
//!
//! 1. [`ExternalCoordinator::propose`] describes the missing work and its estimated cost. It
//!    launches, uploads and reserves nothing.
//! 2. The host turns the proposal into an [`Approval`]. An approval names one proposal, works
//!    once and expires.
//! 3. [`ExternalCoordinator::dispatch`] checks everything again, asks the host's
//!    [`DispatchAuthority`], journals each submission and only then contacts the backend.
//! 4. [`ExternalCoordinator::reconcile`] asks providers about journaled submissions and publishes
//!    verified results. There is no background thread: the host decides when to call it.
//!
//! A lost reply leaves a submission [`ObligationPhase::Uncertain`]. It blocks another submission
//! of the same work until the provider or the host settles it.

mod journal;
mod types;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

#[cfg(all(feature = "storage", unix))]
pub use journal::FileJournal;
pub use journal::{JournalAdapter, MemoryJournal};
pub use types::{
    Approval, BackendCapabilities, CancelReply, CostEstimate, DispatchAuthority, ExclusionReason,
    ExternalBackend, ExternalDelivery, ExternalError, ExternalInspection, ExternalProposal,
    ExternalReport, ExternalWork, HostResolution, JobLookup, JobState, LeavePolicy,
    ObligationRecord, ProposalExclusion, ProposalItem, ProposalOptions, ReconcileIssue,
    ResourceEstimate, SubmissionUpdate, SubmitReply,
};

use crate::clock::{Clock, ExpiryClock};
use crate::coordinator::{Coordinator, ExternalActions, ExternalState};
use crate::decision::{
    DispatchAuthDecision, DispatchAuthInput, ObligationPhase, ProviderObservation,
    evaluate_dispatch_authorization, evaluate_obligation_transition,
};
use crate::explain::ExternalStatus;
use crate::id::{
    BackendId, ComputationKey, NodeId, ProposalId, RemoteJobId, SubmissionId, WorkspaceId,
    validate_identifier,
};
use crate::input::FailureInfo;
use crate::policy::SupersessionPolicy;
use crate::value::{CanonicalEncoder, ValueEnvelope, domains};
use journal::Ledger;
use types::journal_code;

/// Most proposals kept at once. The oldest is dropped first, which only denies its approval.
const MAX_PROPOSALS: usize = 256;
/// Longest approval reference accepted for journaling.
const MAX_REFERENCE_BYTES: usize = 512;

struct Issued {
    proposal: ExternalProposal,
    /// First submission sequence that did not exist when the proposal was made.
    sequence: u64,
    used: bool,
    /// True while a thread is consulting host authority and committing this proposal.
    in_flight: bool,
}

struct State {
    ledger: Ledger,
    backends: BTreeMap<BackendId, Arc<dyn ExternalBackend>>,
    proposals: BTreeMap<u64, Issued>,
    next_issue: u64,
    next_sequence: u64,
    /// Submissions some call is currently discussing with a provider.
    busy: BTreeSet<SubmissionId>,
    /// Work keys currently reserved by an in-flight `dispatch` while host authority runs.
    dispatching_work: BTreeSet<(WorkspaceId, ComputationKey)>,
}

struct Inner {
    authority: Box<dyn DispatchAuthority>,
    clock: Arc<dyn Clock>,
    nonce: [u8; 32],
    state: Mutex<State>,
}

/// Owns every external submission of a host session.
///
/// Create one per journal and keep it across workspace switches; the [`Coordinator`] is passed
/// to each call. Clones share the same state. Host callbacks never run while a lock is held,
/// except [`JournalAdapter`] calls, which are serialized.
#[derive(Clone)]
pub struct ExternalCoordinator {
    inner: Arc<Inner>,
}

impl fmt::Debug for ExternalCoordinator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock();
        f.debug_struct("ExternalCoordinator")
            .field("backends", &state.backends.keys())
            .field("proposals", &state.proposals.len())
            .field("ledger", &state.ledger)
            .finish_non_exhaustive()
    }
}

/// Exclusive reservation held while `dispatch` consults host authority and commits obligations.
/// Dropping it—including on denial, journal failure, or panic—releases the proposal and work keys.
struct DispatchGuard<'a> {
    owner: &'a ExternalCoordinator,
    proposal_id: ProposalId,
    work: Vec<(WorkspaceId, ComputationKey)>,
}

impl Drop for DispatchGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.owner.lock();
        for issued in state.proposals.values_mut() {
            if issued.proposal.proposal_id == self.proposal_id {
                issued.in_flight = false;
            }
        }
        for key in &self.work {
            state.dispatching_work.remove(key);
        }
    }
}

/// Exclusive right to discuss some submissions with their provider. Dropping it, also during a
/// panic, returns the right. The records themselves keep whatever was last known.
struct Claim<'a> {
    owner: &'a ExternalCoordinator,
    submissions: BTreeSet<SubmissionId>,
}

impl Claim<'_> {
    fn release(&mut self, submission: SubmissionId) {
        if self.submissions.remove(&submission) {
            self.owner.lock().busy.remove(&submission);
        }
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        let mut state = self.owner.lock();
        for submission in &self.submissions {
            state.busy.remove(submission);
        }
    }
}

/// A provider reply reduced to what the ledger needs.
struct Observed {
    observation: ProviderObservation,
    remote_id: Option<RemoteJobId>,
    output: Option<ValueEnvelope>,
    failure: Option<FailureInfo>,
    issue: Option<ReconcileIssue>,
}

impl Observed {
    fn unknown(issue: ReconcileIssue) -> Self {
        Self {
            observation: ProviderObservation::Unknown,
            remote_id: None,
            output: None,
            failure: None,
            issue: Some(issue),
        }
    }

    fn from_submit(reply: SubmitReply) -> Self {
        let mut observed = Self::unknown(ReconcileIssue::Unknown);
        match reply {
            SubmitReply::Accepted(remote_id) => {
                if RemoteJobId::new(remote_id.as_str()).is_err() {
                    return Self::unknown(ReconcileIssue::InvalidReply);
                }
                observed.observation = ProviderObservation::Running;
                observed.remote_id = Some(remote_id);
                observed.issue = None;
            }
            SubmitReply::Rejected(failure) => {
                observed.observation = ProviderObservation::Rejected;
                observed.failure = Some(failure);
                observed.issue = None;
            }
            SubmitReply::Uncertain => {}
        }
        observed
    }

    fn from_lookup(record: &ObligationRecord, lookup: JobLookup) -> Self {
        let (remote_id, state) = match lookup {
            JobLookup::Unknown => return Self::unknown(ReconcileIssue::Unknown),
            JobLookup::Absent => {
                let mut observed = Self::unknown(ReconcileIssue::Unknown);
                observed.observation = ProviderObservation::Absent;
                observed.issue = None;
                return observed;
            }
            JobLookup::Found { remote_id, state } => (remote_id, state),
        };
        // An answer about some other job says nothing about this one.
        if RemoteJobId::new(remote_id.as_str()).is_err()
            || record.remote_id.as_ref().is_some_and(|id| *id != remote_id)
        {
            return Self::unknown(ReconcileIssue::InvalidReply);
        }
        let mut observed = Self {
            observation: ProviderObservation::Running,
            remote_id: Some(remote_id),
            output: None,
            failure: None,
            issue: None,
        };
        match state {
            JobState::Running => {}
            JobState::Succeeded(output) => {
                observed.observation = ProviderObservation::Succeeded;
                observed.output = Some(output);
            }
            JobState::Failed(failure) => {
                observed.observation = ProviderObservation::Failed;
                observed.failure = Some(failure);
            }
            JobState::Cancelled => observed.observation = ProviderObservation::Cancelled,
        }
        observed
    }

    fn apply(&self, record: &mut ObligationRecord) {
        let next = evaluate_obligation_transition(record.phase, self.observation);
        if next == record.phase {
            return;
        }
        record.phase = next;
        match next {
            ObligationPhase::Active
            | ObligationPhase::Succeeded
            | ObligationPhase::Failed
            | ObligationPhase::Cancelled => {
                record.remote_id = record.remote_id.take().or_else(|| self.remote_id.clone());
            }
            ObligationPhase::Uncertain
            | ObligationPhase::Rejected
            | ObligationPhase::Absent
            | ObligationPhase::Lost => {}
        }
        if next == ObligationPhase::Succeeded {
            record.artifact = self.output.as_ref().map(ValueEnvelope::artifact_id);
        }
        record.failure_code = self.failure.as_ref().map(|f| journal_code(&f.code));
    }
}

impl ExternalCoordinator {
    /// Open a journal and take ownership of every submission in it.
    ///
    /// An unreadable or inconsistent journal is an error. Treating it as empty would forget
    /// running work and allow it to be submitted twice.
    pub fn open(
        journal: impl JournalAdapter,
        authority: impl DispatchAuthority,
    ) -> Result<Self, ExternalError> {
        Self::with_clock(journal, authority, Arc::new(ExpiryClock::new()))
    }

    /// Open a journal with an explicit clock for proposal and approval expiry.
    pub fn with_clock(
        journal: impl JournalAdapter,
        authority: impl DispatchAuthority,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ExternalError> {
        let ledger = Ledger::open(Box::new(journal)).map_err(journal_error)?;
        let next_sequence = ledger
            .ordered()
            .last()
            .map_or(Some(1), |record| record.sequence.checked_add(1))
            .ok_or_else(|| ExternalError::Journal {
                message: "submission sequence is exhausted".to_owned(),
            })?;
        Ok(Self {
            inner: Arc::new(Inner {
                authority: Box::new(authority),
                clock,
                nonce: session_nonce(),
                state: Mutex::new(State {
                    ledger,
                    backends: BTreeMap::new(),
                    proposals: BTreeMap::new(),
                    next_issue: 0,
                    next_sequence,
                    busy: BTreeSet::new(),
                    dispatching_work: BTreeSet::new(),
                }),
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Current time on the clock that governs expiry.
    pub fn now(&self) -> Duration {
        self.inner.clock.now()
    }

    /// Register a backend. Register the same identifier again after a restart so its journaled
    /// submissions can be reconciled.
    pub fn register_backend(
        &self,
        id: impl Into<BackendId>,
        backend: Arc<dyn ExternalBackend>,
    ) -> Result<(), ExternalError> {
        let id = BackendId::new(id.into().as_str())?;
        let mut state = self.lock();
        if state.backends.contains_key(&id) {
            return Err(ExternalError::DuplicateBackend { backend: id });
        }
        state.backends.insert(id, backend);
        Ok(())
    }

    fn backend(&self, id: &BackendId) -> Option<Arc<dyn ExternalBackend>> {
        self.lock().backends.get(id).cloned()
    }

    /// Describe the external work `target` needs now, with estimates from `backend` (A11).
    ///
    /// Verified results, running submissions and results waiting at a provider are excluded.
    /// Nothing is launched, uploaded, reserved or published. Asking again for unchanged work
    /// returns the same proposal while at least half of its validity remains.
    pub fn propose(
        &self,
        coordinator: &Coordinator,
        target: impl Into<NodeId>,
        backend: impl Into<BackendId>,
        options: ProposalOptions,
    ) -> Result<ExternalProposal, ExternalError> {
        let backend_id = backend.into();
        let backend = self
            .backend(&backend_id)
            .ok_or_else(|| ExternalError::UnknownBackend {
                backend: backend_id.clone(),
            })?;
        let failed = |message: String| ExternalError::Backend {
            backend: backend_id.clone(),
            message,
        };
        let capabilities = backend.capabilities().map_err(failed)?;
        validate_identifier("backend_revision", &capabilities.revision)?;
        // Read the sequence first: a submission committed later then invalidates the proposal.
        let sequence = self.lock().next_sequence;
        let frontier = coordinator.external_frontier(&target.into(), options.force)?;

        let mut excluded = frontier.excluded;
        let mut items = Vec::new();
        for candidate in frontier.candidates {
            let work = candidate.work;
            let reason = self.existing_submission(&work, options.force).or_else(|| {
                (!capabilities.profiles.contains(&work.profile)).then(|| {
                    ExclusionReason::IncompatibleBackend {
                        profile: work.profile.clone(),
                    }
                })
            });
            if let Some(reason) = reason {
                excluded.push(ProposalExclusion {
                    target: work.target,
                    reason,
                });
                continue;
            }
            let estimate = backend
                .estimate(&work)
                .map_err(failed)?
                .checked()
                .map_err(|err| failed(err.to_string()))?;
            items.push(ProposalItem {
                target: work.target,
                computation: work.computation,
                version: work.version,
                profile: work.profile,
                computation_key: work.computation_key,
                estimate,
            });
        }
        excluded.sort_by(|a, b| a.target.cmp(&b.target));

        let now = self.now();
        let mut proposal = ExternalProposal {
            proposal_id: ProposalId::from_digest(crate::id::Digest::from_bytes([0; 32])),
            target: frontier.target,
            backend: backend_id.clone(),
            backend_revision: capabilities.revision,
            snapshot_revision: frontier.revision,
            force: options.force,
            supersession: options.supersession,
            total: ResourceEstimate::total(
                &items.iter().map(|item| &item.estimate).collect::<Vec<_>>(),
            ),
            items,
            excluded,
            expires_at: now.saturating_add(options.valid_for),
        };

        let mut state = self.lock();
        state.prune_proposals(now);
        if let Some(existing) = state.proposals.values().find(|issued| {
            !issued.used
                && !issued.in_flight
                && issued.sequence == sequence
                && issued.proposal.same_facts(&proposal)
                && issued.proposal.expires_at <= proposal.expires_at
                && issued.proposal.expires_at.saturating_sub(now) >= options.valid_for / 2
        }) {
            return Ok(existing.proposal.clone());
        }
        state.next_issue = state.next_issue.saturating_add(1);
        let issue = state.next_issue;
        proposal.proposal_id = proposal.identity(&self.inner.nonce, issue);
        state.proposals.insert(
            issue,
            Issued {
                proposal: proposal.clone(),
                sequence,
                used: false,
                in_flight: false,
            },
        );
        while state.proposals.len() > MAX_PROPOSALS {
            state.proposals.pop_first();
        }
        Ok(proposal)
    }

    /// Whether the same work was already submitted and must not be bought again.
    fn existing_submission(&self, work: &ExternalWork, force: bool) -> Option<ExclusionReason> {
        let state = self.lock();
        let mut available = None;
        for record in state.ledger.ordered() {
            if !record.covers(&work.target.workspace, work.computation_key) {
                continue;
            }
            if record.phase.is_open() {
                return Some(ExclusionReason::ActiveObligation {
                    submission: record.submission,
                });
            }
            if record.has_result() && !force {
                available = Some(ExclusionReason::ResultAvailable {
                    submission: record.submission,
                });
            }
        }
        available
    }

    /// Submit exactly the approved proposal, once (A11, A12).
    ///
    /// Every submission is journaled as uncertain before its provider is contacted, so neither a
    /// crash nor a lost reply can hide it. Provider refusals and unclear replies are reported in
    /// the returned updates. An error means that nothing was submitted.
    pub fn dispatch(
        &self,
        coordinator: &Coordinator,
        approval: &Approval,
    ) -> Result<ExternalReport, ExternalError> {
        validate_identifier("approval_reference", &approval.reference)?;
        if approval.reference.len() > MAX_REFERENCE_BYTES {
            return Err(crate::error::IdentityError::InvalidIdentifier {
                kind: "approval_reference".to_owned(),
                value: approval.reference.chars().take(32).collect(),
                reason: format!("must not exceed {MAX_REFERENCE_BYTES} bytes"),
            }
            .into());
        }
        let proposal = self
            .lock()
            .proposals
            .values()
            .find(|issued| issued.proposal.proposal_id == approval.proposal_id)
            .map(|issued| issued.proposal.clone())
            .ok_or_else(|| denied(DispatchAuthDecision::DeniedMissingProposal, None))?;
        let backend =
            self.backend(&proposal.backend)
                .ok_or_else(|| ExternalError::UnknownBackend {
                    backend: proposal.backend.clone(),
                })?;
        // Ask the host only about dispatches that could still proceed, and reserve the proposal
        // and its work keys while host authority runs so concurrent dispatches cannot invoke
        // `authority.permit` twice for the same approval or work.
        let backend_current = offers(backend.as_ref(), &proposal)?;
        let dispatch_guard = {
            let mut state = self.lock();
            state.authorize(
                &self.inner,
                coordinator,
                &proposal,
                approval,
                backend_current,
                None,
            )?;
            for issued in state.proposals.values_mut() {
                if issued.proposal.proposal_id == proposal.proposal_id {
                    issued.in_flight = true;
                }
            }
            let work_keys: Vec<_> = proposal
                .items
                .iter()
                .map(|item| (item.target.workspace.clone(), item.computation_key))
                .collect();
            state.dispatching_work.extend(work_keys.iter().cloned());
            DispatchGuard {
                owner: self,
                proposal_id: proposal.proposal_id,
                work: work_keys,
            }
        };
        let permit = self.inner.authority.permit(&proposal, approval);
        // The host may have asked a person. Terms can change in the meantime.
        let backend_current = offers(backend.as_ref(), &proposal)?;

        let (mut claim, work) = {
            let mut state = self.lock();
            // Time, inputs and other submissions may have changed while the host decided.
            let work = state.authorize(
                &self.inner,
                coordinator,
                &proposal,
                approval,
                backend_current,
                Some(permit),
            )?;
            let work = state.commit_obligations(&self.inner.nonce, &proposal, approval, work)?;
            let submissions = work.iter().map(|(id, _)| *id).collect();
            (
                Claim {
                    owner: self,
                    submissions,
                },
                work,
            )
        };
        drop(dispatch_guard);

        let mut report = ExternalReport::default();
        for (submission, work) in work {
            let update = self.submit(backend.as_ref(), submission, &work, &mut report);
            report.updates.extend(update);
            claim.release(submission);
        }
        drop(claim);
        self.publish_states(coordinator, ExternalActions::default());
        Ok(report)
    }

    fn submit(
        &self,
        backend: &dyn ExternalBackend,
        submission: SubmissionId,
        work: &ExternalWork,
        report: &mut ExternalReport,
    ) -> Option<SubmissionUpdate> {
        let halted = report.journal_error.is_some();
        {
            let mut state = self.lock();
            // This call is the only one that can submit, so an item it skips never existed.
            if halted || state.ledger.get(submission)?.cancel_requested {
                let record = state.ledger.update(submission, |record| {
                    record.phase =
                        evaluate_obligation_transition(record.phase, ProviderObservation::Absent);
                })?;
                state.save(report);
                return Some(update_for(&record));
            }
        }
        let observed = Observed::from_submit(backend.submit(submission, work));
        let record = self.record_observation(submission, &observed, report)?;
        forward_cancel(backend, &record);
        let mut update = update_for(&record);
        update.failure = observed.failure;
        update.issue = observed.issue;
        Some(update)
    }

    fn record_observation(
        &self,
        submission: SubmissionId,
        observed: &Observed,
        report: &mut ExternalReport,
    ) -> Option<ObligationRecord> {
        let mut state = self.lock();
        let record = state
            .ledger
            .update(submission, |record| observed.apply(record));
        state.save(report);
        record
    }

    /// Ask providers about unfinished submissions and publish verified results (A12).
    ///
    /// Call it after a restart, on provider notifications, or on a schedule the host chooses.
    /// It never submits work. Finished results that the current graph requires but no longer
    /// holds are fetched again without a new purchase. Submissions in use by another call are
    /// skipped.
    pub fn reconcile(&self, coordinator: &Coordinator) -> ExternalReport {
        let mut report = ExternalReport::default();
        let mut examined = BTreeSet::new();
        // A delivered result can make further recorded results necessary, so look again until
        // nothing is left. Every submission is examined at most once.
        loop {
            let wanted = coordinator.external_wanted();
            let pending: Vec<_> = self
                .lock()
                .ledger
                .ordered()
                .into_iter()
                .filter(|record| needs_attention(record, &wanted))
                .map(|record| record.submission)
                .filter(|submission| examined.insert(*submission))
                .collect();
            if pending.is_empty() {
                break;
            }
            for submission in pending {
                if let Some(claim) = self.claim(submission) {
                    let update = self.examine(coordinator, submission, &wanted, &mut report);
                    drop(claim);
                    report.updates.extend(update);
                }
            }
        }
        self.finish_reconcile(coordinator, &mut report);
        report
    }

    /// Reconcile a single submission, for example from a provider webhook.
    pub fn reconcile_one(
        &self,
        coordinator: &Coordinator,
        submission: SubmissionId,
    ) -> Result<ExternalReport, ExternalError> {
        self.require(submission)?;
        let mut report = ExternalReport::default();
        let claim = self
            .claim(submission)
            .ok_or(ExternalError::Busy { submission })?;
        let wanted = coordinator.external_wanted();
        let update = self.examine(coordinator, submission, &wanted, &mut report);
        drop(claim);
        report.updates.extend(update);
        self.finish_reconcile(coordinator, &mut report);
        Ok(report)
    }

    fn finish_reconcile(&self, coordinator: &Coordinator, report: &mut ExternalReport) {
        // Retry changes an earlier call could not journal.
        report.journal_error = None;
        self.lock().save(report);
        self.publish_states(coordinator, ExternalActions::default());
    }

    fn examine(
        &self,
        coordinator: &Coordinator,
        submission: SubmissionId,
        wanted: &BTreeSet<(WorkspaceId, ComputationKey)>,
        report: &mut ExternalReport,
    ) -> Option<SubmissionUpdate> {
        let mut record = self.lock().ledger.get(submission).cloned()?;
        if !needs_attention(&record, wanted) {
            return None;
        }
        if record.phase.is_open()
            && record.supersession == SupersessionPolicy::CancelCooperative
            && !record.cancel_requested
            && coordinator.external_superseded(&record)
        {
            let mut state = self.lock();
            record = state
                .ledger
                .update(submission, |record| record.cancel_requested = true)?;
            state.save(report);
        }
        let Some(backend) = self.backend(&record.backend) else {
            let mut update = update_for(&record);
            update.issue = Some(ReconcileIssue::BackendMissing);
            return Some(update);
        };

        let lookup = backend.lookup(submission, record.remote_id.as_ref());
        let observed = Observed::from_lookup(&record, lookup);
        let record = self.record_observation(submission, &observed, report)?;
        forward_cancel(backend.as_ref(), &record);

        let delivery = observed
            .output
            .as_ref()
            .and_then(|output| self.deliver(coordinator, submission, output, report));
        let mut update = update_for(self.lock().ledger.get(submission).unwrap_or(&record));
        update.failure = observed.failure;
        update.issue = observed.issue;
        update.delivery = delivery;
        Some(update)
    }

    /// Hand a result to the coordinator. The submission lock is held across the decision, so a
    /// cancellation either happens first and withholds the result, or finds it delivered.
    fn deliver(
        &self,
        coordinator: &Coordinator,
        submission: SubmissionId,
        output: &ValueEnvelope,
        report: &mut ExternalReport,
    ) -> Option<ExternalDelivery> {
        let mut actions = ExternalActions::default();
        let delivery = {
            let mut state = self.lock();
            let record = state.ledger.get(submission)?;
            if record.phase != ObligationPhase::Succeeded {
                return None;
            }
            let delivery = coordinator.accept_external(record, output, &mut actions);
            if let ExternalDelivery::Rejected { code } = &delivery {
                state.ledger.update(submission, |record| {
                    record.phase = ObligationPhase::Failed;
                    record.failure_code = Some(code.clone());
                });
                state.save(report);
            }
            delivery
        };
        coordinator.run_external_actions(actions);
        Some(delivery)
    }

    /// Give up a submission's result and ask the provider to stop the job (A12, A15).
    ///
    /// The intent is journaled first and survives restarts. From then on the result is never
    /// published, even if the provider finishes it. The submission keeps blocking the same work
    /// until a lookup confirms the outcome. Returns the provider's reply, or `None` when it was
    /// not contacted yet; [`ExternalCoordinator::reconcile`] then forwards the request.
    pub fn cancel(&self, submission: SubmissionId) -> Result<Option<CancelReply>, ExternalError> {
        let record = {
            let mut state = self.lock();
            let phase = state.require(submission)?.phase;
            if !phase.is_open() {
                return Err(ExternalError::InvalidPhase { submission, phase });
            }
            let record = state
                .ledger
                .update(submission, |record| record.cancel_requested = true);
            state.ledger.commit().map_err(journal_error)?;
            record.ok_or(ExternalError::UnknownSubmission { submission })?
        };
        // Whoever holds the claim forwards the request after its own provider call.
        let Some(_claim) = self.claim(submission) else {
            return Ok(None);
        };
        Ok(self
            .backend(&record.backend)
            .and_then(|backend| forward_cancel(backend.as_ref(), &record)))
    }

    /// Settle an uncertain submission with evidence the host obtained from the provider.
    ///
    /// Use this only when the provider cannot answer a lookup. Declaring a running job absent
    /// allows it to be bought twice.
    pub fn resolve_uncertain(
        &self,
        submission: SubmissionId,
        resolution: HostResolution,
    ) -> Result<(), ExternalError> {
        let mut state = self.lock();
        let phase = state.require(submission)?.phase;
        if phase != ObligationPhase::Uncertain {
            return Err(ExternalError::InvalidPhase { submission, phase });
        }
        if state.busy.contains(&submission) {
            return Err(ExternalError::Busy { submission });
        }
        let (observation, remote_id) = match resolution {
            HostResolution::NeverSubmitted => (ProviderObservation::Absent, None),
            HostResolution::Submitted(id) => (
                ProviderObservation::Running,
                Some(RemoteJobId::new(id.as_str())?),
            ),
        };
        state.ledger.update(submission, |record| {
            record.phase = evaluate_obligation_transition(record.phase, observation);
            record.remote_id = remote_id;
        });
        state.ledger.commit().map_err(journal_error)
    }

    /// Delete the record of a closed submission.
    ///
    /// A finished result that was not delivered can no longer be collected afterwards.
    pub fn forget(&self, submission: SubmissionId) -> Result<(), ExternalError> {
        let mut state = self.lock();
        let phase = state.require(submission)?.phase;
        if phase.is_open() {
            return Err(ExternalError::InvalidPhase { submission, phase });
        }
        if state.busy.contains(&submission) {
            return Err(ExternalError::Busy { submission });
        }
        state.ledger.remove(submission);
        state.ledger.commit().map_err(journal_error)
    }

    /// Apply the host's policy when it leaves a workspace (A12).
    ///
    /// Undispatched proposals for the workspace are withdrawn either way. Returns the number of
    /// unfinished submissions. Late results never enter another workspace.
    pub fn leave_workspace(
        &self,
        workspace: &WorkspaceId,
        policy: LeavePolicy,
    ) -> Result<usize, ExternalError> {
        let open: Vec<_> = {
            let mut state = self.lock();
            state
                .proposals
                .retain(|_, issued| &issued.proposal.target.workspace != workspace);
            let open: Vec<_> = state
                .ledger
                .ordered()
                .into_iter()
                .filter(|r| r.phase.is_open() && &r.target.workspace == workspace)
                .map(|r| r.submission)
                .collect();
            if policy == LeavePolicy::Cancel {
                for submission in &open {
                    state
                        .ledger
                        .update(*submission, |record| record.cancel_requested = true);
                }
                state.ledger.commit().map_err(journal_error)?;
            }
            open
        };
        if policy == LeavePolicy::Cancel {
            for submission in &open {
                match self.cancel(*submission) {
                    // Another call settled it meanwhile, which is fine here.
                    Ok(_) | Err(ExternalError::InvalidPhase { .. }) => {}
                    Err(err) => return Err(err),
                }
            }
        }
        Ok(open.len())
    }

    /// Inspect proposals and submissions. This contacts no provider.
    pub fn inspect(&self) -> ExternalInspection {
        let now = self.now();
        let mut state = self.lock();
        state.prune_proposals(now);
        ExternalInspection {
            now,
            backends: state.backends.keys().cloned().collect(),
            proposals: state
                .proposals
                .values()
                .filter(|issued| !issued.used)
                .map(|issued| issued.proposal.clone())
                .collect(),
            submissions: state.ledger.ordered().into_iter().cloned().collect(),
            unsaved: state.ledger.unsaved(),
        }
    }

    fn require(&self, submission: SubmissionId) -> Result<(), ExternalError> {
        self.lock().require(submission).map(|_| ())
    }

    fn claim(&self, submission: SubmissionId) -> Option<Claim<'_>> {
        self.lock().busy.insert(submission).then(|| Claim {
            owner: self,
            submissions: BTreeSet::from([submission]),
        })
    }

    fn publish_states(&self, coordinator: &Coordinator, mut actions: ExternalActions) {
        {
            // Keep both locks so an older snapshot can never overwrite a newer one.
            let state = self.lock();
            coordinator.sync_external(state.reported_states(), &mut actions);
        }
        coordinator.run_external_actions(actions);
    }
}

/// Whether a provider must be asked about this submission: its outcome is open, or its result is
/// required again.
fn needs_attention(
    record: &ObligationRecord,
    wanted: &BTreeSet<(WorkspaceId, ComputationKey)>,
) -> bool {
    record.phase.is_open()
        || (record.has_result()
            && wanted.contains(&(record.target.workspace.clone(), record.computation_key)))
}

impl State {
    fn require(&self, submission: SubmissionId) -> Result<&ObligationRecord, ExternalError> {
        self.ledger
            .get(submission)
            .ok_or(ExternalError::UnknownSubmission { submission })
    }

    fn prune_proposals(&mut self, now: Duration) {
        self.proposals
            .retain(|_, issued| now < issued.proposal.expires_at);
    }

    /// Journal pending changes. A failure is reported and retried by the next call.
    fn save(&mut self, report: &mut ExternalReport) {
        if let Err(err) = self.ledger.commit() {
            report.journal_error = Some(err.to_string());
        }
    }

    /// Evaluate every dispatch condition against current state, and return the work to submit.
    ///
    /// Locks are always taken in the order submissions, then coordinator. The coordinator never
    /// calls back into this module, so the evidence cannot change before the caller commits.
    fn authorize(
        &self,
        inner: &Inner,
        coordinator: &Coordinator,
        proposal: &ExternalProposal,
        approval: &Approval,
        backend_current: bool,
        permit: Option<Result<(), String>>,
    ) -> Result<Vec<crate::coordinator::ExternalCandidate>, ExternalError> {
        let owns_reservation = permit.is_some();
        let issued = self
            .proposals
            .values()
            .find(|issued| issued.proposal.proposal_id == approval.proposal_id);
        let covering = |item: &ProposalItem| {
            self.ledger
                .ordered()
                .into_iter()
                .filter(|r| r.covers(&item.target.workspace, item.computation_key))
                .map(|r| (r.phase, r.sequence))
                .collect::<Vec<_>>()
        };
        let earlier: Vec<_> = proposal.items.iter().flat_map(covering).collect();
        let reserved_work = !owns_reservation
            && proposal.items.iter().any(|item| {
                self.dispatching_work
                    .contains(&(item.target.workspace.clone(), item.computation_key))
            });
        let active_obligation = reserved_work || earlier.iter().any(|(phase, _)| phase.is_open());
        // A submission made after the review means the host approved an outdated situation.
        let overtaken = issued.is_none_or(|issued| {
            earlier
                .iter()
                .any(|(_, sequence)| *sequence >= issued.sequence)
        });

        let mut work = Vec::with_capacity(proposal.items.len());
        if let Ok(frontier) = coordinator.external_frontier(&proposal.target.node, proposal.force)
            && frontier.target == proposal.target
        {
            let mut candidates = frontier.candidates;
            for item in &proposal.items {
                if let Some(at) = candidates.iter().position(|c| {
                    c.work.target == item.target && c.work.computation_key == item.computation_key
                }) {
                    work.push(candidates.swap_remove(at));
                }
            }
        }

        let now = inner.clock.now();
        let host_permits = permit.as_ref().is_none_or(Result::is_ok);
        let decision = evaluate_dispatch_authorization(DispatchAuthInput {
            proposal_known: issued.is_some(),
            scope_matches: approval.workspace == proposal.target.workspace
                && approval.backend == proposal.backend,
            unused: issued
                .is_some_and(|issued| !issued.used && (owns_reservation || !issued.in_flight)),
            proposal_unexpired: now < proposal.expires_at,
            approval_unexpired: now < approval.expires_at,
            has_work: !proposal.items.is_empty(),
            active_obligation,
            evidence_current: !overtaken && work.len() == proposal.items.len(),
            backend_current,
            host_permits,
        });
        if decision == DispatchAuthDecision::Authorize {
            Ok(work)
        } else {
            Err(denied(decision, permit.and_then(Result::err)))
        }
    }

    /// Consume the approval and journal every submission before any provider hears of it.
    fn commit_obligations(
        &mut self,
        nonce: &[u8; 32],
        proposal: &ExternalProposal,
        approval: &Approval,
        work: Vec<crate::coordinator::ExternalCandidate>,
    ) -> Result<Vec<(SubmissionId, ExternalWork)>, ExternalError> {
        let mut committed = Vec::with_capacity(work.len());
        for candidate in work {
            let sequence = self.next_sequence;
            self.next_sequence = sequence
                .checked_add(1)
                .ok_or_else(|| ExternalError::Journal {
                    message: "submission sequence is exhausted".to_owned(),
                })?;
            let work = candidate.work;
            let submission =
                submission_id(nonce, sequence, proposal.proposal_id, work.computation_key);
            self.ledger.insert(ObligationRecord {
                submission,
                sequence,
                proposal: proposal.proposal_id,
                approval_reference: approval.reference.clone(),
                target: work.target.clone(),
                computation: work.computation.clone(),
                version: work.version,
                profile: work.profile.clone(),
                computation_key: work.computation_key,
                backend: proposal.backend.clone(),
                supersession: proposal.supersession,
                dependencies: candidate.dependencies,
                phase: ObligationPhase::Uncertain,
                remote_id: None,
                artifact: None,
                failure_code: None,
                cancel_requested: false,
            });
            committed.push((submission, work));
        }
        if let Err(err) = self.ledger.commit() {
            // Nothing was sent. If the journal kept the records anyway, the next commit removes
            // them, and after a crash they are looked up like any uncertain submission.
            for (submission, _) in &committed {
                self.ledger.remove(*submission);
            }
            return Err(journal_error(err));
        }
        for issued in self.proposals.values_mut() {
            if issued.proposal.proposal_id == proposal.proposal_id {
                issued.used = true;
            }
        }
        self.busy.extend(committed.iter().map(|(id, _)| *id));
        Ok(committed)
    }

    /// Explain each key by its most recent submission.
    fn reported_states(&self) -> BTreeMap<(WorkspaceId, ComputationKey), ExternalState> {
        let mut states = BTreeMap::new();
        for record in self.ledger.ordered() {
            let submission = record.submission;
            let failed = |fallback: &str| {
                let code = record.failure_code.as_deref().unwrap_or(fallback);
                Some(ExternalState::Failed(FailureInfo::new(
                    code,
                    format!("external submission '{submission}' ended without a result"),
                )))
            };
            let state = match record.phase {
                ObligationPhase::Uncertain => {
                    Some(ExternalState::Submitted(ExternalStatus::Uncertain {
                        submission,
                    }))
                }
                ObligationPhase::Active => {
                    Some(ExternalState::Submitted(ExternalStatus::InProgress {
                        submission,
                    }))
                }
                ObligationPhase::Succeeded if record.has_result() => {
                    Some(ExternalState::Submitted(ExternalStatus::ResultAvailable {
                        submission,
                    }))
                }
                ObligationPhase::Failed => failed("external_failed"),
                ObligationPhase::Rejected => failed("external_rejected"),
                ObligationPhase::Lost => failed("external_result_lost"),
                ObligationPhase::Succeeded
                | ObligationPhase::Cancelled
                | ObligationPhase::Absent => None,
            };
            let key = (record.target.workspace.clone(), record.computation_key);
            match state {
                Some(state) => {
                    states.insert(key, state);
                }
                None => {
                    states.remove(&key);
                }
            }
        }
        states
    }
}

/// Pass a recorded cancellation on. Repeating it is harmless, and only a lookup confirms it.
fn forward_cancel(backend: &dyn ExternalBackend, record: &ObligationRecord) -> Option<CancelReply> {
    if record.phase != ObligationPhase::Active || !record.cancel_requested {
        return None;
    }
    let remote_id = record.remote_id.as_ref()?;
    Some(backend.cancel(record.submission, remote_id))
}

/// Whether the backend still works under the terms the proposal was based on.
fn offers(
    backend: &dyn ExternalBackend,
    proposal: &ExternalProposal,
) -> Result<bool, ExternalError> {
    let capabilities = backend
        .capabilities()
        .map_err(|message| ExternalError::Backend {
            backend: proposal.backend.clone(),
            message,
        })?;
    Ok(capabilities.revision == proposal.backend_revision
        && proposal
            .items
            .iter()
            .all(|item| capabilities.profiles.contains(&item.profile)))
}

fn update_for(record: &ObligationRecord) -> SubmissionUpdate {
    SubmissionUpdate {
        submission: record.submission,
        target: record.target.clone(),
        computation_key: record.computation_key,
        phase: record.phase,
        remote_id: record.remote_id.clone(),
        failure: None,
        delivery: None,
        issue: None,
    }
}

fn denied(decision: DispatchAuthDecision, reason: Option<String>) -> ExternalError {
    ExternalError::Denied { decision, reason }
}

#[allow(clippy::needless_pass_by_value)]
fn journal_error(err: io::Error) -> ExternalError {
    ExternalError::Journal {
        message: err.to_string(),
    }
}

/// Distinguish sessions, so identifiers issued by one are never repeated by another. The random
/// keys come from the operating system through the standard library.
fn session_nonce() -> [u8; 32] {
    let mut enc = CanonicalEncoder::new(domains::SESSION_NONCE);
    for _ in 0..4 {
        enc.write_u64(RandomState::new().build_hasher().finish());
    }
    enc.write_u32(std::process::id());
    let wall = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    enc.write_u64(wall.as_secs());
    enc.write_u32(wall.subsec_nanos());
    *enc.finish().as_bytes()
}

fn submission_id(
    nonce: &[u8; 32],
    sequence: u64,
    proposal: ProposalId,
    key: ComputationKey,
) -> SubmissionId {
    let mut enc = CanonicalEncoder::new(domains::SUBMISSION_ID);
    enc.write_bytes(nonce);
    enc.write_u64(sequence);
    enc.write_bytes(proposal.as_bytes());
    enc.write_bytes(key.as_bytes());
    SubmissionId::from_digest(enc.finish())
}
