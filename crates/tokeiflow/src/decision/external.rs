//! Pure decisions for external work: authorization, obligation state and delivery (M7).
//!
//! [`crate::ExternalCoordinator`] calls these exact functions. They fail closed: every fact
//! defaults to denial, uncertainty never becomes absence, and a closed obligation never reopens.

/// Facts checked immediately before external work is committed and submitted (A11).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct DispatchAuthInput {
    /// Whether this session issued the proposal and still holds it.
    pub proposal_known: bool,
    /// Whether the approval names the proposal's workspace and backend.
    pub scope_matches: bool,
    /// Whether the proposal has not yet been dispatched.
    pub unused: bool,
    /// Whether the proposal's validity window is still open.
    pub proposal_unexpired: bool,
    /// Whether the approval's own validity window is still open.
    pub approval_unexpired: bool,
    /// Whether the proposal contains any work.
    pub has_work: bool,
    /// Whether another submission for the same work is uncertain or running.
    pub active_obligation: bool,
    /// Whether every proposed item is still required with exactly the same identity.
    pub evidence_current: bool,
    /// Whether the backend still reports the revision and profiles that were estimated.
    pub backend_current: bool,
    /// Whether the host's own policy (budget, consent, credentials, limits) allows it now.
    pub host_permits: bool,
}

/// Verdict on dispatching an approved proposal (A11).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum DispatchAuthDecision {
    /// Every condition holds. Exactly this proposal may be submitted once.
    Authorize,
    /// The proposal is unknown to this session, or was dropped after it expired.
    DeniedMissingProposal,
    /// The approval names another workspace or backend.
    DeniedScopeMismatch,
    /// The proposal was already dispatched. A retry needs a new proposal and approval.
    DeniedAlreadyUsed,
    /// The proposal or the approval expired.
    DeniedExpired,
    /// The proposal contains no work.
    DeniedNothingToDispatch,
    /// The same work is already uncertain or running.
    DeniedActiveObligation,
    /// The required work changed after the proposal was made.
    DeniedChanged,
    /// The backend's price, limits, behavior or profiles changed after the estimate.
    DeniedBackendChanged,
    /// The host's policy refused the dispatch.
    DeniedByHost,
}

/// Decide whether an approval authorizes dispatch of its proposal now.
///
/// Key invariant (verified by Kani): `Authorize` holds if and only if every fact is satisfied.
/// Missing, expired, reused, changed or refused authority never reaches a provider.
pub const fn evaluate_dispatch_authorization(input: DispatchAuthInput) -> DispatchAuthDecision {
    if !input.proposal_known {
        return DispatchAuthDecision::DeniedMissingProposal;
    }
    if !input.scope_matches {
        return DispatchAuthDecision::DeniedScopeMismatch;
    }
    if !input.unused {
        return DispatchAuthDecision::DeniedAlreadyUsed;
    }
    if !input.proposal_unexpired || !input.approval_unexpired {
        return DispatchAuthDecision::DeniedExpired;
    }
    if !input.has_work {
        return DispatchAuthDecision::DeniedNothingToDispatch;
    }
    if input.active_obligation {
        return DispatchAuthDecision::DeniedActiveObligation;
    }
    if !input.evidence_current {
        return DispatchAuthDecision::DeniedChanged;
    }
    if !input.backend_current {
        return DispatchAuthDecision::DeniedBackendChanged;
    }
    if !input.host_permits {
        return DispatchAuthDecision::DeniedByHost;
    }
    DispatchAuthDecision::Authorize
}

/// Durable state of one external submission (A12).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ObligationPhase {
    /// Committed before the provider was contacted. The job may or may not exist.
    Uncertain,
    /// The provider confirmed the job under a remote identifier.
    Active,
    /// The provider finished with a result.
    Succeeded,
    /// The job failed, or its result was unusable.
    Failed,
    /// The provider confirmed cancellation.
    Cancelled,
    /// The provider definitively refused the submission. No job exists.
    Rejected,
    /// The submission definitively never reached the provider. No job exists.
    Absent,
    /// The provider definitively no longer holds a job or result it once confirmed.
    Lost,
}

impl ObligationPhase {
    /// Whether the job may still be running, which blocks another submission of the same work.
    pub const fn is_open(self) -> bool {
        matches!(self, Self::Uncertain | Self::Active)
    }
}

/// One piece of provider evidence about a submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProviderObservation {
    /// No reply, an ambiguous reply, or a reply that failed validation.
    Unknown,
    /// The job exists and has not finished.
    Running,
    /// The job finished with a result.
    Succeeded,
    /// The job finished with a failure.
    Failed,
    /// The job was cancelled.
    Cancelled,
    /// The provider refused the submission.
    Rejected,
    /// The provider definitively holds no such job.
    Absent,
}

/// Advance an obligation using one provider observation.
///
/// Key invariants (verified by Kani):
/// - `Unknown` never changes a phase, so an uncertain submission stays uncertain.
/// - A closed obligation never becomes open again.
/// - A confirmed job never becomes `Absent` or `Rejected`; if it disappears it is `Lost`.
pub const fn evaluate_obligation_transition(
    phase: ObligationPhase,
    observation: ProviderObservation,
) -> ObligationPhase {
    match (phase, observation) {
        (ObligationPhase::Uncertain, ProviderObservation::Rejected) => ObligationPhase::Rejected,
        (ObligationPhase::Uncertain, ProviderObservation::Absent) => ObligationPhase::Absent,
        (ObligationPhase::Uncertain | ObligationPhase::Active, ProviderObservation::Running) => {
            ObligationPhase::Active
        }
        (ObligationPhase::Uncertain | ObligationPhase::Active, ProviderObservation::Succeeded) => {
            ObligationPhase::Succeeded
        }
        (ObligationPhase::Uncertain | ObligationPhase::Active, ProviderObservation::Failed) => {
            ObligationPhase::Failed
        }
        (ObligationPhase::Uncertain | ObligationPhase::Active, ProviderObservation::Cancelled) => {
            ObligationPhase::Cancelled
        }
        // A finished result that expired at the provider can no longer be collected.
        (ObligationPhase::Active | ObligationPhase::Succeeded, ProviderObservation::Absent) => {
            ObligationPhase::Lost
        }
        _ => phase,
    }
}

/// Facts checked before a provider result enters the catalog (A12, A14, A15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct ExternalDeliveryInput {
    /// Whether the provider reported success.
    pub succeeded: bool,
    /// Whether cancellation was requested before delivery.
    pub cancel_requested: bool,
    /// Whether the current graph reproduces the submitted key from the recorded inputs.
    pub identity_matches: bool,
    /// Whether the output matches the artifact recorded when the job first succeeded.
    pub artifact_matches: bool,
    /// Whether the output satisfies the declared schema and equivalence contract.
    pub output_valid: bool,
    /// Whether a target currently requires exactly this key.
    pub currently_desired: bool,
}

/// Permitted use of a provider result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ExternalDeliveryDecision {
    /// Retain the result and publish it for the target that requires it now.
    Publish,
    /// Retain the result under its own key without publishing it.
    RetainForReuse,
    /// Neither retain nor publish.
    Withhold,
}

/// Decide how a provider result may be used.
///
/// Key invariants (verified by Kani): a cancelled, unidentified, altered or invalid result is
/// always withheld, and only a result required now can be published.
pub const fn evaluate_external_delivery(input: ExternalDeliveryInput) -> ExternalDeliveryDecision {
    if !input.succeeded
        || input.cancel_requested
        || !input.identity_matches
        || !input.artifact_matches
        || !input.output_valid
    {
        return ExternalDeliveryDecision::Withhold;
    }
    if input.currently_desired {
        ExternalDeliveryDecision::Publish
    } else {
        ExternalDeliveryDecision::RetainForReuse
    }
}

#[cfg(any(kani, test))]
const PHASES: [ObligationPhase; 8] = [
    ObligationPhase::Uncertain,
    ObligationPhase::Active,
    ObligationPhase::Succeeded,
    ObligationPhase::Failed,
    ObligationPhase::Cancelled,
    ObligationPhase::Rejected,
    ObligationPhase::Absent,
    ObligationPhase::Lost,
];

#[cfg(any(kani, test))]
const OBSERVATIONS: [ProviderObservation; 7] = [
    ProviderObservation::Unknown,
    ProviderObservation::Running,
    ProviderObservation::Succeeded,
    ProviderObservation::Failed,
    ProviderObservation::Cancelled,
    ProviderObservation::Rejected,
    ProviderObservation::Absent,
];

/// Properties shared by the exhaustive test and the Kani proof.
#[cfg(any(kani, test))]
fn check_transition(phase: ObligationPhase, observation: ProviderObservation) {
    let next = evaluate_obligation_transition(phase, observation);
    if observation == ProviderObservation::Unknown {
        assert_eq!(next, phase);
    }
    if !phase.is_open() {
        assert!(!next.is_open());
        assert!(
            next == phase || (phase, next) == (ObligationPhase::Succeeded, ObligationPhase::Lost)
        );
    }
    // Leaving an open phase takes definitive evidence.
    if phase.is_open() && !next.is_open() {
        assert!(!matches!(
            observation,
            ProviderObservation::Unknown | ProviderObservation::Running
        ));
    }
    // "No job exists" may only be concluded for a job that was never confirmed.
    if matches!(next, ObligationPhase::Absent | ObligationPhase::Rejected) && next != phase {
        assert_eq!(phase, ObligationPhase::Uncertain);
    }
    // Repeating the same observation changes nothing further.
    let again = evaluate_obligation_transition(next, observation);
    assert_eq!(again, next);
}

#[cfg(any(kani, test))]
fn check_dispatch(input: DispatchAuthInput) -> DispatchAuthDecision {
    let decision = evaluate_dispatch_authorization(input);
    let complete = input.proposal_known
        && input.scope_matches
        && input.unused
        && input.proposal_unexpired
        && input.approval_unexpired
        && input.has_work
        && !input.active_obligation
        && input.evidence_current
        && input.backend_current
        && input.host_permits;
    assert_eq!(decision == DispatchAuthDecision::Authorize, complete);
    decision
}

#[cfg(any(kani, test))]
fn check_delivery(input: ExternalDeliveryInput) -> ExternalDeliveryDecision {
    let decision = evaluate_external_delivery(input);
    let usable = input.succeeded
        && !input.cancel_requested
        && input.identity_matches
        && input.artifact_matches
        && input.output_valid;
    assert_ne!(decision == ExternalDeliveryDecision::Withhold, usable);
    assert_eq!(
        decision == ExternalDeliveryDecision::Publish,
        usable && input.currently_desired
    );
    decision
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// Proof 13 (M7): Missing, expired, changed, reused or refused authority never dispatches.
    #[kani::proof]
    fn prove_m7_dispatch_authorization_soundness() {
        let decision = check_dispatch(DispatchAuthInput {
            proposal_known: kani::any(),
            scope_matches: kani::any(),
            unused: kani::any(),
            proposal_unexpired: kani::any(),
            approval_unexpired: kani::any(),
            has_work: kani::any(),
            active_obligation: kani::any(),
            evidence_current: kani::any(),
            backend_current: kani::any(),
            host_permits: kani::any(),
        });
        kani::cover!(decision == DispatchAuthDecision::Authorize);
        kani::cover!(decision == DispatchAuthDecision::DeniedExpired);
        kani::cover!(decision == DispatchAuthDecision::DeniedActiveObligation);
        kani::cover!(decision == DispatchAuthDecision::DeniedByHost);
    }

    /// Proof 14 (M7): Uncertainty is never discarded and a closed obligation never reopens.
    #[kani::proof]
    fn prove_m7_obligation_transition_soundness() {
        let phase: usize = kani::any();
        let observation: usize = kani::any();
        kani::assume(phase < PHASES.len() && observation < OBSERVATIONS.len());
        check_transition(PHASES[phase], OBSERVATIONS[observation]);
        let next = evaluate_obligation_transition(PHASES[phase], OBSERVATIONS[observation]);
        kani::cover!(next == ObligationPhase::Uncertain);
        kani::cover!(next == ObligationPhase::Lost);
        kani::cover!(next == ObligationPhase::Absent);
    }

    /// Proof 15 (M7): Cancelled, unidentified, altered or invalid results are never used.
    #[kani::proof]
    fn prove_m7_external_delivery_soundness() {
        let decision = check_delivery(ExternalDeliveryInput {
            succeeded: kani::any(),
            cancel_requested: kani::any(),
            identity_matches: kani::any(),
            artifact_matches: kani::any(),
            output_valid: kani::any(),
            currently_desired: kani::any(),
        });
        kani::cover!(decision == ExternalDeliveryDecision::Publish);
        kani::cover!(decision == ExternalDeliveryDecision::RetainForReuse);
        kani::cover!(decision == ExternalDeliveryDecision::Withhold);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhaustive_m7_dispatch_authorization_all_1024_states() {
        let mut authorized = 0;
        for mask in 0u16..(1 << 10) {
            let b = |i: u16| mask & (1 << i) != 0;
            let decision = check_dispatch(DispatchAuthInput {
                proposal_known: b(0),
                scope_matches: b(1),
                unused: b(2),
                proposal_unexpired: b(3),
                approval_unexpired: b(4),
                has_work: b(5),
                active_obligation: b(6),
                evidence_current: b(7),
                backend_current: b(8),
                host_permits: b(9),
            });
            authorized += usize::from(decision == DispatchAuthDecision::Authorize);
        }
        assert_eq!(authorized, 1);
    }

    #[test]
    fn exhaustive_m7_obligation_transitions_all_56_pairs() {
        for phase in PHASES {
            for observation in OBSERVATIONS {
                check_transition(phase, observation);
            }
        }
        // Every phase except the write-ahead one is reachable from it by evidence.
        let mut seen = vec![ObligationPhase::Uncertain];
        for _ in 0..PHASES.len() {
            for phase in seen.clone() {
                for observation in OBSERVATIONS {
                    let next = evaluate_obligation_transition(phase, observation);
                    if !seen.contains(&next) {
                        seen.push(next);
                    }
                }
            }
        }
        assert_eq!(seen.len(), PHASES.len());
    }

    #[test]
    fn exhaustive_m7_delivery_all_64_states() {
        let mut published = 0;
        let mut retained = 0;
        for mask in 0u8..(1 << 6) {
            let b = |i: u8| mask & (1 << i) != 0;
            match check_delivery(ExternalDeliveryInput {
                succeeded: b(0),
                cancel_requested: b(1),
                identity_matches: b(2),
                artifact_matches: b(3),
                output_valid: b(4),
                currently_desired: b(5),
            }) {
                ExternalDeliveryDecision::Publish => published += 1,
                ExternalDeliveryDecision::RetainForReuse => retained += 1,
                ExternalDeliveryDecision::Withhold => {}
            }
        }
        assert_eq!((published, retained), (1, 1));
    }
}
