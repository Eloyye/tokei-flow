//! Pure, side-effect-free decision predicates governing dependency readiness,
//! cache reuse eligibility, conflict detection, and change pruning.
//!
//! These functions are called directly by [`crate::Engine`] during both
//! planning and synchronous evaluation. Keeping them pure, total, and
//! allocation-free allows exhaustive unit testing, property-based testing,
//! and selective formal verification (such as Kani proof harnesses) over the
//! exact production decision logic.

mod external;

pub use external::{
    DispatchAuthDecision, DispatchAuthInput, ExternalDeliveryDecision, ExternalDeliveryInput,
    ObligationPhase, ProviderObservation, evaluate_dispatch_authorization,
    evaluate_external_delivery, evaluate_obligation_transition,
};

use crate::computation::PortKind;
use crate::policy::Priority;

/// Condensed availability outcome of a single port's upstream dependency.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PortUpstreamOutcome {
    /// Upstream value is resolved and available.
    Available,
    /// Optional port is explicitly, intentionally absent.
    IntentionallyAbsent,
    /// Upstream input is requested but unavailable or pending.
    Unavailable,
    /// Upstream input or computation failed.
    Failed,
    /// Upstream computation has not yet run (planning only).
    Deferred,
}

/// Readiness verdict for a single input port.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PortReadiness {
    /// Port is satisfied with a concrete available value.
    ReadyAvailable,
    /// Optional port is satisfied as intentionally absent.
    ReadyIntentionallyAbsent,
    /// Port awaits an upstream computation that must execute first.
    Deferred,
    /// Required port was marked intentionally absent (disallowed).
    BlockedRequiredAbsent,
    /// Port depends on unavailable/pending evidence (never coerced to absent).
    BlockedUnavailable,
    /// Port depends on failed evidence (never coerced to absent).
    BlockedFailed,
}

impl PortReadiness {
    /// Returns `true` if this port blocks evaluation.
    pub const fn is_blocked(self) -> bool {
        matches!(
            self,
            Self::BlockedRequiredAbsent | Self::BlockedUnavailable | Self::BlockedFailed
        )
    }

    /// Returns `true` if this port is ready (available or valid optional absence).
    pub const fn is_ready(self) -> bool {
        matches!(self, Self::ReadyAvailable | Self::ReadyIntentionallyAbsent)
    }
}

/// Evaluate whether a single port is ready, deferred, or blocked.
///
/// Key invariants:
/// - Required ports are NEVER satisfied by `IntentionallyAbsent`, `Unavailable`, or `Failed`.
/// - Optional ports NEVER silently coerce `Unavailable` or `Failed` into `IntentionallyAbsent`.
/// - `ReadyIntentionallyAbsent` occurs if and only if `port_kind == Optional` and
///   `upstream == IntentionallyAbsent`.
pub const fn evaluate_port_readiness(
    port_kind: PortKind,
    upstream: PortUpstreamOutcome,
) -> PortReadiness {
    match (port_kind, upstream) {
        (_, PortUpstreamOutcome::Available) => PortReadiness::ReadyAvailable,
        (PortKind::Optional, PortUpstreamOutcome::IntentionallyAbsent) => {
            PortReadiness::ReadyIntentionallyAbsent
        }
        (PortKind::Required, PortUpstreamOutcome::IntentionallyAbsent) => {
            PortReadiness::BlockedRequiredAbsent
        }
        (_, PortUpstreamOutcome::Unavailable) => PortReadiness::BlockedUnavailable,
        (_, PortUpstreamOutcome::Failed) => PortReadiness::BlockedFailed,
        (_, PortUpstreamOutcome::Deferred) => PortReadiness::Deferred,
    }
}

/// Aggregate readiness across all ports of a computation node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AggregateReadiness {
    /// Every declared port is ready for key construction and lookup/execution.
    Ready,
    /// No port is blocked, and at least one port awaits an unexecuted upstream node.
    Deferred,
    /// At least one port is blocked (blocking strictly dominates deferral).
    Blocked,
}

/// Combine per-port readiness verdicts into a node-level readiness verdict.
///
/// Blocking strictly dominates deferral: if port A is blocked and port B is
/// deferred, the node is [`AggregateReadiness::Blocked`].
pub fn aggregate_node_readiness(ports: &[PortReadiness]) -> AggregateReadiness {
    let mut saw_deferred = false;
    for &port in ports {
        if port.is_blocked() {
            return AggregateReadiness::Blocked;
        }
        if matches!(port, PortReadiness::Deferred) {
            saw_deferred = true;
        }
    }
    if saw_deferred {
        AggregateReadiness::Deferred
    } else {
        AggregateReadiness::Ready
    }
}

/// Inputs to the pure cache-reuse eligibility predicate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct ReuseCheckInput {
    /// Whether caching is enabled by the computation's [`crate::CachePolicy`].
    pub cache_enabled: bool,
    /// Whether the caller explicitly requested forced recomputation.
    pub force_recompute: bool,
    /// Whether an entry exists in the catalog for this [`crate::ComputationKey`].
    pub entry_present: bool,
    /// Whether the catalog entry for this key is marked conflicted/disputed.
    pub entry_conflicted: bool,
    /// Whether the catalog entry's key matches the requested computation key.
    pub keys_match: bool,
    /// Whether workspace boundaries match.
    pub workspaces_match: bool,
    /// Whether computation kinds match.
    pub kinds_match: bool,
    /// Whether semantic algorithm versions match.
    pub versions_match: bool,
    /// Whether output schemas match.
    pub schemas_match: bool,
    /// Whether equivalence contracts match.
    pub contracts_match: bool,
    /// Whether all recorded dependency effective digests match current inputs.
    pub all_dependencies_match: bool,
}

/// Why a cache entry could not be reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ReuseMissCause {
    /// Computation opted out of caching via [`crate::CachePolicy::Disabled`].
    CacheDisabled,
    /// Caller explicitly forced recomputation.
    ForcedRecomputation,
    /// No matching validated entry exists in the catalog.
    NotInCatalog,
    /// An entry existed, but one or more compatibility predicates failed.
    IncompatibleEvidence,
}

/// Result of checking whether an existing catalog entry can satisfy a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ReuseCheckOutcome {
    /// Validated compatible evidence may be reused safely.
    Reuse,
    /// Key is quarantined due to previously observed conflicting outputs.
    BlockedByConflict,
    /// Reuse is not permitted; computation must execute.
    Miss(ReuseMissCause),
}

/// Decide whether a cached entry is legally reusable.
///
/// Key invariants:
/// - A conflicted/disputed entry NEVER yields [`ReuseCheckOutcome::Reuse`]; it
///   returns [`ReuseCheckOutcome::BlockedByConflict`] (even when forced, until
///   explicitly cleared/invalidated).
/// - [`ReuseCheckOutcome::Reuse`] is returned if and only if caching is enabled,
///   recomputation is not forced, an unconflicted entry exists, AND every
///   compatibility check (key, workspace, kind, version, schema, contract, and
///   all dependencies) succeeds.
pub const fn evaluate_cache_reuse(input: ReuseCheckInput) -> ReuseCheckOutcome {
    if input.entry_present && input.entry_conflicted {
        return ReuseCheckOutcome::BlockedByConflict;
    }
    if input.force_recompute {
        return ReuseCheckOutcome::Miss(ReuseMissCause::ForcedRecomputation);
    }
    if !input.cache_enabled {
        return ReuseCheckOutcome::Miss(ReuseMissCause::CacheDisabled);
    }
    if !input.entry_present {
        return ReuseCheckOutcome::Miss(ReuseMissCause::NotInCatalog);
    }
    if input.keys_match
        && input.workspaces_match
        && input.kinds_match
        && input.versions_match
        && input.schemas_match
        && input.contracts_match
        && input.all_dependencies_match
    {
        ReuseCheckOutcome::Reuse
    } else {
        ReuseCheckOutcome::Miss(ReuseMissCause::IncompatibleEvidence)
    }
}

/// Outcome of comparing two validated outputs that may share a computation key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ConflictCheckResult {
    /// The two observations belong to different computation keys.
    DistinctKeys,
    /// Same computation key and exact canonical output content match.
    Consistent,
    /// Same computation key produced distinct exact output payloads (disputed!).
    Conflict,
}

/// Check whether two outputs for a deterministic key conflict (M0-Q2).
///
/// Matching [`crate::ComputationKey`]s alone NEVER establish output equivalence:
/// if exact content digests differ (such as fresh `f64` vs restored `f32`),
/// this predicate reports [`ConflictCheckResult::Conflict`].
pub const fn check_evidence_conflict(
    keys_match: bool,
    exact_content_matches: bool,
) -> ConflictCheckResult {
    if !keys_match {
        ConflictCheckResult::DistinctKeys
    } else if exact_content_matches {
        ConflictCheckResult::Consistent
    } else {
        ConflictCheckResult::Conflict
    }
}

/// Change-propagation classification along a single dependency edge.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EdgePropagation {
    /// Upstream did not change and was not re-executed since the consumer's last binding.
    Unchanged,
    /// Upstream was reconsidered/re-executed, yet its effective output remained
    /// equivalent under the declared contract: propagation stops along this edge.
    Pruned,
    /// Upstream's effective output changed (or no prior binding existed): must propagate.
    Propagated,
}

/// Inputs to [`evaluate_edge_propagation`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct EdgePropagationInput {
    /// Whether the consumer node has a prior validated binding to compare against.
    pub has_prior_binding: bool,
    /// Whether the upstream node was reconsidered or executed in this pass.
    pub upstream_reconsidered: bool,
    /// Whether the upstream node completed validly.
    pub upstream_completed: bool,
    /// Whether the upstream equivalence contract matches the prior binding's contract.
    pub contracts_match: bool,
    /// Whether the effective equivalence digest matches the prior binding's digest.
    pub effective_digest_matches: bool,
}

/// Decide whether change propagation stops (prunes) along a dependency edge.
///
/// Pruning requires:
/// 1. The consumer has a prior binding to compare against.
/// 2. The upstream node was reconsidered/executed in this pass.
/// 3. The upstream completed validly.
/// 4. The upstream equivalence contract matches the prior binding's contract.
/// 5. The new effective [`crate::EquivalenceDigest`] equals the prior binding's digest.
pub const fn evaluate_edge_propagation(input: EdgePropagationInput) -> EdgePropagation {
    if !input.has_prior_binding || !input.upstream_completed {
        return EdgePropagation::Propagated;
    }
    if input.contracts_match && input.effective_digest_matches {
        if input.upstream_reconsidered {
            EdgePropagation::Pruned
        } else {
            EdgePropagation::Unchanged
        }
    } else {
        EdgePropagation::Propagated
    }
}

/// Combined propagation decision across all incoming edges of a consumer node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NodePropagation {
    /// No incoming edges changed or required reconsideration.
    Unchanged,
    /// At least one incoming edge was reconsidered upstream, and ALL such edges
    /// pruned with equivalent effective outputs (zero propagated changes).
    AllChangesPruned,
    /// At least one incoming edge propagated a genuine effective change.
    MustReconsider,
}

/// Aggregate per-edge propagation verdicts for a consumer node.
///
/// Key invariant: pruning on one port NEVER silences an independently
/// propagated change on another port.
pub fn aggregate_node_propagation(edges: &[EdgePropagation]) -> NodePropagation {
    let mut saw_pruned = false;
    for &edge in edges {
        match edge {
            EdgePropagation::Propagated => return NodePropagation::MustReconsider,
            EdgePropagation::Pruned => saw_pruned = true,
            EdgePropagation::Unchanged => {}
        }
    }
    if saw_pruned {
        NodePropagation::AllChangesPruned
    } else {
        NodePropagation::Unchanged
    }
}

/// Inputs to the pure M3 publication authority predicate (RFC 0001 §5).
///
/// Governs whether a completed computation attempt may become the target's
/// authoritative current binding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct PublicationCheckInput {
    /// Whether the attempt's [`crate::SessionEpoch`] matches the coordinator's active epoch.
    pub epoch_matches: bool,
    /// Whether the attempt's [`crate::Generation`] matches the target's current desired generation.
    pub generation_matches: bool,
    /// Whether the attempt's [`crate::ComputationKey`] matches the target's current desired key.
    pub key_matches: bool,
    /// Whether the attempt is the authorized active attempt for this target/generation.
    pub attempt_matches: bool,
    /// Whether the attempt was explicitly cancelled.
    pub is_cancelled: bool,
    /// Whether the attempt ran with provisional/preview inputs (never promotable to current).
    pub is_provisional: bool,
    /// Whether the output passed schema and equivalence validation.
    pub output_valid: bool,
    /// Whether recording the output triggered a deterministic evidence conflict.
    pub has_conflict: bool,
}

/// Verdict deciding whether a completed attempt may publish as a target's current result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PublicationDecision {
    /// Attempt is authorized to publish as the target's validated current binding.
    PublishCurrent,
    /// Rejected because the attempt was explicitly cancelled.
    RejectedCancelled,
    /// Rejected because a provisional preview can never publish as current.
    RejectedProvisional,
    /// Rejected because the output failed schema or equivalence validation.
    RejectedInvalidOutput,
    /// Rejected because the output conflicted with existing evidence for the same key.
    RejectedConflict,
    /// Rejected because the attempt belongs to a different session epoch.
    RejectedStaleEpoch,
    /// Rejected because the target advanced to a newer generation (e.g. edit or undo).
    RejectedStaleGeneration,
    /// Rejected because the target's desired computation key no longer matches.
    RejectedKeyMismatch,
    /// Rejected because another attempt owns the target's active execution.
    RejectedAttemptMismatch,
}

/// Decide whether a completed attempt is authorized to publish as a target's current result.
///
/// Key invariants (verified by Kani):
/// - [`PublicationDecision::PublishCurrent`] is returned if and only if epoch, generation,
///   computation key, and attempt all match, the attempt is neither cancelled nor provisional,
///   and the output is valid and conflict-free.
/// - Explicitly cancelled attempts NEVER publish as current.
/// - Provisional previews NEVER publish as current (a provisional label can never simply be removed).
/// - Stale generations (including `A -> B -> A` late completions) NEVER publish as current.
pub const fn evaluate_publication_authority(input: PublicationCheckInput) -> PublicationDecision {
    if input.is_cancelled {
        return PublicationDecision::RejectedCancelled;
    }
    if input.is_provisional {
        return PublicationDecision::RejectedProvisional;
    }
    if !input.output_valid {
        return PublicationDecision::RejectedInvalidOutput;
    }
    if input.has_conflict {
        return PublicationDecision::RejectedConflict;
    }
    if !input.epoch_matches {
        return PublicationDecision::RejectedStaleEpoch;
    }
    if !input.generation_matches {
        return PublicationDecision::RejectedStaleGeneration;
    }
    if !input.key_matches {
        return PublicationDecision::RejectedKeyMismatch;
    }
    if !input.attempt_matches {
        return PublicationDecision::RejectedAttemptMismatch;
    }
    PublicationDecision::PublishCurrent
}

/// Inputs to the pure M3 preview eligibility predicate (RFC 0001 §5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct PreviewEligibilityInput {
    /// Whether the consumer requested `ReadMode::Preview` (`false` for strict reads/exports).
    pub preview_mode_requested: bool,
    /// Whether the target declared an explicit preview rule covering the stale port(s).
    pub preview_rule_enabled: bool,
    /// Whether the stale upstream state (pending/running or failed) is allowed by the rule.
    pub upstream_state_eligible: bool,
    /// Whether prior validated evidence exists for the stale upstream.
    pub prior_evidence_exists: bool,
    /// Whether the prior validated evidence is free of deterministic conflicts.
    pub prior_not_conflicted: bool,
    /// Whether workspace boundaries match.
    pub workspace_matches: bool,
    /// Whether semantic scope/view/selection compatibility matches.
    pub scope_matches: bool,
    /// Whether schema, model/kind, version, and equivalence contract match.
    pub schema_and_contract_matches: bool,
    /// Whether all non-previewed required ports are satisfied with current inputs.
    pub other_ports_ready: bool,
}

/// Verdict deciding whether a consumer may receive a marked provisional preview.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PreviewEligibility {
    /// Eligible to serve or compute a marked provisional preview (never current).
    EligibleProvisional,
    /// Strict reads/exports never receive provisional previews.
    IneligibleStrictMode,
    /// No explicit opt-in preview rule covers this target or upstream state.
    IneligibleNoRule,
    /// Missing, conflicted, or incompatible prior evidence, or other required inputs unavailable.
    IneligibleEvidence,
}

/// Decide whether a consumer may receive a provisional preview using prior validated evidence.
///
/// Key invariants (verified by Kani):
/// - Strict mode (`preview_mode_requested == false`) ALWAYS returns `IneligibleStrictMode`.
/// - Conflicted, incompatible, or missing prior evidence NEVER yields `EligibleProvisional`.
/// - `EligibleProvisional` holds if and only if every compatibility and policy check passes.
pub const fn evaluate_preview_eligibility(input: PreviewEligibilityInput) -> PreviewEligibility {
    if !input.preview_mode_requested {
        return PreviewEligibility::IneligibleStrictMode;
    }
    if !input.preview_rule_enabled || !input.upstream_state_eligible {
        return PreviewEligibility::IneligibleNoRule;
    }
    if input.prior_evidence_exists
        && input.prior_not_conflicted
        && input.workspace_matches
        && input.scope_matches
        && input.schema_and_contract_matches
        && input.other_ports_ready
    {
        PreviewEligibility::EligibleProvisional
    } else {
        PreviewEligibility::IneligibleEvidence
    }
}

/// Inputs to the pure M3 failure-retry eligibility predicate (RFC 0001 §5, Q42, A15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct RetryCheckInput {
    /// Whether the caller explicitly requested a retry.
    pub explicit_caller_retry: bool,
    /// Whether the recorded failure is explicitly marked as a safe temporary failure.
    pub failure_is_retryable: bool,
    /// Whether automatic retries remain under the configured retry budget.
    pub auto_retries_remaining: bool,
    /// Whether a compatible attempt is already queued or running for this key.
    pub active_attempt_exists: bool,
    /// Whether this computation key is quarantined due to deterministic conflict.
    pub is_conflicted: bool,
    /// Whether active demand exists for this computation.
    pub has_demand: bool,
}

/// Verdict deciding how to handle a failed computation on automatic failure or explicit retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RetryDecision {
    /// Start exactly one new execution attempt.
    StartNewAttempt,
    /// Attach to the already-active compatible attempt instead of starting a second one.
    CoalesceWithActive,
    /// Preserve the failure state without starting work.
    KeepFailed,
    /// Key is quarantined by conflict; explicit invalidation is required before retrying.
    BlockedByConflict,
}

/// Decide whether a failed computation should start a new attempt, coalesce, or stay failed.
///
/// Key invariants (verified by Kani):
/// - Quarantined conflicts always block retries (`BlockedByConflict`).
/// - Non-retryable failures never auto-retry without an explicit caller retry.
/// - When an active compatible attempt already exists, callers coalesce (`CoalesceWithActive`)
///   so an explicit retry starts at most one new attempt (A15).
pub const fn evaluate_retry_eligibility(input: RetryCheckInput) -> RetryDecision {
    if input.is_conflicted {
        return RetryDecision::BlockedByConflict;
    }
    let allowed = input.explicit_caller_retry
        || (input.failure_is_retryable && input.auto_retries_remaining && input.has_demand);
    if !allowed {
        return RetryDecision::KeepFailed;
    }
    if input.active_attempt_exists {
        RetryDecision::CoalesceWithActive
    } else {
        RetryDecision::StartNewAttempt
    }
}

/// Inputs to the pure M3 artifact-retention predicate on attempt completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct RetentionCheckInput {
    /// Whether the produced output passed schema and equivalence validation.
    pub output_valid: bool,
    /// Whether the computation's cache policy permits in-memory caching.
    pub cache_enabled: bool,
    /// Whether the attempt used provisional inputs (preview-only).
    pub is_provisional: bool,
    /// Whether the attempt was explicitly cancelled.
    pub is_cancelled: bool,
    /// Whether the attempt retains permission to store validated evidence
    /// (still active OR superseded under `SupersessionPolicy::CompleteForReuse`).
    pub retention_permitted: bool,
}

/// Where (if anywhere) a completed attempt's validated artifact may be retained.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RetentionDecision {
    /// Record into the authoritative validated in-memory catalog.
    RetainInCatalog,
    /// Record into the separate, bounded provisional preview cache only.
    RetainInPreviewCache,
    /// Discard the output without caching it.
    Discard,
}

/// Decide whether a completed attempt's output may be retained in the catalog,
/// preview cache, or discarded.
///
/// Key invariants (verified by Kani):
/// - Cancelled or invalid outputs are NEVER retained anywhere.
/// - Provisional outputs NEVER enter the authoritative [`crate::Catalog`].
/// - Authoritative catalog retention requires valid, non-cancelled, non-provisional,
///   cache-enabled output with retention permission.
pub const fn evaluate_retention_authority(input: RetentionCheckInput) -> RetentionDecision {
    if !input.output_valid || input.is_cancelled || !input.retention_permitted {
        return RetentionDecision::Discard;
    }
    if input.is_provisional {
        RetentionDecision::RetainInPreviewCache
    } else if input.cache_enabled {
        RetentionDecision::RetainInCatalog
    } else {
        RetentionDecision::Discard
    }
}

/// Summary of one queued attempt candidate inside a pool ready queue (M6, Q40, Q41, Q43).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueCandidate {
    /// True if this queued attempt is purely speculative prefetch (no real demand attached).
    pub is_speculative: bool,
    /// Current effective demand priority (ignored when `is_speculative == true`).
    pub priority: Priority,
    /// Strictly unique monotonic enqueue sequence ticket (smaller = enqueued earlier).
    pub enqueue_seq: u64,
    /// Number of dispatches in this pool since this attempt entered the queue.
    pub waited_dispatches: u64,
}

/// Pool-level scheduling state for selecting the next queued job (M6, Q40, Q41, Q43).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolSchedulingState {
    /// Number of dispatches before a waiting demand job ages up one priority rank (`0` disables aging).
    pub aging_quantum: u64,
    /// Whether admitting another speculative attempt is permitted under pool and global caps.
    pub speculative_slot_available: bool,
}

/// Compute the aged effective priority rank for a non-speculative demand job.
///
/// With `aging_quantum > 0`, waiting `3 * aging_quantum` dispatches lifts even
/// `Priority::Background` (rank 0) to at least `Priority::Critical` (rank 3),
/// guaranteeing bounded wait and zero starvation for demand work.
pub const fn effective_demand_rank(
    priority: Priority,
    waited_dispatches: u64,
    aging_quantum: u64,
) -> u64 {
    let base = priority.rank() as u64;
    let max_rank = Priority::Critical.rank() as u64;
    let boost = match waited_dispatches.checked_div(aging_quantum) {
        Some(q) => q,
        None => 0,
    };
    let aged = base.saturating_add(boost);
    if aged > max_rank { max_rank } else { aged }
}

/// Select the index of the next queued attempt to dispatch from a pool ready queue.
///
/// Key invariants (verified by Kani):
/// - Any non-speculative demand job STRICTLY dominates every speculative prefetch job.
/// - Among demand jobs, higher `effective_demand_rank` wins; ties break by oldest `enqueue_seq` (FIFO).
/// - With `aging_quantum > 0`, no demand job can starve indefinitely under higher-priority bursts.
/// - Speculative jobs are selected ONLY when zero demand jobs are waiting AND `speculative_slot_available`
///   is true, in FIFO `enqueue_seq` order.
pub fn select_next_queued_index(
    candidates: &[QueueCandidate],
    state: PoolSchedulingState,
) -> Option<usize> {
    let mut best_demand: Option<(usize, u64, u64)> = None;
    for (idx, c) in candidates.iter().enumerate() {
        if c.is_speculative {
            continue;
        }
        let rank = effective_demand_rank(c.priority, c.waited_dispatches, state.aging_quantum);
        let better = match best_demand {
            None => true,
            Some((_, best_rank, best_seq)) => {
                rank > best_rank || (rank == best_rank && c.enqueue_seq < best_seq)
            }
        };
        if better {
            best_demand = Some((idx, rank, c.enqueue_seq));
        }
    }
    if let Some((idx, _, _)) = best_demand {
        return Some(idx);
    }

    if !state.speculative_slot_available {
        return None;
    }

    let mut best_spec: Option<(usize, u64)> = None;
    for (idx, c) in candidates.iter().enumerate() {
        if !c.is_speculative {
            continue;
        }
        let better = match best_spec {
            None => true,
            Some((_, best_seq)) => c.enqueue_seq < best_seq,
        };
        if better {
            best_spec = Some((idx, c.enqueue_seq));
        }
    }
    best_spec.map(|(idx, _)| idx)
}

/// Select a purely speculative queued job to evict when real interactive demand arrives
/// at a saturated pool queue (choosing the newest/furthest speculative entry by `enqueue_seq`).
///
/// Key invariant (verified by Kani): NEVER selects a non-speculative demand job.
pub fn select_speculative_eviction_index(candidates: &[QueueCandidate]) -> Option<usize> {
    let mut victim: Option<(usize, u64)> = None;
    for (idx, c) in candidates.iter().enumerate() {
        if !c.is_speculative {
            continue;
        }
        let worse = match victim {
            None => true,
            Some((_, victim_seq)) => c.enqueue_seq > victim_seq,
        };
        if worse {
            victim = Some((idx, c.enqueue_seq));
        }
    }
    victim.map(|(idx, _)| idx)
}

/// Inputs to the pure M6 speculative prefetch authorization predicate (Q41, A17).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct PrefetchAuthInput {
    /// Whether the target node explicitly opted in via `NodePolicy::allow_speculative`.
    pub allow_speculative: bool,
    /// Whether the node can only be produced by an approved external submission (M7, A11).
    pub requires_external: bool,
    /// Whether the target node uses `ExecutionPolicy::Manual` (which blocks silent prefetch).
    pub is_manual_policy: bool,
    /// Whether the node's cache policy retains results in memory (`InMemory` or `Combined`).
    pub memory_cache_enabled: bool,
    /// Whether the node's pool and global config allow speculative execution (`max_speculative > 0`).
    pub pool_speculative_allowed: bool,
    /// Whether all required inputs and upstream values are currently ready.
    pub inputs_ready: bool,
    /// Whether the computation key is quarantined due to deterministic conflict.
    pub is_conflicted: bool,
    /// Whether the computation key currently has a latched failure.
    pub has_latched_failure: bool,
    /// Whether a validated compatible result is already cached.
    pub already_cached: bool,
    /// Whether an active compatible attempt is already queued or running.
    pub already_in_flight: bool,
    /// Whether global and pool speculative queue budgets have room.
    pub speculative_budget_available: bool,
}

/// Authorization verdict for a bounded speculative prefetch request (M6, Q41, A17).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PrefetchAuthDecision {
    /// Admit a new low-priority speculative execution attempt.
    Admit,
    /// Validated result is already cached; zero work required.
    AlreadyCached,
    /// Compatible attempt is already queued or running; coalesce without starting duplicate work.
    CoalesceInFlight,
    /// Denied because external work always needs an approved proposal (M7).
    DeniedRequiresAuthorization,
    /// Denied because the node did not explicitly opt into speculative prefetch.
    DeniedNotAuthorized,
    /// Denied because `ExecutionPolicy::Manual` forbids silent speculative execution.
    DeniedManualPolicy,
    /// Denied because the node does not retain results in memory (avoids wasted work and disk writes).
    DeniedNotMemoryCached,
    /// Denied because the target pool or coordinator disallows speculative work.
    DeniedPoolDisallowed,
    /// Denied because the computation key is quarantined due to conflict.
    DeniedConflicted,
    /// Denied because the computation has a latched failure.
    DeniedLatchedFailure,
    /// Denied because required inputs or upstream nodes are not ready.
    DeniedNotReady,
    /// Dropped because speculative concurrency/queue bounds are full.
    DroppedBudget,
}

/// Decide whether a speculative prefetch request is authorized to admit new work.
///
/// Key invariants (verified by Kani):
/// - `Admit` is returned if and only if the node runs locally, explicitly opted in
///   (`allow_speculative`), is NOT `Manual`, has memory caching enabled, its pool allows speculative work, inputs are
///   ready, there is no conflict or latched failure, no cached or in-flight result exists,
///   and speculative queue budget is available.
/// - External nodes, manual policies, unauthorized nodes, uncached/persistent-only nodes, and conflicted keys
///   NEVER return `Admit`.
pub const fn evaluate_prefetch_authorization(input: PrefetchAuthInput) -> PrefetchAuthDecision {
    if input.is_conflicted {
        return PrefetchAuthDecision::DeniedConflicted;
    }
    if !input.inputs_ready {
        return PrefetchAuthDecision::DeniedNotReady;
    }
    if input.already_cached {
        return PrefetchAuthDecision::AlreadyCached;
    }
    if input.already_in_flight {
        return PrefetchAuthDecision::CoalesceInFlight;
    }
    if input.requires_external {
        return PrefetchAuthDecision::DeniedRequiresAuthorization;
    }
    if input.is_manual_policy {
        return PrefetchAuthDecision::DeniedManualPolicy;
    }
    if !input.allow_speculative {
        return PrefetchAuthDecision::DeniedNotAuthorized;
    }
    if !input.memory_cache_enabled {
        return PrefetchAuthDecision::DeniedNotMemoryCached;
    }
    if input.has_latched_failure {
        return PrefetchAuthDecision::DeniedLatchedFailure;
    }
    if !input.pool_speculative_allowed {
        return PrefetchAuthDecision::DeniedPoolDisallowed;
    }
    if !input.speculative_budget_available {
        return PrefetchAuthDecision::DroppedBudget;
    }
    PrefetchAuthDecision::Admit
}

/// Inputs to the pure M6 storage-isolation retention predicate (Q37, Q41, Roadmap M6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct M6RetentionInput {
    /// Whether the output passed schema and equivalence validation.
    pub output_valid: bool,
    /// Whether the attempt was explicitly cancelled.
    pub is_cancelled: bool,
    /// Whether retention is permitted (active or `CompleteForReuse` supersession).
    pub retention_permitted: bool,
    /// Whether this attempt ran inside an uncommitted transient preview scope.
    pub is_transient: bool,
    /// Whether this attempt computed a stale-upstream provisional preview.
    pub is_provisional: bool,
    /// Whether this attempt remained purely speculative (never promoted to real demand).
    pub is_speculative: bool,
    /// Whether the node's cache policy enables the in-memory tier (`InMemory` or `Combined`).
    pub memory_cache_enabled: bool,
    /// Whether the node's cache policy enables the persistent durable tier (`Persistent` or `Combined`).
    pub persistent_cache_enabled: bool,
}

/// Storage destination permitted for a completed attempt (M6, Q37, Q41).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum M6RetentionDecision {
    /// Retain in both the validated in-memory catalog and durable persistent storage.
    RetainMemoryAndPersistent,
    /// Retain in durable persistent storage only (committed `CachePolicy::Persistent`).
    RetainPersistentOnly,
    /// Retain in the validated in-memory catalog only (never writes to durable storage).
    RetainMemoryCatalogOnly,
    /// Retain ONLY in the separate bounded LRU preview cache (never catalog or durable storage).
    RetainPreviewCacheOnly,
    /// Discard without retaining anywhere.
    Discard,
}

impl M6RetentionDecision {
    /// True if this decision permits writing to durable persistent storage.
    pub const fn writes_persistent_storage(self) -> bool {
        matches!(
            self,
            Self::RetainMemoryAndPersistent | Self::RetainPersistentOnly
        )
    }

    /// True if this decision permits writing to the authoritative catalog.
    pub const fn writes_authoritative_catalog(self) -> bool {
        matches!(
            self,
            Self::RetainMemoryAndPersistent
                | Self::RetainPersistentOnly
                | Self::RetainMemoryCatalogOnly
        )
    }
}

/// Decide where a completed attempt's validated artifact may be retained across memory,
/// durable persistent storage, and the bounded preview cache.
///
/// Key invariants (verified by Kani):
/// - Cancelled, invalid, or unpermitted outputs ALWAYS return `Discard`.
/// - Transient edit outputs (`is_transient == true`) NEVER write to the authoritative
///   catalog and NEVER write to persistent storage.
/// - Provisional preview outputs (`is_provisional == true`) NEVER write to the authoritative
///   catalog and NEVER write to persistent storage.
/// - Purely speculative prefetch outputs (`is_speculative == true`) NEVER write to
///   persistent storage (memory-only catalog when memory caching is enabled).
pub const fn evaluate_m6_retention(input: M6RetentionInput) -> M6RetentionDecision {
    if !input.output_valid || input.is_cancelled || !input.retention_permitted {
        return M6RetentionDecision::Discard;
    }
    if input.is_transient {
        if input.memory_cache_enabled || input.persistent_cache_enabled {
            return M6RetentionDecision::RetainPreviewCacheOnly;
        }
        return M6RetentionDecision::Discard;
    }
    if input.is_provisional {
        return M6RetentionDecision::RetainPreviewCacheOnly;
    }
    if input.is_speculative {
        if input.memory_cache_enabled {
            return M6RetentionDecision::RetainMemoryCatalogOnly;
        }
        return M6RetentionDecision::Discard;
    }
    match (input.memory_cache_enabled, input.persistent_cache_enabled) {
        (true, true) => M6RetentionDecision::RetainMemoryAndPersistent,
        (false, true) => M6RetentionDecision::RetainPersistentOnly,
        (true, false) => M6RetentionDecision::RetainMemoryCatalogOnly,
        (false, false) => M6RetentionDecision::Discard,
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    fn any_port_kind() -> PortKind {
        if kani::any() {
            PortKind::Required
        } else {
            PortKind::Optional
        }
    }

    fn any_upstream_outcome() -> PortUpstreamOutcome {
        match kani::any::<u8>() % 5 {
            0 => PortUpstreamOutcome::Available,
            1 => PortUpstreamOutcome::IntentionallyAbsent,
            2 => PortUpstreamOutcome::Unavailable,
            3 => PortUpstreamOutcome::Failed,
            _ => PortUpstreamOutcome::Deferred,
        }
    }

    fn any_edge_propagation() -> EdgePropagation {
        match kani::any::<u8>() % 3 {
            0 => EdgePropagation::Unchanged,
            1 => EdgePropagation::Pruned,
            _ => EdgePropagation::Propagated,
        }
    }

    /// Proof 1: Required inputs can never be satisfied by missing, unavailable,
    /// failed, or absent evidence; optional unavailable/failed inputs can never
    /// silently coerce to `ReadyIntentionallyAbsent`.
    #[kani::proof]
    fn prove_port_readiness_soundness() {
        let kind = any_port_kind();
        let upstream = any_upstream_outcome();
        let verdict = evaluate_port_readiness(kind, upstream);

        if matches!(kind, PortKind::Required)
            && !matches!(
                upstream,
                PortUpstreamOutcome::Available | PortUpstreamOutcome::Deferred
            )
        {
            assert!(verdict.is_blocked());
            assert!(!verdict.is_ready());
        }

        if matches!(
            upstream,
            PortUpstreamOutcome::Unavailable | PortUpstreamOutcome::Failed
        ) {
            assert!(verdict.is_blocked());
            assert_ne!(verdict, PortReadiness::ReadyIntentionallyAbsent);
        }

        if verdict == PortReadiness::ReadyIntentionallyAbsent {
            assert_eq!(kind, PortKind::Optional);
            assert_eq!(upstream, PortUpstreamOutcome::IntentionallyAbsent);
        }
    }

    /// Proof 2: Across up to 4 ports, any blocked port strictly dominates
    /// deferral and readiness.
    #[kani::proof]
    fn prove_aggregate_readiness_blocking_dominates() {
        let p0 = evaluate_port_readiness(any_port_kind(), any_upstream_outcome());
        let p1 = evaluate_port_readiness(any_port_kind(), any_upstream_outcome());
        let p2 = evaluate_port_readiness(any_port_kind(), any_upstream_outcome());
        let p3 = evaluate_port_readiness(any_port_kind(), any_upstream_outcome());
        let ports = [p0, p1, p2, p3];
        let agg = aggregate_node_readiness(&ports);

        let any_blocked = ports.iter().any(|p| p.is_blocked());
        let any_deferred = ports.iter().any(|p| *p == PortReadiness::Deferred);

        if any_blocked {
            assert_eq!(agg, AggregateReadiness::Blocked);
        } else if any_deferred {
            assert_eq!(agg, AggregateReadiness::Deferred);
        } else {
            assert_eq!(agg, AggregateReadiness::Ready);
        }
    }

    /// Proof 3: Incompatible or conflicting evidence can NEVER justify a cache hit.
    #[kani::proof]
    fn prove_cache_reuse_rejects_incompatible_or_conflicted() {
        let input = ReuseCheckInput {
            cache_enabled: kani::any(),
            force_recompute: kani::any(),
            entry_present: kani::any(),
            entry_conflicted: kani::any(),
            keys_match: kani::any(),
            workspaces_match: kani::any(),
            kinds_match: kani::any(),
            versions_match: kani::any(),
            schemas_match: kani::any(),
            contracts_match: kani::any(),
            all_dependencies_match: kani::any(),
        };
        let outcome = evaluate_cache_reuse(input);

        if input.entry_present && input.entry_conflicted {
            assert_eq!(outcome, ReuseCheckOutcome::BlockedByConflict);
        }

        let all_valid = input.cache_enabled
            && !input.force_recompute
            && input.entry_present
            && !input.entry_conflicted
            && input.keys_match
            && input.workspaces_match
            && input.kinds_match
            && input.versions_match
            && input.schemas_match
            && input.contracts_match
            && input.all_dependencies_match;

        assert_eq!(outcome == ReuseCheckOutcome::Reuse, all_valid);
    }

    /// Proof 4: Matching computation keys with differing exact content ALWAYS
    /// trigger conflict detection.
    #[kani::proof]
    fn prove_conflict_detection_soundness() {
        let keys_match: bool = kani::any();
        let exact_match: bool = kani::any();
        let res = check_evidence_conflict(keys_match, exact_match);

        if keys_match && !exact_match {
            assert_eq!(res, ConflictCheckResult::Conflict);
        }
        if res == ConflictCheckResult::Consistent {
            assert!(keys_match && exact_match);
        }
    }

    /// Proof 5: Change pruning on one edge NEVER suppresses an independently
    /// propagated change on another edge, and pruning requires matching
    /// equivalence contracts and effective digests.
    #[kani::proof]
    fn prove_change_pruning_preserves_independent_changes() {
        let edge_input = EdgePropagationInput {
            has_prior_binding: kani::any(),
            upstream_reconsidered: kani::any(),
            upstream_completed: kani::any(),
            contracts_match: kani::any(),
            effective_digest_matches: kani::any(),
        };

        let e0 = evaluate_edge_propagation(edge_input);
        if e0 == EdgePropagation::Pruned {
            assert!(
                edge_input.has_prior_binding
                    && edge_input.upstream_reconsidered
                    && edge_input.upstream_completed
                    && edge_input.contracts_match
                    && edge_input.effective_digest_matches
            );
        }

        let e1 = any_edge_propagation();
        let e2 = any_edge_propagation();
        let edges = [e0, e1, e2];
        let agg = aggregate_node_propagation(&edges);

        let any_propagated = edges.iter().any(|e| *e == EdgePropagation::Propagated);
        if any_propagated {
            assert_eq!(agg, NodePropagation::MustReconsider);
        }
    }

    /// Proof 6 (M3): Only the desired, eligible attempt can publish as current.
    ///
    /// Covers complete symbolic domain over generation, epoch, key, attempt,
    /// cancellation, provisional preview, output validity, and conflict states,
    /// and proves reachability of the valid `PublishCurrent` path.
    #[kani::proof]
    fn prove_publication_authority_soundness() {
        let input = PublicationCheckInput {
            epoch_matches: kani::any(),
            generation_matches: kani::any(),
            key_matches: kani::any(),
            attempt_matches: kani::any(),
            is_cancelled: kani::any(),
            is_provisional: kani::any(),
            output_valid: kani::any(),
            has_conflict: kani::any(),
        };
        let decision = evaluate_publication_authority(input);

        if input.is_cancelled {
            assert_eq!(decision, PublicationDecision::RejectedCancelled);
        }
        if input.is_provisional {
            assert_ne!(decision, PublicationDecision::PublishCurrent);
        }
        if !input.epoch_matches
            || !input.generation_matches
            || !input.key_matches
            || !input.attempt_matches
            || !input.output_valid
            || input.has_conflict
        {
            assert_ne!(decision, PublicationDecision::PublishCurrent);
        }

        let all_authorized = input.epoch_matches
            && input.generation_matches
            && input.key_matches
            && input.attempt_matches
            && !input.is_cancelled
            && !input.is_provisional
            && input.output_valid
            && !input.has_conflict;
        assert_eq!(
            decision == PublicationDecision::PublishCurrent,
            all_authorized
        );
        kani::cover!(decision == PublicationDecision::PublishCurrent);
    }

    /// Proof 7 (M3): Strict reads never receive provisional previews, and previews
    /// require explicit opt-in rules plus non-conflicted compatible prior evidence.
    #[kani::proof]
    fn prove_preview_eligibility_soundness() {
        let input = PreviewEligibilityInput {
            preview_mode_requested: kani::any(),
            preview_rule_enabled: kani::any(),
            upstream_state_eligible: kani::any(),
            prior_evidence_exists: kani::any(),
            prior_not_conflicted: kani::any(),
            workspace_matches: kani::any(),
            scope_matches: kani::any(),
            schema_and_contract_matches: kani::any(),
            other_ports_ready: kani::any(),
        };
        let decision = evaluate_preview_eligibility(input);

        if !input.preview_mode_requested {
            assert_eq!(decision, PreviewEligibility::IneligibleStrictMode);
        }
        if !input.prior_not_conflicted {
            assert_ne!(decision, PreviewEligibility::EligibleProvisional);
        }

        let all_ok = input.preview_mode_requested
            && input.preview_rule_enabled
            && input.upstream_state_eligible
            && input.prior_evidence_exists
            && input.prior_not_conflicted
            && input.workspace_matches
            && input.scope_matches
            && input.schema_and_contract_matches
            && input.other_ports_ready;
        assert_eq!(decision == PreviewEligibility::EligibleProvisional, all_ok);
        kani::cover!(decision == PreviewEligibility::EligibleProvisional);
    }

    /// Proof 8 (M3): Non-retryable failures stay failed unless explicitly retried,
    /// conflicts block retries, and active attempts coalesce rather than duplicating work.
    #[kani::proof]
    fn prove_retry_eligibility_soundness() {
        let input = RetryCheckInput {
            explicit_caller_retry: kani::any(),
            failure_is_retryable: kani::any(),
            auto_retries_remaining: kani::any(),
            active_attempt_exists: kani::any(),
            is_conflicted: kani::any(),
            has_demand: kani::any(),
        };
        let decision = evaluate_retry_eligibility(input);

        if input.is_conflicted {
            assert_eq!(decision, RetryDecision::BlockedByConflict);
        }
        if !input.explicit_caller_retry && !input.failure_is_retryable {
            assert_ne!(decision, RetryDecision::StartNewAttempt);
            assert_ne!(decision, RetryDecision::CoalesceWithActive);
        }
        if input.active_attempt_exists {
            assert_ne!(decision, RetryDecision::StartNewAttempt);
        }

        let should_start = !input.is_conflicted
            && !input.active_attempt_exists
            && (input.explicit_caller_retry
                || (input.failure_is_retryable
                    && input.auto_retries_remaining
                    && input.has_demand));
        assert_eq!(decision == RetryDecision::StartNewAttempt, should_start);
        kani::cover!(decision == RetryDecision::StartNewAttempt);
        kani::cover!(decision == RetryDecision::CoalesceWithActive);
    }

    /// Proof 9 (M3): Cancelled or invalid outputs are never retained, and provisional
    /// preview outputs never enter the authoritative validated catalog.
    #[kani::proof]
    fn prove_retention_authority_soundness() {
        let input = RetentionCheckInput {
            output_valid: kani::any(),
            cache_enabled: kani::any(),
            is_provisional: kani::any(),
            is_cancelled: kani::any(),
            retention_permitted: kani::any(),
        };
        let decision = evaluate_retention_authority(input);

        if !input.output_valid || input.is_cancelled || !input.retention_permitted {
            assert_eq!(decision, RetentionDecision::Discard);
        }
        if input.is_provisional {
            assert_ne!(decision, RetentionDecision::RetainInCatalog);
        }
        if decision == RetentionDecision::RetainInCatalog {
            assert!(
                input.output_valid
                    && input.cache_enabled
                    && !input.is_provisional
                    && !input.is_cancelled
                    && input.retention_permitted
            );
        }
        kani::cover!(decision == RetentionDecision::RetainInCatalog);
        kani::cover!(decision == RetentionDecision::RetainInPreviewCache);
        kani::cover!(decision == RetentionDecision::Discard);
    }

    fn any_priority() -> Priority {
        match kani::any::<u8>() % 4 {
            0 => Priority::Background,
            1 => Priority::Normal,
            2 => Priority::High,
            _ => Priority::Critical,
        }
    }

    fn any_queue_candidate(seq: u64) -> QueueCandidate {
        QueueCandidate {
            is_speculative: kani::any(),
            priority: any_priority(),
            enqueue_seq: seq,
            waited_dispatches: u64::from(kani::any::<u8>()),
        }
    }

    /// Proof 10 (M6): Real demand strictly dominates speculative prefetch,
    /// speculative capacity gates speculative selection, eviction NEVER touches demand,
    /// and aging guarantees bounded wait against freshly arrived Critical work.
    #[kani::proof]
    fn prove_m6_queue_selection_fairness_and_dominance() {
        let c0 = any_queue_candidate(1);
        let c1 = any_queue_candidate(2);
        let c2 = any_queue_candidate(3);
        let candidates = [c0, c1, c2];
        let aging = u64::from(kani::any::<u8>() % 8);
        let spec_slot: bool = kani::any();
        let state = PoolSchedulingState {
            aging_quantum: aging,
            speculative_slot_available: spec_slot,
        };

        let chosen = select_next_queued_index(&candidates, state);
        let any_demand = candidates.iter().any(|c| !c.is_speculative);
        if any_demand {
            assert!(chosen.is_some());
            if let Some(idx) = chosen {
                assert!(!candidates[idx].is_speculative);
            }
        } else if !spec_slot {
            assert!(chosen.is_none());
        } else {
            // All 3 are speculative; smallest enqueue_seq (index 0) must win.
            assert_eq!(chosen, Some(0));
        }

        if let Some(evict_idx) = select_speculative_eviction_index(&candidates) {
            assert!(candidates[evict_idx].is_speculative);
        } else {
            assert!(candidates.iter().all(|c| !c.is_speculative));
        }

        // Bounded-wait starvation proof: an older Background job that has waited
        // `3 * aging_quantum` dispatches MUST beat any newer Critical job regardless
        // of how long that newer Critical job has waited (fresh or co-enqueued burst).
        let quantum: u64 = u64::from((kani::any::<u8>() % 16) + 1);
        let crit_waited: u64 = u64::from(kani::any::<u16>());
        let old_bg = QueueCandidate {
            is_speculative: false,
            priority: Priority::Background,
            enqueue_seq: 10,
            waited_dispatches: 3 * quantum,
        };
        let new_crit = QueueCandidate {
            is_speculative: false,
            priority: Priority::Critical,
            enqueue_seq: 11,
            waited_dispatches: crit_waited,
        };
        let fair_pick = select_next_queued_index(
            &[new_crit, old_bg],
            PoolSchedulingState {
                aging_quantum: quantum,
                speculative_slot_available: true,
            },
        );
        assert_eq!(fair_pick, Some(1));
    }

    /// Proof 11 (M6): Speculative prefetch NEVER admits Manual, unauthorized,
    /// non-memory-cached, conflicted, failed, unready, or over-budget work.
    #[kani::proof]
    fn prove_m6_prefetch_authorization_soundness() {
        let input = PrefetchAuthInput {
            allow_speculative: kani::any(),
            requires_external: kani::any(),
            is_manual_policy: kani::any(),
            memory_cache_enabled: kani::any(),
            pool_speculative_allowed: kani::any(),
            inputs_ready: kani::any(),
            is_conflicted: kani::any(),
            has_latched_failure: kani::any(),
            already_cached: kani::any(),
            already_in_flight: kani::any(),
            speculative_budget_available: kani::any(),
        };
        let decision = evaluate_prefetch_authorization(input);
        let expected_admit = input.allow_speculative
            && !input.requires_external
            && !input.is_manual_policy
            && input.memory_cache_enabled
            && input.pool_speculative_allowed
            && input.inputs_ready
            && !input.is_conflicted
            && !input.has_latched_failure
            && !input.already_cached
            && !input.already_in_flight
            && input.speculative_budget_available;

        assert_eq!(decision == PrefetchAuthDecision::Admit, expected_admit);
        if input.requires_external
            || input.is_manual_policy
            || !input.allow_speculative
            || !input.memory_cache_enabled
        {
            assert_ne!(decision, PrefetchAuthDecision::Admit);
        }
        kani::cover!(decision == PrefetchAuthDecision::Admit);
        kani::cover!(decision == PrefetchAuthDecision::AlreadyCached);
        kani::cover!(decision == PrefetchAuthDecision::DeniedManualPolicy);
    }

    /// Proof 12 (M6): Transient edits and provisional previews NEVER write to the
    /// authoritative catalog or persistent storage; purely speculative prefetch
    /// NEVER writes to persistent storage.
    #[kani::proof]
    fn prove_m6_retention_storage_isolation() {
        let input = M6RetentionInput {
            output_valid: kani::any(),
            is_cancelled: kani::any(),
            retention_permitted: kani::any(),
            is_transient: kani::any(),
            is_provisional: kani::any(),
            is_speculative: kani::any(),
            memory_cache_enabled: kani::any(),
            persistent_cache_enabled: kani::any(),
        };
        let decision = evaluate_m6_retention(input);

        if !input.output_valid || input.is_cancelled || !input.retention_permitted {
            assert_eq!(decision, M6RetentionDecision::Discard);
        }
        if input.is_transient || input.is_provisional {
            assert!(!decision.writes_authoritative_catalog());
            assert!(!decision.writes_persistent_storage());
        }
        if input.is_speculative {
            assert!(!decision.writes_persistent_storage());
        }
        if decision.writes_persistent_storage() {
            assert!(
                input.output_valid
                    && !input.is_cancelled
                    && input.retention_permitted
                    && !input.is_transient
                    && !input.is_provisional
                    && !input.is_speculative
                    && input.persistent_cache_enabled
            );
        }
        kani::cover!(decision == M6RetentionDecision::RetainMemoryAndPersistent);
        kani::cover!(decision == M6RetentionDecision::RetainMemoryCatalogOnly);
        kani::cover!(decision == M6RetentionDecision::RetainPreviewCacheOnly);
        kani::cover!(decision == M6RetentionDecision::Discard);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exhaustive_port_readiness_truth_table() {
        let kinds = [PortKind::Required, PortKind::Optional];
        let outcomes = [
            PortUpstreamOutcome::Available,
            PortUpstreamOutcome::IntentionallyAbsent,
            PortUpstreamOutcome::Unavailable,
            PortUpstreamOutcome::Failed,
            PortUpstreamOutcome::Deferred,
        ];
        for kind in kinds {
            for upstream in outcomes {
                let verdict = evaluate_port_readiness(kind, upstream);
                if matches!(kind, PortKind::Required)
                    && !matches!(
                        upstream,
                        PortUpstreamOutcome::Available | PortUpstreamOutcome::Deferred
                    )
                {
                    assert!(verdict.is_blocked());
                    assert!(!verdict.is_ready());
                }
                if matches!(
                    upstream,
                    PortUpstreamOutcome::Unavailable | PortUpstreamOutcome::Failed
                ) {
                    assert!(verdict.is_blocked());
                    assert_ne!(verdict, PortReadiness::ReadyIntentionallyAbsent);
                }
                if verdict == PortReadiness::ReadyIntentionallyAbsent {
                    assert_eq!(kind, PortKind::Optional);
                    assert_eq!(upstream, PortUpstreamOutcome::IntentionallyAbsent);
                }
            }
        }
    }

    #[test]
    fn exhaustive_cache_reuse_all_2048_states() {
        for mask in 0u16..(1u16 << 11) {
            let bit = |i: u16| (mask & (1 << i)) != 0;
            let input = ReuseCheckInput {
                cache_enabled: bit(0),
                force_recompute: bit(1),
                entry_present: bit(2),
                entry_conflicted: bit(3),
                keys_match: bit(4),
                workspaces_match: bit(5),
                kinds_match: bit(6),
                versions_match: bit(7),
                schemas_match: bit(8),
                contracts_match: bit(9),
                all_dependencies_match: bit(10),
            };
            let outcome = evaluate_cache_reuse(input);

            if input.entry_present && input.entry_conflicted {
                assert_eq!(outcome, ReuseCheckOutcome::BlockedByConflict);
            }

            let expected_reuse = input.cache_enabled
                && !input.force_recompute
                && input.entry_present
                && !input.entry_conflicted
                && input.keys_match
                && input.workspaces_match
                && input.kinds_match
                && input.versions_match
                && input.schemas_match
                && input.contracts_match
                && input.all_dependencies_match;

            assert_eq!(outcome == ReuseCheckOutcome::Reuse, expected_reuse);
        }
    }

    #[test]
    fn exhaustive_conflict_and_edge_pruning_truth_tables() {
        for keys_match in [false, true] {
            for exact_match in [false, true] {
                let res = check_evidence_conflict(keys_match, exact_match);
                if keys_match && !exact_match {
                    assert_eq!(res, ConflictCheckResult::Conflict);
                }
                if res == ConflictCheckResult::Consistent {
                    assert!(keys_match && exact_match);
                }
            }
        }

        for mask in 0u8..(1u8 << 5) {
            let b = |i: u8| (mask & (1 << i)) != 0;
            let inp = EdgePropagationInput {
                has_prior_binding: b(0),
                upstream_reconsidered: b(1),
                upstream_completed: b(2),
                contracts_match: b(3),
                effective_digest_matches: b(4),
            };
            let ep = evaluate_edge_propagation(inp);
            if ep == EdgePropagation::Pruned {
                assert!(
                    inp.has_prior_binding
                        && inp.upstream_reconsidered
                        && inp.upstream_completed
                        && inp.contracts_match
                        && inp.effective_digest_matches
                );
            }
            // Pruning on one port must never hide an independent propagated change.
            assert_eq!(
                aggregate_node_propagation(&[ep, EdgePropagation::Propagated]),
                NodePropagation::MustReconsider
            );
        }
    }

    #[test]
    fn exhaustive_m3_publication_and_preview_truth_tables() {
        // Publication authority: all 2^8 = 256 states.
        let mut published_count = 0usize;
        for mask in 0u16..(1u16 << 8) {
            let b = |i: u16| (mask & (1 << i)) != 0;
            let input = PublicationCheckInput {
                epoch_matches: b(0),
                generation_matches: b(1),
                key_matches: b(2),
                attempt_matches: b(3),
                is_cancelled: b(4),
                is_provisional: b(5),
                output_valid: b(6),
                has_conflict: b(7),
            };
            let decision = evaluate_publication_authority(input);
            let expected = input.epoch_matches
                && input.generation_matches
                && input.key_matches
                && input.attempt_matches
                && !input.is_cancelled
                && !input.is_provisional
                && input.output_valid
                && !input.has_conflict;
            assert_eq!(decision == PublicationDecision::PublishCurrent, expected);
            if decision == PublicationDecision::PublishCurrent {
                published_count += 1;
            }
        }
        assert_eq!(published_count, 1);

        // Preview eligibility: all 2^9 = 512 states.
        let mut eligible_count = 0usize;
        for mask in 0u16..(1u16 << 9) {
            let b = |i: u16| (mask & (1 << i)) != 0;
            let input = PreviewEligibilityInput {
                preview_mode_requested: b(0),
                preview_rule_enabled: b(1),
                upstream_state_eligible: b(2),
                prior_evidence_exists: b(3),
                prior_not_conflicted: b(4),
                workspace_matches: b(5),
                scope_matches: b(6),
                schema_and_contract_matches: b(7),
                other_ports_ready: b(8),
            };
            let decision = evaluate_preview_eligibility(input);
            if !input.preview_mode_requested {
                assert_eq!(decision, PreviewEligibility::IneligibleStrictMode);
            }
            let expected = mask == (1u16 << 9) - 1;
            assert_eq!(
                decision == PreviewEligibility::EligibleProvisional,
                expected
            );
            if decision == PreviewEligibility::EligibleProvisional {
                eligible_count += 1;
            }
        }
        assert_eq!(eligible_count, 1);
    }

    #[test]
    fn exhaustive_m3_retry_and_retention_truth_tables() {
        // Retry eligibility: all 2^6 = 64 states.
        let mut start_count = 0usize;
        let mut coalesce_count = 0usize;
        for mask in 0u8..(1u8 << 6) {
            let b = |i: u8| (mask & (1 << i)) != 0;
            let input = RetryCheckInput {
                explicit_caller_retry: b(0),
                failure_is_retryable: b(1),
                auto_retries_remaining: b(2),
                active_attempt_exists: b(3),
                is_conflicted: b(4),
                has_demand: b(5),
            };
            let decision = evaluate_retry_eligibility(input);
            if input.is_conflicted {
                assert_eq!(decision, RetryDecision::BlockedByConflict);
            }
            let allowed = !input.is_conflicted
                && (input.explicit_caller_retry
                    || (input.failure_is_retryable
                        && input.auto_retries_remaining
                        && input.has_demand));
            assert_eq!(
                decision == RetryDecision::StartNewAttempt,
                allowed && !input.active_attempt_exists
            );
            assert_eq!(
                decision == RetryDecision::CoalesceWithActive,
                allowed && input.active_attempt_exists
            );
            if decision == RetryDecision::StartNewAttempt {
                start_count += 1;
            }
            if decision == RetryDecision::CoalesceWithActive {
                coalesce_count += 1;
            }
        }
        assert!(start_count > 0 && coalesce_count > 0);

        // Retention authority: all 2^5 = 32 states.
        let mut catalog_count = 0usize;
        let mut preview_count = 0usize;
        for mask in 0u8..(1u8 << 5) {
            let b = |i: u8| (mask & (1 << i)) != 0;
            let input = RetentionCheckInput {
                output_valid: b(0),
                cache_enabled: b(1),
                is_provisional: b(2),
                is_cancelled: b(3),
                retention_permitted: b(4),
            };
            let decision = evaluate_retention_authority(input);
            if input.is_provisional {
                assert_ne!(decision, RetentionDecision::RetainInCatalog);
            }
            if input.is_cancelled || !input.output_valid || !input.retention_permitted {
                assert_eq!(decision, RetentionDecision::Discard);
            }
            match decision {
                RetentionDecision::RetainInCatalog => catalog_count += 1,
                RetentionDecision::RetainInPreviewCache => preview_count += 1,
                RetentionDecision::Discard => {}
            }
        }
        assert_eq!(catalog_count, 1);
        assert_eq!(preview_count, 2);
    }

    #[test]
    fn exhaustive_m6_prefetch_and_retention_truth_tables() {
        // Prefetch authorization: all 2^11 = 2048 states.
        let mut admit_count = 0usize;
        for mask in 0u16..(1u16 << 11) {
            let b = |i: u16| (mask & (1 << i)) != 0;
            let input = PrefetchAuthInput {
                allow_speculative: b(0),
                is_manual_policy: b(1),
                memory_cache_enabled: b(2),
                pool_speculative_allowed: b(3),
                inputs_ready: b(4),
                is_conflicted: b(5),
                has_latched_failure: b(6),
                already_cached: b(7),
                already_in_flight: b(8),
                speculative_budget_available: b(9),
                requires_external: b(10),
            };
            let decision = evaluate_prefetch_authorization(input);
            let expected_admit = input.allow_speculative
                && !input.requires_external
                && !input.is_manual_policy
                && input.memory_cache_enabled
                && input.pool_speculative_allowed
                && input.inputs_ready
                && !input.is_conflicted
                && !input.has_latched_failure
                && !input.already_cached
                && !input.already_in_flight
                && input.speculative_budget_available;
            assert_eq!(decision == PrefetchAuthDecision::Admit, expected_admit);
            if input.requires_external
                || input.is_manual_policy
                || !input.allow_speculative
                || !input.memory_cache_enabled
                || input.is_conflicted
            {
                assert_ne!(decision, PrefetchAuthDecision::Admit);
            }
            if decision == PrefetchAuthDecision::Admit {
                admit_count += 1;
            }
        }
        assert_eq!(admit_count, 1);

        // M6 retention isolation: all 2^8 = 256 states.
        let mut persistent_writes = 0usize;
        let mut transient_preview_writes = 0usize;
        let mut spec_memory_writes = 0usize;
        for mask in 0u16..(1u16 << 8) {
            let b = |i: u16| (mask & (1 << i)) != 0;
            let input = M6RetentionInput {
                output_valid: b(0),
                is_cancelled: b(1),
                retention_permitted: b(2),
                is_transient: b(3),
                is_provisional: b(4),
                is_speculative: b(5),
                memory_cache_enabled: b(6),
                persistent_cache_enabled: b(7),
            };
            let decision = evaluate_m6_retention(input);
            if !input.output_valid || input.is_cancelled || !input.retention_permitted {
                assert_eq!(decision, M6RetentionDecision::Discard);
            }
            if input.is_transient || input.is_provisional {
                assert!(!decision.writes_authoritative_catalog());
                assert!(!decision.writes_persistent_storage());
            }
            if input.is_speculative {
                assert!(!decision.writes_persistent_storage());
            }
            if decision.writes_persistent_storage() {
                persistent_writes += 1;
            }
            if input.is_transient && decision == M6RetentionDecision::RetainPreviewCacheOnly {
                transient_preview_writes += 1;
            }
            if input.is_speculative
                && !input.is_transient
                && !input.is_provisional
                && decision == M6RetentionDecision::RetainMemoryCatalogOnly
            {
                spec_memory_writes += 1;
            }
        }
        assert_eq!(persistent_writes, 2); // PersistentOnly and MemoryAndPersistent
        assert!(transient_preview_writes > 0);
        assert_eq!(spec_memory_writes, 2); // InMemory and Combined -> memory-only when speculative
    }

    #[test]
    fn m6_queue_selection_fairness_and_eviction() {
        let state = PoolSchedulingState {
            aging_quantum: 2,
            speculative_slot_available: true,
        };
        let queue = [
            QueueCandidate {
                is_speculative: true,
                priority: Priority::Critical, // ignored for speculative
                enqueue_seq: 1,
                waited_dispatches: 100,
            },
            QueueCandidate {
                is_speculative: false,
                priority: Priority::Background,
                enqueue_seq: 2,
                waited_dispatches: 0,
            },
            QueueCandidate {
                is_speculative: false,
                priority: Priority::High,
                enqueue_seq: 3,
                waited_dispatches: 0,
            },
        ];
        // Fresh High beats fresh Background and long-waiting Speculative.
        assert_eq!(select_next_queued_index(&queue, state), Some(2));
        // Eviction only ever picks speculative entries.
        assert_eq!(select_speculative_eviction_index(&queue), Some(0));

        // After 6 dispatches (3 * quantum), Background (rank 0 + 3 = 3) beats fresh Critical (rank 3, seq 4).
        let aged = [
            QueueCandidate {
                is_speculative: false,
                priority: Priority::Background,
                enqueue_seq: 2,
                waited_dispatches: 6,
            },
            QueueCandidate {
                is_speculative: false,
                priority: Priority::Critical,
                enqueue_seq: 4,
                waited_dispatches: 0,
            },
        ];
        assert_eq!(select_next_queued_index(&aged, state), Some(0));
        assert_eq!(select_speculative_eviction_index(&aged), None);

        // Speculative-only queue respects speculative_slot_available and FIFO order.
        let spec_only = [
            QueueCandidate {
                is_speculative: true,
                priority: Priority::Background,
                enqueue_seq: 20,
                waited_dispatches: 0,
            },
            QueueCandidate {
                is_speculative: true,
                priority: Priority::Background,
                enqueue_seq: 10,
                waited_dispatches: 0,
            },
        ];
        assert_eq!(
            select_next_queued_index(
                &spec_only,
                PoolSchedulingState {
                    aging_quantum: 2,
                    speculative_slot_available: false,
                }
            ),
            None
        );
        assert_eq!(select_next_queued_index(&spec_only, state), Some(1));
        assert_eq!(select_speculative_eviction_index(&spec_only), Some(0));
    }
}
