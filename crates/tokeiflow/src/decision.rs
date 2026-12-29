//! Pure, side-effect-free decision predicates governing dependency readiness,
//! cache reuse eligibility, conflict detection, and change pruning.
//!
//! These functions are called directly by [`crate::Engine`] during both
//! planning and synchronous evaluation. Keeping them pure, total, and
//! allocation-free allows exhaustive unit testing, property-based testing,
//! and selective formal verification (such as Kani proof harnesses) over the
//! exact production decision logic.

use crate::computation::PortKind;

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
}
