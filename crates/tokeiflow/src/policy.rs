//! Interactive read modes, execution policies, supersession, retry, and preview rules (M3).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use crate::error::CoordinatorError;
use crate::id::{NodeId, PoolId, PortName, SessionEpoch};

/// Demand scheduling priority for interactive coordinator work (M6, Q40, A17).
///
/// Ordered from lowest (`Background`) to highest (`Critical`). Speculative
/// prefetch runs in a strictly lower non-demand class and cannot preempt or
/// starve demand work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Priority {
    /// Background / non-urgent demand (subject to fairness aging so it cannot starve).
    Background = 0,
    /// Standard interactive demand (default).
    #[default]
    Normal = 1,
    /// High-priority active viewport or operator focus work.
    High = 2,
    /// Critical interactive scrub or deadline work.
    Critical = 3,
}

impl Priority {
    /// Numeric priority rank (`0` for `Background` ..= `3` for `Critical`).
    pub const fn rank(self) -> u8 {
        self as u8
    }

    /// Maximum demand priority rank (`Priority::Critical.rank()`).
    pub const MAX_RANK: u8 = Self::Critical as u8;
}

/// Configuration for a named execution pool with isolated concurrency and queue bounds (M6, Q43).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PoolConfig {
    /// Maximum concurrent worker executions admitted in this pool (must be >= 1).
    pub max_concurrency: usize,
    /// Maximum queued jobs waiting in this pool before reporting saturation (must be >= 1).
    pub max_queue_size: usize,
    /// Number of pool dispatches before a waiting demand job ages up one priority rank (`0` disables aging).
    pub fairness_aging_steps: u64,
    /// Maximum concurrent speculative prefetch jobs permitted in this pool (`0` disables speculative work on this pool).
    pub max_speculative_concurrency: usize,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 4,
            max_queue_size: 256,
            fairness_aging_steps: 4,
            max_speculative_concurrency: 1,
        }
    }
}

impl PoolConfig {
    /// Construct a [`PoolConfig`] with explicit concurrency and queue bounds.
    pub const fn new(max_concurrency: usize, max_queue_size: usize) -> Self {
        Self {
            max_concurrency,
            max_queue_size,
            fairness_aging_steps: 4,
            max_speculative_concurrency: if max_concurrency > 0 { 1 } else { 0 },
        }
    }

    /// Set the starvation-prevention aging interval (`0` disables aging).
    pub const fn fairness_aging_steps(mut self, steps: u64) -> Self {
        self.fairness_aging_steps = steps;
        self
    }

    /// Set the maximum number of concurrent speculative prefetch executions in this pool.
    pub const fn max_speculative_concurrency(mut self, limit: usize) -> Self {
        self.max_speculative_concurrency = limit;
        self
    }

    /// Validate pool bounds.
    pub fn validate(&self, pool: &PoolId) -> Result<(), CoordinatorError> {
        PoolId::new(pool.as_str()).map_err(|err| CoordinatorError::InvalidConfig {
            message: format!("invalid pool identifier: {err}"),
        })?;
        if self.max_concurrency == 0 {
            return Err(CoordinatorError::InvalidConfig {
                message: format!("pool '{pool}' max_concurrency must be at least 1"),
            });
        }
        if self.max_queue_size == 0 {
            return Err(CoordinatorError::InvalidConfig {
                message: format!("pool '{pool}' max_queue_size must be at least 1"),
            });
        }
        if self.max_speculative_concurrency > self.max_concurrency {
            return Err(CoordinatorError::InvalidConfig {
                message: format!(
                    "pool '{pool}' max_speculative_concurrency ({}) cannot exceed max_concurrency ({})",
                    self.max_speculative_concurrency, self.max_concurrency
                ),
            });
        }
        Ok(())
    }
}

/// Controls whether a consumer requires current validated results or permits marked previews.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ReadMode {
    /// Strict read/export: accepts ONLY validated current bindings; never serves a preview.
    #[default]
    Strict,
    /// Interactive preview read: returns current results when ready, or a marked provisional
    /// preview when an explicit [`PreviewRule`] applies and compatible prior evidence exists.
    Preview,
}

/// Per-node scheduling policy governing when active demand launches execution (RFC 0001 §5, Q36).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ExecutionPolicy {
    /// Immediately schedule execution whenever subscribed or when relevant upstream inputs change.
    Immediate,
    /// Execute only when explicitly requested (or on demand); background edits mark subscribers
    /// stale without proactively launching work.
    #[default]
    OnDemand,
    /// Never launch automatically on input edits or subscription; requires explicit
    /// `trigger(target)` (or forced recomputation) to execute.
    Manual,
    /// Coalesce rapid edits while an attempt is in flight: keep at most one active attempt for
    /// this node and collapse intermediate edits so only the latest desired state runs next.
    LatestOnly,
    /// Wait until `delay` elapses with no further relevant edits before dispatching execution.
    Debounced {
        /// Quiet interval required after the most recent relevant input change.
        delay: Duration,
    },
}

/// Policy applied to an in-flight attempt after its last consumer leaves or it is superseded (Q39).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SupersessionPolicy {
    /// Signal cooperative cancellation; the attempt loses both publication and retention rights.
    #[default]
    CancelCooperative,
    /// Allow the worker to finish without cancelling; it still CANNOT publish as current for the
    /// superseded generation, but its validated artifact may be retained in the catalog for
    /// future compatible requests (such as undo).
    CompleteForReuse,
}

/// Bounded automatic retry configuration for explicitly safe temporary failures (RFC 0001 §5, Q42).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RetryPolicy {
    /// Maximum automatic retries for failures marked `retryable = true` (default `0`).
    pub max_auto_retries: u32,
    /// Optional delay before dispatching an automatic retry (evaluated against coordinator clock).
    pub backoff: Duration,
}

impl RetryPolicy {
    /// No automatic retries (conservative default).
    pub const fn none() -> Self {
        Self {
            max_auto_retries: 0,
            backoff: Duration::ZERO,
        }
    }

    /// Allow up to `max_auto_retries` automatic retries for explicitly retryable failures.
    pub const fn bounded(max_auto_retries: u32, backoff: Duration) -> Self {
        Self {
            max_auto_retries,
            backoff,
        }
    }
}

/// Explicit opt-in preview eligibility rule declaring which ports may substitute
/// compatible prior validated evidence while an upstream update is pending or failed (RFC 0001 §5).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PreviewRule {
    /// Input ports permitted to use prior validated evidence for provisional previews.
    pub allow_stale_ports: BTreeSet<PortName>,
    /// Allow preview substitution when an allowed port's upstream is pending or currently running.
    pub allow_on_pending: bool,
    /// Allow preview substitution alongside visible failure details when an upstream update failed.
    pub allow_on_failed: bool,
    /// Require matching workspace, scope, schema, and non-conflicted evidence (always enforced).
    pub require_matching_scope: bool,
}

impl PreviewRule {
    /// Enable provisional previews substituting prior validated evidence for `ports`.
    pub fn for_ports<I, P>(ports: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<PortName>,
    {
        Self {
            allow_stale_ports: ports.into_iter().map(Into::into).collect(),
            allow_on_pending: true,
            allow_on_failed: true,
            require_matching_scope: true,
        }
    }

    /// Configure whether previews are allowed while an upstream port is pending/running.
    pub const fn with_on_pending(mut self, allow: bool) -> Self {
        self.allow_on_pending = allow;
        self
    }

    /// Configure whether previews are allowed alongside a visible upstream failure.
    pub const fn with_on_failed(mut self, allow: bool) -> Self {
        self.allow_on_failed = allow;
        self
    }
}

/// Per-node provisional preview policy (disabled by default for strict safety).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PreviewPolicy {
    /// Strict-only: provisional previews are never synthesized for this node.
    #[default]
    Disabled,
    /// Explicitly enabled according to [`PreviewRule`].
    Enabled(PreviewRule),
}

/// Complete interactive lifecycle policy for one computation node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NodePolicy {
    /// When work starts for active demand.
    pub execution: ExecutionPolicy,
    /// What happens to an attempt once superseded or detached by its last consumer.
    pub supersession: SupersessionPolicy,
    /// Bounded automatic retry settings for safe temporary failures.
    pub retry: RetryPolicy,
    /// Opt-in provisional preview eligibility.
    pub preview: PreviewPolicy,
    /// Named execution pool where this node runs (defaults to `"default"`).
    #[cfg_attr(feature = "serde", serde(default))]
    pub pool: PoolId,
    /// Default demand scheduling priority for this node (defaults to [`Priority::Normal`]).
    #[cfg_attr(feature = "serde", serde(default))]
    pub priority: Priority,
    /// Explicit opt-in authorizing low-priority speculative prefetch for this node (default `false`; Q41).
    #[cfg_attr(feature = "serde", serde(default))]
    pub allow_speculative: bool,
}

impl NodePolicy {
    /// Construct a default [`NodePolicy`] (`OnDemand`, `CancelCooperative`, no auto-retry, no preview,
    /// `"default"` pool, `Normal` priority, speculative prefetch disabled).
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the [`ExecutionPolicy`].
    pub const fn execution(mut self, policy: ExecutionPolicy) -> Self {
        self.execution = policy;
        self
    }

    /// Set the [`SupersessionPolicy`].
    pub const fn supersession(mut self, policy: SupersessionPolicy) -> Self {
        self.supersession = policy;
        self
    }

    /// Set the [`RetryPolicy`].
    pub const fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = policy;
        self
    }

    /// Enable provisional previews according to `rule`.
    pub fn preview(mut self, rule: PreviewRule) -> Self {
        self.preview = PreviewPolicy::Enabled(rule);
        self
    }

    /// Route this node's executions to a named execution pool (M6, Q43).
    pub fn pool(mut self, pool: impl Into<PoolId>) -> Self {
        self.pool = pool.into();
        self
    }

    /// Set this node's default demand scheduling [`Priority`] (M6, Q40).
    pub const fn priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// Explicitly authorize (or deny) bounded speculative prefetch for this node (M6, Q41).
    pub const fn allow_speculative(mut self, allow: bool) -> Self {
        self.allow_speculative = allow;
        self
    }
}

/// Configuration for constructing an interactive [`crate::Coordinator`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CoordinatorConfig {
    /// Session epoch isolating publication authority across restarts/resets.
    pub session_epoch: SessionEpoch,
    /// Maximum number of concurrent host worker executions admitted at once in the `"default"` pool (must be >= 1).
    pub max_concurrency: usize,
    /// Maximum queued execution jobs waiting for a worker slot in the `"default"` pool before reporting saturation (>= 1).
    pub max_queue_size: usize,
    /// Bounded event buffer capacity per reactive subscription (>= 1).
    pub max_event_buffer: usize,
    /// Maximum provisional preview entries retained in the separate preview cache.
    pub max_preview_entries: usize,
    /// Default starvation-prevention aging interval for the `"default"` pool (`0` disables aging).
    #[cfg_attr(feature = "serde", serde(default = "default_fairness_aging_steps"))]
    pub fairness_aging_steps: u64,
    /// Global maximum concurrent speculative prefetch executions across all pools (M6, Q41).
    #[cfg_attr(
        feature = "serde",
        serde(default = "default_max_speculative_in_flight")
    )]
    pub max_speculative_in_flight: usize,
    /// Global maximum queued speculative prefetch jobs across all pools (M6, Q41).
    #[cfg_attr(feature = "serde", serde(default = "default_max_speculative_queued"))]
    pub max_speculative_queued: usize,
    /// Optional named execution pools with independent concurrency, queues, and fairness bounds (M6, Q43).
    #[cfg_attr(feature = "serde", serde(default))]
    pub pools: BTreeMap<PoolId, PoolConfig>,
    /// Default policy for nodes without a specific override.
    pub default_policy: NodePolicy,
    /// Per-node policy overrides.
    pub node_policies: BTreeMap<NodeId, NodePolicy>,
}

#[cfg(feature = "serde")]
const fn default_fairness_aging_steps() -> u64 {
    4
}

#[cfg(feature = "serde")]
const fn default_max_speculative_in_flight() -> usize {
    2
}

#[cfg(feature = "serde")]
const fn default_max_speculative_queued() -> usize {
    16
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            session_epoch: SessionEpoch::default(),
            max_concurrency: 4,
            max_queue_size: 256,
            max_event_buffer: 256,
            max_preview_entries: 64,
            fairness_aging_steps: 4,
            max_speculative_in_flight: 2,
            max_speculative_queued: 16,
            pools: BTreeMap::new(),
            default_policy: NodePolicy::default(),
            node_policies: BTreeMap::new(),
        }
    }
}

impl CoordinatorConfig {
    /// Construct a default [`CoordinatorConfig`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Override the [`SessionEpoch`].
    pub const fn session_epoch(mut self, epoch: SessionEpoch) -> Self {
        self.session_epoch = epoch;
        self
    }

    /// Override `max_concurrency` for the `"default"` pool.
    pub const fn max_concurrency(mut self, limit: usize) -> Self {
        self.max_concurrency = limit;
        self
    }

    /// Override `max_queue_size` for the `"default"` pool.
    pub const fn max_queue_size(mut self, limit: usize) -> Self {
        self.max_queue_size = limit;
        self
    }

    /// Override `max_event_buffer` per subscription.
    pub const fn max_event_buffer(mut self, limit: usize) -> Self {
        self.max_event_buffer = limit;
        self
    }

    /// Override `max_preview_entries` in the separate bounded preview cache.
    pub const fn max_preview_entries(mut self, limit: usize) -> Self {
        self.max_preview_entries = limit;
        self
    }

    /// Override the starvation-prevention aging interval for the `"default"` pool (`0` disables aging).
    pub const fn fairness_aging_steps(mut self, steps: u64) -> Self {
        self.fairness_aging_steps = steps;
        self
    }

    /// Override the global maximum concurrent speculative prefetch executions.
    pub const fn max_speculative_in_flight(mut self, limit: usize) -> Self {
        self.max_speculative_in_flight = limit;
        self
    }

    /// Override the global maximum queued speculative prefetch jobs.
    pub const fn max_speculative_queued(mut self, limit: usize) -> Self {
        self.max_speculative_queued = limit;
        self
    }

    /// Register or override a named execution pool configuration (M6, Q43).
    pub fn pool(mut self, pool: impl Into<PoolId>, config: PoolConfig) -> Self {
        self.pools.insert(pool.into(), config);
        self
    }

    /// Override the default [`NodePolicy`].
    pub fn default_policy(mut self, policy: NodePolicy) -> Self {
        self.default_policy = policy;
        self
    }

    /// Configure a per-node [`NodePolicy`] override.
    pub fn node_policy(mut self, node: impl Into<NodeId>, policy: NodePolicy) -> Self {
        self.node_policies.insert(node.into(), policy);
        self
    }

    /// Look up the effective [`NodePolicy`] for `node`.
    pub fn policy_for(&self, node: &NodeId) -> &NodePolicy {
        self.node_policies.get(node).unwrap_or(&self.default_policy)
    }

    /// Resolve the complete map of execution pools including the implicit `"default"` pool.
    pub fn resolved_pools(&self) -> BTreeMap<PoolId, PoolConfig> {
        let mut resolved = self.pools.clone();
        let default_id = PoolId::default();
        resolved.entry(default_id).or_insert_with(|| PoolConfig {
            max_concurrency: self.max_concurrency,
            max_queue_size: self.max_queue_size,
            fairness_aging_steps: self.fairness_aging_steps,
            max_speculative_concurrency: self.max_speculative_in_flight.min(self.max_concurrency),
        });
        resolved
    }

    /// Validate all configuration bounds before creating a coordinator.
    pub fn validate(&self) -> Result<(), CoordinatorError> {
        if self.max_concurrency == 0 {
            return Err(CoordinatorError::InvalidConfig {
                message: "max_concurrency must be at least 1".to_owned(),
            });
        }
        if self.max_queue_size == 0 {
            return Err(CoordinatorError::InvalidConfig {
                message: "max_queue_size must be at least 1".to_owned(),
            });
        }
        if self.max_event_buffer == 0 {
            return Err(CoordinatorError::InvalidConfig {
                message: "max_event_buffer must be at least 1".to_owned(),
            });
        }
        let resolved = self.resolved_pools();
        for (pool_id, pool_cfg) in &resolved {
            pool_cfg.validate(pool_id)?;
        }
        if !resolved.contains_key(&self.default_policy.pool) {
            return Err(CoordinatorError::InvalidConfig {
                message: format!(
                    "default_policy references undeclared pool '{}'",
                    self.default_policy.pool
                ),
            });
        }
        for (node, policy) in &self.node_policies {
            if !resolved.contains_key(&policy.pool) {
                return Err(CoordinatorError::InvalidConfig {
                    message: format!(
                        "node '{node}' policy references undeclared pool '{}'",
                        policy.pool
                    ),
                });
            }
        }
        Ok(())
    }
}
