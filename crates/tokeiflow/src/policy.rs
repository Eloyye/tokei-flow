//! Interactive read modes, execution policies, supersession, retry, and preview rules (M3).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use crate::error::CoordinatorError;
use crate::id::{NodeId, PortName, SessionEpoch};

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
}

impl NodePolicy {
    /// Construct a default [`NodePolicy`] (`OnDemand`, `CancelCooperative`, no auto-retry, no preview).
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
}

/// Configuration for constructing an interactive [`crate::Coordinator`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CoordinatorConfig {
    /// Session epoch isolating publication authority across restarts/resets.
    pub session_epoch: SessionEpoch,
    /// Maximum number of concurrent host worker executions admitted at once (must be >= 1).
    pub max_concurrency: usize,
    /// Maximum queued execution jobs waiting for a worker slot before reporting saturation (>= 1).
    pub max_queue_size: usize,
    /// Bounded event buffer capacity per reactive subscription (>= 1).
    pub max_event_buffer: usize,
    /// Maximum provisional preview entries retained in the separate preview cache.
    pub max_preview_entries: usize,
    /// Default policy for nodes without a specific override.
    pub default_policy: NodePolicy,
    /// Per-node policy overrides.
    pub node_policies: BTreeMap<NodeId, NodePolicy>,
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            session_epoch: SessionEpoch::default(),
            max_concurrency: 4,
            max_queue_size: 256,
            max_event_buffer: 256,
            max_preview_entries: 64,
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

    /// Override `max_concurrency`.
    pub const fn max_concurrency(mut self, limit: usize) -> Self {
        self.max_concurrency = limit;
        self
    }

    /// Override `max_queue_size`.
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
        Ok(())
    }
}
