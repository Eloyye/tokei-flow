//! Opt-in local profiling of computations (M8).
//!
//! Counters stay in memory and hold node names and durations only. Profiling observes work
//! that was going to happen anyway. It never changes what runs or what is reused.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::clock::Clock;
use crate::graph::ComputationNode;
use crate::id::{ComputationKind, NodeId};

/// Activity recorded since profiling started.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
pub struct ProfileReport {
    /// Time since profiling started, in nanoseconds.
    pub elapsed_ns: u64,
    /// Computation nodes that ran or were reused, in [`NodeId`] order.
    pub nodes: Vec<NodeProfile>,
}

impl ProfileReport {
    /// Look up the activity of one node.
    pub fn node(&self, node: &NodeId) -> Option<&NodeProfile> {
        self.nodes.iter().find(|entry| &entry.node == node)
    }
}

/// Activity of one computation node.
///
/// Runs are counted by how they ended. A completed run can still be discarded afterwards, for
/// example when its output has the wrong type or conflicts with earlier evidence. A
/// [`crate::Coordinator`] ignores attempts dropped from a queue, attempts that began before
/// profiling started, and work done by external backends.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
pub struct NodeProfile {
    /// The computation node.
    pub node: NodeId,
    /// Its registered computation.
    pub kind: ComputationKind,
    /// Runs that returned a value.
    pub completed: u64,
    /// Runs that returned an error.
    pub failed: u64,
    /// Runs that were cancelled before they ended, whatever they returned.
    pub cancelled: u64,
    /// Runs that computed a preview. Included in the counts above.
    pub previews: u64,
    /// Runs that were still speculative prefetch when they ended. Included in the counts above.
    pub speculative: u64,
    /// Times a first request or an edit needed this result and saved evidence supplied it.
    pub reused: u64,
    /// Total time between dispatch and completion, in nanoseconds.
    pub run_total_ns: u64,
    /// Longest single run, in nanoseconds.
    pub run_max_ns: u64,
    /// Total time runs spent waiting for a pool slot, in nanoseconds.
    pub queued_total_ns: u64,
    /// Longest single wait for a pool slot, in nanoseconds.
    pub queued_max_ns: u64,
}

impl NodeProfile {
    /// Runs that ended, successfully or not.
    pub const fn runs(&self) -> u64 {
        self.completed
            .saturating_add(self.failed)
            .saturating_add(self.cancelled)
    }
}

/// How a run ended.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RunEnd {
    Completed,
    Failed,
    Cancelled,
}

/// When an attempt was admitted, and when it was handed to a worker.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AttemptTiming {
    queued_at: Duration,
    started_at: Duration,
}

impl AttemptTiming {
    /// An attempt admitted at `now`. It counts as waiting until [`Self::start`].
    pub(crate) const fn admitted(now: Duration) -> Self {
        Self {
            queued_at: now,
            started_at: now,
        }
    }

    pub(crate) const fn start(&mut self, now: Duration) {
        self.started_at = now;
    }
}

/// Counters for one profiling session.
#[derive(Debug)]
pub(crate) struct Profiler {
    clock: Arc<dyn Clock>,
    began_at: Duration,
    nodes: BTreeMap<NodeId, NodeProfile>,
}

impl Profiler {
    pub(crate) fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            began_at: clock.now(),
            clock,
            nodes: BTreeMap::new(),
        }
    }

    pub(crate) fn now(&self) -> Duration {
        self.clock.now()
    }

    pub(crate) fn report(&self) -> ProfileReport {
        ProfileReport {
            elapsed_ns: nanos(self.now().saturating_sub(self.began_at)),
            nodes: self.nodes.values().cloned().collect(),
        }
    }

    fn entry(&mut self, comp: &ComputationNode) -> &mut NodeProfile {
        self.nodes
            .entry(comp.id.clone())
            .or_insert_with(|| NodeProfile {
                node: comp.id.clone(),
                kind: comp.computation.clone(),
                completed: 0,
                failed: 0,
                cancelled: 0,
                previews: 0,
                speculative: 0,
                reused: 0,
                run_total_ns: 0,
                run_max_ns: 0,
                queued_total_ns: 0,
                queued_max_ns: 0,
            })
    }

    pub(crate) fn record_reuse(&mut self, comp: &ComputationNode) {
        let entry = self.entry(comp);
        entry.reused = entry.reused.saturating_add(1);
    }

    pub(crate) fn record_run(
        &mut self,
        comp: &ComputationNode,
        timing: AttemptTiming,
        end: RunEnd,
        is_preview: bool,
        is_speculative: bool,
    ) {
        let ran = nanos(self.now().saturating_sub(timing.started_at));
        let queued = nanos(timing.started_at.saturating_sub(timing.queued_at));
        let entry = self.entry(comp);
        let count = match end {
            RunEnd::Completed => &mut entry.completed,
            RunEnd::Failed => &mut entry.failed,
            RunEnd::Cancelled => &mut entry.cancelled,
        };
        *count = count.saturating_add(1);
        entry.previews = entry.previews.saturating_add(u64::from(is_preview));
        entry.speculative = entry.speculative.saturating_add(u64::from(is_speculative));
        entry.run_total_ns = entry.run_total_ns.saturating_add(ran);
        entry.run_max_ns = entry.run_max_ns.max(ran);
        entry.queued_total_ns = entry.queued_total_ns.saturating_add(queued);
        entry.queued_max_ns = entry.queued_max_ns.max(queued);
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
