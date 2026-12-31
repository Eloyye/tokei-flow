//! Named provenance snapshots and their comparison (M8, Q31).
//!
//! A [`ProvenanceSnapshot`] records which inputs, definitions and results a graph had at one
//! moment, as identities only. It answers "what changed between these two states, and why?".
//! It holds no input, parameter or result values, so it cannot restore a result or replay a
//! computation.

use std::collections::{BTreeMap, BTreeSet};

use crate::graph::{DefinitionSummary, GraphInspection, NodeRoleSummary, NodeSummary};
use crate::id::{
    ArtifactId, ComputationKey, ComputationKind, EquivalenceDigest, NodeId, PortName,
    SemanticVersion,
};
use crate::input::InputStateKind;

/// The identities of every input, parameter and result in a graph at one moment.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
pub struct ProvenanceSnapshot {
    /// Name chosen by the caller. Names are labels and do not have to be unique.
    pub name: String,
    /// Structure of the graph, without values.
    pub graph: GraphInspection,
    /// One record for every node in `graph`.
    pub nodes: BTreeMap<NodeId, NodeRecord>,
}

/// What a snapshot knows about one node.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
pub enum NodeRecord {
    /// An input supplied by the application.
    Input {
        /// Availability of the input.
        state: InputStateKind,
        /// Identity of the value. Present only when the input is available.
        artifact_id: Option<ArtifactId>,
    },
    /// A computation node.
    Computation {
        /// Identity of each parameter value.
        parameters: BTreeMap<String, ArtifactId>,
        /// The node's result, if it had one.
        result: ResultRecord,
    },
}

/// Whether a computation had a result that answered the inputs in the snapshot.
///
/// A current result consumed exactly the upstream identities recorded in the same snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(deny_unknown_fields))]
pub enum ResultRecord {
    /// The result was valid for the recorded inputs.
    Current {
        /// Semantic identity of the computation and its actual inputs.
        computation_key: ComputationKey,
        /// Exact identity of the output.
        artifact_id: ArtifactId,
        /// Effective identity of the output under its equivalence contract.
        equivalence_digest: EquivalenceDigest,
    },
    /// A result exists, but an edit or invalidation means it no longer answers the inputs.
    Stale,
    /// No result is bound. The node was never requested, or its last attempt failed.
    Missing,
}

impl ResultRecord {
    /// The record without its identities.
    pub const fn status(&self) -> ResultStatus {
        match self {
            Self::Current { .. } => ResultStatus::Current,
            Self::Stale => ResultStatus::Stale,
            Self::Missing => ResultStatus::Missing,
        }
    }
}

/// Availability of a computation's result, without its identities.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ResultStatus {
    /// See [`ResultRecord::Current`].
    Current,
    /// See [`ResultRecord::Stale`].
    Stale,
    /// See [`ResultRecord::Missing`].
    Missing,
}

/// Differences between two snapshots, node by node.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SnapshotComparison {
    /// Name of the earlier snapshot.
    pub before: String,
    /// Name of the later snapshot.
    pub after: String,
    /// Every node of the later graph in topological order, then removed nodes.
    pub nodes: Vec<NodeComparison>,
}

impl SnapshotComparison {
    /// Look up the comparison of one node.
    pub fn node(&self, node: &NodeId) -> Option<&NodeComparison> {
        self.nodes.iter().find(|entry| &entry.node == node)
    }
}

/// How one node differs between two snapshots.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NodeComparison {
    /// The node.
    pub node: NodeId,
    /// What happened to it.
    pub outcome: NodeOutcome,
    /// Direct reasons a computation had different work to do. Follow
    /// [`ChangeCause::Input`] upstream to reach the original edit.
    pub causes: Vec<ChangeCause>,
}

/// What happened to one node between two snapshots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NodeOutcome {
    /// Only the later graph has the node.
    Added,
    /// Only the earlier graph has the node.
    Removed,
    /// The node changed between an input and a computation.
    Replaced,
    /// Same input, or the same computation of the same inputs with the same result.
    Unchanged,
    /// The application supplied a different value or state.
    InputChanged {
        /// Earlier availability.
        before: InputStateKind,
        /// Later availability.
        after: InputStateKind,
    },
    /// The computation had different work to do and arrived at an equivalent result.
    SameResult,
    /// The computation had different work to do and its result differs.
    ResultChanged,
    /// The same computation of the same inputs gave different results. The algorithm is not
    /// deterministic, depends on something it does not declare, or returns a detail that an
    /// upstream equivalence contract ignores.
    Disputed,
    /// At least one snapshot has no current result, so the results cannot be compared.
    Unresolved {
        /// Earlier status.
        before: ResultStatus,
        /// Later status.
        after: ResultStatus,
    },
}

/// A direct reason a computation's work differs between two snapshots.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ChangeCause {
    /// The node belongs to another workspace.
    Workspace,
    /// The algorithm's kind, version, ports, output schema, equivalence contract or external
    /// profile changed. Equal versions mean the definition changed without a version bump.
    Definition {
        /// Earlier kind.
        before_kind: ComputationKind,
        /// Earlier version.
        before_version: SemanticVersion,
        /// Later kind.
        after_kind: ComputationKind,
        /// Later version.
        after_version: SemanticVersion,
    },
    /// The semantic scope changed.
    Scope,
    /// A parameter was added, removed or given another value.
    Parameter(String),
    /// The port received different evidence.
    Input {
        /// The affected port.
        port: PortName,
        /// Node that supplies the port, preferring the later graph.
        upstream: Option<NodeId>,
    },
}

/// Evidence on one port, reduced to what a computation key can distinguish.
#[derive(PartialEq, Eq)]
enum PortEvidence {
    Absent,
    /// Exact contracts compare the output itself, so inputs and computations are comparable.
    Exact(ArtifactId),
    /// The digest covers the contract, so digests from two contracts never match.
    Canonical(EquivalenceDigest),
    Unknown,
}

/// Lookups over one snapshot. Inconsistent data reads as unknown and never panics.
struct View<'a> {
    records: &'a BTreeMap<NodeId, NodeRecord>,
    nodes: BTreeMap<&'a NodeId, &'a NodeSummary>,
    definitions: BTreeMap<&'a ComputationKind, &'a DefinitionSummary>,
    sources: BTreeMap<&'a NodeId, BTreeMap<&'a PortName, &'a NodeId>>,
}

impl<'a> View<'a> {
    fn new(snapshot: &'a ProvenanceSnapshot) -> Self {
        let graph = &snapshot.graph;
        let mut sources = BTreeMap::<_, BTreeMap<_, _>>::new();
        for edge in &graph.edges {
            sources
                .entry(&edge.to)
                .or_default()
                .insert(&edge.port, &edge.from);
        }
        Self {
            records: &snapshot.nodes,
            nodes: graph.nodes.iter().map(|node| (&node.id, node)).collect(),
            definitions: graph
                .definitions
                .iter()
                .map(|def| (&def.kind, def))
                .collect(),
            sources,
        }
    }

    fn definition(&self, node: &NodeSummary) -> Option<&'a DefinitionSummary> {
        match &node.role {
            NodeRoleSummary::Computation { kind, .. } => self.definitions.get(kind).copied(),
            NodeRoleSummary::Input { .. } => None,
        }
    }

    fn source(&self, node: &NodeId, port: &PortName) -> Option<&'a NodeId> {
        self.sources.get(node)?.get(port).copied()
    }

    fn evidence(&self, node: &NodeId, port: &PortName) -> PortEvidence {
        let Some(upstream) = self.source(node, port) else {
            return PortEvidence::Absent;
        };
        match self.records.get(upstream) {
            Some(NodeRecord::Input {
                state: InputStateKind::IntentionallyAbsent,
                ..
            }) => PortEvidence::Absent,
            Some(NodeRecord::Input {
                artifact_id: Some(artifact),
                ..
            }) => PortEvidence::Exact(*artifact),
            Some(NodeRecord::Computation {
                result:
                    ResultRecord::Current {
                        artifact_id,
                        equivalence_digest,
                        ..
                    },
                ..
            }) => match self.nodes.get(upstream).and_then(|n| self.definition(n)) {
                Some(def) if def.equivalence.is_exact => PortEvidence::Exact(*artifact_id),
                Some(_) => PortEvidence::Canonical(*equivalence_digest),
                None => PortEvidence::Unknown,
            },
            _ => PortEvidence::Unknown,
        }
    }
}

/// Whether two definitions describe the same algorithm. Cache policy is an operational choice
/// and has no effect on results.
fn same_definition(before: &DefinitionSummary, after: &DefinitionSummary) -> bool {
    before.kind == after.kind
        && before.version == after.version
        && before.output_schema == after.output_schema
        && before.equivalence == after.equivalence
        && before.external_profile == after.external_profile
        && before.ports == after.ports
}

impl ProvenanceSnapshot {
    /// Explain how `after` differs from this earlier snapshot.
    ///
    /// The snapshots can come from different processes or from graphs with different nodes.
    pub fn compare(&self, after: &Self) -> SnapshotComparison {
        let (old, new) = (View::new(self), View::new(after));
        let mut nodes: Vec<_> = after
            .graph
            .nodes
            .iter()
            .map(|node| match old.nodes.get(&node.id) {
                Some(before) => compare_node(&old, &new, before, node),
                None => NodeComparison {
                    node: node.id.clone(),
                    outcome: NodeOutcome::Added,
                    causes: Vec::new(),
                },
            })
            .collect();
        nodes.extend(
            self.graph
                .nodes
                .iter()
                .filter(|node| !new.nodes.contains_key(&node.id))
                .map(|node| NodeComparison {
                    node: node.id.clone(),
                    outcome: NodeOutcome::Removed,
                    causes: Vec::new(),
                }),
        );
        SnapshotComparison {
            before: self.name.clone(),
            after: after.name.clone(),
            nodes,
        }
    }
}

fn compare_node(
    old: &View<'_>,
    new: &View<'_>,
    before: &NodeSummary,
    after: &NodeSummary,
) -> NodeComparison {
    let id = &after.id;
    let (outcome, causes) = match (old.records.get(id), new.records.get(id)) {
        (
            Some(NodeRecord::Input {
                state: was,
                artifact_id: old_value,
            }),
            Some(NodeRecord::Input {
                state: is,
                artifact_id: new_value,
            }),
        ) => {
            let outcome = if (was, old_value) == (is, new_value) {
                NodeOutcome::Unchanged
            } else {
                NodeOutcome::InputChanged {
                    before: *was,
                    after: *is,
                }
            };
            (outcome, Vec::new())
        }
        (
            Some(NodeRecord::Computation {
                parameters: old_parameters,
                result: old_result,
            }),
            Some(NodeRecord::Computation {
                parameters: new_parameters,
                result: new_result,
            }),
        ) => {
            let outcome = compare_results(old_result, new_result);
            let causes = if matches!(outcome, NodeOutcome::Unchanged | NodeOutcome::Disputed) {
                Vec::new()
            } else {
                causes(old, new, before, after, old_parameters, new_parameters)
            };
            (outcome, causes)
        }
        _ => (NodeOutcome::Replaced, Vec::new()),
    };
    NodeComparison {
        node: id.clone(),
        outcome,
        causes,
    }
}

fn compare_results(before: &ResultRecord, after: &ResultRecord) -> NodeOutcome {
    let (
        ResultRecord::Current {
            computation_key: old_key,
            artifact_id: old_artifact,
            equivalence_digest: old_digest,
        },
        ResultRecord::Current {
            computation_key: new_key,
            artifact_id: new_artifact,
            equivalence_digest: new_digest,
        },
    ) = (before, after)
    else {
        return NodeOutcome::Unresolved {
            before: before.status(),
            after: after.status(),
        };
    };
    let same_artifact = old_artifact == new_artifact;
    match (old_key == new_key, same_artifact) {
        (true, true) => NodeOutcome::Unchanged,
        (true, false) => NodeOutcome::Disputed,
        (false, _) if same_artifact || old_digest == new_digest => NodeOutcome::SameResult,
        (false, _) => NodeOutcome::ResultChanged,
    }
}

/// Everything a computation key covers, compared part by part.
fn causes(
    old: &View<'_>,
    new: &View<'_>,
    before: &NodeSummary,
    after: &NodeSummary,
    old_parameters: &BTreeMap<String, ArtifactId>,
    new_parameters: &BTreeMap<String, ArtifactId>,
) -> Vec<ChangeCause> {
    let mut causes = Vec::new();
    if before.workspace != after.workspace {
        causes.push(ChangeCause::Workspace);
    }
    let (Some(old_def), Some(new_def)) = (old.definition(before), new.definition(after)) else {
        return causes;
    };
    if !same_definition(old_def, new_def) {
        causes.push(ChangeCause::Definition {
            before_kind: old_def.kind.clone(),
            before_version: old_def.version,
            after_kind: new_def.kind.clone(),
            after_version: new_def.version,
        });
    }
    if let (
        NodeRoleSummary::Computation { scope: was, .. },
        NodeRoleSummary::Computation { scope: is, .. },
    ) = (&before.role, &after.role)
        && was != is
    {
        causes.push(ChangeCause::Scope);
    }
    let keys: BTreeSet<_> = old_parameters.keys().chain(new_parameters.keys()).collect();
    causes.extend(
        keys.into_iter()
            .filter(|key| old_parameters.get(*key) != new_parameters.get(*key))
            .map(|key| ChangeCause::Parameter(key.clone())),
    );
    let ports: BTreeSet<_> = old_def
        .ports
        .iter()
        .chain(&new_def.ports)
        .map(|port| &port.name)
        .collect();
    causes.extend(
        ports
            .into_iter()
            .filter(|port| old.evidence(&before.id, port) != new.evidence(&after.id, port))
            .map(|port| ChangeCause::Input {
                port: port.clone(),
                upstream: new
                    .source(&after.id, port)
                    .or_else(|| old.source(&before.id, port))
                    .cloned(),
            }),
    );
    causes
}
