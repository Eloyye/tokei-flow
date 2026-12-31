//! Plain-text reports. Node, port and parameter names are quoted because they can hold anything
//! printable, including spaces.
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use tokeiflow::{
    ChangeCause, GraphInspection, InputStateKind, NodeOutcome, NodeRecord, NodeRoleSummary,
    ProfileReport, ProvenanceSnapshot, ResultStatus, SnapshotComparison,
};

const fn input_status(state: InputStateKind) -> &'static str {
    match state {
        InputStateKind::Available => "available",
        InputStateKind::IntentionallyAbsent => "absent",
        InputStateKind::Unavailable => "unavailable",
        InputStateKind::Failed => "failed",
    }
}

const fn result_status(status: ResultStatus) -> &'static str {
    match status {
        ResultStatus::Current => "current",
        ResultStatus::Stale => "stale",
        ResultStatus::Missing => "missing",
    }
}

pub(crate) fn graph(graph: &GraphInspection, snapshot: Option<&ProvenanceSnapshot>) -> String {
    let profiles: BTreeMap<_, _> = graph
        .definitions
        .iter()
        .filter_map(|def| Some((&def.kind, def.external_profile.as_ref()?)))
        .collect();
    let mut out = String::new();
    if let Some(snapshot) = snapshot {
        let _ = writeln!(out, "Snapshot: {:?}", snapshot.name);
    }
    let _ = write!(
        out,
        "Nodes: {}  Edges: {}",
        graph.node_count, graph.edge_count
    );
    for node in &graph.nodes {
        let _ = write!(out, "\n{:?}  ", node.id.as_str());
        match &node.role {
            NodeRoleSummary::Input { schema } => {
                let _ = write!(out, "input {schema}");
            }
            NodeRoleSummary::Computation {
                kind,
                version,
                output_schema,
                ..
            } => {
                let _ = write!(out, "{kind}@{version} -> {output_schema}");
                if let Some(profile) = profiles.get(kind) {
                    let _ = write!(out, " [external: {profile}]");
                }
            }
        }
        let status = match snapshot.and_then(|snapshot| snapshot.nodes.get(&node.id)) {
            Some(NodeRecord::Input { state, .. }) => input_status(*state),
            Some(NodeRecord::Computation { result, .. }) => result_status(result.status()),
            None => continue,
        };
        let _ = write!(out, "  ({status})");
    }
    for edge in &graph.edges {
        let _ = write!(
            out,
            "\n{:?} -> {:?}.{:?}",
            edge.from.as_str(),
            edge.to.as_str(),
            edge.port.as_str()
        );
    }
    out
}

fn outcome(outcome: NodeOutcome) -> String {
    let fixed = match outcome {
        NodeOutcome::Added => "added",
        NodeOutcome::Removed => "removed",
        NodeOutcome::Replaced => "changed between an input and a computation",
        NodeOutcome::Unchanged => "unchanged",
        NodeOutcome::InputChanged {
            before: InputStateKind::Available,
            after: InputStateKind::Available,
        } => "input changed",
        NodeOutcome::InputChanged { before, after } => {
            return format!("input {} -> {}", input_status(before), input_status(after));
        }
        NodeOutcome::SameResult => "same result",
        NodeOutcome::ResultChanged => "result changed",
        NodeOutcome::Disputed => {
            "different result from the same work (not deterministic, or an undeclared input)"
        }
        NodeOutcome::Unresolved { before, after } => {
            return format!(
                "result {} -> {}",
                result_status(before),
                result_status(after)
            );
        }
    };
    fixed.to_owned()
}

fn cause(cause: &ChangeCause) -> String {
    match cause {
        ChangeCause::Workspace => "workspace changed".to_owned(),
        ChangeCause::Definition {
            before_kind,
            before_version,
            after_kind,
            after_version,
        } if (before_kind, before_version) == (after_kind, after_version) => {
            format!("definition of {after_kind}@{after_version} changed without a new version")
        }
        ChangeCause::Definition {
            before_kind,
            before_version,
            after_kind,
            after_version,
        } => format!("definition {before_kind}@{before_version} -> {after_kind}@{after_version}"),
        ChangeCause::Scope => "scope changed".to_owned(),
        ChangeCause::Parameter(key) => format!("parameter {key:?} changed"),
        ChangeCause::Input { port, upstream } => match upstream {
            Some(node) => format!(
                "input {:?} changed, from {:?}",
                port.as_str(),
                node.as_str()
            ),
            None => format!("input {:?} changed", port.as_str()),
        },
    }
}

/// List every node with a difference. Nodes nobody asked for in either state are only counted.
pub(crate) fn comparison(comparison: &SnapshotComparison) -> String {
    let (mut unchanged, mut unresolved) = (0_usize, 0_usize);
    let mut details = String::new();
    for node in &comparison.nodes {
        match node.outcome {
            NodeOutcome::Unchanged => unchanged += 1,
            NodeOutcome::Unresolved { before, after }
                if before != ResultStatus::Current && after != ResultStatus::Current =>
            {
                unresolved += 1;
            }
            found => {
                let _ = write!(details, "\n{:?}  {}", node.node.as_str(), outcome(found));
                for reason in &node.causes {
                    let _ = write!(details, "\n    {}", cause(reason));
                }
            }
        }
    }
    let mut out = format!("{:?} -> {:?}", comparison.before, comparison.after);
    let _ = write!(
        out,
        "\nChanged: {}  Unchanged: {unchanged}",
        comparison.nodes.len() - unchanged - unresolved
    );
    if unresolved > 0 {
        let _ = write!(out, "  No current result in either: {unresolved}");
    }
    out + &details
}

fn duration(nanos: u64) -> String {
    format!("{:.1?}", Duration::from_nanos(nanos))
}

pub(crate) fn profile(mut report: ProfileReport) -> String {
    report
        .nodes
        .sort_by_key(|node| (Reverse(node.run_total_ns), Reverse(node.runs())));
    let header = [
        "node",
        "computation",
        "runs",
        "failed",
        "cancelled",
        "preview",
        "speculative",
        "reused",
        "run total",
        "run max",
        "queued",
    ];
    let mut rows = vec![header.map(str::to_owned)];
    rows.extend(report.nodes.iter().map(|node| {
        [
            format!("{:?}", node.node.as_str()),
            node.kind.to_string(),
            node.runs().to_string(),
            node.failed.to_string(),
            node.cancelled.to_string(),
            node.previews.to_string(),
            node.speculative.to_string(),
            node.reused.to_string(),
            duration(node.run_total_ns),
            duration(node.run_max_ns),
            duration(node.queued_total_ns),
        ]
    }));
    let widths: [usize; 11] = std::array::from_fn(|column| {
        (rows.iter().map(|row| row[column].chars().count()))
            .max()
            .unwrap_or(0)
    });
    let mut out = format!("Profiled for {}", duration(report.elapsed_ns));
    for row in rows {
        out.push('\n');
        for (column, (cell, width)) in row.iter().zip(widths).enumerate() {
            let _ = match column {
                0 => write!(out, "{cell:<width$}"),
                1 => write!(out, "  {cell:<width$}"),
                _ => write!(out, "  {cell:>width$}"),
            };
        }
    }
    out
}
