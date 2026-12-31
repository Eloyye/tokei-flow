//! Versioned, read-only inspection of TokeiFlow graphs, snapshots and profiles.
//! No algorithms are loaded.
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{self, Read};

use serde::{Deserialize, Serialize};
use tokeiflow::{
    GraphInspection, InputStateKind, KEY_ENCODING_VERSION, NodeId, NodeRecord, NodeRoleSummary,
    PortKind, ProfileReport, ProvenanceSnapshot, ResultRecord, Scope, SnapshotComparison,
    VALUE_ENCODING_VERSION,
};

mod text;

const VERSION: u32 = 1;
// Snapshots hold digests. Digests from two encodings cannot be compared, so a new encoding
// needs a new document version.
const _: () = assert!(KEY_ENCODING_VERSION == 1 && VALUE_ENCODING_VERSION == 1);
const MAX_GRAPH_BYTES: usize = 1 << 20;
const MAX_BYTES: usize = 16 << 20;
const VIEWER: &str = include_str!("viewer.html");
const VIEWER_DATA: &str = "__TOKEIFLOW_DATA__";
const USAGE: &str = "\
Usage:
  tokeiflow inspect FILE [--target NODE] [--json | --html [--profile PROFILE]]
  tokeiflow compare BEFORE AFTER [--json]
  tokeiflow profile FILE

inspect  Show an exported graph or snapshot. --html writes a self-contained page.
compare  Explain what changed between two snapshots.
profile  Show how often each computation ran, how long it took and what was reused.

Use - for stdin. Files hold names, identities and timings. They never hold values.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u32,
    graph: Option<GraphInspection>,
    snapshot: Option<ProvenanceSnapshot>,
    profile: Option<ProfileReport>,
}

/// The single payload of a document, stored under its own field name.
#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
enum Body {
    Graph(GraphInspection),
    Snapshot(ProvenanceSnapshot),
    Profile(ProfileReport),
    Comparison(SnapshotComparison),
}

impl Body {
    fn parse(bytes: &[u8]) -> Result<Self, &'static str> {
        if bytes.len() > MAX_BYTES {
            return Err("document exceeds 16 MiB");
        }
        let document: Document = serde_json::from_slice(bytes).map_err(|_| "invalid document")?;
        if document.version != VERSION {
            return Err("unsupported document version");
        }
        let body = match (document.graph, document.snapshot, document.profile) {
            (Some(_), None, None) if bytes.len() > MAX_GRAPH_BYTES => {
                return Err("graph export exceeds 1 MiB");
            }
            (Some(graph), None, None) => Self::Graph(graph),
            (None, Some(snapshot), None) => Self::Snapshot(snapshot),
            (None, None, Some(profile)) => Self::Profile(profile),
            _ => return Err("expected one graph, snapshot or profile"),
        };
        body.validate()?;
        Ok(body)
    }

    fn validate(&self) -> Result<(), &'static str> {
        match self {
            Self::Graph(graph) => validate(graph),
            Self::Snapshot(snapshot) => validate_snapshot(snapshot),
            Self::Profile(profile) => validate_profile(profile),
            Self::Comparison(_) => Ok(()),
        }
    }

    fn encode(&self) -> Result<String, &'static str> {
        #[derive(Serialize)]
        struct Versioned<'a> {
            version: u32,
            #[serde(flatten)]
            body: &'a Body,
        }
        let text = serde_json::to_string(&Versioned {
            version: VERSION,
            body: self,
        })
        .map_err(|_| "cannot encode document")?;
        // Reserve one byte for the line terminator emitted by the CLI.
        match self {
            Self::Graph(_) if text.len() >= MAX_GRAPH_BYTES => Err("graph export exceeds 1 MiB"),
            Self::Snapshot(_) | Self::Profile(_) if text.len() >= MAX_BYTES => {
                Err("document exceeds 16 MiB")
            }
            _ => Ok(text),
        }
    }

    /// The graph to show, with per-node records when there are any.
    fn into_shown(self, target: Option<&str>) -> Result<Self, &'static str> {
        match self {
            Self::Graph(mut graph) => {
                if let Some(target) = target {
                    restrict(&mut graph, target)?;
                }
                Ok(Self::Graph(graph))
            }
            Self::Snapshot(mut snapshot) => {
                if let Some(target) = target {
                    restrict(&mut snapshot.graph, target)?;
                    let kept: BTreeSet<_> = snapshot.graph.nodes.iter().map(|n| &n.id).collect();
                    snapshot.nodes.retain(|id, _| kept.contains(id));
                }
                Ok(Self::Snapshot(snapshot))
            }
            Self::Profile(_) | Self::Comparison(_) => Err("expected a graph or a snapshot"),
        }
    }
}

fn export_body(body: &Body) -> Result<String, &'static str> {
    body.validate()?;
    body.encode()
}

/// Encode graph structure for the offline CLI. No input or parameter values are exported.
pub fn export(graph: GraphInspection) -> Result<String, &'static str> {
    export_body(&Body::Graph(graph))
}

/// Encode a provenance snapshot for the offline CLI. Values are present as digests only.
pub fn export_snapshot(snapshot: ProvenanceSnapshot) -> Result<String, &'static str> {
    export_body(&Body::Snapshot(snapshot))
}

/// Encode a profile for the offline CLI. It holds node names, counts and durations.
pub fn export_profile(profile: ProfileReport) -> Result<String, &'static str> {
    export_body(&Body::Profile(profile))
}

fn identifier(name: &str) -> Result<(), &'static str> {
    if name.trim().is_empty() || name.chars().any(char::is_control) {
        return Err("invalid graph identifier");
    }
    Ok(())
}

// A structural export deliberately lacks values and executable definitions. Check
// the same edge contracts directly, without manufacturing a runnable engine.
fn validate(graph: &GraphInspection) -> Result<(), &'static str> {
    if graph.node_count != graph.nodes.len() || graph.edge_count != graph.edges.len() {
        return Err("graph counts disagree with records");
    }
    let mut definitions = BTreeMap::new();
    let mut ports = BTreeMap::new();
    for def in &graph.definitions {
        identifier(def.kind.as_str())?;
        identifier(&def.output_schema.name)?;
        identifier(&def.equivalence.contract_id)?;
        if let Some(profile) = &def.external_profile {
            identifier(profile.as_str())?;
        }
        let mut required = 0;
        for port in &def.ports {
            identifier(port.name.as_str())?;
            identifier(&port.schema.name)?;
            required += usize::from(port.kind == PortKind::Required);
            if ports.insert((&def.kind, &port.name), port).is_some() {
                return Err("duplicate port");
            }
        }
        if definitions.insert(&def.kind, (def, required)).is_some() {
            return Err("duplicate computation kind");
        }
    }
    let mut nodes = BTreeMap::new();
    let mut missing = BTreeMap::new();
    for (rank, node) in graph.nodes.iter().enumerate() {
        identifier(node.id.as_str())?;
        identifier(node.workspace.as_str())?;
        identifier(node.selection.as_str())?;
        let schema = match &node.role {
            NodeRoleSummary::Input { schema } => {
                identifier(&schema.name)?;
                schema
            }
            NodeRoleSummary::Computation {
                kind,
                version,
                scope,
                output_schema,
                parameter_keys,
            } => {
                let (def, required) = definitions.get(kind).ok_or("unknown computation kind")?;
                if def.version != *version || def.output_schema != *output_schema {
                    return Err("inconsistent computation metadata");
                }
                if let Scope::Keyed { domain, key } = scope {
                    identifier(domain)?;
                    identifier(key)?;
                }
                let mut keys = BTreeSet::new();
                for key in parameter_keys {
                    identifier(key)?;
                    if !keys.insert(key) {
                        return Err("duplicate parameter key");
                    }
                }
                missing.insert(&node.id, *required);
                output_schema
            }
        };
        if nodes.insert(&node.id, (rank, node, schema)).is_some() {
            return Err("duplicate node");
        }
    }
    let mut bound = BTreeSet::new();
    for edge in &graph.edges {
        let (start, source, schema) = nodes.get(&edge.from).ok_or("unknown producer")?;
        let (end, target, _) = nodes.get(&edge.to).ok_or("unknown consumer")?;
        if start >= end || source.workspace != target.workspace {
            return Err("edge violates topological order or workspace boundary");
        }
        let NodeRoleSummary::Computation { kind, .. } = &target.role else {
            return Err("input cannot consume an edge");
        };
        let port = ports.get(&(kind, &edge.port)).ok_or("unknown input port")?;
        if !bound.insert((&edge.to, &edge.port)) || port.schema != **schema {
            return Err("duplicate binding or incompatible schema");
        }
        if port.kind == PortKind::Required {
            let count = missing.get_mut(&edge.to).ok_or("unknown consumer")?;
            *count = count.checked_sub(1).ok_or("too many required ports")?;
        }
    }
    if missing.values().any(|&count| count != 0) {
        return Err("missing required binding");
    }
    Ok(())
}

fn restrict(graph: &mut GraphInspection, target: &str) -> Result<(), &'static str> {
    let mut upstream = BTreeMap::<&NodeId, Vec<&NodeId>>::new();
    for edge in &graph.edges {
        upstream.entry(&edge.to).or_default().push(&edge.from);
    }
    let root = graph
        .nodes
        .iter()
        .find(|n| n.id.as_str() == target)
        .ok_or("unknown target")?;
    let mut pending = vec![&root.id];
    let mut keep = BTreeSet::new();
    while let Some(id) = pending.pop() {
        if keep.insert(id.clone())
            && let Some(parents) = upstream.get(id)
        {
            pending.extend(parents);
        }
    }
    graph.nodes.retain(|n| keep.contains(&n.id));
    graph.edges.retain(|e| keep.contains(&e.to));
    let kinds: BTreeSet<_> = graph
        .nodes
        .iter()
        .filter_map(|node| match &node.role {
            NodeRoleSummary::Computation { kind, .. } => Some(kind),
            NodeRoleSummary::Input { .. } => None,
        })
        .collect();
    graph.definitions.retain(|d| kinds.contains(&d.kind));
    graph.node_count = graph.nodes.len();
    graph.edge_count = graph.edges.len();
    Ok(())
}

fn validate_snapshot(snapshot: &ProvenanceSnapshot) -> Result<(), &'static str> {
    identifier(&snapshot.name)?;
    validate(&snapshot.graph)?;
    if snapshot.nodes.len() != snapshot.graph.nodes.len() {
        return Err("snapshot records disagree with the graph");
    }
    // Nodes are in topological order, so every producer is checked before its consumers.
    let mut usable = BTreeMap::new();
    let mut upstream = BTreeMap::<_, Vec<_>>::new();
    for edge in &snapshot.graph.edges {
        upstream.entry(&edge.to).or_default().push(&edge.from);
    }
    for node in &snapshot.graph.nodes {
        let is_usable = match (&node.role, snapshot.nodes.get(&node.id)) {
            (NodeRoleSummary::Input { .. }, Some(NodeRecord::Input { state, artifact_id })) => {
                if artifact_id.is_some() != (*state == InputStateKind::Available) {
                    return Err("input state disagrees with its identity");
                }
                matches!(
                    state,
                    InputStateKind::Available | InputStateKind::IntentionallyAbsent
                )
            }
            (
                NodeRoleSummary::Computation { parameter_keys, .. },
                Some(NodeRecord::Computation { parameters, result }),
            ) => {
                let keys: BTreeSet<_> = parameter_keys.iter().collect();
                if !parameters.keys().eq(keys) {
                    return Err("snapshot parameters disagree with the graph");
                }
                let is_current = matches!(result, ResultRecord::Current { .. });
                let mut sources = upstream.get(&node.id).into_iter().flatten();
                if is_current && !sources.all(|id| usable.get(id) == Some(&true)) {
                    return Err("current result depends on unusable evidence");
                }
                is_current
            }
            _ => return Err("snapshot records disagree with the graph"),
        };
        usable.insert(&node.id, is_usable);
    }
    Ok(())
}

fn validate_profile(profile: &ProfileReport) -> Result<(), &'static str> {
    let mut seen = BTreeSet::new();
    for node in &profile.nodes {
        identifier(node.node.as_str())?;
        identifier(node.kind.as_str())?;
        let runs = node.runs();
        if !seen.insert(&node.node)
            || node.previews > runs
            || node.speculative > runs
            || node.run_max_ns > node.run_total_ns
            || node.queued_max_ns > node.queued_total_ns
            || (runs == 0 && (node.run_total_ns, node.queued_total_ns) != (0, 0))
        {
            return Err("inconsistent profile");
        }
    }
    Ok(())
}

/// Check a graph or snapshot document and optionally restrict it to a target's dependency
/// closure. Returns text, or another document when `json` is set.
pub fn inspect(bytes: &[u8], target: Option<&str>, json: bool) -> Result<String, &'static str> {
    let body = Body::parse(bytes)?.into_shown(target)?;
    match &body {
        _ if json => body.encode(),
        Body::Snapshot(snapshot) => Ok(text::graph(&snapshot.graph, Some(snapshot))),
        Body::Graph(graph) => Ok(text::graph(graph, None)),
        Body::Profile(_) | Body::Comparison(_) => Err("expected a graph or a snapshot"),
    }
}

/// Render a graph or snapshot document as one self-contained HTML page.
///
/// The page loads nothing and sends nothing. `profile` adds run counts and timings and has to
/// come from the same graph.
pub fn view(
    bytes: &[u8],
    profile: Option<&[u8]>,
    target: Option<&str>,
) -> Result<String, &'static str> {
    #[derive(Serialize)]
    struct Page {
        #[serde(flatten)]
        shown: Body,
        profile: Option<ProfileReport>,
    }
    let shown = Body::parse(bytes)?;
    let mut profile = match profile.map(Body::parse).transpose()? {
        None => None,
        Some(Body::Profile(profile)) => Some(profile),
        Some(_) => return Err("expected a profile"),
    };
    if let Some(profile) = &profile {
        let kinds = computation_kinds(&shown);
        if !(profile.nodes.iter()).all(|node| kinds.get(&node.node) == Some(&&node.kind)) {
            return Err("profile does not match the graph");
        }
    }
    let shown = shown.into_shown(target)?;
    if let Some(profile) = &mut profile {
        let kinds = computation_kinds(&shown);
        profile.nodes.retain(|node| kinds.contains_key(&node.node));
    }
    let json =
        serde_json::to_string(&Page { shown, profile }).map_err(|_| "cannot encode document")?;
    let data = escape_script_json(&json);
    Ok(VIEWER.replacen(VIEWER_DATA, &data, 1))
}

/// Escape characters that can close an HTML `<script>` element or break JS/HTML parsers.
fn escape_script_json(json: &str) -> String {
    let mut out = String::with_capacity(json.len());
    for ch in json.chars() {
        match ch {
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            other => out.push(other),
        }
    }
    out
}

fn computation_kinds(body: &Body) -> BTreeMap<&NodeId, &tokeiflow::ComputationKind> {
    let graph = match body {
        Body::Graph(graph) => graph,
        Body::Snapshot(snapshot) => &snapshot.graph,
        Body::Profile(_) | Body::Comparison(_) => return BTreeMap::new(),
    };
    (graph.nodes.iter())
        .filter_map(|node| match &node.role {
            NodeRoleSummary::Computation { kind, .. } => Some((&node.id, kind)),
            NodeRoleSummary::Input { .. } => None,
        })
        .collect()
}

/// Explain what changed between two snapshot documents, as text or as a JSON document.
pub fn compare(before: &[u8], after: &[u8], json: bool) -> Result<String, &'static str> {
    let (Body::Snapshot(before), Body::Snapshot(after)) =
        (Body::parse(before)?, Body::parse(after)?)
    else {
        return Err("expected two snapshots");
    };
    let comparison = before.compare(&after);
    if json {
        Body::Comparison(comparison).encode()
    } else {
        Ok(text::comparison(&comparison))
    }
}

/// Render a profile document as a table, slowest computation first.
pub fn profile(bytes: &[u8]) -> Result<String, &'static str> {
    match Body::parse(bytes)? {
        Body::Profile(profile) => Ok(text::profile(profile)),
        _ => Err("expected a profile"),
    }
}

fn read(file: &str) -> Result<Vec<u8>, &'static str> {
    let reader: Box<dyn Read> = if file == "-" {
        Box::new(io::stdin())
    } else {
        Box::new(File::open(file).map_err(|_| "cannot open file")?)
    };
    let mut bytes = Vec::new();
    reader
        .take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read file")?;
    Ok(bytes)
}

/// Shared command for the native binary and the installed Python console script.
pub fn run(args: Vec<String>) -> Result<String, &'static str> {
    if args
        .iter()
        .any(|arg| matches!(arg.as_str(), "--help" | "-h"))
    {
        return Ok(USAGE.to_owned());
    }
    let mut args = args.into_iter();
    let command = args.next().ok_or(USAGE)?;
    let (mut files, mut target, mut profile_file) = (Vec::new(), None, None);
    let (mut json, mut html) = (false, false);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--json" if !json => json = true,
            "--html" if !html => html = true,
            "--target" if target.is_none() => target = Some(args.next().ok_or(USAGE)?),
            "--profile" if profile_file.is_none() => {
                profile_file = Some(args.next().ok_or(USAGE)?);
            }
            option if option.starts_with("--") => return Err(USAGE),
            _ => files.push(arg),
        }
    }
    let all = files.iter().chain(&profile_file);
    if all.filter(|file| *file == "-").count() > 1 {
        return Err("only one file can be read from stdin");
    }
    let inspecting = command == "inspect";
    if (!inspecting && (target.is_some() || html)) || (json && html) {
        return Err(USAGE);
    }
    match (command.as_str(), files.as_slice(), profile_file) {
        ("inspect", [file], profile) if html => view(
            &read(file)?,
            profile.map(|file| read(&file)).transpose()?.as_deref(),
            target.as_deref(),
        ),
        ("inspect", [file], None) => inspect(&read(file)?, target.as_deref(), json),
        ("compare", [before, after], None) => compare(&read(before)?, &read(after)?, json),
        ("profile", [file], None) if !json => profile(&read(file)?),
        _ => Err(USAGE),
    }
}
