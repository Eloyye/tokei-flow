//! Versioned, read-only inspection of TokeiFlow graphs. No algorithms are loaded.
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, Read};

use serde::{Deserialize, Serialize};
use tokeiflow::{GraphInspection, NodeId, NodeRoleSummary, PortKind, Scope};

const VERSION: u32 = 1;
const MAX_BYTES: usize = 1 << 20;
const USAGE: &str = "Usage: tokeiflow inspect FILE [--target NODE] [--json]\nUse - for stdin. Only structural graph metadata is read.";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Export {
    version: u32,
    graph: GraphInspection,
}

/// Encode a structural snapshot for the offline CLI. No input or parameter values are exported.
pub fn export(graph: GraphInspection) -> Result<String, &'static str> {
    validate(&graph)?;
    encode(&Export {
        version: VERSION,
        graph,
    })
}

fn encode(document: &Export) -> Result<String, &'static str> {
    let text = serde_json::to_string(document).map_err(|_| "cannot encode graph")?;
    // Reserve one byte for the line terminator emitted by the CLI.
    if text.len() >= MAX_BYTES {
        return Err("graph export exceeds 1 MiB");
    }
    Ok(text)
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

fn render(graph: &GraphInspection) -> String {
    let profiles: BTreeMap<_, _> = graph
        .definitions
        .iter()
        .filter_map(|def| Some((&def.kind, def.external_profile.as_ref()?)))
        .collect();
    let mut out = format!("Nodes: {}  Edges: {}", graph.node_count, graph.edge_count);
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

/// Validate a bounded v1 document and optionally restrict it to a target's dependency closure.
pub fn inspect(bytes: &[u8], target: Option<&str>, json: bool) -> Result<String, &'static str> {
    if bytes.len() > MAX_BYTES {
        return Err("graph export exceeds 1 MiB");
    }
    let mut document: Export =
        serde_json::from_slice(bytes).map_err(|_| "invalid graph document")?;
    if document.version != VERSION {
        return Err("unsupported graph version");
    }
    validate(&document.graph)?;
    if let Some(target) = target {
        restrict(&mut document.graph, target)?;
    }
    if json {
        encode(&document)
    } else {
        Ok(render(&document.graph))
    }
}

/// Shared command for the native binary and the installed Python console script.
pub fn run(args: Vec<String>) -> Result<String, &'static str> {
    let mut args = args.into_iter();
    match args.next().as_deref() {
        Some("--help" | "-h") => return Ok(USAGE.to_owned()),
        Some("inspect") => (),
        _ => return Err(USAGE),
    }
    let file = args.next().ok_or(USAGE)?;
    if matches!(file.as_str(), "-h" | "--help") {
        return Ok(USAGE.to_owned());
    }
    let mut target = None;
    let mut json = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--json" if !json => json = true,
            "--target" if target.is_none() => target = Some(args.next().ok_or(USAGE)?),
            _ => return Err(USAGE),
        }
    }
    let reader: Box<dyn Read> = if file == "-" {
        Box::new(io::stdin())
    } else {
        Box::new(File::open(file).map_err(|_| "cannot open graph file")?)
    };
    let mut bytes = Vec::new();
    reader
        .take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read graph")?;
    inspect(&bytes, target.as_deref(), json)
}
