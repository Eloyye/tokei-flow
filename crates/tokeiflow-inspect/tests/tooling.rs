//! M8 documents: snapshots, comparisons, profiles and the HTML page (A18).
use std::error::Error;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use proptest::prelude::*;
use serde_json::{Value, json};
use tokeiflow::{
    ComputationDefinition, Engine, GraphBuilder, ManualClock, NodeBuilder, SemanticVersion,
};
use tokeiflow_inspect::{
    compare, export, export_profile, export_snapshot, inspect, profile, run, view,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// `text -> label <- unit`, with `spare` unconnected. `label` takes 2 ms.
fn engine(version: SemanticVersion, tag: &str) -> TestResult<Engine> {
    let clock = Arc::new(ManualClock::new());
    let ticking = Arc::clone(&clock);
    let mut graph = GraphBuilder::new();
    graph.add_input_with_value("text", "private-input".to_owned())?;
    graph.add_input::<i64>("spare");
    graph.register_computation(
        ComputationDefinition::builder::<String>("label", version)
            .input::<String>("text")
            .build(move |inv| {
                ticking.advance(Duration::from_millis(2));
                Ok(format!("private-result {}", inv.get::<String>("text")?))
            })?,
    );
    graph.add_node(
        NodeBuilder::new("</script>", "label")
            .bind("text", "text")
            .param("tag", format!("private-{tag}"))?,
    );
    let mut engine = Engine::new(graph.build()?);
    engine.start_profiling_with_clock(clock);
    engine.evaluate("</script>")?;
    Ok(engine)
}

struct Documents {
    graph: String,
    snapshot: String,
    profile: String,
}

fn documents(name: &str, version: SemanticVersion, tag: &str) -> TestResult<Documents> {
    let engine = engine(version, tag)?;
    Ok(Documents {
        graph: export(engine.inspect_graph())?,
        snapshot: export_snapshot(engine.capture_snapshot(name)?)?,
        profile: export_profile(engine.profile().ok_or("profiling is on")?)?,
    })
}

fn sample() -> TestResult<Documents> {
    documents("before", SemanticVersion::new(1, 0, 0), "tag")
}

#[test]
fn documents_round_trip_and_never_hold_values() -> TestResult {
    let docs = sample()?;
    for text in [&docs.graph, &docs.snapshot, &docs.profile] {
        assert!(!text.contains("private-"), "{text}");
    }
    assert_eq!(
        inspect(docs.snapshot.as_bytes(), None, true)?,
        docs.snapshot
    );
    let text = inspect(docs.snapshot.as_bytes(), None, false)?;
    assert!(text.starts_with("Snapshot: \"before\"\nNodes: 3  Edges: 1"));
    assert!(text.contains("\"spare\"  input tokeiflow.i64@1.0.0  (unavailable)"));
    assert!(text.contains("tokeiflow.string@1.0.0  (current)"), "{text}");

    // A dependency closure is a complete snapshot of its own.
    let closure = inspect(docs.snapshot.as_bytes(), Some("text"), true)?;
    let records = serde_json::from_str::<Value>(&closure)?["snapshot"]["nodes"].clone();
    assert_eq!(records.as_object().map(serde_json::Map::len), Some(1));
    assert_eq!(inspect(closure.as_bytes(), None, true)?, closure);
    Ok(())
}

#[test]
fn comparison_reports_causes_as_text_and_json() -> TestResult {
    let before = sample()?.snapshot;
    let after = documents("after", SemanticVersion::new(2, 0, 0), "other")?.snapshot;
    assert_eq!(
        compare(before.as_bytes(), after.as_bytes(), false)?,
        "\"before\" -> \"after\"\n\
         Changed: 1  Unchanged: 2\n\
         \"</script>\"  same result\n    \
             definition label@1.0.0 -> label@2.0.0\n    \
             parameter \"tag\" changed"
    );
    let same = compare(before.as_bytes(), before.as_bytes(), false)?;
    assert_eq!(same, "\"before\" -> \"before\"\nChanged: 0  Unchanged: 3");

    let document: Value =
        serde_json::from_str(&compare(before.as_bytes(), after.as_bytes(), true)?)?;
    assert_eq!(document["version"], 1);
    let nodes = document["comparison"]["nodes"].as_array().ok_or("nodes")?;
    assert_eq!(nodes.len(), 3);
    let label = nodes
        .iter()
        .find(|n| n["node"] == "</script>")
        .ok_or("label")?;
    assert_eq!(label["outcome"], "SameResult");
    assert_eq!(label["causes"][1], json!({ "Parameter": "tag" }));
    assert!(compare(before.as_bytes(), sample()?.graph.as_bytes(), false).is_err());
    Ok(())
}

#[test]
fn results_nobody_requested_are_counted_and_not_listed() -> TestResult {
    let mut engine = engine(SemanticVersion::new(1, 0, 0), "tag")?;
    let current = export_snapshot(engine.capture_snapshot("current")?)?;
    engine.set_input("text", "edited".to_owned())?;
    let stale = export_snapshot(engine.capture_snapshot("stale")?)?;
    assert_eq!(
        compare(current.as_bytes(), stale.as_bytes(), false)?,
        "\"current\" -> \"stale\"\nChanged: 2  Unchanged: 1\n\
         \"text\"  input changed\n\
         \"</script>\"  result current -> stale\n    \
             input \"text\" changed, from \"text\""
    );
    let both = compare(stale.as_bytes(), stale.as_bytes(), false)?;
    assert!(both.ends_with("Changed: 0  Unchanged: 2  No current result in either: 1"));
    Ok(())
}

#[test]
fn profile_table_lists_the_slowest_first() -> TestResult {
    let mut document: Value = serde_json::from_str(&sample()?.profile)?;
    let mut quick = document["profile"]["nodes"][0].clone();
    quick["node"] = json!("quick");
    quick["run_total_ns"] = json!(900);
    quick["run_max_ns"] = json!(900);
    document["profile"]["nodes"]
        .as_array_mut()
        .ok_or("nodes")?
        .insert(0, quick);
    let table = profile(&serde_json::to_vec(&document)?)?;
    let lines: Vec<_> = table.lines().collect();
    assert_eq!(lines[0], "Profiled for 2.0ms");
    assert!(lines[1].starts_with("node         computation  runs"));
    assert!(lines[2].starts_with("\"</script>\"  label"));
    assert!(lines[3].starts_with("\"quick\""));
    assert!(lines[3].contains("900.0ns"));
    assert_eq!(lines.len(), 4);
    Ok(())
}

/// The page is a template with one hole, so checking the hole and the policy covers it.
#[test]
fn page_embeds_escaped_data_and_loads_nothing() -> TestResult {
    let docs = sample()?;
    let page = view(
        docs.snapshot.as_bytes(),
        Some(docs.profile.as_bytes()),
        None,
    )?;
    assert!(!page.contains("__TOKEIFLOW_DATA__"));
    assert!(!page.contains("private-"));
    assert!(page.contains("default-src 'none'"));
    assert!(!page.contains("'unsafe-inline'"));
    for loader in [
        "src=",
        "href=",
        "@import",
        "url(",
        "fetch(",
        "import(",
        "innerHTML",
    ] {
        assert!(!page.contains(loader), "{loader}");
    }
    let (_, rest) = page
        .split_once("<script id=\"data\" type=\"application/json\">")
        .ok_or("no data")?;
    let (data, rest) = rest.split_once("</script>").ok_or("unterminated")?;
    for forbidden in ['<', '>', '&', '\u{2028}', '\u{2029}'] {
        assert!(
            !data.contains(forbidden),
            "unescaped {forbidden:?} in JSON data"
        );
    }
    let data: Value = serde_json::from_str(data)?;
    let expected: Value = serde_json::from_str(&docs.snapshot)?;
    assert_eq!(data["snapshot"], expected["snapshot"]);
    let expected: Value = serde_json::from_str(&docs.profile)?;
    assert_eq!(data["profile"], expected["profile"]);
    assert_eq!(rest.matches("</script>").count(), 1);

    assert!(view(docs.graph.as_bytes(), None, Some("text"))?.contains("\"graph\""));
    // Profile entries outside the target's closure are dropped with their nodes.
    let closure = view(
        docs.graph.as_bytes(),
        Some(docs.profile.as_bytes()),
        Some("text"),
    )?;
    assert!(closure.contains("\"nodes\":[]}}</script>"));
    assert!(view(docs.profile.as_bytes(), None, None).is_err());
    assert!(view(docs.graph.as_bytes(), Some(docs.graph.as_bytes()), None).is_err());
    let foreign = docs.profile.replace("\"label\"", "\"other\"");
    assert!(view(docs.graph.as_bytes(), Some(foreign.as_bytes()), None).is_err());
    Ok(())
}

#[test]
fn page_escapes_html_and_line_separator_characters_in_embedded_json() -> TestResult {
    let mut graph = GraphBuilder::new();
    graph.add_input_with_value("a&b<!--c-->\u{2028}\u{2029}", "v".to_owned())?;
    let engine = Engine::new(graph.build()?);
    let snapshot = export_snapshot(engine.capture_snapshot("snap<&>\u{2028}\u{2029}")?)?;
    let page = view(snapshot.as_bytes(), None, None)?;
    let (_, rest) = page
        .split_once("<script id=\"data\" type=\"application/json\">")
        .ok_or("no data")?;
    let (data, _) = rest.split_once("</script>").ok_or("unterminated")?;
    for forbidden in ['<', '>', '&', '\u{2028}', '\u{2029}'] {
        assert!(!data.contains(forbidden), "unescaped {forbidden:?}");
    }
    let decoded: Value = serde_json::from_str(data)?;
    assert_eq!(decoded["snapshot"]["name"], "snap<&>\u{2028}\u{2029}");
    assert_eq!(
        decoded["snapshot"]["graph"]["nodes"][0]["id"],
        "a&b<!--c-->\u{2028}\u{2029}"
    );
    Ok(())
}

#[test]
fn inconsistent_snapshots_and_profiles_are_rejected() -> TestResult {
    let docs = sample()?;
    let snapshot: Value = serde_json::from_str(&docs.snapshot)?;
    let digest = "0".repeat(64);
    let nodes = "/snapshot/nodes";
    for (pointer, replacement) in [
        ("/version", json!(2)),
        ("/snapshot/name", json!("bad\nname")),
        ("/snapshot/graph/node_count", json!(9)),
        (nodes, json!({})),
        // Role, state and identity have to agree.
        (
            &format!("{nodes}/text"),
            snapshot["snapshot"]["nodes"]["<~1script>"].clone(),
        ),
        (&format!("{nodes}/text/Input/artifact_id"), json!(null)),
        (&format!("{nodes}/spare/Input/artifact_id"), json!(digest)),
        (&format!("{nodes}/text/Input/artifact_id"), json!("zz")),
        // A current result cannot rest on an input that has no value.
        (
            &format!("{nodes}/text/Input"),
            json!({ "state": "Unavailable", "artifact_id": null }),
        ),
        (
            &format!("{nodes}/<~1script>/Computation/parameters"),
            json!({ "other": digest }),
        ),
    ] {
        let mut broken = snapshot.clone();
        *broken.pointer_mut(pointer).ok_or("missing field")? = replacement;
        let bytes = serde_json::to_vec(&broken)?;
        assert!(inspect(&bytes, None, false).is_err(), "{pointer}");
        assert!(compare(&bytes, docs.snapshot.as_bytes(), false).is_err());
    }

    let good: Value = serde_json::from_str(&docs.profile)?;
    for (field, replacement) in [
        ("node", json!("")),
        ("previews", json!(2)),
        ("speculative", json!(2)),
        ("run_max_ns", json!(u64::MAX)),
        ("queued_max_ns", json!(1)),
        ("completed", json!(0)),
        ("completed", json!(-1)),
        ("unknown", json!(1)),
    ] {
        let mut broken = good.clone();
        broken["profile"]["nodes"][0][field] = replacement;
        assert!(profile(&serde_json::to_vec(&broken)?).is_err(), "{field}");
    }
    let mut twice = good;
    let entry = twice["profile"]["nodes"][0].clone();
    twice["profile"]["nodes"]
        .as_array_mut()
        .ok_or("nodes")?
        .push(entry);
    assert!(profile(&serde_json::to_vec(&twice)?).is_err());

    // Exactly one payload.
    let mut both: Value = serde_json::from_str(&docs.graph)?;
    both["snapshot"] = snapshot["snapshot"].clone();
    assert!(inspect(&serde_json::to_vec(&both)?, None, false).is_err());
    assert!(inspect(b"{\"version\":1}", None, false).is_err());
    assert!(profile(docs.graph.as_bytes()).is_err());
    assert!(inspect(docs.profile.as_bytes(), None, false).is_err());
    Ok(())
}

#[test]
fn only_graph_exports_keep_the_small_limit() -> TestResult {
    let docs = sample()?;
    let padded = |text: &str, len: usize| {
        let mut bytes = text.as_bytes().to_vec();
        bytes.resize(len, b' ');
        bytes
    };
    let mib = 1 << 20;
    assert!(inspect(&padded(&docs.graph, mib), None, false).is_ok());
    assert!(inspect(&padded(&docs.graph, mib + 1), None, false).is_err());
    assert!(inspect(&padded(&docs.snapshot, 16 * mib), None, false).is_ok());
    assert!(inspect(&padded(&docs.snapshot, 16 * mib + 1), None, false).is_err());
    Ok(())
}

#[test]
fn command_line_accepts_each_documented_form() -> TestResult {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let docs = sample()?;
    let write = |name: &str, text: &str| -> TestResult<String> {
        let path = directory.join(name);
        fs::write(&path, text)?;
        Ok(path.to_str().ok_or("path")?.to_owned())
    };
    let graph = write("graph.json", &docs.graph)?;
    let snapshot = write("snapshot.json", &docs.snapshot)?;
    let timing = write("profile.json", &docs.profile)?;
    let call = |args: &[&str]| run(args.iter().map(|&arg| arg.to_owned()).collect());

    assert_eq!(call(&["inspect", &graph, "--json"])?, docs.graph);
    assert_eq!(
        call(&["inspect", "--html", &snapshot, "--profile", &timing])?,
        view(
            docs.snapshot.as_bytes(),
            Some(docs.profile.as_bytes()),
            None
        )?
    );
    assert!(call(&["inspect", &snapshot, "--target", "text"])?.contains("Nodes: 1"));
    assert!(call(&["compare", &snapshot, &snapshot])?.contains("Changed: 0"));
    assert!(call(&["compare", &snapshot, &snapshot, "--json"])?.starts_with("{\"version\":1"));
    assert_eq!(
        call(&["profile", &timing])?,
        profile(docs.profile.as_bytes())?
    );
    for help in [&["--help"][..], &["inspect", "-h"], &["compare", "--help"]] {
        assert!(call(help)?.starts_with("Usage:"));
    }
    for wrong in [
        &[][..],
        &["unknown", &graph],
        &["inspect"],
        &["inspect", &graph, &graph],
        &["inspect", &graph, "--json", "--html"],
        &["inspect", &graph, "--json", "--json"],
        &["inspect", &graph, "--profile", &timing],
        &["inspect", &graph, "--target"],
        &["inspect", &graph, "--other"],
        &["compare", &snapshot],
        &["compare", &snapshot, &snapshot, "--html"],
        &["compare", &snapshot, &snapshot, "--target", "text"],
        &["compare", "-", "-"],
        &["profile", &timing, "--json"],
        &["profile", &timing, "--profile", &timing],
        &["inspect", "no such file"],
    ] {
        assert!(call(wrong).is_err(), "{wrong:?}");
    }
    Ok(())
}

proptest! {
    /// Flip bytes in real documents. Whatever still parses must render without panicking.
    #[test]
    fn damaged_documents_never_panic(at in any::<prop::sample::Index>(), byte in any::<u8>()) {
        let docs = sample().map_err(|e| TestCaseError::fail(e.to_string()))?;
        for text in [&docs.graph, &docs.snapshot, &docs.profile] {
            let mut bytes = text.as_bytes().to_vec();
            let index = at.index(bytes.len());
            bytes[index] = byte;
            let _ = view(&bytes, None, None);
            let _ = profile(&bytes);
            let _ = compare(&bytes, docs.snapshot.as_bytes(), false);
            if let Ok(exported) = inspect(&bytes, None, true) {
                prop_assert!(inspect(exported.as_bytes(), None, false).is_ok());
            }
        }
    }
}
