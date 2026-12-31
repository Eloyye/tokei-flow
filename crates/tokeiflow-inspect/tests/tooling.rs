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
    let (_, style_rest) = page.split_once("<style>").ok_or("no style")?;
    let (style_body, _) = style_rest
        .split_once("</style>")
        .ok_or("unterminated style")?;
    assert!(page.contains(&format!(
        "style-src 'sha256-{}'",
        sha256_base64(style_body.as_bytes())
    )));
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
    let (_, script_rest) = rest.split_once("<script>").ok_or("no viewer script")?;
    let (script_body, _) = script_rest
        .split_once("</script>")
        .ok_or("unterminated script")?;
    assert!(page.contains(&format!(
        "script-src 'sha256-{}'",
        sha256_base64(script_body.as_bytes())
    )));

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

const SHA256_K: [u32; 64] = [
    0x428a_2f98,
    0x7137_4491,
    0xb5c0_fbcf,
    0xe9b5_dba5,
    0x3956_c25b,
    0x59f1_11f1,
    0x923f_82a4,
    0xab1c_5ed5,
    0xd807_aa98,
    0x1283_5b01,
    0x2431_85be,
    0x550c_7dc3,
    0x72be_5d74,
    0x80de_b1fe,
    0x9bdc_06a7,
    0xc19b_f174,
    0xe49b_69c1,
    0xefbe_4786,
    0x0fc1_9dc6,
    0x240c_a1cc,
    0x2de9_2c6f,
    0x4a74_84aa,
    0x5cb0_a9dc,
    0x76f9_88da,
    0x983e_5152,
    0xa831_c66d,
    0xb003_27c8,
    0xbf59_7fc7,
    0xc6e0_0bf3,
    0xd5a7_9147,
    0x06ca_6351,
    0x1429_2967,
    0x27b7_0a85,
    0x2e1b_2138,
    0x4d2c_6dfc,
    0x5338_0d13,
    0x650a_7354,
    0x766a_0abb,
    0x81c2_c92e,
    0x9272_2c85,
    0xa2bf_e8a1,
    0xa81a_664b,
    0xc24b_8b70,
    0xc76c_51a3,
    0xd192_e819,
    0xd699_0624,
    0xf40e_3585,
    0x106a_a070,
    0x19a4_c116,
    0x1e37_6c08,
    0x2748_774c,
    0x34b0_bcb5,
    0x391c_0cb3,
    0x4ed8_aa4a,
    0x5b9c_ca4f,
    0x682e_6ff3,
    0x748f_82ee,
    0x78a5_636f,
    0x84c8_7814,
    0x8cc7_0208,
    0x90be_fffa,
    0xa450_6ceb,
    0xbef9_a3f7,
    0xc671_78f2,
];
const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Minimal FIPS 180-4 SHA-256 helper to verify CSP hashes without extra dependencies.
fn sha256(input: &[u8]) -> [u8; 32] {
    let mut state: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];
    let mut msg = input.to_vec();
    let bit_len = (input.len() as u64) * 8;
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.as_chunks::<64>().0 {
        let mut schedule = [0_u32; 64];
        for (slot, word) in schedule.iter_mut().zip(block.as_chunks::<4>().0) {
            *slot = u32::from_be_bytes(*word);
        }
        for idx in 16..64 {
            let s0 = schedule[idx - 15].rotate_right(7)
                ^ schedule[idx - 15].rotate_right(18)
                ^ (schedule[idx - 15] >> 3);
            let s1 = schedule[idx - 2].rotate_right(17)
                ^ schedule[idx - 2].rotate_right(19)
                ^ (schedule[idx - 2] >> 10);
            schedule[idx] = schedule[idx - 16]
                .wrapping_add(s0)
                .wrapping_add(schedule[idx - 7])
                .wrapping_add(s1);
        }
        let mut working = state;
        for (round_k, word) in SHA256_K.into_iter().zip(schedule) {
            let s1 = working[4].rotate_right(6)
                ^ working[4].rotate_right(11)
                ^ working[4].rotate_right(25);
            let ch = (working[4] & working[5]) ^ ((!working[4]) & working[6]);
            let t1 = working[7]
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(round_k)
                .wrapping_add(word);
            let s0 = working[0].rotate_right(2)
                ^ working[0].rotate_right(13)
                ^ working[0].rotate_right(22);
            let maj =
                (working[0] & working[1]) ^ (working[0] & working[2]) ^ (working[1] & working[2]);
            let t2 = s0.wrapping_add(maj);
            working = [
                t1.wrapping_add(t2),
                working[0],
                working[1],
                working[2],
                working[3].wrapping_add(t1),
                working[4],
                working[5],
                working[6],
            ];
        }
        for (slot, delta) in state.iter_mut().zip(working) {
            *slot = slot.wrapping_add(delta);
        }
    }
    let mut digest = [0_u8; 32];
    for (out, word) in digest.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        *out = word.to_be_bytes();
    }
    digest
}

/// Minimal RFC 4648 base64 encoder for verifying CSP SHA-256 hashes.
fn sha256_base64(input: &[u8]) -> String {
    let digest = sha256(input);
    let mut encoded = String::with_capacity(44);
    for triple in digest.chunks(3) {
        let b0 = usize::from(triple[0]);
        let b1 = usize::from(*triple.get(1).unwrap_or(&0));
        let b2 = usize::from(*triple.get(2).unwrap_or(&0));
        encoded.push(char::from(BASE64_ALPHABET[b0 >> 2]));
        encoded.push(char::from(BASE64_ALPHABET[((b0 & 0x03) << 4) | (b1 >> 4)]));
        encoded.push(if triple.len() > 1 {
            char::from(BASE64_ALPHABET[((b1 & 0x0f) << 2) | (b2 >> 6)])
        } else {
            '='
        });
        encoded.push(if triple.len() > 2 {
            char::from(BASE64_ALPHABET[b2 & 0x3f])
        } else {
            '='
        });
    }
    encoded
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
