//! Read-only inspection must validate untrusted structure before filtering or rendering.
use std::error::Error;

use proptest::prelude::*;
use serde_json::{Value, json};
use tokeiflow::{ComputationDefinition, GraphBuilder, NodeBuilder, SemanticVersion};
use tokeiflow_inspect::{export, inspect};

fn sample() -> Result<String, Box<dyn Error>> {
    let mut graph = GraphBuilder::new();
    graph.add_input_with_value("A", "private-input".to_owned())?;
    graph.add_input::<i64>("unrelated");
    graph.register_computation(
        ComputationDefinition::builder::<String>("label", SemanticVersion::default())
            .input::<String>("text")
            .build(|inv| Ok(inv.get::<String>("text")?.clone()))?,
    );
    graph.add_node(
        NodeBuilder::new("B", "label")
            .bind("text", "A")
            .param("tag", "private-value".to_owned())?,
    );
    Ok(export(graph.build()?.inspect())?)
}

#[test]
fn round_trip_and_dependency_closure() -> Result<(), Box<dyn Error>> {
    let text = sample()?;
    assert!(!text.contains("private-"));
    assert_eq!(inspect(text.as_bytes(), None, true)?, text);
    let filtered = inspect(text.as_bytes(), Some("B"), true)?;
    assert!(!filtered.contains("unrelated"));
    let view = inspect(filtered.as_bytes(), None, false)?;
    assert!(view.contains("\"A\" -> \"B\".\"text\""));
    let leaf = inspect(text.as_bytes(), Some("A"), true)?;
    assert!(!leaf.contains("label"));
    assert!(inspect(text.as_bytes(), Some("missing"), false).is_err());
    Ok(())
}

#[test]
fn reject_malformed_exports_before_filtering() -> Result<(), Box<dyn Error>> {
    let document: Value = serde_json::from_str(&sample()?)?;
    for (pointer, replacement) in [
        ("/version", json!(2)),
        ("/graph/node_count", json!(999)),
        ("/graph/nodes/1/id", json!("A")),
        ("/graph/nodes/1/workspace", json!("other")),
        ("/graph/nodes/0/id", json!("bad\nname")),
        (
            "/graph/nodes/0/role/Input/schema/name",
            json!("tokeiflow.i64"),
        ),
        ("/graph/definitions/0/version/major", json!(2)),
        ("/graph/edges/0/port", json!("unknown")),
        ("/graph/edges/0/from", json!("B")),
        ("/graph/edges/0/from", json!("missing")),
    ] {
        let mut broken = document.clone();
        *broken.pointer_mut(pointer).ok_or("missing fixture field")? = replacement;
        assert!(
            inspect(&serde_json::to_vec(&broken)?, Some("A"), false).is_err(),
            "{pointer}"
        );
    }
    let mut missing = document;
    missing["graph"]["edges"] = json!([]);
    missing["graph"]["edge_count"] = json!(0);
    assert!(inspect(&serde_json::to_vec(&missing)?, None, false).is_err());
    let mut oversized = sample()?.into_bytes();
    oversized.resize((1 << 20) + 1, b' ');
    assert!(inspect(&oversized, None, false).is_err());
    Ok(())
}

proptest! {
    #[test]
    fn parser_handles_arbitrary_bytes(bytes in prop::collection::vec(any::<u8>(), 0..4096)) {
        if let Ok(exported) = inspect(&bytes, None, true) {
            prop_assert!(inspect(exported.as_bytes(), None, false).is_ok());
        }
    }
}
