//! Graph construction must reject ambiguous declarations before running any work.
use tokeiflow::{
    ComputationDefinition, GraphBuilder, GraphError, NodeBuilder, NodeId, PortName, Scope,
    SemanticVersion, WorkspaceId,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;
const V1: SemanticVersion = SemanticVersion::new(1, 0, 0);

fn builder() -> Result<GraphBuilder, GraphError> {
    let mut b = GraphBuilder::with_workspace("video");
    b.register_computation(
        ComputationDefinition::builder::<i64>("copy", V1)
            .optional_input::<i64>("x")
            .build(|inv| Ok(inv.get_optional::<i64>("x")?.copied().unwrap_or(0)))?,
    );
    Ok(b)
}

#[test]
fn duplicate_bindings_are_rejected_across_all_binding_methods() -> TestResult {
    let mut b = builder()?;
    let src = b.add_input::<i64>("source");
    let node = NodeBuilder::new("out", "copy");
    for duplicate in [
        node.clone().bind("x", "source").bind_ref("x", &src),
        node.clone().bind_ref("x", &src).bind_absent("x"),
        node.bind_absent("x").bind("x", "source"),
    ] {
        let mut graph = builder()?;
        graph.add_input::<i64>("source");
        graph.add_node(duplicate);
        assert!(
            matches!(graph.build(), Err(GraphError::DuplicateBinding {node, port})
            if node == NodeId::from("out") && port == PortName::from("x"))
        );
    }
    Ok(())
}

#[test]
fn explicit_default_workspace_is_not_an_inheritance_marker() -> TestResult {
    let mut b = builder()?;
    b.add_input::<i64>("source");
    b.add_node(
        NodeBuilder::new("out", "copy")
            .workspace(WorkspaceId::default())
            .bind("x", "source"),
    );
    assert!(matches!(
        b.build(),
        Err(GraphError::CrossWorkspaceDependency { .. })
    ));
    Ok(())
}

#[test]
fn malformed_scope_cannot_bypass_constructor_validation() -> TestResult {
    let mut b = builder()?;
    b.add_node(NodeBuilder::new("out", "copy").scope(Scope::Keyed {
        domain: String::new(),
        key: "1".into(),
    }));
    assert!(matches!(b.build(), Err(GraphError::Identity(_))));
    Ok(())
}

#[test]
fn typed_closure_cannot_relabel_a_different_output_schema() {
    let result = ComputationDefinition::builder::<i64>("count", V1).build(|_| Ok(true));
    assert!(matches!(
        result,
        Err(GraphError::IncompatibleOutputSchema { .. })
    ));
}

#[test]
fn deep_cycle_reports_a_closed_path_without_recursion() -> TestResult {
    const COUNT: usize = 10_000;
    let mut b = builder()?;
    for i in 0..COUNT {
        b.add_node(
            NodeBuilder::new(format!("n{i}"), "copy").bind("x", format!("n{}", (i + 1) % COUNT)),
        );
    }
    let Err(GraphError::CycleDetected { path }) = b.build() else {
        return Err("expected cycle".into());
    };
    assert_eq!(path.len(), COUNT + 1);
    assert_eq!(path.first(), path.last());
    assert_eq!(path[0], NodeId::from("n0"));
    assert_eq!(path[1], NodeId::from("n9999"));
    Ok(())
}
