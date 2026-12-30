//! Independent clean-run reference evaluator (oracle).
//!
//! Deliberately shares NO production caching (`Catalog`), NO `ComputationKey`
//! generation, NO invalidation logic, NO change-pruning logic, and NO
//! `Engine` state. Given a validated graph's structure and an authoritative
//! `InputSnapshot`, it evaluates the target cleanly from scratch using only a
//! local per-call memo for shared diamond nodes within that single clean pass.

use std::collections::BTreeMap;

use tokeiflow::{
    ComputationError, DependencyGraph, GraphNode, InputSnapshot, InputState, Invocation, NodeId,
    PortBinding, PortKind, ResolvedPortValue, ValueEnvelope,
};

/// Result of an independent clean evaluation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CleanOutcome {
    /// Target produced a validated value.
    Available(ValueEnvelope),
    /// Target (or a required/optional upstream) was blocked (unavailable, failed, or absent).
    Blocked,
    /// Target computation itself failed with a domain error.
    Failed { code: String },
}

/// Evaluate `target` cleanly from authoritative inputs, bypassing all
/// incremental engine logic.
pub(crate) fn evaluate_clean(
    graph: &DependencyGraph,
    snapshot: &InputSnapshot,
    target: &NodeId,
) -> CleanOutcome {
    let mut pass_memo: BTreeMap<NodeId, CleanNodeState> = BTreeMap::new();
    match eval_node_clean(graph, snapshot, target, &mut pass_memo) {
        CleanNodeState::Available(env) => CleanOutcome::Available(env),
        CleanNodeState::Failed { code } => CleanOutcome::Failed { code },
        CleanNodeState::IntentionallyAbsent
        | CleanNodeState::Unavailable
        | CleanNodeState::Blocked => CleanOutcome::Blocked,
    }
}

#[derive(Clone, Debug)]
enum CleanNodeState {
    Available(ValueEnvelope),
    IntentionallyAbsent,
    Unavailable,
    Failed { code: String },
    Blocked,
}

fn eval_node_clean(
    graph: &DependencyGraph,
    snapshot: &InputSnapshot,
    node_id: &NodeId,
    memo: &mut BTreeMap<NodeId, CleanNodeState>,
) -> CleanNodeState {
    if let Some(cached) = memo.get(node_id) {
        return cached.clone();
    }

    let Some(graph_node) = graph.node(node_id) else {
        return CleanNodeState::Blocked;
    };

    let outcome = match graph_node {
        GraphNode::Input(inp) => match snapshot.get(&inp.id) {
            Some(InputState::Available(env)) => CleanNodeState::Available(env.clone()),
            Some(InputState::IntentionallyAbsent) => CleanNodeState::IntentionallyAbsent,
            Some(InputState::Unavailable(_)) | None => CleanNodeState::Unavailable,
            Some(InputState::Failed(_)) => CleanNodeState::Blocked,
        },
        GraphNode::Computation(comp) => {
            let Some(def) = graph.definition(&comp.computation) else {
                return CleanNodeState::Blocked;
            };

            let mut inputs = BTreeMap::new();
            let mut blocked = false;

            for (port_name, port_spec) in def.ports() {
                let binding = comp
                    .bindings
                    .get(port_name)
                    .unwrap_or(&PortBinding::IntentionallyAbsent);
                match binding {
                    PortBinding::IntentionallyAbsent => {
                        if port_spec.kind == PortKind::Required {
                            blocked = true;
                        } else {
                            inputs
                                .insert(port_name.clone(), ResolvedPortValue::IntentionallyAbsent);
                        }
                    }
                    PortBinding::Node(up_id) => {
                        let up_state = eval_node_clean(graph, snapshot, up_id, memo);
                        match up_state {
                            CleanNodeState::Available(env) => {
                                inputs.insert(port_name.clone(), ResolvedPortValue::Available(env));
                            }
                            CleanNodeState::IntentionallyAbsent
                                if port_spec.kind == PortKind::Optional =>
                            {
                                inputs.insert(
                                    port_name.clone(),
                                    ResolvedPortValue::IntentionallyAbsent,
                                );
                            }
                            CleanNodeState::IntentionallyAbsent
                            | CleanNodeState::Unavailable
                            | CleanNodeState::Failed { .. }
                            | CleanNodeState::Blocked => {
                                blocked = true;
                            }
                        }
                    }
                }
            }

            if blocked {
                CleanNodeState::Blocked
            } else {
                let target_id = graph_node.target_id();
                let inv = Invocation::new(&target_id, &comp.scope, &comp.parameters, &inputs);
                match def.invoke(&inv) {
                    Ok(env) if env.schema() == def.output_schema() => {
                        CleanNodeState::Available(env)
                    }
                    Ok(_) => CleanNodeState::Blocked,
                    Err(
                        ComputationError::ExecutionFailed { code, .. }
                        | ComputationError::TemporaryFailure { code, .. },
                    ) => CleanNodeState::Failed { code },
                    Err(_) => CleanNodeState::Failed {
                        code: "computation_error".to_owned(),
                    },
                }
            }
        }
    };

    memo.insert(node_id.clone(), outcome.clone());
    outcome
}
