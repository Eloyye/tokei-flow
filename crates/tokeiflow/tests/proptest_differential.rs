//! Property-based and differential tests verifying incremental evaluation
//! against the independent clean-run reference evaluator across randomized DAGs,
//! edit/undo sequences, change pruning, optional inputs, failures, and invalidation.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use std::collections::BTreeMap;

use common::reference_oracle::{CleanOutcome, evaluate_clean};
use proptest::prelude::*;
use tokeiflow::{
    CachePolicy, ChangeCause, ComputationDefinition, ComputationError, Engine, EvalError,
    EvalOptions, FailureInfo, GraphBuilder, InputState, NodeBuilder, NodeId, NodeOutcome,
    NodeRecord, PlanOutcome, ProvenanceSnapshot, ResultRecord, Scope, SemanticVersion,
    UnavailabilityReason, ValueEnvelope,
};

/// Operator kind for generated computation nodes.
#[derive(Clone, Copy, Debug)]
enum GeneratedOp {
    /// Quantizes sum by dividing by 3 (intentionally creates frequent change-pruning cases!).
    QuantizedSum,
    /// Exact affine linear combination (preserves distinct inputs).
    WeightedSum,
    /// Fails when sum is negative (exercises failure propagation and recovery).
    FalliblePositive,
    /// Uncached quantizer (`CachePolicy::Disabled` upstream of cached consumers).
    UncachedQuantizer,
}

/// Generated specification of one computation node in a random DAG.
#[derive(Clone, Debug)]
struct GeneratedNodeSpec {
    op: GeneratedOp,
    req_lhs: usize,
    req_rhs: usize,
    opt_dep: Option<usize>,
}

/// Generated step applied to an active engine during differential replay.
#[derive(Clone, Debug)]
enum EditAction {
    SetValue {
        input_idx: usize,
        value: i64,
    },
    SetAbsent {
        input_idx: usize,
    },
    SetUnavailable {
        input_idx: usize,
    },
    SetFailed {
        input_idx: usize,
    },
    /// Revert a random input back to a previously visited value (undo/redo!).
    UndoToHistory {
        input_idx: usize,
        history_pick: usize,
    },
    /// Targeted cache invalidation of a computation node.
    InvalidateNode {
        comp_idx: usize,
    },
    /// Evaluate a target with incremental, force-target, or force-subgraph options.
    Evaluate {
        target_idx: usize,
        force_mode: u8,
    },
}

fn arb_op() -> impl Strategy<Value = GeneratedOp> {
    prop_oneof![
        3 => Just(GeneratedOp::QuantizedSum),
        3 => Just(GeneratedOp::WeightedSum),
        1 => Just(GeneratedOp::FalliblePositive),
        1 => Just(GeneratedOp::UncachedQuantizer),
    ]
}

fn arb_graph_and_trace()
-> impl Strategy<Value = (usize, Vec<i64>, Vec<GeneratedNodeSpec>, Vec<EditAction>)> {
    (2usize..=4usize, 3usize..=6usize).prop_flat_map(|(num_inputs, num_comps)| {
        let initial_inputs = prop::collection::vec(-3_i64..=12_i64, num_inputs);

        // Each computation node k (at graph index num_inputs + k) can ONLY depend on
        // earlier indices 0..(num_inputs + k), guaranteeing an acyclic DAG by construction!
        let mut comp_strats = Vec::with_capacity(num_comps);
        for k in 0..num_comps {
            let max_parent = num_inputs + k;
            let strat = (
                arb_op(),
                0..max_parent,
                0..max_parent,
                proptest::option::of(0..max_parent),
            )
                .prop_map(|(op, req_lhs, req_rhs, opt_dep)| GeneratedNodeSpec {
                    op,
                    req_lhs,
                    req_rhs,
                    opt_dep,
                });
            comp_strats.push(strat);
        }

        let total_nodes = num_inputs + num_comps;
        let action_strat = prop_oneof![
            5 => (0..num_inputs, -3_i64..=12_i64)
                .prop_map(|(input_idx, value)| EditAction::SetValue { input_idx, value }),
            1 => (0..num_inputs).prop_map(|input_idx| EditAction::SetAbsent { input_idx }),
            1 => (0..num_inputs).prop_map(|input_idx| EditAction::SetUnavailable { input_idx }),
            1 => (0..num_inputs).prop_map(|input_idx| EditAction::SetFailed { input_idx }),
            3 => (0..num_inputs, 0usize..16usize).prop_map(|(input_idx, history_pick)| {
                EditAction::UndoToHistory {
                    input_idx,
                    history_pick,
                }
            }),
            1 => (0..num_comps).prop_map(|comp_idx| EditAction::InvalidateNode { comp_idx }),
            6 => (0..total_nodes, 0u8..10u8).prop_map(|(target_idx, force_mode)| {
                EditAction::Evaluate {
                    target_idx,
                    force_mode,
                }
            }),
        ];

        (
            Just(num_inputs),
            initial_inputs,
            comp_strats,
            prop::collection::vec(action_strat, 15..=35),
        )
    })
}

fn node_name(num_inputs: usize, idx: usize) -> String {
    if idx < num_inputs {
        format!("in_{idx}")
    } else {
        format!("comp_{}", idx - num_inputs)
    }
}

fn build_generated_engine(
    num_inputs: usize,
    initial_inputs: &[i64],
    specs: &[GeneratedNodeSpec],
) -> Result<(Engine, Arc<AtomicUsize>), Box<dyn std::error::Error>> {
    let exec_counter = Arc::new(AtomicUsize::new(0));
    let mut b = GraphBuilder::with_workspace("proptest");

    for (i, &val) in initial_inputs.iter().enumerate() {
        b.add_input_with_value(format!("in_{i}"), val)?;
    }

    let c1 = Arc::clone(&exec_counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("quantized_sum", SemanticVersion::new(1, 0, 0))
            .input::<i64>("lhs")
            .input::<i64>("rhs")
            .optional_input::<i64>("opt")
            .build(move |inv| {
                c1.fetch_add(1, Ordering::SeqCst);
                let l = *inv.get::<i64>("lhs")?;
                let r = *inv.get::<i64>("rhs")?;
                let o = inv.get_optional::<i64>("opt")?.copied().unwrap_or(0);
                Ok((l + r + o).div_euclid(3))
            })?,
    );

    let c2 = Arc::clone(&exec_counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("weighted_sum", SemanticVersion::new(1, 0, 0))
            .input::<i64>("lhs")
            .input::<i64>("rhs")
            .optional_input::<i64>("opt")
            .build(move |inv| {
                c2.fetch_add(1, Ordering::SeqCst);
                let l = *inv.get::<i64>("lhs")?;
                let r = *inv.get::<i64>("rhs")?;
                let o = inv.get_optional::<i64>("opt")?.copied().unwrap_or(17);
                Ok(l.wrapping_mul(3)
                    .wrapping_add(r.wrapping_mul(5))
                    .wrapping_add(o))
            })?,
    );

    let c3 = Arc::clone(&exec_counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("fallible_pos", SemanticVersion::new(1, 0, 0))
            .input::<i64>("lhs")
            .input::<i64>("rhs")
            .optional_input::<i64>("opt")
            .build(move |inv| {
                c3.fetch_add(1, Ordering::SeqCst);
                let l = *inv.get::<i64>("lhs")?;
                let r = *inv.get::<i64>("rhs")?;
                let o = inv.get_optional::<i64>("opt")?.copied().unwrap_or(0);
                let sum = l + r + o;
                if sum < 0 {
                    return Err(ComputationError::execution_failed(
                        "neg_sum",
                        "sum was negative",
                    ));
                }
                Ok(sum)
            })?,
    );

    let c4 = Arc::clone(&exec_counter);
    b.register_computation(
        ComputationDefinition::builder::<i64>("uncached_q", SemanticVersion::new(1, 0, 0))
            .input::<i64>("lhs")
            .input::<i64>("rhs")
            .optional_input::<i64>("opt")
            .cache_policy(CachePolicy::Disabled)
            .build(move |inv| {
                c4.fetch_add(1, Ordering::SeqCst);
                let l = *inv.get::<i64>("lhs")?;
                let r = *inv.get::<i64>("rhs")?;
                let o = inv.get_optional::<i64>("opt")?.copied().unwrap_or(0);
                Ok((l + r + o).div_euclid(2))
            })?,
    );

    for (k, spec) in specs.iter().enumerate() {
        let kind = match spec.op {
            GeneratedOp::QuantizedSum => "quantized_sum",
            GeneratedOp::WeightedSum => "weighted_sum",
            GeneratedOp::FalliblePositive => "fallible_pos",
            GeneratedOp::UncachedQuantizer => "uncached_q",
        };
        let mut nb = NodeBuilder::new(format!("comp_{k}"), kind)
            .scope(Scope::keyed("node", format!("{k}"))?)
            .bind("lhs", node_name(num_inputs, spec.req_lhs))
            .bind("rhs", node_name(num_inputs, spec.req_rhs));
        if let Some(opt_idx) = spec.opt_dep {
            nb = nb.bind("opt", node_name(num_inputs, opt_idx));
        } else {
            nb = nb.bind_absent("opt");
        }
        b.add_node(nb);
    }

    Ok((Engine::new(b.build()?), exec_counter))
}

fn run_differential_trace(
    num_inputs: usize,
    initial_inputs: &[i64],
    specs: &[GeneratedNodeSpec],
    actions: &[EditAction],
) -> Result<(), TestCaseError> {
    let (mut engine, exec_counter) = build_generated_engine(num_inputs, initial_inputs, specs)
        .map_err(|e| TestCaseError::fail(format!("graph build failed: {e}")))?;

    // Track per-input history for undo/redo actions.
    let mut history: Vec<Vec<InputState<ValueEnvelope>>> = initial_inputs
        .iter()
        .map(|&v| {
            let env = ValueEnvelope::new(v).map_err(|e| TestCaseError::fail(e.to_string()));
            env.map(|e| vec![InputState::Available(e)])
        })
        .collect::<Result<_, _>>()?;

    for action in actions {
        match *action {
            EditAction::SetValue { input_idx, value } => {
                let env =
                    ValueEnvelope::new(value).map_err(|e| TestCaseError::fail(e.to_string()))?;
                let state = InputState::Available(env);
                history[input_idx].push(state.clone());
                let before = exec_counter.load(Ordering::SeqCst);
                engine
                    .set_input_state(format!("in_{input_idx}"), state)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                // Updating an input MUST NEVER execute any computation.
                prop_assert_eq!(exec_counter.load(Ordering::SeqCst), before);
            }
            EditAction::SetAbsent { input_idx } => {
                let state = InputState::IntentionallyAbsent;
                history[input_idx].push(state.clone());
                engine
                    .set_input_state(format!("in_{input_idx}"), state)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
            }
            EditAction::SetUnavailable { input_idx } => {
                let state = InputState::Unavailable(UnavailabilityReason::Pending {
                    desired: Some("pending_rev".to_owned()),
                });
                history[input_idx].push(state.clone());
                engine
                    .set_input_state(format!("in_{input_idx}"), state)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
            }
            EditAction::SetFailed { input_idx } => {
                let state = InputState::Failed(FailureInfo::new("in_fail", "injected failure"));
                history[input_idx].push(state.clone());
                engine
                    .set_input_state(format!("in_{input_idx}"), state)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
            }
            EditAction::UndoToHistory {
                input_idx,
                history_pick,
            } => {
                let hist = &history[input_idx];
                let chosen = hist[history_pick % hist.len()].clone();
                engine
                    .set_input_state(format!("in_{input_idx}"), chosen)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
            }
            EditAction::InvalidateNode { comp_idx } => {
                engine
                    .invalidate_node(format!("comp_{comp_idx}"))
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
            }
            EditAction::Evaluate {
                target_idx,
                force_mode,
            } => {
                let target_id = NodeId::from(node_name(num_inputs, target_idx));
                verify_evaluation_step(&mut engine, &exec_counter, &target_id, force_mode)?;
            }
        }
    }

    Ok(())
}

fn verify_evaluation_step(
    engine: &mut Engine,
    exec_counter: &AtomicUsize,
    target_id: &NodeId,
    force_mode: u8,
) -> Result<(), TestCaseError> {
    let options = match force_mode {
        0 => EvalOptions::force_target(),
        1 => EvalOptions::force_subgraph(),
        _ => EvalOptions::incremental(),
    };

    // 1. Plan MUST be completely side-effect-free (zero executions!).
    let before_plan = exec_counter.load(Ordering::SeqCst);
    let plan = engine
        .plan_with(target_id.clone(), options)
        .map_err(|e| TestCaseError::fail(e.to_string()))?;
    prop_assert_eq!(
        exec_counter.load(Ordering::SeqCst),
        before_plan,
        "plan_with invoked registered computation!"
    );

    // 2. Evaluate incrementally.
    let before_eval = exec_counter.load(Ordering::SeqCst);
    let eval_res = engine.evaluate_with(target_id.clone(), options);
    let actual_runs = exec_counter.load(Ordering::SeqCst) - before_eval;

    // 3. Plan accuracy invariants:
    if plan.outcome == PlanOutcome::ReadyToReuse {
        prop_assert_eq!(actual_runs, 0, "ReadyToReuse plan executed computations!");
    }
    if plan.outcome == PlanOutcome::Blocked {
        prop_assert!(
            matches!(eval_res, Err(EvalError::Blocked { .. })),
            "Blocked plan did not block during evaluation: {eval_res:?}"
        );
    }

    // 4. Independent clean-run reference oracle MUST agree on every outcome!
    let clean = evaluate_clean(engine.graph(), engine.snapshot(), target_id);
    match (eval_res, clean) {
        (Ok(report), CleanOutcome::Available(clean_val)) => {
            prop_assert_eq!(report.value, clean_val);
            prop_assert_eq!(report.explanation.executed_count, actual_runs);
        }
        (Err(EvalError::Blocked { .. }), CleanOutcome::Blocked) => {}
        (Err(EvalError::ComputationFailed { failure, .. }), CleanOutcome::Failed { code }) => {
            prop_assert_eq!(failure.code, code);
        }
        (actual, expected) => {
            return Err(TestCaseError::fail(format!(
                "incremental vs clean oracle mismatch on target {target_id}: incremental={actual:?}, clean={expected:?}"
            )));
        }
    }

    Ok(())
}

type GeneratedTrace = (usize, Vec<i64>, Vec<GeneratedNodeSpec>, Vec<EditAction>);
type Captured = (ProvenanceSnapshot, BTreeMap<NodeId, ValueEnvelope>);

/// Capture a snapshot, check it against `inspect_provenance`, and pair it with the values a
/// clean run gives for every result it calls current.
fn capture_checked(engine: &Engine, name: String) -> Result<Captured, TestCaseError> {
    let snapshot = engine
        .capture_snapshot(name)
        .map_err(|e| TestCaseError::fail(e.to_string()))?;
    let mut values = BTreeMap::new();
    for (node, record) in &snapshot.nodes {
        let provenance = engine.inspect_provenance(node.clone());
        match record {
            NodeRecord::Computation {
                result:
                    ResultRecord::Current {
                        computation_key,
                        artifact_id,
                        equivalence_digest,
                    },
                ..
            } => {
                let provenance =
                    provenance.ok_or_else(|| TestCaseError::fail("current without provenance"))?;
                prop_assert_eq!(provenance.computation_key, *computation_key);
                prop_assert_eq!(provenance.artifact_id, *artifact_id);
                prop_assert_eq!(provenance.equivalence_digest, *equivalence_digest);
                let CleanOutcome::Available(value) =
                    evaluate_clean(engine.graph(), engine.snapshot(), node)
                else {
                    return Err(TestCaseError::fail("current result has no clean value"));
                };
                prop_assert_eq!(value.artifact_id(), *artifact_id);
                values.insert(node.clone(), value);
            }
            _ => prop_assert!(provenance.is_none(), "{node} has provenance but {record:?}"),
        }
    }
    Ok((snapshot, values))
}

fn result_key(snapshot: &ProvenanceSnapshot, node: &NodeId) -> Option<tokeiflow::ComputationKey> {
    match snapshot.nodes.get(node)? {
        NodeRecord::Computation {
            result: ResultRecord::Current {
                computation_key, ..
            },
            ..
        } => Some(*computation_key),
        _ => None,
    }
}

fn source<'a>(snapshot: &'a ProvenanceSnapshot, to: &NodeId, port: &str) -> Option<&'a NodeId> {
    let mut edges = snapshot.graph.edges.iter();
    let edge = edges.find(|edge| &edge.to == to && edge.port.as_str() == port)?;
    Some(&edge.from)
}

/// Every verdict must agree with the clean values, and every new key must have a cause.
fn check_comparison(before: &Captured, after: &Captured) -> Result<(), TestCaseError> {
    let comparison = before.0.compare(&after.0);
    for entry in &comparison.nodes {
        let node = &entry.node;
        let keys = (result_key(&before.0, node), result_key(&after.0, node));
        let (Some(old_key), Some(new_key)) = keys else {
            prop_assert!(
                !matches!(
                    entry.outcome,
                    NodeOutcome::SameResult | NodeOutcome::ResultChanged | NodeOutcome::Disputed
                ),
                "{entry:?} compares a missing result"
            );
            continue;
        };
        let same_value = before.1.get(node) == after.1.get(node);
        let expected = match (old_key == new_key, same_value) {
            (true, true) => NodeOutcome::Unchanged,
            (false, true) => NodeOutcome::SameResult,
            (false, false) => NodeOutcome::ResultChanged,
            (true, false) => NodeOutcome::Disputed,
        };
        prop_assert_eq!(entry.outcome, expected);
        // Every generated algorithm is a pure function of its declared inputs.
        prop_assert_ne!(entry.outcome, NodeOutcome::Disputed);
        prop_assert_eq!(entry.causes.is_empty(), old_key == new_key, "{:?}", entry);
        for cause in &entry.causes {
            let ChangeCause::Input { port, .. } = cause else {
                continue;
            };
            let (old, new) = (
                source(&before.0, node, port.as_str()),
                source(&after.0, node, port.as_str()),
            );
            // With the same wiring, following the cause upstream must lead to a difference.
            if let (Some(old), Some(new)) = (old, new)
                && old == new
            {
                let upstream = comparison.node(new).map(|entry| entry.outcome);
                prop_assert!(
                    !matches!(
                        upstream,
                        Some(NodeOutcome::Unchanged | NodeOutcome::SameResult)
                    ),
                    "{entry:?} blames {new}, which is {upstream:?}"
                );
            }
        }
    }
    Ok(())
}

/// Replay a trace. Capture after every step that can create or drop a result.
fn capture_trace(name: &str, trace: &GeneratedTrace) -> Result<Vec<Captured>, TestCaseError> {
    let (num_inputs, initial_inputs, specs, actions) = trace;
    let (mut engine, _) = build_generated_engine(*num_inputs, initial_inputs, specs)
        .map_err(|e| TestCaseError::fail(format!("graph build failed: {e}")))?;
    let mut captured = vec![capture_checked(&engine, format!("{name} 0"))?];
    for (step, action) in actions.iter().enumerate() {
        let (input_idx, state) = match *action {
            EditAction::SetValue { input_idx, value } => (input_idx, InputState::available(value)),
            EditAction::UndoToHistory { input_idx, .. } => {
                (input_idx, InputState::available(initial_inputs[input_idx]))
            }
            EditAction::SetAbsent { input_idx } => (input_idx, Ok(InputState::IntentionallyAbsent)),
            EditAction::SetUnavailable { input_idx } => {
                (input_idx, Ok(InputState::pending(None::<String>)))
            }
            EditAction::SetFailed { input_idx } => {
                (input_idx, Ok(InputState::failed("in_fail", "injected")))
            }
            EditAction::InvalidateNode { comp_idx } => {
                engine
                    .invalidate_node(format!("comp_{comp_idx}"))
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                captured.push(capture_checked(&engine, format!("{name} {step}"))?);
                continue;
            }
            EditAction::Evaluate { target_idx, .. } => {
                // Blocked and failed targets are part of what a snapshot has to describe.
                let _ = engine.evaluate(node_name(*num_inputs, target_idx));
                captured.push(capture_checked(&engine, format!("{name} {step}"))?);
                continue;
            }
        };
        let state = state.map_err(|e| TestCaseError::fail(e.to_string()))?;
        engine
            .set_input_state(format!("in_{input_idx}"), state)
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
    }
    Ok(captured)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn snapshot_comparisons_match_clean_runs_and_explain_every_new_key(
        first in arb_graph_and_trace(),
        second in arb_graph_and_trace(),
    ) {
        let (first, second) = (capture_trace("a", &first)?, capture_trace("b", &second)?);
        for pair in first.windows(2) {
            check_comparison(&pair[0], &pair[1])?;
        }
        // The two graphs share node names but not wiring, algorithms or inputs.
        for (before, after) in [
            (first.first(), first.last()),
            (first.last(), second.last()),
            (second.last(), first.last()),
        ] {
            if let (Some(before), Some(after)) = (before, after) {
                check_comparison(before, after)?;
            }
        }
    }

    #[test]
    fn differential_random_dags_and_edit_traces_match_clean_oracle(
        (num_inputs, initial_inputs, specs, actions) in arb_graph_and_trace()
    ) {
        run_differential_trace(num_inputs, &initial_inputs, &specs, &actions)?;
    }

    #[test]
    fn proptest_canonical_vec_order_and_float_identity(
        a in -1_000_000_i64..=1_000_000_i64,
        b in -1_000_000_i64..=1_000_000_i64,
        x in proptest::num::f64::NORMAL,
        y in proptest::num::f64::NORMAL,
    ) {
        let env_ab = ValueEnvelope::new(vec![a, b])
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        let env_ba = ValueEnvelope::new(vec![b, a])
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(env_ab.content_digest() == env_ba.content_digest(), a == b);

        let fx = ValueEnvelope::new(x).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let fy = ValueEnvelope::new(y).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(
            fx.content_digest() == fy.content_digest(),
            x.to_bits() == y.to_bits()
        );
    }
}

/// Deterministic regression fixture: undo-after-failure + optional state cycle + change pruning.
#[test]
fn regression_fixture_undo_after_failure_and_optional_cycle()
-> Result<(), Box<dyn std::error::Error>> {
    let specs = vec![
        GeneratedNodeSpec {
            op: GeneratedOp::QuantizedSum,
            req_lhs: 0,
            req_rhs: 1,
            opt_dep: None,
        },
        GeneratedNodeSpec {
            op: GeneratedOp::FalliblePositive,
            req_lhs: 2,
            req_rhs: 0,
            opt_dep: Some(1),
        },
        GeneratedNodeSpec {
            op: GeneratedOp::WeightedSum,
            req_lhs: 3,
            req_rhs: 2,
            opt_dep: Some(1),
        },
    ];
    let actions = vec![
        EditAction::Evaluate {
            target_idx: 4,
            force_mode: 5,
        },
        // Equivalent quantizer input edit
        EditAction::SetValue {
            input_idx: 0,
            value: 4,
        },
        EditAction::Evaluate {
            target_idx: 4,
            force_mode: 5,
        },
        // Trigger negative failure
        EditAction::SetValue {
            input_idx: 0,
            value: -10,
        },
        EditAction::Evaluate {
            target_idx: 3,
            force_mode: 5,
        },
        EditAction::Evaluate {
            target_idx: 4,
            force_mode: 5,
        },
        // Optional input unavailable -> blocked -> absent -> available
        EditAction::SetUnavailable { input_idx: 1 },
        EditAction::Evaluate {
            target_idx: 4,
            force_mode: 5,
        },
        EditAction::SetAbsent { input_idx: 1 },
        EditAction::Evaluate {
            target_idx: 4,
            force_mode: 5,
        },
        // Restore original values via undo
        EditAction::UndoToHistory {
            input_idx: 0,
            history_pick: 0,
        },
        EditAction::UndoToHistory {
            input_idx: 1,
            history_pick: 0,
        },
        EditAction::Evaluate {
            target_idx: 4,
            force_mode: 5,
        },
    ];
    run_differential_trace(2, &[3, 6], &specs, &actions)
        .map_err(|e| format!("regression fixture failed: {e:?}").into())
}
