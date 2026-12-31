# Core Engine Architecture

[Documentation index](../README.md) · [RFC 0001](../history/rfcs/0001-tokeiflow.md) · [ADR 0001](../history/decisions/0001-m0-engine.md) · [M1 findings](../history/milestones/M1-findings.md)

## 1. Workspace and module structure

TokeiFlow is structured as a Rust 2024 virtual Cargo workspace (`Cargo.toml`, `rust-version = "1.88"`, `unsafe_code = "forbid"`) with three member crates (`tokeiflow`, `tokeiflow-inspect`, and `tokeiflow-python`). The default Cargo member is the standalone core library [`crates/tokeiflow`](../../crates/tokeiflow/Cargo.toml), which compiles and passes its tests with zero Python dependencies. Historical M0 probes live in [`experiments/m0`](../../experiments/m0/README.md) and are excluded from the workspace.

```text
crates/
├── tokeiflow/                  # Standalone safe-Rust core library
│   ├── src/
│   │   ├── lib.rs              # Public facade, rustdoc overview, re-exports
│   │   ├── id.rs               # TargetId, NodeId, WorkspaceId, SemanticVersion, Revision,
│   │   │                       #   Generation, AttemptId, Digest, ComputationKey, ArtifactId, PlanId
│   │   ├── value.rs            # ValueSchema, CanonicalEncoder, FlowValue, DynamicValue,
│   │   │                       #   ValueEnvelope, EquivalenceContract, Canonicalizer
│   │   ├── input.rs            # Four-state InputState<T>, UnavailabilityReason, FailureInfo, InputSnapshot
│   │   ├── error.rs            # Typed diagnostics (IdentityError, GraphError, ComputationError, EvalError, CoordinatorError)
│   │   ├── decision.rs         # Pure, allocation-free, Kani-verified decision predicates (core, coordinator, scheduling, external)
│   │   ├── computation.rs      # ComputationDefinition, PortSpec, PortKind, Scope, CachePolicy, Parameters, Invocation
│   │   ├── graph.rs            # petgraph-backed DependencyGraph, GraphBuilder, validation, reachable subgraphs
│   │   ├── catalog.rs          # In-memory Catalog, DependencyEvidence, conflict quarantine, retention budgets, inspection
│   │   ├── explain.rs          # Structured Plan, EvaluationExplanation, ReuseSource, MissReason, BlockReason, PrunedEdge
│   │   ├── engine.rs           # Demand-driven synchronous Engine: input updates, planning, evaluation
│   │   ├── coordinator/        # Authoritative interactive Coordinator, pools, dynamic priorities, transient scopes, prefetch
│   │   ├── executor.rs         # ExecutionAdapter (ThreadPoolExecutor, ManualExecutor), CancellationToken, ProgressReporter
│   │   ├── clock.rs            # Clock abstraction (SystemClock, ManualClock)
│   │   ├── policy.rs           # ExecutionPolicy, SupersessionPolicy, ReadMode, RetryPolicy, PoolConfig, Priority
│   │   ├── preview.rs          # Bounded LRU PreviewCache isolated from authoritative Catalog
│   │   ├── storage/            # Optional (`storage` feature) durable StorageAdapter and local file store
│   │   ├── temporal/           # TemporalIndex, sampling grids, worker capability planning, manifest assembly
│   │   ├── external/           # ExternalCoordinator, proposals, approvals, durable submission journals, recovery
│   │   ├── snapshot.rs         # ProvenanceSnapshot capture and SnapshotComparison diffing
│   │   └── profile.rs          # Opt-in per-node execution, queue, and reuse profiling
│   ├── examples/               # Runnable Rust walkthroughs and synthetic trials
│   ├── benches/                # Reproducible release benchmark suites
│   └── tests/                  # Acceptance, differential proptest, persistence, scheduling, temporal, external, and tooling suites
├── tokeiflow-inspect/          # Read-only offline CLI (`tokeiflow`) and HTML graph viewer
└── tokeiflow-python/           # PyO3/maturin native extension (`tokeiflow._native`)
```

### Core dependency justifications

| Crate | Scope | Responsibility |
|---|---|---|
| `petgraph` (`default-features = false, features = ["std"]`) | Runtime | Directed graph storage (`DiGraph`), neighbor traversal, and reachability ([ADR 0001](../history/decisions/0001-m0-engine.md)). |
| `blake3` | Runtime | Fast, deterministic, cryptographic-strength persistent digest with domain separation (`Hasher::new_derive_key`). |
| `thiserror` | Runtime | Ergonomic `std::error::Error` and `Display` derivation for typed diagnostics. |
| `serde` (optional feature `serde`) | Optional | Serialization of identities, plans, explanations, snapshots, and profiles for CLI and cross-language interchange. |
| `serde_json`, `rustix` (optional feature `storage`, Unix) | Optional | Durable index/payload encoding and atomic filesystem locking and syncing for the local file store. |
| `proptest`, `tempfile`, `serde_json` | Dev-only | Property-based differential testing against independent oracles and persistence recovery tests. |

## 2. Typing strategy: compile-time ergonomics vs runtime validation

Heterogeneous computation graphs must combine nodes of different domain types (integers, strings, calibration structures, ball paths, optional player tracks) and remain compatible with cross-language consumers (Python) and durable persistence.

TokeiFlow adopts a **two-layer hybrid design**:

1. **Language-independent runtime schema layer (`ValueSchema` + `ValueEnvelope` + `DynamicValue`).**
   - Every value carries a stable, versioned `ValueSchema { name, version }` rather than Rust's unstable `std::any::TypeId`.
   - `ValueEnvelope` holds an `Arc`-backed immutable payload alongside eagerly computed `ContentDigest` and `ArtifactId`. Cloning across graph edges is `O(1)`.
   - `DynamicValue` enables foreign-language adapters (M2) and fixtures to express structured descriptors without defining Rust structs.
   - `GraphBuilder::build` validates every port edge's schema at graph construction time (`GraphError::IncompatiblePortSchema`), and `Engine::set_input_state` / `Engine::evaluate` validate input and output schemas at runtime.
2. **Compile-time typed Rust layer (`FlowValue` + `TypedNodeRef<T>`).**
   - Rust callers implement `FlowValue` for domain structs (standard primitives, `String`, `Vec<T>`, `Option<T>`, `BTreeMap`, `BTreeSet`, `(A, B)`, `ByteBlob`, and `DynamicValue` are built in; `HashMap`/`HashSet` are deliberately omitted to prevent nondeterministic iteration in persistent identities).
   - `GraphBuilder::add_input_with_value::<T>`, `add_typed_node::<T>`, `NodeBuilder::bind_ref`, `Engine::set_typed_input`, and `Engine::evaluate_typed` provide compile-time type safety and ergonomic downcasting without boilerplate.

**Trade-off:** Port names inside closures (`inv.get::<T>("port")?`) and `NodeBuilder::bind_ref("port", &handle)` still match port names by string rather than encoding entire DAG shapes in Rust's type system. This keeps arbitrary heterogeneous graphs, parameterized multi-segment topologies (hundreds of segments), and future Python bindings simple while preserving full static validation on `GraphBuilder::build()`.

## 3. Identity and equivalence semantics (M0-Q2)

### Separation of identities (RFC 0001 §5)

| Type | Domain context | Purpose | Enters `ComputationKey`? |
|---|---|---|---|
| `TargetId` | — | Logical view (`workspace`, `node`, `selection`) | Workspace only (not node label) |
| `Revision` | — | Monotonic input mutation counter | **No** |
| `Generation` | — | Monotonic evaluation request counter (advances on undo) | **No** |
| `AttemptId` | — | Unique per execution try | **No** |
| `ContentDigest` | `tokeiflow.v1.value.content` | Exact canonical digest of value + schema | Via `EquivalenceDigest` |
| `ArtifactId` | `tokeiflow.v1.artifact.id` | Exact output payload + schema identity | Downstream keys use effective digest |
| `EquivalenceDigest` | `tokeiflow.v1.equivalence.{exact,canonical}` | Contract-scoped comparison class | **Yes** (upstream inputs) |
| `ComputationKey` | `tokeiflow.v1.computation.key` | Semantic computation identity | — |
| `PlanId` | `tokeiflow.v2.plan.id` | Deterministic identity of a reviewed plan and its snapshot | — |

### Canonical encoding rules

`CanonicalEncoder` writes a prefix-free, type-tagged byte stream into a domain-separated BLAKE3 hasher (`VALUE_ENCODING_VERSION = 1`, `KEY_ENCODING_VERSION = 1`):

- **Integers:** 1-byte type tag + fixed-width little-endian bytes (`i32`, `i64`, `u8`, `u32`, `u64` never collide).
- **Strings and bytes:** 1-byte tag + 8-byte little-endian length + raw bytes (prevents `("ab", "c")` vs `("a", "bc")` collisions).
- **Ordered collections (`Vec<T>`, tuples):** length-prefixed in exact element order.
- **Unordered maps and sets (`BTreeMap`, `BTreeSet`, named ports, parameters):** deterministically sorted by key/element before encoding.
- **Optional absence:** explicit discriminant tags (`0x01` available vs `0x02` intentionally absent).
- **Floating-point policy (M0-Q2):**
  - `f32` and `f64` carry distinct type tags and encode exact IEEE-754 little-endian bit patterns (`to_bits().to_le_bytes()`).
  - `NaN` values are always rejected immediately with `IdentityError::AmbiguousFloat { issue: FloatIssue::Nan }`.
  - No global floating-point tolerance exists. A fresh `f64` coordinate and a float32-restored coordinate (`(x as f32) as f64`) produce distinct `ContentDigest`s and `ArtifactId`s, preventing silent false cache hits across classification thresholds.
  - Even `-0.0` and `+0.0` remain conservatively distinct under exact IEEE-754 bits unless an explicit canonicalizer normalizes them.

### Explicit versioned canonicalization and conflict quarantine

- By default, every computation uses `EquivalenceContract::Exact`.
- A stage may explicitly declare `EquivalenceContract::Canonicalized(Arc<dyn Canonicalizer>)` (or `TypedCanonicalizer`) with a stable `contract_id` and `SemanticVersion`. Both the exact `ArtifactId` (exact payload) and the contract-scoped `EquivalenceDigest` are preserved in provenance and explanations. Bumping `contract_version` invalidates downstream cache hits.
- **Matching `ComputationKey` never implies identical outputs:** if `Catalog::record` observes two differing exact `ContentDigest`s for the same `ComputationKey` (for instance, a fresh `f64` output followed by a float32-restored payload injected via `Engine::record_external_evidence`), the catalog refuses to overwrite the existing entry, quarantines the key as `CatalogSlot::Conflicted`, returns `EvalError::ConflictingEvidence`, and blocks subsequent reuse until explicitly cleared via `Engine::invalidate_key`.

Exact dependencies must agree on artifact, content, effective digest and contract. Only a declared canonicalizer can equate different representations. If a restored entry has incompatible provenance, a local execution that reproduces its exact payload repairs the dependencies. Different outputs still trigger quarantine.

The artifact index tracks validated keys. Removing or quarantining the last key for an artifact withdraws that payload from `Catalog::get_artifact`. Other keys with the same exact output remain usable. A catalog retains its highest allocated attempt ID through invalidation, clearing and graph transfer. Independent catalog clones allocate IDs independently.

### Fields participating in `ComputationKey`

1. `KEY_ENCODING_VERSION`
2. `workspace` (`WorkspaceId`)
3. `computation_kind` and `SemanticVersion` (`major`, `minor`, `patch`)
4. `output_schema` (`name`, `version`)
5. `equivalence_contract` descriptor (`contract_id`, `version`, `is_exact`)
6. `scope` (`Agnostic`, `Global`, or `Keyed { domain, key }`)
7. Sorted `parameters` (key, schema, exact `ContentDigest`)
8. Sorted named `ports` (port name, port schema, required/optional flag, and either `Available` + upstream `EquivalenceContractDescriptor` + upstream `EquivalenceDigest`, or `IntentionallyAbsent`)

Because `NodeId` is excluded for `Scope::Agnostic` nodes, compatible targets sharing identical inputs and parameters automatically reuse each other's validated results (`ReuseSource::SharedFromTarget`). Nodes that semantically depend on a segment or span declare `Scope::keyed("segment", id)` so their keys remain distinct.

## 4. Dependency graph, traversal, and four-state inputs

- `DependencyGraph` stores nodes and port-labeled edges inside `petgraph::graph::DiGraph<NodeId, PortName>`.
- `GraphBuilder::build` validates uniqueness, schemas, required/optional port contracts, workspace boundaries, and acyclicity. Duplicate port bindings are rejected, including repeated calls across `bind`, `bind_ref` and `bind_absent`. Omitting the workspace inherits the graph workspace. An explicit `"default"` is a real workspace. If a cycle exists, iterative deterministic DFS extracts a concrete simple cycle path (`A -> B -> C -> A`).
- A deterministic Kahn topological sort (min-heap ordered by `NodeId`) assigns every node a `topo_rank` at build time.
- Requesting a target extracts only its upstream closure via reverse BFS (`Direction::Incoming`) and sorts those reachable nodes by `topo_rank`. Single-target lookup on a 300-segment (1,809-node) graph therefore touches only the ~10 reachable nodes (`O(V_reach log V_reach + E_reach)`).
- Authoritative inputs and upstream outcomes follow the four-state `InputState` contract:
  - `Available(ValueEnvelope)`: satisfies required and optional ports.
  - `IntentionallyAbsent`: satisfies optional ports only (distinctly encoded in `ComputationKey`); rejected on required ports.
  - `Unavailable(UnavailabilityReason)`: blocks strict evaluation on both required and optional ports; never coerces to `IntentionallyAbsent`. Structured `UnavailabilityReason::Pending { desired }` prepares the boundary for M3 provisional previews.
  - `Failed(FailureInfo)`: blocks downstream consumers until inputs change or the failing node recovers.

## 5. Planning, execution, change pruning, and explanations

- **Side-effect-free planning (`Engine::plan(&self, target)`):** Because `plan` takes `&self`, Rust's borrow checker statically prevents catalog or state mutation, and the planner never calls any computation closure. Nodes whose inputs are already known resolve to `Reuse`, `Execute`, or `Blocked`; nodes downstream of an `Execute` or `Deferred` node resolve to `Deferred { waiting_on }`. Blocking strictly dominates deferral.
- **Demand-driven synchronous evaluation (`Engine::evaluate(&mut self, target)`):**
  - Mutating inputs (`set_input`, `set_input_absent`, `set_input_unavailable`, `set_input_failed`) only updates `InputSnapshot` and advances `Revision` without running computations.
  - Evaluating walks reachable nodes in deterministic topological order, delegates readiness, reuse, conflict, and edge-propagation decisions to the pure predicates in `src/decision.rs`, executes only cache-missing (or forced / `CachePolicy::Disabled`) nodes, and records validated outputs in the in-memory `Catalog`.
  - **Change pruning:** Because downstream `ComputationKey`s incorporate upstream effective `EquivalenceDigest`s (not upstream `ComputationKey`s), an upstream recomputation that produces an equivalent output leaves unaffected downstream keys unchanged. `evaluate_edge_propagation` records a `PrunedEdge` while `aggregate_node_propagation` guarantees that pruning on port A never silences an independent change on port B.
  - **Historical reuse:** Undo/redo advances `Revision` and `Generation` without modifying semantic keys, so `Catalog` lookups immediately recover previously validated results (`ReuseSource::HistoricalCatalog`) with zero algorithm executions.
  - **Catalog carryover across graph rebuilds (`Engine::with_catalog`, `Engine::catalog`, `Engine::into_catalog`):** Because validated `DependencyGraph` topology is immutable after `GraphBuilder::build`, callers that add, split, or merge segments can build a new validated graph and carry the existing `Catalog` over via `Engine::with_catalog(new_graph, old_engine.into_catalog())` (or clone `old_engine.catalog()`). Every carried-over entry is still verified against all 7 compatibility checks (key, workspace, kind, version, output schema, equivalence contract, and dependency provenance), quarantined conflicts remain blocked, and new `AttemptId`s continue monotonically above carried-over attempts.
- **Structured explanations:** `Plan` and `EvaluationExplanation` expose typed reasons (`ReuseSource`, `MissReason`, `ReconsiderationReason`, `BlockReason`, `InputChange`, `PrunedEdge`, `TargetProvenance`) with optional `serde` serialization.

### Plan and inspection validity

The v2 plan ID binds the snapshot revision, reachable input states and schemas, catalog version, requested target, force options, selections, cache policies, port wiring and decisions. Pending requests include the desired version. For deferred or blocked work the declaration, including parameters and port contracts, substitutes for the unavailable computation key. History used only to explain a decision stays outside this ID. Recreate older plans before comparing IDs. The computation key and artifact formats remain at v1, so undo can recover an existing result under a new plan ID.

`Engine::inspect_provenance` checks the requested node and its upstream bindings against the current snapshot on demand. It returns `None` for stale, missing or quarantined bindings. An unrelated edit leaves valid branches inspectable. The engine can retain prior bindings internally for change pruning.

## 6. Companion subsystems

Additional capabilities built on this core are documented in dedicated guides:

- [Python integration and offline CLI](../guides/python.md)
- [Interactive coordinator, previews, and async execution](../guides/interactive-coordinator.md)
- [Durable result storage](../guides/persistence.md)
- [Temporal planning and assembly](../guides/temporal.md)
- [Advanced interactive scheduling](../guides/scheduling.md)
- [Authorized external execution](../guides/external-execution.md)
- [Snapshots, profiling, and the offline graph viewer](../guides/tooling.md)
