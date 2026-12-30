//! Explicit, validated directed acyclic dependency graph backed by `petgraph`.
//!
//! [`GraphBuilder`] collects computation definitions, authoritative input nodes,
//! and parameterized computation nodes, then validates all contracts on
//! [`GraphBuilder::build`]:
//! - Rejects cycles with an actionable cycle path (`A -> B -> ... -> A`).
//! - Rejects dangling dependencies, duplicate identifiers, unknown computations,
//!   missing required ports, undeclared ports, incompatible schemas, cross-workspace
//!   edges, and required ports configured as intentionally absent.
//! - Computes a deterministic topological rank so reachable subgraphs traverse in
//!   a stable, insertion-order-independent order.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::marker::PhantomData;

use petgraph::Direction;
use petgraph::graph::{DiGraph, NodeIndex};

use crate::computation::{ComputationDefinition, Parameters, PortKind, Scope};
use crate::error::{GraphError, IdentityError};
use crate::id::{
    ComputationKind, ExecutionProfile, NodeId, PortName, Selection, SemanticVersion, TargetId,
    WorkspaceId, validate_identifier,
};
use crate::input::{InputState, UnavailabilityReason};
use crate::value::{EquivalenceContractDescriptor, FlowValue, ValueEnvelope, ValueSchema};

/// Compile-time typed reference to a node producing values of type `T`.
///
/// Offers ergonomic compile-time checking when wiring Rust graphs while the
/// underlying [`DependencyGraph`] still validates schemas dynamically for
/// heterogeneous and future cross-language graphs.
#[derive(Debug)]
pub struct TypedNodeRef<T> {
    id: NodeId,
    _marker: PhantomData<fn() -> T>,
}

impl<T> Clone for TypedNodeRef<T> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            _marker: PhantomData,
        }
    }
}

impl<T> TypedNodeRef<T> {
    /// Wrap a [`NodeId`] in a typed handle.
    pub(crate) fn new(id: NodeId) -> Self {
        Self {
            id,
            _marker: PhantomData,
        }
    }

    /// Borrow the underlying [`NodeId`].
    pub fn id(&self) -> &NodeId {
        &self.id
    }

    /// Consume the typed handle and return its [`NodeId`].
    pub fn into_id(self) -> NodeId {
        self.id
    }
}

/// How an input port on a computation node is bound.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PortBinding {
    /// Bound to the output of another node in the same workspace.
    Node(NodeId),
    /// Explicitly configured as intentionally absent (valid only for optional ports).
    IntentionallyAbsent,
}

/// Authoritative input node stored inside a validated [`DependencyGraph`].
#[derive(Clone, Debug)]
pub struct InputNode {
    /// Unique node identifier.
    pub id: NodeId,
    /// Owning workspace.
    pub workspace: WorkspaceId,
    /// Logical selection.
    pub selection: Selection,
    /// Declared value schema.
    pub schema: ValueSchema,
    /// Initial input state provided when constructing the graph.
    pub initial_state: InputState<ValueEnvelope>,
}

/// Parameterized computation instance stored inside a validated [`DependencyGraph`].
#[derive(Clone, Debug)]
pub struct ComputationNode {
    /// Unique node identifier.
    pub id: NodeId,
    /// Owning workspace.
    pub workspace: WorkspaceId,
    /// Logical selection.
    pub selection: Selection,
    /// Kind of registered [`ComputationDefinition`].
    pub computation: ComputationKind,
    /// Declared semantic scope.
    pub scope: Scope,
    /// Concrete typed parameters for this instance.
    pub parameters: Parameters,
    /// Complete port bindings (every declared port of the definition is present).
    pub bindings: BTreeMap<PortName, PortBinding>,
}

/// Either an authoritative input node or a computation instance node.
#[derive(Clone, Debug)]
pub enum GraphNode {
    /// Authoritative external input.
    Input(InputNode),
    /// Registered computation instance.
    Computation(ComputationNode),
}

impl GraphNode {
    /// Node identifier.
    pub fn id(&self) -> &NodeId {
        match self {
            Self::Input(n) => &n.id,
            Self::Computation(n) => &n.id,
        }
    }

    /// Owning workspace.
    pub fn workspace(&self) -> &WorkspaceId {
        match self {
            Self::Input(n) => &n.workspace,
            Self::Computation(n) => &n.workspace,
        }
    }

    /// Logical selection.
    pub fn selection(&self) -> &Selection {
        match self {
            Self::Input(n) => &n.selection,
            Self::Computation(n) => &n.selection,
        }
    }

    /// Logical [`TargetId`] for this node.
    pub fn target_id(&self) -> TargetId {
        TargetId {
            workspace: self.workspace().clone(),
            node: self.id().clone(),
            selection: self.selection().clone(),
        }
    }
}

/// Pending input declaration inside [`GraphBuilder`].
#[derive(Clone, Debug)]
struct PendingInput {
    id: NodeId,
    workspace: WorkspaceId,
    selection: Selection,
    schema: ValueSchema,
    initial_state: InputState<ValueEnvelope>,
}

/// Pending computation node declaration inside [`GraphBuilder`].
#[derive(Clone, Debug)]
struct PendingComputationNode {
    id: NodeId,
    workspace: Option<WorkspaceId>,
    duplicate_binding: Option<PortName>,
    selection: Selection,
    computation: ComputationKind,
    scope: Scope,
    parameters: Parameters,
    bindings: BTreeMap<PortName, PortBinding>,
}

/// Fluent builder for configuring an input node before adding it to a [`GraphBuilder`].
#[derive(Clone, Debug)]
pub struct InputNodeBuilder {
    pending: PendingInput,
}

impl InputNodeBuilder {
    /// Set the workspace owning this input node (defaults to [`WorkspaceId::default`]).
    pub fn workspace(mut self, workspace: impl Into<WorkspaceId>) -> Self {
        self.pending.workspace = workspace.into();
        self
    }

    /// Set the logical selection for this input node.
    pub fn selection(mut self, selection: impl Into<Selection>) -> Self {
        self.pending.selection = selection.into();
        self
    }

    /// Provide an initial available typed value.
    pub fn initial_value<T: FlowValue>(mut self, value: T) -> Result<Self, IdentityError> {
        self.pending.initial_state = InputState::available(value)?;
        Ok(self)
    }

    /// Provide an explicit initial [`InputState`].
    pub fn initial_state(mut self, state: InputState<ValueEnvelope>) -> Self {
        self.pending.initial_state = state;
        self
    }
}

/// Fluent builder for configuring a parameterized computation node.
#[derive(Clone, Debug)]
pub struct NodeBuilder {
    pending: PendingComputationNode,
}

impl NodeBuilder {
    /// Start configuring a node instance of `computation` with unique `id`.
    pub fn new(id: impl Into<NodeId>, computation: impl Into<ComputationKind>) -> Self {
        Self {
            pending: PendingComputationNode {
                id: id.into(),
                workspace: None,
                duplicate_binding: None,
                selection: Selection::default(),
                computation: computation.into(),
                scope: Scope::Agnostic,
                parameters: Parameters::new(),
                bindings: BTreeMap::new(),
            },
        }
    }

    /// Set the owning workspace. Omit this call to inherit the graph's workspace.
    pub fn workspace(mut self, workspace: impl Into<WorkspaceId>) -> Self {
        self.pending.workspace = Some(workspace.into());
        self
    }

    /// Set the logical selection (e.g. `"segment:145"`).
    pub fn selection(mut self, selection: impl Into<Selection>) -> Self {
        self.pending.selection = selection.into();
        self
    }

    /// Set the semantic [`Scope`] of this computation instance.
    pub fn scope(mut self, scope: Scope) -> Self {
        self.pending.scope = scope;
        self
    }

    /// Attach a typed parameter to this node instance.
    pub fn param<T: FlowValue>(
        mut self,
        key: impl Into<String>,
        value: T,
    ) -> Result<Self, IdentityError> {
        self.pending.parameters = self.pending.parameters.with(key, value)?;
        Ok(self)
    }

    /// Attach a full [`Parameters`] map to this node instance.
    pub fn parameters(mut self, parameters: Parameters) -> Self {
        self.pending.parameters = parameters;
        self
    }

    fn add_binding(mut self, port: PortName, binding: PortBinding) -> Self {
        if self
            .pending
            .bindings
            .insert(port.clone(), binding)
            .is_some()
        {
            self.pending.duplicate_binding.get_or_insert(port);
        }
        self
    }

    /// Bind `port` to an upstream node by [`NodeId`]. Duplicate bindings fail graph validation.
    pub fn bind(self, port: impl Into<PortName>, upstream: impl Into<NodeId>) -> Self {
        self.add_binding(port.into(), PortBinding::Node(upstream.into()))
    }

    /// Bind `port` to an upstream node via a compile-time [`TypedNodeRef`].
    pub fn bind_ref<T>(self, port: impl Into<PortName>, upstream: &TypedNodeRef<T>) -> Self {
        self.bind(port, upstream.id().clone())
    }

    /// Explicitly mark an optional `port` as intentionally absent.
    pub fn bind_absent(self, port: impl Into<PortName>) -> Self {
        self.add_binding(port.into(), PortBinding::IntentionallyAbsent)
    }
}

/// Builder for constructing and validating an immutable [`DependencyGraph`].
#[derive(Debug, Default)]
pub struct GraphBuilder {
    default_workspace: WorkspaceId,
    definitions: BTreeMap<ComputationKind, ComputationDefinition>,
    duplicate_definitions: Vec<ComputationKind>,
    inputs: Vec<PendingInput>,
    computations: Vec<PendingComputationNode>,
}

impl GraphBuilder {
    /// Create a new builder using the default workspace (`"default"`).
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a new builder whose nodes default to `workspace`.
    pub fn with_workspace(workspace: impl Into<WorkspaceId>) -> Self {
        Self {
            default_workspace: workspace.into(),
            ..Self::default()
        }
    }

    /// Register a [`ComputationDefinition`]. Duplicate kinds are diagnosed on [`Self::build`].
    pub fn register_computation(&mut self, definition: ComputationDefinition) -> &mut Self {
        let kind = definition.kind().clone();
        match self.definitions.entry(kind.clone()) {
            std::collections::btree_map::Entry::Occupied(_) => {
                self.duplicate_definitions.push(kind);
            }
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(definition);
            }
        }
        self
    }

    /// Add an authoritative typed input node without an initial value (starts as `Unavailable(NotProvided)`).
    pub fn add_input<T: FlowValue>(&mut self, id: impl Into<NodeId>) -> TypedNodeRef<T> {
        let id = id.into();
        self.inputs.push(PendingInput {
            id: id.clone(),
            workspace: self.default_workspace.clone(),
            selection: Selection::default(),
            schema: T::schema(),
            initial_state: InputState::Unavailable(UnavailabilityReason::NotProvided),
        });
        TypedNodeRef::new(id)
    }

    /// Add an authoritative typed input node with an initial available value.
    pub fn add_input_with_value<T: FlowValue>(
        &mut self,
        id: impl Into<NodeId>,
        value: T,
    ) -> Result<TypedNodeRef<T>, IdentityError> {
        let id = id.into();
        let initial_state = InputState::available(value)?;
        self.inputs.push(PendingInput {
            id: id.clone(),
            workspace: self.default_workspace.clone(),
            selection: Selection::default(),
            schema: T::schema(),
            initial_state,
        });
        Ok(TypedNodeRef::new(id))
    }

    /// Add an authoritative input node using an explicit [`ValueSchema`] (suitable for dynamic payloads).
    pub fn add_input_schema(
        &mut self,
        id: impl Into<NodeId>,
        schema: ValueSchema,
        initial_state: InputState<ValueEnvelope>,
    ) -> NodeId {
        let id = id.into();
        self.inputs.push(PendingInput {
            id: id.clone(),
            workspace: self.default_workspace.clone(),
            selection: Selection::default(),
            schema,
            initial_state,
        });
        id
    }

    /// Add a customized input node created via [`Self::input_builder`].
    pub fn add_input_node(&mut self, builder: InputNodeBuilder) -> NodeId {
        let id = builder.pending.id.clone();
        self.inputs.push(builder.pending);
        id
    }

    /// Start building a customized typed input node (workspace, selection, initial state).
    pub fn input_builder<T: FlowValue>(&self, id: impl Into<NodeId>) -> InputNodeBuilder {
        InputNodeBuilder {
            pending: PendingInput {
                id: id.into(),
                workspace: self.default_workspace.clone(),
                selection: Selection::default(),
                schema: T::schema(),
                initial_state: InputState::Unavailable(UnavailabilityReason::NotProvided),
            },
        }
    }

    /// Add a parameterized computation node to the graph.
    pub fn add_node(&mut self, builder: NodeBuilder) -> NodeId {
        let id = builder.pending.id.clone();
        self.computations.push(builder.pending);
        id
    }

    /// Add a parameterized computation node and receive a typed [`TypedNodeRef<Out>`].
    pub fn add_typed_node<Out: FlowValue>(&mut self, builder: NodeBuilder) -> TypedNodeRef<Out> {
        let id = self.add_node(builder);
        TypedNodeRef::new(id)
    }

    /// Validate all declarations, schemas, workspaces, and acyclicity, producing an
    /// immutable [`DependencyGraph`].
    pub fn build(self) -> Result<DependencyGraph, GraphError> {
        if let Some(dup_kind) = self.duplicate_definitions.into_iter().next() {
            return Err(GraphError::DuplicateComputationKind { kind: dup_kind });
        }

        validate_identifier("workspace", self.default_workspace.as_str())?;

        let mut nodes: BTreeMap<NodeId, GraphNode> = BTreeMap::new();
        let mut node_schemas: BTreeMap<NodeId, ValueSchema> = BTreeMap::new();

        validate_inputs(self.inputs, &mut nodes, &mut node_schemas)?;
        validate_computations(
            self.computations,
            &self.default_workspace,
            &self.definitions,
            &mut nodes,
            &mut node_schemas,
        )?;

        let (dag, indices) = build_validated_dag(&nodes, &self.definitions, &node_schemas)?;
        let (topo_order, topo_rank) = compute_deterministic_topo_order(&dag)?;

        Ok(DependencyGraph {
            dag,
            indices,
            nodes,
            definitions: self.definitions,
            topo_order,
            topo_rank,
        })
    }
}

fn validate_inputs(
    inputs: Vec<PendingInput>,
    nodes: &mut BTreeMap<NodeId, GraphNode>,
    node_schemas: &mut BTreeMap<NodeId, ValueSchema>,
) -> Result<(), GraphError> {
    for input in inputs {
        validate_identifier("node", input.id.as_str())?;
        validate_identifier("workspace", input.workspace.as_str())?;
        validate_identifier("selection", input.selection.as_str())?;
        validate_identifier("schema", &input.schema.name).map_err(|_| {
            GraphError::InvalidSchema {
                name: input.schema.name.clone(),
                reason: "schema name must not be empty or contain control characters".to_owned(),
            }
        })?;
        if let InputState::Available(ref env) = input.initial_state
            && env.schema() != &input.schema
        {
            return Err(GraphError::IncompatiblePortSchema {
                consumer: input.id,
                port: PortName::from("initial_value"),
                expected: Box::new(input.schema),
                actual: Box::new(env.schema().clone()),
            });
        }
        if nodes.contains_key(&input.id) {
            return Err(GraphError::DuplicateNode { node: input.id });
        }
        node_schemas.insert(input.id.clone(), input.schema.clone());
        nodes.insert(
            input.id.clone(),
            GraphNode::Input(InputNode {
                id: input.id,
                workspace: input.workspace,
                selection: input.selection,
                schema: input.schema,
                initial_state: input.initial_state,
            }),
        );
    }
    Ok(())
}

fn validate_computations(
    computations: Vec<PendingComputationNode>,
    default_workspace: &WorkspaceId,
    definitions: &BTreeMap<ComputationKind, ComputationDefinition>,
    nodes: &mut BTreeMap<NodeId, GraphNode>,
    node_schemas: &mut BTreeMap<NodeId, ValueSchema>,
) -> Result<(), GraphError> {
    for comp in computations {
        validate_identifier("node", comp.id.as_str())?;
        let workspace = comp.workspace.unwrap_or_else(|| default_workspace.clone());
        validate_identifier("workspace", workspace.as_str())?;
        if let Some(port) = comp.duplicate_binding {
            return Err(GraphError::DuplicateBinding {
                node: comp.id,
                port,
            });
        }
        if let Scope::Keyed { domain, key } = &comp.scope {
            validate_identifier("scope_domain", domain)?;
            validate_identifier("scope_key", key)?;
        }
        validate_identifier("selection", comp.selection.as_str())?;
        if nodes.contains_key(&comp.id) {
            return Err(GraphError::DuplicateNode { node: comp.id });
        }
        let Some(def) = definitions.get(&comp.computation) else {
            return Err(GraphError::UnknownComputationKind {
                node: comp.id,
                kind: comp.computation,
            });
        };

        for (port, binding) in &comp.bindings {
            let Some(port_spec) = def.ports().get(port) else {
                return Err(GraphError::UnknownPort {
                    node: comp.id,
                    computation: comp.computation,
                    port: port.clone(),
                });
            };
            if port_spec.kind == PortKind::Required
                && matches!(binding, PortBinding::IntentionallyAbsent)
            {
                return Err(GraphError::RequiredPortCannotBeAbsent {
                    node: comp.id,
                    port: port.clone(),
                });
            }
        }

        let mut complete_bindings = BTreeMap::new();
        for (port_name, port_spec) in def.ports() {
            match comp.bindings.get(port_name) {
                Some(binding) => {
                    complete_bindings.insert(port_name.clone(), binding.clone());
                }
                None if port_spec.kind == PortKind::Required => {
                    return Err(GraphError::MissingRequiredPort {
                        node: comp.id,
                        computation: comp.computation,
                        port: port_name.clone(),
                    });
                }
                None => {
                    complete_bindings.insert(port_name.clone(), PortBinding::IntentionallyAbsent);
                }
            }
        }

        node_schemas.insert(comp.id.clone(), def.output_schema().clone());
        nodes.insert(
            comp.id.clone(),
            GraphNode::Computation(ComputationNode {
                id: comp.id,
                workspace,
                selection: comp.selection,
                computation: comp.computation,
                scope: comp.scope,
                parameters: comp.parameters,
                bindings: complete_bindings,
            }),
        );
    }
    Ok(())
}

type BuiltDag = (DiGraph<NodeId, PortName>, BTreeMap<NodeId, NodeIndex>);

fn build_validated_dag(
    nodes: &BTreeMap<NodeId, GraphNode>,
    definitions: &BTreeMap<ComputationKind, ComputationDefinition>,
    node_schemas: &BTreeMap<NodeId, ValueSchema>,
) -> Result<BuiltDag, GraphError> {
    let mut dag: DiGraph<NodeId, PortName> = DiGraph::with_capacity(nodes.len(), nodes.len());
    let mut indices: BTreeMap<NodeId, NodeIndex> = BTreeMap::new();
    for id in nodes.keys() {
        let idx = dag.add_node(id.clone());
        indices.insert(id.clone(), idx);
    }

    for node in nodes.values() {
        let GraphNode::Computation(comp) = node else {
            continue;
        };
        let def = &definitions[&comp.computation];
        let consumer_idx = indices[&comp.id];

        for (port_name, binding) in &comp.bindings {
            let PortBinding::Node(upstream_id) = binding else {
                continue;
            };
            let Some(upstream_node) = nodes.get(upstream_id) else {
                return Err(GraphError::DanglingDependency {
                    consumer: comp.id.clone(),
                    port: port_name.clone(),
                    missing_upstream: upstream_id.clone(),
                });
            };
            if upstream_node.workspace() != &comp.workspace {
                return Err(GraphError::CrossWorkspaceDependency {
                    consumer: comp.id.clone(),
                    consumer_workspace: comp.workspace.clone(),
                    upstream: upstream_id.clone(),
                    upstream_workspace: upstream_node.workspace().clone(),
                });
            }
            let expected_schema = &def.ports()[port_name].schema;
            let actual_schema = &node_schemas[upstream_id];
            if expected_schema != actual_schema {
                return Err(GraphError::IncompatiblePortSchema {
                    consumer: comp.id.clone(),
                    port: port_name.clone(),
                    expected: Box::new(expected_schema.clone()),
                    actual: Box::new(actual_schema.clone()),
                });
            }
            let upstream_idx = indices[upstream_id];
            dag.add_edge(upstream_idx, consumer_idx, port_name.clone());
        }
    }

    Ok((dag, indices))
}

/// Compute a deterministic topological order using Kahn's algorithm with a
/// min-heap keyed by [`NodeId`]. If a cycle exists, extract a deterministic
/// simple cycle path `A -> B -> ... -> A`.
fn compute_deterministic_topo_order(
    dag: &DiGraph<NodeId, PortName>,
) -> Result<(Vec<NodeIndex>, Vec<usize>), GraphError> {
    let n = dag.node_count();
    let mut in_degree = vec![0usize; n];
    for idx in dag.node_indices() {
        in_degree[idx.index()] = dag.neighbors_directed(idx, Direction::Incoming).count();
    }

    let mut ready: BinaryHeap<Reverse<(&str, NodeIndex)>> = BinaryHeap::new();
    for idx in dag.node_indices() {
        if in_degree[idx.index()] == 0 {
            ready.push(Reverse((dag[idx].as_str(), idx)));
        }
    }

    let mut order = Vec::with_capacity(n);
    let mut rank = vec![0usize; n];
    while let Some(Reverse((_, idx))) = ready.pop() {
        rank[idx.index()] = order.len();
        order.push(idx);
        for neighbor in dag.neighbors_directed(idx, Direction::Outgoing) {
            let deg = &mut in_degree[neighbor.index()];
            *deg -= 1;
            if *deg == 0 {
                ready.push(Reverse((dag[neighbor].as_str(), neighbor)));
            }
        }
    }

    if order.len() != n {
        let path = find_deterministic_cycle_path(dag);
        return Err(GraphError::CycleDetected { path });
    }

    Ok((order, rank))
}

/// Extract a deterministic directed cycle path without consuming a call frame per node.
fn find_deterministic_cycle_path(dag: &DiGraph<NodeId, PortName>) -> Vec<NodeId> {
    let frame = |node| {
        let mut neighbors: Vec<_> = dag.neighbors_directed(node, Direction::Outgoing).collect();
        neighbors.sort_unstable_by(|&a, &b| dag[a].cmp(&dag[b]));
        neighbors.dedup();
        (node, neighbors.into_iter())
    };
    let mut visited = vec![false; dag.node_count()];
    let mut active = vec![None; dag.node_count()];
    let mut stack = Vec::new();
    let mut starts: Vec<_> = dag.node_indices().collect();
    starts.sort_unstable_by(|&a, &b| dag[a].cmp(&dag[b]));

    for start in starts {
        if visited[start.index()] {
            continue;
        }
        visited[start.index()] = true;
        active[start.index()] = Some(0usize);
        stack.push(frame(start));
        while let Some((node, neighbors)) = stack.last_mut() {
            let Some(next) = neighbors.next() else {
                active[node.index()] = None;
                stack.pop();
                continue;
            };
            if let Some(pos) = active[next.index()] {
                let mut cycle: Vec<_> = stack[pos..]
                    .iter()
                    .map(|(idx, _)| dag[*idx].clone())
                    .collect();
                cycle.push(dag[next].clone());
                return cycle;
            }
            if !visited[next.index()] {
                visited[next.index()] = true;
                active[next.index()] = Some(stack.len());
                stack.push(frame(next));
            }
        }
    }

    Vec::new()
}

/// Immutable, validated directed acyclic computation graph.
#[derive(Clone, Debug)]
pub struct DependencyGraph {
    dag: DiGraph<NodeId, PortName>,
    indices: BTreeMap<NodeId, NodeIndex>,
    nodes: BTreeMap<NodeId, GraphNode>,
    definitions: BTreeMap<ComputationKind, ComputationDefinition>,
    topo_order: Vec<NodeIndex>,
    topo_rank: Vec<usize>,
}

impl DependencyGraph {
    /// Look up a node by [`NodeId`].
    pub fn node(&self, id: &NodeId) -> Option<&GraphNode> {
        self.nodes.get(id)
    }

    /// Look up a registered [`ComputationDefinition`] by [`ComputationKind`].
    pub fn definition(&self, kind: &ComputationKind) -> Option<&ComputationDefinition> {
        self.definitions.get(kind)
    }

    /// Total number of nodes (inputs + computations) in the graph.
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Total number of directed dependency edges in the graph.
    pub fn edge_count(&self) -> usize {
        self.dag.edge_count()
    }

    /// Return all nodes in deterministic topological order (upstreams before consumers).
    pub fn topological_order(&self) -> Vec<&NodeId> {
        self.topo_order.iter().map(|&idx| &self.dag[idx]).collect()
    }

    /// Return the direct upstream dependencies of `node` (port name -> upstream node ID).
    pub fn upstream_dependencies(&self, node: &NodeId) -> Option<BTreeMap<PortName, PortBinding>> {
        match self.nodes.get(node)? {
            GraphNode::Input(_) => Some(BTreeMap::new()),
            GraphNode::Computation(c) => Some(c.bindings.clone()),
        }
    }

    /// Return the direct downstream consumers of `node` in deterministic [`NodeId`] order.
    pub fn downstream_consumers(&self, node: &NodeId) -> Option<Vec<NodeId>> {
        let &idx = self.indices.get(node)?;
        let mut set = BTreeSet::new();
        for neighbor in self.dag.neighbors_directed(idx, Direction::Outgoing) {
            set.insert(self.dag[neighbor].clone());
        }
        Some(set.into_iter().collect())
    }

    /// Extract ONLY the nodes reachable upstream of `target` (including `target` itself),
    /// sorted in deterministic topological order.
    ///
    /// Complexity is proportional to the reachable closure `O(V_reach log V_reach + E_reach)`,
    /// avoiding full-graph scans when targeting a single branch of a large graph.
    pub fn reachable_subgraph(&self, target: &NodeId) -> Option<Vec<NodeId>> {
        let &start = self.indices.get(target)?;
        let mut visited: BTreeSet<NodeIndex> = BTreeSet::new();
        let mut queue: VecDeque<NodeIndex> = VecDeque::new();
        visited.insert(start);
        queue.push_back(start);

        while let Some(curr) = queue.pop_front() {
            for parent in self.dag.neighbors_directed(curr, Direction::Incoming) {
                if visited.insert(parent) {
                    queue.push_back(parent);
                }
            }
        }

        let mut ordered: Vec<NodeIndex> = visited.into_iter().collect();
        ordered.sort_by_key(|&idx| self.topo_rank[idx.index()]);
        Some(
            ordered
                .into_iter()
                .map(|idx| self.dag[idx].clone())
                .collect(),
        )
    }

    /// Extract ONLY the nodes reachable downstream of `source` (including `source` itself),
    /// sorted in deterministic topological order.
    pub fn downstream_closure(&self, source: &NodeId) -> Option<Vec<NodeId>> {
        let &start = self.indices.get(source)?;
        let mut visited: BTreeSet<NodeIndex> = BTreeSet::new();
        let mut queue: VecDeque<NodeIndex> = VecDeque::new();
        visited.insert(start);
        queue.push_back(start);

        while let Some(curr) = queue.pop_front() {
            for child in self.dag.neighbors_directed(curr, Direction::Outgoing) {
                if visited.insert(child) {
                    queue.push_back(child);
                }
            }
        }

        let mut ordered: Vec<NodeIndex> = visited.into_iter().collect();
        ordered.sort_by_key(|&idx| self.topo_rank[idx.index()]);
        Some(
            ordered
                .into_iter()
                .map(|idx| self.dag[idx].clone())
                .collect(),
        )
    }

    /// Produce a structured, serializable inspection snapshot of the entire graph.
    pub fn inspect(&self) -> GraphInspection {
        let mut definitions = Vec::with_capacity(self.definitions.len());
        for def in self.definitions.values() {
            definitions.push(DefinitionSummary {
                kind: def.kind().clone(),
                version: def.version(),
                output_schema: def.output_schema().clone(),
                equivalence: def.equivalence().descriptor(),
                cache_policy: def.cache_policy(),
                external_profile: def.external_profile().cloned(),
                ports: def
                    .ports()
                    .values()
                    .map(|p| PortSummary {
                        name: p.name.clone(),
                        schema: p.schema.clone(),
                        kind: p.kind,
                    })
                    .collect(),
            });
        }

        let mut nodes = Vec::with_capacity(self.topo_order.len());
        let mut edges = Vec::new();
        for &idx in &self.topo_order {
            let id = &self.dag[idx];
            match &self.nodes[id] {
                GraphNode::Input(inp) => {
                    nodes.push(NodeSummary {
                        id: inp.id.clone(),
                        workspace: inp.workspace.clone(),
                        selection: inp.selection.clone(),
                        role: NodeRoleSummary::Input {
                            schema: inp.schema.clone(),
                        },
                    });
                }
                GraphNode::Computation(comp) => {
                    let def = &self.definitions[&comp.computation];
                    nodes.push(NodeSummary {
                        id: comp.id.clone(),
                        workspace: comp.workspace.clone(),
                        selection: comp.selection.clone(),
                        role: NodeRoleSummary::Computation {
                            kind: comp.computation.clone(),
                            version: def.version(),
                            scope: comp.scope.clone(),
                            output_schema: def.output_schema().clone(),
                            parameter_keys: comp
                                .parameters
                                .iter()
                                .map(|(k, _)| k.to_owned())
                                .collect(),
                        },
                    });
                    for (port, binding) in &comp.bindings {
                        if let PortBinding::Node(upstream) = binding {
                            edges.push(EdgeSummary {
                                from: upstream.clone(),
                                to: comp.id.clone(),
                                port: port.clone(),
                            });
                        }
                    }
                }
            }
        }

        GraphInspection {
            node_count: nodes.len(),
            edge_count: edges.len(),
            definitions,
            nodes,
            edges,
        }
    }

    /// Iterate over all input nodes in deterministic [`NodeId`] order.
    pub(crate) fn input_nodes(&self) -> impl Iterator<Item = &InputNode> {
        self.nodes.values().filter_map(|n| match n {
            GraphNode::Input(i) => Some(i),
            GraphNode::Computation(_) => None,
        })
    }

    /// Iterate over all nodes in deterministic [`NodeId`] order.
    pub fn nodes(&self) -> impl Iterator<Item = &GraphNode> {
        self.nodes.values()
    }
}

/// Structured, exportable inspection view of a [`DependencyGraph`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GraphInspection {
    /// Total number of nodes.
    pub node_count: usize,
    /// Total number of directed dependency edges.
    pub edge_count: usize,
    /// Registered computation definitions in deterministic kind order.
    pub definitions: Vec<DefinitionSummary>,
    /// Nodes in deterministic topological order.
    pub nodes: Vec<NodeSummary>,
    /// Directed dependency edges in deterministic order.
    pub edges: Vec<EdgeSummary>,
}

/// Serializable summary of a registered [`ComputationDefinition`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DefinitionSummary {
    /// Computation kind.
    pub kind: ComputationKind,
    /// Semantic algorithm version.
    pub version: SemanticVersion,
    /// Output schema.
    pub output_schema: ValueSchema,
    /// Declared equivalence contract.
    pub equivalence: EquivalenceContractDescriptor,
    /// Caching policy.
    pub cache_policy: crate::computation::CachePolicy,
    /// Profile an external backend must offer. Absent for local computations, and in exports
    /// written before external execution existed.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub external_profile: Option<ExecutionProfile>,
    /// Input port specifications.
    pub ports: Vec<PortSummary>,
}

/// Serializable summary of a declared input port.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PortSummary {
    /// Port name.
    pub name: PortName,
    /// Expected schema.
    pub schema: ValueSchema,
    /// Required or optional.
    pub kind: PortKind,
}

/// Serializable summary of a graph node.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NodeSummary {
    /// Node identifier.
    pub id: NodeId,
    /// Owning workspace.
    pub workspace: WorkspaceId,
    /// Logical selection.
    pub selection: Selection,
    /// Whether this is an input or computation node.
    pub role: NodeRoleSummary,
}

/// Node role details inside [`NodeSummary`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NodeRoleSummary {
    /// Authoritative external input node.
    Input {
        /// Declared schema.
        schema: ValueSchema,
    },
    /// Parameterized computation instance node.
    Computation {
        /// Registered computation kind.
        kind: ComputationKind,
        /// Semantic version of the registered computation.
        version: SemanticVersion,
        /// Declared semantic scope.
        scope: Scope,
        /// Declared output schema.
        output_schema: ValueSchema,
        /// Parameter keys configured on this instance (values omitted from structural summary).
        parameter_keys: Vec<String>,
    },
}

/// Serializable directed edge `from -> to` bound to `port`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EdgeSummary {
    /// Upstream producer node.
    pub from: NodeId,
    /// Downstream consumer node.
    pub to: NodeId,
    /// Port name on the consumer node.
    pub port: PortName,
}
