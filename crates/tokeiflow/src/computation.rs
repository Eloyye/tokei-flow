//! Computation definitions, typed port specifications, parameters, scope, and invocations.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::error::{ComputationError, GraphError, IdentityError};
use crate::id::{
    ComputationKind, ExecutionProfile, PortName, Selection, SemanticVersion, TargetId,
    validate_identifier,
};
use crate::value::{CanonicalEncoder, EquivalenceContract, FlowValue, ValueEnvelope, ValueSchema};

/// Whether a declared input port is mandatory or optional.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PortKind {
    /// Port must receive an [`crate::InputState::Available`] value.
    Required,
    /// Port may receive [`crate::InputState::Available`] or [`crate::InputState::IntentionallyAbsent`].
    /// Unavailable and failed states still block strict evaluation.
    Optional,
}

/// Declaration of a single named, typed input port on a [`ComputationDefinition`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PortSpec {
    /// Port name unique within its computation definition.
    pub name: PortName,
    /// Expected value schema for inputs bound to this port.
    pub schema: ValueSchema,
    /// Required versus optional contract.
    pub kind: PortKind,
}

/// Per-computation caching policy. Durable policies require an attached store
/// for cross-session reuse. Without one, only the memory tier is available.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CachePolicy {
    /// Store and reuse validated results in the engine's in-memory catalog.
    #[default]
    InMemory,
    /// Consult durable storage on each evaluation, without catalog residency.
    Persistent,
    /// Keep a memory copy and consult durable storage on memory misses.
    Combined,
    /// Always execute when demanded; do not reuse cached results for this node
    /// (downstream consumers may still prune if the produced output is equivalent).
    Disabled,
}

impl CachePolicy {
    pub(crate) const fn persistent(self) -> bool {
        matches!(self, Self::Persistent | Self::Combined)
    }

    pub(crate) const fn memory(self) -> bool {
        matches!(self, Self::InMemory | Self::Combined)
    }
}

/// Declared semantic scope of a computation instance.
///
/// Controls how a computation's logical boundary participates in its
/// [`crate::ComputationKey`] and whether distinct targets can share cached results:
/// - [`Scope::Agnostic`]: Output depends purely on inputs, parameters, and algorithm version,
///   enabling cross-target result sharing when all semantic inputs match.
/// - [`Scope::Global`]: Match-wide or workspace-wide solver whose scope is explicitly global.
/// - [`Scope::Keyed`]: Computation semantically bound to a specific domain selection
///   (such as a particular calibration span or segment identifier).
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Scope {
    /// Pure function of inputs, parameters, and version; shareable across compatible targets.
    #[default]
    Agnostic,
    /// Explicitly global (e.g. match-wide tracking solver).
    Global,
    /// Bound to a semantic scope domain and key.
    Keyed {
        /// Scope domain (e.g. `"segment"`, `"calibration_span"`).
        domain: String,
        /// Scope value (e.g. `"145"`).
        key: String,
    },
}

impl Scope {
    /// Create a validated keyed scope.
    pub fn keyed(domain: impl Into<String>, key: impl Into<String>) -> Result<Self, IdentityError> {
        let domain = domain.into();
        let key = key.into();
        validate_identifier("scope_domain", &domain)?;
        validate_identifier("scope_key", &key)?;
        Ok(Self::Keyed { domain, key })
    }

    /// Encode this scope canonically into a [`CanonicalEncoder`].
    pub(crate) fn encode_into(&self, encoder: &mut CanonicalEncoder) {
        match self {
            Self::Agnostic => encoder.write_tag(0xA0),
            Self::Global => encoder.write_tag(0xA1),
            Self::Keyed { domain, key } => {
                encoder.write_tag(0xA2);
                encoder.write_str(domain);
                encoder.write_str(key);
            }
        }
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Agnostic => f.write_str("agnostic"),
            Self::Global => f.write_str("global"),
            Self::Keyed { domain, key } => write!(f, "{domain}:{key}"),
        }
    }
}

/// Deterministically ordered map of typed computation parameters.
///
/// Parameters participate directly in [`crate::ComputationKey`] sorted by key name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Parameters {
    entries: BTreeMap<String, ValueEnvelope>,
}

impl Parameters {
    /// Construct an empty parameter set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a typed [`FlowValue`] parameter, returning an updated [`Parameters`].
    pub fn with<T: FlowValue>(
        mut self,
        key: impl Into<String>,
        value: T,
    ) -> Result<Self, IdentityError> {
        let key = key.into();
        validate_identifier("parameter", &key)?;
        let env = ValueEnvelope::new(value)?;
        self.entries.insert(key, env);
        Ok(self)
    }

    /// Insert a pre-wrapped [`ValueEnvelope`] parameter.
    pub fn with_envelope(
        mut self,
        key: impl Into<String>,
        value: ValueEnvelope,
    ) -> Result<Self, IdentityError> {
        let key = key.into();
        validate_identifier("parameter", &key)?;
        self.entries.insert(key, value);
        Ok(self)
    }

    /// Look up a parameter envelope by key.
    pub fn get_envelope(&self, key: &str) -> Option<&ValueEnvelope> {
        self.entries.get(key)
    }

    /// Look up and downcast a typed parameter.
    pub fn get<T: FlowValue>(&self, key: &str) -> Result<Option<&T>, ComputationError> {
        let Some(env) = self.entries.get(key) else {
            return Ok(None);
        };
        let typed =
            env.downcast_ref::<T>()
                .ok_or_else(|| ComputationError::ParameterTypeMismatch {
                    key: key.to_owned(),
                    expected: std::any::type_name::<T>(),
                    actual: env.schema().clone(),
                })?;
        Ok(Some(typed))
    }

    /// Iterate over parameters in deterministic sorted key order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &ValueEnvelope)> {
        self.entries.iter().map(|(k, v)| (k.as_str(), v))
    }

    /// Returns `true` if no parameters are set.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Number of parameter entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Encode parameters canonically into `encoder`.
    pub(crate) fn encode_into(&self, encoder: &mut CanonicalEncoder) {
        encoder.write_map_header(self.entries.len());
        for (k, v) in &self.entries {
            encoder.write_str(k);
            v.schema().encode_into(encoder);
            encoder.write_bytes(v.content_digest().as_bytes());
        }
    }
}

/// Resolved input passed to a computation's execution function for a single port.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolvedPortValue {
    /// Concrete available input value.
    Available(ValueEnvelope),
    /// Optional port was explicitly declared intentionally absent.
    IntentionallyAbsent,
}

/// Read-only context supplied to a registered pure computation function.
#[derive(Debug)]
pub struct Invocation<'a> {
    target: &'a TargetId,
    scope: &'a Scope,
    parameters: &'a Parameters,
    inputs: &'a BTreeMap<PortName, ResolvedPortValue>,
}

impl<'a> Invocation<'a> {
    /// Construct a read-only [`Invocation`] context (also usable by independent clean evaluators).
    pub fn new(
        target: &'a TargetId,
        scope: &'a Scope,
        parameters: &'a Parameters,
        inputs: &'a BTreeMap<PortName, ResolvedPortValue>,
    ) -> Self {
        Self {
            target,
            scope,
            parameters,
            inputs,
        }
    }

    /// The logical [`TargetId`] being evaluated.
    pub fn target(&self) -> &TargetId {
        self.target
    }

    /// The logical [`Selection`] of this target.
    pub fn selection(&self) -> &Selection {
        &self.target.selection
    }

    /// The declared semantic [`Scope`] of this node.
    pub fn scope(&self) -> &Scope {
        self.scope
    }

    /// Access all node parameters.
    pub fn parameters(&self) -> &Parameters {
        self.parameters
    }

    /// Read a required typed parameter.
    pub fn param<T: FlowValue>(&self, key: &str) -> Result<&T, ComputationError> {
        self.parameters
            .get::<T>(key)?
            .ok_or_else(|| ComputationError::MissingParameter(key.to_owned()))
    }

    /// Read an optional typed parameter.
    pub fn param_optional<T: FlowValue>(&self, key: &str) -> Result<Option<&T>, ComputationError> {
        self.parameters.get::<T>(key)
    }

    /// Read a required typed input from `port`.
    pub fn get<T: FlowValue>(&self, port: &str) -> Result<&T, ComputationError> {
        let env = self.get_envelope(port)?;
        env.downcast_ref::<T>()
            .ok_or_else(|| ComputationError::PortTypeMismatch {
                port: PortName::from(port),
                expected: std::any::type_name::<T>(),
                actual: env.schema().clone(),
            })
    }

    /// Read an optional typed input from `port`.
    ///
    /// Returns `Ok(None)` when the port is [`ResolvedPortValue::IntentionallyAbsent`],
    /// and `Ok(Some(&T))` when [`ResolvedPortValue::Available`].
    pub fn get_optional<T: FlowValue>(&self, port: &str) -> Result<Option<&T>, ComputationError> {
        let Some(env) = self.get_optional_envelope(port)? else {
            return Ok(None);
        };
        let typed = env
            .downcast_ref::<T>()
            .ok_or_else(|| ComputationError::PortTypeMismatch {
                port: PortName::from(port),
                expected: std::any::type_name::<T>(),
                actual: env.schema().clone(),
            })?;
        Ok(Some(typed))
    }

    /// Read a required untyped [`ValueEnvelope`] from `port`.
    pub fn get_envelope(&self, port: &str) -> Result<&ValueEnvelope, ComputationError> {
        let port_name = PortName::from(port);
        match self.inputs.get(&port_name) {
            Some(ResolvedPortValue::Available(env)) => Ok(env),
            Some(ResolvedPortValue::IntentionallyAbsent) | None => {
                Err(ComputationError::MissingPort(port_name))
            }
        }
    }

    /// Read an optional untyped [`ValueEnvelope`] from `port`.
    pub fn get_optional_envelope(
        &self,
        port: &str,
    ) -> Result<Option<&ValueEnvelope>, ComputationError> {
        let port_name = PortName::from(port);
        match self.inputs.get(&port_name) {
            Some(ResolvedPortValue::Available(env)) => Ok(Some(env)),
            Some(ResolvedPortValue::IntentionallyAbsent) => Ok(None),
            None => Err(ComputationError::MissingPort(port_name)),
        }
    }
}

/// Type-erased synchronous pure computation closure.
pub type ComputationFn =
    Arc<dyn Fn(&Invocation<'_>) -> Result<ValueEnvelope, ComputationError> + Send + Sync + 'static>;

/// Type-erased cooperative computation closure receiving an [`crate::ExecutionContext`]
/// for cancellation polling and bounded progress reporting.
pub type InteractiveComputationFn = Arc<
    dyn Fn(
            &Invocation<'_>,
            &crate::executor::ExecutionContext,
        ) -> Result<ValueEnvelope, ComputationError>
        + Send
        + Sync
        + 'static,
>;

#[derive(Clone)]
enum ComputationExecutor {
    Pure(ComputationFn),
    Interactive(InteractiveComputationFn),
    /// No local function exists. Only an authorized external submission can produce a result.
    External(ExecutionProfile),
}

/// Registered contract and executable function for one kind of computation.
#[derive(Clone)]
pub struct ComputationDefinition {
    kind: ComputationKind,
    version: SemanticVersion,
    ports: BTreeMap<PortName, PortSpec>,
    output_schema: ValueSchema,
    equivalence: EquivalenceContract,
    cache_policy: CachePolicy,
    executor: ComputationExecutor,
}

impl fmt::Debug for ComputationDefinition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputationDefinition")
            .field("kind", &self.kind)
            .field("version", &self.version)
            .field("ports", &self.ports)
            .field("output_schema", &self.output_schema)
            .field("equivalence", &self.equivalence)
            .field("cache_policy", &self.cache_policy)
            .field("external_profile", &self.external_profile())
            .finish_non_exhaustive()
    }
}

impl ComputationDefinition {
    /// Start building a new [`ComputationDefinition`] with a typed output [`FlowValue`].
    pub fn builder<Out: FlowValue>(
        kind: impl Into<ComputationKind>,
        version: SemanticVersion,
    ) -> ComputationBuilder {
        ComputationBuilder {
            typed_output: true,
            ..Self::builder_with_schema(kind, version, Out::schema())
        }
    }

    /// Start building a new [`ComputationDefinition`] with an explicit [`ValueSchema`].
    pub fn builder_with_schema(
        kind: impl Into<ComputationKind>,
        version: SemanticVersion,
        output_schema: ValueSchema,
    ) -> ComputationBuilder {
        ComputationBuilder {
            typed_output: false,
            kind: kind.into(),
            version,
            ports: Vec::new(),
            output_schema,
            equivalence: EquivalenceContract::Exact,
            cache_policy: CachePolicy::InMemory,
        }
    }

    /// Stable kind identifier of this computation.
    pub fn kind(&self) -> &ComputationKind {
        &self.kind
    }

    /// Developer-controlled semantic version of this computation.
    pub const fn version(&self) -> SemanticVersion {
        self.version
    }

    /// Declared input ports in deterministic [`PortName`] order.
    pub fn ports(&self) -> &BTreeMap<PortName, PortSpec> {
        &self.ports
    }

    /// Declared output value schema.
    pub fn output_schema(&self) -> &ValueSchema {
        &self.output_schema
    }

    /// Declared output equivalence contract (default [`EquivalenceContract::Exact`]).
    pub fn equivalence(&self) -> &EquivalenceContract {
        &self.equivalence
    }

    /// Declared caching policy (default [`CachePolicy::InMemory`]).
    pub const fn cache_policy(&self) -> CachePolicy {
        self.cache_policy
    }

    /// Profile an external backend must offer, or `None` for a locally executed computation.
    pub const fn external_profile(&self) -> Option<&ExecutionProfile> {
        match &self.executor {
            ComputationExecutor::External(profile) => Some(profile),
            ComputationExecutor::Pure(_) | ComputationExecutor::Interactive(_) => None,
        }
    }

    /// Whether results come only from authorized external execution (M7).
    pub const fn is_external(&self) -> bool {
        self.external_profile().is_some()
    }

    fn external_execution_required(&self) -> ComputationError {
        ComputationError::execution_failed(
            "external_execution_required",
            format!(
                "computation '{}' has no local implementation; dispatch an approved proposal",
                self.kind
            ),
        )
    }

    /// Invoke the registered pure function directly with a read-only [`Invocation`].
    ///
    /// Useful for independent clean-run reference evaluators that bypass engine caching.
    /// External definitions hold no function, so invoking one always fails.
    pub fn invoke(&self, invocation: &Invocation<'_>) -> Result<ValueEnvelope, ComputationError> {
        match &self.executor {
            ComputationExecutor::Pure(func) => func(invocation),
            ComputationExecutor::Interactive(func) => {
                let detached =
                    crate::executor::ExecutionContext::detached(invocation.target().clone());
                func(invocation, &detached)
            }
            ComputationExecutor::External(_) => Err(self.external_execution_required()),
        }
    }

    /// Invoke the registered function with an interactive [`crate::ExecutionContext`]
    /// supporting cooperative cancellation and progress reporting.
    pub fn invoke_with_context(
        &self,
        invocation: &Invocation<'_>,
        context: &crate::executor::ExecutionContext,
    ) -> Result<ValueEnvelope, ComputationError> {
        match &self.executor {
            ComputationExecutor::Pure(func) => func(invocation),
            ComputationExecutor::Interactive(func) => func(invocation, context),
            ComputationExecutor::External(_) => Err(self.external_execution_required()),
        }
    }
}

/// Fluent builder for creating a validated [`ComputationDefinition`].
#[derive(Debug)]
pub struct ComputationBuilder {
    typed_output: bool,
    kind: ComputationKind,
    version: SemanticVersion,
    ports: Vec<PortSpec>,
    output_schema: ValueSchema,
    equivalence: EquivalenceContract,
    cache_policy: CachePolicy,
}

impl ComputationBuilder {
    /// Declare a required typed input port.
    pub fn input<T: FlowValue>(self, name: impl Into<PortName>) -> Self {
        self.input_schema(name, T::schema(), PortKind::Required)
    }

    /// Declare an optional typed input port.
    pub fn optional_input<T: FlowValue>(self, name: impl Into<PortName>) -> Self {
        self.input_schema(name, T::schema(), PortKind::Optional)
    }

    /// Declare an input port using an explicit [`ValueSchema`] and [`PortKind`].
    pub fn input_schema(
        mut self,
        name: impl Into<PortName>,
        schema: ValueSchema,
        kind: PortKind,
    ) -> Self {
        self.ports.push(PortSpec {
            name: name.into(),
            schema,
            kind,
        });
        self
    }

    /// Override the output [`EquivalenceContract`] (default is [`EquivalenceContract::Exact`]).
    pub fn equivalence(mut self, contract: EquivalenceContract) -> Self {
        self.equivalence = contract;
        self
    }

    /// Override the [`CachePolicy`] (default is [`CachePolicy::InMemory`]).
    pub fn cache_policy(mut self, policy: CachePolicy) -> Self {
        self.cache_policy = policy;
        self
    }

    /// Finalize the definition with a typed pure Rust function returning `Out`.
    pub fn build<Out, F>(self, func: F) -> Result<ComputationDefinition, GraphError>
    where
        Out: FlowValue,
        F: Fn(&Invocation<'_>) -> Result<Out, ComputationError> + Send + Sync + 'static,
    {
        if self.typed_output && Out::schema() != self.output_schema {
            return Err(GraphError::IncompatibleOutputSchema {
                computation: self.kind,
                expected: Box::new(self.output_schema),
                actual: Box::new(Out::schema()),
            });
        }
        let output_schema = self.output_schema.clone();
        self.build_raw(move |inv| {
            let value = func(inv)?;
            let env = ValueEnvelope::with_schema(value, output_schema.clone())?;
            Ok(env)
        })
    }

    /// Finalize the definition with a cooperative typed function receiving [`crate::ExecutionContext`].
    pub fn build_interactive<Out, F>(self, func: F) -> Result<ComputationDefinition, GraphError>
    where
        Out: FlowValue,
        F: Fn(&Invocation<'_>, &crate::executor::ExecutionContext) -> Result<Out, ComputationError>
            + Send
            + Sync
            + 'static,
    {
        if self.typed_output && Out::schema() != self.output_schema {
            return Err(GraphError::IncompatibleOutputSchema {
                computation: self.kind,
                expected: Box::new(self.output_schema),
                actual: Box::new(Out::schema()),
            });
        }
        let output_schema = self.output_schema.clone();
        self.build_raw_interactive(move |inv, ctx| {
            let value = func(inv, ctx)?;
            let env = ValueEnvelope::with_schema(value, output_schema.clone())?;
            Ok(env)
        })
    }

    /// Finalize the definition with a raw [`ValueEnvelope`]-returning function.
    pub fn build_raw<F>(self, func: F) -> Result<ComputationDefinition, GraphError>
    where
        F: Fn(&Invocation<'_>) -> Result<ValueEnvelope, ComputationError> + Send + Sync + 'static,
    {
        self.finalize(ComputationExecutor::Pure(Arc::new(func)))
    }

    /// Finalize the definition with a raw cooperative [`ValueEnvelope`]-returning function.
    pub fn build_raw_interactive<F>(self, func: F) -> Result<ComputationDefinition, GraphError>
    where
        F: Fn(
                &Invocation<'_>,
                &crate::executor::ExecutionContext,
            ) -> Result<ValueEnvelope, ComputationError>
            + Send
            + Sync
            + 'static,
    {
        self.finalize(ComputationExecutor::Interactive(Arc::new(func)))
    }

    /// Finalize a definition whose results come only from an external backend (M7).
    ///
    /// The definition holds no local function. Requests, retries, subscriptions and prefetch
    /// report that authorization is required; only [`crate::ExternalCoordinator`] can start
    /// the work, from an approved proposal. `profile` names the versioned rules a backend must
    /// satisfy and is part of the [`crate::ComputationKey`].
    ///
    /// Results must be retained, so [`CachePolicy::Disabled`] is rejected: it would discard
    /// purchased work.
    pub fn build_external(
        self,
        profile: impl Into<ExecutionProfile>,
    ) -> Result<ComputationDefinition, GraphError> {
        let profile = profile.into();
        validate_identifier("execution_profile", profile.as_str())?;
        if self.cache_policy == CachePolicy::Disabled {
            return Err(GraphError::ExternalResultNotRetained {
                computation: self.kind,
            });
        }
        self.finalize(ComputationExecutor::External(profile))
    }

    fn finalize(self, executor: ComputationExecutor) -> Result<ComputationDefinition, GraphError> {
        validate_identifier("computation_kind", self.kind.as_str())?;
        validate_identifier("schema", &self.output_schema.name).map_err(|_| {
            GraphError::InvalidSchema {
                name: self.output_schema.name.clone(),
                reason: "schema name must not be empty or contain control characters".to_owned(),
            }
        })?;

        let mut port_map = BTreeMap::new();
        for spec in self.ports {
            validate_identifier("port_name", spec.name.as_str())?;
            validate_identifier("schema", &spec.schema.name).map_err(|_| {
                GraphError::InvalidSchema {
                    name: spec.schema.name.clone(),
                    reason: "port schema name must not be empty or contain control characters"
                        .to_owned(),
                }
            })?;
            if port_map.contains_key(&spec.name) {
                return Err(GraphError::DuplicatePort {
                    computation: self.kind,
                    port: spec.name,
                });
            }
            port_map.insert(spec.name.clone(), spec);
        }

        Ok(ComputationDefinition {
            kind: self.kind,
            version: self.version,
            ports: port_map,
            output_schema: self.output_schema,
            equivalence: self.equivalence,
            cache_policy: self.cache_policy,
            executor,
        })
    }
}
