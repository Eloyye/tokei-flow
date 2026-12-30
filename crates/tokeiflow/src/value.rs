//! Typed values, versioned canonical encoding, and explicit equivalence contracts.
//!
//! # Numerical Representation Policy (M0-Q2)
//!
//! By default, TokeiFlow enforces **exact canonical identity**:
//! - `f32` and `f64` carry distinct type tags and encode exact IEEE-754 little-endian
//!   bit patterns. A fresh `f64` coordinate and a float32-restored coordinate therefore
//!   produce distinct [`ContentDigest`]s and [`ArtifactId`]s.
//! - `NaN` values are always rejected with [`IdentityError::AmbiguousFloat`] because
//!   `NaN` is non-reflexive and carries ambiguous payload bits.
//! - No framework-wide floating-point tolerance exists.
//!
//! Where a computation legitimately defines coarser output equivalence, the developer
//! must explicitly attach a named, versioned [`EquivalenceContract::Canonicalized`]
//! with a [`Canonicalizer`] implementation. Both the exact [`ArtifactId`] and the
//! contract-scoped [`EquivalenceDigest`] are preserved in provenance.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use crate::error::IdentityError;
use crate::id::{
    ArtifactId, ContentDigest, Digest, EquivalenceDigest, SemanticVersion, validate_identifier,
};

/// Current canonical value encoding format version.
pub const VALUE_ENCODING_VERSION: u32 = 1;

/// Current computation key encoding format version.
pub const KEY_ENCODING_VERSION: u32 = 1;

/// Domain-separation context strings for BLAKE3 hashing.
pub(crate) mod domains {
    pub(crate) const VALUE_CONTENT: &str = "tokeiflow.v1.value.content";
    pub(crate) const ARTIFACT_ID: &str = "tokeiflow.v1.artifact.id";
    pub(crate) const EQUIVALENCE_EXACT: &str = "tokeiflow.v1.equivalence.exact";
    pub(crate) const EQUIVALENCE_CANONICAL: &str = "tokeiflow.v1.equivalence.canonical";
    pub(crate) const COMPUTATION_KEY: &str = "tokeiflow.v1.computation.key";
    pub(crate) const PROVISIONAL_KEY: &str = "tokeiflow.v1.provisional.key";
    pub(crate) const PLAN_ID: &str = "tokeiflow.v2.plan.id";
    pub(crate) const PROPOSAL_ID: &str = "tokeiflow.v1.proposal.id";
    pub(crate) const SUBMISSION_ID: &str = "tokeiflow.v1.submission.id";
    pub(crate) const SESSION_NONCE: &str = "tokeiflow.v1.session.nonce";
}

/// Stable, cross-language schema descriptor for input and output values.
///
/// Unlike `std::any::TypeId`, [`ValueSchema`] is deterministic across runs,
/// compiler versions, and language boundaries (such as Python in M2 and
/// persistent storage in M4).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ValueSchema {
    /// Stable schema name (e.g. `"tokeiflow.i64"` or `"demo.ball_path"`).
    pub name: String,
    /// Developer-controlled schema version.
    pub version: SemanticVersion,
}

impl ValueSchema {
    /// Create a validated [`ValueSchema`].
    pub fn new(name: impl Into<String>, version: SemanticVersion) -> Result<Self, IdentityError> {
        let name = name.into();
        validate_identifier("schema", &name)?;
        Ok(Self { name, version })
    }

    /// Construct a built-in schema descriptor (used for standard Rust types).
    pub(crate) fn builtin(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            version: SemanticVersion::new(1, 0, 0),
        }
    }

    /// Encode this schema into a [`CanonicalEncoder`].
    pub fn encode_into(&self, encoder: &mut CanonicalEncoder) {
        encoder.write_str(&self.name);
        encoder.write_u32(self.version.major);
        encoder.write_u32(self.version.minor);
        encoder.write_u32(self.version.patch);
    }
}

impl fmt::Display for ValueSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.name, self.version)
    }
}

/// Prefix-free, deterministic canonical encoder backed by domain-separated BLAKE3.
///
/// Every primitive and composite element is prefixed with a 1-byte type tag and
/// (for variable-length data) a fixed 8-byte little-endian length so distinct
/// structures cannot collide by concatenation ambiguity.
pub struct CanonicalEncoder {
    hasher: blake3::Hasher,
    bytes: u64,
}

impl fmt::Debug for CanonicalEncoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CanonicalEncoder").finish_non_exhaustive()
    }
}

mod tags {
    pub(super) const UNIT: u8 = 0x01;
    pub(super) const BOOL: u8 = 0x02;
    pub(super) const U8: u8 = 0x03;
    pub(super) const U32: u8 = 0x04;
    pub(super) const U64: u8 = 0x05;
    pub(super) const I32: u8 = 0x06;
    pub(super) const I64: u8 = 0x07;
    pub(super) const F32: u8 = 0x08;
    pub(super) const F64: u8 = 0x09;
    pub(super) const STR: u8 = 0x0A;
    pub(super) const BYTES: u8 = 0x0B;
    pub(super) const SEQ: u8 = 0x0C;
    pub(super) const MAP: u8 = 0x0D;
    pub(super) const SET: u8 = 0x0E;
    pub(super) const OPTION_NONE: u8 = 0x0F;
    pub(super) const OPTION_SOME: u8 = 0x10;
    pub(super) const STRUCT: u8 = 0x11;
    pub(super) const NULL: u8 = 0x12;
    pub(super) const TUPLE: u8 = 0x13;
}

impl CanonicalEncoder {
    /// Start a new canonical encoder using BLAKE3 derive-key domain separation.
    pub fn new(domain_context: &str) -> Self {
        Self {
            hasher: blake3::Hasher::new_derive_key(domain_context),
            bytes: 0,
        }
    }

    fn write_raw(&mut self, bytes: &[u8]) {
        self.bytes = self.bytes.saturating_add(bytes.len() as u64);
        self.hasher.update(bytes);
    }

    fn write_len(&mut self, len: usize) {
        let len_u64 = u64::try_from(len).unwrap_or(u64::MAX);
        self.write_raw(&len_u64.to_le_bytes());
    }

    /// Write a domain tag byte directly (internal structural markers).
    pub fn write_tag(&mut self, tag: u8) {
        self.write_raw(&[tag]);
    }

    /// Encode unit `()`.
    pub fn write_unit(&mut self) {
        self.write_tag(tags::UNIT);
    }

    /// Encode an explicit null marker.
    pub fn write_null(&mut self) {
        self.write_tag(tags::NULL);
    }

    /// Encode a boolean.
    pub fn write_bool(&mut self, value: bool) {
        self.write_tag(tags::BOOL);
        self.write_raw(&[u8::from(value)]);
    }

    /// Encode an unsigned 8-bit integer.
    pub fn write_u8(&mut self, value: u8) {
        self.write_tag(tags::U8);
        self.write_raw(&[value]);
    }

    /// Encode an unsigned 32-bit integer in little-endian byte order.
    pub fn write_u32(&mut self, value: u32) {
        self.write_tag(tags::U32);
        self.write_raw(&value.to_le_bytes());
    }

    /// Encode an unsigned 64-bit integer in little-endian byte order.
    pub fn write_u64(&mut self, value: u64) {
        self.write_tag(tags::U64);
        self.write_raw(&value.to_le_bytes());
    }

    /// Encode a signed 32-bit integer in little-endian byte order.
    pub fn write_i32(&mut self, value: i32) {
        self.write_tag(tags::I32);
        self.write_raw(&value.to_le_bytes());
    }

    /// Encode a signed 64-bit integer in little-endian byte order.
    pub fn write_i64(&mut self, value: i64) {
        self.write_tag(tags::I64);
        self.write_raw(&value.to_le_bytes());
    }

    /// Encode an `f32` using exact IEEE-754 little-endian bits; rejects `NaN`.
    pub fn write_f32(&mut self, value: f32) -> Result<(), IdentityError> {
        if value.is_nan() {
            return Err(IdentityError::AmbiguousFloat {
                issue: crate::error::FloatIssue::Nan,
            });
        }
        self.write_tag(tags::F32);
        self.write_raw(&value.to_bits().to_le_bytes());
        Ok(())
    }

    /// Encode an `f64` using exact IEEE-754 little-endian bits; rejects `NaN`.
    pub fn write_f64(&mut self, value: f64) -> Result<(), IdentityError> {
        if value.is_nan() {
            return Err(IdentityError::AmbiguousFloat {
                issue: crate::error::FloatIssue::Nan,
            });
        }
        self.write_tag(tags::F64);
        self.write_raw(&value.to_bits().to_le_bytes());
        Ok(())
    }

    /// Encode a UTF-8 string with length prefix.
    pub fn write_str(&mut self, value: &str) {
        self.write_tag(tags::STR);
        self.write_len(value.len());
        self.write_raw(value.as_bytes());
    }

    /// Encode raw bytes with length prefix.
    pub fn write_bytes(&mut self, value: &[u8]) {
        self.write_tag(tags::BYTES);
        self.write_len(value.len());
        self.write_raw(value);
    }

    /// Begin an ordered sequence header of `len` elements.
    pub fn write_seq_header(&mut self, len: usize) {
        self.write_tag(tags::SEQ);
        self.write_len(len);
    }

    /// Begin a sorted map header of `len` key-value entries.
    pub fn write_map_header(&mut self, len: usize) {
        self.write_tag(tags::MAP);
        self.write_len(len);
    }

    /// Begin a sorted set header of `len` elements.
    pub fn write_set_header(&mut self, len: usize) {
        self.write_tag(tags::SET);
        self.write_len(len);
    }

    /// Begin a named struct header with `field_count` fields.
    pub fn write_struct_header(&mut self, struct_name: &str, field_count: usize) {
        self.write_tag(tags::STRUCT);
        self.write_str(struct_name);
        self.write_len(field_count);
    }

    /// Begin a tuple header of `arity` elements.
    pub fn write_tuple_header(&mut self, arity: usize) {
        self.write_tag(tags::TUPLE);
        self.write_len(arity);
    }

    /// Write an `Option` discriminant: `false` for `None`, `true` for `Some`.
    pub fn write_option_tag(&mut self, is_some: bool) {
        if is_some {
            self.write_tag(tags::OPTION_SOME);
        } else {
            self.write_tag(tags::OPTION_NONE);
        }
    }

    /// Finalize the encoder into a 256-bit [`Digest`].
    pub fn finish(self) -> Digest {
        Digest::from_bytes(*self.hasher.finalize().as_bytes())
    }
}

/// Trait implemented by Rust types that participate as typed inputs, parameters,
/// or computation outputs in TokeiFlow.
///
/// Implementors supply:
/// 1. A stable, cross-language [`ValueSchema`] (name + version).
/// 2. A deterministic, prefix-free [`FlowValue::encode_canonical`] implementation.
pub trait FlowValue: Clone + fmt::Debug + Send + Sync + 'static {
    /// Stable schema descriptor identifying this type and its version.
    fn schema() -> ValueSchema;

    /// Encode this value canonically into `encoder`.
    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError>;
}

/// Wrapper for raw byte payloads with a dedicated byte-blob schema.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ByteBlob(pub Vec<u8>);

impl ByteBlob {
    /// Create a new byte blob.
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    /// Borrow the underlying byte slice.
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }
}

impl FlowValue for ByteBlob {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.bytes")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_bytes(&self.0);
        Ok(())
    }
}

impl FlowValue for () {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.unit")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_unit();
        Ok(())
    }
}

impl FlowValue for bool {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.bool")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_bool(*self);
        Ok(())
    }
}

impl FlowValue for u8 {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.u8")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_u8(*self);
        Ok(())
    }
}

impl FlowValue for u32 {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.u32")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_u32(*self);
        Ok(())
    }
}

impl FlowValue for u64 {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.u64")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_u64(*self);
        Ok(())
    }
}

impl FlowValue for i32 {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.i32")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_i32(*self);
        Ok(())
    }
}

impl FlowValue for i64 {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.i64")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_i64(*self);
        Ok(())
    }
}

impl FlowValue for f32 {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.f32")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_f32(*self)
    }
}

impl FlowValue for f64 {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.f64")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_f64(*self)
    }
}

impl FlowValue for String {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.string")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_str(self);
        Ok(())
    }
}

impl<T: FlowValue> FlowValue for Vec<T> {
    fn schema() -> ValueSchema {
        let inner = T::schema();
        ValueSchema {
            name: format!("tokeiflow.list<{}>", inner.name),
            version: inner.version,
        }
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_seq_header(self.len());
        for item in self {
            item.encode_canonical(encoder)?;
        }
        Ok(())
    }
}

impl<T: FlowValue> FlowValue for Option<T> {
    fn schema() -> ValueSchema {
        let inner = T::schema();
        ValueSchema {
            name: format!("tokeiflow.option<{}>", inner.name),
            version: inner.version,
        }
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        match self {
            None => {
                encoder.write_option_tag(false);
                Ok(())
            }
            Some(value) => {
                encoder.write_option_tag(true);
                value.encode_canonical(encoder)
            }
        }
    }
}

impl<V: FlowValue> FlowValue for BTreeMap<String, V> {
    fn schema() -> ValueSchema {
        let inner = V::schema();
        ValueSchema {
            name: format!("tokeiflow.map<string,{}>", inner.name),
            version: inner.version,
        }
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_map_header(self.len());
        for (k, v) in self {
            encoder.write_str(k);
            v.encode_canonical(encoder)?;
        }
        Ok(())
    }
}

impl<T: FlowValue + Ord> FlowValue for BTreeSet<T> {
    fn schema() -> ValueSchema {
        let inner = T::schema();
        ValueSchema {
            name: format!("tokeiflow.set<{}>", inner.name),
            version: inner.version,
        }
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_set_header(self.len());
        for item in self {
            item.encode_canonical(encoder)?;
        }
        Ok(())
    }
}

impl<A: FlowValue, B: FlowValue> FlowValue for (A, B) {
    fn schema() -> ValueSchema {
        let a = A::schema();
        let b = B::schema();
        ValueSchema {
            name: format!("tokeiflow.tuple<{},{}>", a.name, b.name),
            version: SemanticVersion::new(1, 0, 0),
        }
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        encoder.write_tuple_header(2);
        self.0.encode_canonical(encoder)?;
        self.1.encode_canonical(encoder)?;
        Ok(())
    }
}

/// Language-independent structured value for dynamic descriptors, parameters,
/// fixtures, and future foreign language bindings (M2 Python).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum DynamicValue {
    /// Explicit null value.
    Null,
    /// Boolean value.
    Bool(bool),
    /// Signed 64-bit integer.
    Int(i64),
    /// Unsigned 64-bit integer.
    Uint(u64),
    /// Exact 32-bit IEEE-754 float (rejects NaN during canonical encoding).
    Float32(f32),
    /// Exact 64-bit IEEE-754 float (rejects NaN during canonical encoding).
    Float64(f64),
    /// UTF-8 string.
    String(String),
    /// Raw byte sequence.
    Bytes(Vec<u8>),
    /// Ordered sequence of values.
    List(Vec<DynamicValue>),
    /// Deterministically sorted string-keyed map.
    Map(BTreeMap<String, DynamicValue>),
}

impl FlowValue for DynamicValue {
    fn schema() -> ValueSchema {
        ValueSchema::builtin("tokeiflow.dynamic")
    }

    fn encode_canonical(&self, encoder: &mut CanonicalEncoder) -> Result<(), IdentityError> {
        match self {
            Self::Null => {
                encoder.write_null();
                Ok(())
            }
            Self::Bool(v) => {
                encoder.write_bool(*v);
                Ok(())
            }
            Self::Int(v) => {
                encoder.write_i64(*v);
                Ok(())
            }
            Self::Uint(v) => {
                encoder.write_u64(*v);
                Ok(())
            }
            Self::Float32(v) => encoder.write_f32(*v),
            Self::Float64(v) => encoder.write_f64(*v),
            Self::String(v) => {
                encoder.write_str(v);
                Ok(())
            }
            Self::Bytes(v) => {
                encoder.write_bytes(v);
                Ok(())
            }
            Self::List(items) => {
                encoder.write_seq_header(items.len());
                for item in items {
                    item.encode_canonical(encoder)?;
                }
                Ok(())
            }
            Self::Map(entries) => {
                encoder.write_map_header(entries.len());
                for (k, v) in entries {
                    encoder.write_str(k);
                    v.encode_canonical(encoder)?;
                }
                Ok(())
            }
        }
    }
}

trait ErasedFlowValue: fmt::Debug + Send + Sync + 'static {
    fn as_any(&self) -> &(dyn Any + Send + Sync);
}

impl<T: FlowValue> ErasedFlowValue for T {
    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }
}

/// Immutable, schema-tagged, content-addressed runtime value container.
///
/// Cloning a [`ValueEnvelope`] is `O(1)` (`Arc` reference count increment) and
/// avoids copying large payloads across graph edges. Its [`ContentDigest`] and
/// [`ArtifactId`] are computed eagerly on construction so invalid values (such
/// as `NaN`) are rejected immediately at the API boundary.
#[derive(Clone)]
pub struct ValueEnvelope {
    schema: ValueSchema,
    content_digest: ContentDigest,
    artifact_id: ArtifactId,
    inner: Arc<dyn ErasedFlowValue>,
    pub(crate) encoded_bytes: u64,
}

impl ValueEnvelope {
    /// Wrap a concrete [`FlowValue`], validating its canonical encoding and
    /// computing its exact [`ContentDigest`] and [`ArtifactId`].
    pub fn new<T: FlowValue>(value: T) -> Result<Self, IdentityError> {
        let schema = T::schema();
        Self::with_schema(value, schema)
    }

    /// Wrap a [`FlowValue`] with an explicitly overridden [`ValueSchema`].
    ///
    /// Useful for dynamic or cross-language payloads that share a representation
    /// (such as [`DynamicValue`]) while carrying distinct domain schemas.
    pub fn with_schema<T: FlowValue>(value: T, schema: ValueSchema) -> Result<Self, IdentityError> {
        validate_identifier("schema", &schema.name)?;

        let mut content_enc = CanonicalEncoder::new(domains::VALUE_CONTENT);
        content_enc.write_u32(VALUE_ENCODING_VERSION);
        schema.encode_into(&mut content_enc);
        value.encode_canonical(&mut content_enc)?;
        let encoded_bytes = content_enc.bytes;
        let content_digest = ContentDigest::from_digest(content_enc.finish());

        let mut artifact_enc = CanonicalEncoder::new(domains::ARTIFACT_ID);
        artifact_enc.write_u32(VALUE_ENCODING_VERSION);
        schema.encode_into(&mut artifact_enc);
        artifact_enc.write_bytes(content_digest.as_bytes());
        let artifact_id = ArtifactId::from_digest(artifact_enc.finish());

        Ok(Self {
            schema,
            content_digest,
            artifact_id,
            inner: Arc::new(value),
            encoded_bytes,
        })
    }

    /// Stable schema of the wrapped value.
    pub fn schema(&self) -> &ValueSchema {
        &self.schema
    }

    /// Exact canonical content digest of this value and its schema.
    pub fn content_digest(&self) -> ContentDigest {
        self.content_digest
    }

    /// Exact artifact identity of this value.
    pub fn artifact_id(&self) -> ArtifactId {
        self.artifact_id
    }

    /// Downcast to the concrete Rust type `T`, returning `None` if the runtime type differs.
    pub fn downcast_ref<T: FlowValue>(&self) -> Option<&T> {
        self.inner.as_any().downcast_ref::<T>()
    }
}

impl fmt::Debug for ValueEnvelope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ValueEnvelope")
            .field("schema", &self.schema)
            .field("content_digest", &self.content_digest)
            .field("artifact_id", &self.artifact_id)
            .field("encoded_bytes", &self.encoded_bytes)
            .field("value", &self.inner)
            .finish()
    }
}

impl PartialEq for ValueEnvelope {
    fn eq(&self, other: &Self) -> bool {
        self.schema == other.schema && self.content_digest == other.content_digest
    }
}

impl Eq for ValueEnvelope {}

/// Versioned descriptor identifying which [`EquivalenceContract`] governed a comparison.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EquivalenceContractDescriptor {
    /// Contract identifier (`"tokeiflow.exact"` for default exact equality).
    pub contract_id: String,
    /// Contract version.
    pub version: SemanticVersion,
    /// True if this descriptor represents exact byte/bit canonical identity.
    pub is_exact: bool,
}

impl EquivalenceContractDescriptor {
    /// Descriptor for default exact canonical identity.
    pub fn exact() -> Self {
        Self {
            contract_id: "tokeiflow.exact".to_owned(),
            version: SemanticVersion::new(1, 0, 0),
            is_exact: true,
        }
    }

    /// Encode this descriptor into a [`CanonicalEncoder`].
    pub fn encode_into(&self, encoder: &mut CanonicalEncoder) {
        encoder.write_str(&self.contract_id);
        encoder.write_u32(self.version.major);
        encoder.write_u32(self.version.minor);
        encoder.write_u32(self.version.patch);
        encoder.write_bool(self.is_exact);
    }
}

impl fmt::Display for EquivalenceContractDescriptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.contract_id, self.version)
    }
}

/// Custom, explicitly versioned output canonicalizer for opt-in stage equivalence.
///
/// Must only be used where the computation author has verified that all affected
/// downstream consumers preserve their decisions under this normalization (M0-Q2, Q33).
pub trait Canonicalizer: fmt::Debug + Send + Sync + 'static {
    /// Stable identifier for this equivalence contract.
    fn contract_id(&self) -> &str;

    /// Developer-controlled version of this canonicalization rule.
    fn contract_version(&self) -> SemanticVersion;

    /// Write the normalized comparison representation of `value` into `encoder`.
    fn canonicalize(
        &self,
        value: &ValueEnvelope,
        encoder: &mut CanonicalEncoder,
    ) -> Result<(), IdentityError>;
}

/// Convenience wrapper turning a typed Rust closure into a [`Canonicalizer`].
pub struct TypedCanonicalizer<T, F> {
    contract_id: String,
    version: SemanticVersion,
    func: F,
    _marker: std::marker::PhantomData<fn(&T)>,
}

impl<T, F> TypedCanonicalizer<T, F>
where
    T: FlowValue,
    F: Fn(&T, &mut CanonicalEncoder) -> Result<(), IdentityError> + Send + Sync + 'static,
{
    /// Create a validated typed canonicalizer.
    pub fn new(
        contract_id: impl Into<String>,
        version: SemanticVersion,
        func: F,
    ) -> Result<Self, IdentityError> {
        let contract_id = contract_id.into();
        validate_identifier("equivalence_contract", &contract_id)?;
        Ok(Self {
            contract_id,
            version,
            func,
            _marker: std::marker::PhantomData,
        })
    }
}

impl<T, F> fmt::Debug for TypedCanonicalizer<T, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedCanonicalizer")
            .field("contract_id", &self.contract_id)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl<T, F> Canonicalizer for TypedCanonicalizer<T, F>
where
    T: FlowValue,
    F: Fn(&T, &mut CanonicalEncoder) -> Result<(), IdentityError> + Send + Sync + 'static,
{
    fn contract_id(&self) -> &str {
        &self.contract_id
    }

    fn contract_version(&self) -> SemanticVersion {
        self.version
    }

    fn canonicalize(
        &self,
        value: &ValueEnvelope,
        encoder: &mut CanonicalEncoder,
    ) -> Result<(), IdentityError> {
        let typed =
            value
                .downcast_ref::<T>()
                .ok_or_else(|| IdentityError::CanonicalizationFailed {
                    contract_id: self.contract_id.clone(),
                    message: format!(
                        "value schema '{}' did not match expected Rust type '{}'",
                        value.schema(),
                        std::any::type_name::<T>()
                    ),
                })?;
        (self.func)(typed, encoder)
    }
}

/// Output equivalence contract declared by a computation definition.
#[derive(Clone, Default)]
pub enum EquivalenceContract {
    /// Default exact canonical identity (zero tolerance, exact IEEE-754 bits).
    #[default]
    Exact,
    /// Explicitly declared and versioned canonicalizer.
    Canonicalized(Arc<dyn Canonicalizer>),
}

impl fmt::Debug for EquivalenceContract {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exact => f.write_str("EquivalenceContract::Exact"),
            Self::Canonicalized(c) => f
                .debug_tuple("EquivalenceContract::Canonicalized")
                .field(&c.contract_id())
                .field(&c.contract_version())
                .finish(),
        }
    }
}

impl EquivalenceContract {
    /// Construct an explicitly versioned canonicalization contract.
    pub fn canonicalized(canonicalizer: impl Canonicalizer) -> Self {
        Self::Canonicalized(Arc::new(canonicalizer))
    }

    /// Return the serializable descriptor for this contract.
    pub fn descriptor(&self) -> EquivalenceContractDescriptor {
        match self {
            Self::Exact => EquivalenceContractDescriptor::exact(),
            Self::Canonicalized(c) => EquivalenceContractDescriptor {
                contract_id: c.contract_id().to_owned(),
                version: c.contract_version(),
                is_exact: false,
            },
        }
    }

    /// Compute the contract-scoped [`EquivalenceDigest`] for `value`.
    pub fn equivalence_digest(
        &self,
        value: &ValueEnvelope,
    ) -> Result<EquivalenceDigest, IdentityError> {
        let descriptor = self.descriptor();
        match self {
            Self::Exact => {
                let mut enc = CanonicalEncoder::new(domains::EQUIVALENCE_EXACT);
                enc.write_u32(VALUE_ENCODING_VERSION);
                descriptor.encode_into(&mut enc);
                value.schema().encode_into(&mut enc);
                enc.write_bytes(value.content_digest().as_bytes());
                Ok(EquivalenceDigest::from_digest(enc.finish()))
            }
            Self::Canonicalized(canonicalizer) => {
                let mut enc = CanonicalEncoder::new(domains::EQUIVALENCE_CANONICAL);
                enc.write_u32(VALUE_ENCODING_VERSION);
                descriptor.encode_into(&mut enc);
                value.schema().encode_into(&mut enc);
                canonicalizer.canonicalize(value, &mut enc)?;
                Ok(EquivalenceDigest::from_digest(enc.finish()))
            }
        }
    }
}
