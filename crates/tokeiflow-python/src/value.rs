//! Convert only explicitly supported Python values. No coercion or pickle.
use std::collections::BTreeMap;

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString};
use pyo3::{IntoPyObjectExt, prelude::*};
use tokeiflow::{
    ByteBlob, DynamicValue, FlowValue, InputState, SemanticVersion, UnavailabilityReason,
    ValueEnvelope, ValueSchema,
};

use crate::identity_error;

#[pyclass(frozen, eq, hash, module = "tokeiflow", from_py_object)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct ExternalRef {
    digest: [u8; 32],
}

#[pymethods]
impl ExternalRef {
    #[new]
    fn new(digest: &[u8]) -> PyResult<Self> {
        Ok(Self {
            digest: digest
                .try_into()
                .map_err(|_| PyValueError::new_err("expected a 32-byte content digest"))?,
        })
    }

    #[getter]
    fn digest<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.digest)
    }
}

pub(crate) fn schema(name: &str) -> PyResult<ValueSchema> {
    match name {
        "bool" => Ok(bool::schema()),
        "int" => Ok(i64::schema()),
        "float" => Ok(f64::schema()),
        "str" => Ok(String::schema()),
        "bytes" => Ok(ByteBlob::schema()),
        "list" | "dict" | "external_ref" => {
            ValueSchema::new(format!("tokeiflow.{name}"), SemanticVersion::default())
                .map_err(identity_error)
        }
        _ => Err(PyTypeError::new_err("unsupported value schema")),
    }
}

// A single budget covers all descendants (also bounds repeated references and cycles).
const MAX_ITEMS: usize = 16_384;
const MAX_BYTES: usize = 1 << 20;

fn charge(remaining: &mut usize, amount: usize) -> PyResult<()> {
    *remaining = remaining
        .checked_sub(amount)
        .ok_or_else(|| PyValueError::new_err("inline value too large, use ExternalRef"))?;
    Ok(())
}

fn string(value: &Bound<'_, PyAny>, bytes: &mut usize) -> PyResult<String> {
    let s = value.cast_exact::<PyString>()?;
    charge(bytes, s.to_str()?.len())?;
    s.extract()
}

fn inline(
    value: &Bound<'_, PyAny>,
    depth: u8,
    items: &mut usize,
    bytes: &mut usize,
) -> PyResult<DynamicValue> {
    if depth > 32 {
        return Err(PyValueError::new_err("inline value exceeds nesting limit"));
    }
    charge(items, 1)?;
    if value.is_none() && depth > 0 {
        Ok(DynamicValue::Null)
    } else if value.is_exact_instance_of::<PyBool>() {
        Ok(DynamicValue::Bool(value.extract()?))
    } else if value.is_exact_instance_of::<PyInt>() {
        Ok(DynamicValue::Int(value.extract()?))
    } else if value.is_exact_instance_of::<PyFloat>() {
        Ok(DynamicValue::Float64(value.extract()?))
    } else if value.is_exact_instance_of::<PyString>() {
        Ok(DynamicValue::String(string(value, bytes)?))
    } else if let Ok(blob) = value.cast_exact::<PyBytes>() {
        charge(bytes, blob.as_bytes().len())?;
        Ok(DynamicValue::Bytes(blob.as_bytes().to_vec()))
    } else if let Ok(list) = value.cast_exact::<PyList>() {
        let mut values = Vec::new();
        for item in list {
            values.push(inline(&item, depth + 1, items, bytes)?);
        }
        Ok(DynamicValue::List(values))
    } else if let Ok(dict) = value.cast_exact::<PyDict>() {
        let mut values = BTreeMap::new();
        for (key, item) in dict {
            values.insert(
                string(&key, bytes)?,
                inline(&item, depth + 1, items, bytes)?,
            );
        }
        Ok(DynamicValue::Map(values))
    } else {
        Err(PyTypeError::new_err(
            "expected a supported inline value or ExternalRef",
        ))
    }
}

pub(crate) fn envelope(value: &Bound<'_, PyAny>) -> PyResult<ValueEnvelope> {
    if let Ok(reference) = value.cast_exact::<ExternalRef>() {
        return ValueEnvelope::with_schema(
            ByteBlob::new(reference.borrow().digest),
            schema("external_ref")?,
        )
        .map_err(identity_error);
    }
    let mut items = MAX_ITEMS;
    let mut bytes = MAX_BYTES;
    let value = inline(value, 0, &mut items, &mut bytes)?;
    // Preserve native scalar schemas and representations for identical artifacts and keys.
    match value {
        DynamicValue::Bool(v) => ValueEnvelope::new(v),
        DynamicValue::Int(v) => ValueEnvelope::new(v),
        DynamicValue::Float64(v) => ValueEnvelope::new(v),
        DynamicValue::String(v) => ValueEnvelope::new(v),
        DynamicValue::Bytes(v) => ValueEnvelope::new(ByteBlob::new(v)),
        DynamicValue::List(_) => ValueEnvelope::with_schema(value, schema("list")?),
        DynamicValue::Map(_) => ValueEnvelope::with_schema(value, schema("dict")?),
        _ => return Err(PyTypeError::new_err("unsupported top-level value")),
    }
    .map_err(identity_error)
}

fn dynamic(py: Python<'_>, value: &DynamicValue) -> PyResult<Py<PyAny>> {
    match value {
        DynamicValue::Null => Ok(py.None()),
        DynamicValue::Bool(v) => v.into_py_any(py),
        DynamicValue::Int(v) => v.into_py_any(py),
        DynamicValue::Uint(v) => v.into_py_any(py),
        DynamicValue::Float32(v) => v.into_py_any(py),
        DynamicValue::Float64(v) => v.into_py_any(py),
        DynamicValue::String(v) => v.into_py_any(py),
        DynamicValue::Bytes(v) => PyBytes::new(py, v).into_py_any(py),
        DynamicValue::List(values) => {
            let list = PyList::empty(py);
            for item in values {
                list.append(dynamic(py, item)?)?;
            }
            list.into_py_any(py)
        }
        DynamicValue::Map(values) => {
            let dict = PyDict::new(py);
            for (key, item) in values {
                dict.set_item(key, dynamic(py, item)?)?;
            }
            dict.into_py_any(py)
        }
    }
}

pub(crate) fn to_python(py: Python<'_>, value: &ValueEnvelope) -> PyResult<Py<PyAny>> {
    if let Some(v) = value.downcast_ref::<bool>() {
        v.into_py_any(py)
    } else if let Some(v) = value.downcast_ref::<i64>() {
        v.into_py_any(py)
    } else if let Some(v) = value.downcast_ref::<f64>() {
        v.into_py_any(py)
    } else if let Some(v) = value.downcast_ref::<String>() {
        v.into_py_any(py)
    } else if let Some(v) = value.downcast_ref::<ByteBlob>() {
        if value.schema().name == "tokeiflow.external_ref" {
            ExternalRef::new(v.as_slice())?.into_py_any(py)
        } else {
            PyBytes::new(py, v.as_slice()).into_py_any(py)
        }
    } else if let Some(v) = value.downcast_ref::<DynamicValue>() {
        dynamic(py, v)
    } else {
        Err(PyTypeError::new_err("unsupported native value"))
    }
}

#[pyclass(frozen)]
pub(crate) struct State(pub(crate) InputState);

#[pymethods]
impl State {
    #[staticmethod]
    fn available(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        Ok(Self(InputState::Available(envelope(value)?)))
    }

    #[staticmethod]
    fn absent() -> Self {
        Self(InputState::IntentionallyAbsent)
    }

    #[staticmethod]
    fn unavailable() -> Self {
        Self(InputState::Unavailable(UnavailabilityReason::NotProvided))
    }

    #[staticmethod]
    fn pending(desired: Option<String>) -> Self {
        Self(InputState::pending(desired))
    }

    #[staticmethod]
    #[pyo3(signature = (code, message, *, retryable = false))]
    fn failed(code: String, message: String, retryable: bool) -> Self {
        if retryable {
            Self(InputState::Failed(tokeiflow::FailureInfo::retryable(
                code, message,
            )))
        } else {
            Self(InputState::failed(code, message))
        }
    }
}
