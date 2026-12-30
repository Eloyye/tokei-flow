//! Python ownership of an optional shared durable cache and its retention guards.
use std::path::PathBuf;

use pyo3::exceptions::{PyKeyError, PyValueError};
use pyo3::prelude::*;
use tokeiflow::{Catalog, ComputationKey, StorageLease};

use crate::metadata;

/// Exclusive local result cache. The budget counts encoded payload bytes.
#[pyclass(frozen, module = "tokeiflow")]
pub(crate) struct Storage(tokeiflow::Storage);

pub(crate) fn catalog(store: Option<&Storage>, budget: Option<u64>) -> Catalog {
    let mut catalog = store.map_or_else(Catalog::new, |s| Catalog::with_storage(s.0.clone()));
    if let Some(bytes) = budget {
        catalog.set_byte_budget(bytes);
    }
    catalog
}

fn parse(key: &str) -> PyResult<ComputationKey> {
    serde_json::from_value(serde_json::Value::String(key.to_owned()))
        .map_err(|_| PyValueError::new_err("expected a 64-digit hexadecimal computation key"))
}

#[pymethods]
impl Storage {
    #[new]
    fn new(py: Python<'_>, root: PathBuf, budget: u64) -> PyResult<Self> {
        Ok(Self(
            py.detach(move || tokeiflow::Storage::open(root, budget))?,
        ))
    }

    fn inspect(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, &self.0.inspect())
    }

    fn set_budget(&self, py: Python<'_>, budget: u64) -> PyResult<()> {
        Ok(py.detach(|| self.0.set_budget(budget))?)
    }

    fn set_pinned(&self, py: Python<'_>, key: &str, pinned: bool) -> PyResult<()> {
        let key = parse(key)?;
        Ok(py.detach(|| self.0.set_pinned(key, pinned))?)
    }

    fn invalidate(&self, py: Python<'_>, key: &str) -> PyResult<bool> {
        let key = parse(key)?;
        Ok(py.detach(|| self.0.invalidate(key))?)
    }

    fn lease(&self, key: &str) -> PyResult<Lease> {
        let lease = self
            .0
            .lease(parse(key)?)
            .ok_or_else(|| PyKeyError::new_err(key.to_owned()))?;
        Ok(Lease(Some(lease)))
    }
}

#[pyclass(module = "tokeiflow")]
pub(crate) struct Lease(Option<StorageLease>);

#[pymethods]
impl Lease {
    fn __enter__(&self) -> PyResult<()> {
        if self.0.is_none() {
            return Err(PyValueError::new_err("lease has expired"));
        }
        Ok(())
    }

    fn __exit__(
        &mut self,
        _typ: &Bound<'_, PyAny>,
        _value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) {
        self.0.take();
    }
}
