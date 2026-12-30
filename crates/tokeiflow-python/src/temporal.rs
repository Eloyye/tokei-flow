//! Metadata-only access to the Rust planner. The Python inspection dictionary
//! is a copy and cannot be used as a proposal for execution.
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use serde::de::DeserializeOwned;
use tokeiflow::temporal::{Dependency, Plan, TemporalError, TemporalIndex as Index};

use crate::metadata;

fn parse<T: DeserializeOwned>(input: &Bound<'_, PyAny>) -> PyResult<T> {
    let json = input.py().import("json")?.call_method1("dumps", (input,))?;
    let data = json.extract::<&str>()?;
    if data.len() > 16 * 1024 * 1024 {
        return Err(PyValueError::new_err("temporal metadata exceeds 16 MiB"));
    }
    serde_json::from_str(data).map_err(|_| PyValueError::new_err("invalid temporal metadata"))
}

fn invalid(error: TemporalError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

/// Immutable proposal for one temporal request.
#[pyclass(frozen, module = "tokeiflow")]
pub(crate) struct TemporalPlan(Plan);

#[pymethods]
impl TemporalPlan {
    /// Return a copy of the coverage, reasons, action and actual work.
    fn inspect(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        metadata(py, self.0.decision())
    }
}

/// Host-owned index of validated manifests for one trusted profile.
#[pyclass(module = "tokeiflow")]
pub(crate) struct TemporalIndex(Index);

#[pymethods]
impl TemporalIndex {
    #[new]
    #[pyo3(signature = (profile, dependency=None))]
    fn new(profile: &Bound<'_, PyAny>, dependency: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        let dependency = dependency
            .map(parse)
            .transpose()?
            .unwrap_or(Dependency::Segment);
        Index::new(parse(profile)?, dependency)
            .map(Self)
            .map_err(invalid)
    }

    fn insert(
        &mut self,
        artifact: &Bound<'_, PyAny>,
        request: &Bound<'_, PyAny>,
        samples: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.0
            .insert(parse(artifact)?, parse(request)?, parse(samples)?)
            .map_err(invalid)
    }

    fn remove(&mut self, artifact: &Bound<'_, PyAny>) -> PyResult<bool> {
        Ok(self.0.remove(parse(artifact)?))
    }

    fn plan(
        &self,
        request: &Bound<'_, PyAny>,
        worker: &Bound<'_, PyAny>,
    ) -> PyResult<TemporalPlan> {
        self.0
            .plan(&parse(request)?, parse(worker)?)
            .map(TemporalPlan)
            .map_err(invalid)
    }

    fn recheck(&self, plan: &TemporalPlan, worker: &Bound<'_, PyAny>) -> PyResult<()> {
        self.0.recheck(&plan.0, parse(worker)?).map_err(invalid)
    }

    fn assemble(
        &self,
        py: Python<'_>,
        plan: &TemporalPlan,
        worker: &Bound<'_, PyAny>,
        fresh: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let output = self
            .0
            .assemble(&plan.0, parse(worker)?, parse(fresh)?)
            .map_err(invalid)?;
        metadata(py, &output)
    }
}
