// Disposable ownership and error-boundary probe. No runtime.
use pyo3::{exceptions::PyValueError, prelude::*};

#[pyclass]
struct Registration {
    function: Py<PyAny>,
}

#[pymethods]
impl Registration {
    #[new]
    fn new(function: Py<PyAny>) -> Self {
        Self { function }
    }

    fn resolve(&self, py: Python<'_>, handle: u64) -> PyResult<u64> {
        if handle == 0 {
            return Err(PyValueError::new_err("invalid handle"));
        }
        self.function.call1(py, (handle,))?.extract(py)
    }
}

#[pymodule]
fn m0_binding(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Registration>()
}
