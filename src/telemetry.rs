//! What a host process reports about itself: its metrics.

use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::error::to_py_err;

/// `(content_type, body)` of core's process-wide metrics in the Prometheus text format.
#[pyfunction]
pub(crate) fn prometheus_metrics(py: Python<'_>) -> PyResult<(String, Bound<'_, PyBytes>)> {
	let metrics = rivetkit_core::metrics::render_prometheus_metrics().map_err(to_py_err)?;
	Ok((metrics.content_type, PyBytes::new(py, &metrics.body)))
}
