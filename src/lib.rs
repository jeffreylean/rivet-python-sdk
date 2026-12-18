//! Native half of the Python SDK. It converts types and forwards calls to
//! `rivetkit-core`; the receive loop and every SDK behavior live in Python.

use pyo3::prelude::*;

#[pymodule]
fn _native(_m: &Bound<'_, PyModule>) -> PyResult<()> {
	let _ = tracing_subscriber::fmt()
		.with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
		.with_writer(std::io::stderr)
		.try_init();
	Ok(())
}
