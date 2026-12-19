use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rivetkit_core::ConnHandle;

use crate::error::to_py_err;
use crate::runtime;

/// A client connection. Core keeps the list of open connections; this is a handle to one.
#[pyclass(frozen, name = "Conn", module = "rivetkit._native")]
pub(crate) struct Conn {
	inner: ConnHandle,
}

impl From<ConnHandle> for Conn {
	fn from(inner: ConnHandle) -> Self {
		Self { inner }
	}
}

#[pymethods]
impl Conn {
	#[getter]
	fn id(&self) -> &str {
		self.inner.id()
	}

	/// Whether core may keep the connection's WebSocket open while the actor sleeps.
	#[getter]
	fn hibernatable(&self) -> bool {
		self.inner.is_hibernatable()
	}

	/// The CBOR-encoded params the client connected with; CBOR null when it sent none.
	#[getter]
	fn params<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
		PyBytes::new(py, &self.inner.params())
	}

	/// Sends event `name` with CBOR-encoded `args`, subscribed or not. Core logs a send that
	/// fails.
	fn send(&self, name: &str, args: &[u8]) {
		self.inner.send(name, args);
	}

	/// Closes the connection. Core then removes it and sends the event that runs
	/// `on_disconnect`.
	#[pyo3(signature = (reason=None))]
	fn disconnect<'py>(
		&self,
		py: Python<'py>,
		reason: Option<String>,
	) -> PyResult<Bound<'py, PyAny>> {
		let conn = self.inner.clone();
		runtime::future_into_py(py, async move {
			conn.disconnect(reason.as_deref()).await.map_err(to_py_err)
		})
	}
}
