//! The one place errors cross the language boundary, in both directions.

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyType};
use rivet_error::{INTERNAL_ERROR, RivetError, RivetErrorKind};
use serde_json::value::RawValue;

static RIVET_ERROR: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static CLIENT_DISCONNECT: PyOnceLock<Py<PyType>> = PyOnceLock::new();

fn rivet_error_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
	RIVET_ERROR.import(py, "rivetkit.errors", "RivetError")
}

pub(crate) fn client_disconnect(message: String) -> PyErr {
	Python::attach(
		|py| match CLIENT_DISCONNECT.import(py, "rivetkit.errors", "ClientDisconnect") {
			Ok(class) => PyErr::from_type(class.clone(), message),
			Err(failure) => failure,
		},
	)
}

/// Rust to Python: any core error becomes `rivetkit.errors.RivetError`. A structured error keeps
/// its group, code, message and metadata. An unstructured one reports as `core/internal_error`
/// with its full text, which stays in this process; core hides it from clients.
pub(crate) fn to_py_err(error: anyhow::Error) -> PyErr {
	Python::attach(|py| build_py_err(py, &error).unwrap_or_else(|failure| failure))
}

fn build_py_err(py: Python<'_>, error: &anyhow::Error) -> PyResult<PyErr> {
	let structured = error
		.chain()
		.find_map(|cause| cause.downcast_ref::<RivetError>());
	let (group, code, message, metadata) = match structured {
		Some(error) => (
			error.group(),
			error.code(),
			error.message().to_owned(),
			error.meta.as_deref().map(RawValue::get),
		),
		None => (
			INTERNAL_ERROR.group,
			INTERNAL_ERROR.code,
			format!("{error:#}"),
			None,
		),
	};
	let kwargs = PyDict::new(py);
	if let Some(metadata) = metadata {
		let metadata = py.import("json")?.call_method1("loads", (metadata,))?;
		kwargs.set_item("metadata", metadata)?;
	}
	let exc = rivet_error_type(py)?.call((group, code, message), Some(&kwargs))?;
	Ok(PyErr::from_value(exc))
}

/// Python to Rust: a `RivetError` becomes a structured error with its group, code, message and
/// metadata. Any other exception becomes `rivetkit/internal_error` with core's fixed message, as a
/// TypeScript actor's exception does (`deconstructError` in rivetkit's `common/utils.ts`). Its
/// type and text ride along as context, so they reach this process's logs and never a client,
/// even where core sends a structured error's message as it is.
pub(crate) fn to_core_error(exc: &Bound<'_, PyAny>) -> anyhow::Error {
	let detail = match structured_error(exc) {
		Ok(Some(error)) => return anyhow::Error::new(error),
		Ok(None) => describe(exc),
		Err(failure) => format!(
			"{}; converting it failed: {}",
			describe(exc),
			describe(failure.value(exc.py()))
		),
	};
	anyhow::Error::new(RivetError {
		kind: RivetErrorKind::Dynamic {
			group: "rivetkit".to_owned(),
			code: INTERNAL_ERROR.code.to_owned(),
			default_message: INTERNAL_ERROR.default_message.to_owned(),
		},
		meta: None,
		message: None,
		actor: None,
	})
	.context(detail)
}

/// The error a `PyErr` carries, converted with [`to_core_error`].
pub(crate) fn py_err_to_core(err: PyErr) -> anyhow::Error {
	Python::attach(|py| to_core_error(err.value(py)))
}

fn structured_error(exc: &Bound<'_, PyAny>) -> PyResult<Option<RivetError>> {
	let py = exc.py();
	if !exc.is_instance(rivet_error_type(py)?)? {
		return Ok(None);
	}
	let group: String = exc.getattr("group")?.extract()?;
	let code: String = exc.getattr("code")?.extract()?;
	let message: String = exc.getattr("message")?.extract()?;
	let metadata = exc.getattr("metadata")?;
	let meta = if metadata.is_none() {
		None
	} else {
		let kwargs = PyDict::new(py);
		kwargs.set_item("allow_nan", false)?;
		let json: String = py
			.import("json")?
			.call_method("dumps", (metadata,), Some(&kwargs))?
			.extract()?;
		Some(
			RawValue::from_string(json)
				.map_err(|error| pyo3::exceptions::PyValueError::new_err(error.to_string()))?,
		)
	};
	Ok(Some(RivetError {
		kind: RivetErrorKind::Dynamic {
			group,
			code,
			default_message: message.clone(),
		},
		meta,
		message: Some(message),
		actor: None,
	}))
}

/// `TypeName: message`, the last line of a Python traceback.
fn describe(exc: &Bound<'_, PyAny>) -> String {
	let type_name = exc
		.get_type()
		.qualname()
		.map(|name| name.to_string())
		.unwrap_or_else(|_| "<exception>".to_owned());
	let message = exc
		.str()
		.map(|message| message.to_string())
		.unwrap_or_default();
	if message.is_empty() {
		type_name
	} else {
		format!("{type_name}: {message}")
	}
}
