use std::future::Future;
use std::time::Duration;

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString};
use rivetkit_core::{BindParam, ColumnValue, ExecuteResult, SqliteDb, SqliteTransaction};

use crate::error::to_py_err;
use crate::runtime;

/// The actor's SQLite database. Core opens it at startup and closes it at shutdown.
#[pyclass(frozen, name = "Database", module = "rivetkit._native")]
pub(crate) struct Database {
	inner: SqliteDb,
}

impl Database {
	pub(crate) fn new(inner: SqliteDb) -> Self {
		Self { inner }
	}
}

#[pymethods]
impl Database {
	/// Runs one statement. Resolves to `(columns, rows, changes, last_insert_row_id)`.
	fn execute<'py>(
		&self,
		py: Python<'py>,
		sql: String,
		params: &Bound<'py, PyList>,
	) -> PyResult<Bound<'py, PyAny>> {
		let db = self.inner.clone();
		execute(
			py,
			params,
			|params| async move { db.execute(sql, params).await },
		)
	}

	/// Runs every statement of `sql`, with no parameters. Resolves to None.
	fn exec<'py>(&self, py: Python<'py>, sql: String) -> PyResult<Bound<'py, PyAny>> {
		let db = self.inner.clone();
		runtime::future_into_py(py, async move {
			db.exec(sql).await.map(drop).map_err(to_py_err)
		})
	}

	/// The local SQLite engine's counters, by `SqliteNativeMetrics` field name. None with
	/// remote SQLite, or once the database closed.
	fn metrics<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
		let Some(metrics) = self.inner.metrics() else {
			return Ok(None);
		};
		let dict = PyDict::new(py);
		for (name, value) in [
			("request_build_ns", metrics.request_build_ns),
			("serialize_ns", metrics.serialize_ns),
			("transport_ns", metrics.transport_ns),
			("state_update_ns", metrics.state_update_ns),
			("total_ns", metrics.total_ns),
			("commit_count", metrics.commit_count),
			("page_cache_entries", metrics.page_cache_entries),
			("page_cache_weighted_size", metrics.page_cache_weighted_size),
			(
				"page_cache_capacity_pages",
				metrics.page_cache_capacity_pages,
			),
			("write_buffer_dirty_pages", metrics.write_buffer_dirty_pages),
			("db_size_pages", metrics.db_size_pages),
		] {
			dict.set_item(name, value)?;
		}
		Ok(Some(dict))
	}

	/// Opens a transaction. `timeout_ms` defaults to core's 60 s.
	#[pyo3(signature = (name=None, timeout_ms=None))]
	fn begin<'py>(
		&self,
		py: Python<'py>,
		name: Option<String>,
		timeout_ms: Option<u64>,
	) -> PyResult<Bound<'py, PyAny>> {
		let db = self.inner.clone();
		runtime::future_into_py(py, async move {
			db.begin_named_transaction(name.as_deref(), timeout_ms.map(Duration::from_millis))
				.await
				.map(|inner| Transaction { inner })
				.map_err(to_py_err)
		})
	}
}

#[pyclass(frozen, name = "Transaction", module = "rivetkit._native")]
pub(crate) struct Transaction {
	inner: SqliteTransaction,
}

#[pymethods]
impl Transaction {
	/// Runs one statement inside the transaction, with the result shape of `Database.execute`.
	fn execute<'py>(
		&self,
		py: Python<'py>,
		sql: String,
		params: &Bound<'py, PyList>,
	) -> PyResult<Bound<'py, PyAny>> {
		let tx = self.inner.clone();
		execute(
			py,
			params,
			|params| async move { tx.execute(sql, params).await },
		)
	}

	/// Runs every statement of `sql` inside the transaction, as `Database.exec` does.
	fn exec<'py>(&self, py: Python<'py>, sql: String) -> PyResult<Bound<'py, PyAny>> {
		let tx = self.inner.clone();
		runtime::future_into_py(py, async move {
			tx.exec(sql).await.map(drop).map_err(to_py_err)
		})
	}

	fn commit<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let tx = self.inner.clone();
		runtime::future_into_py(py, async move { tx.commit().await.map_err(to_py_err) })
	}

	fn rollback<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let tx = self.inner.clone();
		runtime::future_into_py(py, async move { tx.rollback().await.map_err(to_py_err) })
	}
}

/// Binds `params` and runs the statement `run` starts, resolving to its output.
fn execute<'py, F>(
	py: Python<'py>,
	params: &Bound<'py, PyList>,
	run: impl FnOnce(Option<Vec<BindParam>>) -> F,
) -> PyResult<Bound<'py, PyAny>>
where
	F: Future<Output = anyhow::Result<ExecuteResult>> + Send + 'static,
{
	let params = params
		.iter()
		.map(|value| bind_param(&value))
		.collect::<PyResult<_>>()?;
	let statement = run(Some(params));
	runtime::future_into_py(
		py,
		async move { statement.await.map(output).map_err(to_py_err) },
	)
}

/// One positional parameter: None, bool, int, float, str or bytes. `rivetkit.sql` validates
/// parameters first and turns the other byte types into bytes.
fn bind_param(value: &Bound<'_, PyAny>) -> PyResult<BindParam> {
	if value.is_none() {
		Ok(BindParam::Null)
	} else if let Ok(value) = value.cast::<PyBool>() {
		Ok(BindParam::Integer(value.is_true().into()))
	} else if value.is_instance_of::<PyInt>() {
		Ok(BindParam::Integer(value.extract()?))
	} else if let Ok(value) = value.cast::<PyFloat>() {
		Ok(BindParam::Float(value.value()))
	} else if let Ok(value) = value.cast::<PyString>() {
		Ok(BindParam::Text(value.to_str()?.to_owned()))
	} else if let Ok(value) = value.cast::<PyBytes>() {
		Ok(BindParam::Blob(value.as_bytes().to_vec()))
	} else {
		Err(PyTypeError::new_err(format!(
			"cannot bind {} as a SQL parameter",
			value.get_type().name()?
		)))
	}
}

type Output = (Vec<String>, Vec<Vec<Column>>, i64, Option<i64>);

fn output(result: ExecuteResult) -> Output {
	let rows = result
		.rows
		.into_iter()
		.map(|row| row.into_iter().map(Column).collect())
		.collect();
	(
		result.columns,
		rows,
		result.changes,
		result.last_insert_row_id,
	)
}

/// One column value: None, int, float, str or bytes.
struct Column(ColumnValue);

impl<'py> IntoPyObject<'py> for Column {
	type Target = PyAny;
	type Output = Bound<'py, PyAny>;
	type Error = PyErr;

	fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
		Ok(match self.0 {
			ColumnValue::Null => py.None().into_bound(py),
			ColumnValue::Integer(value) => value.into_pyobject(py)?.into_any(),
			ColumnValue::Float(value) => PyFloat::new(py, value).into_any(),
			ColumnValue::Text(value) => PyString::new(py, &value).into_any(),
			ColumnValue::Blob(value) => PyBytes::new(py, &value).into_any(),
		})
	}
}
