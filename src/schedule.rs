//! One-shot schedules, bound one to one to core's API. Times are Unix milliseconds and
//! arguments are CBOR, as core keeps them.

use std::time::Duration;

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rivetkit_core::ActorContext;
use rivetkit_core::actor::schedule;

use crate::error::to_py_err;

/// The actor's one-shot schedules, which core keeps in the actor's SQLite database.
#[pyclass(frozen, name = "Schedule", module = "rivetkit._native")]
pub(crate) struct Schedule {
	ctx: ActorContext,
}

impl Schedule {
	pub(crate) fn new(ctx: ActorContext) -> Self {
		Self { ctx }
	}
}

#[pymethods]
impl Schedule {
	/// Runs `action` with CBOR `args` once, `delay_ms` from now by core's clock. Resolves to
	/// the schedule ID.
	fn after<'py>(
		&self,
		py: Python<'py>,
		delay_ms: u64,
		action: String,
		args: &[u8],
	) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		let args = args.to_vec();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.after(Duration::from_millis(delay_ms), &action, &args)
				.await
				.map_err(to_py_err)
		})
	}

	/// Runs `action` with CBOR `args` once at `timestamp_ms`. Resolves to the schedule ID.
	fn at<'py>(
		&self,
		py: Python<'py>,
		timestamp_ms: i64,
		action: String,
		args: &[u8],
	) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		let args = args.to_vec();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.at(timestamp_ms, &action, &args)
				.await
				.map_err(to_py_err)
		})
	}

	/// Resolves to false when no pending schedule has `id`.
	fn cancel<'py>(&self, py: Python<'py>, id: String) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.cancel_schedule(&id).await.map_err(to_py_err)
		})
	}

	/// Resolves to the pending schedule with `id`, or None.
	fn get<'py>(&self, py: Python<'py>, id: String) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.get_scheduled_event(&id)
				.await
				.map(|event| event.map(ScheduledEventInfo::from))
				.map_err(to_py_err)
		})
	}

	/// Resolves to every pending schedule.
	fn list<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.list_scheduled_events()
				.await
				.map(|events| {
					events
						.into_iter()
						.map(ScheduledEventInfo::from)
						.collect::<Vec<_>>()
				})
				.map_err(to_py_err)
		})
	}
}

/// A pending one-shot schedule.
#[pyclass(frozen, name = "ScheduledEventInfo", module = "rivetkit._native")]
pub(crate) struct ScheduledEventInfo {
	inner: schedule::ScheduledEventInfo,
}

impl From<schedule::ScheduledEventInfo> for ScheduledEventInfo {
	fn from(inner: schedule::ScheduledEventInfo) -> Self {
		Self { inner }
	}
}

#[pymethods]
impl ScheduledEventInfo {
	#[getter]
	fn id(&self) -> &str {
		&self.inner.id
	}

	#[getter]
	fn action(&self) -> &str {
		&self.inner.action
	}

	/// The CBOR-encoded arguments.
	#[getter]
	fn args<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
		PyBytes::new(py, &self.inner.args)
	}

	#[getter]
	fn run_at(&self) -> i64 {
		self.inner.run_at
	}
}

/// The schedule that sent an action event.
#[pyclass(frozen, name = "ScheduledFireInfo", module = "rivetkit._native")]
pub(crate) struct ScheduledFireInfo {
	inner: schedule::ScheduledFireInfo,
}

impl From<schedule::ScheduledFireInfo> for ScheduledFireInfo {
	fn from(inner: schedule::ScheduledFireInfo) -> Self {
		Self { inner }
	}
}

#[pymethods]
impl ScheduledFireInfo {
	/// `"at"`, `"cron"` or `"every"`.
	#[getter]
	fn kind(&self) -> &'static str {
		self.inner.kind.as_str()
	}

	#[getter]
	fn id(&self) -> &str {
		&self.inner.id
	}

	/// The recurring job's name; None for a one-shot schedule.
	#[getter]
	fn name(&self) -> Option<&str> {
		self.inner.name.as_deref()
	}

	#[getter]
	fn scheduled_at(&self) -> i64 {
		self.inner.scheduled_at
	}

	#[getter]
	fn fired_at(&self) -> i64 {
		self.inner.fired_at
	}
}
