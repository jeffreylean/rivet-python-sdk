//! One-shot schedules and recurring jobs, bound one to one to core's API. Times and intervals
//! are milliseconds and arguments are CBOR, as core keeps them.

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
				.map(convert::<_, ScheduledEventInfo>)
				.map_err(to_py_err)
		})
	}
}

/// The actor's recurring jobs, by name, and the history of their runs.
#[pyclass(frozen, name = "Cron", module = "rivetkit._native")]
pub(crate) struct Cron {
	ctx: ActorContext,
}

impl Cron {
	pub(crate) fn new(ctx: ActorContext) -> Self {
		Self { ctx }
	}
}

#[pymethods]
impl Cron {
	/// Creates or updates job `name`, which runs `action` with CBOR `args` on a five-field cron
	/// `expression` in `timezone`, UTC when None. A `max_history` of None keeps core's default.
	#[allow(clippy::too_many_arguments)]
	fn set<'py>(
		&self,
		py: Python<'py>,
		name: String,
		expression: String,
		timezone: Option<String>,
		action: String,
		args: &[u8],
		max_history: Option<i64>,
	) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		let args = args.to_vec();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.cron_set(
				&name,
				&expression,
				timezone.as_deref(),
				&action,
				&args,
				max_history,
			)
			.await
			.map_err(to_py_err)
		})
	}

	/// Creates or updates job `name`, which runs `action` with CBOR `args` every
	/// `interval_ms`.
	fn every<'py>(
		&self,
		py: Python<'py>,
		name: String,
		interval_ms: i64,
		action: String,
		args: &[u8],
		max_history: Option<i64>,
	) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		let args = args.to_vec();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.cron_every(&name, interval_ms, &action, &args, max_history)
				.await
				.map_err(to_py_err)
		})
	}

	/// Resolves to job `name`, or None.
	fn get<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.cron_get(&name)
				.await
				.map(|job| job.map(CronJobInfo::from))
				.map_err(to_py_err)
		})
	}

	/// Resolves to every job.
	fn list<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.cron_list()
				.await
				.map(convert::<_, CronJobInfo>)
				.map_err(to_py_err)
		})
	}

	/// Deletes job `name` and its history. Resolves to false when there was no such job.
	fn delete<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.cron_delete(&name).await.map_err(to_py_err)
		})
	}

	/// Resolves to the last runs of job `name`, newest first. A `limit` of None keeps core's
	/// default.
	fn history<'py>(
		&self,
		py: Python<'py>,
		name: String,
		limit: Option<i64>,
	) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			ctx.cron_history(&name, limit)
				.await
				.map(convert::<_, CronFire>)
				.map_err(to_py_err)
		})
	}
}

/// Core's records as the pyclasses that carry them to Python.
fn convert<T, U: From<T>>(records: Vec<T>) -> Vec<U> {
	records.into_iter().map(U::from).collect()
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

/// A recurring job.
#[pyclass(frozen, name = "CronJobInfo", module = "rivetkit._native")]
pub(crate) struct CronJobInfo {
	inner: schedule::CronJobInfo,
}

impl From<schedule::CronJobInfo> for CronJobInfo {
	fn from(inner: schedule::CronJobInfo) -> Self {
		Self { inner }
	}
}

#[pymethods]
impl CronJobInfo {
	#[getter]
	fn name(&self) -> &str {
		&self.inner.name
	}

	/// `"cron"` or `"every"`.
	#[getter]
	fn kind(&self) -> &'static str {
		self.inner.kind.as_str()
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
	fn next_run_at(&self) -> i64 {
		self.inner.next_run_at
	}

	#[getter]
	fn last_run_at(&self) -> Option<i64> {
		self.inner.last_run_at
	}

	#[getter]
	fn expression(&self) -> Option<&str> {
		self.inner.expression.as_deref()
	}

	#[getter]
	fn timezone(&self) -> Option<&str> {
		self.inner.timezone.as_deref()
	}

	#[getter]
	fn interval_ms(&self) -> Option<i64> {
		self.inner.interval_ms
	}

	#[getter]
	fn max_history(&self) -> i64 {
		self.inner.max_history
	}
}

/// One run of a recurring job.
#[pyclass(frozen, name = "CronFire", module = "rivetkit._native")]
pub(crate) struct CronFire {
	inner: schedule::CronFire,
}

impl From<schedule::CronFire> for CronFire {
	fn from(inner: schedule::CronFire) -> Self {
		Self { inner }
	}
}

#[pymethods]
impl CronFire {
	#[getter]
	fn action(&self) -> &str {
		&self.inner.action
	}

	#[getter]
	fn scheduled_at(&self) -> i64 {
		self.inner.scheduled_at
	}

	#[getter]
	fn fired_at(&self) -> i64 {
		self.inner.fired_at
	}

	#[getter]
	fn finished_at(&self) -> Option<i64> {
		self.inner.finished_at
	}

	/// `"running"`, `"ok"`, `"error"` or `"skipped"`.
	#[getter]
	fn result(&self) -> &str {
		&self.inner.result
	}

	/// `(group, code, message, metadata)` of a failed run, with the metadata as JSON, or None.
	#[getter]
	fn error(&self) -> Option<(&str, &str, &str, Option<String>)> {
		self.inner.error.as_ref().map(|error| {
			(
				error.group.as_str(),
				error.code.as_str(),
				error.message.as_str(),
				error.metadata.as_ref().map(ToString::to_string),
			)
		})
	}
}
