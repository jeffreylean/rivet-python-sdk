use std::sync::{Arc, Mutex, PoisonError};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};
use pyo3_async_runtimes::TaskLocals;
use rivet_error::RivetError;
use rivetkit_core::{
	ActorContext as CoreActorContext, ActorForkStart, ActorInvocationSpanContext, ActorKey,
	ActorKeySegment, ActorWorkKind, ActorWorkRegion, ForkLink, OutboundCallInvocation, StateDelta,
};
use tokio_util::sync::CancellationToken;

use crate::conn::Conn;
use crate::error::{py_err_to_core, to_core_error, to_py_err};
use crate::events::ActorEvents;
use crate::reply::OnceReply;
use crate::runtime;
use crate::schedule::{Cron, Schedule};
use crate::sql::Database;
use crate::task;

/// One actor start, handed to the Python entry. Python signals `ready()` after its startup
/// preamble, or `fail(exc)` with the cause.
#[pyclass(frozen, name = "ActorStart", module = "rivetkit._native")]
pub(crate) struct ActorStart {
	#[pyo3(get)]
	ctx: Py<ActorContext>,
	input: Option<Vec<u8>>,
	#[pyo3(get)]
	is_new: bool,
	#[pyo3(get)]
	events: Py<ActorEvents>,
	/// The ids of the connections whose WebSockets stayed open while the actor slept.
	#[pyo3(get)]
	hibernated: Vec<String>,
	fork: Option<ActorForkStart>,
	startup: Arc<OnceReply<()>>,
}

impl ActorStart {
	/// Takes the parts of a core start that Python uses. The deprecated state snapshot is not
	/// part of this SDK, nor is the deprecated state of a hibernated connection.
	pub(crate) fn new(
		py: Python<'_>,
		start: rivetkit_core::ActorStart,
		startup: Arc<OnceReply<()>>,
	) -> PyResult<Self> {
		let events = ActorEvents::new(start.ctx.clone(), start.events);
		Ok(Self {
			ctx: Py::new(py, ActorContext::from(start.ctx))?,
			input: start.input,
			is_new: start.is_new,
			events: Py::new(py, events)?,
			hibernated: start
				.hibernated
				.iter()
				.map(|(conn, _state)| conn.id().to_owned())
				.collect(),
			fork: start.fork,
			startup,
		})
	}
}

#[pymethods]
impl ActorStart {
	/// The CBOR-encoded input the actor was created with, if any.
	#[getter]
	fn input<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
		self.input.as_deref().map(|input| PyBytes::new(py, input))
	}

	/// The fork whose hook runs in this start, as `(link, input)` with the CBOR-encoded fork
	/// input, or None. Core names a fork only at its first start that has not run the hook.
	#[getter]
	fn fork<'py>(
		&self,
		py: Python<'py>,
	) -> PyResult<Option<(Link<'py>, Option<Bound<'py, PyBytes>>)>> {
		self.fork
			.as_ref()
			.map(|fork| {
				let input = fork.input.as_deref().map(|input| PyBytes::new(py, input));
				Ok((link(py, &fork.link)?, input))
			})
			.transpose()
	}

	fn ready(&self) -> PyResult<()> {
		self.startup.send(Ok(()))
	}

	fn fail(&self, exc: &Bound<'_, PyAny>) -> PyResult<()> {
		self.startup.send(Err(start_error(&to_core_error(exc))))
	}
}

/// The start error core receives: the structured cause, as `run_actor` sends it.
pub(crate) fn start_error(error: &anyhow::Error) -> anyhow::Error {
	anyhow::Error::new(RivetError::extract(error))
}

/// A handle of a running actor: the actor's own, or one core bound to an invocation of it.
#[pyclass(frozen, name = "ActorContext", module = "rivetkit._native")]
pub(crate) struct ActorContext {
	inner: CoreActorContext,
}

impl From<CoreActorContext> for ActorContext {
	fn from(inner: CoreActorContext) -> Self {
		Self { inner }
	}
}

#[pymethods]
impl ActorContext {
	/// True when `other` is a handle of the same start of the same actor.
	fn same_actor(&self, other: &ActorContext) -> bool {
		self.inner.is_same_instance(&other.inner)
	}

	/// `(ray_id, span)` of the invocation this handle serves, while it runs, with the
	/// `SpanContext` of its span while tracing records one. None for the actor's own handle.
	fn invocation_trace_context(&self) -> Option<(Option<String>, Option<SpanContext>)> {
		self.inner
			.invocation_trace_context()
			.map(|trace| (trace.ray_id, trace.span.map(span_context)))
	}

	/// Opens the span of one call from the invocation this handle serves to action
	/// `action_name` of actor `actor_name`. None for the actor's own handle, and when tracing
	/// records nothing.
	fn start_call_span(&self, actor_name: &str, action_name: &str) -> Option<OutboundCall> {
		self.inner
			.start_call_span(actor_name, action_name)
			.map(|call| OutboundCall {
				span: call.span_context().map(span_context),
				call: Mutex::new(Some(call)),
			})
	}

	#[getter]
	fn actor_id(&self) -> &str {
		self.inner.actor_id()
	}

	#[getter]
	fn name(&self) -> &str {
		self.inner.name()
	}

	/// The key segments, each a `str`.
	#[getter]
	fn key<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyTuple>> {
		key(py, self.inner.key())
	}

	/// The namespace the actor runs in.
	#[getter]
	fn namespace(&self) -> &str {
		self.inner.namespace()
	}

	/// The forks behind the actor, oldest first; empty when it was never forked.
	#[getter]
	fn fork_chain<'py>(&self, py: Python<'py>) -> PyResult<Vec<Link<'py>>> {
		self.inner
			.fork_chain()
			.iter()
			.map(|fork| link(py, fork))
			.collect()
	}

	#[getter]
	fn region(&self) -> &str {
		self.inner.region()
	}

	/// Where `ctx.client()` reaches the engine: what the registry's envoy connected with.
	#[getter]
	fn client_endpoint(&self) -> Option<&str> {
		self.inner.client_endpoint()
	}

	#[getter]
	fn client_token(&self) -> Option<&str> {
		self.inner.client_token()
	}

	#[getter]
	fn client_namespace(&self) -> Option<&str> {
		self.inner.client_namespace()
	}

	#[getter]
	fn client_pool_name(&self) -> Option<&str> {
		self.inner.client_pool_name()
	}

	/// The database; on an invocation's handle, its statements belong to that invocation.
	#[getter]
	fn sql(&self) -> Database {
		Database::new(self.inner.invocation_sql())
	}

	#[getter]
	fn schedule(&self) -> Schedule {
		Schedule::new(self.inner.clone())
	}

	#[getter]
	fn cron(&self) -> Cron {
		Cron::new(self.inner.clone())
	}

	/// Records that the actor has initialized and writes it at once, as the Node binding does
	/// after `onCreate`: a later start of this actor is not new, even when this one fails after
	/// this point.
	fn mark_initialized<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.inner.clone();
		runtime::future_into_py(py, async move {
			ctx.set_has_initialized(true);
			ctx.save_state(vec![StateDelta::ActorState(ctx.state())])
				.await
				.map_err(to_py_err)
		})
	}

	/// Runs `migration`, the awaitable of `on_migrate`, as a task until it settles or the engine
	/// stops this start, as the Node binding runs `onMigrate`. A stop cancels the task and fails
	/// with `actor/stopping`; an exception the task raises comes back as itself.
	fn run_migration<'py>(&self, migration: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
		let py = migration.py();
		let ctx = self.inner.clone();
		let migration = task::run_task(&current_locals(py)?, migration)?;
		runtime::future_into_py(py, async move {
			let migration = async move { migration.await.map(drop).map_err(anyhow::Error::new) };
			// The Node binding hands these tokens to `onMigrate` to stop it; a Python task is
			// cancelled instead, so no one waits on them.
			ctx.run_migration(
				migration,
				CancellationToken::new(),
				CancellationToken::new(),
			)
			.await
			.map_err(|error| error.downcast::<PyErr>().unwrap_or_else(to_py_err))
		})
	}

	/// Runs `work`, the awaitable of startup hook `hook`, as a task and records how long it ran
	/// in core's `rivet_rivetkit_actor_runtime_callback_duration_seconds`, under the name the Node
	/// binding times that hook with, such as `onWake`. The task's result or exception comes back
	/// as itself.
	fn time_runtime_callback<'py>(
		&self,
		hook: &str,
		work: Bound<'py, PyAny>,
	) -> PyResult<Bound<'py, PyAny>> {
		let callback = match hook {
			"on_migrate" => "onMigrate",
			"on_create" => "onCreate",
			"on_fork" => "onFork",
			"on_wake" => "onWake",
			_ => {
				return Err(PyValueError::new_err(format!(
					"{hook:?} is not a startup hook core times"
				)));
			}
		};
		let py = work.py();
		let ctx = self.inner.clone();
		let work = task::run_task(&current_locals(py)?, work)?;
		runtime::future_into_py(py, async move {
			ctx.time_runtime_callback(callback, work).await
		})
	}

	/// Runs the awaitable that `on_destroy()` returns when the engine destroyed the actor while
	/// `on_migrate` ran, as the Node binding does after a failed start. Core gives it the sleep
	/// grace period and logs its failure.
	fn run_destroy_after_migration_abort<'py>(
		&self,
		on_destroy: Bound<'py, PyAny>,
	) -> PyResult<Bound<'py, PyAny>> {
		let py = on_destroy.py();
		let ctx = self.inner.clone();
		let locals = current_locals(py)?;
		let on_destroy = on_destroy.unbind();
		runtime::future_into_py(py, async move {
			ctx.run_destroy_after_migration_abort(async move {
				let destroy =
					Python::attach(|py| task::run_task(&locals, on_destroy.bind(py).call0()?))?;
				destroy.await.map(drop).map_err(py_err_to_core)
			})
			.await;
			Ok(())
		})
	}

	/// True once the actor started to shut down.
	#[getter]
	fn aborted(&self) -> bool {
		self.inner.actor_aborted()
	}

	/// The open connections, read from core's list.
	fn conns(&self) -> Vec<Conn> {
		self.inner.conns().map(Conn::from).collect()
	}

	/// Sends event `name` with CBOR-encoded `args` to every connection subscribed to it.
	fn broadcast(&self, name: &str, args: &[u8]) {
		self.inner.broadcast(name, args);
	}

	fn sleep(&self) -> PyResult<()> {
		// Core tracks the request as shutdown work when it runs inside the runtime, as it
		// does for the Rust SDK.
		let _runtime = runtime::enter()?;
		self.inner.sleep().map_err(to_py_err)
	}

	fn destroy(&self) -> PyResult<()> {
		let _runtime = runtime::enter()?;
		self.inner.destroy().map_err(to_py_err)
	}

	/// Stops the actor with `message` as a crash: the engine records it and puts the actor to
	/// sleep, so the local teardown takes the sleep path.
	fn stop_with_error(&self, message: &str) -> PyResult<()> {
		let _runtime = runtime::enter()?;
		self.inner.stop_with_error(message).map_err(to_py_err)
	}

	/// Resolves when core's shutdown deadline passes and cleanup still running must stop.
	fn wait_shutdown_deadline<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let deadline = self.inner.shutdown_deadline_token();
		runtime::future_into_py(py, async move {
			deadline.cancelled().await;
			Ok(())
		})
	}

	/// Resolves once the actor started to shut down.
	fn wait_aborted<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let signal = self.inner.actor_abort_signal();
		runtime::future_into_py(py, async move {
			signal.cancelled().await;
			Ok(())
		})
	}

	/// Begins work that core counts until the region is released: `"keep_awake"`, which also
	/// holds the actor awake, `"wait_until"`, or `"websocket"`, a WebSocket handler at work,
	/// which also holds the actor awake.
	fn begin_work(&self, kind: &str) -> PyResult<WorkRegion> {
		let kind = match kind {
			"keep_awake" => ActorWorkKind::KeepAwake,
			"wait_until" => ActorWorkKind::WaitUntil,
			"websocket" => ActorWorkKind::WebSocketCallback,
			other => {
				return Err(PyValueError::new_err(format!(
					"unknown work kind {other:?}"
				)));
			}
		};
		Ok(WorkRegion::begin(&self.inner, kind))
	}
}

/// `(trace_id, span_id, trace_flags, tracestate)` of a span, as W3C trace context carries it.
type SpanContext = (String, String, u8, Option<String>);

fn span_context(span: ActorInvocationSpanContext) -> SpanContext {
	(
		span.trace_id,
		span.span_id,
		span.trace_flags,
		span.tracestate,
	)
}

/// One fork as `(actor_id, key, forked_at)`: the source actor and when the fork was made, in Unix
/// milliseconds.
type Link<'py> = (String, Bound<'py, PyTuple>, i64);

/// The running event loop and the caller's context, for a task that runs as the caller would.
fn current_locals(py: Python<'_>) -> PyResult<TaskLocals> {
	TaskLocals::with_running_loop(py)?.copy_context(py)
}

fn link<'py>(py: Python<'py>, fork: &ForkLink) -> PyResult<Link<'py>> {
	Ok((fork.actor_id.clone(), key(py, &fork.key)?, fork.forked_at))
}

/// A key as a tuple of `str` segments, as the TypeScript runtime gives a key to an actor: a
/// number segment becomes the string JavaScript's `String(number)` makes of it.
fn key<'py>(py: Python<'py>, key: &ActorKey) -> PyResult<Bound<'py, PyTuple>> {
	let segments = key.iter().map(|segment| match segment {
		ActorKeySegment::String(value) => value.clone(),
		ActorKeySegment::Number(value) => js_number(*value),
	});
	PyTuple::new(py, segments)
}

/// `value` as JavaScript's `String(number)` writes it: the shortest digits that read back as
/// `value`, in exponent form below 1e-6 and from 1e21 on.
fn js_number(value: f64) -> String {
	if value.is_nan() {
		return "NaN".to_owned();
	}
	if value.is_infinite() {
		return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_owned();
	}
	if value == 0.0 {
		// Negative zero too.
		return "0".to_owned();
	}
	if (1e-6..1e21).contains(&value.abs()) {
		return value.to_string();
	}
	// Rust writes `1e21` and `1.5e-7`; JavaScript signs a positive exponent: `1e+21`.
	let written = format!("{value:e}");
	match written.split_once('e') {
		Some((digits, exponent)) if !exponent.starts_with('-') => format!("{digits}e+{exponent}"),
		_ => written,
	}
}

/// The span of one call from an invocation out to another actor, open until `finish`. A call
/// dropped unfinished is recorded as abandoned.
#[pyclass(frozen, name = "OutboundCall", module = "rivetkit._native")]
pub(crate) struct OutboundCall {
	span: Option<SpanContext>,
	call: Mutex<Option<OutboundCallInvocation>>,
}

#[pymethods]
impl OutboundCall {
	/// The `SpanContext` of the call's span, for the callee to parent to; None when the call is
	/// not sampled.
	#[getter]
	fn span(&self) -> Option<SpanContext> {
		self.span.clone()
	}

	/// Records how the call ended: `error` is what it failed with, or None. Later calls do
	/// nothing.
	fn finish(&self, error: Option<&Bound<'_, PyAny>>) {
		let call = self
			.call
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.take();
		if let Some(call) = call {
			call.finish(error.map(to_core_error).as_ref());
		}
	}
}

/// Work core counts as running until `release()`, or until Python drops the region: shutdown
/// waits for it, and work that holds the actor awake keeps it from going to sleep.
#[pyclass(frozen, name = "WorkRegion", module = "rivetkit._native")]
pub(crate) struct WorkRegion {
	inner: Mutex<Option<Box<ActorWorkRegion>>>,
}

impl WorkRegion {
	pub(crate) fn begin(ctx: &CoreActorContext, kind: ActorWorkKind) -> Self {
		Self {
			inner: Mutex::new(Some(Box::new(ctx.begin_work_region(kind)))),
		}
	}
}

#[pymethods]
impl WorkRegion {
	/// Ends the work. Later calls do nothing.
	pub(crate) fn release(&self) {
		self.inner
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.take();
	}
}

#[cfg(test)]
mod tests {
	use super::js_number;

	#[test]
	fn numbers_are_written_as_javascript_writes_them() {
		let cases = [
			(2.0, "2"),
			(-3.0, "-3"),
			(1.5, "1.5"),
			(0.1, "0.1"),
			(-0.0, "0"),
			(1e-6, "0.000001"),
			(1.5e-7, "1.5e-7"),
			(123456789012345680000.0, "123456789012345680000"),
			(1e21, "1e+21"),
			(-2.5e300, "-2.5e+300"),
			(f64::NAN, "NaN"),
			(f64::INFINITY, "Infinity"),
			(f64::NEG_INFINITY, "-Infinity"),
		];
		for (value, written) in cases {
			assert_eq!(js_number(value), written, "{value}");
		}
	}
}
