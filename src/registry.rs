use std::sync::{Arc, OnceLock};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;
use rivetkit_core::{
	ActorConfig, ActorConfigInput, ActorFactory, CoreRegistry, Reply, ServeConfig,
};
use tokio_util::sync::CancellationToken;

use crate::actor::{ActorStart, start_error};
use crate::error::{py_err_to_core, to_py_err};
use crate::reply::OnceReply;

#[pyclass(name = "Registry", module = "rivetkit._native")]
pub(crate) struct Registry {
	inner: Option<CoreRegistry>,
	/// The event loop `serve()` runs on; every actor entry coroutine runs there.
	locals: Arc<OnceLock<TaskLocals>>,
	shutdown: CancellationToken,
}

#[pymethods]
impl Registry {
	#[new]
	fn new() -> Self {
		Self {
			inner: Some(CoreRegistry::new()),
			locals: Arc::new(OnceLock::new()),
			shutdown: CancellationToken::new(),
		}
	}

	/// Registers `entry`, an async callable that receives each `ActorStart` of actor `name`.
	/// The options are in milliseconds; an option left out keeps core's default.
	// Python passes each option as a keyword argument, so each is a parameter here.
	#[allow(clippy::too_many_arguments)]
	#[pyo3(signature = (
		name,
		entry,
		*,
		sleep_timeout_ms=None,
		sleep_grace_period_ms=None,
		on_migrate_timeout_ms=None,
		action_timeout_ms=None,
		on_before_connect_timeout_ms=None,
		on_connect_timeout_ms=None,
	))]
	fn register(
		&mut self,
		name: &str,
		entry: Py<PyAny>,
		sleep_timeout_ms: Option<u32>,
		sleep_grace_period_ms: Option<u32>,
		on_migrate_timeout_ms: Option<u32>,
		action_timeout_ms: Option<u32>,
		on_before_connect_timeout_ms: Option<u32>,
		on_connect_timeout_ms: Option<u32>,
	) -> PyResult<()> {
		let registry = self.inner.as_mut().ok_or_else(already_serving)?;
		let locals = self.locals.clone();
		let entry = Arc::new(entry);
		let config = ActorConfig::from_input(ActorConfigInput {
			// Every actor gets a database; `ctx.sql` is the only durable storage API.
			has_database: Some(true),
			sleep_timeout_ms,
			sleep_grace_period_ms,
			on_migrate_timeout_ms,
			action_timeout_ms,
			on_before_connect_timeout_ms,
			on_connect_timeout_ms,
			..ActorConfigInput::default()
		});
		let factory = ActorFactory::new_with_manual_startup_ready(config, move |mut start| {
			let locals = locals.clone();
			let entry = entry.clone();
			Box::pin(async move {
				let startup = Arc::new(OnceReply::new(start.startup_ready.take().map(Reply::from)));
				let result = run_entry(&locals, &entry, start, startup.clone()).await;
				result.map_err(|err| {
					let error = py_err_to_core(err);
					// The entry signals its own start failure; this covers an entry that
					// raised before it could, so core still learns the real cause.
					startup.send_if_pending(Err(start_error(&error)));
					error
				})
			})
		});
		registry.register(name, factory);
		Ok(())
	}

	/// Serves registered actors on the running event loop until `shutdown()`.
	fn serve<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let locals = TaskLocals::with_running_loop(py)?.copy_context(py)?;
		let registry = self.inner.take().ok_or_else(already_serving)?;
		let _ = self.locals.set(locals);
		let shutdown = self.shutdown.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			let config = ServeConfig::from_env().map_err(to_py_err)?;
			registry
				.serve_with_config(config, shutdown)
				.await
				.map_err(to_py_err)
		})
	}

	fn shutdown(&self) {
		self.shutdown.cancel();
	}
}

fn already_serving() -> PyErr {
	PyRuntimeError::new_err("the registry is already serving")
}

async fn run_entry(
	locals: &OnceLock<TaskLocals>,
	entry: &Py<PyAny>,
	start: rivetkit_core::ActorStart,
	startup: Arc<OnceReply<()>>,
) -> PyResult<()> {
	let future = Python::attach(|py| {
		let locals = locals
			.get()
			.ok_or_else(|| PyRuntimeError::new_err("actor started before serve()"))?;
		let start = ActorStart::new(py, start, startup)?;
		let coro = entry.bind(py).call1((start,))?;
		pyo3_async_runtimes::into_future_with_locals(locals, coro)
	})?;
	future.await?;
	Ok(())
}
