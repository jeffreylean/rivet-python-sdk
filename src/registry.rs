use std::sync::{Arc, OnceLock};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;
use rivetkit_core::registry::CoreEnvoyHandle;
use rivetkit_core::{
	ActionDefinition, ActorConfig, ActorConfigInput, ActorFactory, CoreRegistry, Reply, ServeConfig,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::actor::{ActorStart, start_error};
use crate::error::{py_err_to_core, to_py_err};
use crate::reply::OnceReply;
use crate::runtime;
use crate::task;

#[pyclass(name = "Registry", module = "rivetkit._native")]
pub(crate) struct Registry {
	inner: Option<CoreRegistry>,
	/// The event loop `serve()` runs on; every actor entry coroutine runs there.
	locals: Arc<OnceLock<TaskLocals>>,
	shutdown: CancellationToken,
	readiness: watch::Sender<Readiness>,
}

/// Where a serving registry reaches the engine, as `ServeConfig::from_env()` resolved it.
#[derive(Clone)]
struct ServedAt {
	endpoint: String,
	token: Option<String>,
	namespace: String,
	pool_name: String,
}

#[derive(Clone)]
enum Readiness {
	Pending,
	/// Core's envoy got the engine's init, so the engine can route to this registry's actors.
	/// The handle is that envoy's, whose pings tell whether the engine still reaches it.
	Ready(ServedAt, CoreEnvoyHandle),
	Stopped,
}

#[pymethods]
impl Registry {
	#[new]
	fn new() -> Self {
		crate::telemetry::init_tracing();
		Self {
			inner: Some(CoreRegistry::new()),
			locals: Arc::new(OnceLock::new()),
			shutdown: CancellationToken::new(),
			readiness: watch::channel(Readiness::Pending).0,
		}
	}

	/// Registers `entry`, an async callable that receives each `ActorStart` of actor `name`.
	/// The time options are in milliseconds; an option left out keeps core's default.
	/// `max_schedules` caps the pending schedules and cron jobs together.
	/// `can_hibernate_websocket` lets a WebSocket stay open while the actor sleeps.
	/// `display_name` and `icon` show in Rivet's dashboard, and Rivet's inspector lists
	/// `actions`, the action names.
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
		max_schedules=None,
		can_hibernate_websocket=false,
		display_name=None,
		icon=None,
		actions=Vec::new(),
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
		max_schedules: Option<u32>,
		can_hibernate_websocket: bool,
		display_name: Option<String>,
		icon: Option<String>,
		actions: Vec<String>,
	) -> PyResult<()> {
		let registry = self.inner.as_mut().ok_or_else(already_serving)?;
		let locals = self.locals.clone();
		let entry = Arc::new(entry);
		let config = ActorConfig::from_input(ActorConfigInput {
			name: display_name,
			icon,
			// Every actor gets a database; `ctx.sql` is the only durable storage API.
			has_database: Some(true),
			sleep_timeout_ms,
			sleep_grace_period_ms,
			on_migrate_timeout_ms,
			action_timeout_ms,
			on_before_connect_timeout_ms,
			on_connect_timeout_ms,
			max_schedules,
			can_hibernate_websocket: Some(can_hibernate_websocket),
			actions: Some(
				actions
					.into_iter()
					.map(|name| ActionDefinition { name })
					.collect(),
			),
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
		let readiness = self.readiness.clone();
		runtime::future_into_py(py, async move {
			let result: anyhow::Result<()> = async {
				let config = ServeConfig::from_env()?;
				let served_at = ServedAt {
					endpoint: config.endpoint.clone(),
					token: config.token.clone(),
					namespace: config.namespace.clone(),
					pool_name: config.pool_name.clone(),
				};
				let ready = readiness.clone();
				registry
					.serve_with_config_and_handle_observer(config, shutdown, move |envoy| {
						ready.send_replace(Readiness::Ready(served_at.clone(), envoy));
					})
					.await
			}
			.await;
			readiness.send_replace(Readiness::Stopped);
			result.map_err(to_py_err)
		})
	}

	fn shutdown(&self) {
		self.shutdown.cancel();
	}

	/// The status word of `Registry.health()`, as the Node binding reports it.
	fn health(&self) -> &'static str {
		match &*self.readiness.borrow() {
			Readiness::Stopped => "shut_down",
			_ if self.shutdown.is_cancelled() => "shutting_down",
			_ if self.inner.is_some() => "not_started",
			Readiness::Pending => "starting",
			Readiness::Ready(_, envoy) if envoy.status().ping_healthy => "ok",
			Readiness::Ready(..) => "engine_ping_stale",
		}
	}

	/// Resolves to `(endpoint, token, namespace, pool_name)` once the registry joined the
	/// engine. Raises `RuntimeError` when serving ends first.
	fn ready<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let mut readiness = self.readiness.subscribe();
		runtime::future_into_py(py, async move {
			let state = readiness
				.wait_for(|state| !matches!(state, Readiness::Pending))
				.await
				.map(|state| state.clone());
			match state {
				Ok(Readiness::Ready(at, _)) => {
					Ok((at.endpoint, at.token, at.namespace, at.pool_name))
				}
				_ => Err(PyRuntimeError::new_err(
					"the registry stopped serving before it joined the engine",
				)),
			}
		})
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
		task::run_task(locals, coro)
	})?;
	future.await?;
	Ok(())
}
