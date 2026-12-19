use std::sync::{Arc, OnceLock};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;
use rivetkit_core::registry::{CoreEnvoyHandle, ServingEnvoy};
use rivetkit_core::{
	ActionDefinition, ActorConfig, ActorConfigInput, ActorFactory, CoreRegistry, EngineSpawnMode,
	Reply, ServeConfig,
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
	/// The envoy that serves, for the count of active actors. It outlives a lost envoy's
	/// replacement, which `Readiness` does not need to.
	serving: ServingEnvoy,
}

/// The `ServeConfig` of `rivetkit._serve_config`, which resolves the settings in code and the
/// environment as the TypeScript registry config does. Read by field name.
#[derive(FromPyObject)]
pub(crate) struct PyServeConfig {
	endpoint: String,
	token: Option<String>,
	namespace: String,
	pool_name: String,
	version: u32,
	engine_spawn: bool,
	engine_host: String,
	engine_port: u16,
	start_services: bool,
	engine_binary_path: Option<String>,
	services_binary_path: Option<String>,
	engine_auto_download: bool,
}

/// The `rivetkit-core` version `Cargo.toml` pins. Core's own `ServeConfig::from_env()` reports
/// it to the engine and in `rivet_rivetkit_info`.
const RIVETKIT_VERSION: &str = "3.1.4";

impl From<PyServeConfig> for ServeConfig {
	fn from(config: PyServeConfig) -> Self {
		ServeConfig {
			version: config.version,
			endpoint: config.endpoint,
			token: config.token,
			namespace: config.namespace,
			pool_name: config.pool_name,
			engine_binary_path: config.engine_binary_path.map(Into::into),
			start_services: config.start_services,
			services_binary_path: config.services_binary_path.map(Into::into),
			engine_host: Some(config.engine_host),
			engine_port: Some(config.engine_port),
			engine_spawn: if config.engine_spawn {
				EngineSpawnMode::Always
			} else {
				EngineSpawnMode::Never
			},
			engine_auto_download: config.engine_auto_download,
			serverless_package_version: RIVETKIT_VERSION.to_owned(),
			serverless_validate_endpoint: true,
			serverless_max_start_payload_bytes: 1_048_576,
			serverless_cache_envoy: true,
			..ServeConfig::default()
		}
	}
}

#[derive(Clone)]
enum Readiness {
	Pending,
	/// Core's envoy got the engine's init, so the engine can route to this registry's actors.
	/// The handle is that envoy's, whose pings tell whether the engine still reaches it.
	Ready(CoreEnvoyHandle),
	Stopped,
}

#[pymethods]
impl Registry {
	/// `log_level` is the level of core's log lines when this is the process's first registry.
	#[new]
	#[pyo3(signature = (log_level=None))]
	fn new(log_level: Option<&str>) -> Self {
		crate::telemetry::init_tracing(log_level);
		Self {
			inner: Some(CoreRegistry::new()),
			locals: Arc::new(OnceLock::new()),
			shutdown: CancellationToken::new(),
			readiness: watch::channel(Readiness::Pending).0,
			serving: ServingEnvoy::default(),
		}
	}

	/// Registers `entry`, an async callable that receives each `ActorStart` of actor `name`.
	/// The time options are in milliseconds; an option left out keeps core's default.
	/// `max_schedules` caps the pending schedules and cron jobs together.
	/// `can_hibernate_websocket` lets a WebSocket stay open while the actor sleeps.
	/// `display_name` and `icon` show in Rivet's dashboard, and Rivet's inspector lists
	/// `actions`, the action names. The message sizes are in bytes; the registry passes the
	/// same ones for every actor, as the Node binding does.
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
		max_incoming_message_size=None,
		max_outgoing_message_size=None,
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
		max_incoming_message_size: Option<u32>,
		max_outgoing_message_size: Option<u32>,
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
			max_incoming_message_size,
			max_outgoing_message_size,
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
		})
		// Python reads a plain request's body as it arrives, as the Node binding's factory does.
		.with_streaming_request_body();
		registry.register(name, factory);
		Ok(())
	}

	/// Serves registered actors on the running event loop with `config` until `shutdown()`.
	/// Calls `on_active_actor_count` on that loop with the count of active actors, starting
	/// with the current one, and again whenever it changes; the last call, with zero, comes
	/// before the returned awaitable resolves.
	fn serve<'py>(
		&mut self,
		py: Python<'py>,
		config: PyServeConfig,
		on_active_actor_count: Py<PyAny>,
	) -> PyResult<Bound<'py, PyAny>> {
		let locals = TaskLocals::with_running_loop(py)?.copy_context(py)?;
		let event_loop = locals.event_loop(py).unbind();
		let registry = self.inner.take().ok_or_else(already_serving)?;
		let _ = self.locals.set(locals);
		let shutdown = self.shutdown.clone();
		let readiness = self.readiness.clone();
		let serving = self.serving.clone();
		let mut counts = serving.active_actor_count_changes();
		runtime::future_into_py(py, async move {
			let serve = async {
				let ready = readiness.clone();
				let attach = serving.clone();
				let result = registry
					.serve_with_config_and_handle_observer(config.into(), shutdown, move |envoy| {
						attach.attach(envoy.clone());
						ready.send_replace(Readiness::Ready(envoy));
					})
					.await;
				serving.close();
				readiness.send_replace(Readiness::Stopped);
				result
			};
			// Ends after the last count, which closing `serving` above yields.
			let deliver_counts = async {
				while let Some(count) = counts.next().await {
					Python::attach(|py| {
						let call = (on_active_actor_count.clone_ref(py), count);
						// Fails only once the loop closed, when nothing waits for the count.
						let _ = event_loop.call_method1(py, "call_soon_threadsafe", call);
					});
				}
			};
			let (result, ()) = tokio::join!(serve, deliver_counts);
			result.map_err(to_py_err)
		})
	}

	/// The count of actors this registry hosts now: zero while it does not serve.
	fn active_actor_count(&self) -> usize {
		self.serving.active_actor_count()
	}

	fn shutdown(&self) {
		self.shutdown.cancel();
	}

	/// Resolves once `shutdown()` was called, from any thread.
	fn shutdown_requested<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let shutdown = self.shutdown.clone();
		runtime::future_into_py(py, async move {
			shutdown.cancelled().await;
			Ok(())
		})
	}

	/// The engine's shutdown budget in seconds: the longest a graceful shutdown of this node
	/// takes. None before the envoy got the engine's metadata, or while it does not serve.
	fn shutdown_budget<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let envoy = self.serving.current();
		runtime::future_into_py(py, async move {
			let budget_ms = match envoy {
				Some(envoy) => envoy.shutdown_budget_ms().await,
				None => None,
			};
			Ok(budget_ms.filter(|ms| *ms > 0).map(|ms| ms as f64 / 1000.0))
		})
	}

	/// The status word of `Registry.health()`, as the Node binding reports it.
	fn health(&self) -> &'static str {
		match &*self.readiness.borrow() {
			Readiness::Stopped => "shut_down",
			_ if self.shutdown.is_cancelled() => "shutting_down",
			_ if self.inner.is_some() => "not_started",
			Readiness::Pending => "starting",
			Readiness::Ready(envoy) if envoy.status().ping_healthy => "ok",
			Readiness::Ready(..) => "engine_ping_stale",
		}
	}

	/// Resolves once the registry joined the engine. Raises `RuntimeError` when serving ends
	/// first.
	fn ready<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let mut readiness = self.readiness.subscribe();
		runtime::future_into_py(py, async move {
			let state = readiness
				.wait_for(|state| !matches!(state, Readiness::Pending))
				.await
				.map(|state| state.clone());
			match state {
				Ok(Readiness::Ready(_)) => Ok(()),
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
