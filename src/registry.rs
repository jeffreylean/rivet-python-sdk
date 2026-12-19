use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;
use rivetkit_core::inspector::InspectorTabEntry;
use rivetkit_core::registry::{CoreEnvoyHandle, ServingEnvoy};
use rivetkit_core::{
	ActionDefinition, ActorConfig, ActorConfigInput, ActorFactory, ActorTracingConfig,
	CoreRegistry, EngineSpawnMode, Reply, ServeConfig, SqliteProfilingConfigInput,
	SqliteProfilingMetricsInput,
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

/// `SqliteProfiling._native()`: core's SQLite profiling settings, by core's names. Read by key.
#[derive(FromPyObject)]
#[pyo3(from_item_all)]
pub(crate) struct PySqliteProfiling {
	filter_queries: Vec<String>,
	filter_query_fingerprints: Vec<String>,
	/// The metric flags that were set, by core's field name.
	metrics: HashMap<String, bool>,
	duration_histogram_buckets_seconds: Option<Vec<f64>>,
	max_tracked_statement_fingerprints: Option<u32>,
	max_tracked_transaction_fingerprints: Option<u32>,
	max_prometheus_series: Option<u32>,
	max_statements_per_transaction_trace: Option<u32>,
	max_get_pages_requests_per_trace: Option<u32>,
	max_transaction_name_bytes: Option<u32>,
	slow_operation_threshold_ms: Option<u32>,
	baseline_sample_rate: Option<f64>,
	max_diagnostic_events_per_minute: Option<u32>,
	diagnostic_event_queue_capacity: Option<u32>,
}

impl TryFrom<PySqliteProfiling> for SqliteProfilingConfigInput {
	type Error = PyErr;

	fn try_from(profiling: PySqliteProfiling) -> PyResult<Self> {
		Ok(Self {
			filter_queries: Some(profiling.filter_queries),
			metrics: Some(profiling_metrics(profiling.metrics)?),
			duration_histogram_buckets_seconds: profiling.duration_histogram_buckets_seconds,
			filter_query_fingerprints: Some(profiling.filter_query_fingerprints),
			max_tracked_statement_fingerprints: profiling.max_tracked_statement_fingerprints,
			max_tracked_transaction_fingerprints: profiling.max_tracked_transaction_fingerprints,
			max_prometheus_series: profiling.max_prometheus_series,
			max_statements_per_transaction_trace: profiling.max_statements_per_transaction_trace,
			max_get_pages_requests_per_trace: profiling.max_get_pages_requests_per_trace,
			max_transaction_name_bytes: profiling.max_transaction_name_bytes,
			slow_operation_threshold_ms: profiling.slow_operation_threshold_ms,
			baseline_sample_rate: profiling.baseline_sample_rate,
			max_diagnostic_events_per_minute: profiling.max_diagnostic_events_per_minute,
			diagnostic_event_queue_capacity: profiling.diagnostic_event_queue_capacity,
		})
	}
}

/// Core's metric flags from those Python set, by field name.
fn profiling_metrics(flags: HashMap<String, bool>) -> PyResult<SqliteProfilingMetricsInput> {
	let mut metrics = SqliteProfilingMetricsInput::default();
	for (name, on) in flags {
		let flag = match name.as_str() {
			"duration" => &mut metrics.duration,
			"duration_histogram" => &mut metrics.duration_histogram,
			"outcomes" => &mut metrics.outcomes,
			"phase_duration_histogram" => &mut metrics.phase_duration_histogram,
			"get_pages_round_trips_histogram" => &mut metrics.get_pages_round_trips_histogram,
			"transaction_statement_count_histogram" => {
				&mut metrics.transaction_statement_count_histogram
			}
			"pages_fetched" => &mut metrics.pages_fetched,
			"local_pages" => &mut metrics.local_pages,
			"local_bytes" => &mut metrics.local_bytes,
			"get_pages_duration_histogram" => &mut metrics.get_pages_duration_histogram,
			"get_pages_pages_histogram" => &mut metrics.get_pages_pages_histogram,
			"get_pages_response_bytes_histogram" => &mut metrics.get_pages_response_bytes_histogram,
			"get_pages_missing_pages" => &mut metrics.get_pages_missing_pages,
			"worker_queue_depth" => &mut metrics.worker_queue_depth,
			"worker_inflight" => &mut metrics.worker_inflight,
			"coordinator_queue_depth" => &mut metrics.coordinator_queue_depth,
			"fingerprint_overflow" => &mut metrics.fingerprint_overflow,
			"event_dropped" => &mut metrics.event_dropped,
			_ => {
				return Err(PyValueError::new_err(format!(
					"no SQLite profiling metric is named {name:?}"
				)));
			}
		};
		*flag = Some(on);
	}
	Ok(metrics)
}

/// Core's inspector tab entries: the actor's own tabs, in order, then the built-in ones hidden.
fn inspector_tab_entries(
	tabs: Vec<(String, String, Option<String>, PathBuf)>,
	hidden: Vec<String>,
) -> Vec<InspectorTabEntry> {
	tabs.into_iter()
		.map(|(id, label, icon, root)| InspectorTabEntry::Custom {
			id,
			label,
			icon,
			root,
		})
		.chain(
			hidden
				.into_iter()
				.map(|id| InspectorTabEntry::HideBuiltin { id }),
		)
		.collect()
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
	/// same ones for every actor, as the Node binding does, and so it does `remote_sqlite`.
	/// `inspector_tabs` holds `(id, label, icon, directory)`. Core checks the whole config, as
	/// the Node binding has it do, and a refusal raises `ValueError`.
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
		remote_sqlite=false,
		sqlite_profiling=None,
		trace_sample_rate=None,
		action_trace_sample_rates=HashMap::new(),
		inspector_tabs=Vec::new(),
		hidden_inspector_tabs=Vec::new(),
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
		remote_sqlite: bool,
		sqlite_profiling: Option<PySqliteProfiling>,
		trace_sample_rate: Option<f64>,
		action_trace_sample_rates: HashMap<String, f64>,
		inspector_tabs: Vec<(String, String, Option<String>, PathBuf)>,
		hidden_inspector_tabs: Vec<String>,
	) -> PyResult<()> {
		let registry = self.inner.as_mut().ok_or_else(began_serving)?;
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
			remote_sqlite: Some(remote_sqlite),
			sqlite_profiling: sqlite_profiling.map(TryInto::try_into).transpose()?,
			tracing: Some(ActorTracingConfig {
				sampler: trace_sample_rate,
				actions: action_trace_sample_rates.into_iter().collect(),
			}),
			inspector_tabs: Some(inspector_tab_entries(inspector_tabs, hidden_inspector_tabs)),
			..ActorConfigInput::default()
		});
		config
			.validate()
			.map_err(|error| PyValueError::new_err(format!("actor '{name}': {error:#}")))?;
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
		let registry = self.inner.take().ok_or_else(began_serving)?;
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

fn began_serving() -> PyErr {
	PyRuntimeError::new_err("the registry began serving, and a registry serves once")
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
