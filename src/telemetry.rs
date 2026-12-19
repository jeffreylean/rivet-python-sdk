//! What a host process reports about itself: its log lines, its spans and its metrics.

use std::sync::Once;

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

use crate::error::to_py_err;
use crate::runtime;

static INIT_TRACING: Once = Once::new();

/// The log filter's directives, from `explicit`, the level `Registry(log_level=...)` set, else
/// the first of `RIVET_LOG_LEVEL`, `LOG_LEVEL` and `RUST_LOG` that is set, else `warn`, as in
/// the Node binding. `fatal` and `silent` are Rivet's words; any other value goes to the filter
/// as written, so `RUST_LOG` directives keep working. Also returns the variable and its value
/// when `RIVET_LOG_LEVEL` or `LOG_LEVEL` holds a word that is no level.
fn log_directives(explicit: Option<&str>) -> (String, Option<(&'static str, String)>) {
	let set = explicit
		.map(|level| ("log_level", level.to_owned()))
		.or_else(|| {
			["RIVET_LOG_LEVEL", "LOG_LEVEL", "RUST_LOG"]
				.into_iter()
				.find_map(|name| {
					let value = std::env::var(name).ok().filter(|value| !value.is_empty())?;
					Some((name, value))
				})
		});
	let Some((name, value)) = set else {
		return ("warn".to_owned(), None);
	};
	let word = value.to_ascii_lowercase();
	let lone_word = word
		.chars()
		.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
	match word.as_str() {
		"fatal" => ("error".to_owned(), None),
		"silent" => ("off".to_owned(), None),
		// The filter reads a lone word that is no level as a target, and hides every other line.
		_ if name != "RUST_LOG" && lone_word && word.parse::<LevelFilter>().is_err() => {
			("warn".to_owned(), Some((name, value)))
		}
		_ => (value, None),
	}
}

/// Whether variable `name` is `1`, the Node binding's test for its log flags.
fn env_flag(name: &str) -> bool {
	std::env::var(name).is_ok_and(|value| value == "1")
}

/// The layer that writes core's log lines to stderr: logfmt, or Google Cloud's JSON when
/// `RUST_LOG_FORMAT` is `gcp`. The `RUST_LOG_*` flags and `RIVET_LOG_TARGET` add the same fields
/// as in the Node binding.
fn log_layer<S>() -> Box<dyn Layer<S> + Send + Sync>
where
	S: tracing::Subscriber + for<'span> LookupSpan<'span>,
{
	if std::env::var("RUST_LOG_FORMAT").is_ok_and(|format| format.eq_ignore_ascii_case("gcp")) {
		return tracing_stackdriver::layer()
			.with_source_location(env_flag("RUST_LOG_LOCATION"))
			.with_writer(std::io::stderr)
			.boxed();
	}
	tracing_logfmt::builder()
		.with_span_name(env_flag("RUST_LOG_SPAN_NAME"))
		.with_span_path(env_flag("RUST_LOG_SPAN_PATH"))
		.with_target(env_flag("RUST_LOG_TARGET") || env_flag("RIVET_LOG_TARGET"))
		.with_location(env_flag("RUST_LOG_LOCATION"))
		.with_module_path(env_flag("RUST_LOG_MODULE_PATH"))
		.with_ansi_color(env_flag("RUST_LOG_ANSI_COLOR"))
		.layer()
		.with_writer(std::io::stderr)
		.boxed()
}

/// Installs the process's subscriber for core's log lines, once, at `log_level` when it is set.
/// The first registry calls it, so a program that only imports `rivetkit` keeps its stderr to
/// itself. When the standard `OTEL_*` variables turn trace export on, the subscriber also gets
/// core's span layer, as in the Node binding.
pub(crate) fn init_tracing(log_level: Option<&str>) {
	INIT_TRACING.call_once(|| {
		let (level, unknown_level) = log_directives(log_level);
		// Core's spans and events for trace export are not log lines.
		let log_layer =
			log_layer().with_filter(EnvFilter::new(format!("{level},rivetkit::telemetry=off")));
		let (span_layer, span_error) = match rivetkit_core::telemetry::export::layer() {
			Ok(layer) => (layer, None),
			Err(error) => (None, Some(error)),
		};
		// One filter per layer and no `Option` layer: either makes tracing-subscriber create
		// every span in the process, even when no layer records it.
		let base = tracing_subscriber::registry().with(log_layer);
		let _ = match span_layer {
			Some(span_layer) => base.with(span_layer).try_init(),
			None => base.try_init(),
		};
		if let Some((name, value)) = unknown_level {
			tracing::warn!(variable = name, value, "unknown log level; logging at warn");
		}
		if let Some(error) = span_error {
			tracing::warn!(
				?error,
				"OpenTelemetry trace export could not be initialized"
			);
		}
	});
}

/// Exports the spans still queued and stops trace export, for good: the exporter is
/// process-wide. `Registry.start()` awaits it once serving ended.
#[pyfunction]
pub(crate) fn shutdown_telemetry(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
	runtime::future_into_py(py, async {
		rivetkit_core::telemetry::export::shutdown_best_effort().await;
		Ok(())
	})
}

/// `(content_type, body)` of core's process-wide metrics in the Prometheus text format. Renders
/// without the GIL, so other Python threads run meanwhile.
#[pyfunction]
pub(crate) fn prometheus_metrics(py: Python<'_>) -> PyResult<(String, Bound<'_, PyBytes>)> {
	let metrics = py
		.detach(rivetkit_core::metrics::render_prometheus_metrics)
		.map_err(to_py_err)?;
	Ok((metrics.content_type, PyBytes::new(py, &metrics.body)))
}
