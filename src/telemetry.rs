//! What a host process reports about itself: its log lines, its spans and its metrics.

use std::io::IsTerminal;
use std::sync::Once;

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

use crate::error::to_py_err;
use crate::runtime;

static INIT_TRACING: Once = Once::new();

/// The log filter's directives, from the first of `RIVET_LOG_LEVEL`, `LOG_LEVEL` and `RUST_LOG`
/// that is set, else `warn`. `fatal` and `silent` are Rivet's words; any other value goes to the
/// filter as written, so `RUST_LOG` directives keep working. Also returns the variable and its
/// value when `RIVET_LOG_LEVEL` or `LOG_LEVEL` holds a word that is no level.
fn log_directives() -> (String, Option<(&'static str, String)>) {
	let set = ["RIVET_LOG_LEVEL", "LOG_LEVEL", "RUST_LOG"]
		.into_iter()
		.find_map(|name| {
			let value = std::env::var(name).ok().filter(|value| !value.is_empty())?;
			Some((name, value))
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

/// Installs the process's subscriber for core's log lines, once. The first registry calls it,
/// so a program that only imports `rivetkit` keeps its stderr to itself. When the standard
/// `OTEL_*` variables turn trace export on, the subscriber also gets core's span layer, as in
/// the Node binding.
pub(crate) fn init_tracing() {
	INIT_TRACING.call_once(|| {
		let (level, unknown_level) = log_directives();
		// Core's spans and events for trace export are not log lines.
		let log_layer = tracing_subscriber::fmt::layer()
			.with_writer(std::io::stderr)
			.with_ansi(std::io::stderr().is_terminal())
			.with_filter(EnvFilter::new(format!("{level},rivetkit::telemetry=off")));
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
			tracing::warn!("{name} '{value}' is not a log level; logging at warn");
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

/// `(content_type, body)` of core's process-wide metrics in the Prometheus text format.
#[pyfunction]
pub(crate) fn prometheus_metrics(py: Python<'_>) -> PyResult<(String, Bound<'_, PyBytes>)> {
	let metrics = rivetkit_core::metrics::render_prometheus_metrics().map_err(to_py_err)?;
	Ok((metrics.content_type, PyBytes::new(py, &metrics.body)))
}
