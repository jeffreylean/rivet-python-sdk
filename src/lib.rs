//! Native half of the Python SDK. It converts types and forwards calls to
//! `rivetkit-core`; the receive loop and every SDK behavior live in Python.

mod actor;
mod conn;
mod error;
mod events;
mod http;
mod registry;
mod reply;
mod runtime;
mod schedule;
mod sql;
mod task;
mod telemetry;
mod websocket;

use pyo3::prelude::*;

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
	m.add_class::<registry::Registry>()?;
	m.add_class::<actor::ActorStart>()?;
	m.add_class::<actor::ActorContext>()?;
	m.add_class::<actor::OutboundCall>()?;
	m.add_class::<actor::WorkRegion>()?;
	m.add_class::<events::ActorEvents>()?;
	m.add_class::<events::ActionEvent>()?;
	m.add_class::<events::CleanupEvent>()?;
	m.add_class::<events::BeforeConnectEvent>()?;
	m.add_class::<events::ConnectEvent>()?;
	m.add_class::<events::DisconnectEvent>()?;
	m.add_class::<events::SubscribeEvent>()?;
	m.add_class::<http::RequestEvent>()?;
	m.add_class::<http::ResponseWriter>()?;
	m.add_class::<websocket::WebSocketEvent>()?;
	m.add_class::<websocket::WebSocket>()?;
	m.add_class::<conn::Conn>()?;
	m.add_class::<sql::Database>()?;
	m.add_class::<sql::Transaction>()?;
	m.add_class::<schedule::Schedule>()?;
	m.add_class::<schedule::ScheduledEventInfo>()?;
	m.add_class::<schedule::ScheduledFireInfo>()?;
	m.add_class::<schedule::Cron>()?;
	m.add_class::<schedule::CronJobInfo>()?;
	m.add_class::<schedule::CronFire>()?;
	m.add_function(wrap_pyfunction!(telemetry::prometheus_metrics, m)?)?;
	m.add_function(wrap_pyfunction!(telemetry::shutdown_telemetry, m)?)?;
	runtime::register_exit_hook(m)?;
	Ok(())
}
