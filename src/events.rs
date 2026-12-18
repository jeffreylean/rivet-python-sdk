use std::collections::HashMap;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rivetkit_core::error::ActorRuntime;
use rivetkit_core::{
	ActorContext as CoreActorContext, ActorEvent, ActorEvents as CoreActorEvents,
	ActorHttpResponse, Reply, Response, ShutdownKind,
};
use tokio::sync::Mutex;

use crate::error::to_core_error;
use crate::reply::OnceReply;

#[pyclass(frozen, name = "ActorEvents", module = "rivetkit._native")]
pub(crate) struct ActorEvents {
	ctx: CoreActorContext,
	inner: Arc<Mutex<CoreActorEvents>>,
}

impl ActorEvents {
	pub(crate) fn new(ctx: CoreActorContext, inner: CoreActorEvents) -> Self {
		Self {
			ctx,
			inner: Arc::new(Mutex::new(inner)),
		}
	}
}

#[pymethods]
impl ActorEvents {
	/// Resolves to the next event Python handles, or `None` once core closes the channel.
	fn recv<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		let inner = self.inner.clone();
		pyo3_async_runtimes::tokio::future_into_py(py, async move {
			let mut events = inner.lock().await;
			while let Some(event) = events.recv().await {
				if let Some(event) = route(&ctx, event).await {
					return Ok(Some(event));
				}
			}
			Ok(None)
		})
	}
}

#[derive(IntoPyObject)]
enum PythonEvent {
	Action(ActionEvent),
	Cleanup(CleanupEvent),
}

/// The single place that decides which core events reach Python. Every other kind gets the
/// Rust SDK's default reply (`handle_actor_event` and the `Actor` trait defaults) here.
async fn route(ctx: &CoreActorContext, event: ActorEvent) -> Option<PythonEvent> {
	match event {
		ActorEvent::Action {
			name, args, reply, ..
		} => {
			return Some(PythonEvent::Action(ActionEvent {
				name,
				args,
				reply: OnceReply::new(Some(reply)),
			}));
		}
		ActorEvent::RunGracefulCleanup { reason, reply } => {
			return Some(PythonEvent::Cleanup(CleanupEvent {
				reason: match reason {
					ShutdownKind::Sleep => "sleep",
					ShutdownKind::Destroy => "destroy",
				},
				reply: OnceReply::new(Some(reply)),
			}));
		}
		ActorEvent::ConnectionPreflight { reply, .. }
		| ActorEvent::ConnectionOpen { reply, .. }
		| ActorEvent::SubscribeRequest { reply, .. }
		| ActorEvent::RunWake { reply, .. } => reply.send(Ok(())),
		ActorEvent::ConnectionClosed { .. } => {}
		ActorEvent::HttpRequest { reply, .. } => reply.send(
			Response::from_parts(404, HashMap::new(), Vec::new()).map(ActorHttpResponse::Buffered),
		),
		ActorEvent::QueueSend { name, reply, .. } => reply.send(Err(ActorRuntime::NotFound {
			resource: "queue handler".to_owned(),
			id: name,
		}
		.build())),
		ActorEvent::WebSocketOpen { reply, .. } => {
			reply.send(Err(anyhow::anyhow!("websockets not supported")))
		}
		ActorEvent::SerializeState { reply, .. } => reply.send(Ok(Vec::new())),
		ActorEvent::DisconnectConn {
			conn_id,
			reason,
			reply,
		} => reply.send(ctx.disconnect_conn_with_reason(conn_id, reason).await),
		ActorEvent::WorkflowHistoryRequested { reply } => not_configured(reply, "workflow history"),
		ActorEvent::WorkflowReplayRequested { reply, .. } => {
			not_configured(reply, "workflow replay")
		}
	}
	None
}

fn not_configured<T>(reply: Reply<T>, component: &str) {
	reply.send(Err(ActorRuntime::NotConfigured {
		component: component.to_owned(),
	}
	.build()));
}

#[pyclass(frozen, name = "ActionEvent", module = "rivetkit._native")]
pub(crate) struct ActionEvent {
	#[pyo3(get)]
	name: String,
	args: Vec<u8>,
	reply: OnceReply<Vec<u8>>,
}

#[pymethods]
impl ActionEvent {
	/// The CBOR-encoded arguments, as the client sent them.
	#[getter]
	fn args<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
		PyBytes::new(py, &self.args)
	}

	fn reply(&self, output: &[u8]) -> PyResult<()> {
		self.reply.send(Ok(output.to_vec()))
	}

	fn fail(&self, exc: &Bound<'_, PyAny>) -> PyResult<()> {
		self.reply.send(Err(to_core_error(exc)))
	}
}

#[pyclass(frozen, name = "CleanupEvent", module = "rivetkit._native")]
pub(crate) struct CleanupEvent {
	/// `"sleep"` or `"destroy"`.
	#[pyo3(get)]
	reason: &'static str,
	reply: OnceReply<()>,
}

#[pymethods]
impl CleanupEvent {
	fn done(&self) -> PyResult<()> {
		self.reply.send(Ok(()))
	}

	fn fail(&self, exc: &Bound<'_, PyAny>) -> PyResult<()> {
		self.reply.send(Err(to_core_error(exc)))
	}
}
