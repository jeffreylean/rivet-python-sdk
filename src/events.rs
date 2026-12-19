use std::collections::HashMap;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rivetkit_core::error::ActorRuntime;
use rivetkit_core::{
	ActorContext as CoreActorContext, ActorEvent, ActorEvents as CoreActorEvents, ActorWorkKind,
	ConnHandle, Reply, Request, ShutdownKind,
};
use tokio::sync::Mutex;

use crate::actor::{ActorContext, WorkRegion};
use crate::conn::Conn;
use crate::error::{to_core_error, to_py_err};
use crate::http::{RequestEvent, headers};
use crate::reply::OnceReply;
use crate::runtime;
use crate::schedule::ScheduledFireInfo;
use crate::websocket::WebSocketEvent;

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
		runtime::future_into_py(py, async move {
			let mut events = inner.lock().await;
			while let Some(event) = events.recv().await {
				if let Some(event) = route(&ctx, event) {
					return Ok(Some(event));
				}
			}
			Ok(None)
		})
	}
}

/// Every event Python handles. Each one has a `kind` the runtime dispatches on.
#[derive(IntoPyObject)]
enum PythonEvent {
	Action(ActionEvent),
	Cleanup(CleanupEvent),
	BeforeConnect(BeforeConnectEvent),
	Connect(ConnectEvent),
	Disconnect(DisconnectEvent),
	Subscribe(SubscribeEvent),
	Request(RequestEvent),
	WebSocket(WebSocketEvent),
}

/// The single place that decides which core events reach Python. Every other kind gets the
/// Rust SDK's default reply (`handle_actor_event` and the `Actor` trait defaults) here.
fn route(ctx: &CoreActorContext, event: ActorEvent) -> Option<PythonEvent> {
	match event {
		ActorEvent::Action {
			name,
			args,
			conn,
			scheduled_fire,
			invocation_telemetry,
			reply,
		} => {
			return Some(PythonEvent::Action(ActionEvent {
				ctx: ctx.clone().with_invocation_telemetry(invocation_telemetry),
				name,
				args,
				conn,
				scheduled_fire,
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
		ActorEvent::ConnectionPreflight {
			params,
			request,
			reply,
			..
		} => {
			return Some(PythonEvent::BeforeConnect(BeforeConnectEvent {
				params,
				request,
				reply: OnceReply::new(Some(reply)),
			}));
		}
		ActorEvent::ConnectionOpen {
			conn,
			request,
			reply,
			..
		} => {
			return Some(PythonEvent::Connect(ConnectEvent {
				conn,
				request,
				reply: OnceReply::new(Some(reply)),
			}));
		}
		ActorEvent::ConnectionClosed { conn } => {
			return Some(PythonEvent::Disconnect(DisconnectEvent::new(
				ctx, conn, None, None,
			)));
		}
		// Core sends this for each connection at shutdown and sends no `ConnectionClosed`, so
		// this is the connection's one disconnect event, as the Node adapter handles it. The
		// runtime closes the transport, in the event's own task, so one slow close does not
		// hold the events behind it.
		ActorEvent::DisconnectConn {
			conn_id,
			reason,
			reply,
		} => {
			let conn = { ctx.conns().find(|conn| conn.id() == conn_id) };
			let Some(conn) = conn else {
				reply.send(Ok(()));
				return None;
			};
			return Some(PythonEvent::Disconnect(DisconnectEvent::new(
				ctx,
				conn,
				reason,
				Some(reply),
			)));
		}
		ActorEvent::SubscribeRequest {
			conn,
			event_name,
			reply,
		} => {
			return Some(PythonEvent::Subscribe(SubscribeEvent {
				conn,
				event_name,
				reply: OnceReply::new(Some(reply)),
			}));
		}
		ActorEvent::RunWake { reply, .. } => reply.send(Ok(())),
		ActorEvent::HttpRequest {
			request,
			invocation_telemetry,
			reply,
		} => {
			let ctx = ctx.clone().with_invocation_telemetry(invocation_telemetry);
			return Some(PythonEvent::Request(RequestEvent::new(ctx, request, reply)));
		}
		ActorEvent::QueueSend { name, reply, .. } => reply.send(Err(ActorRuntime::NotFound {
			resource: "queue handler".to_owned(),
			id: name,
		}
		.build())),
		ActorEvent::WebSocketOpen {
			conn,
			ws,
			request,
			reply,
		} => {
			return Some(PythonEvent::WebSocket(WebSocketEvent::new(
				conn, ws, request, reply,
			)));
		}
		ActorEvent::SerializeState { reply, .. } => reply.send(Ok(Vec::new())),
		ActorEvent::WorkflowHistoryRequested { reply } => not_configured(reply, "workflow history"),
		ActorEvent::WorkflowReplayRequested { reply, .. } => {
			not_configured(reply, "workflow replay")
		}
	}
	None
}

/// The method, the path and query, and the headers of the request that opened a connection.
/// The connect events give None for a connection that came without one.
type RequestHead = (String, String, HashMap<String, String>);

fn request_head(request: &Request) -> RequestHead {
	(
		request.method().as_str().to_owned(),
		request.uri().to_string(),
		headers(request),
	)
}

fn not_configured<T>(reply: Reply<T>, component: &str) {
	reply.send(Err(ActorRuntime::NotConfigured {
		component: component.to_owned(),
	}
	.build()));
}

#[pyclass(frozen, name = "ActionEvent", module = "rivetkit._native")]
pub(crate) struct ActionEvent {
	/// The actor's handle bound to the invocation core runs the action as.
	ctx: CoreActorContext,
	#[pyo3(get)]
	name: String,
	args: Vec<u8>,
	conn: Option<ConnHandle>,
	scheduled_fire: Option<rivetkit_core::actor::schedule::ScheduledFireInfo>,
	reply: OnceReply<Vec<u8>>,
}

#[pymethods]
impl ActionEvent {
	#[classattr]
	fn kind() -> &'static str {
		"action"
	}

	/// The actor's handle bound to the action's invocation: SQL statements and schedules made
	/// through it belong to the action in traces.
	#[getter]
	fn ctx(&self) -> ActorContext {
		ActorContext::from(self.ctx.clone())
	}

	/// The CBOR-encoded arguments, as the client sent them.
	#[getter]
	fn args<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
		PyBytes::new(py, &self.args)
	}

	/// The connection that called the action, if any.
	#[getter]
	fn conn(&self) -> Option<Conn> {
		self.conn.clone().map(Conn::from)
	}

	/// The schedule that sent the action, or None for a client's call.
	#[getter]
	fn scheduled_fire(&self) -> Option<ScheduledFireInfo> {
		self.scheduled_fire.clone().map(ScheduledFireInfo::from)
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
	#[classattr]
	fn kind() -> &'static str {
		"cleanup"
	}

	fn done(&self) -> PyResult<()> {
		self.reply.send(Ok(()))
	}

	fn fail(&self, exc: &Bound<'_, PyAny>) -> PyResult<()> {
		self.reply.send(Err(to_core_error(exc)))
	}
}

/// A client wants to connect. The connection is not in core's list yet.
#[pyclass(frozen, name = "BeforeConnectEvent", module = "rivetkit._native")]
pub(crate) struct BeforeConnectEvent {
	params: Vec<u8>,
	request: Option<Request>,
	reply: OnceReply<()>,
}

#[pymethods]
impl BeforeConnectEvent {
	#[classattr]
	fn kind() -> &'static str {
		"before_connect"
	}

	/// The CBOR-encoded params; CBOR null when the client sent none.
	#[getter]
	fn params<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
		PyBytes::new(py, &self.params)
	}

	#[getter]
	fn request(&self) -> Option<RequestHead> {
		self.request.as_ref().map(request_head)
	}

	fn done(&self) -> PyResult<()> {
		self.reply.send(Ok(()))
	}

	fn fail(&self, exc: &Bound<'_, PyAny>) -> PyResult<()> {
		self.reply.send(Err(to_core_error(exc)))
	}
}

/// A connection is in core's list and opens once this event is done.
#[pyclass(frozen, name = "ConnectEvent", module = "rivetkit._native")]
pub(crate) struct ConnectEvent {
	conn: ConnHandle,
	request: Option<Request>,
	reply: OnceReply<()>,
}

#[pymethods]
impl ConnectEvent {
	#[classattr]
	fn kind() -> &'static str {
		"connect"
	}

	#[getter]
	fn conn(&self) -> Conn {
		Conn::from(self.conn.clone())
	}

	#[getter]
	fn request(&self) -> Option<RequestHead> {
		self.request.as_ref().map(request_head)
	}

	fn done(&self) -> PyResult<()> {
		self.reply.send(Ok(()))
	}

	fn fail(&self, exc: &Bound<'_, PyAny>) -> PyResult<()> {
		self.reply.send(Err(to_core_error(exc)))
	}
}

/// A connection asks to receive event `event_name`. Core subscribes it once this event is done.
#[pyclass(frozen, name = "SubscribeEvent", module = "rivetkit._native")]
pub(crate) struct SubscribeEvent {
	conn: ConnHandle,
	#[pyo3(get)]
	event_name: String,
	reply: OnceReply<()>,
}

#[pymethods]
impl SubscribeEvent {
	#[classattr]
	fn kind() -> &'static str {
		"subscribe"
	}

	#[getter]
	fn conn(&self) -> Conn {
		Conn::from(self.conn.clone())
	}

	fn done(&self) -> PyResult<()> {
		self.reply.send(Ok(()))
	}

	fn fail(&self, exc: &Bound<'_, PyAny>) -> PyResult<()> {
		self.reply.send(Err(to_core_error(exc)))
	}
}

/// A connection closed, or core closes it at shutdown. Until `done()`, or until Python drops
/// the event, core counts it as disconnect work: the actor does not go to sleep, and shutdown
/// waits for it.
#[pyclass(frozen, name = "DisconnectEvent", module = "rivetkit._native")]
pub(crate) struct DisconnectEvent {
	ctx: CoreActorContext,
	conn: ConnHandle,
	/// Core closed the connection because the actor is going to sleep or being destroyed.
	#[pyo3(get)]
	at_shutdown: bool,
	/// Core's close reason, such as `actor.destroyed`, or None.
	#[pyo3(get)]
	reason: Option<&'static str>,
	/// Core's reply for a disconnect at shutdown. `ConnectionClosed` has none.
	reply: OnceReply<()>,
	work: WorkRegion,
}

impl DisconnectEvent {
	fn new(
		ctx: &CoreActorContext,
		conn: ConnHandle,
		reason: Option<&'static str>,
		reply: Option<Reply<()>>,
	) -> Self {
		Self {
			ctx: ctx.clone(),
			conn,
			at_shutdown: reply.is_some(),
			reason,
			reply: OnceReply::new(reply),
			work: WorkRegion::begin(ctx, ActorWorkKind::DisconnectCallback),
		}
	}
}

#[pymethods]
impl DisconnectEvent {
	#[classattr]
	fn kind() -> &'static str {
		"disconnect"
	}

	#[getter]
	fn conn(&self) -> Conn {
		Conn::from(self.conn.clone())
	}

	/// Closes the transport of a connection core closes at shutdown, with core's reason. Does
	/// nothing for a connection that closed by itself.
	fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let close = self
			.at_shutdown
			.then(|| (self.ctx.clone(), self.conn.id().to_owned(), self.reason));
		runtime::future_into_py(py, async move {
			match close {
				Some((ctx, conn_id, reason)) => ctx
					.disconnect_conn_with_reason(conn_id, reason)
					.await
					.map_err(to_py_err),
				None => Ok(()),
			}
		})
	}

	/// Ends the event. Later calls do nothing.
	fn done(&self) {
		self.reply.send_if_pending(Ok(()));
		self.work.release();
	}
}
