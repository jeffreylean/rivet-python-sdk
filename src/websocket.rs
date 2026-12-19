//! Plain WebSockets: the event that hands one to `on_websocket`, and the socket itself.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};
use rivetkit_core::{ConnHandle, Reply, Request, WebSocket as CoreWebSocket, WsMessage};
use tokio::sync::{Mutex as AsyncMutex, mpsc};

use crate::conn::Conn;
use crate::error::to_core_error;
use crate::http::headers;
use crate::reply::OnceReply;
use crate::runtime;

/// A close code and reason.
type CloseRecord = (u16, String);

/// A socket opened for `on_websocket`, or one of a hibernated connection reopened at wake.
/// Answer with `done()` once the handler is ready to read, or `fail(exc)` to close it.
#[pyclass(frozen, name = "WebSocketEvent", module = "rivetkit._native")]
pub(crate) struct WebSocketEvent {
	conn: ConnHandle,
	request: Box<Request>,
	socket: WebSocket,
	reply: OnceReply<()>,
}

impl WebSocketEvent {
	pub(crate) fn new(
		conn: ConnHandle,
		ws: CoreWebSocket,
		request: Option<Request>,
		reply: Reply<()>,
	) -> Self {
		Self {
			conn,
			request: Box::new(request.unwrap_or_default()),
			socket: WebSocket::new(ws),
			reply: OnceReply::new(Some(reply)),
		}
	}
}

#[pymethods]
impl WebSocketEvent {
	#[classattr]
	fn kind() -> &'static str {
		"websocket"
	}

	#[getter]
	fn conn(&self) -> Conn {
		Conn::from(self.conn.clone())
	}

	#[getter]
	fn method(&self) -> &str {
		self.request.method().as_str()
	}

	/// The gateway path, which starts with `/websocket`, and the query.
	#[getter]
	fn url(&self) -> String {
		self.request.uri().to_string()
	}

	#[getter]
	fn headers(&self) -> HashMap<String, String> {
		headers(&self.request)
	}

	#[getter]
	fn socket(&self) -> WebSocket {
		self.socket.clone()
	}

	fn done(&self) -> PyResult<()> {
		self.reply.send(Ok(()))
	}

	fn fail(&self, exc: &Bound<'_, PyAny>) -> PyResult<()> {
		self.reply.send(Err(to_core_error(exc)))
	}
}

/// One plain WebSocket. Messages and the close wait in the socket's own channel until Python
/// reads them.
#[pyclass(frozen, name = "WebSocket", module = "rivetkit._native")]
#[derive(Clone)]
pub(crate) struct WebSocket(Arc<Socket>);

struct Socket {
	ws: CoreWebSocket,
	closes: Closes,
	reader: AsyncMutex<Reader>,
}

struct Reader {
	incoming: mpsc::UnboundedReceiver<Incoming>,
	/// The close was read, so every later read gives it again.
	ended: bool,
}

enum Incoming {
	Message(WsMessage),
	Closed,
}

/// The first close of the socket, by either side, and the channel it ends. Later closes change
/// nothing. Core's callbacks hold this, not the socket, so they keep no cycle alive.
#[derive(Clone)]
struct Closes {
	first: Arc<Mutex<Option<CloseRecord>>>,
	incoming: mpsc::UnboundedSender<Incoming>,
}

impl Closes {
	/// Records the close unless the socket closed already. Returns whether it had not.
	fn record(&self, code: u16, reason: String) -> bool {
		let mut first = self.first.lock().unwrap_or_else(PoisonError::into_inner);
		if first.is_some() {
			return false;
		}
		*first = Some((code, reason));
		let _ = self.incoming.send(Incoming::Closed);
		true
	}

	fn first(&self) -> Option<CloseRecord> {
		self.first
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.clone()
	}
}

type CloseEventFuture = Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>;

impl WebSocket {
	fn send(&self, message: WsMessage) -> Option<CloseRecord> {
		let first = self.0.closes.first();
		if first.is_none() {
			self.0.ws.send(message);
		}
		first
	}

	/// Takes over core's socket: from now on its messages and its close go to this socket's
	/// channel. Core drops a message that arrives while no callback is set, so this runs
	/// before the open is answered.
	fn new(ws: CoreWebSocket) -> Self {
		let (incoming, reader) = mpsc::unbounded_channel();
		let closes = Closes {
			first: Arc::default(),
			incoming,
		};
		let messages = closes.incoming.clone();
		ws.configure_message_event_callback(Some(Arc::new(move |message, _index| {
			let _ = messages.send(Incoming::Message(message));
			Ok(())
		})));
		let closed = closes.clone();
		ws.configure_close_event_callback(Some(Arc::new(
			move |code, reason, _clean| -> CloseEventFuture {
				closed.record(code, reason);
				Box::pin(async { Ok(()) })
			},
		)));
		Self(Arc::new(Socket {
			ws,
			closes,
			reader: AsyncMutex::new(Reader {
				incoming: reader,
				ended: false,
			}),
		}))
	}
}

#[pymethods]
impl WebSocket {
	/// Resolves to the next message, `str` or `bytes`, or to `(code, reason)` once the socket
	/// closed: the first close, by either side, again on every later call.
	fn recv<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let socket = self.0.clone();
		runtime::future_into_py(py, async move {
			let mut reader = socket.reader.lock().await;
			if !reader.ended {
				match reader.incoming.recv().await {
					Some(Incoming::Message(message)) => return Ok(Received::Message(message)),
					Some(Incoming::Closed) | None => reader.ended = true,
				}
			}
			// 1006 is the close of a socket that ended without a close frame.
			let close = socket.closes.first().unwrap_or((1006, String::new()));
			Ok(Received::Closed(close))
		})
	}

	/// Sends a text message. Once the socket closed, sends nothing and returns the first close.
	fn send_text(&self, text: String) -> Option<CloseRecord> {
		self.send(WsMessage::Text(text))
	}

	/// Sends a binary message. Once the socket closed, sends nothing and returns the first
	/// close.
	fn send_binary(&self, data: &[u8]) -> Option<CloseRecord> {
		self.send(WsMessage::Binary(data.to_vec()))
	}

	/// Closes the socket with `code` and `reason`, and ends `recv` even when no close comes
	/// back. Does nothing once the socket closed.
	fn close<'py>(
		&self,
		py: Python<'py>,
		code: u16,
		reason: String,
	) -> PyResult<Bound<'py, PyAny>> {
		let socket = self.0.clone();
		let first = socket.closes.record(code, reason.clone());
		runtime::future_into_py(py, async move {
			if first {
				socket.ws.close(Some(code), Some(reason)).await;
			}
			Ok(())
		})
	}
}

enum Received {
	Message(WsMessage),
	Closed(CloseRecord),
}

impl<'py> IntoPyObject<'py> for Received {
	type Target = PyAny;
	type Output = Bound<'py, PyAny>;
	type Error = PyErr;

	fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
		Ok(match self {
			Received::Message(WsMessage::Text(text)) => PyString::new(py, &text).into_any(),
			Received::Message(WsMessage::Binary(data)) => PyBytes::new(py, &data).into_any(),
			Received::Closed(close) => close.into_pyobject(py)?.into_any(),
		})
	}
}
