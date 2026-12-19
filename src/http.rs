//! Plain HTTP: the request event `on_request` answers, and the writer of a streamed body.

use std::collections::HashMap;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rivetkit_core::{
	ActorContext as CoreActorContext, ActorHttpResponse, HTTP_BODY_MAX_CHUNK_SIZE,
	HTTP_BODY_STREAM_CHANNEL_CAPACITY, Reply, Request, Response, ResponseChunk, StreamingResponse,
};
use tokio::sync::{Mutex, mpsc};

use crate::actor::ActorContext;
use crate::conn::Conn;
use crate::error::{to_core_error, to_py_err};
use crate::reply::OnceReply;
use crate::runtime;

/// A request's headers as Python reads them: lowercase names, one value each.
pub(crate) fn headers(request: &Request) -> HashMap<String, String> {
	request
		.headers()
		.iter()
		.map(|(name, value)| {
			let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
			(name.to_string(), value)
		})
		.collect()
}

/// A plain HTTP request. Core creates no connection for it; `connect` opens one.
#[pyclass(frozen, name = "RequestEvent", module = "rivetkit._native")]
pub(crate) struct RequestEvent {
	/// The actor's handle bound to the invocation core runs the request as.
	ctx: CoreActorContext,
	request: Box<Request>,
	reply: OnceReply<ActorHttpResponse>,
}

impl RequestEvent {
	pub(crate) fn new(
		ctx: CoreActorContext,
		request: Request,
		reply: Reply<ActorHttpResponse>,
	) -> Self {
		Self {
			ctx,
			request: Box::new(request),
			reply: OnceReply::new(Some(reply)),
		}
	}
}

#[pymethods]
impl RequestEvent {
	#[classattr]
	fn kind() -> &'static str {
		"request"
	}

	/// The actor's handle bound to the request's invocation, as `ActionEvent.ctx` is.
	#[getter]
	fn ctx(&self) -> ActorContext {
		ActorContext::from(self.ctx.clone())
	}

	#[getter]
	fn method(&self) -> &str {
		self.request.method().as_str()
	}

	/// The path after `/request` and the query.
	#[getter]
	fn url(&self) -> String {
		self.request.uri().to_string()
	}

	#[getter]
	fn headers(&self) -> HashMap<String, String> {
		headers(&self.request)
	}

	/// The whole body: core buffers it before the event.
	#[getter]
	fn body<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
		PyBytes::new(py, self.request.body())
	}

	/// True once the client went away, the actor started to shut down, or the request finished.
	#[getter]
	fn aborted(&self) -> bool {
		self.request.cancellation_token().is_cancelled()
	}

	fn wait_aborted<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let token = self.request.cancellation_token();
		runtime::future_into_py(py, async move {
			token.cancelled().await;
			Ok(())
		})
	}

	/// Opens a connection for the request with CBOR `params`. Core sends the preflight and the
	/// open as events of their own, so this resolves only while Python keeps receiving events.
	fn connect<'py>(&self, py: Python<'py>, params: &[u8]) -> PyResult<Bound<'py, PyAny>> {
		let ctx = self.ctx.clone();
		let request = Request::clone(&self.request);
		let params = params.to_vec();
		runtime::future_into_py(py, async move {
			ctx.connect_conn_with_request(params, Some(request), async { Ok(Vec::new()) })
				.await
				.map(Conn::from)
				.map_err(to_py_err)
		})
	}

	/// Answers with a buffered response. Raises for a status or header core cannot send.
	fn reply(&self, status: u16, headers: HashMap<String, String>, body: &[u8]) -> PyResult<()> {
		let response = Response::from_parts(status, headers, body.to_vec()).map_err(to_py_err)?;
		self.reply.send(Ok(ActorHttpResponse::Buffered(response)))
	}

	/// Answers with the status and headers now and returns the writer of the body.
	fn reply_stream(
		&self,
		status: u16,
		headers: HashMap<String, String>,
	) -> PyResult<ResponseWriter> {
		let (tx, rx) = mpsc::channel(HTTP_BODY_STREAM_CHANNEL_CAPACITY);
		let response = StreamingResponse::from_parts(status, headers, rx).map_err(to_py_err)?;
		self.reply.send(Ok(ActorHttpResponse::Stream(response)))?;
		Ok(ResponseWriter {
			tx: Arc::new(Mutex::new(Some(tx.clone()))),
			closed: tx,
		})
	}

	/// Fails the request with `exc` unless it was answered: a request whose response already
	/// started has no other way to report the failure.
	fn fail(&self, exc: &Bound<'_, PyAny>) {
		self.reply.send_if_pending(Err(to_core_error(exc)));
	}
}

/// The body of a streamed response, sent in chunks core forwards to the client.
#[pyclass(frozen, name = "ResponseWriter", module = "rivetkit._native")]
pub(crate) struct ResponseWriter {
	/// None once the body ended or failed.
	tx: Arc<Mutex<Option<mpsc::Sender<ResponseChunk>>>>,
	/// A sender kept to learn when core dropped the receiver: the client left.
	closed: mpsc::Sender<ResponseChunk>,
}

#[pymethods]
impl ResponseWriter {
	/// Sends `chunk` in pieces core accepts, waiting while the client is behind. Resolves to
	/// False once the client left.
	fn write<'py>(&self, py: Python<'py>, chunk: &[u8]) -> PyResult<Bound<'py, PyAny>> {
		let tx = self.tx.clone();
		let chunk = chunk.to_vec();
		runtime::future_into_py(py, async move {
			let tx = tx.lock().await;
			let Some(tx) = tx.as_ref() else {
				return Ok(false);
			};
			for data in chunk.chunks(HTTP_BODY_MAX_CHUNK_SIZE) {
				let piece = ResponseChunk::Data {
					data: data.to_vec(),
					finish: false,
				};
				if tx.send(piece).await.is_err() {
					return Ok(false);
				}
			}
			Ok(true)
		})
	}

	fn end<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		self.finish(
			py,
			ResponseChunk::Data {
				data: Vec::new(),
				finish: true,
			},
		)
	}

	fn error<'py>(&self, py: Python<'py>, message: String) -> PyResult<Bound<'py, PyAny>> {
		self.finish(py, ResponseChunk::Error(message))
	}

	/// Resolves once the client left.
	fn wait_closed<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let closed = self.closed.clone();
		runtime::future_into_py(py, async move {
			closed.closed().await;
			Ok(())
		})
	}
}

impl ResponseWriter {
	/// Sends the last chunk. A client that left needs none, so a failed send is no error.
	fn finish<'py>(&self, py: Python<'py>, last: ResponseChunk) -> PyResult<Bound<'py, PyAny>> {
		let tx = self.tx.clone();
		runtime::future_into_py(py, async move {
			if let Some(tx) = tx.lock().await.take() {
				let _ = tx.send(last).await;
			}
			Ok(())
		})
	}
}
