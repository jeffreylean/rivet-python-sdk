//! Plain HTTP: the request event `on_request` answers, the reader of its body, and the writer of
//! a streamed response body.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rivetkit_core::{
	ActorContext as CoreActorContext, ActorHttpResponse, HTTP_BODY_MAX_CHUNK_SIZE,
	HTTP_BODY_STREAM_CHANNEL_CAPACITY, HttpRequestBodyStream, Reply, Request, Response,
	ResponseChunk, StreamingResponse,
};
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;

use crate::actor::ActorContext;
use crate::conn::Conn;
use crate::error::{client_disconnect, to_core_error, to_py_err};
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
	/// The request without its body, which `body` holds.
	request: Box<Request>,
	body: Arc<RequestBody>,
	reply: OnceReply<ActorHttpResponse>,
}

impl RequestEvent {
	pub(crate) fn new(
		ctx: CoreActorContext,
		mut request: Request,
		reply: Reply<ActorHttpResponse>,
	) -> Self {
		let body = RequestBody::new(&mut request);
		Self {
			ctx,
			request: Box::new(request),
			body: Arc::new(body),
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

	/// Resolves to the next chunk of the body as the client sends it, or None once it ended.
	/// Raises `ClientDisconnect` when it ends early, and `RuntimeError` once `close_body` ran.
	fn read_body<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
		let body = self.body.clone();
		runtime::future_into_py(py, async move {
			match body.read().await {
				Ok(chunk) => Ok(chunk.map(BodyChunk)),
				Err(error) => Err(error.into()),
			}
		})
	}

	/// Ends the upload: the client is told to stop sending what was not read.
	fn close_body(&self) {
		self.body.close();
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

/// The body of a plain request: the bytes that came with the request's start, then the rest as
/// the client sends it. Core streams the body because the factory asks it to, as the Node
/// binding's does; dropping the stream tells the client to stop sending.
struct RequestBody {
	/// Taken by the first read.
	initial: std::sync::Mutex<Option<Vec<u8>>>,
	/// None once the body ended or was closed.
	rest: Mutex<Option<HttpRequestBodyStream>>,
	/// The request's token: the client went away, the actor started to shut down, or the
	/// request finished.
	aborted: CancellationToken,
	closed: CancellationToken,
}

/// Why a read of the body gave no chunk.
#[derive(Debug, PartialEq)]
enum BodyError {
	/// `close` ran: `on_request` returned.
	Closed,
	/// The body ended before it was complete.
	Disconnected(String),
}

impl From<BodyError> for PyErr {
	fn from(error: BodyError) -> Self {
		match error {
			BodyError::Closed => PyRuntimeError::new_err(
				"the request body ends when on_request returns, so it cannot be read after",
			),
			BodyError::Disconnected(message) => client_disconnect(message),
		}
	}
}

impl RequestBody {
	/// Takes the body out of `request`.
	fn new(request: &mut Request) -> Self {
		Self {
			initial: std::sync::Mutex::new(Some(std::mem::take(request.body_mut()))),
			rest: Mutex::new(request.take_body_stream()),
			aborted: request.cancellation_token(),
			closed: CancellationToken::new(),
		}
	}

	/// The next chunk, or None once the body ended. A chunk that already arrived wins over the
	/// request's abort, so a body the client finished sending is read whole.
	async fn read(&self) -> Result<Option<Vec<u8>>, BodyError> {
		if self.closed.is_cancelled() {
			return Err(BodyError::Closed);
		}
		let initial = self
			.initial
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.take();
		if let Some(initial) = initial.filter(|initial| !initial.is_empty()) {
			return Ok(Some(initial));
		}
		let mut rest = self.rest.lock().await;
		let Some(stream) = rest.as_mut() else {
			return if self.closed.is_cancelled() {
				Err(BodyError::Closed)
			} else {
				Ok(None)
			};
		};
		let next = tokio::select! {
			biased;
			() = self.closed.cancelled() => Err(BodyError::Closed),
			chunk = stream.recv() => chunk.map_err(|error| {
				BodyError::Disconnected(format!("the request body was aborted: {error}"))
			}),
			() = self.aborted.cancelled() => Err(BodyError::Disconnected(
				"the request was aborted before its body ended: the client went away or the \
				 actor is stopping"
					.to_owned(),
			)),
		};
		if !matches!(next, Ok(Some(_))) {
			*rest = None;
		}
		next
	}

	/// Ends the upload. A read in flight holds the stream, and drops it as it sees the close.
	fn close(&self) {
		self.closed.cancel();
		if let Ok(mut rest) = self.rest.try_lock() {
			rest.take();
		}
	}
}

/// A chunk of a request body, which Python gets as `bytes`.
struct BodyChunk(Vec<u8>);

impl<'py> IntoPyObject<'py> for BodyChunk {
	type Target = PyBytes;
	type Output = Bound<'py, PyBytes>;
	type Error = PyErr;

	fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
		Ok(PyBytes::new(py, &self.0))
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

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use rivetkit_core::{HttpRequestBodyQueue, HttpRequestBodyStream, Request};

	use super::*;

	/// A request whose start carried `initial`, with the rest of its body arriving on the
	/// returned queue.
	fn streamed(initial: &[u8]) -> (RequestBody, Arc<HttpRequestBodyQueue>) {
		let queue = HttpRequestBodyQueue::new();
		let stream = HttpRequestBodyStream::new(queue.clone());
		let mut request = Request::from_parts_with_stream(
			"POST",
			"/",
			HashMap::new(),
			initial.to_vec(),
			Some(stream),
		)
		.unwrap();
		let body = RequestBody::new(&mut request);
		assert!(request.body().is_empty() && !request.has_body_stream());
		(body, queue)
	}

	fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
		tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.unwrap()
			.block_on(future)
	}

	#[test]
	fn the_start_bytes_come_first_then_each_chunk_then_the_end() {
		let (body, queue) = streamed(b"head");
		queue.push(b"middle");
		queue.finish();
		block_on(async {
			assert_eq!(body.read().await, Ok(Some(b"head".to_vec())));
			assert_eq!(body.read().await, Ok(Some(b"middle".to_vec())));
			assert_eq!(body.read().await, Ok(None));
			assert_eq!(body.read().await, Ok(None));
		});
	}

	#[test]
	fn a_body_aborted_by_the_gateway_disconnects_the_reader() {
		let (body, queue) = streamed(b"");
		queue.abort(rivet_envoy_client::config::HttpRequestBodyError {
			reason: rivet_envoy_protocol::HttpStreamAbortReason {
				kind: rivet_envoy_protocol::HttpStreamAbortReasonKind::Cancelled,
				detail: None,
			},
		});
		let read = block_on(body.read());
		assert!(
			matches!(read, Err(BodyError::Disconnected(message)) if message.contains("Cancelled"))
		);
	}

	#[test]
	fn an_aborted_request_disconnects_a_waiting_reader_after_the_chunks_that_arrived() {
		let (body, queue) = streamed(b"");
		queue.push(b"arrived");
		body.aborted.cancel();
		block_on(async {
			assert_eq!(body.read().await, Ok(Some(b"arrived".to_vec())));
			assert!(matches!(body.read().await, Err(BodyError::Disconnected(_))));
		});
	}

	#[test]
	fn a_closed_body_refuses_reads_even_with_chunks_waiting() {
		let (body, queue) = streamed(b"head");
		queue.push(b"unread");
		body.close();
		assert_eq!(block_on(body.read()), Err(BodyError::Closed));
		// Dropping the stream told the queue its reader left.
		assert!(!queue.push(b"more"));
	}

	#[test]
	fn closing_wakes_a_reader_that_waits_for_a_chunk() {
		let (body, _queue) = streamed(b"");
		let body = Arc::new(body);
		block_on(async {
			let reader = tokio::spawn({
				let body = body.clone();
				async move { body.read().await }
			});
			tokio::task::yield_now().await;
			body.close();
			assert_eq!(reader.await.unwrap(), Err(BodyError::Closed));
		});
	}
}
