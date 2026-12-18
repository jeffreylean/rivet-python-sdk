use std::sync::{Mutex, PoisonError};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use rivetkit_core::Reply;

/// A core reply that Python may use once. A second use raises `RuntimeError`.
pub(crate) struct OnceReply<T>(Mutex<Option<Reply<T>>>);

impl<T> OnceReply<T> {
	pub(crate) fn new(reply: Option<Reply<T>>) -> Self {
		Self(Mutex::new(reply))
	}

	pub(crate) fn send(&self, result: anyhow::Result<T>) -> PyResult<()> {
		let reply = self
			.take()
			.ok_or_else(|| PyRuntimeError::new_err("this reply was already sent"))?;
		reply.send(result);
		Ok(())
	}

	/// Sends `result` unless the reply was already sent.
	pub(crate) fn send_if_pending(&self, result: anyhow::Result<T>) {
		if let Some(reply) = self.take() {
			reply.send(result);
		}
	}

	fn take(&self) -> Option<Reply<T>> {
		self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
	}
}
