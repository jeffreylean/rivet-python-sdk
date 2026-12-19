//! Python work that core waits for: an awaitable runs as a task on the registry's event loop,
//! and the Rust future that waits for it cancels the task when core drops the future. Core drops
//! the future of work it aborts, such as an actor's run at the shutdown deadline, and the Python
//! work must not outlive it.

use std::future::Future;
use std::mem;
use std::sync::{Arc, Mutex, PoisonError};

use pyo3::exceptions::asyncio::CancelledError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3_async_runtimes::TaskLocals;
use tokio::sync::oneshot;

/// Where the task is in its life, as the waiting future and the event loop both see it.
enum TaskState {
	/// The event loop has not created the task yet.
	Pending,
	Running(Py<PyAny>),
	/// The task ended, or the waiting future was dropped: nothing is left to cancel.
	Over,
}

/// Runs `awaitable` as a task on the event loop of `locals`, in its context, and returns a
/// future of the task's result. Dropping that future before the task ends cancels the task.
pub(crate) fn run_task(
	locals: &TaskLocals,
	awaitable: Bound<'_, PyAny>,
) -> PyResult<impl Future<Output = PyResult<Py<PyAny>>> + Send + use<>> {
	let py = awaitable.py();
	let (result, received) = oneshot::channel();
	let state = Arc::new(Mutex::new(TaskState::Pending));
	let event_loop = locals.event_loop(py);
	let start = StartTask {
		awaitable: Some(awaitable.unbind()),
		result: Some(result),
		state: state.clone(),
	};
	let kwargs = PyDict::new(py);
	kwargs.set_item("context", locals.context(py))?;
	event_loop.call_method("call_soon_threadsafe", (start,), Some(&kwargs))?;
	let mut cancel = CancelOnDrop {
		state,
		event_loop: event_loop.unbind(),
	};
	Ok(async move {
		let result = received.await;
		cancel.disarm();
		// The event loop closed before it ran `StartTask`, which dropped the sender.
		result.unwrap_or_else(|_| Err(CancelledError::new_err("the event loop closed")))
	})
}

/// Creates the task on the event loop's thread, unless the waiting future was dropped first.
#[pyclass]
struct StartTask {
	awaitable: Option<Py<PyAny>>,
	result: Option<oneshot::Sender<PyResult<Py<PyAny>>>>,
	state: Arc<Mutex<TaskState>>,
}

#[pymethods]
impl StartTask {
	fn __call__(&mut self, py: Python<'_>) -> PyResult<()> {
		let (Some(awaitable), Some(result)) = (self.awaitable.take(), self.result.take()) else {
			return Ok(());
		};
		if matches!(*lock(&self.state), TaskState::Over) {
			// A coroutine that never runs is closed, so Python does not warn that it was never
			// awaited.
			let awaitable = awaitable.bind(py);
			if awaitable.hasattr("close")? {
				awaitable.call_method0("close")?;
			}
			return Ok(());
		}
		// The lock is not held here: an eager task factory runs the coroutine's first step inside
		// `ensure_future`.
		let task = py
			.import("asyncio")?
			.call_method1("ensure_future", (awaitable,))?;
		task.call_method1("add_done_callback", (TaskDone(Some(result)),))?;
		let mut state = lock(&self.state);
		if matches!(*state, TaskState::Over) {
			// The waiting future was dropped while the task was being created.
			drop(state);
			task.call_method0("cancel")?;
		} else {
			*state = TaskState::Running(task.unbind());
		}
		Ok(())
	}
}

/// Sends the result of the task, or the exception it raised, to the waiting future.
#[pyclass]
struct TaskDone(Option<oneshot::Sender<PyResult<Py<PyAny>>>>);

#[pymethods]
impl TaskDone {
	fn __call__(&mut self, task: &Bound<'_, PyAny>) {
		if let Some(result) = self.0.take() {
			let _ = result.send(task.call_method0("result").map(Bound::unbind));
		}
	}
}

struct CancelOnDrop {
	state: Arc<Mutex<TaskState>>,
	event_loop: Py<PyAny>,
}

impl CancelOnDrop {
	/// The task ended, so a drop has nothing to cancel.
	fn disarm(&mut self) {
		*lock(&self.state) = TaskState::Over;
	}
}

impl Drop for CancelOnDrop {
	fn drop(&mut self) {
		let TaskState::Running(task) = mem::replace(&mut *lock(&self.state), TaskState::Over)
		else {
			return;
		};
		// The task belongs to the event loop's thread, so the loop cancels it. A loop that closed
		// already ran it to its end, and an interpreter that is exiting has no task left.
		Python::try_attach(|py| {
			let cancel = task.bind(py).getattr("cancel")?;
			self.event_loop
				.bind(py)
				.call_method1("call_soon_threadsafe", (cancel,))
				.map(drop)
		});
	}
}

fn lock(state: &Mutex<TaskState>) -> std::sync::MutexGuard<'_, TaskState> {
	state.lock().unwrap_or_else(PoisonError::into_inner)
}
