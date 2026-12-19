//! The Tokio runtime that runs every native call. The module owns it so an `atexit` hook can
//! stop it while Python still runs: before Python 3.14, a runtime thread that takes the GIL
//! once the interpreter finalizes is ended mid-call, and on glibc that unwinds its Rust frames
//! without the GIL.

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;
use pyo3_async_runtimes::generic::{self, ContextExt, JoinError, Runtime as GenericRuntime};
use tokio::runtime::{Builder, EnterGuard, Handle, Runtime};
use tokio::task::JoinHandle;

/// How long the exit hook waits for calls still in flight.
const EXIT_WAIT: Duration = Duration::from_secs(5);

/// The runtime's life: built at first use, shut down once before Python finalizes. There is
/// one, in a static, so the size of `Running` costs nothing.
#[allow(clippy::large_enum_variant)]
enum Life {
	Unbuilt,
	Running(Runtime),
	ShutDown,
}

static LIFE: Mutex<Life> = Mutex::new(Life::Unbuilt);

/// Set when the runtime is built and kept after the shutdown, so a spawn from a task that is
/// being stopped gets a cancelled task.
static HANDLE: OnceLock<Handle> = OnceLock::new();

tokio::task_local! {
	static TASK_LOCALS: TaskLocals;
}

/// Implements pyo3-async-runtimes' runtime traits on the module's runtime.
struct Tokio;

/// A task that panicked or was cancelled.
struct TaskFailed(tokio::task::JoinError);

impl JoinError for TaskFailed {
	fn is_panic(&self) -> bool {
		self.0.is_panic()
	}

	fn into_panic(self) -> Box<dyn Any + Send + 'static> {
		self.0.into_panic()
	}
}

type Joined = Pin<Box<dyn Future<Output = Result<(), TaskFailed>> + Send>>;

fn joined(task: JoinHandle<()>) -> Joined {
	Box::pin(async move { task.await.map_err(TaskFailed) })
}

/// The runtime's handle once it is built. The trait functions below take it from here alone:
/// they run on runtime threads during the shutdown too, so they never lock `LIFE`.
fn handle() -> &'static Handle {
	HANDLE
		.get()
		.expect("future_into_py builds the runtime before a task spawns")
}

impl GenericRuntime for Tokio {
	type JoinError = TaskFailed;
	type JoinHandle = Joined;

	fn spawn<F>(fut: F) -> Joined
	where
		F: Future<Output = ()> + Send + 'static,
	{
		joined(handle().spawn(fut))
	}

	fn spawn_blocking<F>(f: F) -> Joined
	where
		F: FnOnce() + Send + 'static,
	{
		joined(handle().spawn_blocking(f))
	}
}

impl ContextExt for Tokio {
	fn scope<F, R>(locals: TaskLocals, fut: F) -> Pin<Box<dyn Future<Output = R> + Send>>
	where
		F: Future<Output = R> + Send + 'static,
	{
		Box::pin(TASK_LOCALS.scope(locals, fut))
	}

	fn get_task_locals() -> Option<TaskLocals> {
		TASK_LOCALS.try_with(TaskLocals::clone).ok()
	}
}

/// The runtime's handle. Builds the runtime at first use and raises once it shut down.
fn running() -> PyResult<&'static Handle> {
	let mut life = LIFE.lock().unwrap();
	match *life {
		Life::Running(_) => Ok(handle()),
		Life::Unbuilt => {
			let runtime = Builder::new_multi_thread().enable_all().build()?;
			let handle = HANDLE.get_or_init(|| runtime.handle().clone());
			*life = Life::Running(runtime);
			Ok(handle)
		}
		Life::ShutDown => Err(PyRuntimeError::new_err(
			"rivetkit stopped its native runtime because the process is exiting",
		)),
	}
}

/// Runs `fut` on the runtime and returns a Python awaitable of its result.
pub(crate) fn future_into_py<'py, F, T>(py: Python<'py>, fut: F) -> PyResult<Bound<'py, PyAny>>
where
	F: Future<Output = PyResult<T>> + Send + 'static,
	T: for<'a> IntoPyObject<'a> + Send + 'static,
{
	running()?;
	generic::future_into_py::<Tokio, F, T>(py, fut)
}

/// Enters the runtime's context, for synchronous calls into core that spawn work.
pub(crate) fn enter() -> PyResult<EnterGuard<'static>> {
	Ok(running()?.enter())
}

/// Stops the runtime and waits for calls still in flight. `atexit` runs it before the
/// interpreter starts to finalize, so threads that need the GIL to finish can still take it.
#[pyfunction]
fn shut_down_runtime(py: Python<'_>) {
	let life = std::mem::replace(&mut *LIFE.lock().unwrap(), Life::ShutDown);
	if let Life::Running(runtime) = life {
		py.detach(|| runtime.shutdown_timeout(EXIT_WAIT));
	}
}

pub(crate) fn register_exit_hook(module: &Bound<'_, PyModule>) -> PyResult<()> {
	let hook = wrap_pyfunction!(shut_down_runtime, module)?;
	module
		.py()
		.import("atexit")?
		.call_method1("register", (hook,))?;
	Ok(())
}
