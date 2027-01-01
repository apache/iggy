// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::any::TypeId;
use std::cell::Cell;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyRuntimeError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyCFunction, PyDict};
use pyo3_async_runtimes::generic::{self, ContextExt, Runtime};
use pyo3_async_runtimes::tokio::{get_current_locals, get_current_loop, get_runtime, scope};
use pyo3_async_runtimes::{TaskLocals, get_running_loop};
use tokio::task::{JoinError, JoinHandle};

/// How long Python waits at exit for the threads inside the exit gate. A thread holds its pass
/// while it hands a value to Python or runs a consumer callback, so it usually leaves within
/// milliseconds of taking the GIL. The bound keeps a blocked callback from stalling the exit, and
/// Python then finalizes as it would without the gate.
const EXIT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

const INTERPRETER_EXITING: &str = "the Python interpreter is exiting";
const FORKED_CHILD: &str =
    "apache_iggy cannot be used in a forked child process after the parent started the SDK runtime";

/// Process id that initialized the global SDK Tokio runtime (`0` until the first SDK call).
/// Checked before taking any lock so a forked child never blocks on a mutex held at `fork()`.
static RUNTIME_PID: AtomicU32 = AtomicU32::new(0);
static CHECK_BUFFERED_PID: AtomicBool = AtomicBool::new(cfg!(unix));

/// Every thread that Python did not start enters Python through this gate. Python 3.11 to 3.13
/// end such a thread with `pthread_exit` when it takes the GIL after finalization starts, which
/// aborts the process because the unwind crosses Rust frames. Python 3.14 hangs the thread
/// instead. Python runs `atexit` handlers before finalization starts, so an `atexit` handler
/// closes the gate and waits for the threads inside.
static EXIT_GATE: ExitGate = ExitGate::new();

/// Registers the `atexit` handler that closes the exit gate.
pub fn register_exit_gate(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let handler = wrap_pyfunction!(close_exit_gate, module)?;
    let _: Bound<'_, PyAny> = module
        .py()
        .import("atexit")?
        .call_method1("register", (handler,))?;
    let os = module.py().import("os")?;
    if os.hasattr("register_at_fork")? {
        let hooks = PyDict::new(module.py());
        hooks.set_item("before", wrap_pyfunction!(before_fork, module)?)?;
        hooks.set_item("after_in_parent", wrap_pyfunction!(after_fork, module)?)?;
        hooks.set_item("after_in_child", wrap_pyfunction!(after_fork, module)?)?;
        let _: Bound<'_, PyAny> = os.call_method("register_at_fork", (), Some(&hooks))?;
        CHECK_BUFFERED_PID.store(false, Ordering::Release);
    }
    Ok(())
}

#[pyfunction]
fn before_fork() {
    CHECK_BUFFERED_PID.store(true, Ordering::Release);
}

#[pyfunction]
fn after_fork() {
    CHECK_BUFFERED_PID.store(is_forked_child(), Ordering::Release);
}

pub fn ensure_buffered_read() -> PyResult<()> {
    if CHECK_BUFFERED_PID.load(Ordering::Acquire) || !EXIT_GATE.is_open() {
        return start_call();
    }
    Ok(())
}

/// Converts an SDK future to an asyncio future, as `pyo3_async_runtimes::tokio::future_into_py`
/// does, and hands its result to Python through the exit gate. A unit result resolves to `None`.
/// Behind the closed gate the call fails at once.
pub fn future_into_py<F, T>(py: Python<'_>, future: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    start_call()?;
    generic::future_into_py::<GatedTokio, _, _>(py, async move { future.await.map(Resolved) })
}

pub fn send_into_py<F, T>(py: Python<'_>, future: F, background: bool) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    if background {
        ensure_buffered_read()?;
    } else {
        start_call()?;
    }
    if background && let Ok(event_loop) = get_running_loop(py) {
        let mut pending = Box::pin(future);
        let immediate = {
            let _runtime = get_runtime().enter();
            pending
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        };
        if let Poll::Ready(result) = immediate {
            static FINISH: PyOnceLock<Py<PyCFunction>> = PyOnceLock::new();
            let done = event_loop.call_method0(intern!(py, "create_future"))?;
            let (value, failed) = match result {
                Ok(response) if can_finish_inline() => {
                    let _: Bound<'_, PyAny> =
                        done.call_method1(intern!(py, "set_result"), (response,))?;
                    return Ok(done);
                }
                Ok(response) => (response.into_bound_py_any(py)?, false),
                Err(error) => (error.into_bound_py_any(py)?, true),
            };
            let finish = FINISH
                .get_or_try_init(py, || wrap_pyfunction!(finish_send, py).map(Bound::unbind))?;
            let _: Bound<'_, PyAny> = event_loop.call_method1(
                intern!(py, "call_soon"),
                (finish.bind(py), &done, value, failed),
            )?;
            return Ok(done);
        }
        return generic::future_into_py_with_locals::<GatedTokio, _, _>(
            py,
            TaskLocals::new(event_loop),
            pending,
        );
    }
    generic::future_into_py_with_locals::<GatedTokio, _, _>(
        py,
        TaskLocals::new(get_current_loop(py)?),
        future,
    )
}

// A done future never yields. Bound both the work and the time between yields across
// all producers on the loop thread so switching producers cannot starve the loop.
fn can_finish_inline() -> bool {
    const MAX_SENDS: u8 = 128;
    const MAX_TIME: Duration = Duration::from_micros(250);
    thread_local! {
        static BURST: Cell<Option<(Instant, u8)>> = const { Cell::new(None) };
    }
    let now = Instant::now();
    if let Some((start, remaining)) = BURST.get()
        && remaining > 0
        && now.duration_since(start) < MAX_TIME
    {
        BURST.set(Some((start, remaining - 1)));
        return true;
    }
    BURST.set(Some((now, MAX_SENDS - 1)));
    false
}

#[pyfunction]
fn finish_send(future: &Bound<'_, PyAny>, value: &Bound<'_, PyAny>, failed: bool) -> PyResult<()> {
    let py = future.py();
    if !future.call_method0(intern!(py, "done"))?.is_truthy()? {
        let setter = if failed {
            intern!(py, "set_exception")
        } else {
            intern!(py, "set_result")
        };
        let _: Bound<'_, PyAny> = future.call_method1(setter, (value,))?;
    }
    Ok(())
}

pub fn completed_future<T: pyo3::PyClass>(
    py: Python<'_>,
    value: Py<T>,
) -> PyResult<Bound<'_, PyAny>> {
    ensure_open()?;
    let future = get_current_loop(py)?.call_method0(intern!(py, "create_future"))?;
    let _: Bound<'_, PyAny> = future.call_method1(intern!(py, "set_result"), (value,))?;
    Ok(future)
}

/// Runs an SDK future in the coroutine of an `async fn` pymethod, which pyo3 polls on the thread
/// of the asyncio event loop. A poll that completes hands its value to Python in the same call,
/// and a cancel drops the future, so a cancel-safe SDK future loses nothing. Behind the closed
/// exit gate the call fails at once.
///
/// Each poll enters the Tokio runtime, because the SDK spawns tasks and arms timers. The waker of
/// the coroutine takes the GIL, so it runs on the blocking pool instead of the Tokio worker that
/// wakes it, and through the exit gate.
pub async fn on_event_loop<T>(future: impl Future<Output = PyResult<T>>) -> PyResult<T> {
    let mut future = pin!(future);
    poll_fn(|cx| {
        start_call()?;
        let wrapped = Waker::from(Arc::new(BlockingWaker(cx.waker().clone())));
        let _runtime = get_runtime().enter();
        future.as_mut().poll(&mut Context::from_waker(&wrapped))
    })
    .await
}

/// Takes the GIL on a thread that Python did not start, unless the interpreter is exiting.
pub fn attach_unless_exiting<R>(
    f: impl for<'py> FnOnce(Python<'py>) -> PyResult<R>,
) -> PyResult<R> {
    if is_forked_child() {
        return Err(PyRuntimeError::new_err(FORKED_CHILD));
    }
    EXIT_GATE
        .run(|| Python::attach(f))
        .unwrap_or_else(|| Err(PyRuntimeError::new_err(INTERPRETER_EXITING)))
}

/// Polls a future that can take the GIL on a thread that Python did not start, inside the exit
/// gate. The future of `into_future` does so when Python drops its awaitable unfinished. A poll
/// behind the closed gate fails the future instead.
pub async fn gated<T>(future: impl Future<Output = PyResult<T>>) -> PyResult<T> {
    let mut future = pin!(future);
    poll_fn(|cx| {
        if is_forked_child() {
            return Poll::Ready(Err(PyRuntimeError::new_err(FORKED_CHILD)));
        }
        EXIT_GATE
            .run(|| future.as_mut().poll(cx))
            .unwrap_or_else(|| Poll::Ready(Err(PyRuntimeError::new_err(INTERPRETER_EXITING))))
    })
    .await
}

/// Whether the exit gate is closed, so that no thread of the SDK can call into Python.
pub fn exit_gate_closed() -> bool {
    is_forked_child() || !EXIT_GATE.is_open()
}

/// Admits a call that a Python thread starts. The result of a call behind the closed gate would
/// never reach Python, so its awaitable would never complete.
pub fn ensure_open() -> PyResult<()> {
    start_call()
}

/// Spawns `future` on the SDK Tokio runtime when running in the process that created it.
pub fn spawn_if_same_process<F>(future: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    if !is_forked_child() {
        drop(get_runtime().spawn(future));
    }
}

/// Returns whether this process forked after another process already started the SDK runtime.
pub fn is_forked_child() -> bool {
    let owner = RUNTIME_PID.load(Ordering::Acquire);
    owner != 0 && owner != std::process::id()
}

/// Records the runtime-owning PID on the first call and rejects forked children before any lock.
fn ensure_same_process() -> PyResult<()> {
    let current = std::process::id();
    let owner = RUNTIME_PID.load(Ordering::Acquire);
    if owner == current || (owner == 0 && claim_runtime(&RUNTIME_PID, current)) {
        return Ok(());
    }
    Err(PyRuntimeError::new_err(FORKED_CHILD))
}

fn claim_runtime(pid: &AtomicU32, current: u32) -> bool {
    match pid.compare_exchange(0, current, Ordering::AcqRel, Ordering::Acquire) {
        Ok(_) => true,
        Err(owner) => owner == current,
    }
}

/// Admits a call that a Python thread starts. Once the exit gate closes or after a fork, every
/// call fails at once rather than hanging or re-entering Python during finalization.
fn start_call() -> PyResult<()> {
    ensure_same_process()?;
    if EXIT_GATE.is_open() {
        Ok(())
    } else {
        Err(PyRuntimeError::new_err(INTERPRETER_EXITING))
    }
}

#[pyfunction]
fn close_exit_gate(py: Python<'_>) {
    // A forked child inherits no SDK threads and may inherit a locked gate mutex.
    if is_forked_child() {
        return;
    }
    // The threads inside wait for the GIL that this thread holds.
    py.detach(|| EXIT_GATE.close(EXIT_DRAIN_TIMEOUT));
}

/// The result of an awaitable. A unit result becomes `None`, as the result of a Python function
/// without a return value, where pyo3 converts `()` to an empty tuple.
struct Resolved<T>(T);

impl<'py, T> IntoPyObject<'py> for Resolved<T>
where
    T: IntoPyObject<'py> + 'static,
{
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        if TypeId::of::<T>() == TypeId::of::<()>() {
            return Ok(py.None().into_bound(py));
        }
        self.0.into_bound_py_any(py)
    }
}

/// The Tokio runtime of `pyo3_async_runtimes::tokio`, handing results to Python through the exit
/// gate.
struct GatedTokio;

impl Runtime for GatedTokio {
    type JoinError = JoinError;
    type JoinHandle = JoinHandle<()>;

    fn spawn<F>(fut: F) -> Self::JoinHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        get_runtime().spawn(fut)
    }

    fn spawn_blocking<F>(f: F) -> Self::JoinHandle
    where
        F: FnOnce() + Send + 'static,
    {
        get_runtime().spawn_blocking(move || {
            let _: Option<()> = EXIT_GATE.run(f);
        })
    }
}

impl ContextExt for GatedTokio {
    fn scope<F, R>(locals: TaskLocals, fut: F) -> Pin<Box<dyn Future<Output = R> + Send>>
    where
        F: Future<Output = R> + Send + 'static,
    {
        // The future of `scope` names `R`, which this signature does not bound by 'static, while
        // the block is 'static through what it captures.
        Box::pin(async move { scope(locals, fut).await })
    }

    fn get_task_locals() -> Option<TaskLocals> {
        // The task-local that `scope` sets is private to pyo3_async_runtimes. Its reader falls
        // back to the running loop, as every caller of this method does on `None`.
        Python::attach(|py| get_current_locals(py).ok())
    }
}

struct BlockingWaker(Waker);

impl Wake for BlockingWaker {
    fn wake(self: Arc<Self>) {
        drop(get_runtime().spawn_blocking(move || EXIT_GATE.run(|| self.0.wake_by_ref())));
    }
}

/// The high bit closes the gate permanently. The lower bits count active threads.
const CLOSED_BIT: usize = 1 << (usize::BITS - 1);

/// Counts the threads inside, so that `close` can wait for them.
///
/// Only the atomic state changes until `close()` sets `CLOSED_BIT`.
struct ExitGate {
    state: AtomicUsize,
    drain_lock: Mutex<()>,
    emptied: Condvar,
}

impl ExitGate {
    const fn new() -> Self {
        Self {
            state: AtomicUsize::new(0),
            drain_lock: Mutex::new(()),
            emptied: Condvar::new(),
        }
    }

    /// Runs `f` inside the gate, or returns `None` if the gate is closed.
    fn run<R>(&self, f: impl FnOnce() -> R) -> Option<R> {
        let _pass = self.enter()?;
        Some(f())
    }

    /// Closes the gate for good and waits until the threads inside leave, at most for `timeout`.
    fn close(&self, timeout: Duration) {
        let guard = self
            .drain_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let _: usize = self.state.fetch_or(CLOSED_BIT, Ordering::AcqRel);
        let _guard = self
            .emptied
            .wait_timeout_while(guard, timeout, |()| {
                (self.state.load(Ordering::Acquire) & !CLOSED_BIT) > 0
            })
            .unwrap_or_else(PoisonError::into_inner);
    }

    fn is_open(&self) -> bool {
        (self.state.load(Ordering::Acquire) & CLOSED_BIT) == 0
    }

    #[cfg(test)]
    fn inside_count(&self) -> usize {
        self.state.load(Ordering::Acquire) & !CLOSED_BIT
    }

    fn enter(&self) -> Option<Pass<'_>> {
        let mut current = self.state.load(Ordering::Acquire);
        loop {
            if (current & CLOSED_BIT) != 0 {
                return None;
            }
            match self.state.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Pass(self)),
                Err(observed) => current = observed,
            }
        }
    }
}

/// Held by a thread inside the gate.
struct Pass<'a>(&'a ExitGate);

impl Drop for Pass<'_> {
    fn drop(&mut self) {
        let prev = self.0.state.fetch_sub(1, Ordering::AcqRel);
        // Only the last thread leaving after `close()` set `CLOSED_BIT` needs to wake `close()`.
        if prev == (CLOSED_BIT | 1) {
            let _guard = self
                .0
                .drain_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            self.0.emptied.notify_all();
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "tests inspect the final state and stop at the first broken assumption"
)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;
    use std::thread;

    use super::*;

    const LONG_WAIT: Duration = Duration::from_secs(10);
    const SHORT_WAIT: Duration = Duration::from_millis(50);

    #[test]
    fn given_concurrent_first_calls_when_another_thread_wins_should_accept_the_same_process() {
        let pid = AtomicU32::new(0);
        assert!(claim_runtime(&pid, 1));
        assert!(claim_runtime(&pid, 1));
        assert!(!claim_runtime(&pid, 2));
    }

    #[test]
    fn closed_gate_refuses_entry() {
        let gate = ExitGate::new();
        assert_eq!(gate.run(|| "inside"), Some("inside"));

        gate.close(SHORT_WAIT);
        assert_eq!(gate.run(|| "inside"), None);
    }

    #[test]
    fn close_returns_after_the_threads_inside_leave() {
        let gate = &ExitGate::new();
        let left = &AtomicBool::new(false);
        let (entered, wait_entered) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                gate.run(|| {
                    entered.send(()).unwrap();
                    // Gives `close` time to start waiting.
                    thread::sleep(SHORT_WAIT);
                    left.store(true, Ordering::SeqCst);
                })
            });
            wait_entered.recv().unwrap();
            gate.close(LONG_WAIT);
            assert!(left.load(Ordering::SeqCst));
        });
    }

    #[test]
    fn close_stops_waiting_after_the_timeout() {
        let gate = &ExitGate::new();
        let (entered, wait_entered) = mpsc::channel();
        let (release, wait_release) = mpsc::channel::<()>();
        thread::scope(|scope| {
            scope.spawn(move || {
                gate.run(|| {
                    entered.send(()).unwrap();
                    wait_release.recv().unwrap();
                })
            });
            wait_entered.recv().unwrap();
            gate.close(SHORT_WAIT);
            assert_eq!(gate.inside_count(), 1);
            release.send(()).unwrap();
        });
    }

    #[test]
    fn closed_gate_stays_closed_for_every_thread() {
        let gate = &ExitGate::new();
        assert!(gate.is_open());
        gate.close(SHORT_WAIT);

        let open_on_other_thread =
            thread::scope(|scope| scope.spawn(|| gate.is_open()).join().unwrap());
        assert!(!open_on_other_thread);
        assert!(!gate.is_open());
        assert_eq!(gate.run(|| "inside"), None);
    }
}
