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

use std::future::poll_fn;
use std::ops::{Deref, DerefMut};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::task::{Poll, ready};

use futures::future::{Either, select};
use futures::{Stream, StreamExt};
use iggy::consumer_ext::{IggyConsumerMessageExt, MessageConsumer};
use iggy::prelude::{
    CommitAfter as RustCommitAfter, CommitPolicy as RustCommitPolicy, Consumer as RustConsumer,
    ConsumerGroup as RustConsumerGroup, ConsumerGroupDetails as RustConsumerGroupDetails,
    ConsumerGroupMember as RustConsumerGroupMember, Identifier, IggyConsumer as RustIggyConsumer,
    IggyConsumerBuilder, IggyConsumerState as RustIggyConsumerState, IggyError,
    ReadError as RustReadError, ReceivedMessage,
};
use pyo3::exceptions::{PyRuntimeError, PyStopAsyncIteration};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyDict, PyTuple};
use pyo3_async_runtimes::tokio::{get_current_locals, get_runtime, into_future, scope};
use pyo3_async_runtimes::{TaskLocals, into_future_with_locals};
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pyclass_complex_enum, gen_stub_pymethods};
use tokio::sync::{Mutex, MutexGuard, Notify, oneshot, watch};
use tokio::task::JoinError;

use crate::client::{to_read_error, to_runtime_error};
use crate::event_loop::{
    attach_unless_exiting, completed_future, ensure_buffered_read, ensure_open, exit_gate_closed,
    future_into_py, gated, on_event_loop, spawn_if_same_process,
};
use crate::identifier::PyIdentifier;
use crate::poll_options::CommitPolicy;
use crate::receive_message::{Checkpoint, PollingStrategy, ReceiveMessage};
use crate::shutdown::{GroupOpen, GroupTurn, ShutdownTask, run_guarded_open};

/// Holds the tuple of active `consume_messages()` run ids in the current context, so a call
/// that would wait for an active run waiting on this callback raises instead.
static CONSUMING_CALLBACK: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

/// Generates unique process-wide ids for `consume_messages()` runs.
static NEXT_RUN_ID: AtomicU64 = AtomicU64::new(1);

/// Exclusive access to the inner consumer that notifies non-queuing waiters on release.
pub struct ConsumerLock<T = RustIggyConsumer> {
    inner: Arc<Mutex<T>>,
    released: Arc<Notify>,
}

impl<T> Clone for ConsumerLock<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            released: Arc::clone(&self.released),
        }
    }
}

impl<T> ConsumerLock<T> {
    pub(crate) fn new(consumer: T) -> Self {
        Self {
            inner: Arc::new(Mutex::new(consumer)),
            released: Arc::new(Notify::new()),
        }
    }

    pub(crate) async fn lock(&self) -> ConsumerGuard<'_, T> {
        let guard = self.inner.lock().await;
        ConsumerGuard {
            guard,
            _notify: ReleaseNotifier(&self.released),
        }
    }

    fn try_lock(&self) -> Option<ConsumerGuard<'_, T>> {
        self.inner.try_lock().ok().map(|guard| ConsumerGuard {
            guard,
            _notify: ReleaseNotifier(&self.released),
        })
    }
}

impl ConsumerLock {
    fn try_next_buffered(&self) -> Option<ReceivedMessage> {
        self.inner.try_lock().ok()?.try_next_buffered()
    }
}

struct ReleaseNotifier<'a>(&'a Notify);

impl Drop for ReleaseNotifier<'_> {
    fn drop(&mut self) {
        self.0.notify_waiters();
    }
}

/// Drops the `MutexGuard` before notifying waiters so the lock is already free on wake.
pub struct ConsumerGuard<'a, T> {
    guard: MutexGuard<'a, T>,
    _notify: ReleaseNotifier<'a>,
}

impl<T> Deref for ConsumerGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl<T> DerefMut for ConsumerGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

/// Active `consume_messages()` runs on one consumer.
#[derive(Clone, Default)]
pub struct ActiveRuns {
    count: Arc<AtomicUsize>,
    ids: Arc<StdMutex<Vec<u64>>>,
}

impl ActiveRuns {
    fn enter(&self, run_id: u64) -> RunGuard {
        let _: usize = self.count.fetch_add(1, Ordering::AcqRel);
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(run_id);
        RunGuard {
            count: Arc::clone(&self.count),
            ids: Arc::clone(&self.ids),
            run_id,
        }
    }

    fn is_active(&self) -> bool {
        self.count.load(Ordering::Acquire) > 0
    }

    fn contains_any(&self, candidates: &[u64]) -> bool {
        if candidates.is_empty() || !self.is_active() {
            return false;
        }
        let ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        candidates.iter().any(|candidate| ids.contains(candidate))
    }
}

struct RunGuard {
    count: Arc<AtomicUsize>,
    ids: Arc<StdMutex<Vec<u64>>>,
    run_id: u64,
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        let mut ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(pos) = ids.iter().position(|&id| id == self.run_id) {
            let _: u64 = ids.swap_remove(pos);
        }
        drop(ids);
        let _: usize = self.count.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A Python class representing the Iggy consumer.
/// It provides asynchronous functionality through the contained runtime.
// Iteration and `consume_messages()` take `turn` before `inner`. A seek or shutdown only needs `inner`.
#[gen_stub_pyclass]
#[pyclass]
pub struct IggyConsumer {
    pub(crate) inner: ConsumerLock,
    /// Serializes iterations and `consume_messages()` because the core consumer wakes one task.
    pub(crate) turn: Arc<Mutex<()>>,
    pub(crate) state: RustIggyConsumerState,
    pub(crate) name: String,
    pub(crate) stream: PyIdentifier,
    pub(crate) topic: PyIdentifier,
    /// Active `consume_messages()` runs, checked by `seek()` and callback refusals.
    pub(crate) active_runs: ActiveRuns,
    /// Set by `shutdown()` to end a parked iteration or a retrying `seek()`.
    pub(crate) stopping: Arc<watch::Sender<bool>>,
    /// Lock-free mirror of `stopping` for the buffered iteration fast path.
    pub(crate) stopped: Arc<AtomicBool>,
    /// Runs `shutdown()` once on Tokio so a cancelled caller cannot cut it short.
    pub(crate) closing: ShutdownTask,
    group: GroupTurn,
}

impl IggyConsumer {
    pub(crate) fn new(
        consumer: RustIggyConsumer,
        group: GroupTurn,
        state: RustIggyConsumerState,
        name: String,
        stream: PyIdentifier,
        topic: PyIdentifier,
    ) -> Self {
        Self {
            inner: ConsumerLock::new(consumer),
            turn: Arc::default(),
            state,
            name,
            stream,
            topic,
            active_runs: ActiveRuns::default(),
            stopping: Arc::new(watch::Sender::new(false)),
            stopped: Arc::new(AtomicBool::new(false)),
            closing: ShutdownTask::default(),
            group,
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl IggyConsumer {
    /// Get the last offset handed over for this partition, or `None` until a message
    /// from the partition has been consumed.
    #[gen_stub(override_return_type(type_repr = "builtins.int | None"))]
    fn get_last_consumed_offset(&self, partition_id: u32) -> PyResult<Option<u64>> {
        ensure_open()?;
        Ok(self.state.get_last_consumed_offset(partition_id))
    }

    /// Get the last offset successfully stored for this partition, or `None` until
    /// this consumer has stored one. `CommitPolicy.Manual()`, the default, leaves it unset
    /// until a commit. Under `CommitPolicy.OnRead()` it is the end of the last batch that the
    /// consumer took from its reader.
    #[gen_stub(override_return_type(type_repr = "builtins.int | None"))]
    fn get_last_stored_offset(&self, partition_id: u32) -> PyResult<Option<u64>> {
        ensure_open()?;
        Ok(self.state.get_last_stored_offset(partition_id))
    }

    /// Gets the name of the consumer group.
    fn name(&self) -> &str {
        &self.name
    }

    /// Gets the current partition id or `0` if no messages have been polled yet.
    fn partition_id(&self) -> u32 {
        self.state.partition_id()
    }

    /// Gets the identifier of the stream this consumer group is configured for.
    fn stream(&self) -> PyIdentifier {
        self.stream.clone()
    }

    /// Gets the identifier of the topic this consumer group is configured for.
    fn topic(&self) -> PyIdentifier {
        self.topic.clone()
    }

    /// Stores the provided offset for the provided partition id or if none is specified
    /// uses the current partition id for the consumer group.
    /// It always sends, also an offset below the stored one. The offset is stored under the
    /// context of the latest message consumed from the partition, or without a context when
    /// nothing was consumed from it. To commit a message held across a newer read or an
    /// ownership change, pass `message.checkpoint()` to `commit()` instead.
    /// Raises `IggyError` if the operation fails, for example `HistoryUnavailable` (87)
    /// after the partition was deleted and created again.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn store_offset<'a>(
        &self,
        py: Python<'a>,
        offset: u64,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] partition_id: Option<u32>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let state = self.state.clone();
        future_into_py(py, async move {
            state
                .store_offset(offset, partition_id)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Stores the offset of a checkpoint that this consumer yielded, taken from
    /// `ReceiveMessage.checkpoint()`, which covers every earlier message of its partition.
    /// The write keeps the partition history that delivered the message, so it fails with
    /// `HistoryUnavailable` (87) after the partition was deleted and created again.
    /// If the consumer group owner changes while the partition stays assigned, the consumer
    /// checks the server's stored offset against its starting position, confirmed progress,
    /// and writes or reads that may have committed. If the offset is consistent, it retries
    /// under the installed owner; otherwise, conflicting progress ends the assignment and
    /// fails with `ConsumerGroupPartitionNotOwned` (5009).
    /// A checkpoint of an older generation of its partition, after `seek()` or a new
    /// assignment, or at or below the last commit of its generation, stores nothing.
    /// Raises `IggyError` with `InvalidCommand` (3) under `CommitPolicy.OnRead()` and for a
    /// checkpoint that this consumer did not yield, or if the operation fails.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn commit<'a>(&self, py: Python<'a>, checkpoint: &Checkpoint) -> PyResult<Bound<'a, PyAny>> {
        let state = self.state.clone();
        let checkpoint = checkpoint.inner;
        future_into_py(py, async move {
            state.commit(checkpoint).await.map_err(to_runtime_error)
        })
    }

    /// Counts a checkpoint that this consumer yielded under `CommitPolicy.Auto` and stores
    /// nothing now: the policy stores the latest counted position of its partition. With
    /// `CommitAfter.Marked` only marks count, so messages processed concurrently count once
    /// they are done. It works also in a `consume_messages()` callback.
    /// Raises `IggyError` with `InvalidCommand` (3) without `CommitPolicy.Auto` and for a
    /// checkpoint that this consumer did not yield.
    fn mark(&self, checkpoint: &Checkpoint) -> PyResult<()> {
        ensure_open()?;
        self.state.mark(checkpoint.inner).map_err(to_runtime_error)
    }

    /// When the offsets of this consumer are stored, from its `PollOptions`.
    #[getter]
    fn commit_policy(&self) -> CommitPolicy {
        self.state.commit_policy().into()
    }

    /// Sets the next read position of a partition and drops the rest of its batch that the
    /// consumer yields from. With `CommitPolicy.OnRead()`, a seek to an offset above 0 first
    /// stores the offset before it, so a restart resumes at the new position. A seek to offset 0
    /// or `PollingStrategy.First()` deletes the stored offset. A seek to a timestamp stores the
    /// offset before the first message at the timestamp, if there is one. Every other seek
    /// stores nothing. It resumes a stopped partition.
    /// `start` is a new strategy or a continuation of the same partition, such as
    /// `ReadError.skip`. After `HistoryUnavailable` (87), the partition reads nothing until
    /// this call picks a start in its new history.
    /// Raises `IggyError` with `InvalidCommand` (3) for a partition that the consumer does not
    /// read and for a continuation of another partition, `ConsumerGroupPartitionNotOwned` (5009;
    /// VSR client ID `0` means a local ownership check) when the partition left the assignment or
    /// another member advanced its stored offset, `FetchProgressUncertain` (14010) under
    /// `CommitPolicy.OnRead()` when a lost read cannot be separated from a retention trim after
    /// an owner change, `PendingOperationError` under `CommitPolicy.OnRead()` while a read of the
    /// partition has an unknown outcome (resolve any offset write first), the errors of the read,
    /// lookup, store or delete with `OnRead`, and `RuntimeError` while `consume_messages()` runs,
    /// including from its callback: seek after the run ends. `seek()` can run while another task
    /// waits for the next item from `iter_messages()` on an idle topic.
    /// Once `shutdown()` starts, `seek()` raises `IggyError` with `InvalidConfiguration` (2).
    /// An `OnRead` store or delete already sent can still change the stored position.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn seek<'a>(
        &self,
        py: Python<'a>,
        partition_id: u32,
        start: &PollingStrategy,
    ) -> PyResult<Bound<'a, PyAny>> {
        if self.active_runs.is_active() {
            return Err(PyRuntimeError::new_err(
                "seek() cannot run while consume_messages() runs",
            ));
        }
        let inner = self.inner.clone();
        let start = start.inner;
        ensure_open()?;
        let mut stopping = self.stopping.subscribe();
        future_into_py(py, async move {
            let seek = async {
                let mut consumer = inner.lock().await;
                // Under OnRead, pause any parked or cancelled iteration before seeking so
                // it does not keep reading while the seek runs.
                let _: bool = consumer.end_wait();
                consumer.seek(partition_id, start).await
            };
            let stopped = stopping.wait_for(|stopping| *stopping);
            match select(pin!(stopped), pin!(seek)).await {
                Either::Left(_) => Err(to_runtime_error(IggyError::InvalidConfiguration)),
                Either::Right((sought, _)) => sought.map_err(to_runtime_error),
            }
        })
    }

    /// Deletes the offset for the provided partition id or if none is specified
    /// uses the current partition id for the consumer group.
    /// Raises `IggyError` if the operation fails, for example `ConsumerOffsetNotFound`
    /// when nothing is stored for the partition.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn delete_offset<'a>(
        &self,
        py: Python<'a>,
        #[gen_stub(override_type(type_repr = "builtins.int | None"))] partition_id: Option<u32>,
    ) -> PyResult<Bound<'a, PyAny>> {
        let state = self.state.clone();
        future_into_py(py, async move {
            state
                .delete_offset(partition_id)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Shuts the consumer down. Under `CommitPolicy.Auto` it stores the latest counted position
    /// of each partition first within `offset_drain_timeout` (zero skips that wait), then it
    /// closes the reader and leaves the consumer group. With `CommitPolicy.OnRead()`, it moves
    /// the offset back to the last yielded message, which a dropped consumer does not do.
    /// It ends a parked iteration at once, which then raises `StopAsyncIteration`, and it waits
    /// for a running `consume_messages()` to end. Concurrent and repeated calls await the same
    /// shutdown and share its outcome, including any error. If a call is cancelled or times out,
    /// shutdown continues in the background. Await `shutdown()` again to observe completion.
    /// Raises `IggyError` for a failed auto-commit drain store (with a non-zero
    /// `offset_drain_timeout`) or the first failed store of the `OnRead` close, or else
    /// `PendingOperationError` for a blocked partition. Resolve any offset write with `resolve_operation()` before another consumer starts. Use `abandon_operation()` for an unresolved poll. Raises `RuntimeError` in a
    /// `consume_messages()` callback of this consumer, because the run waits for the callback:
    /// set the shutdown event or cancel the run instead.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn shutdown<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        future_into_py(py, self.shutting_down(py)?)
    }

    #[gen_stub(override_return_type(type_repr = "collections.abc.Awaitable[IggyConsumer]", imports=("collections.abc")))]
    fn __aenter__(this: Py<Self>, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        completed_future(py, this)
    }

    /// Shuts the consumer down. If the block raised, log any shutdown failure to
    /// `logging.getLogger("apache_iggy")` and propagate the original exception. Otherwise
    /// propagate the shutdown failure.
    #[gen_stub(override_return_type(type_repr = "collections.abc.Awaitable[builtins.bool]", imports=("collections.abc")))]
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        exc_type: &Bound<'_, PyAny>,
        _exc_value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let body_failed = !exc_type.is_none();
        let shutting_down = self.shutting_down(py);
        future_into_py(py, async move {
            let result = match shutting_down {
                Ok(shutdown) => shutdown.await,
                Err(error) => Err(error),
            };
            finish_exit(result, body_failed, "Consumer shutdown")
        })
    }

    /// Asynchronously iterate over `ReceiveMessage`s.
    /// Returns an async iterator that raises `StopAsyncIteration` when no more messages are
    /// available or a `ReadError` on a failed read. The consumer stays usable after it and
    /// retries by itself.
    /// Under `CommitPolicy.Auto`, a message counts when it is yielded with
    /// `CommitAfter.Delivery`, and when the next iteration starts with `CommitAfter.Processing`.
    /// After another client deleted and created a partition again, one iteration raises
    /// `ReadError` with `HistoryUnavailable` (87), and the partition reads nothing until
    /// `seek()` picks a start in its new history. After six refusals in a row that a retry does
    /// not change, such as `Unauthorized` (41), one iteration raises a `ReadError` whose
    /// `is_lasting_refusal` is true, and the partition reads nothing until `seek()`.
    /// A cancelled iteration leaves its message for the next one. Iterating in a
    /// `consume_messages()` callback of this consumer raises `RuntimeError`.
    #[gen_stub(override_return_type(type_repr="collections.abc.AsyncIterator[ReceiveMessage]", imports=("collections.abc")))]
    fn iter_messages(&self) -> ReceiveMessageIterator {
        ReceiveMessageIterator {
            inner: self.inner.clone(),
            turn: Arc::clone(&self.turn),
            stopping: self.stopping.clone(),
            stopped: Arc::clone(&self.stopped),
            active_runs: self.active_runs.clone(),
        }
    }

    /// Consumes messages continuously using a callback function and an optional `asyncio.Event` for signaling shutdown.
    /// Returns an awaitable that completes when shutdown is signaled. A cancel of the awaitable
    /// ends the run once the running callback returns, with or without an event.
    /// Under `CommitPolicy.Auto`, a message counts before its callback with
    /// `CommitAfter.Delivery`, and after its callback returns with `CommitAfter.Processing`.
    /// With `CommitAfter.Processing`, a callback exception ends the run and leaves the message uncounted. Continuing on the same consumer can commit past it. To replay it, seek to its offset or start a new consumer with `Next` in the same group before any later commit. Other policies log callback errors and continue.
    /// A failed read is logged, and the consumer retries by itself. The run raises `ReadError`
    /// if the client cannot go on without the caller, or if a read stops its partition until
    /// `seek()`: `HistoryUnavailable` (87), six refusals in a row that a retry does not change,
    /// such as `Unauthorized` (41) or a missing partition, or an unknown outcome under
    /// `CommitPolicy.OnRead()`. For a stopped partition, `ReadError.partition_id` names it.
    /// If `ReadError.revoked` is true or `ReadError.lost` gives a range, call
    /// `consume_messages()` again without abandoning or seeking.
    /// For a blocked partition, call `resolve_operation()` first to settle a retained offset store or delete. A committing poll reports `FetchProgressUncertain` or, over HTTP, `FeatureUnavailable`. Call `abandon_operation()` for that poll. Abandoning an unresolved write discards its outcome. Resume a stopped partition with `seek()` even if a late binary reply freed it and abandonment reports `not_retained`.
    /// Raises `RuntimeError` in a callback of a run of this consumer, because the run waits for
    /// the callback. The callback must return an awaitable. Use `async def` or return a
    /// coroutine from a plain function. A plain function runs on a worker thread, so set the
    /// shutdown event in the coroutine. Both inherit the active run's context. Tasks started
    /// in a callback can call `shutdown()` once that run ends.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn consume_messages<'a>(
        &self,
        py: Python<'a>,
        #[gen_stub(override_type(type_repr="collections.abc.Callable[[ReceiveMessage], collections.abc.Awaitable[None]]", imports=("collections.abc")))]
        callback: Bound<'a, PyAny>,
        #[gen_stub(override_type(type_repr="asyncio.Event | None", imports=("asyncio")))]
        shutdown_event: Option<Bound<'a, PyAny>>,
    ) -> PyResult<Bound<'a, PyAny>> {
        ensure_open()?;
        refuse_in_callback(py, &self.active_runs, "consume_messages()")?;
        let inner = self.inner.clone();
        let turn = Arc::clone(&self.turn);
        let run_id = NEXT_RUN_ID.fetch_add(1, Ordering::Relaxed);
        let locals = get_current_locals(py)?;
        let callback_context = locals.context(py).call_method0("copy")?;
        let var = consuming_callback(py)?;
        let mut active_context_ids = callback_context
            .call_method1("get", (var, PyTuple::empty(py)))?
            .extract::<Vec<u64>>()?;
        active_context_ids.push(run_id);
        let updated_ids = PyTuple::new(py, active_context_ids)?;
        let _: Bound<'_, PyAny> =
            callback_context.call_method1("run", (var.getattr("set")?, updated_ids))?;
        let stops_on_callback_error = matches!(
            self.state.commit_policy(),
            RustCommitPolicy::Auto(auto) if auto.after == RustCommitAfter::Processing
        );
        let failure = Arc::new(StdMutex::new(None));
        let callback_context_ref = callback_context.clone().unbind();
        let consumer = PyCallbackConsumer {
            callback: Arc::new(callback.unbind()),
            callback_context: Arc::new(callback_context_ref),
            task_locals: locals.clone().with_context(callback_context),
            failure: failure.clone(),
            stops_on_callback_error,
        };
        let shutdown = shutdown_event
            .map(|event| -> PyResult<_> {
                let event_loop = locals.event_loop(py);
                let asyncio = py.import("asyncio")?;
                let task = asyncio.call_method1(
                    "run_coroutine_threadsafe",
                    (event.call_method0("wait")?, &event_loop),
                )?;
                let wait = EventWait(task.unbind());
                let kwargs = PyDict::new(py);
                kwargs.set_item("loop", event_loop)?;
                let wrapped =
                    asyncio.call_method("wrap_future", (wait.0.bind(py),), Some(&kwargs))?;
                let requested = gated(into_future_with_locals(&locals, wrapped)?);
                Ok((wait, requested))
            })
            .transpose()?;
        // Register before `future_into_py` so a `seek()` in the same turn raises immediately.
        // The guard moves into the spawned run and clears on drop even if the future is dropped.
        let run_guard = self.active_runs.enter(run_id);

        future_into_py(py, async move {
            // A dropped sender ends the run, so dropping this future, as a cancel does, ends it
            // too.
            let (stop, stopped) = oneshot::channel::<()>();
            let run = get_runtime().spawn(async move {
                let _run_guard = run_guard;
                let acquire = async {
                    let turn = turn.lock().await;
                    (turn, inner.lock().await)
                };
                let ((_turn, mut locked), stopped) = match select(pin!(acquire), stopped).await {
                    Either::Left(acquired) => acquired,
                    Either::Right(_) => return Ok(()),
                };
                let mut consume = pin!(locked.consume_messages(&consumer, stopped));
                // Behind the closed exit gate no callback runs, so a run that went on would
                // count and store messages that no callback saw.
                poll_fn(|cx| {
                    if exit_gate_closed() {
                        Poll::Ready(Ok(()))
                    } else {
                        consume.as_mut().poll(cx)
                    }
                })
                .await
            });
            let (outcome, wait_result) = match shutdown {
                None => (run.await, None),
                Some((_wait, requested)) => match select(run, pin!(requested)).await {
                    Either::Left((outcome, _)) => (outcome, None),
                    Either::Right((requested, run)) => {
                        // A closed receiver only means consuming has already stopped, so the
                        // result of the run takes precedence over the wait error.
                        let _: Option<()> = stop.send(()).ok();
                        (run.await, Some(requested))
                    }
                },
            };
            let callback_failure = failure
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            finish_consume_run(
                outcome,
                callback_failure,
                wait_result,
                stops_on_callback_error,
            )
        })
    }
}

impl IggyConsumer {
    /// Ends a parked iteration and returns the shutdown, which runs to completion in one
    /// shared task so a cancel cannot leave a member in the group.
    fn shutting_down(
        &self,
        py: Python<'_>,
    ) -> PyResult<impl Future<Output = PyResult<()>> + use<>> {
        refuse_in_callback(py, &self.active_runs, "shutdown()")?;
        let stopping = Arc::clone(&self.stopping);
        let stopped = Arc::clone(&self.stopped);
        let inner = self.inner.clone();
        let group = self.group.clone();
        self.closing.run(py, move || {
            stopped.store(true, Ordering::Release);
            let _: bool = stopping.send_replace(true);
            async move { group.close(inner.lock().await.shutdown()).await }
        })
    }
}

/// The coroutine that builds the consumer and initializes it, joining a group member.
pub fn opened_consumer(
    py: Python<'_>,
    builder: IggyConsumerBuilder,
    group: Option<GroupOpen>,
) -> PyResult<Bound<'_, PyAny>> {
    let opener = ConsumerOpener(StdMutex::new(Some((builder, group))));
    Bound::new(py, opener)?.call_method0("_open")
}

#[pyclass]
struct ConsumerOpener(StdMutex<Option<(IggyConsumerBuilder, Option<GroupOpen>)>>);

#[pymethods]
impl ConsumerOpener {
    // Runs on the event loop so a finished open hands the consumer to Python in the same step
    // and never drops a joined group consumer that Python did not receive.
    #[pyo3(name = "_open")]
    async fn open(&self) -> PyResult<IggyConsumer> {
        ensure_open()?;
        let (builder, opening) = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("the consumer was already opened"))?;
        let guard = run_guarded_open(
            opening,
            async move {
                let mut consumer = builder.build();
                consumer.init().await?;
                Ok(consumer)
            },
            |mut consumer| async move {
                drop(consumer.shutdown().await);
            },
        )
        .await?;
        let consumer_ref = guard.as_ref()?;
        let state = consumer_ref.state();
        let name = consumer_ref.name().to_owned();
        let stream = PyIdentifier::try_from(consumer_ref.stream())?;
        let topic = PyIdentifier::try_from(consumer_ref.topic())?;
        let (consumer, group) = guard.into_inner()?;
        Ok(IggyConsumer::new(
            consumer, group, state, name, stream, topic,
        ))
    }
}

/// The context variable that names the consumer whose callback runs.
fn consuming_callback(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    CONSUMING_CALLBACK
        .get_or_try_init(py, || {
            Ok::<_, PyErr>(
                py.import("contextvars")?
                    .getattr("ContextVar")?
                    .call1(("apache_iggy_consuming_callback",))?
                    .unbind(),
            )
        })
        .map(|variable| variable.bind(py))
}

/// Refuses `call` when the current context belongs to an active `consume_messages()` run of
/// this consumer, which would wait for the run that waits for the callback.
fn refuse_in_callback(py: Python<'_>, active_runs: &ActiveRuns, call: &str) -> PyResult<()> {
    if !active_runs.is_active() {
        return Ok(());
    }
    ensure_open()?;
    let running = consuming_callback(py)?
        .call_method1("get", (PyTuple::empty(py),))?
        .extract::<Vec<u64>>()?;
    if active_runs.contains_any(&running) {
        return Err(PyRuntimeError::new_err(format!(
            "{call} cannot run in a consume_messages() callback"
        )));
    }
    Ok(())
}

/// Maps the final outcome of a `consume_messages()` run. Precedence: callback exception
/// (only under `CommitAfter.Processing`), then `ReadError`, then any error of the shutdown
/// event wait.
fn finish_consume_run(
    outcome: Result<Result<(), RustReadError>, JoinError>,
    callback_failure: Option<PyErr>,
    wait_result: Option<PyResult<Py<PyAny>>>,
    stops_on_callback_error: bool,
) -> PyResult<()> {
    match outcome.map_err(|error| PyRuntimeError::new_err(error.to_string()))? {
        Ok(()) => {
            if let Some(requested) = wait_result {
                let _: Py<PyAny> = requested?;
            }
            Ok(())
        }
        Err(error) if stops_on_callback_error && error.error == IggyError::CannotReadMessage => {
            Err(callback_failure.unwrap_or_else(|| to_read_error(error)))
        }
        Err(error) => Err(to_read_error(error)),
    }
}

/// The consumer polling the messages. It selects both the consumer kind and the
/// identifier the server keys the stored offset on.
#[derive(Clone)]
#[gen_stub_pyclass_complex_enum]
#[pyclass(from_py_object)]
pub enum Consumer {
    /// A regular consumer, owning its offset on the polled partition.
    Single { id: PyIdentifier },
    /// A member of the consumer group, sharing the group's offset.
    Group { id: PyIdentifier },
}

impl TryFrom<&Consumer> for RustConsumer {
    type Error = PyErr;

    fn try_from(value: &Consumer) -> PyResult<Self> {
        Ok(match value {
            Consumer::Single { id } => Self::new(Identifier::try_from(id)?),
            Consumer::Group { id } => Self::group(Identifier::try_from(id)?),
        })
    }
}

/// The offset that a consumer stored on a partition.
#[gen_stub_pyclass]
#[pyclass(frozen)]
pub struct ConsumerOffsetInfo {
    pub(crate) partition_id: u32,
    pub(crate) current_offset: u64,
    pub(crate) stored_offset: u64,
}

#[gen_stub_pymethods]
#[pymethods]
impl ConsumerOffsetInfo {
    /// The partition of the offset.
    #[getter]
    const fn partition_id(&self) -> u32 {
        self.partition_id
    }

    /// The offset of the last message of the partition when the offset was read.
    #[getter]
    const fn current_offset(&self) -> u64 {
        self.current_offset
    }

    /// The stored offset.
    #[getter]
    const fn stored_offset(&self) -> u64 {
        self.stored_offset
    }

    fn __repr__(&self) -> String {
        format!(
            "ConsumerOffsetInfo(partition_id={}, current_offset={}, stored_offset={})",
            self.partition_id, self.current_offset, self.stored_offset
        )
    }
}

#[gen_stub_pyclass]
#[pyclass]
pub struct ConsumerGroup {
    pub(crate) inner: RustConsumerGroup,
}

impl From<RustConsumerGroup> for ConsumerGroup {
    fn from(group: RustConsumerGroup) -> Self {
        Self { inner: group }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl ConsumerGroup {
    /// Gets the unique identifier (numeric) of the consumer group.
    #[getter]
    pub const fn id(&self) -> u32 {
        self.inner.id
    }

    /// Gets the name of the consumer group.
    #[getter]
    pub fn name(&self) -> String {
        self.inner.name.clone()
    }

    /// Gets the number of partitions the consumer group is consuming.
    #[getter]
    pub const fn partitions_count(&self) -> u32 {
        self.inner.partitions_count
    }

    /// Gets the number of members in the consumer group.
    #[getter]
    pub const fn members_count(&self) -> u32 {
        self.inner.members_count
    }
}

#[gen_stub_pyclass]
#[pyclass]
pub struct ConsumerGroupDetails {
    pub(crate) inner: RustConsumerGroupDetails,
}

impl From<RustConsumerGroupDetails> for ConsumerGroupDetails {
    fn from(group: RustConsumerGroupDetails) -> Self {
        Self { inner: group }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl ConsumerGroupDetails {
    /// Gets the unique identifier (numeric) of the consumer group.
    #[getter]
    pub const fn id(&self) -> u32 {
        self.inner.id
    }

    /// Gets the name of the consumer group.
    #[getter]
    pub fn name(&self) -> String {
        self.inner.name.clone()
    }

    /// Gets the number of partitions the consumer group is consuming.
    #[getter]
    pub const fn partitions_count(&self) -> u32 {
        self.inner.partitions_count
    }

    /// Gets the number of members in the consumer group.
    #[getter]
    pub const fn members_count(&self) -> u32 {
        self.inner.members_count
    }

    /// Gets the collection of members in the consumer group.
    #[getter]
    pub fn members(&self) -> Vec<ConsumerGroupMember> {
        self.inner
            .members
            .iter()
            .map(ConsumerGroupMember::from)
            .collect()
    }
}

#[gen_stub_pyclass]
#[pyclass]
pub struct ConsumerGroupMember {
    pub(crate) inner: RustConsumerGroupMember,
}

impl From<&RustConsumerGroupMember> for ConsumerGroupMember {
    fn from(member: &RustConsumerGroupMember) -> Self {
        Self {
            inner: RustConsumerGroupMember {
                id: member.id,
                partitions_count: member.partitions_count,
                partitions: member.partitions.clone(),
            },
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl ConsumerGroupMember {
    /// Gets the unique identifier (numeric) of the consumer group member.
    #[getter]
    pub const fn id(&self) -> u32 {
        self.inner.id
    }

    /// Gets the number of partitions the consumer group member is consuming.
    #[getter]
    pub const fn partitions_count(&self) -> u32 {
        self.inner.partitions_count
    }

    /// Gets the collection of partitions the consumer group member is consuming.
    #[getter]
    pub fn partitions(&self) -> Vec<u32> {
        self.inner.partitions.clone()
    }
}

#[pyclass(frozen)]
pub struct ReceiveMessageIterator {
    pub(crate) inner: ConsumerLock,
    pub(crate) turn: Arc<Mutex<()>>,
    pub(crate) stopping: Arc<watch::Sender<bool>>,
    pub(crate) stopped: Arc<AtomicBool>,
    pub(crate) active_runs: ActiveRuns,
}

#[pymethods]
impl ReceiveMessageIterator {
    // pyo3 builds no slot from an `async fn`, so the slot returns the coroutine of `_next`.
    pub fn __anext__<'a>(slf: &Bound<'a, Self>) -> PyResult<Bound<'a, PyAny>> {
        refuse_in_callback(slf.py(), &slf.get().active_runs, "Iterating the consumer")?;
        slf.call_method0(intern!(slf.py(), "_next"))
    }

    #[pyo3(name = "_next")]
    async fn next_message(&self) -> PyResult<ReceiveMessage> {
        ensure_buffered_read()?;
        if self.active_runs.is_active() {
            Python::attach(|py| {
                refuse_in_callback(py, &self.active_runs, "Iterating the consumer")
            })?;
        }
        if self.stopped.load(Ordering::Acquire) {
            return Err(PyStopAsyncIteration::new_err("No more messages"));
        }
        if let Ok(_turn) = self.turn.try_lock()
            && let Some(received) = self.inner.try_next_buffered()
        {
            return Ok(ReceiveMessage::from(received));
        }
        let mut stopping = self.stopping.subscribe();
        on_event_loop(async {
            let next = async {
                let _turn = self.turn.lock().await;
                next_of(&self.inner, |consumer| {
                    let _: bool = consumer.end_wait();
                })
                .await
            };
            let stopped = stopping.wait_for(|stopping| *stopping);
            match select(pin!(next), pin!(stopped)).await {
                Either::Left((Some(message), _)) => {
                    message.map(ReceiveMessage::from).map_err(to_read_error)
                }
                Either::Left((None, _)) | Either::Right(_) => {
                    Err(PyStopAsyncIteration::new_err("No more messages"))
                }
            }
        })
        .await
    }

    pub const fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
}

/// Polls the next item of the consumer while holding `inner` only during each poll, never while
/// parked, and without joining `inner`'s Mutex queue so a stopped event loop cannot pin the lock.
pub async fn next_of<T: Stream + Send + Unpin + 'static>(
    consumer: &ConsumerLock<T>,
    end_wait: fn(&T),
) -> Option<T::Item> {
    let mut waiting = Waiting(Some(consumer.clone()), end_wait);
    let mut notified = pin!(consumer.released.notified());
    poll_fn(|cx| {
        loop {
            if let Ok(mut locked) = consumer.inner.try_lock()
                && let Poll::Ready(message) = locked.poll_next_unpin(cx)
            {
                waiting.0 = None;
                return Poll::Ready(message);
            }
            ready!(notified.as_mut().poll(cx));
            notified.set(consumer.released.notified());
        }
    })
    .await
}

/// Ends the wait of an iteration that the caller cancelled, so under `OnRead` the consumer does
/// not keep committing batches that nobody asks for.
struct Waiting<T: Send + 'static>(Option<ConsumerLock<T>>, fn(&T));

impl<T: Send + 'static> Drop for Waiting<T> {
    fn drop(&mut self) {
        let Some(consumer) = self.0.take() else {
            return;
        };
        if crate::event_loop::is_forked_child() {
            return;
        }
        let end_wait = self.1;
        if let Some(locked) = consumer.try_lock() {
            end_wait(&locked);
            return;
        }
        spawn_if_same_process(async move {
            end_wait(&*consumer.lock().await);
        });
    }
}

struct EventWait(Py<PyAny>);

impl Drop for EventWait {
    fn drop(&mut self) {
        drop(attach_unless_exiting(|py| {
            let _: Bound<'_, PyAny> = self.0.bind(py).call_method0("cancel")?;
            Ok(())
        }));
    }
}

struct PyCallbackConsumer {
    callback: Arc<Py<PyAny>>,
    callback_context: Arc<Py<PyAny>>,
    task_locals: TaskLocals,
    /// The exception of the callback that ended the run under `CommitAfter.Processing`.
    failure: Arc<StdMutex<Option<PyErr>>>,
    stops_on_callback_error: bool,
}

impl MessageConsumer for PyCallbackConsumer {
    async fn consume(&self, received: ReceivedMessage) -> Result<(), IggyError> {
        let partition_id = received.partition_id;
        let offset = received.message.header.offset;
        let callback = Arc::clone(&self.callback);
        let callback_context = Arc::clone(&self.callback_context);
        let task_locals = self.task_locals.clone();
        let message = ReceiveMessage::from(received);
        let called = get_runtime()
            .spawn(scope(task_locals, async move {
                gated(attach_unless_exiting(|py| {
                    let context = callback_context.bind(py).call_method0("copy")?;
                    let result = context.call_method1("run", (callback.bind(py), message))?;
                    into_future(result)
                })?)
                .await
            }))
            .await
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))
            .and_then(|called| called);
        match called {
            Ok(_) => Ok(()),
            Err(error) => {
                if self.stops_on_callback_error {
                    *self.failure.lock().unwrap_or_else(PoisonError::into_inner) = Some(error);
                } else {
                    log_callback_exception(&self.callback_context, &error, partition_id, offset);
                }
                Err(IggyError::CannotReadMessage)
            }
        }
    }
}

fn log_callback_exception(
    callback_context: &Py<PyAny>,
    error: &PyErr,
    partition_id: u32,
    offset: u64,
) {
    drop(attach_unless_exiting(|py| {
        let logger = py
            .import("logging")?
            .call_method1("getLogger", ("apache_iggy",))?;
        let kwargs = PyDict::new(py);
        let exc_info = (error.get_type(py), error.value(py), error.traceback(py));
        kwargs.set_item("exc_info", exc_info)?;
        let context = callback_context.bind(py).call_method0("copy")?;
        let _: Bound<'_, PyAny> = context.call_method(
            "run",
            (
                logger.getattr("error")?,
                "consume_messages() callback raised for partition %s at offset %s",
                partition_id,
                offset,
            ),
            Some(&kwargs),
        )?;
        Ok(())
    }));
}

pub fn finish_exit(result: PyResult<()>, body_failed: bool, action: &str) -> PyResult<bool> {
    if let Err(error) = result {
        if !body_failed {
            return Err(error);
        }
        // Even a failing log handler must leave the exception from the block intact.
        drop(attach_unless_exiting(|python| {
            let logger = python
                .import("logging")?
                .call_method1("getLogger", ("apache_iggy",))?;
            let _: Bound<'_, PyAny> = logger.call_method1(
                "error",
                (
                    "%s failed while handling an exception: %s",
                    action,
                    error.value(python),
                ),
            )?;
            Ok(())
        }));
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use pyo3::exceptions::PyValueError;

    use super::*;
    use crate::client::ReadError;

    #[test]
    fn given_a_cleanup_error_when_exiting_should_preserve_an_active_exception() {
        Python::initialize();
        for action in ["Consumer shutdown", "Geo consumer shutdown", "Reader close"] {
            let failure = || Err(PyRuntimeError::new_err("cleanup failed"));
            assert!(finish_exit(failure(), false, action).is_err());
            assert!(!finish_exit(failure(), true, action).unwrap());
            assert!(!finish_exit(Ok(()), true, action).unwrap());
        }
    }

    #[test]
    fn given_non_processing_policy_when_run_ends_with_cannot_read_message_should_raise_read_error()
    {
        Python::initialize();
        Python::attach(|py| {
            let stale_callback = PyValueError::new_err("stale callback error");
            let read_error = RustReadError::new(Some(0), IggyError::CannotReadMessage);

            let mapped = finish_consume_run(Ok(Err(read_error)), Some(stale_callback), None, false)
                .unwrap_err();

            assert!(mapped.is_instance_of::<ReadError>(py));
            assert!(!mapped.is_instance_of::<PyValueError>(py));
        });
    }

    #[test]
    fn given_processing_policy_when_wait_fails_alongside_run_error_should_preserve_run_error() {
        Python::initialize();
        Python::attach(|py| {
            let callback_err = PyValueError::new_err("callback boom");
            let cannot_read = RustReadError::new(Some(0), IggyError::CannotReadMessage);

            let mapped_callback = finish_consume_run(
                Ok(Err(cannot_read)),
                Some(callback_err),
                Some(Err(PyRuntimeError::new_err("wait cancelled"))),
                true,
            )
            .unwrap_err();
            assert!(mapped_callback.is_instance_of::<PyValueError>(py));

            let read_error = RustReadError::new(Some(2), IggyError::HistoryUnavailable);
            let mapped_read = finish_consume_run(
                Ok(Err(read_error)),
                None,
                Some(Err(PyRuntimeError::new_err("wait cancelled"))),
                true,
            )
            .unwrap_err();
            assert!(mapped_read.is_instance_of::<ReadError>(py));

            let mapped_wait = finish_consume_run(
                Ok(Ok(())),
                None,
                Some(Err(PyRuntimeError::new_err("wait cancelled"))),
                true,
            )
            .unwrap_err();
            assert!(mapped_wait.is_instance_of::<PyRuntimeError>(py));
        });
    }
}
