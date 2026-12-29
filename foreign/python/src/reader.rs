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

use std::sync::{Arc, Mutex as StdMutex, PoisonError};

use iggy::prelude::{PartitionReader as RustPartitionReader, ReaderBuilder};
use pyo3::exceptions::{PyRuntimeError, PyStopAsyncIteration};
use pyo3::intern;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};
use tokio::sync::Mutex;

use crate::client::{to_read_error, to_runtime_error};
use crate::event_loop::{completed_future, future_into_py, on_event_loop};
use crate::receive_message::{Checkpoint, PolledBatch, PollingStrategy};
use crate::shutdown::{GroupOpen, GroupTurn, ShutdownTask, run_guarded_open};

/// Reads the partitions of a topic in batches, with routing, prefetch and the position of each
/// partition inside. Build one with `IggyClient.reader()`.
///
/// - A `Consumer.Single` reads the partitions given to `reader()`. A `Consumer.Group` reads the
///   assignment of its member: the reader joins the group, joins it again after a session loss
///   and leaves it in `close()`.
/// - `next()` returns the next batch of one partition, in offset order within one generation of
///   the partition: from its first read, from each `seek()` and from each new assignment to
///   this member.
/// - The `commit` of its `PollOptions` says when offsets are stored. With `CommitPolicy.Manual()`
///   and `CommitPolicy.Auto`, `commit()` stores the offset of a checkpoint. `CommitPolicy.Auto`
///   also stores the latest counted position by itself, and `mark()` counts one. With
///   `CommitPolicy.OnRead()`, the server stores the offset of each reply, the reader reads only
///   while `next()` waits and then fills its budget (one fetch per primary that may wait for
///   messages, the partitions with messages left behind spread over the other slots), a `seek()`
///   to an offset stores the offset before it, and `close()` moves the offset back to the last
///   delivered message. A crash, or a reader dropped without `close()`, loses the batches that
///   the server stored before the application took them, up to the effective budget, which
///   holds at least 32 batches.
/// - The reader stays usable after a `ReadError` and retries by itself. `HistoryUnavailable`
///   (87) stops its partition until `seek()`. With `OnRead`, if `ReadError.lost` gives a range
///   or `ReadError.revoked` is true, call `next()` again without abandoning or seeking.
///   For a blocked partition, call `resolve_operation()` first to settle a retained offset store or delete. A committing poll reports `FetchProgressUncertain` or, over HTTP, `FeatureUnavailable`. Call `abandon_operation()` for that poll. Abandoning an unresolved write discards its outcome. Resume a stopped partition with `seek()` even if a late binary reply freed it and abandonment reports `not_retained`.
/// - The calls on one reader run one at a time, so each call waits for the pending ones, and
///   `close()` waits for all of them. `next()` is cancel safe. Cancel a pending `next()` or
///   `commit()` before `close()`.
/// - Dropping the reader stops its tasks without waiting, and it moves no offset back.
/// - `async for` reads its batches until `close()`, and `async with` closes it on exit.
#[gen_stub_pyclass]
#[pyclass]
pub struct PartitionReader {
    inner: Arc<Mutex<Option<RustPartitionReader>>>,
    closing: ShutdownTask,
    group: GroupTurn,
}

impl PartitionReader {
    pub(crate) fn new(reader: RustPartitionReader, group: GroupTurn) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(reader))),
            closing: ShutdownTask::default(),
            group,
        }
    }

    fn closing(&self, py: Python<'_>) -> PyResult<impl Future<Output = PyResult<()>> + use<>> {
        let inner = Arc::clone(&self.inner);
        let group = self.group.clone();
        self.closing.run(py, move || async move {
            let reader = inner.lock().await.take();
            match reader {
                Some(reader) => group.close(reader.close()).await,
                None => Ok(()),
            }
        })
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl PartitionReader {
    /// Returns the next batch of one partition. It is never empty, and it has no time limit.
    /// A cancelled call leaves its batch in the reader for the next call.
    ///
    /// Raises `ReadError` for a failed read, and `RuntimeError` after `close()`.
    #[gen_stub(override_return_type(type_repr = "PolledMessages"))]
    async fn next(&self) -> PyResult<PolledBatch> {
        on_event_loop(async {
            let mut reader = self.inner.lock().await;
            let batch = reader
                .as_mut()
                .ok_or_else(closed)?
                .next()
                .await
                .map_err(to_read_error)?;
            Ok(PolledBatch(batch))
        })
        .await
    }

    /// Stores the offset of a checkpoint that this reader delivered, which covers every earlier
    /// message of its partition. A checkpoint of an older generation of its partition, or at or
    /// below the last commit of its generation, stores nothing.
    ///
    /// When the offset store gets `ConsumerGroupPartitionNotOwned` (5009) for a partition that
    /// the reader still has, `commit()` reads the owner of the partition again. The server can
    /// refuse that read for a short time, and `commit()` repeats it after each such refusal, with
    /// no time limit. To bound `commit()`, use `asyncio.wait_for()`. A cancelled `commit()` sends
    /// nothing more, but a write that it already sent can still take effect. `close()` waits for
    /// a pending `commit()`, so cancel it before `close()`.
    ///
    /// Raises `IggyError` with `InvalidCommand` (3) under `CommitPolicy.OnRead()` and for a
    /// checkpoint that this reader did not deliver, the errors of the offset store, and
    /// `RuntimeError` after `close()`.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn commit<'a>(&self, py: Python<'a>, checkpoint: &Checkpoint) -> PyResult<Bound<'a, PyAny>> {
        let checkpoint = checkpoint.inner;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let reader = inner.lock().await;
            reader
                .as_ref()
                .ok_or_else(closed)?
                .commit(checkpoint)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Counts a checkpoint that this reader delivered under `CommitPolicy.Auto` and stores
    /// nothing now: the policy stores the latest counted position of its partition. With
    /// `CommitAfter.Marked` only marks count, so batches processed concurrently count once they
    /// are done. Like every call of the reader, it waits for a pending `next()`.
    ///
    /// Raises `IggyError` with `InvalidCommand` (3) without `CommitPolicy.Auto` and for a
    /// checkpoint that this reader did not deliver, and `RuntimeError` after `close()`.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn mark<'a>(&self, py: Python<'a>, checkpoint: &Checkpoint) -> PyResult<Bound<'a, PyAny>> {
        let checkpoint = checkpoint.inner;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let reader = inner.lock().await;
            reader
                .as_ref()
                .ok_or_else(closed)?
                .mark(checkpoint)
                .map_err(to_runtime_error)
        })
    }

    /// Sets the next read position of a partition and starts a new generation of it. It drops
    /// the queued batches of the partition, ignores its late replies and resumes a stopped
    /// partition. `start` is a new strategy or a continuation of the same partition, such as
    /// `ReadError.skip`.
    ///
    /// With `CommitPolicy.OnRead()`, a seek to an offset above 0 first stores the offset before
    /// it, under the history of a continuation or else of the last delivered message, so a
    /// restart resumes at the new position. A seek to offset 0 or `PollingStrategy.First()`
    /// deletes the stored offset under the same history when the server holds one, because the
    /// commit of a read never moves the offset back. A seek to a timestamp first reads one
    /// message at the timestamp without a commit, and then acts as a seek to the offset of that
    /// message. Without such a message it stores nothing. A failed read, lookup, store or delete
    /// fails the seek and nothing moves. Every other seek stores nothing. The new position waits
    /// for the end of the committing read in flight, whose reply the new generation drops.
    ///
    /// Raises `IggyError` with `InvalidCommand` (3) for a partition that the reader does not read
    /// and for a continuation of another partition, `ConsumerGroupPartitionNotOwned` (5009; VSR
    /// client ID `0` means a local ownership check) when the partition left the assignment or
    /// another member advanced its stored offset, `FetchProgressUncertain` (14010) with `OnRead`
    /// when a lost read cannot be separated from a retention trim after an owner change,
    /// `PendingOperationError` with `OnRead` while a read of the partition has an unknown outcome
    /// (resolve any offset write first), the errors of the read, lookup, store or delete with
    /// `OnRead`, and `RuntimeError` after `close()`.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn seek<'a>(
        &self,
        py: Python<'a>,
        partition_id: u32,
        start: &PollingStrategy,
    ) -> PyResult<Bound<'a, PyAny>> {
        let start = start.inner;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let mut reader = inner.lock().await;
            reader
                .as_mut()
                .ok_or_else(closed)?
                .seek(partition_id, start)
                .await
                .map_err(to_runtime_error)
        })
    }

    /// Returns the partitions that the reader reads: those given to `reader()`, or the current
    /// assignment of a consumer group member.
    ///
    /// Raises `RuntimeError` after `close()`.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[list[builtins.int]]", imports=("collections.abc")))]
    fn partitions<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let reader = inner.lock().await;
            Ok(reader.as_ref().ok_or_else(closed)?.partitions())
        })
    }

    /// Stops the reader. Every close waits for pending `next()` and `commit()` calls, which
    /// can wait indefinitely. Cancel them first, including any pending `async for` step.
    /// Read deadlines bound only the wait for in-flight `OnRead` replies. Offset writes and
    /// leaving the group can take longer. With
    /// `CommitPolicy.Manual()` it commits nothing. With `CommitPolicy.Auto`, it counts the last
    /// batch under `CommitAfter.Processing` and stores the latest counted position of each
    /// partition. A group reader then leaves its group.
    ///
    /// With `CommitPolicy.OnRead()`, it moves the offset of each partition with undelivered
    /// batches back to its last delivered message. A partition that delivered nothing and
    /// started at `Next` gets the offset before its first undelivered message, or no offset at
    /// offset 0.
    ///
    /// Concurrent and repeated calls await the same close and share its outcome, including any
    /// error. If a call is cancelled or times out, the close continues in the background.
    /// Await `close()` again to observe completion.
    ///
    /// Raises `IggyError` for the first failed store of the `OnRead` or the `Auto` close, or else
    /// `PendingOperationError` for a blocked partition. Resolve any offset write with `resolve_operation()` before another reader starts. Use `abandon_operation()` for an unresolved poll.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn close<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        future_into_py(py, self.closing(py)?)
    }

    const fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    // pyo3 builds no slot from an `async fn`, so the slot returns the coroutine of `_anext`.
    #[gen_stub(override_return_type(type_repr = "collections.abc.Awaitable[PolledMessages]", imports=("collections.abc")))]
    fn __anext__<'a>(slf: &Bound<'a, Self>) -> PyResult<Bound<'a, PyAny>> {
        slf.call_method0(intern!(slf.py(), "_anext"))
    }

    /// `next()` for `async for`, which ends after `close()`.
    #[gen_stub(override_return_type(type_repr = "PolledMessages"))]
    #[pyo3(name = "_anext")]
    async fn next_in_iteration(&self) -> PyResult<PolledBatch> {
        on_event_loop(async {
            let mut reader = self.inner.lock().await;
            let Some(reader) = reader.as_mut() else {
                return Err(PyStopAsyncIteration::new_err("reader has been closed"));
            };
            Ok(PolledBatch(reader.next().await.map_err(to_read_error)?))
        })
        .await
    }

    #[gen_stub(override_return_type(type_repr = "collections.abc.Awaitable[PartitionReader]", imports=("collections.abc")))]
    fn __aenter__(this: Py<Self>, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        completed_future(py, this)
    }

    /// Closes the reader. If both the block and close fail, logs the close error and propagates the block exception.
    #[gen_stub(override_return_type(type_repr = "collections.abc.Awaitable[builtins.bool]", imports=("collections.abc")))]
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        exc_type: &Bound<'_, PyAny>,
        _exc_value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let body_failed = !exc_type.is_none();
        let closing = self.closing(py)?;
        future_into_py(py, async move {
            crate::consumer::finish_exit(closing.await, body_failed, "Reader close")
        })
    }
}

/// The coroutine that builds the reader and joins the group of a group reader.
pub fn opened_reader(
    py: Python<'_>,
    builder: ReaderBuilder,
    group: Option<GroupOpen>,
) -> PyResult<Bound<'_, PyAny>> {
    let opener = ReaderOpener(StdMutex::new(Some((builder, group))));
    Bound::new(py, opener)?.call_method0("_open")
}

#[pyclass]
struct ReaderOpener(StdMutex<Option<(ReaderBuilder, Option<GroupOpen>)>>);

#[pymethods]
impl ReaderOpener {
    // Runs on the event loop so a finished open hands the reader to Python in the same step
    // and never drops a joined group reader that Python did not receive.
    #[pyo3(name = "_open")]
    async fn open(&self) -> PyResult<PartitionReader> {
        crate::event_loop::ensure_open()?;
        let (builder, opening) = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("the reader was already opened"))?;
        let reader = run_guarded_open(opening, builder.build(), |reader| async move {
            drop(reader.close().await);
        })
        .await?;
        let (reader, group) = reader.into_inner()?;
        Ok(PartitionReader::new(reader, group))
    }
}

fn closed() -> PyErr {
    PyRuntimeError::new_err("reader has been closed")
}
