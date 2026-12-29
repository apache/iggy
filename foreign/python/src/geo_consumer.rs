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
use std::pin::pin;
use std::sync::{Arc, PoisonError};
use std::task::ready;

use futures::StreamExt;
use futures::future::{Either, select};
use iggy::prelude::{
    GeoOrigin as RustGeoOrigin, GeoReadError as RustGeoReadError,
    GeoReceivedMessage as RustGeoReceivedMessage, GeoSources as RustGeoSources, IggyError,
    IggyGeoConsumer as RustIggyGeoConsumer, IggyGeoConsumerBuilder,
};
use pyo3::exceptions::{PyRuntimeError, PyStopAsyncIteration};
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pyclass_enum, gen_stub_pymethods};
use tokio::sync::{Mutex, watch};

use crate::client::{to_geo_read_error, to_runtime_error};
use crate::event_loop::{
    ensure_open, future_into_py, is_forked_child, on_event_loop, spawn_if_same_process,
};
use crate::identifier::PyIdentifier;
use crate::receive_message::{Checkpoint, PollingStrategy, ReceiveMessage};
use crate::shutdown::ShutdownTask;

/// The topics of a geo topic that an `IggyGeoConsumer` reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, frozen, hash, from_py_object)]
pub enum GeoSources {
    /// The topic in this cluster and each of its shadow topics.
    Both,
    /// Only the topic in this cluster: the messages written in this datacenter.
    LocalOnly,
    /// Only the shadow topics: the messages written in the other datacenters.
    ShadowsOnly,
}

impl From<GeoSources> for RustGeoSources {
    fn from(sources: GeoSources) -> Self {
        match sources {
            GeoSources::Both => Self::Both,
            GeoSources::LocalOnly => Self::LocalOnly,
            GeoSources::ShadowsOnly => Self::ShadowsOnly,
        }
    }
}

/// Where a message of an `IggyGeoConsumer` was written: the topic in this cluster, or the
/// shadow topic that serves the log of another datacenter.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen, hash, from_py_object)]
pub struct GeoOrigin {
    pub(crate) inner: RustGeoOrigin,
}

#[gen_stub_pymethods]
#[pymethods]
impl GeoOrigin {
    /// The origin of the datacenter that wrote the message: the `shadow_origin` of its shadow
    /// stream. `None` for the topic in this cluster.
    #[gen_stub(override_return_type(type_repr = "builtins.str | None"))]
    #[getter]
    fn name(&self) -> Option<&str> {
        self.inner.name()
    }

    /// Whether the message comes from the topic in this cluster.
    #[getter]
    const fn is_local(&self) -> bool {
        self.inner.is_local()
    }

    /// Whether the message comes from a shadow topic.
    #[getter]
    const fn is_shadow(&self) -> bool {
        self.inner.is_shadow()
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }

    fn __repr__(&self) -> String {
        format!("GeoOrigin({})", self.inner)
    }
}

/// A message handed over by an `IggyGeoConsumer`, with the origin of the message.
#[gen_stub_pyclass]
#[pyclass(frozen)]
pub struct GeoReceivedMessage {
    /// The message itself.
    #[pyo3(get)]
    message: Py<ReceiveMessage>,
    /// The offset of the newest message in the partition at the time it was polled.
    #[pyo3(get)]
    current_offset: u64,
    /// The partition this message was read from, in the topic of its origin.
    #[pyo3(get)]
    partition_id: u32,
    /// Where the message was written. Offsets and order hold within one origin and partition.
    #[pyo3(get)]
    origin: GeoOrigin,
    checkpoint: Checkpoint,
}

impl GeoReceivedMessage {
    fn new(py: Python<'_>, received: RustGeoReceivedMessage) -> PyResult<Self> {
        let checkpoint = received.checkpoint();
        Ok(Self {
            current_offset: received.current_offset,
            partition_id: received.partition_id,
            origin: GeoOrigin {
                inner: received.origin,
            },
            checkpoint: Checkpoint { inner: checkpoint },
            message: Py::new(
                py,
                ReceiveMessage {
                    inner: received.message,
                    checkpoint,
                },
            )?,
        })
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl GeoReceivedMessage {
    /// The position after this message, to commit it and every earlier message of its partition
    /// in its log with `IggyGeoConsumer.commit()`.
    const fn checkpoint(&self) -> Checkpoint {
        self.checkpoint
    }
}

/// Reads a geo topic and its shadow topics as one stream of messages, through one consumer
/// group name. Get one from `IggyClient.geo_consumer_group()`.
///
/// Each topic is a separate log with its own group of that name, its own offsets and its own
/// partition assignment. Order holds within one origin and partition only. The consumer starts
/// reading a shadow topic that appears and stops reading one that is gone while the application
/// iterates. Call `shutdown()` before dropping it, or use it with `async with`.
#[gen_stub_pyclass]
#[pyclass]
pub struct IggyGeoConsumer {
    inner: Arc<Mutex<RustIggyGeoConsumer>>,
    /// Held by the iteration that waits for a message. The consumer wakes one waiting task, so
    /// a second iteration waits for its turn here.
    turn: Arc<Mutex<()>>,
    /// Set by `shutdown()` to end a parked iteration.
    stopping: Arc<watch::Sender<bool>>,
    closing: ShutdownTask,
    name: String,
    stream: PyIdentifier,
    topic: PyIdentifier,
}

#[gen_stub_pymethods]
#[pymethods]
impl IggyGeoConsumer {
    /// Gets the name of the consumer group.
    fn name(&self) -> &str {
        &self.name
    }

    /// Gets the identifier of the stream of the topic in this cluster.
    fn stream(&self) -> PyIdentifier {
        self.stream.clone()
    }

    /// Gets the identifier of the topic in this cluster.
    fn topic(&self) -> PyIdentifier {
        self.topic.clone()
    }

    /// Stores the offset of a checkpoint that this consumer yielded, in the log that yielded it,
    /// as `IggyConsumer.commit()` does. It works also while an iteration waits for a message.
    /// Raises `IggyError` with `InvalidCommand` (3) for a checkpoint that no log of this consumer
    /// yielded, also one of a shadow topic that is gone, and the errors of
    /// `IggyConsumer.commit()`.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn commit<'a>(&self, py: Python<'a>, checkpoint: &Checkpoint) -> PyResult<Bound<'a, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let checkpoint = checkpoint.inner;
        future_into_py(py, async move {
            let commit = inner.lock().await.commit(checkpoint);
            commit.await.map_err(to_runtime_error)
        })
    }

    /// Counts a checkpoint that this consumer yielded under `CommitPolicy.Auto`, in the log that
    /// yielded it, as `IggyConsumer.mark()` does. Await it: a running `seek()` finishes first.
    /// Raises `IggyError` with `InvalidCommand` (3) without `CommitPolicy.Auto` and for a
    /// checkpoint that no log of this consumer yielded.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn mark<'a>(&self, py: Python<'a>, checkpoint: &Checkpoint) -> PyResult<Bound<'a, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let checkpoint = checkpoint.inner;
        future_into_py(py, async move {
            inner
                .lock()
                .await
                .mark(checkpoint)
                .map_err(to_runtime_error)
        })
    }

    /// Sets the next read position of `partition_id` in the log of `origin`, as
    /// `IggyConsumer.seek()` does. Take `origin` from the `GeoReadError` that stopped the
    /// partition.
    /// Raises `IggyError` with `InvalidCommand` (3) when the consumer reads no log of `origin`,
    /// with `InvalidConfiguration` (2) after `shutdown()`, and the errors of
    /// `IggyConsumer.seek()`.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn seek<'a>(
        &self,
        py: Python<'a>,
        origin: &GeoOrigin,
        partition_id: u32,
        start: &PollingStrategy,
    ) -> PyResult<Bound<'a, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let origin = origin.inner.clone();
        let start = start.inner;
        ensure_open()?;
        let mut stopping = self.stopping.subscribe();
        future_into_py(py, async move {
            let seek = async {
                let mut consumer = inner.lock().await;
                // A cancelled iteration whose end of wait waits for this lock would otherwise
                // let the other logs read and commit for as long as the seek retries.
                consumer.end_wait();
                consumer.seek(&origin, partition_id, start).await
            };
            // A seek can retry for as long as it has no owner to ask, and the shutdown needs
            // its lock.
            let stopped = stopping.wait_for(|stopping| *stopping);
            match select(pin!(stopped), pin!(seek)).await {
                Either::Left(_) => Err(to_runtime_error(IggyError::InvalidConfiguration)),
                Either::Right((sought, _)) => sought.map_err(to_runtime_error),
            }
        })
    }

    /// Shuts down the consumer of each log, as `IggyConsumer.shutdown()` does: each one stores
    /// what its commit policy says and leaves its group. It ends a parked iteration at once,
    /// which then raises `StopAsyncIteration`. Repeated calls are safe.
    /// Raises the first error of the shutdowns. Every log shuts down whatever the others return.
    #[gen_stub(override_return_type(type_repr="collections.abc.Awaitable[None]", imports=("collections.abc")))]
    fn shutdown<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyAny>> {
        future_into_py(py, self.shutting_down(py)?)
    }

    #[gen_stub(override_return_type(type_repr = "collections.abc.Awaitable[IggyGeoConsumer]", imports=("collections.abc")))]
    fn __aenter__(this: Py<Self>, py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        // A cancel while the entry waits would skip `__aexit__`, so this future is done already.
        let future = py
            .import("asyncio")?
            .call_method0("get_running_loop")?
            .call_method0("create_future")?;
        let _: Bound<'_, PyAny> = future.call_method1("set_result", (this,))?;
        Ok(future)
    }

    /// Shuts the consumer down as `shutdown()` does, also when the block raised.
    /// If both the block and shutdown fail, logs the shutdown error and propagates the block exception.
    #[gen_stub(override_return_type(type_repr = "collections.abc.Awaitable[builtins.bool]", imports=("collections.abc")))]
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        exc_type: &Bound<'_, PyAny>,
        _exc_value: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let body_failed = !exc_type.is_none();
        let shutting_down = self.shutting_down(py)?;
        future_into_py(py, async move {
            crate::consumer::finish_exit(shutting_down.await, body_failed, "Geo consumer shutdown")
        })
    }

    /// Asynchronously iterate over `GeoReceivedMessage`s of every log.
    /// Returns an async iterator that raises `StopAsyncIteration` after `shutdown()`, and a
    /// `GeoReadError` for an error of one log or of the search for shadow topics. The consumer
    /// stays usable after it and the other logs read on. Under `CommitPolicy.Auto`, a message
    /// counts as `IggyConsumer.iter_messages()` says.
    /// A cancelled iteration leaves its message for the next one.
    #[gen_stub(override_return_type(type_repr="collections.abc.AsyncIterator[GeoReceivedMessage]", imports=("collections.abc")))]
    fn iter_messages(&self) -> GeoReceivedMessageIterator {
        GeoReceivedMessageIterator {
            inner: Arc::clone(&self.inner),
            turn: Arc::clone(&self.turn),
            stopping: Arc::clone(&self.stopping),
        }
    }
}

impl IggyGeoConsumer {
    /// The shutdown runs in one shared task of its own, so a cancel of the awaiting coroutine,
    /// as asyncio does to `__aexit__` at the end of a program, does not leave a member in a
    /// group until its session ends, and every caller shares the same outcome.
    fn shutting_down(
        &self,
        py: Python<'_>,
    ) -> PyResult<impl Future<Output = PyResult<()>> + use<>> {
        let stopping = Arc::clone(&self.stopping);
        let inner = Arc::clone(&self.inner);
        self.closing.run(py, move || {
            let _: bool = stopping.send_replace(true);
            async move { inner.lock().await.shutdown().await }
        })
    }
}

#[pyclass]
pub struct GeoReceivedMessageIterator {
    inner: Arc<Mutex<RustIggyGeoConsumer>>,
    turn: Arc<Mutex<()>>,
    stopping: Arc<watch::Sender<bool>>,
}

#[pymethods]
impl GeoReceivedMessageIterator {
    // pyo3 builds no slot from an `async fn`, so the slot returns the coroutine of `_next`.
    fn __anext__<'a>(slf: &Bound<'a, Self>) -> PyResult<Bound<'a, PyAny>> {
        slf.call_method0("_next")
    }

    #[pyo3(name = "_next")]
    async fn next_message(&self) -> PyResult<GeoReceivedMessage> {
        ensure_open()?;
        let mut stopping = self.stopping.subscribe();
        on_event_loop(async {
            let next = async {
                let _turn = self.turn.lock().await;
                next_of(&self.inner).await
            };
            let stopped = stopping.wait_for(|stopping| *stopping);
            match select(pin!(next), pin!(stopped)).await {
                Either::Left((Some(Ok(received)), _)) => {
                    Python::attach(|py| GeoReceivedMessage::new(py, received))
                }
                Either::Left((Some(Err(error)), _)) => Err(to_geo_read_error(error)),
                Either::Left((None, _)) | Either::Right(_) => {
                    Err(PyStopAsyncIteration::new_err("No more messages"))
                }
            }
        })
        .await
    }

    const fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }
}

/// The next item of the consumer. It holds the consumer only during a poll, so a commit, a mark
/// or a seek can run while it waits.
async fn next_of(
    consumer: &Arc<Mutex<RustIggyGeoConsumer>>,
) -> Option<Result<RustGeoReceivedMessage, RustGeoReadError>> {
    let mut waiting = Waiting(Some(Arc::clone(consumer)));
    let mut locking = pin!(consumer.lock());
    poll_fn(|cx| {
        let mut locked = ready!(locking.as_mut().poll(cx));
        locking.set(consumer.lock());
        let polled = locked.poll_next_unpin(cx);
        drop(locked);
        if polled.is_ready() {
            waiting.0 = None;
        }
        polled
    })
    .await
}

/// Ends the wait of an iteration that the caller cancelled, so the consumer commits no message
/// that nobody asks for.
struct Waiting(Option<Arc<Mutex<RustIggyGeoConsumer>>>);

impl Drop for Waiting {
    fn drop(&mut self) {
        let Some(consumer) = self.0.take() else {
            return;
        };
        // A seek can hold the lock for long, and it ends the wait itself first.
        if is_forked_child() {
            return;
        }
        if let Ok(locked) = consumer.try_lock() {
            locked.end_wait();
            return;
        }
        spawn_if_same_process(async move { consumer.lock().await.end_wait() });
    }
}

/// The coroutine that builds the geo consumer and joins the group of the topic in this cluster.
pub fn opened_geo_consumer(
    py: Python<'_>,
    builder: IggyGeoConsumerBuilder,
) -> PyResult<Bound<'_, PyAny>> {
    let opener = GeoConsumerOpener(std::sync::Mutex::new(Some(builder)));
    Bound::new(py, opener)?.call_method0("_open")
}

#[pyclass]
struct GeoConsumerOpener(std::sync::Mutex<Option<IggyGeoConsumerBuilder>>);

#[pymethods]
impl GeoConsumerOpener {
    // On the event loop a finished open hands the consumer to Python in the same step, so a
    // cancel never drops a consumer that Python received and nobody holds.
    #[pyo3(name = "_open")]
    async fn open(&self) -> PyResult<IggyGeoConsumer> {
        ensure_open()?;
        let builder = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("the geo consumer was already opened"))?;
        let mut opening = Opening(Some(builder.build()));
        on_event_loop(async move {
            let consumer = opening.consumer()?;
            consumer.init().await.map_err(to_runtime_error)?;
            let name = consumer.name().to_owned();
            let stream = PyIdentifier::try_from(consumer.stream())?;
            let topic = PyIdentifier::try_from(consumer.topic())?;
            Ok(IggyGeoConsumer {
                name,
                stream,
                topic,
                inner: Arc::new(Mutex::new(opening.into_consumer()?)),
                turn: Arc::default(),
                stopping: Arc::new(watch::Sender::new(false)),
                closing: ShutdownTask::default(),
            })
        })
        .await
    }
}

/// A consumer that Python does not hold yet. When the caller cancels the open, or it fails, the
/// drop shuts the consumer down, because it can already be a member of a group.
struct Opening(Option<RustIggyGeoConsumer>);

impl Opening {
    fn consumer(&mut self) -> PyResult<&mut RustIggyGeoConsumer> {
        self.0.as_mut().ok_or_else(handed_over)
    }

    fn into_consumer(mut self) -> PyResult<RustIggyGeoConsumer> {
        self.0.take().ok_or_else(handed_over)
    }
}

impl Drop for Opening {
    fn drop(&mut self) {
        if let Some(mut consumer) = self.0.take() {
            spawn_if_same_process(async move {
                drop(consumer.shutdown().await);
            });
        }
    }
}

fn handed_over() -> PyErr {
    PyRuntimeError::new_err("the geo consumer was already handed over")
}
