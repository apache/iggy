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

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex, PoisonError, Weak};
use std::task::{Context, Poll};

use futures::FutureExt;
use futures::future::Shared;
use iggy::prelude::{ConsumerGroupClient, Identifier, IggyClient, IggyError};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_async_runtimes::tokio::{get_current_loop, get_runtime};
use tokio::sync::{Mutex, OwnedMutexGuard, oneshot};

use crate::client::to_runtime_error;
use crate::event_loop::{ensure_open, on_event_loop, spawn_if_same_process};

/// Cloneable error shared across all callers awaiting one close or shutdown task.
#[derive(Clone)]
enum CloseError {
    Iggy(IggyError),
    Task(String),
}

impl CloseError {
    fn into_py_err(self) -> PyErr {
        match self {
            Self::Iggy(error) => to_runtime_error(error),
            Self::Task(message) => PyRuntimeError::new_err(message),
        }
    }
}

type SharedClose = Shared<Pin<Box<dyn Future<Output = Result<(), CloseError>> + Send>>>;

/// Awaits the shared close or shutdown task and converts its error on the calling path.
pub struct ShutdownFuture(SharedClose);

impl Future for ShutdownFuture {
    type Output = PyResult<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0)
            .poll(cx)
            .map(|result| result.map_err(CloseError::into_py_err))
    }
}

/// Runs an object's terminal close or shutdown once on the Tokio runtime and shares its
/// completion and error across every concurrent, sequential, or retried caller.
#[derive(Clone, Default)]
pub struct ShutdownTask {
    state: Arc<StdMutex<Option<SharedClose>>>,
}

impl ShutdownTask {
    /// Starts the close task on the first call, or attaches to the existing one.
    ///
    /// Cancelling a caller drops its wait handle. The Tokio task still runs to completion.
    pub fn run<F>(&self, py: Python<'_>, start: impl FnOnce() -> F) -> PyResult<ShutdownFuture>
    where
        F: Future<Output = Result<(), IggyError>> + Send + 'static,
    {
        ensure_open()?;
        let _: Bound<'_, PyAny> = get_current_loop(py)?;
        let shared = {
            let mut slot = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            slot.get_or_insert_with(|| {
                let handle = get_runtime().spawn(start());
                let future: Pin<Box<dyn Future<Output = Result<(), CloseError>> + Send>> =
                    Box::pin(async move {
                        handle
                            .await
                            .map_err(|error| CloseError::Task(error.to_string()))?
                            .map_err(CloseError::Iggy)
                    });
                future.shared()
            })
            .clone()
        };
        Ok(ShutdownFuture(shared))
    }
}

type GroupKey = (Identifier, Identifier, Identifier);

#[derive(Default)]
pub struct GroupOpens(StdMutex<HashMap<GroupKey, Weak<Mutex<()>>>>);

impl GroupOpens {
    pub(crate) fn group(
        &self,
        client: &Arc<IggyClient>,
        stream: Identifier,
        topic: Identifier,
        group: Identifier,
    ) -> PyResult<GroupOpen> {
        ensure_open()?;
        let key = (stream, topic, group);
        let turn = {
            let mut turns = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            turns.retain(|_, turn| turn.strong_count() != 0);
            turns.get(&key).and_then(Weak::upgrade).unwrap_or_else(|| {
                let turn = Arc::default();
                let _: Option<_> = turns.insert(key.clone(), Arc::downgrade(&turn));
                turn
            })
        };
        Ok(GroupOpen {
            client: Arc::clone(client),
            key,
            turn,
        })
    }
}

pub struct GroupOpen {
    client: Arc<IggyClient>,
    key: GroupKey,
    turn: Arc<Mutex<()>>,
}

impl GroupOpen {
    pub(crate) async fn join(self) -> Result<(), IggyError> {
        let _turn = self.turn.lock().await;
        let (stream, topic, group) = &self.key;
        self.client.join_consumer_group(stream, topic, group).await
    }

    pub(crate) async fn leave(self) -> Result<(), IggyError> {
        let _turn = self.turn.lock().await;
        let (stream, topic, group) = &self.key;
        self.client.leave_consumer_group(stream, topic, group).await
    }

    async fn acquire(self) -> Result<(OwnedMutexGuard<()>, bool), IggyError> {
        let turn = self.turn.lock_owned().await;
        let (stream, topic, group) = &self.key;
        let existing = self
            .client
            .sync_consumer_group(stream, topic, group)
            .await?;
        Ok((turn, existing.is_none()))
    }
}

/// Carries the cleanup guard through the channel until Python can accept the resource.
pub async fn run_guarded_open<T, F, C, CF>(
    group: Option<GroupOpen>,
    open: F,
    cleanup: C,
) -> PyResult<CleanupOnDrop<T, C, CF>>
where
    T: Send + 'static,
    F: Future<Output = Result<T, IggyError>> + Send + 'static,
    C: FnOnce(T) -> CF + Send + 'static,
    CF: Future<Output = ()> + Send + 'static,
{
    on_event_loop(async move {
        let (tx, rx) = oneshot::channel();
        drop(get_runtime().spawn(async move {
            let opened = async {
                let (turn, cleanup) = match group {
                    Some(group) => {
                        let (turn, needs_join) = group.acquire().await?;
                        (Some(turn), needs_join.then_some(cleanup))
                    }
                    None => (None, Some(cleanup)),
                };
                let value = open.await?;
                Ok(CleanupOnDrop {
                    value: Some(value),
                    cleanup,
                    turn,
                })
            }
            .await;
            drop(tx.send(opened));
        }));
        rx.await
            .map_err(|_| PyRuntimeError::new_err("open task ended without a result"))?
            .map_err(to_runtime_error)
    })
    .await
}

/// Cleans up an opened resource if post-open conversion fails before returning it to Python.
pub struct CleanupOnDrop<T, C, CF>
where
    T: Send + 'static,
    C: FnOnce(T) -> CF + Send + 'static,
    CF: Future<Output = ()> + Send + 'static,
{
    value: Option<T>,
    cleanup: Option<C>,
    turn: Option<OwnedMutexGuard<()>>,
}

impl<T, C, CF> CleanupOnDrop<T, C, CF>
where
    T: Send + 'static,
    C: FnOnce(T) -> CF + Send + 'static,
    CF: Future<Output = ()> + Send + 'static,
{
    pub fn as_ref(&self) -> PyResult<&T> {
        self.value
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("resource was already handed over"))
    }

    pub fn into_inner(mut self) -> PyResult<T> {
        drop(self.cleanup.take());
        self.value
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("resource was already handed over"))
    }
}

impl<T, C, CF> Drop for CleanupOnDrop<T, C, CF>
where
    T: Send + 'static,
    C: FnOnce(T) -> CF + Send + 'static,
    CF: Future<Output = ()> + Send + 'static,
{
    fn drop(&mut self) {
        if let (Some(value), Some(cleanup)) = (self.value.take(), self.cleanup.take()) {
            let turn = self.turn.take();
            spawn_if_same_process(async move {
                cleanup(value).await;
                drop(turn);
            });
        }
    }
}
