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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError, Weak};

use futures::FutureExt;
use futures::future::Shared;
use iggy::prelude::{
    ConsumerGroupClient, IdKind, Identifier, IggyClient, IggyError, StreamClient, TopicClient,
};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3_async_runtimes::tokio::{get_current_loop, get_runtime};
use tokio::sync::{Mutex, oneshot};

use crate::client::to_runtime_error;
use crate::event_loop::{ensure_open, on_event_loop, spawn_if_same_process};

/// Cloneable error shared across all callers awaiting one close or shutdown task.
#[derive(Clone)]
enum CloseError {
    Iggy(IggyError),
    Task(String),
}

impl From<CloseError> for PyErr {
    fn from(error: CloseError) -> Self {
        match error {
            CloseError::Iggy(error) => to_runtime_error(error),
            CloseError::Task(message) => PyRuntimeError::new_err(message),
        }
    }
}

type SharedClose = Shared<Pin<Box<dyn Future<Output = Result<(), CloseError>> + Send>>>;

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
    pub fn run<F, S>(
        &self,
        py: Python<'_>,
        start: S,
    ) -> PyResult<impl Future<Output = PyResult<()>> + Send + use<F, S>>
    where
        S: FnOnce() -> F,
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
        Ok(async move { shared.await.map_err(PyErr::from) })
    }
}

type GroupKey = (Identifier, Identifier, Identifier);

type Turn = Mutex<Weak<AtomicBool>>;

#[derive(Default)]
struct Turns {
    groups: HashMap<GroupKey, Weak<Turn>>,
    until_sweep: usize,
}

#[derive(Default)]
pub struct GroupOpens(Arc<StdMutex<Turns>>);

impl GroupOpens {
    pub(crate) fn group(
        &self,
        client: &Arc<IggyClient>,
        stream: Identifier,
        topic: Identifier,
        group: Identifier,
    ) -> GroupOpen {
        GroupOpen {
            client: Arc::clone(client),
            key: (stream, topic, group),
            turns: Arc::clone(&self.0),
        }
    }
}

pub struct GroupOpen {
    client: Arc<IggyClient>,
    key: GroupKey,
    turns: Arc<StdMutex<Turns>>,
}

impl GroupOpen {
    pub(crate) async fn join(self) -> Result<(), IggyError> {
        let turn = self.turn().await?;
        let mut pending = turn.lock().await;
        let (stream, topic, group) = &self.key;
        self.client
            .join_consumer_group(stream, topic, group)
            .await?;
        *pending = Weak::new();
        drop(pending);
        Ok(())
    }

    pub(crate) async fn leave(self) -> Result<(), IggyError> {
        let turn = self.turn().await?;
        let mut pending = turn.lock().await;
        let (stream, topic, group) = &self.key;
        self.client
            .leave_consumer_group(stream, topic, group)
            .await?;
        *pending = Weak::new();
        drop(pending);
        Ok(())
    }

    async fn turn(&self) -> Result<Arc<Turn>, IggyError> {
        let (stream, topic, group) = &self.key;
        let mut key = self.key.clone();
        if stream.kind == IdKind::Numeric
            && let Some(found) = self.client.get_stream(stream).await?
        {
            key.0 = Identifier::named(&found.name)?;
        }
        if topic.kind == IdKind::Numeric
            && let Some(found) = self.client.get_topic(stream, topic).await?
        {
            key.1 = Identifier::named(&found.name)?;
        }
        if group.kind == IdKind::Numeric
            && let Some(found) = self.client.get_consumer_group(stream, topic, group).await?
        {
            key.2 = Identifier::named(&found.name)?;
        }
        let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
        if turns.until_sweep == 0 {
            turns.groups.retain(|_, turn| turn.strong_count() != 0);
            turns.until_sweep = turns.groups.capacity().max(16);
        }
        turns.until_sweep -= 1;
        let slot = turns.groups.entry(key).or_default();
        let turn = slot.upgrade().unwrap_or_else(|| {
            let turn = Arc::default();
            *slot = Arc::downgrade(&turn);
            turn
        });
        drop(turns);
        Ok(turn)
    }
}

#[derive(Clone, Default)]
pub struct GroupTurn(Option<Arc<Turn>>);

impl GroupTurn {
    pub(crate) async fn close(
        &self,
        close: impl Future<Output = Result<(), IggyError>>,
    ) -> Result<(), IggyError> {
        let Some(turn) = &self.0 else {
            return close.await;
        };
        let mut pending = turn.lock().await;
        let result = close.await;
        *pending = Weak::new();
        result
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
                let (value, turn, claim, cleanup) = if let Some(group) = group {
                    let turn = group.turn().await?;
                    let mut pending = turn.lock().await;
                    let (stream, topic, id) = &group.key;
                    let existing = group.client.sync_consumer_group(stream, topic, id).await?;
                    let value = open.await?;
                    if existing.is_none() && tx.is_closed() {
                        cleanup(value).await;
                        drop(pending);
                        return Ok(None);
                    }
                    let claim = if existing.is_none() {
                        let claim = Arc::new(AtomicBool::new(false));
                        *pending = Arc::downgrade(&claim);
                        Some(claim)
                    } else {
                        pending.upgrade()
                    };
                    drop(pending);
                    let cleanup = claim.is_some().then_some(cleanup);
                    (value, GroupTurn(Some(turn)), claim, cleanup)
                } else {
                    (open.await?, GroupTurn::default(), None, Some(cleanup))
                };
                Ok(Some(CleanupOnDrop {
                    value: Some(value),
                    cleanup,
                    turn,
                    claim,
                }))
            }
            .await;
            if let Some(result) = opened.transpose() {
                drop(tx.send(result));
            }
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
    turn: GroupTurn,
    claim: Option<Arc<AtomicBool>>,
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

    pub(crate) fn into_inner(mut self) -> PyResult<(T, GroupTurn)> {
        let value = self
            .value
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("resource was already handed over"))?;
        if let Some(claim) = &self.claim {
            claim.store(true, Ordering::Release);
        }
        Ok((value, std::mem::take(&mut self.turn)))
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
            let turn = self.turn.0.take();
            let claim = self.claim.take();
            spawn_if_same_process(async move {
                if let (Some(turn), Some(claim)) = (turn, claim) {
                    let pending = turn.lock().await;
                    if pending.ptr_eq(&Arc::downgrade(&claim))
                        && let Some(adopted) = Arc::into_inner(claim)
                        && !adopted.into_inner()
                    {
                        cleanup(value).await;
                    }
                } else {
                    cleanup(value).await;
                }
            });
        }
    }
}
