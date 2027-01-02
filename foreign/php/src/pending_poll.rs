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

use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ext_php_rs::{exception::PhpResult, php_class, php_impl, types::Zval};
use iggy::prelude::{IggyError, PolledMessages as RustPolledMessages};
use tokio::sync::watch;
use tokio::task::{JoinError, JoinHandle};

use crate::client::optional_unsigned;
use crate::error::to_php_exception;
use crate::receive_message::PolledMessages;
use crate::runtime::runtime;

const ENDED: &str = "the poll already ended";

/// Time to wait for the server's one definitive reply after requesting cancellation of an
/// in-flight binary committing poll before returning control to PHP.
const COMMITTING_CANCEL_TIMEOUT: Duration = Duration::from_secs(2);

type PollResult = Result<RustPolledMessages, IggyError>;
pub type PollTask = JoinHandle<PollResult>;

/// Cancels a committing poll through its server, which still answers it once.
pub struct CommittingCancel {
    signal: watch::Sender<bool>,
    /// Turned true only when the cancellation stopped an unsent poll or reached the server. An
    /// independent `TransientNotAccepted` leaves it false.
    triggered: Arc<AtomicBool>,
}

impl CommittingCancel {
    pub(crate) fn new() -> (Self, watch::Receiver<bool>) {
        let (signal, requested) = watch::channel(false);
        let cancel = Self {
            signal,
            triggered: Arc::new(AtomicBool::new(false)),
        };
        (cancel, requested)
    }

    pub(crate) fn triggered(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.triggered)
    }

    fn ended_poll(&self, joined: &Result<PollResult, JoinError>) -> bool {
        self.triggered.load(Ordering::Acquire)
            && matches!(joined, Ok(Err(IggyError::TransientNotAccepted)))
    }
}

enum PollState {
    Running {
        task: PollTask,
        cancel_committing: Option<CommittingCancel>,
    },
    /// A batch or error that arrived before or during `cancel()`, kept for one later `wait()`.
    Finished(Result<PollResult, JoinError>),
    Ended,
}

/// A poll that runs in the background, from `Client::startPollMessages()`. Wait for its batch in
/// steps, or cancel it. Destroying it cancels the poll. A finished poll with
/// `CommitPolicy::onRead()` skips its messages if nobody calls `wait()`.
#[php_class]
#[php(name = "Iggy\\PendingPoll")]
pub struct PendingPoll {
    state: PollState,
}

impl PendingPoll {
    pub(crate) const fn new(task: PollTask, cancel_committing: Option<CommittingCancel>) -> Self {
        Self {
            state: PollState::Running {
                task,
                cancel_committing,
            },
        }
    }
}

#[php_impl]
impl PendingPoll {
    /// The batch of the poll. Without `timeout_micros`, the call blocks until the poll ends.
    /// With it, the call returns null while the poll still runs. A deferred poll that found no
    /// message in its max wait returns an empty batch. A failed poll throws, and so does a call
    /// after the batch was returned or after an aborted poll was cancelled. If `cancel()` ran
    /// after the poll had already finished (or while a committing reply was already on its way),
    /// one subsequent `wait()` still returns that batch or throws its error.
    pub fn wait(&mut self, timeout_micros: Option<&Zval>) -> PhpResult<Option<PolledMessages>> {
        let timeout = optional_unsigned::<u64>(timeout_micros, "timeout_micros")?;
        let joined = match mem::replace(&mut self.state, PollState::Ended) {
            PollState::Ended => return Err(to_php_exception(ENDED)),
            PollState::Finished(joined) => joined,
            PollState::Running {
                mut task,
                cancel_committing,
            } => {
                // The timer needs the runtime context, so it is built inside `block_on`.
                let joined = runtime().block_on(async {
                    match timeout {
                        Some(micros) => {
                            tokio::time::timeout(Duration::from_micros(micros), &mut task)
                                .await
                                .ok()
                        }
                        None => Some((&mut task).await),
                    }
                });
                let Some(joined) = joined else {
                    self.state = PollState::Running {
                        task,
                        cancel_committing,
                    };
                    return Ok(None);
                };
                if cancel_committing.is_some_and(|cancel| cancel.ended_poll(&joined)) {
                    return Err(to_php_exception(ENDED));
                }
                joined
            }
        };
        joined
            .map_err(|error| to_php_exception(format!("the poll failed: {error}")))?
            .map(|batch| Some(PolledMessages::from(batch)))
            .map_err(to_php_exception)
    }

    /// Requests cancellation once. A completed poll keeps its result for one `wait()`.
    /// On binary transports a parked `onRead()` poll that accepts cancellation stores nothing.
    /// If the server can still commit, `cancel()` waits up to two seconds for its reply. A later
    /// `wait()` can still return the batch or report uncertainty until the original poll settles.
    /// Over HTTP cancellation stops the local wait. The server can still commit the offset.
    /// If progress is blocked, check the stored offset and use `abandonOperation()` to resume.
    pub fn cancel(&mut self) {
        let PollState::Running {
            task,
            cancel_committing,
        } = &mut self.state
        else {
            return;
        };
        let joined = if let Some(cancel) = cancel_committing
            && !task.is_finished()
        {
            if cancel.signal.send_replace(true) {
                return;
            }
            let Ok(result) = runtime()
                .block_on(async { tokio::time::timeout(COMMITTING_CANCEL_TIMEOUT, task).await })
            else {
                return;
            };
            result
        } else {
            task.abort();
            runtime().block_on(task)
        };
        let cancelled = cancel_committing
            .as_ref()
            .is_some_and(|cancel| cancel.ended_poll(&joined));
        self.state = match joined {
            _ if cancelled => PollState::Ended,
            Err(error) if error.is_cancelled() => PollState::Ended,
            result => PollState::Finished(result),
        };
    }
}

impl Drop for PendingPoll {
    fn drop(&mut self) {
        if let PollState::Running { task, .. } = &self.state {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use iggy::prelude::PartitionContext;

    use super::*;

    #[test]
    fn given_finished_poll_when_cancelled_should_preserve_batch_and_error_for_one_wait() {
        let batch = RustPolledMessages::new(PartitionContext::default(), 0, 5, 0, Vec::new());
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let task = runtime().spawn(async move {
            assert!(done_tx.send(()).is_ok());
            Ok(batch)
        });
        assert!(runtime().block_on(done_rx).is_ok());
        while !task.is_finished() {
            runtime().block_on(tokio::task::yield_now());
        }
        let mut poll = PendingPoll::new(task, None);

        poll.cancel();
        poll.cancel();
        assert!(matches!(poll.state, PollState::Finished(Ok(Ok(_)))));

        let (err_done_tx, err_done_rx) = tokio::sync::oneshot::channel();
        let err_task = runtime().spawn(async move {
            assert!(err_done_tx.send(()).is_ok());
            Err(IggyError::FetchProgressUncertain(42))
        });
        assert!(runtime().block_on(err_done_rx).is_ok());
        while !err_task.is_finished() {
            runtime().block_on(tokio::task::yield_now());
        }
        let mut err_poll = PendingPoll::new(err_task, None);

        err_poll.cancel();
        assert!(matches!(
            err_poll.state,
            PollState::Finished(Ok(Err(IggyError::FetchProgressUncertain(42))))
        ));
    }

    #[test]
    fn given_a_committing_reply_during_cancel_when_waiting_should_return_the_batch_once() {
        let (cancel, mut request) = CommittingCancel::new();
        let task = runtime().spawn(async move {
            request.changed().await.unwrap();
            Ok(RustPolledMessages::new(
                PartitionContext::default(),
                0,
                5,
                0,
                Vec::new(),
            ))
        });
        let mut poll = PendingPoll::new(task, Some(cancel));

        poll.cancel();
        assert!(matches!(poll.state, PollState::Finished(Ok(Ok(_)))));
        assert_eq!(poll.wait(None).unwrap().unwrap().current_offset(), 5);
        assert!(matches!(poll.state, PollState::Ended));
    }

    #[test]
    fn given_a_committing_task_panic_when_cancelling_should_keep_the_failure_for_wait() {
        let (cancel, mut request) = CommittingCancel::new();
        let task = runtime().spawn(async move {
            request.changed().await.unwrap();
            panic!("committing poll failed");
        });
        let mut poll = PendingPoll::new(task, Some(cancel));

        poll.cancel();
        assert!(matches!(&poll.state, PollState::Finished(Err(error)) if error.is_panic()));
    }

    #[test]
    fn given_a_late_committing_reply_when_cancel_times_out_should_keep_the_result_for_wait() {
        let (cancel, mut request) = CommittingCancel::new();
        let (reply, received) = tokio::sync::oneshot::channel();
        let task = runtime().spawn(async move {
            request.changed().await.unwrap();
            received.await.unwrap()
        });
        let mut poll = PendingPoll::new(task, Some(cancel));
        poll.cancel();
        poll.cancel();
        let batch = RustPolledMessages::new(PartitionContext::default(), 0, 5, 0, Vec::new());
        assert!(reply.send(Ok(batch)).is_ok());
        assert!(poll.wait(None).unwrap().is_some());
        assert!(matches!(poll.state, PollState::Ended));
    }

    #[test]
    fn given_a_refused_committing_poll_when_cancelled_should_end_only_a_triggered_cancellation() {
        for cancellation_reached_the_poll in [true, false] {
            let (cancel, mut request) = CommittingCancel::new();
            let triggered = cancel.triggered();
            let task = runtime().spawn(async move {
                request.changed().await.unwrap();
                triggered.store(cancellation_reached_the_poll, Ordering::Release);
                Err(IggyError::TransientNotAccepted)
            });
            let mut poll = PendingPoll::new(task, Some(cancel));

            poll.cancel();
            assert_eq!(
                matches!(poll.state, PollState::Ended),
                cancellation_reached_the_poll
            );
            assert!(poll.wait(None).is_err());
        }
    }

    #[test]
    fn given_running_non_committing_poll_when_cancelled_should_end_poll() {
        let task =
            runtime().spawn(async { pending::<Result<RustPolledMessages, IggyError>>().await });
        let mut poll = PendingPoll::new(task, None);

        poll.cancel();
        assert!(matches!(poll.state, PollState::Ended));
    }
}
