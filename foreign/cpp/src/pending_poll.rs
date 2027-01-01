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

use iggy::prelude::{IggyError, PolledMessages as RustPolledMessages};
use tokio::sync::{Mutex, watch};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;

use crate::{RUNTIME, ffi, messages::PolledBatch};

const ENDED: &str = "the poll already ended";
const CANCELLED: &str = "the poll was cancelled";
/// Bounds how long `cancel()` waits for a committing poll's definitive reply from the server.
const COMMITTING_CANCEL_TIMEOUT: Duration = Duration::from_secs(2);

type PollTask = JoinHandle<Result<RustPolledMessages, IggyError>>;

enum PollState {
    Running(PollTask),
    Finished(Result<RustPolledMessages, IggyError>),
    Ended,
}

/// The C++ handle of a poll that runs on the runtime.
///
/// Cancelling a non-committing poll aborts its task. Cancelling a committing poll signals
/// `CANCEL_COMMITTING` so an unsent poll aborts before dispatch and a parked binary poll sends
/// its server cancel frame while preserving the server's one definitive reply. Over HTTP there is
/// no server-side cancel frame, so an already-submitted `OnRead` HTTP poll stays alive for one
/// `wait()` instead of discarding a committed reply. Independent errors (including an admission
/// timeout returning `TransientNotAccepted` before cancellation) are distinguished via
/// `cancel_triggered` and preserved for one `wait()`.
pub struct PendingPoll {
    state: Mutex<PollState>,
    // Signalled without `state`, so `cancel()` wakes a concurrent `wait()` at once.
    cancel_committing: Option<watch::Sender<bool>>,
    // Turned true only when cancellation actually cut short dispatch or sent a server cancel.
    cancel_triggered: Option<Arc<AtomicBool>>,
    // Aborts without `state`, so `cancel()` on a non-committing poll or `Drop` never blocks.
    abort: AbortHandle,
}

impl PendingPoll {
    pub(crate) fn new(
        task: PollTask,
        cancel_committing: Option<(watch::Sender<bool>, Arc<AtomicBool>)>,
    ) -> Self {
        let (cancel_committing, cancel_triggered) = cancel_committing.unzip();
        Self {
            abort: task.abort_handle(),
            cancel_committing,
            cancel_triggered,
            state: Mutex::new(PollState::Running(task)),
        }
    }

    fn was_cancelled_by_signal(&self) -> bool {
        self.cancel_triggered
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    }

    pub fn wait(
        &self,
        timeout_micros: u64,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Box<PolledBatch>, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let deadline = Instant::now() + Duration::from_micros(timeout_micros);
            let Ok(mut state) = tokio::time::timeout_at(deadline, self.state.lock()).await else {
                return Ok(not_ready());
            };
            match mem::replace(&mut *state, PollState::Ended) {
                PollState::Ended => Err(format!("Could not wait for the poll: {ENDED}")),
                PollState::Finished(polled) => convert_polled(polled, error_info),
                PollState::Running(mut task) => {
                    let Ok(joined) = tokio::time::timeout_at(deadline, &mut task).await else {
                        *state = PollState::Running(task);
                        return Ok(not_ready());
                    };
                    let cancelled = self.was_cancelled_by_signal();
                    match joined {
                        Ok(Err(IggyError::TransientNotAccepted)) if cancelled => {
                            Err(format!("Could not poll messages: {CANCELLED}"))
                        }
                        Ok(polled) => convert_polled(polled, error_info),
                        Err(error) if error.is_cancelled() => {
                            Err(format!("Could not poll messages: {CANCELLED}"))
                        }
                        Err(error) => Err(format!("Could not poll messages: {error}")),
                    }
                }
            }
        })
    }

    pub fn cancel(&self) {
        if let Some(signal) = &self.cancel_committing {
            let already_cancelled = signal.send_replace(true);
            RUNTIME.block_on(async {
                let deadline = Instant::now() + COMMITTING_CANCEL_TIMEOUT;
                let Ok(mut state) = tokio::time::timeout_at(deadline, self.state.lock()).await
                else {
                    return;
                };
                if already_cancelled {
                    if let PollState::Running(task) = &mut *state
                        && task.is_finished()
                    {
                        let joined = task.await;
                        *state = finish_committing(joined, self.was_cancelled_by_signal());
                    }
                    return;
                }
                if let PollState::Running(task) = &mut *state
                    && let Ok(joined) = tokio::time::timeout_at(deadline, task).await
                {
                    *state = finish_committing(joined, self.was_cancelled_by_signal());
                }
            });
            return;
        }
        if !self.abort.is_finished() {
            self.abort.abort();
        }
        RUNTIME.block_on(async {
            let mut state = self.state.lock().await;
            if matches!(*state, PollState::Running(_))
                && let PollState::Running(task) = mem::replace(&mut *state, PollState::Ended)
            {
                *state = task.await.map_or(PollState::Ended, PollState::Finished);
            }
        });
    }
}

fn finish_committing(
    joined: Result<Result<RustPolledMessages, IggyError>, tokio::task::JoinError>,
    cancelled_by_signal: bool,
) -> PollState {
    match joined {
        Ok(Err(IggyError::TransientNotAccepted)) if cancelled_by_signal => PollState::Ended,
        Ok(polled) => PollState::Finished(polled),
        Err(_) => PollState::Ended,
    }
}

fn not_ready() -> Box<PolledBatch> {
    Box::new(PolledBatch::empty())
}

fn convert_polled(
    polled: Result<RustPolledMessages, IggyError>,
    error_info: &mut ffi::ErrorInfo,
) -> Result<Box<PolledBatch>, String> {
    match polled {
        Ok(batch) => Ok(Box::new(PolledBatch::new(batch))),
        Err(error) => {
            error_info.record(&error);
            Err(format!("Could not poll messages: {error}"))
        }
    }
}

impl Drop for PendingPoll {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy::prelude::PartitionContext;
    use std::future::pending;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn given_a_parked_poll_when_cancelled_should_end_it_and_refuse_a_later_wait() {
        let task = RUNTIME.spawn(pending::<Result<RustPolledMessages, IggyError>>());
        let poll = PendingPoll::new(task, None);
        let mut error_info = ffi::ErrorInfo::default();

        let outcome = poll
            .wait(1_000, &mut error_info)
            .expect("a running poll times out");
        assert!(!outcome.is_present(), "a parked poll must not be ready");

        poll.cancel();
        poll.cancel();
        let refused = poll.wait(1_000, &mut error_info).err();
        assert_eq!(
            refused.as_deref(),
            Some("Could not wait for the poll: the poll already ended")
        );
    }

    #[test]
    fn given_a_finished_poll_when_waited_should_return_its_batch_once() {
        let task = RUNTIME.spawn(async { Ok(RustPolledMessages::empty()) });
        let poll = PendingPoll::new(task, None);
        let mut error_info = ffi::ErrorInfo::default();

        let outcome = poll
            .wait(5_000_000, &mut error_info)
            .expect("a finished poll returns its batch");
        assert!(outcome.is_present(), "a finished poll must be ready");
        assert_eq!(outcome.len(), 0);
        assert!(poll.wait(1_000, &mut error_info).is_err());
    }

    #[test]
    fn given_a_failed_poll_when_waited_should_record_its_error() {
        let task = RUNTIME.spawn(async { Err(IggyError::InvalidConfiguration) });
        let poll = PendingPoll::new(task, None);
        let mut error_info = ffi::ErrorInfo::default();

        assert!(poll.wait(5_000_000, &mut error_info).is_err());
        assert_eq!(error_info.kind, "invalid_configuration");
    }

    #[test]
    fn given_a_finished_poll_when_cancelled_should_keep_batch_and_error_for_one_wait() {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let task = RUNTIME.spawn(async move {
            assert!(done_tx.send(()).is_ok());
            Ok(RustPolledMessages::empty())
        });
        RUNTIME.block_on(done_rx).unwrap();
        while !task.is_finished() {
            RUNTIME.block_on(tokio::task::yield_now());
        }
        let poll = PendingPoll::new(task, None);
        let mut error_info = ffi::ErrorInfo::default();

        poll.cancel();
        poll.cancel();
        let outcome = poll
            .wait(1_000, &mut error_info)
            .expect("a finished poll must still deliver its batch after cancel");
        assert!(outcome.is_present());
        assert!(poll.wait(1_000, &mut error_info).is_err());

        let (err_tx, err_rx) = tokio::sync::oneshot::channel();
        let err_task = RUNTIME.spawn(async move {
            assert!(err_tx.send(()).is_ok());
            Err(IggyError::FetchProgressUncertain(42))
        });
        RUNTIME.block_on(err_rx).unwrap();
        while !err_task.is_finished() {
            RUNTIME.block_on(tokio::task::yield_now());
        }
        let err_poll = PendingPoll::new(err_task, None);
        err_poll.cancel();
        assert!(err_poll.wait(1_000, &mut error_info).is_err());
        assert_eq!(error_info.kind, "fetch_progress_uncertain");
        assert!(error_info.has_operation_id);
        assert_eq!(error_info.operation_id, 42);
    }

    #[test]
    fn given_a_committing_poll_in_flight_when_cancelled_concurrently_with_wait_should_deliver_the_batch()
     {
        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let triggered_task = Arc::clone(&triggered);
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let task = RUNTIME.spawn(async move {
            cancel_rx.changed().await.unwrap();
            triggered_task.store(true, Ordering::Release);
            reply_rx.await.unwrap()
        });
        let poll = Arc::new(PendingPoll::new(task, Some((cancel_tx, triggered))));

        let waiter_poll = Arc::clone(&poll);
        let waiter = thread::spawn(move || {
            let mut info = ffi::ErrorInfo::default();
            waiter_poll.wait(5_000_000, &mut info)
        });

        let canceller_poll = Arc::clone(&poll);
        let canceller = thread::spawn(move || {
            canceller_poll.cancel();
        });

        let batch = RustPolledMessages::new(PartitionContext::default(), 0, 5, 0, Vec::new());
        assert!(reply_tx.send(Ok(batch)).is_ok());

        canceller.join().unwrap();
        let outcome = waiter
            .join()
            .unwrap()
            .expect("concurrent wait must receive the batch that arrived during cancel");
        assert!(outcome.is_present());
        assert_eq!(outcome.current_offset(), 5);
    }

    #[test]
    fn given_a_committing_poll_cancelled_without_reply_when_waited_should_report_ended() {
        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let triggered_task = Arc::clone(&triggered);
        let task = RUNTIME.spawn(async move {
            cancel_rx.changed().await.unwrap();
            triggered_task.store(true, Ordering::Release);
            Err(IggyError::TransientNotAccepted)
        });
        let poll = PendingPoll::new(task, Some((cancel_tx, triggered)));
        let mut info = ffi::ErrorInfo::default();

        poll.cancel();
        poll.cancel();
        let refused = poll.wait(1_000, &mut info).err();
        assert_eq!(
            refused.as_deref(),
            Some("Could not wait for the poll: the poll already ended")
        );
    }

    #[test]
    fn given_an_independent_transient_not_accepted_when_cancelled_twice_should_preserve_error_for_one_wait()
     {
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let task = RUNTIME.spawn(async move {
            assert!(done_tx.send(()).is_ok());
            Err(IggyError::TransientNotAccepted)
        });
        RUNTIME.block_on(done_rx).unwrap();
        while !task.is_finished() {
            RUNTIME.block_on(tokio::task::yield_now());
        }
        let poll = PendingPoll::new(task, Some((cancel_tx, triggered)));
        let mut info = ffi::ErrorInfo::default();

        poll.cancel();
        poll.cancel();

        assert!(poll.wait(1_000, &mut info).is_err());
        assert_eq!(
            info.code,
            IggyError::TransientNotAccepted.as_code(),
            "first wait must preserve independent TransientNotAccepted (58)"
        );
        assert_eq!(info.kind, "transient_not_accepted");

        let second = poll.wait(1_000, &mut info).err();
        assert_eq!(
            second.as_deref(),
            Some("Could not wait for the poll: the poll already ended")
        );
    }

    #[test]
    fn given_an_independent_transient_not_accepted_with_concurrent_waiter_should_preserve_code_58()
    {
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        let triggered = Arc::new(AtomicBool::new(false));
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let task = RUNTIME.spawn(async move {
            release_rx.await.unwrap();
            Err(IggyError::TransientNotAccepted)
        });
        let poll = Arc::new(PendingPoll::new(task, Some((cancel_tx, triggered))));

        let waiter_poll = Arc::clone(&poll);
        let waiter = thread::spawn(move || {
            let mut info = ffi::ErrorInfo::default();
            let result = waiter_poll.wait(5_000_000, &mut info);
            (result, info)
        });

        let canceller_poll = Arc::clone(&poll);
        let canceller = thread::spawn(move || {
            canceller_poll.cancel();
        });

        assert!(release_tx.send(()).is_ok());
        canceller.join().unwrap();
        let (result, info) = waiter.join().unwrap();
        assert!(result.is_err());
        assert_eq!(info.code, IggyError::TransientNotAccepted.as_code());
        assert_eq!(info.kind, "transient_not_accepted");
    }
}
