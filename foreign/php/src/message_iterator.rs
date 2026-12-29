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
use std::time::Duration;

use ext_php_rs::{exception::PhpResult, php_class, php_impl, zend::ce};
use futures::StreamExt;
use tokio::time::timeout;

use crate::consumer::{ConsumerHandle, lock_consumer};
use crate::error::to_php_exception;
use crate::receive_message::ReceiveMessage;
use crate::runtime::runtime;

/// Shared lazy iteration state for [`MessageIterator`] and `GeoMessageIterator`.
///
/// `next()` and `rewind()` never read ahead. The iterator checks for a message in
/// `valid()` and takes it in `current()`. This prevents wrappers like PHP's `LimitIterator`, which calls
/// `next()` after its last yielded element without calling `valid()`, from pulling and skipping
/// an unseen message.
pub struct LazyIteratorState<T> {
    slot: Slot<T>,
    key: u64,
}

enum Slot<T> {
    Unread,
    Yielded(T),
    Ended,
}

impl<T> LazyIteratorState<T> {
    pub(crate) const fn new() -> Self {
        Self {
            slot: Slot::Unread,
            key: 0,
        }
    }

    pub(crate) const fn key(&self) -> u64 {
        self.key
    }

    pub(crate) fn advance(&mut self) -> Option<T> {
        if let Slot::Yielded(item) = mem::replace(&mut self.slot, Slot::Unread) {
            self.key += 1;
            return Some(item);
        }
        None
    }

    pub(crate) fn valid(&mut self, probe: impl FnOnce() -> PhpResult<bool>) -> PhpResult<bool> {
        match self.slot {
            Slot::Yielded(_) => Ok(true),
            Slot::Ended => Ok(false),
            Slot::Unread => {
                self.slot = Slot::Ended;
                if probe()? {
                    self.slot = Slot::Unread;
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
        }
    }

    pub(crate) fn current(
        &mut self,
        poll: impl FnOnce() -> PhpResult<Option<T>>,
    ) -> PhpResult<Option<T>>
    where
        T: Clone,
    {
        if matches!(self.slot, Slot::Unread) {
            self.slot = Slot::Ended;
            if let Some(item) = poll()? {
                self.slot = Slot::Yielded(item);
            }
        }
        match &self.slot {
            Slot::Yielded(item) => Ok(Some(item.clone())),
            Slot::Unread | Slot::Ended => Ok(None),
        }
    }
}

#[php_class]
#[php(name = "Iggy\\MessageIterator")]
#[php(implements(ce = ce::iterator, stub = "\\Iterator"))]
pub struct MessageIterator {
    handle: Arc<ConsumerHandle>,
    idle_timeout: Option<Duration>,
    state: LazyIteratorState<ReceiveMessage>,
}

impl MessageIterator {
    pub(crate) const fn new(handle: Arc<ConsumerHandle>, idle_timeout: Option<Duration>) -> Self {
        Self {
            handle,
            idle_timeout,
            state: LazyIteratorState::new(),
        }
    }
}

#[php_impl]
impl MessageIterator {
    pub fn current(&mut self) -> PhpResult<Option<ReceiveMessage>> {
        let handle = &self.handle;
        let idle_timeout = self.idle_timeout;
        self.state.current(|| poll_consumer(handle, idle_timeout))
    }

    pub const fn key(&self) -> u64 {
        self.state.key()
    }

    // PHP's \Iterator contract fixes this method name, and the lazy state only marks
    // the current item done so the next valid() or current() reads on demand.
    pub fn next(&mut self) {
        if let Some(message) = self.state.advance()
            && let Ok(mut consumer) = self.handle.inner.try_lock()
        {
            consumer.finish_message(message.checkpoint);
        }
    }

    /// Starts a loop on the next unread message, moving past a message only if `current()`
    /// already handed it out, as a stream has no earlier messages to go back to.
    pub fn rewind(&mut self) {
        self.next();
    }

    pub fn valid(&mut self) -> PhpResult<bool> {
        let handle = &self.handle;
        let idle_timeout = self.idle_timeout;
        self.state.valid(|| {
            let mut consumer = lock_consumer(&handle.inner, "iterMessages()")?;
            if consumer.has_buffered_message() {
                return Ok(true);
            }
            let ready = runtime().block_on(async {
                match idle_timeout {
                    Some(duration) => timeout(duration, consumer.has_next_message())
                        .await
                        .ok()
                        .flatten(),
                    None => consumer.has_next_message().await,
                }
            });
            drop(consumer);
            ready
                .transpose()
                .map(|message| message.is_some())
                .map_err(to_php_exception)
        })
    }
}

fn poll_consumer(
    handle: &ConsumerHandle,
    idle_timeout: Option<Duration>,
) -> PhpResult<Option<ReceiveMessage>> {
    let mut consumer = lock_consumer(&handle.inner, "iterMessages()")?;
    if let Some(buffered) = consumer.try_next_buffered() {
        return Ok(Some(ReceiveMessage::from(buffered)));
    }
    let next = runtime().block_on(async {
        // An idle iteration ends without a message. The read is cancel safe, so a message
        // that arrives later stays in the consumer for the next one.
        match idle_timeout {
            Some(idle_timeout) => timeout(idle_timeout, consumer.next()).await.ok().flatten(),
            None => consumer.next().await,
        }
    });
    drop(consumer);
    next.transpose()
        .map_err(to_php_exception)
        .map(|message| message.map(ReceiveMessage::from))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;

    fn next_from(
        queue: &mut VecDeque<Result<Option<u32>, &'static str>>,
    ) -> PhpResult<Option<u32>> {
        match queue.pop_front() {
            Some(Ok(value)) => Ok(value),
            Some(Err(message)) => Err(to_php_exception(message)),
            None => Ok(None),
        }
    }

    #[test]
    fn given_limit_iterator_pattern_when_advancing_should_not_read_past_limit() {
        let mut queue = VecDeque::from([Ok(Some(0)), Ok(Some(1)), Ok(Some(2)), Ok(Some(3))]);
        let mut state = LazyIteratorState::new();

        // First LimitIterator(0, 2): rewind, valid, current, next, valid, current, next, stop.
        assert_eq!(state.advance(), None);
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(0));
        assert_eq!(state.key(), 0);
        assert_eq!(state.advance(), Some(0));
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(1));
        assert_eq!(state.key(), 1);
        assert_eq!(state.advance(), Some(1));

        // Message 2 must still be unread in the underlying stream.
        assert_eq!(queue.len(), 2);

        // Second LimitIterator(0, 2): resumes at message 2 with key 2.
        assert_eq!(state.advance(), None);
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(2));
        assert_eq!(state.key(), 2);
        assert_eq!(state.advance(), Some(2));
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(3));
        assert_eq!(state.key(), 3);
    }

    #[test]
    fn given_next_or_valid_before_rewind_when_starting_foreach_should_not_skip_first_message() {
        let mut queue = VecDeque::from([Ok(Some(10)), Ok(Some(11))]);
        let mut state = LazyIteratorState::new();

        assert_eq!(state.advance(), None);
        assert_eq!(queue.len(), 2, "next() must not read ahead");
        assert_eq!(state.advance(), None);
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(10));
        assert_eq!(state.key(), 0);

        let mut queue2 = VecDeque::from([Ok(Some(20)), Ok(Some(21))]);
        let mut state2 = LazyIteratorState::new();
        assert!(state2.valid(|| Ok(!queue2.is_empty())).unwrap());
        assert_eq!(state2.advance(), None);
        assert!(state2.valid(|| Ok(!queue2.is_empty())).unwrap());
        assert_eq!(state2.current(|| next_from(&mut queue2)).unwrap(), Some(20));
        assert_eq!(state2.key(), 0);
    }

    #[test]
    fn given_idle_timeout_when_polling_should_stay_invalid_until_next_or_rewind() {
        let mut queue = VecDeque::from([Ok(None), Ok(Some(99))]);
        let mut state = LazyIteratorState::new();

        assert_eq!(state.advance(), None);
        assert!(
            !state
                .valid(|| next_from(&mut queue).map(|item| item.is_some()))
                .unwrap()
        );
        assert!(
            !state.valid(|| Ok(!queue.is_empty())).unwrap(),
            "valid() must stay false until next() or rewind()"
        );
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), None);
        assert_eq!(queue.len(), 1);

        assert_eq!(state.advance(), None);
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(99));
    }

    #[test]
    fn given_conformance_pattern_without_valid_when_calling_next_then_current_should_read_lazily() {
        let mut queue = VecDeque::from([Ok(None), Ok(Some(7)), Ok(Some(8))]);
        let mut state = LazyIteratorState::new();

        assert_eq!(state.advance(), None);
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), None);
        assert_eq!(state.advance(), None);
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(7));
        assert_eq!(state.key(), 0);
        assert_eq!(state.advance(), Some(7));
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(8));
        assert_eq!(state.key(), 1);
    }
}
