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
/// A probe lets `next()` skip one item without `current()`. After a yielded item, `next()` never reads ahead, so a `LimitIterator` leaves the following message untouched.
pub struct LazyIteratorState<T> {
    slot: Slot<T>,
    key: u64,
}

enum Slot<T> {
    Unread,
    Probed,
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

    pub(crate) fn advance(
        &mut self,
        take_probed: impl FnOnce() -> PhpResult<Option<T>>,
    ) -> PhpResult<Option<T>> {
        if matches!(self.slot, Slot::Probed) {
            self.slot = Slot::Ended;
            if let Some(item) = take_probed()? {
                self.slot = Slot::Yielded(item);
            }
        }
        Ok(self.rewind())
    }

    pub(crate) fn rewind(&mut self) -> Option<T> {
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
            Slot::Unread | Slot::Probed => {
                self.slot = Slot::Ended;
                if probe()? {
                    self.slot = Slot::Probed;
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
        if matches!(self.slot, Slot::Unread | Slot::Probed) {
            self.slot = Slot::Ended;
            if let Some(item) = poll()? {
                self.slot = Slot::Yielded(item);
            }
        }
        match &self.slot {
            Slot::Yielded(item) => Ok(Some(item.clone())),
            Slot::Unread | Slot::Probed | Slot::Ended => Ok(None),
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
    fn finish(&self, message: Option<ReceiveMessage>) {
        if let Some(message) = message
            && let Ok(mut consumer) = self.handle.inner.try_lock()
        {
            consumer.finish_message(message.checkpoint);
        }
    }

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

    pub fn next(&mut self) -> PhpResult {
        let message = self.state.advance(|| {
            let mut consumer = lock_consumer(&self.handle.inner, "iterMessages()")?;
            Ok(consumer.try_next_buffered().map(ReceiveMessage::from))
        })?;
        self.finish(message);
        Ok(())
    }

    /// Starts a loop on the next unread message, moving past a message only if `current()`
    /// already handed it out, as a stream has no earlier messages to go back to.
    pub fn rewind(&mut self) {
        let message = self.state.rewind();
        self.finish(message);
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
                        .unwrap_or_else(|_| {
                            let _: bool = consumer.end_wait();
                            None
                        }),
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
            Some(idle_timeout) => {
                timeout(idle_timeout, consumer.next())
                    .await
                    .unwrap_or_else(|_| {
                        let _: bool = consumer.end_wait();
                        None
                    })
            }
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
        assert_eq!(state.rewind(), None);
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(0));
        assert_eq!(state.key(), 0);
        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), Some(0));
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(1));
        assert_eq!(state.key(), 1);
        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), Some(1));

        // Message 2 must still be unread in the underlying stream.
        assert_eq!(queue.len(), 2);

        // Second LimitIterator(0, 2): resumes at message 2 with key 2.
        assert_eq!(state.rewind(), None);
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(2));
        assert_eq!(state.key(), 2);
        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), Some(2));
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(3));
        assert_eq!(state.key(), 3);
    }

    #[test]
    fn given_next_or_valid_before_rewind_when_starting_foreach_should_not_skip_first_message() {
        let mut queue = VecDeque::from([Ok(Some(10)), Ok(Some(11))]);
        let mut state = LazyIteratorState::new();

        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), None);
        assert_eq!(queue.len(), 2, "next() must not read ahead");
        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), None);
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(10));
        assert_eq!(state.key(), 0);

        let mut queue2 = VecDeque::from([Ok(Some(20)), Ok(Some(21))]);
        let mut state2 = LazyIteratorState::new();
        assert!(state2.valid(|| Ok(!queue2.is_empty())).unwrap());
        assert_eq!(state2.rewind(), None);
        assert!(state2.valid(|| Ok(!queue2.is_empty())).unwrap());
        assert_eq!(state2.current(|| next_from(&mut queue2)).unwrap(), Some(20));
        assert_eq!(state2.key(), 0);
    }

    #[test]
    fn given_a_probed_message_when_advancing_without_current_should_consume_it_once() {
        let mut queue = VecDeque::from([Ok(Some(20)), Ok(Some(21))]);
        let mut state = LazyIteratorState::new();

        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), Some(20));
        assert_eq!(state.key(), 1);
        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), None);
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(21));
        assert_eq!(state.key(), 1);
    }

    #[test]
    fn given_idle_timeout_when_polling_should_stay_invalid_until_next_or_rewind() {
        let mut queue = VecDeque::from([Ok(None), Ok(Some(99))]);
        let mut state = LazyIteratorState::new();

        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), None);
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

        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), None);
        assert!(state.valid(|| Ok(!queue.is_empty())).unwrap());
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(99));
    }

    #[test]
    fn given_conformance_pattern_without_valid_when_calling_next_then_current_should_read_lazily() {
        let mut queue = VecDeque::from([Ok(None), Ok(Some(7)), Ok(Some(8))]);
        let mut state = LazyIteratorState::new();

        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), None);
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), None);
        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), None);
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(7));
        assert_eq!(state.key(), 0);
        assert_eq!(state.advance(|| next_from(&mut queue)).unwrap(), Some(7));
        assert_eq!(state.current(|| next_from(&mut queue)).unwrap(), Some(8));
        assert_eq!(state.key(), 1);
    }
}
