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

//! Node-wide cap on open client sockets.
//!
//! Shard 0 accepts every client socket, but the owning shard closes it. Each
//! socket therefore carries a [`ConnectionPermit`] to its owning shard, and
//! the permit frees its slot on drop.
//!
//! One slot stands for one file descriptor. A shared memory link has no
//! client socket and holds many descriptors, so its permit takes one slot
//! for each of them.
//!
//! One node runs per process. Its cap uses a single static counter. After
//! delegation the permit also holds the gauge of the shard serving the socket.

use prometheus_client::metrics::gauge::Gauge;
use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tracing::warn;

/// Shortest interval between two refusal warnings. A client that reconnects
/// in a loop would otherwise log one line per attempt.
const REFUSAL_LOG_INTERVAL: Duration = Duration::from_secs(10);

static LIVE_CONNECTIONS: AtomicUsize = AtomicUsize::new(0);

/// The open client sockets of the node, capped at `max`.
///
/// Owned by shard 0, where every client accept runs.
#[derive(Debug)]
pub struct ConnectionCap {
    max: Option<NonZeroUsize>,
    last_refusal_log: Cell<Option<Instant>>,
    refused_since_log: Cell<u64>,
}

impl ConnectionCap {
    /// A cap of `max` open sockets. `None` counts sockets and refuses none.
    #[must_use]
    pub const fn new(max: Option<NonZeroUsize>) -> Self {
        Self {
            max,
            last_refusal_log: Cell::new(None),
            refused_since_log: Cell::new(0),
        }
    }

    /// Slots that the permits of this process hold now. A socket holds one
    /// slot, and a shared memory link holds one for each of its descriptors.
    #[must_use]
    pub fn live(&self) -> usize {
        LIVE_CONNECTIONS.load(Ordering::Relaxed)
    }

    /// Take a slot for a socket that was just accepted, or `None` at the
    /// cap. The caller closes a refused socket by dropping it.
    pub fn try_acquire(&self) -> Option<ConnectionPermit> {
        self.try_acquire_slots(NonZeroUsize::MIN)
    }

    /// Take `slots` slots for one connection that holds that many file
    /// descriptors, or `None` if the cap has fewer free. It takes all of
    /// them or none.
    pub fn try_acquire_slots(&self, slots: NonZeroUsize) -> Option<ConnectionPermit> {
        if let Some(max) = self.max.map(NonZeroUsize::get) {
            let admitted =
                LIVE_CONNECTIONS.try_update(Ordering::Relaxed, Ordering::Relaxed, |live| {
                    live.checked_add(slots.get()).filter(|&taken| taken <= max)
                });
            if let Err(live) = admitted {
                self.log_refusal(live, max, Instant::now());
                return None;
            }
        } else {
            let _: usize = LIVE_CONNECTIONS.fetch_add(slots.get(), Ordering::Relaxed);
        }
        Some(ConnectionPermit { slots, shard: None })
    }

    fn log_refusal(&self, live: usize, max: usize, now: Instant) {
        let refused = self.refused_since_log.get() + 1;
        if self
            .last_refusal_log
            .get()
            .is_some_and(|last| now.duration_since(last) < REFUSAL_LOG_INTERVAL)
        {
            self.refused_since_log.set(refused);
            return;
        }
        self.last_refusal_log.set(Some(now));
        self.refused_since_log.set(0);
        warn!(
            live,
            connections_max = max,
            refused,
            "message_bus.connections_max reached, closing new client connections"
        );
    }
}

/// The slot of one open client socket in the [`ConnectionCap`], or the
/// slots of one shared memory link.
///
/// It travels with the socket to the owning shard and must drop only after
/// the socket closes: dropping it frees the slot.
#[derive(Debug)]
#[must_use = "dropping the permit frees the slot at once"]
pub struct ConnectionPermit {
    slots: NonZeroUsize,
    shard: Option<Gauge>,
}

impl ConnectionPermit {
    /// # Panics
    ///
    /// Panics if the socket already has an assigned shard.
    pub fn on_shard(mut self, gauge: &Gauge) -> Self {
        assert!(self.shard.is_none(), "socket already assigned to a shard");
        self.shard = Some(gauge.clone());
        let _: i64 = gauge.inc();
        self
    }
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        if let Some(shard) = &self.shard {
            let _: i64 = shard.dec();
        }
        let _: usize = LIVE_CONNECTIONS.fetch_sub(self.slots.get(), Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use server_common::tracing_capture::{LoggedEvent, logged_events};
    use tracing::Level;

    const REFUSAL_MESSAGE: &str =
        "message_bus.connections_max reached, closing new client connections";
    const LINK_SLOTS: NonZeroUsize = NonZeroUsize::new(3).unwrap();

    fn refusal_warnings(events: &[LoggedEvent]) -> Vec<(Level, [Option<&str>; 3])> {
        events
            .iter()
            .filter(|event| event.field("message") == Some(REFUSAL_MESSAGE))
            .map(|event| {
                (
                    event.level,
                    [
                        event.field("live"),
                        event.field("connections_max"),
                        event.field("refused"),
                    ],
                )
            })
            .collect()
    }

    #[test]
    fn given_refusals_when_logging_should_warn_at_most_once_per_interval() {
        let cap = ConnectionCap::new(NonZeroUsize::new(2));
        let first = Instant::now();
        let just_before = first
            + REFUSAL_LOG_INTERVAL
                .checked_sub(Duration::from_nanos(1))
                .expect("the interval is longer than 1 ns");
        let at_interval = first + REFUSAL_LOG_INTERVAL;

        let events = logged_events(|| cap.log_refusal(2, 2, first));
        assert_eq!(
            refusal_warnings(&events),
            [(Level::WARN, [Some("2"), Some("2"), Some("1")])],
            "the first refusal warns"
        );

        let just_before_events = logged_events(|| cap.log_refusal(2, 2, just_before));
        assert_eq!(
            refusal_warnings(&just_before_events),
            [],
            "a refusal 1 ns before the interval ends is only counted"
        );

        let at_interval_events = logged_events(|| cap.log_refusal(3, 2, at_interval));
        assert_eq!(
            refusal_warnings(&at_interval_events),
            [(Level::WARN, [Some("3"), Some("2"), Some("2")])],
            "a refusal at the end of the interval warns with both refusals since the last warning"
        );
    }

    // The IPC listener tests take slots from the same process-wide counter.
    #[test]
    #[serial_test::serial(connection_cap)]
    fn given_cap_when_sockets_open_and_close_should_count_every_permit() {
        let cap = ConnectionCap::new(NonZeroUsize::new(2));
        let first = cap.try_acquire().expect("the first slot is free");
        let second = cap.try_acquire().expect("the second slot is free");
        assert!(
            cap.try_acquire().is_none(),
            "the cap refuses a third socket"
        );
        assert_eq!(cap.live(), 2);

        drop(first);
        assert_eq!(cap.live(), 1);
        let third = cap.try_acquire().expect("a dropped permit frees its slot");

        std::thread::spawn(move || drop(second))
            .join()
            .expect("the dropping thread exits");
        assert_eq!(
            cap.live(),
            1,
            "a permit dropped on another shard frees its slot"
        );
        drop(third);

        let link_cap = ConnectionCap::new(LINK_SLOTS.checked_add(1));
        let socket = link_cap.try_acquire().expect("the first slot is free");
        let link = link_cap
            .try_acquire_slots(LINK_SLOTS)
            .expect("a link that fills the cap exactly is admitted");
        assert_eq!(
            link_cap.live(),
            1 + LINK_SLOTS.get(),
            "a link takes all of its slots"
        );
        drop(link);
        assert_eq!(link_cap.live(), 1, "a dropped link frees all of its slots");

        let other_socket = link_cap.try_acquire().expect("the second slot is free");
        assert!(
            link_cap.try_acquire_slots(LINK_SLOTS).is_none(),
            "the cap refuses a link that is one slot too large"
        );
        assert_eq!(link_cap.live(), 2, "a refused link takes no slot");
        drop((socket, other_socket));

        let uncapped = ConnectionCap::new(None);
        let permits: Vec<_> = (0..1000).map(|_| uncapped.try_acquire()).collect();
        assert!(permits.iter().all(Option::is_some));
        assert_eq!(uncapped.live(), 1000, "no cap still counts");
        drop(permits);
        let uncapped_link = uncapped.try_acquire_slots(LINK_SLOTS);
        assert!(uncapped_link.is_some());
        assert_eq!(
            uncapped.live(),
            LINK_SLOTS.get(),
            "no cap still counts every slot of a link"
        );
        drop(uncapped_link);
        assert_eq!(uncapped.live(), 0);
        assert_eq!(cap.live(), 0);
    }
}
