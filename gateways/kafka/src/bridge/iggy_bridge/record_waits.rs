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

//! Waits in Iggy for the next record of a topic.
//!
//! A waiting Fetch probes its topics on a timer, and only a Produce through this gateway wakes it
//! at once. A record wait ends as soon as Iggy commits a record to one of its partitions, whoever
//! wrote it, so a record from another gateway or from a native Iggy client wakes the Fetch at once
//! too. See `protocol::record_watch`.
//!
//! Iggy has no wait that answers with an offset only. A wait reads the record that ends it, and
//! the Fetch that it wakes reads that record again.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use iggy::prelude::locking::IggyRwLockFn;
use iggy::prelude::{Consumer, IggyClient, IggyError, PollingStrategy};
use iggy_common::{DeferredPollOptions, FetchedSection};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::fetch::{LazyClient, ONE_MESSAGE_MAX_BYTES, SeenEnd};
use super::{IggyBridge, REQUEST_TIMEOUT};
use crate::bridge::error::BridgeError;

/// Time after the wait for Iggy to read and answer. The SDK leaves the same.
const ANSWER_ROOM: Duration = Duration::from_secs(10);

/// The starts of each record wait in flight, by a number of its own.
type WaitsInFlight = HashMap<u64, Vec<(u32, u64)>>;

/// The Iggy client of the record waits, and their places.
pub(super) struct RecordWaits {
    /// Its own client, so a wait never takes a place of the Fetch reads or the probes.
    client: LazyClient,
    places: Arc<Semaphore>,
    /// How many places there are. 0 turns record waits off.
    limit: usize,
    /// Cancelled when the bridge closes, so that no wait opens the client again.
    closed: CancellationToken,
    in_flight: Mutex<WaitsInFlight>,
    next_wait: AtomicU64,
}

impl RecordWaits {
    /// Record waits with `limit` places.
    pub(super) fn new(limit: usize) -> Self {
        Self {
            client: LazyClient::default(),
            places: Arc::new(Semaphore::new(limit)),
            limit,
            closed: CancellationToken::new(),
            in_flight: Mutex::default(),
            next_wait: AtomicU64::new(0),
        }
    }

    /// Stops the waits, then signs the client out and shuts it down, if it connected.
    pub(super) async fn close(&self) -> Result<(), BridgeError> {
        self.closed.cancel();
        self.client.close().await
    }

    /// Lists a wait from `starts` as in flight until the guard drops.
    fn sent(&self, starts: &[(u32, u64)]) -> InFlight<'_> {
        let id = self.next_wait.fetch_add(1, Ordering::Relaxed);
        let _ = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, starts.to_vec());
        InFlight { waits: self, id }
    }
}

/// A wait in flight. Dropping it takes the wait off the list.
struct InFlight<'a> {
    waits: &'a RecordWaits,
    id: u64,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        let _ = self
            .waits
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

/// What one record wait saw.
#[derive(Debug, Default)]
pub struct Arrivals {
    /// Each partition that holds records at its start offset or past it.
    pub records: Vec<SeenEnd>,
    /// Each partition without a record whose next read starts past its start offset, as after
    /// retention removed the records at the start. No record arrived there.
    pub advanced: Vec<(u32, u64)>,
    /// The history of each partition that Iggy served. See [`SeenEnd::incarnation`].
    pub histories: Vec<(u32, u64)>,
    /// Each partition that another Iggy node serves now. The SDK looks their routes up again.
    pub moved: Vec<u32>,
    /// Each partition that Iggy refused for another reason, as `TransientNotAccepted` from a
    /// primary that cannot serve it for now. Its route stands.
    pub refused: Vec<(u32, IggyError)>,
}

impl Arrivals {
    /// Whether the wait saw nothing: no record, no advance, no move and no refusal.
    #[cfg(test)]
    const fn is_empty(&self) -> bool {
        self.records.is_empty()
            && self.advanced.is_empty()
            && self.moved.is_empty()
            && self.refused.is_empty()
    }

    /// Sorts the sections of a wait that started each partition at its offset in `starts`.
    ///
    /// Only a section that holds records counts as a record. An empty one can report a current
    /// offset past its start when retention removed the record between the wait and the read, so
    /// its next offset is the only news there.
    fn sort(starts: &[(u32, u64)], sections: impl IntoIterator<Item = Section>) -> Self {
        let starts: HashMap<u32, u64> = starts.iter().copied().collect();
        let mut arrivals = Self::default();
        for section in sections {
            let partition = section.partition;
            match section.status {
                Ok(()) => {
                    arrivals.histories.push((partition, section.incarnation));
                    let start = starts.get(&partition).copied().unwrap_or(0);
                    if section.messages_count > 0 {
                        arrivals.records.push(SeenEnd {
                            partition,
                            end: section.current_offset.saturating_add(1).max(start),
                            incarnation: section.incarnation,
                            record_size: section.records_len / u64::from(section.messages_count),
                        });
                    } else if section.next_offset > start {
                        arrivals.advanced.push((partition, section.next_offset));
                    }
                }
                Err(IggyError::NotPrimary) => arrivals.moved.push(partition),
                Err(error) => arrivals.refused.push((partition, error)),
            }
        }
        arrivals
    }
}

/// What a wait needs of one section of the reply.
struct Section {
    partition: u32,
    status: Result<(), IggyError>,
    incarnation: u64,
    current_offset: u64,
    messages_count: u32,
    next_offset: u64,
    records_len: u64,
}

impl From<FetchedSection> for Section {
    fn from(section: FetchedSection) -> Self {
        Self {
            partition: section.partition_id,
            status: section.status,
            incarnation: section.context.incarnation,
            current_offset: section.current_offset,
            messages_count: section.messages_count,
            next_offset: section.next_offset,
            records_len: u64::try_from(section.records.len()).unwrap_or(u64::MAX),
        }
    }
}

impl IggyBridge {
    /// A place for one record wait, if one is free. Dropping it frees the place.
    pub(crate) fn record_wait_place(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.record_waits.places)
            .try_acquire_owned()
            .ok()
    }

    /// The places of record waits taken now, and how many there are.
    #[must_use]
    pub fn record_wait_use(&self) -> (usize, usize) {
        let waits = &self.record_waits;
        (
            waits.limit.saturating_sub(waits.places.available_permits()),
            waits.limit,
        )
    }

    /// Whether the gateway holds record waits: `IGGY_KAFKA_RECORD_WAITS` is not 0.
    #[must_use]
    pub const fn record_waits_on(&self) -> bool {
        self.record_waits.limit > 0
    }

    /// How many places of record waits the watches that one Kafka connection starts can take: a
    /// quarter of them, and at least 1 while record waits are on. A connection that waits on many
    /// topics then leaves places for the others.
    #[must_use]
    pub fn record_watches_per_connection(&self) -> usize {
        match self.record_waits.limit {
            0 => 0,
            limit => (limit / 4).max(1),
        }
    }

    /// The starts of each record wait in flight now.
    #[doc(hidden)]
    #[must_use]
    pub fn record_waits_in_flight(&self) -> Vec<Vec<(u32, u64)>> {
        self.record_waits
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    /// Ends when the bridge closes. Record waits stop then.
    pub(crate) async fn record_waits_closed(&self) {
        self.record_waits.closed.cancelled().await;
    }

    /// The partitions of `kafka_topic` in groups that one wait can name each: the partitions with
    /// the same Iggy primary, at most 1000 to a group.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::topic_target`]. [`BridgeError::Iggy`] if a route lookup fails, or
    /// with `FeatureUnavailable` over HTTP. [`BridgeError::Timeout`] past `REQUEST_TIMEOUT`.
    pub(crate) async fn record_wait_groups(
        &self,
        kafka_topic: &str,
        partitions: &[u32],
    ) -> Result<Vec<Vec<u32>>, BridgeError> {
        let target = self.topic_target(kafka_topic)?;
        let target = &target;
        let groups = |client: Arc<IggyClient>| async move {
            let transport = client.client();
            let transport = transport.read().await;
            transport
                .readiness_groups(&target.stream_id, &target.topic_id, partitions)
                .await
                .map_err(BridgeError::Iggy)
        };
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        self.record_waits
            .client
            .until(&self.config, deadline, groups)
            .await
    }

    /// Waits up to `wait` until a partition of `starts` holds a record at its start offset or
    /// past it. Iggy serves the partitions in the order of `starts`, and reads one record at most.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::topic_target`]. [`BridgeError::Iggy`] if Iggy refuses the wait, as
    /// with `DeferredPollCapacityExceeded` when it holds too many waits, or with
    /// `FeatureUnavailable` over HTTP. [`BridgeError::Timeout`] if no answer comes in time.
    pub(crate) async fn wait_for_records(
        &self,
        kafka_topic: &str,
        starts: &[(u32, u64)],
        wait: Duration,
    ) -> Result<Arrivals, BridgeError> {
        let target = self.topic_target(kafka_topic)?;
        let targets: Vec<(u32, PollingStrategy)> = starts
            .iter()
            .map(|&(partition, offset)| (partition, PollingStrategy::offset(offset)))
            .collect();
        let request_timeout = wait + ANSWER_ROOM;
        let options = DeferredPollOptions {
            max_wait: wait.into(),
            min_count: 1,
            max_bytes: ONE_MESSAGE_MAX_BYTES,
            request_timeout: request_timeout.into(),
        };
        let (target, targets) = (&target, &targets);
        let fetch = |client: Arc<IggyClient>| async move {
            let transport = client.client();
            let transport = transport.read().await;
            // A plain consumer without auto commit, so Iggy stores no offset.
            transport
                .fetch_messages(
                    &target.stream_id,
                    &target.topic_id,
                    targets,
                    &Consumer::default(),
                    1,
                    false,
                    options,
                )
                .await
                .map_err(BridgeError::Iggy)
        };
        // The SDK ends the fetch by its request timeout. Past that, the client is stuck.
        let deadline = Instant::now() + request_timeout + Duration::from_secs(1);
        let _in_flight = self.record_waits.sent(starts);
        let sections = self
            .record_waits
            .client
            .until(&self.config, deadline, fetch)
            .await?;
        Ok(Arrivals::sort(
            starts,
            sections.into_iter().map(Section::from),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn served(partition: u32, current_offset: u64, messages_count: u32) -> Section {
        Section {
            partition,
            status: Ok(()),
            incarnation: 3,
            current_offset,
            messages_count,
            next_offset: current_offset.saturating_add(1),
            records_len: u64::from(messages_count) * 100,
        }
    }

    fn refused(partition: u32, error: IggyError) -> Section {
        Section {
            partition,
            status: Err(error),
            incarnation: 0,
            current_offset: 0,
            messages_count: 0,
            next_offset: 0,
            records_len: 0,
        }
    }

    fn end(partition: u32, end: u64) -> SeenEnd {
        SeenEnd {
            partition,
            end,
            incarnation: 3,
            record_size: 100,
        }
    }

    #[test]
    fn given_no_sections_should_see_nothing() {
        assert!(Arrivals::sort(&[(0, 5)], []).is_empty());
    }

    #[test]
    fn given_a_section_with_a_record_should_see_its_partition_up_to_its_current_offset() {
        let arrivals = Arrivals::sort(&[(0, 5), (1, 7)], [served(0, 9, 1), served(1, 6, 0)]);
        assert_eq!(arrivals.records, vec![end(0, 10)]);
        assert_eq!(arrivals.histories, vec![(0, 3), (1, 3)]);
        assert!(arrivals.moved.is_empty() && arrivals.refused.is_empty());
    }

    #[test]
    fn given_an_empty_section_past_its_start_should_advance_without_a_record() {
        // Retention removed the record at 7 between the wait and the read.
        let arrivals = Arrivals::sort(&[(1, 7)], [served(1, 7, 0)]);
        assert_eq!(arrivals.records, Vec::new(), "no record to wake a Fetch");
        assert_eq!(arrivals.advanced, vec![(1, 8)]);
    }

    #[test]
    fn given_an_empty_partition_at_offset_zero_should_see_nothing() {
        let empty = Section {
            next_offset: 0,
            ..served(0, 0, 0)
        };
        assert!(Arrivals::sort(&[(0, 0)], [empty]).is_empty());
    }

    #[test]
    fn given_the_first_record_of_a_partition_should_see_it_with_its_size() {
        let arrivals = Arrivals::sort(&[(0, 0)], [served(0, 0, 1)]);
        assert_eq!(arrivals.records, vec![end(0, 1)]);
    }

    #[test]
    fn given_refused_sections_should_tell_moves_from_other_refusals() {
        let arrivals = Arrivals::sort(
            &[(0, 1), (1, 1), (2, 1)],
            [
                refused(0, IggyError::NotPrimary),
                refused(1, IggyError::TransientNotAccepted),
                refused(2, IggyError::Unauthorized),
            ],
        );
        assert_eq!(
            arrivals.moved,
            vec![0],
            "only a new primary moves a partition"
        );
        let refusals: Vec<(u32, u32)> = arrivals
            .refused
            .iter()
            .map(|(partition, error)| (*partition, error.as_code()))
            .collect();
        assert_eq!(
            refusals,
            vec![
                (1, IggyError::TransientNotAccepted.as_code()),
                (2, IggyError::Unauthorized.as_code())
            ]
        );
        assert_eq!(arrivals.records, Vec::new());
        assert_eq!(
            arrivals.histories,
            Vec::new(),
            "a refusal serves no history"
        );
    }

    #[test]
    fn given_every_place_taken_should_refuse_one_more() {
        let waits = RecordWaits::new(4);
        let held: Vec<_> = (0..4)
            .map(|_| Arc::clone(&waits.places).try_acquire_owned().unwrap())
            .collect();
        assert!(Arc::clone(&waits.places).try_acquire_owned().is_err());
        drop(held);
        assert_eq!(waits.places.available_permits(), 4);
    }

    #[test]
    fn given_a_wait_sent_should_list_it_until_it_ends() {
        let waits = RecordWaits::new(1);
        let sent = waits.sent(&[(0, 5)]);
        let listed: Vec<Vec<(u32, u64)>> =
            waits.in_flight.lock().unwrap().values().cloned().collect();
        assert_eq!(listed, vec![vec![(0, 5)]]);
        drop(sent);
        assert!(waits.in_flight.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn given_the_limit_should_share_a_quarter_with_each_connection() {
        let bridge = |limit| {
            let mut bridge = IggyBridge::offline();
            bridge.record_waits = RecordWaits::new(limit);
            bridge
        };
        assert_eq!(bridge(32).record_watches_per_connection(), 8);
        assert_eq!(bridge(2).record_watches_per_connection(), 1);
        assert_eq!(bridge(0).record_watches_per_connection(), 0, "off");
        assert_eq!(bridge(0).record_wait_use(), (0, 0));
        assert!(!bridge(0).record_waits_on());
        assert!(bridge(1).record_waits_on());
    }
}
