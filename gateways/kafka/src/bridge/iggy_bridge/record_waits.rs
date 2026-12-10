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

use std::sync::Arc;
use std::time::Duration;

use iggy::prelude::locking::IggyRwLockFn;
use iggy::prelude::{Consumer, IggyClient, IggyError, PollingStrategy};
use iggy_common::{DeferredPollOptions, FetchedSection};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::fetch::{LazyClient, ONE_MESSAGE_MAX_BYTES};
use super::{IggyBridge, REQUEST_TIMEOUT};
use crate::bridge::error::BridgeError;

/// Record waits that one gateway holds in Iggy at once, all on one client.
///
/// Iggy takes 64 waiting requests per session by default (`deferred_poll_max_pending_per_session`),
/// and the SDK keeps at most 64 in flight per client.
pub const MAX_RECORD_WAITS: usize = 32;

/// Time after the wait for Iggy to read and answer. The SDK leaves the same.
const ANSWER_ROOM: Duration = Duration::from_secs(10);

/// The Iggy client of the record waits, and their places.
pub(super) struct RecordWaits {
    /// Its own client, so a wait never takes a place of the Fetch reads or the probes.
    client: LazyClient,
    places: Arc<Semaphore>,
    /// Cancelled when the bridge closes, so that no wait opens the client again.
    closed: CancellationToken,
}

impl Default for RecordWaits {
    fn default() -> Self {
        Self {
            client: LazyClient::default(),
            places: Arc::new(Semaphore::new(MAX_RECORD_WAITS)),
            closed: CancellationToken::new(),
        }
    }
}

impl RecordWaits {
    /// Stops the waits, then signs the client out and shuts it down, if it connected.
    pub(super) async fn close(&self) -> Result<(), BridgeError> {
        self.closed.cancel();
        self.client.close().await
    }
}

/// What one record wait saw.
#[derive(Debug, Default)]
pub struct Arrivals {
    /// Each partition that holds records at its start offset or past it, with the offset after
    /// its last record.
    pub records: Vec<(u32, u64)>,
    /// Each partition without a record whose next read starts past its start offset, as after
    /// retention removed the records at the start. No record arrived there.
    pub advanced: Vec<(u32, u64)>,
    /// Each partition that another Iggy node serves now. The SDK looks their routes up again.
    pub moved: Vec<u32>,
    /// Each partition that Iggy refused for another reason.
    pub refused: Vec<(u32, IggyError)>,
}

impl Arrivals {
    /// Whether the wait saw nothing: no record, no advance, no move and no refusal.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.records.is_empty()
            && self.advanced.is_empty()
            && self.moved.is_empty()
            && self.refused.is_empty()
    }

    /// Sorts the sections of a wait that started each partition at its offset in `starts`.
    ///
    /// A section can hold no record and still report one: Iggy returns one record in all, and
    /// the current offset of each partition. Without records, a current offset of 0 can also mean
    /// an empty partition, so it counts only past a start above 0.
    fn sort(starts: &[(u32, u64)], sections: impl IntoIterator<Item = Section>) -> Self {
        let mut arrivals = Self::default();
        for section in sections {
            let partition = section.partition;
            match section.status {
                Ok(()) => {
                    let start = starts
                        .iter()
                        .find_map(|&(id, start)| (id == partition).then_some(start))
                        .unwrap_or(0);
                    let past_start = start > 0 && section.current_offset >= start;
                    if section.messages_count > 0 || past_start {
                        let after = section.current_offset.saturating_add(1).max(start);
                        arrivals.records.push((partition, after));
                    } else if section.next_offset > start {
                        arrivals.advanced.push((partition, section.next_offset));
                    }
                }
                Err(IggyError::NotPrimary | IggyError::TransientNotAccepted) => {
                    arrivals.moved.push(partition);
                }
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
    current_offset: u64,
    messages_count: u32,
    next_offset: u64,
}

impl From<FetchedSection> for Section {
    fn from(section: FetchedSection) -> Self {
        Self {
            partition: section.partition_id,
            status: section.status,
            current_offset: section.current_offset,
            messages_count: section.messages_count,
            next_offset: section.next_offset,
        }
    }
}

impl IggyBridge {
    /// A place for one record wait, if one is free. Dropping it frees the place. See
    /// [`MAX_RECORD_WAITS`].
    pub(crate) fn record_wait_place(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.record_waits.places)
            .try_acquire_owned()
            .ok()
    }

    /// The record waits held now, and how many there can be.
    #[must_use]
    pub fn record_wait_use(&self) -> (usize, usize) {
        let places = &self.record_waits.places;
        (
            MAX_RECORD_WAITS.saturating_sub(places.available_permits()),
            MAX_RECORD_WAITS,
        )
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
    /// past it. Reads one record at most.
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
            current_offset,
            messages_count,
            next_offset: current_offset.saturating_add(1),
        }
    }

    fn refused(partition: u32, error: IggyError) -> Section {
        Section {
            partition,
            status: Err(error),
            current_offset: 0,
            messages_count: 0,
            next_offset: 0,
        }
    }

    #[test]
    fn given_no_sections_should_see_nothing() {
        assert!(Arrivals::sort(&[(0, 5)], []).is_empty());
    }

    #[test]
    fn given_a_section_with_a_record_should_see_its_partition_up_to_its_current_offset() {
        let arrivals = Arrivals::sort(&[(0, 5), (1, 7)], [served(0, 9, 1), served(1, 6, 0)]);
        assert_eq!(arrivals.records, vec![(0, 10)]);
        assert!(arrivals.moved.is_empty() && arrivals.refused.is_empty());
    }

    #[test]
    fn given_a_section_without_records_past_its_start_should_see_it_too() {
        let arrivals = Arrivals::sort(&[(0, 5), (1, 7)], [served(0, 5, 1), served(1, 8, 0)]);
        assert_eq!(arrivals.records, vec![(0, 6), (1, 9)]);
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
    fn given_an_empty_section_that_starts_past_its_start_should_advance_without_a_record() {
        // The only record, at offset 0, expired. The next read starts at 1.
        let expired = Section {
            next_offset: 1,
            ..served(0, 0, 0)
        };
        let arrivals = Arrivals::sort(&[(0, 0)], [expired]);
        assert_eq!(arrivals.advanced, vec![(0, 1)]);
        assert_eq!(arrivals.records, Vec::new());
    }

    #[test]
    fn given_the_first_record_of_a_partition_should_see_it() {
        let arrivals = Arrivals::sort(&[(0, 0)], [served(0, 0, 1)]);
        assert_eq!(arrivals.records, vec![(0, 1)]);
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
        assert_eq!(arrivals.moved, vec![0, 1]);
        let refusals: Vec<(u32, u32)> = arrivals
            .refused
            .iter()
            .map(|(partition, error)| (*partition, error.as_code()))
            .collect();
        assert_eq!(refusals, vec![(2, IggyError::Unauthorized.as_code())]);
        assert_eq!(arrivals.records, Vec::new());
    }

    #[test]
    fn given_every_place_taken_should_refuse_one_more() {
        let waits = RecordWaits::default();
        let held: Vec<_> = (0..MAX_RECORD_WAITS)
            .map(|_| Arc::clone(&waits.places).try_acquire_owned().unwrap())
            .collect();
        assert!(Arc::clone(&waits.places).try_acquire_owned().is_err());
        drop(held);
        assert_eq!(waits.places.available_permits(), MAX_RECORD_WAITS);
    }
}
