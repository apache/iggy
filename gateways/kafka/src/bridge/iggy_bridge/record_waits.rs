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
//! A wait reads the records that end it, up to [`WAIT_COUNT`] and [`WAIT_MAX_BYTES`], and the
//! Fetches that it wakes serve them with no poll of their own. See [`WaitPage`].
//!
//! The waits spread over Iggy clients of [`WAITS_PER_CLIENT`] waits each, so that their count can
//! pass Iggy's quota of waits for one session. A client connects at its first wait.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use iggy::prelude::locking::IggyRwLockFn;
use iggy::prelude::{
    Consumer, DEFAULT_POLL_MAX_BYTES, IggyClient, IggyError, PolledMessages, PollingStrategy,
};
use iggy_common::{DeferredPollOptions, FetchedSection};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::fetch::{LazyClient, SeenEnd};
use super::{IggyBridge, REQUEST_TIMEOUT};
use crate::bridge::error::BridgeError;

/// Time after the wait for Iggy to read and answer. The SDK leaves the same.
const ANSWER_ROOM: Duration = Duration::from_secs(10);

/// Most messages that one wait reads, as many as one Fetch poll asks for.
pub const WAIT_COUNT: u32 = 1000;

/// Most bytes that one wait reads over its partitions, Iggy's default for one poll. Iggy reserves
/// only the bytes that a ready partition holds, so a wait that ends on a small batch costs no more
/// than one that reads a single record. Iggy returns the first record whatever its size, so a wait
/// can read more than this when that record alone is larger.
pub const WAIT_MAX_BYTES: u32 = DEFAULT_POLL_MAX_BYTES;

/// Most record waits on one Iggy client. Iggy holds 64 waits of one session by default
/// (`sharding.deferred_poll_max_pending_per_session`), and the SDK sends 64 at most at once, so
/// half of that leaves room for a wait whose cancel Iggy has not seen yet.
pub const WAITS_PER_CLIENT: usize = 32;

/// The starts of each record wait in flight, by a number of its own.
type WaitsInFlight = HashMap<u64, Vec<(u32, u64)>>;

/// The Iggy clients of the record waits, and their places.
pub(super) struct RecordWaits {
    /// Clients of their own, so a wait never takes a place of the Fetch reads or the probes. Each
    /// holds at most [`WAITS_PER_CLIENT`] waits, and connects at its first one.
    clients: Vec<WaitClient>,
    places: Arc<Semaphore>,
    /// How many places there are. 0 turns record waits off.
    limit: usize,
    /// Cancelled when the bridge closes, so that no wait opens a client again.
    closed: CancellationToken,
    in_flight: Mutex<WaitsInFlight>,
    next_wait: AtomicU64,
}

/// One client of the record waits, and the room left for waits on it.
struct WaitClient {
    client: LazyClient,
    room: Arc<Semaphore>,
}

impl RecordWaits {
    /// Record waits with `limit` places, on as many clients as they need.
    pub(super) fn new(limit: usize) -> Self {
        let clients = (0..limit.div_ceil(WAITS_PER_CLIENT))
            .map(|_| WaitClient {
                client: LazyClient::default(),
                room: Arc::new(Semaphore::new(WAITS_PER_CLIENT)),
            })
            .collect();
        Self {
            clients,
            places: Arc::new(Semaphore::new(limit)),
            limit,
            closed: CancellationToken::new(),
            in_flight: Mutex::default(),
            next_wait: AtomicU64::new(0),
        }
    }

    /// Stops the waits, then signs each client out and shuts it down, if it connected.
    pub(super) async fn close(&self) -> Result<(), BridgeError> {
        self.closed.cancel();
        LazyClient::close_all(self.clients.iter().map(|wait_client| &wait_client.client)).await
    }

    /// A free place, on the first client with room, so the waits use as few clients as they can.
    fn place(&self) -> Option<WaitPlace> {
        let global = Arc::clone(&self.places).try_acquire_owned().ok()?;
        let (client, room) =
            self.clients
                .iter()
                .enumerate()
                .find_map(|(client, wait_client)| {
                    let room = Arc::clone(&wait_client.room).try_acquire_owned().ok()?;
                    Some((client, room))
                })?;
        Some(WaitPlace {
            client,
            _global: global,
            _room: room,
        })
    }

    /// Lists a wait from `starts` as in flight until the guard drops.
    fn sent(&self, starts: &[(u32, u64)]) -> InFlight<'_> {
        let id = self.next_wait.fetch_add(1, Ordering::Relaxed);
        let _: Option<Vec<(u32, u64)>> = self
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
        let _: Option<Vec<(u32, u64)>> = self
            .waits
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

/// A place for the waits of one group, on one of the record-wait clients. Dropping it frees the
/// place and the room on its client.
#[derive(Debug)]
pub struct WaitPlace {
    client: usize,
    _global: OwnedSemaphorePermit,
    _room: OwnedSemaphorePermit,
}

impl WaitPlace {
    /// The index of the client that the waits of this place go through.
    #[must_use]
    pub const fn client(&self) -> usize {
        self.client
    }

    /// A place on client `client` that holds `permit`, for a fake record source.
    #[cfg(test)]
    pub(crate) fn detached(client: usize, permit: OwnedSemaphorePermit) -> Self {
        let room = Arc::new(Semaphore::new(1))
            .try_acquire_owned()
            .expect("a free room");
        Self {
            client,
            _global: permit,
            _room: room,
        }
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
    /// The records of each partition in `records`, for the Fetches that the wait wakes.
    pub pages: Vec<WaitPage>,
}

/// The records that one record wait read from one partition: each record from `first`, where the
/// wait started the partition, up to the next offset of the section, whatever offsets they have.
///
/// A Fetch that the wait wakes at an offset in that range decodes its own copy and serves it, so
/// the record that ended the wait costs Iggy one read, not a second one by a poll.
#[derive(Debug, Clone)]
pub struct WaitPage {
    /// The offset that the wait started the partition at.
    pub first: u64,
    section: Arc<FetchedSection>,
}

impl WaitPage {
    #[must_use]
    pub fn partition(&self) -> u32 {
        self.section.partition_id
    }

    /// The history of the partition that served the records. See [`SeenEnd::incarnation`].
    #[must_use]
    pub fn incarnation(&self) -> u64 {
        self.section.context.incarnation
    }

    /// The offset after the last record.
    #[must_use]
    pub fn next(&self) -> u64 {
        self.section.next_offset
    }

    /// The stored bytes of the records, batch headers included.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.section.records.len()
    }

    /// How many records the page holds, some of them maybe below `first`.
    #[must_use]
    pub fn records(&self) -> usize {
        usize::try_from(self.section.messages_count).unwrap_or(usize::MAX)
    }

    /// Whether the page answers a poll at `offset`: the wait read each record from its start up to
    /// the next offset.
    #[must_use]
    pub fn covers(&self, offset: u64) -> bool {
        self.first <= offset && offset < self.next()
    }

    /// About how many stored bytes the records from `offset` on take: all of them up to the first
    /// record, and past it their share of the offsets. 0 when the page does not cover `offset`.
    #[must_use]
    pub fn bytes_from(&self, offset: u64) -> usize {
        if !self.covers(offset) {
            return 0;
        }
        let next = self.next();
        // Where the first record is, if the offsets of the records run without a gap.
        let low = next
            .saturating_sub(u64::from(self.section.messages_count))
            .max(self.first);
        if offset <= low {
            return self.bytes();
        }
        let bytes = u64::try_from(self.bytes()).unwrap_or(u64::MAX);
        let share = bytes.saturating_mul(next - offset) / (next - low);
        usize::try_from(share).unwrap_or(usize::MAX)
    }

    /// The records from `offset` on, as a poll at `offset` would return them. `None` when the page
    /// does not cover `offset`, holds no record from there, or does not decode. The poll then
    /// decides.
    #[must_use]
    pub fn records_from(&self, offset: u64) -> Option<PolledMessages> {
        if !self.covers(offset) {
            return None;
        }
        let page = self.section.decode().ok()?;
        let context = page.context();
        let messages: Vec<_> = page
            .messages
            .into_iter()
            .filter(|message| message.header.offset >= offset)
            .collect();
        if messages.is_empty() {
            return None;
        }
        let count = u32::try_from(messages.len()).ok()?;
        Some(PolledMessages::new(
            context,
            page.partition_id,
            page.current_offset,
            count,
            messages,
        ))
    }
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

    /// Sorts the sections of one reply to a wait that started each partition at its offset in
    /// `starts`.
    fn sort(starts: &[(u32, u64)], sections: Vec<FetchedSection>) -> Self {
        let starts: HashMap<u32, u64> = starts.iter().copied().collect();
        // Each section shares the buffer of the whole reply, so a page of one section of several
        // gets a buffer of its own: it then holds only its records.
        let shared = sections.len() > 1;
        let mut arrivals = Self::default();
        for section in sections {
            let partition = section.partition_id;
            match section.status {
                Ok(()) => arrivals.served(section, starts.get(&partition).copied(), shared),
                Err(IggyError::NotPrimary) => arrivals.moved.push(partition),
                Err(error) => arrivals.refused.push((partition, error)),
            }
        }
        arrivals
    }

    /// Takes in `section`, which served its partition to a wait that started it at `start`. A page
    /// of a `shared` section copies its records out of the reply.
    ///
    /// Only a section that holds records counts as a record. An empty one can report a current
    /// offset past its start when retention removed the record between the wait and the read, so
    /// its next offset is the only news there.
    fn served(&mut self, mut section: FetchedSection, start: Option<u64>, shared: bool) {
        let (partition, incarnation) = (section.partition_id, section.context.incarnation);
        self.histories.push((partition, incarnation));
        let from = start.unwrap_or(0);
        if section.messages_count == 0 {
            if section.next_offset > from {
                self.advanced.push((partition, section.next_offset));
            }
            return;
        }
        let records_len = u64::try_from(section.records.len()).unwrap_or(u64::MAX);
        self.records.push(SeenEnd {
            partition,
            end: section.current_offset.saturating_add(1).max(from),
            incarnation,
            record_size: records_len / u64::from(section.messages_count),
        });
        // The wait read each record from its start up to the next offset.
        if let Some(first) = start.filter(|&first| first < section.next_offset) {
            if shared {
                section.records = Bytes::copy_from_slice(&section.records);
            }
            self.pages.push(WaitPage {
                first,
                section: Arc::new(section),
            });
        }
    }
}

impl IggyBridge {
    /// A place for the waits of one group, if one is free, on the first record-wait client with
    /// room. Dropping it frees the place.
    pub(crate) fn record_wait_place(&self) -> Option<WaitPlace> {
        self.record_waits.place()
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
    /// the same Iggy primary, at most 1000 to a group. Looks the routes up on record-wait client
    /// `client`. Each client keeps routes of its own, and only the one whose wait saw a partition
    /// move looks its route up again.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::topic_target`]. [`BridgeError::Iggy`] if a route lookup fails, or
    /// with `FeatureUnavailable` over HTTP. [`BridgeError::Timeout`] past `REQUEST_TIMEOUT`.
    /// [`BridgeError::InvalidConfig`] for a client that the bridge does not have.
    pub(crate) async fn record_wait_groups(
        &self,
        kafka_topic: &str,
        partitions: &[u32],
        client: usize,
    ) -> Result<Vec<Vec<u32>>, BridgeError> {
        let target = self.topic_target(kafka_topic)?;
        let target = &target;
        let groups = |iggy: Arc<IggyClient>| async move {
            let transport = iggy.client();
            let transport = transport.read().await;
            transport
                .readiness_groups(&target.stream_id, &target.topic_id, partitions)
                .await
                .map_err(BridgeError::Iggy)
        };
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        self.record_wait_client(client)?
            .until(&self.config, deadline, groups)
            .await
    }

    /// Record-wait client `client`.
    fn record_wait_client(&self, client: usize) -> Result<&LazyClient, BridgeError> {
        self.record_waits
            .clients
            .get(client)
            .map(|wait_client| &wait_client.client)
            .ok_or_else(|| BridgeError::InvalidConfig(format!("no record-wait client {client}")))
    }

    /// Waits up to `wait`, on record-wait client `client`, until a partition of `starts` holds a
    /// record at its start offset or past it. Iggy serves the partitions in the order of `starts`,
    /// and reads at most [`WAIT_COUNT`] records and [`WAIT_MAX_BYTES`] bytes, which
    /// [`Arrivals::pages`] keeps. The client is the one of the place of the wait's group.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::topic_target`]. [`BridgeError::Iggy`] if Iggy refuses the wait, as
    /// with `DeferredPollCapacityExceeded` when it holds too many waits, or with
    /// `FeatureUnavailable` over HTTP. [`BridgeError::Timeout`] if no answer comes in time.
    /// [`BridgeError::InvalidConfig`] for a client that the bridge does not have.
    pub(crate) async fn wait_for_records(
        &self,
        kafka_topic: &str,
        starts: &[(u32, u64)],
        wait: Duration,
        client: usize,
    ) -> Result<Arrivals, BridgeError> {
        let wait_client = self.record_wait_client(client)?;
        let target = self.topic_target(kafka_topic)?;
        let targets: Vec<(u32, PollingStrategy)> = starts
            .iter()
            .map(|&(partition, offset)| (partition, PollingStrategy::offset(offset)))
            .collect();
        let request_timeout = wait + ANSWER_ROOM;
        let options = DeferredPollOptions {
            max_wait: wait.into(),
            min_count: 1,
            max_bytes: WAIT_MAX_BYTES,
            request_timeout: request_timeout.into(),
        };
        let (target, targets) = (&target, &targets);
        let fetch = |iggy: Arc<IggyClient>| async move {
            let transport = iggy.client();
            let transport = transport.read().await;
            // A plain consumer without auto commit, so Iggy stores no offset.
            transport
                .fetch_messages(
                    &target.stream_id,
                    &target.topic_id,
                    targets,
                    &Consumer::default(),
                    WAIT_COUNT,
                    false,
                    options,
                )
                .await
                .map_err(BridgeError::Iggy)
        };
        // The SDK ends the fetch by its request timeout. Past that, the client is stuck.
        let deadline = Instant::now() + request_timeout + Duration::from_secs(1);
        let _in_flight = self.record_waits.sent(starts);
        let sections = wait_client.until(&self.config, deadline, fetch).await?;
        Ok(Arrivals::sort(starts, sections))
    }
}

#[cfg(test)]
pub mod test_pages {
    use std::sync::Arc;

    use bytes::BytesMut;
    use iggy_binary_protocol::batch::BatchHeader;
    use iggy_binary_protocol::requests::messages::{RawMessage, SendMessagesEncoder};
    use iggy_binary_protocol::responses::messages::{
        FetchMessagesResponse, FetchMessagesSection, FetchMessagesSectionHeader,
    };
    use iggy_binary_protocol::{PartitionContext, STATUS_OK, WireIdentifier, WirePartitioning};
    use iggy_common::FetchedSection;

    use super::WaitPage;

    /// One section of a fetch reply: the partition, its history, the offset of its first
    /// message, and one message for each payload, at the end of the partition.
    pub type Served<'a> = (u32, u64, u64, &'a [&'a [u8]]);

    /// The section of a fetch reply that served `partition`, in history `incarnation`, one
    /// message for each of `payloads`, from offset `base` on, at the end of the partition.
    pub fn section(
        partition: u32,
        incarnation: u64,
        base: u64,
        payloads: &[&[u8]],
    ) -> FetchedSection {
        reply(&[(partition, incarnation, base, payloads)]).remove(0)
    }

    /// The sections of one fetch reply, one for each of `served`. They share its buffer.
    pub fn reply(served: &[Served<'_>]) -> Vec<FetchedSection> {
        let batches: Vec<BytesMut> = served
            .iter()
            .map(|&(partition, _, base, payloads)| batch(partition, base, payloads))
            .collect();
        let sections = served
            .iter()
            .zip(&batches)
            .map(|(&(partition, incarnation, base, payloads), records)| {
                let count = u32::try_from(payloads.len()).expect("a count");
                let next = base + u64::from(count);
                FetchMessagesSection {
                    header: FetchMessagesSectionHeader {
                        partition_id: partition,
                        status: STATUS_OK,
                        current_offset: next - 1,
                        messages_count: count,
                        context: PartitionContext {
                            incarnation,
                            ..PartitionContext::default()
                        },
                        next_offset: next,
                        records_len: u32::try_from(records.len()).expect("a length"),
                    },
                    records,
                }
            })
            .collect();
        let body = FetchMessagesResponse { sections }
            .to_bytes()
            .expect("a fetch reply body");
        FetchedSection::from_reply(&body).expect("a fetch reply")
    }

    /// The stored records of one message for each of `payloads`, in one batch from offset `base`.
    fn batch(partition: u32, base: u64, payloads: &[&[u8]]) -> BytesMut {
        let messages: Vec<RawMessage<'_>> = (1..)
            .zip(payloads.iter().copied())
            .map(|(id, payload)| RawMessage {
                id,
                origin_timestamp: 0,
                headers: None,
                payload,
            })
            .collect();
        let mut send = BytesMut::new();
        SendMessagesEncoder::encode(
            &mut send,
            &WireIdentifier::numeric(1),
            &WireIdentifier::numeric(1),
            &WirePartitioning::PartitionId(partition),
            &messages,
        )
        .expect("a batch");
        let metadata_len = u32::from_le_bytes(send[..4].try_into().expect("4 bytes"));
        let mut records = send.split_off(4 + usize::try_from(metadata_len).expect("a length"));
        let mut header = BatchHeader::decode(&records).expect("a batch header");
        header.base_offset = base;
        header.encode_into(&mut records);
        records
    }

    /// The page of a record wait that started at `base` and read [`section`].
    pub fn page(partition: u32, incarnation: u64, base: u64, payloads: &[&[u8]]) -> WaitPage {
        WaitPage {
            first: base,
            section: Arc::new(section(partition, incarnation, base, payloads)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A section in history 3 with one record for each of `payloads`, from offset `base` on.
    fn served(partition: u32, base: u64, payloads: &[&[u8]]) -> FetchedSection {
        test_pages::section(partition, 3, base, payloads)
    }

    /// A section in history 3 without records, of a partition whose last record is at
    /// `current_offset` and whose next read starts at `next_offset`.
    fn empty(partition: u32, current_offset: u64, next_offset: u64) -> FetchedSection {
        let mut section = served(partition, 0, &[b"gone"]);
        section.current_offset = current_offset;
        section.next_offset = next_offset;
        section.messages_count = 0;
        section.records = Bytes::new();
        section
    }

    fn refused(partition: u32, error: IggyError) -> FetchedSection {
        let mut section = empty(partition, 0, 0);
        section.status = Err(error);
        section
    }

    /// The partition and the end of each record that `arrivals` saw.
    fn ends(arrivals: &Arrivals) -> Vec<(u32, u64)> {
        arrivals
            .records
            .iter()
            .map(|seen| (seen.partition, seen.end))
            .collect()
    }

    /// The offsets of the messages of `page`.
    fn offsets(page: &PolledMessages) -> Vec<u64> {
        page.messages
            .iter()
            .map(|message| message.header.offset)
            .collect()
    }

    #[test]
    fn given_a_section_with_records_should_keep_them_as_a_page_from_its_first_offset() {
        let section = served(0, 5, &[b"first", b"second", b"third"]);
        let arrivals = Arrivals::sort(&[(0, 5)], vec![section]);

        assert_eq!(ends(&arrivals), vec![(0, 8)]);
        let [page] = arrivals.pages.as_slice() else {
            panic!("expected one page: {:?}", arrivals.pages);
        };
        assert_eq!(
            (
                page.partition(),
                page.incarnation(),
                page.first,
                page.next()
            ),
            (0, 3, 5, 8)
        );
        let from_six = page.records_from(6).expect("records from 6");
        assert_eq!(offsets(&from_six), vec![6, 7]);
        assert_eq!(from_six.count, 2);
        assert_eq!(from_six.current_offset, 7);
        assert_eq!(from_six.context().incarnation, 3);
        assert_eq!(
            offsets(&page.records_from(5).expect("records from 5")),
            vec![5, 6, 7]
        );
        assert!(
            page.records_from(4).is_none(),
            "below the page, a poll reads"
        );
        assert!(page.records_from(8).is_none(), "past the page");
        assert!(page.covers(5) && page.covers(7) && !page.covers(8));
        assert_eq!(page.bytes_from(5), page.bytes());
        assert_eq!(page.bytes_from(8), 0);
        assert!(page.bytes_from(7) > 0 && page.bytes_from(7) < page.bytes_from(5));
    }

    #[test]
    fn given_records_past_the_start_of_the_wait_should_cover_the_page_from_its_start() {
        // Retention removed the records from 2 to 4 between the wait and its read.
        let arrivals = Arrivals::sort(&[(0, 2)], vec![served(0, 5, &[b"first", b"second"])]);

        let [page] = arrivals.pages.as_slice() else {
            panic!("expected one page: {:?}", arrivals.pages);
        };
        assert_eq!((page.first, page.next()), (2, 7));
        assert_eq!(
            offsets(&page.records_from(2).expect("records from 2")),
            vec![5, 6],
            "as a poll at 2 returns them"
        );
        assert_eq!(
            offsets(&page.records_from(6).expect("records from 6")),
            vec![6]
        );
        assert_eq!(page.bytes_from(3), page.bytes(), "each record is past 3");
    }

    #[test]
    fn given_a_reply_of_several_sections_should_give_each_page_a_buffer_of_its_own() {
        let several = test_pages::reply(&[(0, 3, 5, &[b"first"]), (1, 3, 7, &[b"second"])]);
        let shared: Vec<*const u8> = several
            .iter()
            .map(|section| section.records.as_ptr())
            .collect();
        let arrivals = Arrivals::sort(&[(0, 5), (1, 7)], several);
        assert_eq!(arrivals.pages.len(), 2);
        assert!(
            arrivals
                .pages
                .iter()
                .all(|page| !shared.contains(&page.section.records.as_ptr())),
            "each page holds a copy of its records alone"
        );
        assert_eq!(
            offsets(&arrivals.pages[1].records_from(7).expect("records from 7")),
            vec![7]
        );

        let one = test_pages::reply(&[(0, 3, 5, &[b"first"])]);
        let own = one[0].records.as_ptr();
        let single = Arrivals::sort(&[(0, 5)], one);
        assert_eq!(
            single.pages[0].section.records.as_ptr(),
            own,
            "the reply of one section is the buffer of its page"
        );
    }

    #[test]
    fn given_sections_without_records_should_keep_no_page() {
        let arrivals = Arrivals::sort(
            &[(0, 5), (1, 7)],
            vec![empty(0, 8, 9), refused(1, IggyError::NotPrimary)],
        );
        assert_eq!(ends(&arrivals), Vec::new());
        assert_eq!(arrivals.advanced, vec![(0, 9)]);
        assert!(arrivals.pages.is_empty());
    }

    #[test]
    fn given_no_sections_should_see_nothing() {
        assert!(Arrivals::sort(&[(0, 5)], Vec::new()).is_empty());
    }

    #[test]
    fn given_a_section_with_a_record_should_see_its_partition_up_to_its_current_offset() {
        let arrivals = Arrivals::sort(
            &[(0, 5), (1, 7)],
            vec![served(0, 9, &[b"x"]), empty(1, 6, 7)],
        );
        assert_eq!(ends(&arrivals), vec![(0, 10)]);
        assert_eq!(arrivals.histories, vec![(0, 3), (1, 3)]);
        assert!(arrivals.moved.is_empty() && arrivals.refused.is_empty());
    }

    #[test]
    fn given_an_empty_section_past_its_start_should_advance_without_a_record() {
        // Retention removed the record at 7 between the wait and the read.
        let arrivals = Arrivals::sort(&[(1, 7)], vec![empty(1, 7, 8)]);
        assert_eq!(arrivals.records, Vec::new(), "no record to wake a Fetch");
        assert_eq!(arrivals.advanced, vec![(1, 8)]);
    }

    #[test]
    fn given_an_empty_partition_at_offset_zero_should_see_nothing() {
        assert!(Arrivals::sort(&[(0, 0)], vec![empty(0, 0, 0)]).is_empty());
    }

    #[test]
    fn given_the_first_record_of_a_partition_should_see_it_with_its_size() {
        let section = served(0, 0, &[b"first"]);
        let size = u64::try_from(section.records.len()).expect("a length");
        let arrivals = Arrivals::sort(&[(0, 0)], vec![section]);
        assert_eq!(
            arrivals.records,
            vec![SeenEnd {
                partition: 0,
                end: 1,
                incarnation: 3,
                record_size: size,
            }]
        );
    }

    #[test]
    fn given_refused_sections_should_tell_moves_from_other_refusals() {
        let arrivals = Arrivals::sort(
            &[(0, 1), (1, 1), (2, 1)],
            vec![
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
    fn given_more_places_than_one_client_holds_should_fill_each_client_before_the_next() {
        let waits = RecordWaits::new(70);
        assert_eq!(waits.clients.len(), 3);
        let mut held: Vec<WaitPlace> = (0..70)
            .map(|_| waits.place().expect("a free place"))
            .collect();
        let on = |places: &[WaitPlace], client| {
            places
                .iter()
                .filter(|place| place.client() == client)
                .count()
        };
        assert_eq!((on(&held, 0), on(&held, 1), on(&held, 2)), (32, 32, 6));
        assert!(waits.place().is_none(), "every place is taken");

        let first = held
            .iter()
            .position(|place| place.client() == 0)
            .expect("a place on client 0");
        drop(held.swap_remove(first));
        let again = waits.place().expect("the freed place");
        assert_eq!(again.client(), 0, "the first client with room");
        // The other places stay taken until here, so the freed one is the only one free.
        drop(held);
    }

    #[test]
    fn given_no_places_should_open_no_client() {
        assert!(RecordWaits::new(0).clients.is_empty());
        assert!(RecordWaits::new(0).place().is_none());
        assert_eq!(RecordWaits::new(32).clients.len(), 1);
        assert_eq!(RecordWaits::new(33).clients.len(), 2);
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
