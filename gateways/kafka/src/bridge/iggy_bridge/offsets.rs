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

//! Offset and high-watermark lookups.

use iggy::prelude::{
    IggyError, IggyMessage, IggyTimestamp, Partition, PollOptions, PollingStrategy,
};
use tokio::time::Instant;

use super::IggyBridge;
use super::fetch::{FetchClient, ONE_MESSAGE_MAX_BYTES, PartitionProbe};
use crate::bridge::error::BridgeError;
use crate::records::record_timestamp;

/// Which record a `ListOffsets` lookup by time asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RecordLookup {
    /// The first record appended at or after this time, in Kafka milliseconds.
    AppendedAtOrAfter(i64),
    /// The last record, the latest Iggy appended. Its reported timestamp is the producer's when
    /// one was set, so on a `CreateTime` topic it need not be the largest one.
    Last,
}

/// A record a [`RecordLookup`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocatedRecord {
    pub offset: i64,
    /// As Fetch reports it: the producer timestamp when one was set, otherwise the append time.
    pub timestamp: i64,
    /// When Iggy appended it, in microseconds. What a lookup by time matches against.
    pub appended_at: u64,
}

impl LocatedRecord {
    /// Whether Iggy appended this record before `millis`, so a lookup by that time cannot match
    /// it.
    pub fn appended_before(&self, millis: i64) -> bool {
        self.appended_at < kafka_millis_to_micros(millis)
    }
}

impl From<&IggyMessage> for LocatedRecord {
    fn from(message: &IggyMessage) -> Self {
        let offset = i64::try_from(message.header.offset).unwrap_or(i64::MAX);
        let appended_at = message.header.timestamp;
        // A message the gateway cannot map still has a server time, and the offset is what the
        // client seeks to; Fetch reports the mapping failure when it reaches the record.
        let timestamp = record_timestamp(message)
            .unwrap_or_else(|_| i64::try_from(appended_at / 1000).unwrap_or(-1));
        Self {
            offset,
            timestamp,
            appended_at,
        }
    }
}

/// Where a partition ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PartitionEnd {
    /// The offset after the last record, kept or not. 0 when the partition never held one.
    pub offset: u64,
    /// The history of the partition that ends there. See [`PartitionProbe::incarnation`].
    pub incarnation: u64,
}

impl PartitionEnd {
    /// Whether this end of a probe proves a record in the history `polled`, which a poll after the
    /// probe read.
    const fn proves_a_record(self, polled: u64) -> bool {
        let made_again = self.incarnation != 0 && polled > self.incarnation;
        self.offset > 0 && !made_again
    }

    /// The end to answer, from this one of a probe and `polled`, which a poll read after it.
    /// `None` if the poll read an older history than the probe: its node still serves a topic that
    /// was deleted and made again since.
    ///
    /// In one history the higher end counts. A node that just took the partition over can commit
    /// the last records of the node before it only after it starts to answer.
    pub fn newest(self, polled: Self) -> Option<u64> {
        // A history of 0 is unknown.
        let unknown = self.incarnation == 0 || polled.incarnation == 0;
        if unknown || polled.incarnation == self.incarnation {
            return Some(self.offset.max(polled.offset));
        }
        // Iggy numbers histories in the order it makes them.
        (polled.incarnation > self.incarnation).then_some(polled.offset)
    }
}

impl IggyBridge {
    /// The high watermark of each of `partitions`, in the same order, from one `probe` of the
    /// topic.
    ///
    /// `i64`, as `ListOffsets` sends it. A partition the topic lacks, or one Iggy loads, fails
    /// alone.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InvalidKafkaTopicName`] if the name fails Kafka's rules.
    /// [`BridgeError::Iggy`] if the stream or topic is missing, or the call fails.
    /// [`BridgeError::Timeout`] past `REQUEST_TIMEOUT`.
    pub async fn high_watermarks(
        &self,
        kafka_topic: &str,
        partitions: &[u32],
    ) -> Result<Vec<(u32, Result<i64, BridgeError>)>, BridgeError> {
        Ok(self
            .partition_probes(kafka_topic, partitions)
            .await?
            .into_iter()
            .map(|(partition, probe)| {
                let watermark =
                    probe.map(|probe| i64::try_from(probe.high_watermark).unwrap_or(i64::MAX));
                (partition, watermark)
            })
            .collect())
    }

    /// [`Self::high_watermarks`], keeping the whole probe of each partition.
    ///
    /// # Errors
    ///
    /// See [`Self::high_watermarks`].
    pub(crate) async fn partition_probes(
        &self,
        kafka_topic: &str,
        partitions: &[u32],
    ) -> Result<Vec<(u32, Result<PartitionProbe, BridgeError>)>, BridgeError> {
        let topic = self.probe(kafka_topic).await?;
        Ok(partitions
            .iter()
            .map(|&partition| {
                let probe = match topic.get(partition) {
                    None => Err(BridgeError::PartitionOutOfRange {
                        topic: kafka_topic.to_string(),
                        partition,
                        partitions_count: topic.partitions_count(),
                    }),
                    // A seek to that watermark lands short, so the consumer reads again.
                    Some(probe) if probe.is_loading() => Err(BridgeError::PartitionLoading {
                        topic: kafka_topic.to_string(),
                        partition,
                    }),
                    Some(probe) => Ok(probe),
                };
                (partition, probe)
            })
            .collect())
    }

    /// Finds the record `lookup` names in `partition`, with `client`, a Fetch read slot's.
    /// `Ok(None)` when the poll comes back empty, which Iggy also answers on a read fault or
    /// before the partition seeds its commit point, so it proves no miss alone.
    ///
    /// Iggy matches a time against the broker append time of each batch, so a record is found by
    /// when Iggy stored it, not by the producer timestamp a Kafka broker searches on a
    /// `CreateTime` topic. The timestamp reported back is the one Fetch shows.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::poll_in`], [`BridgeError::Timeout`] if no answer comes by `deadline`.
    pub(crate) async fn locate_record(
        &self,
        client: &FetchClient,
        kafka_topic: &str,
        partition: u32,
        lookup: RecordLookup,
        deadline: Instant,
    ) -> Result<Option<LocatedRecord>, BridgeError> {
        let strategy = match lookup {
            RecordLookup::AppendedAtOrAfter(millis) => {
                PollingStrategy::timestamp(IggyTimestamp::from(kafka_millis_to_micros(millis)))
            }
            RecordLookup::Last => PollingStrategy::last(),
        };
        let options = one_message();
        let polled = self
            .poll_in(client, kafka_topic, partition, strategy, options, deadline)
            .await?;
        Ok(polled.messages.first().map(LocatedRecord::from))
    }

    /// The end of `partition` from the node that takes its writes, with `client`, a Fetch read
    /// slot's.
    ///
    /// The node that answers a probe knows the end of a partition that it does not store only from
    /// reports, about one a second, and knows none before the first. So a probe can end below
    /// records that Fetch already served.
    ///
    /// The poll starts past every offset, so it returns no record. Its reply names the last
    /// committed offset. That is 0 for one record and for none. If the `probed` end does not prove
    /// a record, [`Self::written_end`] then tells them apart. If that end is 0, only this read goes
    /// out, because its answer names the end too.
    ///
    /// # Errors
    ///
    /// See [`Self::locate_record`].
    pub(crate) async fn partition_end(
        &self,
        client: &FetchClient,
        kafka_topic: &str,
        partition: u32,
        probed: PartitionEnd,
        deadline: Instant,
    ) -> Result<PartitionEnd, BridgeError> {
        if probed.offset == 0 {
            let written = self
                .written_end(client, kafka_topic, partition, deadline)
                .await?;
            return Ok(written.unwrap_or(probed));
        }
        let past_all = PollingStrategy::offset(u64::MAX);
        let options = one_message();
        let polled = self
            .poll_in(client, kafka_topic, partition, past_all, options, deadline)
            .await?;
        let incarnation = polled.context().incarnation;
        if polled.current_offset > 0 || probed.proves_a_record(incarnation) {
            return Ok(PartitionEnd {
                offset: polled.current_offset.saturating_add(1),
                incarnation,
            });
        }
        match self
            .written_end(client, kafka_topic, partition, deadline)
            .await
        {
            Ok(written) => Ok(written.unwrap_or(PartitionEnd {
                offset: 0,
                incarnation,
            })),
            // The node answered the poll, so it is too slow for both, but it does not stall.
            Err(BridgeError::Timeout) => Err(BridgeError::Iggy(IggyError::TransientNotAccepted)),
            Err(error) => Err(error),
        }
    }

    /// The end of `partition`, which reads as empty, if it ever held a record, with `client`, a
    /// Fetch read slot's. `None` if Iggy shows none.
    ///
    /// The counters of a partition whose only record expired read as those of one that never held a
    /// record: no message, and 0 as the last committed offset. A read of the first offset tells
    /// them apart. See [`Self::read_committed`].
    ///
    /// # Errors
    ///
    /// See [`Self::read_committed`].
    pub(crate) async fn written_end(
        &self,
        client: &FetchClient,
        kafka_topic: &str,
        partition: u32,
        deadline: Instant,
    ) -> Result<Option<PartitionEnd>, BridgeError> {
        let first = self
            .read_committed(client, kafka_topic, partition, 0, deadline)
            .await?;
        Ok(first.map(|section| PartitionEnd {
            offset: section.current_offset.saturating_add(1),
            incarnation: section.context.incarnation,
        }))
    }

    /// [`Self::high_watermarks`] for one partition.
    ///
    /// # Errors
    ///
    /// See [`Self::high_watermarks`].
    ///
    /// # Panics
    ///
    /// Never in practice: [`Self::high_watermarks`] returns exactly one result per requested
    /// partition on `Ok`, and this always requests exactly one.
    pub async fn high_watermark(
        &self,
        kafka_topic: &str,
        partition: u32,
    ) -> Result<i64, BridgeError> {
        #[expect(
            clippy::expect_used,
            reason = "`partition_probes` maps each requested partition to one result and \
                      `high_watermarks` keeps them one to one, so the one partition asked for \
                      gives one result"
        )]
        let (_, watermark) = self
            .high_watermarks(kafka_topic, &[partition])
            .await?
            .into_iter()
            .next()
            .expect(
                "high_watermarks returns exactly one result per requested partition, \
                 and exactly one was requested",
            );
        watermark
    }
}

/// The options of a poll for at most one message.
fn one_message() -> PollOptions {
    PollOptions {
        count: 1,
        max_bytes: ONE_MESSAGE_MAX_BYTES,
        ..PollOptions::default()
    }
}

/// A time before the epoch matches from the first record, as it does on a Kafka broker, and one
/// past what Iggy's microseconds can hold matches nothing.
fn kafka_millis_to_micros(millis: i64) -> u64 {
    u64::try_from(millis).unwrap_or(0).saturating_mul(1000)
}

/// One past the last committed offset of `partition`, or 0 when it is empty.
///
/// Fetch and `ListOffsets` both start from this.
///
/// - Empty needs both counters: retention lowers `messages_count`, never `current_offset`.
/// - `(0, 0)` also comes back when the only message, at 0, expired, or when the server has no stats
///   for the partition yet. So a 0 proves nothing. See [`IggyBridge::written_end`].
/// - Not the offset of the next write: the server can reserve offsets past it.
pub(super) const fn high_watermark(partition: &Partition) -> u64 {
    if partition.messages_count == 0 && partition.current_offset == 0 {
        0
    } else {
        partition.current_offset.saturating_add(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn end(offset: u64, incarnation: u64) -> PartitionEnd {
        PartitionEnd {
            offset,
            incarnation,
        }
    }

    #[test]
    fn given_a_probed_end_when_the_polled_history_is_not_newer_should_prove_a_record() {
        assert!(end(1, 7).proves_a_record(7));
        assert!(end(1, 0).proves_a_record(7), "the probe names no history");
        assert!(end(1, 7).proves_a_record(0), "the poll names no history");
        assert!(!end(1, 7).proves_a_record(9), "the topic was made again");
        assert!(!end(0, 7).proves_a_record(7), "the probe saw no record");
    }

    #[test]
    fn given_one_history_when_the_ends_differ_should_take_the_higher_one() {
        // The probe can predate the last records, and a new primary can lag them.
        assert_eq!(end(3, 7).newest(end(5, 7)), Some(5));
        assert_eq!(end(5, 7).newest(end(3, 7)), Some(5));
        assert_eq!(end(0, 7).newest(end(0, 7)), Some(0));
    }

    #[test]
    fn given_an_unknown_history_when_the_ends_differ_should_take_the_higher_one() {
        assert_eq!(end(3, 0).newest(end(5, 7)), Some(5));
        assert_eq!(end(5, 7).newest(end(3, 0)), Some(5));
    }

    #[test]
    fn given_a_topic_made_again_after_the_probe_should_take_the_end_of_the_new_one() {
        assert_eq!(end(42, 7).newest(end(1, 9)), Some(1));
    }

    #[test]
    fn given_a_node_that_still_serves_the_old_topic_should_take_no_end() {
        assert_eq!(end(1, 9).newest(end(42, 7)), None);
    }
}
