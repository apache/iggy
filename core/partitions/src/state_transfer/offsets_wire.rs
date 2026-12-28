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

//! The codec of the consumer offsets artifact: the bytes that a partition
//! state transfer carries for the offset tables, the dedup receipts, the
//! consumer group owners, the producers and the machines' snapshot.

use super::{
    CONSUMER_OFFSETS_ACTIVATED_VERSION, CONSUMER_OFFSETS_ENTRIES_MAX,
    CONSUMER_OFFSETS_LINKED_VERSION, CONSUMER_OFFSETS_MAGIC, CONSUMER_OFFSETS_VERSION,
    CONSUMER_OFFSETS_VERSION_MIN, ConsumerOffsetsWire, ConsumerOffsetsWireError, DEDUP_ENTRY_LEN,
    OWNERSHIP_ENTRY_LEN, PARTITION_RECEIPT_BYTES_MAX, PRODUCER_BATCH_LEN,
    PRODUCER_ENTRY_PREFIX_LEN,
};
use crate::LinkGeneration;
use crate::iggy_partition::{InstalledConsumerGroupOwner, InstalledPartitionHistory};
use crate::producer_state::{
    PRODUCER_BATCHES_RETAINED, PRODUCERS_MAX, ProducerBatch, ProducerEntry,
};
use crate::state_machine::{SNAPSHOT_BYTES_MAX, SnapshotDecodeError, StateMachineSnapshot};
use consensus::client_table::CLIENTS_TABLE_SLOT_MAX;
use consensus::le_cursor::{LeCursor, split_verified_trailer};
use consensus::{DedupWatermark, state_artifact_checksum};
use iggy_binary_protocol::ReplyHeader;
use iggy_binary_protocol::batch::BatchProducer;
use iggy_binary_protocol::requests::partitions::{
    InstallConsumerGroupOwnerRequest, RetireConsumerGroupOwnersRequest,
    TransitionPartitionHistoryRequest,
};
use iggy_binary_protocol::{WireDecode, WireEncode};
use iggy_common::ConsumerKind;

impl ConsumerOffsetsWire {
    /// Encode: `magic | version u8 | next_offset u64 | emptied_at u64 |
    /// required_metadata_frontier u64 | dedup_capacity u32 |
    /// consumer_count u32 | group_count u32 | external_group_count u32 |
    /// dedup_count u32 | {id u32, offset u64}xN | {id u32, offset u64}xM |
    /// {id u32, offset u64}xE | [link_generation_count u32 | {id u32,
    /// revision u64, view u32}xL, version 13 only] | {client u128, watermark u64, latest_commit u64,
    /// user_id u32, committed_window u128, session u64, reply_length u32,
    /// reply bytes}xD | owner_count u32 | {installation, partition_op u64}xO |
    /// history_present u8 | [history fence, partition_op u64] |
    /// retirement_length u32 | retirement bytes | checksum_present u8 |
    /// prepare_checksum u128 | prepare_length u32 | checkpoint_prepare bytes |
    /// retirement_paid_through u64 | producer_count u32 | {producer_id u64,
    /// epoch u16, last_timestamp u64, batch_count u8, {first_sequence u32,
    /// last_sequence u32, base_offset u64}xB}xP | [machines_length u32 |
    /// state machine snapshot] | XxHash3_64 trailer`.
    /// Little-endian throughout.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let reserved = self.encoded_size();
        let mut out = Vec::with_capacity(reserved);
        out.extend_from_slice(&CONSUMER_OFFSETS_MAGIC);
        out.push(self.release_version());
        out.extend_from_slice(&self.next_offset.to_le_bytes());
        out.extend_from_slice(&self.emptied_at.to_le_bytes());
        out.extend_from_slice(&self.required_metadata_frontier.to_le_bytes());
        #[expect(
            clippy::expect_used,
            reason = "`dedup_capacity` is a client table capacity, which config validation and \
                      `ClientTable::commit_capacity` cap at 2^16, or a decoded `u32`"
        )]
        out.extend_from_slice(
            &u32::try_from(self.dedup_capacity)
                .expect("bounded retry capacity")
                .to_le_bytes(),
        );
        self.encode_offset_sections(&mut out);
        self.encode_dedup_section(&mut out);
        self.encode_ownership_section(&mut out);
        let retirement_bytes = self
            .owner_retirement
            .as_ref()
            .map_or_default(WireEncode::to_bytes);
        #[expect(
            clippy::expect_used,
            reason = "a retirement catalog passed `decode_from`, which caps its ids at \
                      `CONSUMER_GROUP_OWNERS_MAX` (2^20), so it encodes to about 8 MiB at most"
        )]
        out.extend_from_slice(
            &u32::try_from(retirement_bytes.len())
                .expect("bounded owner retirement")
                .to_le_bytes(),
        );
        out.extend_from_slice(&retirement_bytes);
        out.push(u8::from(self.prepare_checksum.is_some()));
        out.extend_from_slice(&self.prepare_checksum.unwrap_or(0).to_le_bytes());
        #[expect(
            clippy::expect_used,
            reason = "the checkpoint prepare is a journal prepare, which admission and the WAL \
                      keep within `PREPARE_BYTES_MAX` (64 MiB), or a decoded one capped the same"
        )]
        out.extend_from_slice(
            &u32::try_from(self.checkpoint_prepare.len())
                .expect("bounded checkpoint prepare")
                .to_le_bytes(),
        );
        out.extend_from_slice(&self.checkpoint_prepare);
        out.extend_from_slice(&self.retirement_paid_through.to_le_bytes());
        Self::encode_producer_section(&self.producers, &mut out);
        self.encode_machine_section(&mut out);
        debug_assert_eq!(out.len() + size_of::<u64>(), reserved, "encode reservation");
        let trailer = state_artifact_checksum(&out);
        out.extend_from_slice(&trailer.to_le_bytes());
        out
    }

    /// The count of each offset kind and of `dedup`, then the offset entries
    /// of every kind.
    fn encode_offset_sections(&self, out: &mut Vec<u8>) {
        let sections = self.offset_sections();
        for entries in sections {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "each kind holds at most `CONSUMER_OFFSETS_ENTRIES_MAX` (2^20) entries: \
                          `offsets_wire_snapshot` checks that first, decode caps a decoded wire \
                          the same, and a retry checkpoint holds none"
            )]
            out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "`dedup` lists the occupied slots of a client table, which holds at most \
                      its capacity; the config and `ClientTable::commit_capacity` cap that at \
                      2^16"
        )]
        out.extend_from_slice(&(self.dedup.len() as u32).to_le_bytes());
        for (id, offset) in sections.iter().copied().flatten() {
            out.extend_from_slice(&id.to_le_bytes());
            out.extend_from_slice(&offset.to_le_bytes());
        }
        if !self.link_generations.is_empty() {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "one generation per external group, which holds at most \
                          `CONSUMER_OFFSETS_ENTRIES_MAX` (2^20) entries"
            )]
            out.extend_from_slice(&(self.link_generations.len() as u32).to_le_bytes());
            for (id, generation) in &self.link_generations {
                out.extend_from_slice(&id.to_le_bytes());
                out.extend_from_slice(&generation.to_le_bytes());
            }
        }
    }

    /// The link generation stored with the offset of external group `id`.
    pub(crate) fn link_generation(&self, id: u32) -> LinkGeneration {
        self.link_generations
            .binary_search_by_key(&id, |(group_id, _)| *group_id)
            .map_or(LinkGeneration::NONE, |index| self.link_generations[index].1)
    }

    fn release_version(&self) -> u8 {
        if !self.link_generations.is_empty() {
            CONSUMER_OFFSETS_LINKED_VERSION
        } else if crate::release_activation::release_part(self.machines.as_ref()).is_some() {
            CONSUMER_OFFSETS_ACTIVATED_VERSION
        } else if self.machines.as_ref().is_some_and(|snapshot| {
            snapshot
                .machines()
                .any(|(id, _)| id == crate::handover::HANDOVER_MACHINE)
        }) {
            super::CONSUMER_OFFSETS_HANDOVER_VERSION
        } else {
            CONSUMER_OFFSETS_VERSION
        }
    }

    fn encode_dedup_section(&self, out: &mut Vec<u8>) {
        for entry in &self.dedup {
            out.extend_from_slice(&entry.client.to_le_bytes());
            out.extend_from_slice(&entry.watermark.to_le_bytes());
            out.extend_from_slice(&entry.latest_commit.to_le_bytes());
            out.extend_from_slice(&entry.user_id.to_le_bytes());
            out.extend_from_slice(&entry.committed_window.to_le_bytes());
            out.extend_from_slice(&entry.session.to_le_bytes());
            #[expect(
                clippy::expect_used,
                reason = "a decoded receipt passed `decode_dedup_section`, which caps it at \
                          `PARTITION_RECEIPT_BYTES_MAX`. A live one is the cached reply frame of \
                          one partition op, and no check bounds its length"
            )]
            out.extend_from_slice(
                &u32::try_from(entry.reply.len())
                    .expect("bounded partition receipt")
                    .to_le_bytes(),
            );
            out.extend_from_slice(&entry.reply);
        }
    }

    /// The installed owners, then the history fence if any.
    fn encode_ownership_section(&self, out: &mut Vec<u8>) {
        #[expect(
            clippy::expect_used,
            reason = "`apply_consumer_group_owner` refuses an owner past \
                      `CONSUMER_OFFSETS_ENTRIES_MAX` (2^20), and decode caps a decoded table the \
                      same"
        )]
        out.extend_from_slice(
            &u32::try_from(self.owners.len())
                .expect("bounded ownership count")
                .to_le_bytes(),
        );
        let mut encoded_owner =
            bytes::BytesMut::with_capacity(InstallConsumerGroupOwnerRequest::ENCODED_SIZE);
        for installed in &self.owners {
            encoded_owner.clear();
            installed.installation.encode(&mut encoded_owner);
            out.extend_from_slice(&encoded_owner);
            out.extend_from_slice(&installed.partition_op.to_le_bytes());
        }
        out.push(u8::from(self.history_transition.is_some()));
        if let Some(installed) = self.history_transition {
            out.extend_from_slice(&installed.transition.to_bytes());
            out.extend_from_slice(&installed.partition_op.to_le_bytes());
        }
    }

    pub(crate) fn producer_section_encoded_size<'a>(
        producers: impl Iterator<Item = (u64, &'a ProducerEntry)>,
    ) -> usize {
        size_of::<u32>()
            + producers
                .map(|(_, entry)| {
                    PRODUCER_ENTRY_PREFIX_LEN + entry.batches().len() * PRODUCER_BATCH_LEN
                })
                .sum::<usize>()
    }

    pub(crate) fn encode_producer_section(producers: &[(u64, ProducerEntry)], out: &mut Vec<u8>) {
        #[expect(
            clippy::expect_used,
            reason = "`ProducerTable::expire` keeps at most `PRODUCERS_MAX` (4096) producers, \
                      and decode caps a decoded table the same"
        )]
        out.extend_from_slice(
            &u32::try_from(producers.len())
                .expect("bounded producer count")
                .to_le_bytes(),
        );
        for (producer_id, entry) in producers {
            out.extend_from_slice(&producer_id.to_le_bytes());
            out.extend_from_slice(&entry.epoch.to_le_bytes());
            out.extend_from_slice(&entry.last_timestamp.to_le_bytes());
            #[expect(
                clippy::cast_possible_truncation,
                reason = "`batches` slices an array of `PRODUCER_BATCHES_RETAINED` (5) entries"
            )]
            out.push(entry.batches().len() as u8);
            for batch in entry.batches() {
                out.extend_from_slice(&batch.first_sequence.to_le_bytes());
                out.extend_from_slice(&batch.last_sequence.to_le_bytes());
                out.extend_from_slice(&batch.base_offset.to_le_bytes());
            }
        }
    }

    /// Decode and validate a peer's consumer-offset artifact.
    ///
    /// The artifact checksum already verified transit; these validations are
    /// about the PEER's encoder (duplicate ids, count fields, trailing
    /// bytes), which the transit checksum cannot vouch for. Offset-value
    /// sanity is deliberately NOT here: it needs the installed end offset,
    /// so the install clamps, mirroring boot recovery. External group values
    /// are never clamped.
    ///
    /// # Errors
    /// Any [`ConsumerOffsetsWireError`]; the input is never partially
    /// trusted.
    pub fn decode(bytes: &[u8]) -> Result<Self, ConsumerOffsetsWireError> {
        let content = split_verified_trailer(bytes).map_err(|mismatch| match mismatch {
            None => ConsumerOffsetsWireError::Truncated,
            Some((expected, actual)) => {
                ConsumerOffsetsWireError::ChecksumMismatch { expected, actual }
            }
        })?;
        let mut cursor = LeCursor::new(content);
        let magic = cursor.take(CONSUMER_OFFSETS_MAGIC.len())?;
        let version = cursor.u8()?;
        if magic != CONSUMER_OFFSETS_MAGIC {
            return Err(ConsumerOffsetsWireError::BadMagic);
        }
        if !(CONSUMER_OFFSETS_VERSION_MIN..=CONSUMER_OFFSETS_LINKED_VERSION).contains(&version) {
            return Err(ConsumerOffsetsWireError::UnsupportedVersion { version });
        }
        let next_offset = cursor.u64()?;
        let emptied_at = cursor.u64()?;
        let required_metadata_frontier = cursor.u64()?;
        let dedup_capacity = cursor.u32()? as usize;
        let consumer_count = cursor.u32()?;
        let group_count = cursor.u32()?;
        let external_group_count = cursor.u32()?;
        let dedup_count = cursor.u32()?;
        if dedup_capacity > CLIENTS_TABLE_SLOT_MAX {
            return Err(ConsumerOffsetsWireError::InvalidCapacity);
        }
        if dedup_count as usize > dedup_capacity {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: "dedup",
                count: dedup_count,
                max: u32::try_from(dedup_capacity).unwrap_or(u32::MAX),
            });
        }
        let consumers = Self::decode_section(&mut cursor, "consumers", consumer_count)?;
        let groups = Self::decode_section(&mut cursor, "groups", group_count)?;
        let external_groups =
            Self::decode_section(&mut cursor, "external groups", external_group_count)?;
        let link_generations =
            Self::decode_link_generations(&mut cursor, version, &external_groups)?;
        let dedup = Self::decode_dedup_section(&mut cursor, dedup_count)?;
        let owners = Self::decode_ownership_section(&mut cursor, required_metadata_frontier)?;
        let history_transition =
            Self::decode_history_section(&mut cursor, required_metadata_frontier)?;
        let owner_retirement =
            Self::decode_retirement_section(&mut cursor, required_metadata_frontier)?;
        let (prepare_checksum, checkpoint_prepare) = Self::decode_prepare_section(&mut cursor)?;
        // Version 8 builds from before retirement debt end at the prepare.
        let retirement_paid_through = if version > CONSUMER_OFFSETS_VERSION_MIN
            || cursor.remaining().len() >= size_of::<u64>()
        {
            cursor.u64()?
        } else {
            0
        };
        let producers = if version == CONSUMER_OFFSETS_VERSION_MIN {
            Vec::new()
        } else {
            Self::decode_producer_section(&mut cursor)?
        };
        let machines = if version == CONSUMER_OFFSETS_VERSION_MIN {
            None
        } else {
            Self::decode_machine_section(&mut cursor)?
        };
        let release_floor = crate::release_activation::release_part(machines.as_ref());
        // Version 13 names no activation: a build that reads it reads both.
        if (version != CONSUMER_OFFSETS_LINKED_VERSION
            && matches!(version, 10 | CONSUMER_OFFSETS_ACTIVATED_VERSION)
                != release_floor.is_some())
            || release_floor.is_some_and(|floor| {
                crate::release_activation::PartitionReleaseFloor::decode(floor)
                    .is_none_or(|floor| floor.metadata_op() > required_metadata_frontier)
            })
        {
            return Err(ConsumerOffsetsWireError::InvalidActivationFloor);
        }
        if !cursor.remaining().is_empty() {
            // Distinct from `Truncated`: extra bytes past the optional machine
            // section, the last one version 9 can carry, point at a NEWER
            // encoder, and telling the operator the artifact is short would
            // send them the wrong way. A section after it needs version 10,
            // since an optional tail cannot tell what follows it.
            return Err(ConsumerOffsetsWireError::TrailingBytes {
                extra: cursor.remaining().len(),
            });
        }
        Ok(Self {
            dedup_capacity,
            required_metadata_frontier,
            prepare_checksum,
            checkpoint_prepare,
            next_offset,
            emptied_at,
            consumers,
            groups,
            external_groups,
            link_generations,
            dedup,
            owners,
            history_transition,
            owner_retirement,
            retirement_paid_through,
            producers,
            machines,
        })
    }

    /// The link generation section, which only version 13 carries: at least
    /// one, ascending by id, each not [`LinkGeneration::NONE`] and naming an
    /// external group of `external_groups`.
    fn decode_link_generations(
        cursor: &mut LeCursor<'_>,
        version: u8,
        external_groups: &[(u32, u64)],
    ) -> Result<Vec<(u32, LinkGeneration)>, ConsumerOffsetsWireError> {
        const SECTION: &str = "link generations";
        if version != CONSUMER_OFFSETS_LINKED_VERSION {
            return Ok(Vec::new());
        }
        let count = cursor.u32()?;
        // Each generation names an external group, so `external_groups`
        // bounds the count before the reservation.
        if count as usize > external_groups.len() {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: SECTION,
                count,
                max: u32::try_from(external_groups.len()).unwrap_or(u32::MAX),
            });
        }
        if count == 0 {
            return Err(ConsumerOffsetsWireError::InvalidLinkGeneration { id: 0 });
        }
        let mut generations = Vec::with_capacity(count as usize);
        let mut previous: Option<u32> = None;
        for _ in 0..count {
            let id = cursor.u32()?;
            let revision = cursor.u64()?;
            let view = cursor.u32()?;
            if previous.is_some_and(|previous| id <= previous) {
                return Err(ConsumerOffsetsWireError::NonAscendingId {
                    section: SECTION,
                    id,
                });
            }
            previous = Some(id);
            let generation = LinkGeneration { revision, view };
            if generation.is_none()
                || external_groups
                    .binary_search_by_key(&id, |(group_id, _)| *group_id)
                    .is_err()
            {
                return Err(ConsumerOffsetsWireError::InvalidLinkGeneration { id });
            }
            generations.push((id, generation));
        }
        Ok(generations)
    }

    /// `[length u32 | snapshot bytes]`, absent without machines.
    ///
    /// # Panics
    /// When the snapshot is past `u32::MAX` bytes, which the capture bound of
    /// [`SNAPSHOT_BYTES_MAX`] rules out.
    fn encode_machine_section(&self, out: &mut Vec<u8>) {
        if let Some(machines) = &self.machines {
            #[expect(
                clippy::expect_used,
                reason = "`StateMachines::snapshot_at` refuses a snapshot past \
                          `SNAPSHOT_BYTES_MAX` (16 MiB), and decode caps a decoded one the same"
            )]
            let length =
                u32::try_from(machines.encoded_size()).expect("bounded state machine snapshot");
            out.extend_from_slice(&length.to_le_bytes());
            machines.encode_into(out);
        }
    }

    fn decode_machine_section(
        cursor: &mut LeCursor<'_>,
    ) -> Result<Option<StateMachineSnapshot>, ConsumerOffsetsWireError> {
        if cursor.remaining().is_empty() {
            return Ok(None);
        }
        let length = cursor.u32()? as usize;
        if length > SNAPSHOT_BYTES_MAX {
            return Err(ConsumerOffsetsWireError::InvalidStateMachines(
                SnapshotDecodeError::TooLarge { length },
            ));
        }
        StateMachineSnapshot::decode(cursor.take(length)?)
            .map(Some)
            .map_err(ConsumerOffsetsWireError::InvalidStateMachines)
    }

    /// The producer section, ascending by producer id. Every field stays
    /// within its maximum, and each producer has at least one batch. Only the
    /// newest [`PRODUCER_BATCHES_RETAINED`] batches are kept, so a writer with
    /// another window needs no new version.
    pub(crate) fn decode_producer_section(
        cursor: &mut LeCursor<'_>,
    ) -> Result<Vec<(u64, ProducerEntry)>, ConsumerOffsetsWireError> {
        let count = cursor.u32()?;
        if count as usize > PRODUCERS_MAX {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: "producers",
                count,
                max: u32::try_from(PRODUCERS_MAX).unwrap_or(u32::MAX),
            });
        }
        if count as usize * PRODUCER_ENTRY_PREFIX_LEN > cursor.remaining().len() {
            return Err(ConsumerOffsetsWireError::Truncated);
        }
        let mut producers = Vec::with_capacity(count as usize);
        let mut previous = None;
        for _ in 0..count {
            let producer_id = cursor.u64()?;
            let epoch = u16::from_le_bytes(
                cursor
                    .take(size_of::<u16>())?
                    .try_into()
                    .map_err(|_| ConsumerOffsetsWireError::Truncated)?,
            );
            let last_timestamp = cursor.u64()?;
            let batch_count = usize::from(cursor.u8()?);
            if producer_id > BatchProducer::PRODUCER_ID_MAX
                || epoch > BatchProducer::EPOCH_MAX
                || batch_count == 0
                || previous.is_some_and(|previous| previous >= producer_id)
            {
                return Err(ConsumerOffsetsWireError::InvalidProducer);
            }
            previous = Some(producer_id);
            let dropped = batch_count.saturating_sub(PRODUCER_BATCHES_RETAINED);
            let mut batches = [ProducerBatch::default(); PRODUCER_BATCHES_RETAINED];
            for index in 0..batch_count {
                let batch = ProducerBatch {
                    first_sequence: cursor.u32()?,
                    last_sequence: cursor.u32()?,
                    base_offset: cursor.u64()?,
                };
                if batch.first_sequence > BatchProducer::SEQUENCE_MAX
                    || batch.last_sequence > BatchProducer::SEQUENCE_MAX
                {
                    return Err(ConsumerOffsetsWireError::InvalidProducer);
                }
                if let Some(slot) = index.checked_sub(dropped) {
                    batches[slot] = batch;
                }
            }
            let entry =
                ProducerEntry::restored(epoch, last_timestamp, &batches[..batch_count - dropped])
                    .ok_or(ConsumerOffsetsWireError::InvalidProducer)?;
            producers.push((producer_id, entry));
        }
        Ok(producers)
    }

    /// The offset section of each kind, in [`ConsumerKind::ALL`] order.
    pub(crate) fn offset_sections(&self) -> [&[(u32, u64)]; ConsumerKind::COUNT] {
        [&self.consumers, &self.groups, &self.external_groups]
    }

    fn encoded_size(&self) -> usize {
        CONSUMER_OFFSETS_MAGIC.len()
            + size_of::<u8>()
            + 3 * size_of::<u64>()
            + (ConsumerKind::COUNT + 2) * size_of::<u32>()
            + self
                .offset_sections()
                .iter()
                .map(|entries| entries.len())
                .sum::<usize>()
                * (size_of::<u32>() + size_of::<u64>())
            + if self.link_generations.is_empty() {
                0
            } else {
                size_of::<u32>()
                    + self.link_generations.len()
                        * (size_of::<u32>() + LinkGeneration::ENCODED_SIZE)
            }
            + self.dedup.len() * DEDUP_ENTRY_LEN
            + self
                .dedup
                .iter()
                .map(|entry| entry.reply.len())
                .sum::<usize>()
            + size_of::<u8>()
            + size_of::<u128>()
            + size_of::<u32>()
            + self.checkpoint_prepare.len()
            + size_of::<u32>()
            + self.owners.len() * OWNERSHIP_ENTRY_LEN
            + size_of::<u8>()
            + self.history_transition.map_or(0, |_| {
                TransitionPartitionHistoryRequest::ENCODED_SIZE + size_of::<u64>()
            })
            + size_of::<u32>()
            + self
                .owner_retirement
                .as_ref()
                .map_or(0, WireEncode::encoded_size)
            + Self::producer_section_encoded_size(
                self.producers.iter().map(|(id, entry)| (*id, entry)),
            )
            + self
                .machines
                .as_ref()
                .map_or(0, |machines| size_of::<u32>() + machines.encoded_size())
            + size_of::<u64>()
            + size_of::<u64>()
    }

    fn decode_history_section(
        cursor: &mut LeCursor<'_>,
        metadata_frontier: u64,
    ) -> Result<Option<InstalledPartitionHistory>, ConsumerOffsetsWireError> {
        match cursor.u8()? {
            0 => Ok(None),
            1 => {
                let transition = TransitionPartitionHistoryRequest::decode_from(
                    cursor.take(TransitionPartitionHistoryRequest::ENCODED_SIZE)?,
                )
                .map_err(|_| ConsumerOffsetsWireError::InvalidOwnership)?;
                let partition_op = cursor.u64()?;
                if transition.metadata_op > metadata_frontier || partition_op == 0 {
                    return Err(ConsumerOffsetsWireError::InvalidOwnership);
                }
                Ok(Some(InstalledPartitionHistory {
                    transition,
                    partition_op,
                }))
            }
            _ => Err(ConsumerOffsetsWireError::InvalidOwnership),
        }
    }

    /// The prepare checksum and the checkpoint prepare.
    fn decode_prepare_section(
        cursor: &mut LeCursor<'_>,
    ) -> Result<(Option<u128>, Vec<u8>), ConsumerOffsetsWireError> {
        let present = cursor.u8()?;
        let checksum = cursor.u128()?;
        let prepare_checksum = match present {
            0 if checksum == 0 => None,
            1 => Some(checksum),
            _ => return Err(ConsumerOffsetsWireError::InvalidPrepareChecksum),
        };
        let prepare_length = cursor.u32()? as usize;
        if prepare_length > journal::partition_journal::PREPARE_BYTES_MAX {
            return Err(ConsumerOffsetsWireError::InvalidPrepareChecksum);
        }
        let checkpoint_prepare = cursor.take(prepare_length)?.to_vec();
        Ok((prepare_checksum, checkpoint_prepare))
    }

    fn decode_retirement_section(
        cursor: &mut LeCursor<'_>,
        metadata_frontier: u64,
    ) -> Result<Option<RetireConsumerGroupOwnersRequest>, ConsumerOffsetsWireError> {
        let retirement_length = cursor.u32()? as usize;
        if retirement_length == 0 {
            Ok(None)
        } else {
            let catalog =
                RetireConsumerGroupOwnersRequest::decode_from(cursor.take(retirement_length)?)
                    .map_err(|_| ConsumerOffsetsWireError::InvalidOwnership)?;
            if catalog.metadata_op > metadata_frontier {
                return Err(ConsumerOffsetsWireError::InvalidOwnership);
            }
            Ok(Some(catalog))
        }
    }

    fn decode_ownership_section(
        cursor: &mut LeCursor<'_>,
        metadata_frontier: u64,
    ) -> Result<Vec<InstalledConsumerGroupOwner>, ConsumerOffsetsWireError> {
        let count = cursor.u32()?;
        if count > CONSUMER_OFFSETS_ENTRIES_MAX {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: "owners",
                count,
                max: CONSUMER_OFFSETS_ENTRIES_MAX,
            });
        }
        if count as usize * OWNERSHIP_ENTRY_LEN > cursor.remaining().len() {
            return Err(ConsumerOffsetsWireError::Truncated);
        }
        let mut owners = Vec::with_capacity(count as usize);
        let mut previous = None;
        for _ in 0..count {
            let installation = InstallConsumerGroupOwnerRequest::decode_from(
                cursor.take(InstallConsumerGroupOwnerRequest::ENCODED_SIZE)?,
            )
            .map_err(|_| ConsumerOffsetsWireError::InvalidOwnership)?;
            let partition_op = cursor.u64()?;
            if partition_op == 0
                || installation.group_id > u64::from(u32::MAX)
                || previous.is_some_and(|id| id >= installation.group_id)
                || installation.metadata_op > metadata_frontier
            {
                return Err(ConsumerOffsetsWireError::InvalidOwnership);
            }
            previous = Some(installation.group_id);
            owners.push(InstalledConsumerGroupOwner {
                installation,
                partition_op,
            });
        }
        Ok(owners)
    }

    pub(super) fn validate_owners(
        &self,
        incarnation: u64,
        through_op: u64,
    ) -> Result<(), ConsumerOffsetsWireError> {
        if self.history_transition.is_some_and(|installed| {
            installed.partition_op > through_op || installed.transition.incarnation != incarnation
        }) {
            return Err(ConsumerOffsetsWireError::InvalidOwnership);
        }
        // The delete fence is terminal, so every owner was installed before it.
        if self.owners.iter().any(|installed| {
            installed.partition_op > through_op
                || installed.installation.incarnation != incarnation
                || self
                    .history_transition
                    .is_some_and(|history| installed.partition_op >= history.partition_op)
        }) {
            return Err(ConsumerOffsetsWireError::InvalidOwnership);
        }
        if self.owner_retirement.as_ref().is_some_and(|catalog| {
            catalog.incarnation != incarnation
                || self.owners.iter().any(|installed| {
                    catalog.retires(installed.installation.group_id)
                        && !installed.installation.owner.is_unassigned()
                })
        }) {
            return Err(ConsumerOffsetsWireError::InvalidOwnership);
        }
        Ok(())
    }

    /// Same guards as [`Self::decode_section`] at the dedup stride: peer count
    /// against the ceiling, then against the bytes actually present, then
    /// ascending-strict client order so the encoding stays canonical. Client
    /// zero is the reserved id no ingress admits, so an artifact carrying it is
    /// a peer bug and fails closed rather than being silently dropped at
    /// install.
    fn decode_dedup_section(
        cursor: &mut LeCursor<'_>,
        count: u32,
    ) -> Result<Vec<DedupWatermark>, ConsumerOffsetsWireError> {
        if count > CONSUMER_OFFSETS_ENTRIES_MAX {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section: "dedup",
                count,
                max: CONSUMER_OFFSETS_ENTRIES_MAX,
            });
        }
        if count as usize * DEDUP_ENTRY_LEN > cursor.remaining().len() {
            return Err(ConsumerOffsetsWireError::Truncated);
        }
        let mut entries = Vec::with_capacity(count as usize);
        let mut previous: Option<u128> = None;
        for _ in 0..count {
            let client = cursor.u128()?;
            let watermark = cursor.u64()?;
            let latest_commit = cursor.u64()?;
            let user_id = cursor.u32()?;
            let committed_window = cursor.u128()?;
            let session = cursor.u64()?;
            let reply_length = cursor.u32()? as usize;
            if reply_length < size_of::<ReplyHeader>() || reply_length > PARTITION_RECEIPT_BYTES_MAX
            {
                return Err(ConsumerOffsetsWireError::InvalidReceipt);
            }
            let reply = cursor.take(reply_length)?.to_vec();
            if client == 0 {
                return Err(ConsumerOffsetsWireError::ReservedClient);
            }
            if previous.is_some_and(|previous| client <= previous) {
                return Err(ConsumerOffsetsWireError::NonAscendingClient { client });
            }
            previous = Some(client);
            entries.push(DedupWatermark {
                client,
                user_id,
                watermark,
                latest_commit,
                committed_window,
                session,
                reply,
            });
        }
        Ok(entries)
    }

    fn decode_section(
        cursor: &mut LeCursor<'_>,
        section: &'static str,
        count: u32,
    ) -> Result<Vec<(u32, u64)>, ConsumerOffsetsWireError> {
        // Ceiling BEFORE the reservation: `count` is peer input and this is
        // the only check between it and an eager allocation.
        if count > CONSUMER_OFFSETS_ENTRIES_MAX {
            return Err(ConsumerOffsetsWireError::TooManyEntries {
                section,
                count,
                max: CONSUMER_OFFSETS_ENTRIES_MAX,
            });
        }
        // The count is peer input and the reservation is 12 bytes per element
        // after alignment, so it is checked against the bytes actually present
        // before allocating: a ~30 byte artifact could otherwise ask for tens of
        // megabytes across the offset sections. 12 is the wire stride below, and
        // the guard is a lower bound on purpose: other sections, the dedup
        // section and the prepare trail each one, so only "at least this many
        // bytes present" holds for every call. Demanding that `12 * count` be
        // all that remains would reject valid input.
        if count as usize * (size_of::<u32>() + size_of::<u64>()) > cursor.remaining().len() {
            return Err(ConsumerOffsetsWireError::Truncated);
        }
        let mut entries = Vec::with_capacity(count as usize);
        let mut previous: Option<u32> = None;
        for _ in 0..count {
            let id = cursor.u32()?;
            let offset = cursor.u64()?;
            // Ascending-strict doubles as the duplicate reject and makes the
            // encoding canonical: one table, one byte sequence.
            if previous.is_some_and(|previous| id <= previous) {
                return Err(ConsumerOffsetsWireError::NonAscendingId { section, id });
            }
            previous = Some(id);
            entries.push((id, offset));
        }
        Ok(entries)
    }
}
