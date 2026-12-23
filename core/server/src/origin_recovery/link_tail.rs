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

//! The tail of a `geo_link` partition: what the retired cluster committed
//! past the last segment its store holds. Only the shadow topics of the
//! linked peers hold it. A peer serves a shadow batch without the flags of a
//! linked batch, so the bytes are the ones the retired cluster stored, at its
//! offsets and with its timestamps.
//!
//! The recovery asks every linked peer where it holds the shadow of the
//! partition, named by the retired cluster, its stream and topic ids and
//! the topic's creation revision, so a shadow of an earlier topic of the
//! same name never answers. It then asks where that shadow ends, pinned to
//! the shadow partition's incarnation, and reads the tail from the peer that
//! holds the most. It goes on
//! only once it knows what every peer holds: a peer that gave no answer can
//! hold the longest tail, and a partition that restarts below what a shadow
//! holds writes other messages at offsets that shadow already took. Until
//! then the recovery waits, unless the operator accepts the loss of what the
//! unknown peers hold.

use std::time::Duration;

use iggy_binary_protocol::codes::GET_SHADOW_PARTITION_CODE;
use iggy_binary_protocol::linked::carries_linked_flags;
use iggy_binary_protocol::requests::partitions::GetShadowPartitionRequest;
use iggy_binary_protocol::responses::partitions::ShadowPartitionResponse;
use iggy_binary_protocol::{WireConsumer, WireIdentifier};
use iggy_common::IggyError;
use iggy_object_store::{KeyLayout, ObjectStore, ObjectStoreError};
use partitions::{TailPage, TailPageWriter};
use peer_link::{
    BatchAssembler, FetchRequest, FetchStart, FetchTarget, FetchedPartition, LinkError,
};
use shard::peer_links::PeerLinks;

/// The most bytes of one read of a shadow partition.
const READ_BYTES: u32 = 4 * 1024 * 1024;
/// The most messages of one read of a shadow partition.
const READ_COUNT: u32 = 100_000;
/// The consumer the reads name. They store no offset.
const READ_CONSUMER: u32 = 1;

/// The partition of a retired `geo_link` topic whose tail a recovery reads.
#[derive(Debug, Clone)]
pub(super) struct TailTarget {
    /// The partition as the retired cluster wrote it, which names its shadow
    /// in every peer.
    pub shadow: GetShadowPartitionRequest,
    /// Where the tail starts.
    pub store_end: u64,
}

/// Where a peer holds the shadow of a partition: the ids of its stream and
/// topic there, and the partition's incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ShadowPartition {
    pub stream_id: u32,
    pub topic_id: u32,
    pub incarnation: u64,
}

impl TailTarget {
    fn request(&self, shadow: ShadowPartition, start: u64, max_bytes: u32) -> FetchRequest {
        FetchRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(READ_CONSUMER)),
            stream_id: WireIdentifier::numeric(shadow.stream_id),
            topic_id: WireIdentifier::numeric(shadow.topic_id),
            wait: Duration::ZERO,
            min_count: 1,
            count: READ_COUNT,
            max_bytes,
            auto_commit: false,
            metadata_op: 0,
            targets: vec![FetchTarget {
                partition_id: self.shadow.partition_id,
                start: FetchStart::Offset(start),
                max_bytes,
                incarnation: Some(shadow.incarnation),
                owner_generation: 0,
            }],
        }
    }
}

/// What one peer answered of its shadow of a partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PeerAnswer {
    /// The shadow holds every offset from the store's end up to `end`,
    /// exclusive. An `end` at the store's end holds nothing past it, and so
    /// does a peer that holds no shadow, `None`.
    Holds {
        end: u64,
        shadow: Option<ShadowPartition>,
    },
    /// The shadow holds offsets past the store's end that it cannot continue
    /// the log with: its first batch is above the store's end, or its copy
    /// breaks before `first`. It resumes at `first`, above the store's end,
    /// and holds offsets up to `end`, exclusive.
    Gap { first: u64, end: u64 },
    /// What the peer holds is unknown, for this reason: it could not be
    /// asked, or its answer did not say.
    NoAnswer(String),
}

/// Where a recovery takes the tail of a partition from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TailChoice {
    /// From the peer at this index, up to `end`, exclusive. With
    /// `loss_accepted`, a peer may hold offsets past `end`, and the operator
    /// accepts their loss.
    Pull {
        peer: usize,
        end: u64,
        loss_accepted: bool,
    },
    /// Every peer answered, and none holds anything past the store's end.
    Nothing,
    /// No peer gives a tail, a peer may hold offsets past the store's end,
    /// and the operator accepts their loss.
    AcceptLoss,
    /// A peer may hold offsets past what the recovery can take: it waits.
    Wait,
}

/// The peer that holds the most past `store_end`, the first of them in the
/// order of `answers` on a tie, once no peer may hold more than it: every
/// peer answered, and no shadow that cannot continue the log goes on past
/// it. See [`TailChoice`].
pub(super) fn choose(answers: &[PeerAnswer], store_end: u64, accept_link_loss: bool) -> TailChoice {
    let mut best: Option<(usize, u64)> = None;
    for (peer, answer) in answers.iter().enumerate() {
        if let PeerAnswer::Holds { end, .. } = answer
            && *end > store_end
            && best.is_none_or(|(_, longest)| *end > longest)
        {
            best = Some((peer, *end));
        }
    }
    let cutover = best.map_or(store_end, |(_, end)| end);
    // Without a linked peer nothing tells what the shadows hold.
    let unsettled = answers.is_empty()
        || answers.iter().any(|answer| match answer {
            PeerAnswer::Holds { .. } => false,
            PeerAnswer::Gap { end, .. } => *end > cutover,
            PeerAnswer::NoAnswer(_) => true,
        });
    match best {
        _ if unsettled && !accept_link_loss => TailChoice::Wait,
        Some((peer, end)) => TailChoice::Pull {
            peer,
            end,
            loss_accepted: unsettled,
        },
        None if unsettled => TailChoice::AcceptLoss,
        None => TailChoice::Nothing,
    }
}

/// Ask the peer `origin` where it holds the shadow of `target`, and where
/// that shadow ends.
pub(super) async fn probe(links: &PeerLinks, origin: &str, target: &TailTarget) -> PeerAnswer {
    let verified = match links.verified(origin).await {
        Ok(verified) => verified,
        Err(unusable) => return PeerAnswer::NoAnswer(unusable.to_string()),
    };
    let held = verified
        .link()
        .call(GET_SHADOW_PARTITION_CODE, &target.shadow)
        .await;
    let answer = match held {
        Ok(ShadowPartitionResponse::NotHeld) => PeerAnswer::Holds {
            end: target.store_end,
            shadow: None,
        },
        Ok(ShadowPartitionResponse::Held {
            stream_id,
            topic_id,
            incarnation,
        }) => {
            let shadow = ShadowPartition {
                stream_id,
                topic_id,
                incarnation,
            };
            let request = target.request(shadow, target.store_end, READ_BYTES);
            match verified.link().fetch(&request).await {
                Ok(partitions) => partitions.first().map_or_else(
                    || PeerAnswer::NoAnswer("the peer answered for no partition".to_owned()),
                    |partition| answer_of(partition, target.store_end, shadow),
                ),
                Err(error) => {
                    links.note_failure(origin, &error);
                    failed(&error, target.store_end)
                }
            }
        }
        Err(error) => {
            links.note_failure(origin, &error);
            PeerAnswer::NoAnswer(error.to_string())
        }
    };
    if verified.is_current() {
        answer
    } else {
        PeerAnswer::NoAnswer("the link changed its session during the read".to_owned())
    }
}

/// Why a pull gave no tail.
#[derive(Debug)]
pub(super) enum PullError {
    /// The peer gave no tail it can be trusted for.
    Peer(String),
    /// A page of the tail could not be stored.
    Store(ObjectStoreError),
}

/// Read the batches of `shadow`, the shadow of `target` in the peer
/// `origin`, from the store's end up to `end`, whole and verified, back to
/// back, and store them
/// in the pages of `pages`, one page in memory at a time. Returns the pages,
/// which hold every offset up to `end` at least.
///
/// # Errors
/// See [`PullError`]. A shadow that gives less than `end` gives no tail: it
/// held up to `end` when the probe asked, and a partition that restarts
/// below it writes other messages at offsets that shadow holds.
pub(super) async fn pull<S: ObjectStore>(
    links: &PeerLinks,
    (origin, target): (&str, &TailTarget),
    (end, shadow): (u64, ShadowPartition),
    (store, layout): (&S, &KeyLayout),
    mut pages: TailPageWriter,
) -> Result<Vec<TailPage>, PullError> {
    let verified = links
        .verified(origin)
        .await
        .map_err(|unusable| PullError::Peer(unusable.to_string()))?;
    let mut read_at = target.store_end;
    let mut assembler = BatchAssembler::new();
    while pages.next_offset() < end {
        let request = target.request(shadow, read_at, READ_BYTES);
        let mut partitions = verified.link().fetch(&request).await.map_err(|error| {
            links.note_failure(origin, &error);
            PullError::Peer(error.to_string())
        })?;
        let partition = partitions
            .pop()
            .ok_or_else(|| PullError::Peer("the peer answered for no partition".to_owned()))?;
        if let Err(error) = &partition.status {
            return Err(PullError::Peer(error.to_string()));
        }
        let reached_end = partition.reached_end();
        let read_to = partition.next_offset;
        let mut whole = Vec::new();
        assembler
            .push(partition, &mut whole)
            .map_err(|error| PullError::Peer(error.to_string()))?;
        for batch in whole {
            let next = pages.next_offset();
            if batch.first_offset() != next || batch.is_head_cut() {
                return Err(PullError::Peer(format!(
                    "the peer's batch starts at {}, and the tail goes on at {next}",
                    batch.first_offset()
                )));
            }
            if u64::from(target.shadow.partition_id) != batch.header().partition_id
                || carries_linked_flags(batch.bytes())
            {
                return Err(PullError::Peer(format!(
                    "the peer's batch at {next} is not one of the partition"
                )));
            }
            batch
                .verify()
                .map_err(|error| PullError::Peer(error.to_string()))?;
            pages
                .push(store, layout, batch.bytes())
                .await
                .map_err(PullError::Store)?;
        }
        if reached_end || read_to <= read_at {
            break;
        }
        read_at = read_to;
    }
    if !verified.is_current() {
        return Err(PullError::Peer(
            "the link changed its session during the read".to_owned(),
        ));
    }
    if pages.next_offset() < end {
        return Err(PullError::Peer(format!(
            "the peer's shadow gave the tail up to {}, and it held up to {end} when asked",
            pages.next_offset()
        )));
    }
    pages.finish(store, layout).await.map_err(PullError::Store)
}

/// What the read of one partition of `shadow` says of it from `store_end`
/// on.
fn answer_of(partition: &FetchedPartition, store_end: u64, shadow: ShadowPartition) -> PeerAnswer {
    if let Err(error) = &partition.status {
        // The recovery's read is a non-waiting read named by offset, alone
        // in its request. A section the peer left out of its reply means it
        // served the read and found no message at the store's end, so the
        // shadow ends there and holds nothing more. A read its quota refused
        // fails the single-partition fetch as a whole and never reaches
        // here, so only a lost section is `NotRead`.
        if matches!(error, LinkError::NotRead) {
            return PeerAnswer::Holds {
                end: store_end,
                shadow: Some(shadow),
            };
        }
        return failed(error, store_end);
    }
    let end = partition.current_offset.saturating_add(1);
    if partition.batches.is_empty() {
        // An empty partition reports its current offset as 0, the same as
        // one that holds offset 0 only.
        let empty = store_end == 0 && partition.current_offset == 0;
        if end > store_end && !empty {
            return PeerAnswer::NoAnswer(format!(
                "the peer read nothing at {store_end}, and its shadow goes on to {}",
                partition.current_offset
            ));
        }
        return PeerAnswer::Holds {
            end: store_end,
            shadow: Some(shadow),
        };
    }
    // The read gives the shadow's batches from the store's end in order. The
    // recovery can take them only while they continue the log from the
    // store's end without a gap. A shadow whose first batch is above the
    // store's end, or whose copy breaks in the middle, holds offsets the
    // recovery cannot take as a tail: a restart below them would write other
    // messages at offsets that shadow already took, so the recovery waits or
    // the operator accepts the loss, see `choose`.
    let mut contiguous = store_end;
    for batch in &partition.batches {
        if batch.first_offset() != contiguous || batch.is_head_cut() {
            return PeerAnswer::Gap {
                first: batch.first_offset(),
                end: end.max(batch.end_offset()),
            };
        }
        contiguous = batch.end_offset();
    }
    PeerAnswer::Holds {
        end: end.max(store_end),
        shadow: Some(shadow),
    }
}

/// A shadow that went after the peer named it holds nothing past the
/// store's end. Any other failure of the whole read leaves what it holds
/// unknown. A lost section of the single-partition read is not a failure of
/// the whole read, so [`answer_of`] takes [`LinkError::NotRead`] as the
/// shadow ending at the store's end before it calls this.
fn failed(error: &LinkError, store_end: u64) -> PeerAnswer {
    let holds_nothing = match error {
        LinkError::Rejected(refusal) => matches!(
            refusal,
            IggyError::StreamIdNotFound(_)
                | IggyError::StreamNameNotFound(_)
                | IggyError::TopicIdNotFound(..)
                | IggyError::TopicNameNotFound(..)
                | IggyError::PartitionNotFound(..)
        ),
        LinkError::Transient(_)
        | LinkError::NotCommitted
        | LinkError::NotPrimary
        | LinkError::ConnectionLost
        | LinkError::Timeout
        | LinkError::Unreachable
        | LinkError::Fenced
        | LinkError::NotRead
        | LinkError::SessionChanged
        | LinkError::Permission(_)
        | LinkError::Protocol(_)
        | LinkError::InvalidRequest(_)
        | LinkError::Settings(_) => false,
    };
    if holds_nothing {
        PeerAnswer::Holds {
            end: store_end,
            shadow: None,
        }
    } else {
        PeerAnswer::NoAnswer(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::batch::{
        BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE, BatchHeader, calculate_batch_checksum,
    };
    use iggy_binary_protocol::primitives::partition_history::PartitionContext;
    use iggy_common::calculate_checksum;
    use peer_link::FetchedBatch;
    use server_common::iobuf::Owned;

    const STORE_END: u64 = 100;
    const SHADOW: ShadowPartition = ShadowPartition {
        stream_id: 4,
        topic_id: 2,
        incarnation: 3,
    };

    fn holds(end: u64) -> PeerAnswer {
        PeerAnswer::Holds {
            end,
            shadow: Some(SHADOW),
        }
    }

    fn no_answer() -> PeerAnswer {
        PeerAnswer::NoAnswer("unreachable".to_owned())
    }

    /// One whole batch record of `count` messages from `base_offset`.
    fn whole_batch(base_offset: u64, count: u32) -> FetchedBatch {
        let mut blob = Vec::new();
        for delta in 0..count {
            let payload = format!("message {}", base_offset + u64::from(delta));
            let mut frame = vec![0_u8; BATCH_MESSAGE_HEADER_SIZE];
            frame[8..24].copy_from_slice(&u128::from(base_offset + u64::from(delta)).to_le_bytes());
            frame[24..28].copy_from_slice(&delta.to_le_bytes());
            frame[28..32].copy_from_slice(&(delta * 10).to_le_bytes());
            frame[36..40].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
            frame.extend_from_slice(payload.as_bytes());
            let checksum = calculate_checksum(&frame[8..]);
            frame[..8].copy_from_slice(&checksum.to_le_bytes());
            blob.extend_from_slice(&frame);
        }
        let mut header = BatchHeader::new(0, 1_000, (BATCH_HEADER_SIZE + blob.len()) as u64, count);
        header.base_offset = base_offset;
        header.base_timestamp = 5_000;
        header.batch_checksum = calculate_batch_checksum(&header, &blob);
        let mut record = vec![0_u8; BATCH_HEADER_SIZE];
        header.encode_into(&mut record);
        record.extend_from_slice(&blob);
        let mut buffer = Owned::zeroed(FetchedBatch::HEADER_ROOM);
        buffer.extend_from_slice(&record);
        FetchedBatch::from_buffer(buffer).unwrap()
    }

    /// A read of a partition that holds `batches` and whose last committed
    /// offset is `current_offset`.
    fn read_with(batches: Vec<FetchedBatch>, current_offset: u64) -> FetchedPartition {
        FetchedPartition {
            partition_id: 1,
            status: Ok(()),
            current_offset,
            next_offset: current_offset.saturating_add(1),
            messages_count: 0,
            context: PartitionContext::default(),
            batches,
        }
    }

    #[test]
    fn given_peers_that_all_answered_when_choosing_should_pull_from_the_longest() {
        let answers = [
            holds(120),
            holds(STORE_END),
            holds(150),
            PeerAnswer::Gap {
                first: 130,
                end: 140,
            },
        ];

        for accept_link_loss in [false, true] {
            assert_eq!(
                choose(&answers, STORE_END, accept_link_loss),
                TailChoice::Pull {
                    peer: 2,
                    end: 150,
                    loss_accepted: false
                }
            );
        }
    }

    #[test]
    fn given_peers_that_hold_equal_tails_when_choosing_should_pull_from_the_first_configured() {
        let answers = [holds(STORE_END), holds(150), holds(150)];

        assert_eq!(
            choose(&answers, STORE_END, false),
            TailChoice::Pull {
                peer: 1,
                end: 150,
                loss_accepted: false
            }
        );
    }

    #[test]
    fn given_answers_that_hold_nothing_past_the_store_when_choosing_should_take_no_tail() {
        for answers in [
            vec![holds(STORE_END)],
            vec![holds(STORE_END), holds(STORE_END)],
        ] {
            for accept_link_loss in [false, true] {
                assert_eq!(
                    choose(&answers, STORE_END, accept_link_loss),
                    TailChoice::Nothing,
                    "{answers:?}"
                );
            }
        }
    }

    #[test]
    fn given_a_peer_that_may_hold_more_when_choosing_should_wait_unless_the_operator_accepts_the_loss()
     {
        let gap_past_the_store = PeerAnswer::Gap {
            first: 300,
            end: 310,
        };
        for answers in [
            vec![],
            vec![no_answer(), no_answer()],
            vec![holds(STORE_END), no_answer()],
            vec![no_answer(), gap_past_the_store.clone()],
            vec![holds(STORE_END), gap_past_the_store],
        ] {
            assert_eq!(
                choose(&answers, STORE_END, false),
                TailChoice::Wait,
                "{answers:?}"
            );
            assert_eq!(
                choose(&answers, STORE_END, true),
                TailChoice::AcceptLoss,
                "{answers:?}"
            );
        }
    }

    #[test]
    fn given_a_tail_and_a_peer_that_may_hold_more_when_choosing_should_wait_unless_the_operator_accepts_the_loss()
     {
        for answers in [
            vec![holds(120), no_answer()],
            vec![
                holds(120),
                PeerAnswer::Gap {
                    first: 130,
                    end: 160,
                },
            ],
        ] {
            assert_eq!(
                choose(&answers, STORE_END, false),
                TailChoice::Wait,
                "{answers:?}"
            );
            assert_eq!(
                choose(&answers, STORE_END, true),
                TailChoice::Pull {
                    peer: 0,
                    end: 120,
                    loss_accepted: true
                },
                "{answers:?}"
            );
        }
    }

    #[test]
    fn given_link_failures_when_judging_should_take_only_a_missing_shadow_as_an_answer() {
        let missing = LinkError::Rejected(IggyError::TopicNameNotFound(
            "payments".to_owned(),
            "__shadow_a_orders".to_owned(),
        ));
        assert_eq!(
            failed(&missing, STORE_END),
            PeerAnswer::Holds {
                end: STORE_END,
                shadow: None
            }
        );
        for error in [
            LinkError::NotRead,
            LinkError::Unreachable,
            LinkError::Timeout,
            LinkError::Transient(IggyError::TransientNotAccepted),
            LinkError::Permission(IggyError::Unauthorized),
            LinkError::Rejected(IggyError::InvalidCommand),
        ] {
            assert!(
                matches!(failed(&error, STORE_END), PeerAnswer::NoAnswer(_)),
                "{error}"
            );
        }
    }

    #[test]
    fn given_a_read_that_took_nothing_when_judging_should_answer_only_for_a_shadow_that_ends_below()
    {
        let read = |current_offset: u64| FetchedPartition {
            partition_id: 1,
            status: Ok(()),
            current_offset,
            next_offset: STORE_END,
            messages_count: 0,
            context: PartitionContext::default(),
            batches: Vec::new(),
        };

        assert_eq!(
            answer_of(&read(STORE_END - 1), STORE_END, SHADOW),
            PeerAnswer::Holds {
                end: STORE_END,
                shadow: Some(SHADOW)
            }
        );
        assert!(matches!(
            answer_of(&read(STORE_END + 5), STORE_END, SHADOW),
            PeerAnswer::NoAnswer(_)
        ));
        assert_eq!(
            answer_of(&read(0), 0, SHADOW),
            PeerAnswer::Holds {
                end: 0,
                shadow: Some(SHADOW)
            }
        );
    }

    #[test]
    fn given_a_lost_section_of_the_recovery_read_when_judging_should_answer_the_shadow_holds_nothing_more()
     {
        let read = FetchedPartition {
            status: Err(LinkError::NotRead),
            ..read_with(Vec::new(), 0)
        };

        assert_eq!(
            answer_of(&read, STORE_END, SHADOW),
            PeerAnswer::Holds {
                end: STORE_END,
                shadow: Some(SHADOW)
            },
            "a section the peer left out of a non-waiting offset read holds nothing more"
        );
    }

    #[test]
    fn given_a_shadow_that_continues_the_log_whole_when_judging_should_answer_holds() {
        let batches = vec![whole_batch(STORE_END, 10), whole_batch(STORE_END + 10, 5)];

        assert_eq!(
            answer_of(&read_with(batches, STORE_END + 14), STORE_END, SHADOW),
            holds(STORE_END + 15)
        );
    }

    #[test]
    fn given_a_shadow_whose_copy_breaks_in_the_middle_when_judging_should_answer_with_a_gap() {
        // The shadow holds 100..110 from the store's end, skips 110..120,
        // then holds 120..130.
        let batches = vec![whole_batch(STORE_END, 10), whole_batch(STORE_END + 20, 10)];

        let answer = answer_of(&read_with(batches, STORE_END + 29), STORE_END, SHADOW);

        assert_eq!(
            answer,
            PeerAnswer::Gap {
                first: STORE_END + 20,
                end: STORE_END + 30
            }
        );
        assert_eq!(
            choose(std::slice::from_ref(&answer), STORE_END, false),
            TailChoice::Wait,
            "the recovery waits for a shadow it cannot take a tail from"
        );
        assert_eq!(
            choose(&[answer], STORE_END, true),
            TailChoice::AcceptLoss,
            "the operator accepts the loss and the recovery restarts at the store's end"
        );
    }

    #[test]
    fn given_a_gap_several_batches_into_the_shadow_when_judging_should_answer_with_a_gap_and_not_loop()
     {
        // The shadow continues the log whole for two batches from the store's
        // end, 100..110 and 110..120, then skips 120..130 and resumes at
        // 130..140. The gap sits past the first break the judge would find if
        // it checked only the first batch, so this pins the scan over every
        // batch that keeps a mid-copy gap from reaching the pull, where a
        // non-contiguous batch fails the read and the recovery retries it
        // without end.
        let batches = vec![
            whole_batch(STORE_END, 10),
            whole_batch(STORE_END + 10, 10),
            whole_batch(STORE_END + 30, 10),
        ];

        let answer = answer_of(&read_with(batches, STORE_END + 39), STORE_END, SHADOW);

        assert_eq!(
            answer,
            PeerAnswer::Gap {
                first: STORE_END + 30,
                end: STORE_END + 40
            },
            "a contiguous prefix before the gap is not taken as a tail the recovery can pull"
        );
        assert_eq!(
            choose(std::slice::from_ref(&answer), STORE_END, false),
            TailChoice::Wait,
            "without the loss accepted the recovery waits, rather than pulling into the gap and \
             failing the read every few seconds without end"
        );
        assert_eq!(
            choose(&[answer], STORE_END, true),
            TailChoice::AcceptLoss,
            "with the loss accepted the recovery restarts at the store's end below the gap"
        );
    }
}
