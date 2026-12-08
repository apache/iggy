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
//! The recovery asks every linked peer where its shadow of the partition
//! ends, and reads the tail from the one that holds the most. A peer that
//! does not answer is left out. Without any answer the recovery waits, or,
//! when the operator accepts the loss, restarts the partition at the store's
//! end.

use std::time::Duration;

use iggy_binary_protocol::linked::carries_linked_flags;
use iggy_binary_protocol::{WireConsumer, WireIdentifier};
use iggy_common::IggyError;
use metadata::stm::shadow::shadow_stream_name;
use partitions::LINK_RECOVERY_TAIL_BYTES_MAX;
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

/// The partition of a retired `geo_link` topic whose tail a recovery reads,
/// as the shadow topics of the peers name it.
#[derive(Debug, Clone)]
pub(super) struct TailTarget {
    /// The shadow stream of the topic's stream in every peer.
    pub shadow_stream: String,
    pub topic_name: String,
    pub partition_id: u32,
    /// Where the tail starts.
    pub store_end: u64,
}

impl TailTarget {
    /// `None` for a stream whose shadow stream name would be too long, which
    /// no peer can hold.
    pub(super) fn new(
        own_origin: &str,
        stream_name: &str,
        topic_name: &str,
        partition_id: u32,
        store_end: u64,
    ) -> Option<Self> {
        Some(Self {
            shadow_stream: shadow_stream_name(own_origin, stream_name)?,
            topic_name: topic_name.to_owned(),
            partition_id,
            store_end,
        })
    }

    fn request(
        &self,
        start: u64,
        incarnation: Option<u64>,
        max_bytes: u32,
    ) -> Result<FetchRequest, String> {
        let invalid = |_| "the names of the shadow topic are not valid names".to_owned();
        Ok(FetchRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(READ_CONSUMER)),
            stream_id: WireIdentifier::named(&self.shadow_stream).map_err(invalid)?,
            topic_id: WireIdentifier::named(&self.topic_name).map_err(invalid)?,
            wait: Duration::ZERO,
            min_count: 1,
            count: READ_COUNT,
            max_bytes,
            auto_commit: false,
            metadata_op: 0,
            targets: vec![FetchTarget {
                partition_id: self.partition_id,
                start: FetchStart::Offset(start),
                max_bytes,
                incarnation,
                owner_generation: 0,
            }],
        })
    }
}

/// What one peer answered of its shadow of a partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PeerAnswer {
    /// The shadow holds every offset from the store's end up to `end`,
    /// exclusive, in the partition history `incarnation`. An `end` at the
    /// store's end holds nothing past it.
    Holds { end: u64, incarnation: u64 },
    /// The shadow's first offset past the store's end is `first`, above it,
    /// so it cannot continue the log.
    Gap { first: u64 },
    /// The peer gave no answer, for this reason.
    NoAnswer(String),
}

/// Where a recovery takes the tail of a partition from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TailChoice {
    /// From the peer at this index, up to `end`, exclusive.
    Pull { peer: usize, end: u64 },
    /// A peer answered, and none holds anything past the store's end.
    Nothing,
    /// No peer answered, and the operator accepts the loss of the tail.
    AcceptLoss,
    /// No peer answered: the recovery waits.
    Wait,
}

/// The peer that holds the most past `store_end`, the first of them in the
/// order of `answers` on a tie. See [`TailChoice`].
pub(super) fn choose(answers: &[PeerAnswer], store_end: u64, accept_link_loss: bool) -> TailChoice {
    let mut best: Option<(usize, u64)> = None;
    let mut answered = false;
    for (peer, answer) in answers.iter().enumerate() {
        match answer {
            PeerAnswer::Holds { end, .. } => {
                answered = true;
                if *end > store_end && best.is_none_or(|(_, longest)| *end > longest) {
                    best = Some((peer, *end));
                }
            }
            PeerAnswer::Gap { .. } => answered = true,
            PeerAnswer::NoAnswer(_) => {}
        }
    }
    match best {
        Some((peer, end)) => TailChoice::Pull { peer, end },
        None if answered => TailChoice::Nothing,
        None if accept_link_loss => TailChoice::AcceptLoss,
        None => TailChoice::Wait,
    }
}

/// Ask the peer `origin` where its shadow of `target` ends.
pub(super) async fn probe(links: &PeerLinks, origin: &str, target: &TailTarget) -> PeerAnswer {
    let verified = match links.verified(origin).await {
        Ok(verified) => verified,
        Err(unusable) => return PeerAnswer::NoAnswer(unusable.to_string()),
    };
    let request = match target.request(target.store_end, None, READ_BYTES) {
        Ok(request) => request,
        Err(reason) => return PeerAnswer::NoAnswer(reason),
    };
    let answer = match verified.link().fetch(&request).await {
        Ok(partitions) => partitions.first().map_or_else(
            || PeerAnswer::NoAnswer("the peer answered for no partition".to_owned()),
            |partition| answer_of(partition, target.store_end),
        ),
        Err(error) => {
            links.note_failure(origin, &error);
            failed(&error, target.store_end)
        }
    };
    if verified.is_current() {
        answer
    } else {
        PeerAnswer::NoAnswer("the link changed its session during the read".to_owned())
    }
}

/// Read the batches of the shadow of `target` in the peer `origin` from the
/// store's end up to `end`, whole and verified, back to back. Stops early
/// at [`LINK_RECOVERY_TAIL_BYTES_MAX`] bytes.
///
/// # Errors
/// Why the peer gave no tail it can be trusted for.
pub(super) async fn pull(
    links: &PeerLinks,
    origin: &str,
    target: &TailTarget,
    end: u64,
    incarnation: u64,
) -> Result<Vec<u8>, String> {
    let verified = links
        .verified(origin)
        .await
        .map_err(|unusable| unusable.to_string())?;
    let mut tail = Vec::new();
    let mut next = target.store_end;
    let mut read_at = target.store_end;
    let mut assembler = BatchAssembler::new();
    while next < end {
        let request = target.request(read_at, Some(incarnation), READ_BYTES)?;
        let mut partitions = verified.link().fetch(&request).await.map_err(|error| {
            links.note_failure(origin, &error);
            error.to_string()
        })?;
        let partition = partitions
            .pop()
            .ok_or_else(|| "the peer answered for no partition".to_owned())?;
        if let Err(error) = &partition.status {
            return Err(error.to_string());
        }
        let reached_end = partition.reached_end();
        let read_to = partition.next_offset;
        let mut whole = Vec::new();
        assembler
            .push(partition, &mut whole)
            .map_err(|error| error.to_string())?;
        for batch in whole {
            if batch.first_offset() != next || batch.is_head_cut() {
                return Err(format!(
                    "the peer's batch starts at {}, and the tail goes on at {next}",
                    batch.first_offset()
                ));
            }
            if u64::from(target.partition_id) != batch.header().partition_id
                || carries_linked_flags(batch.bytes())
            {
                return Err(format!(
                    "the peer's batch at {next} is not one of the partition"
                ));
            }
            batch.verify().map_err(|error| error.to_string())?;
            if (tail.len() + batch.bytes().len()) as u64 > LINK_RECOVERY_TAIL_BYTES_MAX {
                return Ok(tail);
            }
            tail.extend_from_slice(batch.bytes());
            next = batch.end_offset();
        }
        if reached_end || read_to <= read_at {
            break;
        }
        read_at = read_to;
    }
    if !verified.is_current() {
        return Err("the link changed its session during the read".to_owned());
    }
    Ok(tail)
}

/// What the read of one partition says of the shadow from `store_end` on.
fn answer_of(partition: &FetchedPartition, store_end: u64) -> PeerAnswer {
    if let Err(error) = &partition.status {
        return failed(error, store_end);
    }
    let Some(first) = partition.batches.first() else {
        return PeerAnswer::Holds {
            end: store_end,
            incarnation: partition.context.incarnation,
        };
    };
    if first.first_offset() != store_end || first.is_head_cut() {
        return PeerAnswer::Gap {
            first: first.first_offset(),
        };
    }
    PeerAnswer::Holds {
        end: partition.current_offset.saturating_add(1).max(store_end),
        incarnation: partition.context.incarnation,
    }
}

/// A read that found nothing at the store's end, or a peer that holds no
/// shadow of the topic, answered that it holds nothing past it. Any other
/// failure is no answer.
fn failed(error: &LinkError, store_end: u64) -> PeerAnswer {
    let holds_nothing = match error {
        LinkError::NotRead => true,
        LinkError::Rejected(refusal) => matches!(
            refusal,
            IggyError::StreamIdNotFound(_)
                | IggyError::StreamNameNotFound(_)
                | IggyError::TopicIdNotFound(..)
                | IggyError::TopicNameNotFound(..)
                | IggyError::PartitionNotFound(..)
        ),
        _ => false,
    };
    if holds_nothing {
        PeerAnswer::Holds {
            end: store_end,
            incarnation: 0,
        }
    } else {
        PeerAnswer::NoAnswer(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STORE_END: u64 = 100;

    fn holds(end: u64) -> PeerAnswer {
        PeerAnswer::Holds {
            end,
            incarnation: 3,
        }
    }

    fn no_answer() -> PeerAnswer {
        PeerAnswer::NoAnswer("unreachable".to_owned())
    }

    #[test]
    fn given_peers_that_hold_different_tails_when_choosing_should_pull_from_the_longest() {
        let answers = [
            holds(120),
            no_answer(),
            holds(150),
            PeerAnswer::Gap { first: 200 },
        ];

        assert_eq!(
            choose(&answers, STORE_END, false),
            TailChoice::Pull { peer: 2, end: 150 }
        );
    }

    #[test]
    fn given_peers_that_hold_equal_tails_when_choosing_should_pull_from_the_first_configured() {
        let answers = [no_answer(), holds(150), holds(150)];

        assert_eq!(
            choose(&answers, STORE_END, false),
            TailChoice::Pull { peer: 1, end: 150 }
        );
    }

    #[test]
    fn given_answers_that_hold_nothing_past_the_store_when_choosing_should_take_no_tail() {
        for answers in [
            vec![holds(STORE_END)],
            vec![no_answer(), PeerAnswer::Gap { first: 300 }],
            vec![holds(STORE_END), no_answer()],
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
    fn given_no_answer_when_choosing_should_wait_unless_the_operator_accepts_the_loss() {
        for answers in [vec![], vec![no_answer(), no_answer()]] {
            assert_eq!(choose(&answers, STORE_END, false), TailChoice::Wait);
            assert_eq!(choose(&answers, STORE_END, true), TailChoice::AcceptLoss);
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
                incarnation: 0
            }
        );
        assert_eq!(
            failed(&LinkError::NotRead, STORE_END),
            PeerAnswer::Holds {
                end: STORE_END,
                incarnation: 0
            }
        );
        for error in [
            LinkError::Unreachable,
            LinkError::Timeout,
            LinkError::Permission(IggyError::Unauthorized),
            LinkError::Rejected(IggyError::InvalidCommand),
        ] {
            assert!(
                matches!(failed(&error, STORE_END), PeerAnswer::NoAnswer(_)),
                "{error}"
            );
        }
    }
}
