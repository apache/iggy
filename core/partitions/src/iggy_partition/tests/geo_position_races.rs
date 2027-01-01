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

//! Positions of other datacenters against the offset changes and owner
//! installs that share their partition's log.

use std::collections::BTreeMap;

use iggy_object_store::{GeoPosition, PositionHolder, PositionValue};

use super::*;
use crate::geo_positions::{
    ADOPT_GEO_POSITIONS, LocalGroup, NOTE_GEO_POSITIONS, encode_adoptions, encode_notes,
};
use crate::state_machine::CommandKind;

const GROUP: u32 = 3;
const CONSUMER: u32 = 7;
const MEMBER: u128 = 42;
const LAST_OFFSET: u64 = 1_000;
/// Above every group id here, so the metadata proves each missing group deleted.
const NEXT_GROUP_ID: u64 = 8;

struct Primary {
    partition: IggyPartition<RecordingBus>,
    replies: SentFrames,
    config: PartitionsConfig,
    requests: u64,
    _directory: tempfile::TempDir,
}

impl Primary {
    /// The primary of `replica_count` replicas whose log ends at
    /// [`LAST_OFFSET`]. Its ops commit only through [`Self::commit`].
    fn of(replica_count: u8) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let (mut partition, replies) = recording_partition_at(0, replica_count);
        partition.register_builtin_state_machines().unwrap();
        set_offset_dirs_under(&mut partition, directory.path());
        partition.stats.increment_messages_count(LAST_OFFSET + 1);
        partition.stats.set_current_offset(LAST_OFFSET);
        Self {
            partition,
            replies,
            config: repair_config(),
            requests: 0,
            _directory: directory,
        }
    }

    fn last_op(&self) -> u64 {
        self.partition.consensus.sequencer().current_sequence()
    }

    /// Commits every prepared op, as the acks of the backups do.
    async fn commit(&mut self) {
        let last = self.last_op();
        self.partition.consensus.advance_commit_max(last);
        self.partition.commit_journal(&self.config).await;
        assert!(self.partition.fatal().is_none());
        assert_eq!(self.partition.consensus.commit_min(), last);
    }

    fn next_request(&mut self) -> u64 {
        self.requests += 1;
        self.requests
    }

    async fn store(&mut self, kind: ConsumerKind, id: u32, offset: u64) {
        let number = self.next_request();
        let request = store_offset_request(MEMBER, number, kind, id, offset, AckLevel::Quorum);
        let request = self.owned(request, kind, id);
        self.partition.on_request(request, None).await;
    }

    async fn delete(&mut self, kind: ConsumerKind, id: u32) {
        let number = self.next_request();
        let request = delete_offset_request_with_ack(MEMBER, number, kind, id, AckLevel::Quorum);
        let request = self.owned(request, kind, id);
        self.partition.on_request(request, None).await;
    }

    /// `request` under the generation of the owner that the partition
    /// installed for its group.
    fn owned(
        &self,
        request: Message<RoutedRequestHeader>,
        kind: ConsumerKind,
        id: u32,
    ) -> Message<RoutedRequestHeader> {
        let generation = (kind == ConsumerKind::ConsumerGroup)
            .then(|| self.partition.consumer_group_owner(u64::from(id)))
            .flatten()
            .map_or(0, |owner| owner.generation);
        let watermark = self.partition.required_metadata_frontier;
        request.transmute_header(|mut header, next: &mut RoutedRequestHeader| {
            header.owner_generation = generation;
            header.metadata_watermark = watermark;
            *next = header;
        })
    }

    async fn propose(&mut self, kind: CommandKind, payloads: Vec<Vec<u8>>) {
        for payload in payloads {
            let number = self.next_request();
            let request = self
                .partition
                .command_request(kind, &payload, number)
                .unwrap();
            self.partition.on_request(request, None).await;
        }
    }

    async fn fold(&mut self, groups: &[LocalGroup]) {
        let notes = self.partition.geo_notes(groups, NEXT_GROUP_ID);
        self.propose(NOTE_GEO_POSITIONS, encode_notes(&notes)).await;
    }

    async fn adopt(&mut self, adoptions: &[(PositionHolder, GeoPosition)]) {
        self.propose(ADOPT_GEO_POSITIONS, encode_adoptions(adoptions))
            .await;
    }

    fn position(&self, holder: &PositionHolder) -> GeoPosition {
        self.partition
            .geo_positions()
            .unwrap()
            .get(holder)
            .expect("the holder has an entry")
            .position
    }

    fn last_status(&self) -> u32 {
        let replies = self.replies.borrow();
        let (_, frame) = replies.last().expect("the client got a reply");
        bytemuck::checked::from_bytes::<ReplyHeader>(&frame.as_slice()[..size_of::<ReplyHeader>()])
            .status
    }
}

fn holder() -> PositionHolder {
    PositionHolder::Group("billing".to_owned())
}

fn billing(consuming: bool) -> LocalGroup {
    LocalGroup {
        group_id: GROUP,
        name: "billing".to_owned(),
        consuming,
    }
}

fn offset(reset: u64, offset: u64) -> GeoPosition {
    GeoPosition {
        reset,
        value: PositionValue::Offset(offset),
    }
}

#[compio::test]
async fn given_a_store_in_flight_when_a_peer_holds_a_higher_offset_should_take_it_after_the_fold() {
    for (kind, id, holder) in [
        (
            ConsumerKind::Consumer,
            CONSUMER,
            PositionHolder::Consumer(CONSUMER),
        ),
        (
            ConsumerKind::ExternalGroup,
            GROUP,
            PositionHolder::ExternalGroup("billing".to_owned()),
        ),
    ] {
        let mut primary = Primary::of(3);
        let groups = [billing(false)];
        primary.store(kind, id, 10).await;
        primary.commit().await;
        primary.fold(&groups).await;
        primary.commit().await;
        primary.store(kind, id, 15).await;

        let peer = BTreeMap::from([(holder.clone(), offset(0, 100))]);
        let adoptions = primary.partition.geo_adoptions(&groups, &peer, true).rows;
        primary.adopt(&adoptions).await;
        primary.commit().await;
        primary.fold(&groups).await;
        primary.commit().await;
        assert_eq!(primary.position(&holder), offset(0, 15), "progress");

        let adoptions = primary.partition.geo_adoptions(&groups, &peer, true).rows;
        primary.adopt(&adoptions).await;
        primary.commit().await;
        assert_eq!(primary.position(&holder), offset(0, 100));
    }
}

#[compio::test]
async fn given_a_member_that_left_with_a_store_in_flight_when_a_peer_is_ahead_should_not_count_a_move_back()
 {
    let mut primary = Primary::of(3);
    install_test_owner(&mut primary.partition, u64::from(GROUP), MEMBER).await;
    primary.store(ConsumerKind::ConsumerGroup, GROUP, 10).await;
    primary.commit().await;
    primary.fold(&[billing(true)]).await;
    primary.commit().await;
    primary.store(ConsumerKind::ConsumerGroup, GROUP, 15).await;

    let groups = [billing(false)];
    let peer = BTreeMap::from([(holder(), offset(0, 100))]);
    let adoptions = primary.partition.geo_adoptions(&groups, &peer, false).rows;
    primary.adopt(&adoptions).await;
    primary.commit().await;
    primary.fold(&groups).await;
    primary.commit().await;

    assert_eq!(primary.position(&holder()), offset(0, 15));
}

#[compio::test]
async fn given_metadata_behind_a_join_when_the_owner_is_installed_should_leave_the_group_alone() {
    let mut primary = Primary::of(3);
    install_test_owner(&mut primary.partition, u64::from(GROUP), MEMBER).await;
    primary.store(ConsumerKind::ConsumerGroup, GROUP, 10).await;
    primary.commit().await;
    primary.fold(&[billing(true)]).await;
    primary.commit().await;
    let lagging = [billing(false)];

    for peer in [offset(0, 50), offset(1, 2)] {
        let peer = BTreeMap::from([(holder(), peer)]);
        assert_eq!(
            primary.partition.geo_adoptions(&lagging, &peer, false).rows,
            []
        );
    }
    let peer = BTreeMap::from([(holder(), offset(0, 50))]);
    assert_eq!(
        primary.partition.geo_adoptions(&lagging, &peer, true).rows,
        [(holder(), offset(0, 50))],
        "no member reads while polls wait for the peers"
    );

    install_unassigned_owner(&mut primary, GROUP).await;
    assert_eq!(
        primary.partition.geo_adoptions(&lagging, &peer, false).rows,
        [(holder(), offset(0, 50))],
        "the last member left"
    );
}

#[compio::test]
async fn given_metadata_missing_a_bound_group_when_its_owner_is_installed_should_leave_it_alone() {
    let mut primary = Primary::of(3);
    install_test_owner(&mut primary.partition, u64::from(GROUP), MEMBER).await;
    primary.store(ConsumerKind::ConsumerGroup, GROUP, 10).await;
    primary.commit().await;
    primary.fold(&[billing(true)]).await;
    primary.commit().await;
    let peer = BTreeMap::from([(holder(), offset(0, 50))]);

    assert_eq!(primary.partition.geo_adoptions(&[], &peer, false).rows, []);
}

#[compio::test]
async fn given_an_owner_install_in_flight_when_a_peer_is_ahead_should_leave_the_group_alone() {
    let mut primary = Primary::of(3);
    let groups = [billing(false)];
    primary.fold(&groups).await;
    primary.commit().await;
    let installation = next_test_installation(&primary.partition, u64::from(GROUP), MEMBER);
    let request = owner_install_request(&primary.partition, &installation);
    primary.partition.on_request(request, None).await;

    let peer = BTreeMap::from([(holder(), offset(0, 50))]);

    assert_eq!(
        primary.partition.geo_adoptions(&groups, &peer, false).rows,
        []
    );
}

#[compio::test]
async fn given_an_adoption_that_would_queue_when_submitted_should_refuse_it() {
    let mut primary = Primary::of(3);
    let peer = [(PositionHolder::Consumer(CONSUMER), offset(0, 50))];
    // A client has one unresolved change at a time, so each store needs its own.
    for client in 1..=consensus::PIPELINE_PREPARE_QUEUE_MAX {
        let consumer = 100 + u32::try_from(client).unwrap();
        let request = store_offset_request(
            client as u128,
            1,
            ConsumerKind::Consumer,
            consumer,
            5,
            AckLevel::Quorum,
        );
        let request = primary.owned(request, ConsumerKind::Consumer, consumer);
        primary.partition.on_request(request, None).await;
    }
    assert!(primary.partition.consensus.pipeline_is_full());

    primary.adopt(&peer).await;

    assert_eq!(
        primary
            .partition
            .consensus
            .with_pipeline(consensus::LocalPipeline::queued_command_count),
        0
    );
}

#[compio::test]
async fn given_an_adoption_built_before_a_store_when_submitted_after_it_should_refuse_it() {
    let mut primary = Primary::of(3);
    primary.store(ConsumerKind::Consumer, CONSUMER, 10).await;
    primary.commit().await;
    primary.fold(&[]).await;
    primary.commit().await;
    let consumer = PositionHolder::Consumer(CONSUMER);
    let peer = BTreeMap::from([(consumer.clone(), offset(0, 100))]);
    let adoptions = primary.partition.geo_adoptions(&[], &peer, false).rows;
    assert_eq!(adoptions, [(consumer.clone(), offset(0, 100))]);

    primary.store(ConsumerKind::Consumer, CONSUMER, 15).await;
    primary.adopt(&adoptions).await;
    primary.commit().await;
    primary.fold(&[]).await;
    primary.commit().await;

    assert_eq!(primary.position(&consumer), offset(0, 15));
}

#[compio::test]
async fn given_an_offset_taken_from_a_peer_when_a_client_deletes_it_should_count_a_move_back() {
    for replica_count in [1, 3] {
        let mut primary = Primary::of(replica_count);
        let consumer = PositionHolder::Consumer(CONSUMER);
        primary.adopt(&[(consumer.clone(), offset(0, 100))]).await;
        primary.commit().await;
        primary.fold(&[]).await;
        primary.commit().await;
        assert_eq!(
            primary.partition.geo_consumer_offset(CONSUMER as usize),
            Some(100)
        );

        primary.delete(ConsumerKind::Consumer, CONSUMER).await;
        primary.commit().await;

        assert_eq!(primary.last_status(), 0, "{replica_count} replicas");
        assert_eq!(
            primary.partition.geo_consumer_offset(CONSUMER as usize),
            None
        );
        assert_eq!(
            primary.position(&consumer),
            GeoPosition {
                reset: 1,
                value: PositionValue::Unset
            },
            "the other datacenters follow the delete"
        );

        primary.delete(ConsumerKind::Consumer, CONSUMER).await;
        assert_eq!(
            primary.last_status(),
            IggyError::ConsumerOffsetNotFound(0).as_code(),
            "nothing is left to delete"
        );
    }
}

#[compio::test]
async fn given_a_group_offset_taken_from_a_peer_when_its_member_deletes_it_should_count_a_move_back()
 {
    let mut primary = Primary::of(3);
    let groups = [billing(false)];
    primary.adopt(&[(holder(), offset(2, 100))]).await;
    primary.commit().await;
    primary.fold(&groups).await;
    primary.commit().await;
    install_test_owner(&mut primary.partition, u64::from(GROUP), MEMBER).await;

    primary.delete(ConsumerKind::ConsumerGroup, GROUP).await;
    primary.commit().await;

    assert_eq!(primary.last_status(), 0);
    assert_eq!(
        primary.position(&holder()),
        GeoPosition {
            reset: 3,
            value: PositionValue::Unset
        }
    );
}

#[compio::test]
async fn given_an_unbound_adopted_consumer_offset_when_deleting_it_should_count_a_move_back() {
    let mut primary = Primary::of(3);
    let consumer = PositionHolder::Consumer(CONSUMER);
    primary.adopt(&[(consumer.clone(), offset(0, 100))]).await;
    primary.commit().await;

    primary.delete(ConsumerKind::Consumer, CONSUMER).await;
    primary.commit().await;

    assert_eq!(primary.last_status(), 0);
    assert_eq!(
        primary.position(&consumer),
        GeoPosition {
            reset: 1,
            value: PositionValue::Unset
        }
    );
}

#[compio::test]
async fn given_a_pending_adoption_when_deleting_the_same_holder_should_return_transient_not_accepted()
 {
    let mut primary = Primary::of(3);
    let consumer = PositionHolder::Consumer(CONSUMER);
    primary.adopt(&[(consumer.clone(), offset(0, 100))]).await;
    primary.commit().await;
    primary.fold(&[]).await;
    primary.commit().await;

    // Leave a newer peer adoption uncommitted in the journal.
    primary.adopt(&[(consumer.clone(), offset(1, 200))]).await;
    primary.delete(ConsumerKind::Consumer, CONSUMER).await;

    assert_eq!(
        primary.last_status(),
        IggyError::TransientNotAccepted.as_code()
    );
}

#[compio::test]
async fn given_a_local_store_and_delete_between_folds_when_deleting_should_reset_the_adopted_position()
 {
    let mut primary = Primary::of(3);
    let groups = [billing(false)];
    primary.adopt(&[(holder(), offset(0, 250))]).await;
    primary.commit().await;
    primary.fold(&groups).await;
    primary.commit().await;
    install_test_owner(&mut primary.partition, u64::from(GROUP), MEMBER).await;

    // Store and delete locally without folding in between.
    primary.store(ConsumerKind::ConsumerGroup, GROUP, 260).await;
    primary.commit().await;
    primary.delete(ConsumerKind::ConsumerGroup, GROUP).await;
    primary.commit().await;

    assert_eq!(primary.last_status(), 0);
    assert_eq!(
        primary.partition.geo_group_offset(GROUP as usize),
        None,
        "the previous adopted offset must not return"
    );
    assert_eq!(
        primary.position(&holder()),
        GeoPosition {
            reset: 1,
            value: PositionValue::Unset
        }
    );
}

#[compio::test]
async fn given_prepare_queue_depth_one_when_deleting_an_adopted_offset_should_commit_in_one_prepare()
 {
    let directory = tempfile::tempdir().unwrap();
    let (mut partition, replies) =
        recording_partition_with_pipeline(0, 3, LocalPipeline::with_capacities(1, 1));
    partition.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut partition, directory.path());
    partition.stats.increment_messages_count(LAST_OFFSET + 1);
    partition.stats.set_current_offset(LAST_OFFSET);
    let mut primary = Primary {
        partition,
        replies,
        config: repair_config(),
        requests: 0,
        _directory: directory,
    };

    let consumer = PositionHolder::Consumer(CONSUMER);
    primary.adopt(&[(consumer.clone(), offset(0, 100))]).await;
    primary.commit().await;
    let op_before = primary.last_op();

    primary.delete(ConsumerKind::Consumer, CONSUMER).await;
    primary.commit().await;

    assert_eq!(primary.last_status(), 0);
    assert_eq!(
        primary.last_op(),
        op_before + 1,
        "reset and client receipt commit in one prepare"
    );
    assert_eq!(
        primary.position(&consumer),
        GeoPosition {
            reset: 1,
            value: PositionValue::Unset
        }
    );
}

#[compio::test]
async fn given_an_unbound_adopted_plain_consumer_when_storing_before_bind_should_defer() {
    let mut primary = Primary::of(3);
    let consumer = PositionHolder::Consumer(CONSUMER);
    primary.adopt(&[(consumer.clone(), offset(1, 5))]).await;
    primary.commit().await;

    primary.store(ConsumerKind::Consumer, CONSUMER, 80).await;
    assert_eq!(
        primary.last_status(),
        IggyError::TransientNotAccepted.as_code()
    );

    primary.fold(&[]).await;
    primary.commit().await;
    primary.store(ConsumerKind::Consumer, CONSUMER, 80).await;
    primary.commit().await;
    primary.fold(&[]).await;
    primary.commit().await;

    assert_eq!(primary.last_status(), 0);
    assert_eq!(primary.position(&consumer), offset(1, 80));
}

#[compio::test]
async fn given_a_stale_local_note_after_delete_when_submitted_should_be_refused() {
    let mut primary = Primary::of(3);
    primary.store(ConsumerKind::Consumer, CONSUMER, 50).await;
    primary.commit().await;
    let stale_notes = primary.partition.geo_notes(&[], NEXT_GROUP_ID);
    assert_eq!(stale_notes.len(), 1);
    let stale_payload = encode_notes(&stale_notes).pop().unwrap();

    // Commit a delete before the stale note arrives.
    primary.delete(ConsumerKind::Consumer, CONSUMER).await;
    primary.commit().await;
    assert_eq!(
        primary
            .partition
            .committed_offset(ConsumerKind::Consumer, CONSUMER),
        None
    );

    let consumer = PositionHolder::Consumer(CONSUMER);
    primary
        .propose(NOTE_GEO_POSITIONS, vec![stale_payload])
        .await;
    assert!(
        primary.partition.consensus.pipeline_is_empty(),
        "stale GeoNote::Local must be refused before preparing"
    );
    primary.commit().await;
    assert_eq!(
        primary
            .partition
            .geo_positions()
            .unwrap()
            .get(&consumer)
            .map(|entry| entry.position),
        None,
        "stale GeoNote::Local must not restore a deleted offset"
    );
}

#[compio::test]
async fn given_a_remote_delete_when_committing_same_offset_again_should_read_new_offset_and_fold() {
    let mut primary = Primary::of(3);
    let external = PositionHolder::ExternalGroup("kafka-group".to_owned());
    let group_id = 7;
    let groups = [LocalGroup {
        group_id,
        name: "kafka-group".to_owned(),
        consuming: false,
    }];

    primary
        .store(ConsumerKind::ExternalGroup, group_id, 50)
        .await;
    primary.commit().await;
    primary.fold(&groups).await;
    primary.commit().await;
    assert_eq!(
        primary.partition.geo_external_group_offset(group_id),
        Some(50)
    );

    // Remote datacenter deletes the offset (reset 1, Unset) while local durable offset stays 50.
    primary
        .adopt(&[(
            external.clone(),
            GeoPosition {
                reset: 1,
                value: PositionValue::Unset,
            },
        )])
        .await;
    primary.commit().await;
    assert_eq!(primary.partition.geo_external_group_offset(group_id), None);

    // Local client commits the exact same offset 50 again.
    primary
        .store(ConsumerKind::ExternalGroup, group_id, 50)
        .await;
    primary.commit().await;
    assert_eq!(
        primary.partition.geo_external_group_offset(group_id),
        Some(50),
        "fresh local commit must be immediately readable instead of returning None"
    );
    assert!(
        !primary
            .partition
            .geo_folded(ConsumerKind::ExternalGroup, group_id),
        "fresh local commit must wait for its fold"
    );

    primary.fold(&groups).await;
    primary.commit().await;
    assert_eq!(primary.position(&external), offset(1, 50));
    assert_eq!(
        primary.partition.geo_external_group_offset(group_id),
        Some(50)
    );
}

async fn install_unassigned_owner(primary: &mut Primary, group_id: u32) {
    let mut fence = next_test_installation(&primary.partition, u64::from(group_id), 0);
    fence.owner.session = 0;
    let request = owner_install_request(&primary.partition, &fence);
    primary.partition.on_request(request, None).await;
    primary.commit().await;
}

#[compio::test]
async fn given_busy_readers_when_folding_should_prepare_only_stable_rows_ahead_of_queued_stores() {
    let mut primary = Primary::of(3);
    primary.partition.set_places_batches(true);
    let kind = ConsumerKind::Consumer;
    primary.store(kind, CONSUMER, 5).await;
    primary.commit().await;
    primary.store(kind, CONSUMER + 1, 10).await;
    primary.commit().await;
    let stale = primary.partition.geo_notes(&[], NEXT_GROUP_ID);
    let depth = consensus::PIPELINE_PREPARE_QUEUE_MAX;
    for client in 1..=depth {
        let id = CONSUMER + u32::try_from(client).unwrap();
        let request = store_offset_request(100 + client as u128, 1, kind, id, 15, AckLevel::Quorum);
        primary.partition.on_request(request, None).await;
    }
    assert_eq!(primary.partition.geo_notes(&[], NEXT_GROUP_ID).len(), 1);
    let before = primary.last_op();
    primary
        .propose(NOTE_GEO_POSITIONS, encode_notes(&stale))
        .await;
    assert_eq!(primary.last_op(), before + 1);
    primary.commit().await;
    assert_eq!(
        primary.position(&PositionHolder::Consumer(CONSUMER)),
        offset(0, 5)
    );
    assert!(!primary.partition.geo_folded(kind, CONSUMER + 1));
    primary.commit().await;
    primary.fold(&[]).await;
    primary.commit().await;
    assert_eq!(
        primary.position(&PositionHolder::Consumer(CONSUMER + 1)),
        offset(0, 15)
    );
}

#[compio::test]
async fn given_a_stale_adoption_row_when_preparing_should_keep_the_other_reader() {
    let mut primary = Primary::of(3);
    primary.store(ConsumerKind::Consumer, CONSUMER, 5).await;
    let busy = PositionHolder::Consumer(CONSUMER);
    let ready = PositionHolder::Consumer(CONSUMER + 1);
    primary
        .adopt(&[
            (busy.clone(), offset(0, 50)),
            (ready.clone(), offset(0, 30)),
        ])
        .await;
    primary.commit().await;
    assert!(
        primary
            .partition
            .geo_positions()
            .unwrap()
            .get(&busy)
            .is_none()
    );
    assert_eq!(primary.position(&ready), offset(0, 30));
}

#[compio::test]
async fn given_legacy_offset_prepares_when_replayed_should_leave_geo_positions_unchanged() {
    let kind = ConsumerKind::Consumer;
    let holder = PositionHolder::Consumer(CONSUMER);
    let mut primary = Primary::of(3);
    primary.store(kind, CONSUMER, 10).await;
    primary.commit().await;
    primary.fold(&[]).await;
    primary.commit().await;
    primary.adopt(&[(holder.clone(), offset(1, 20))]).await;
    primary.commit().await;
    for operation in [
        Operation::StoreConsumerOffset,
        Operation::DeleteConsumerOffset,
    ] {
        if operation == Operation::StoreConsumerOffset {
            primary.store(kind, CONSUMER, 10).await;
        } else {
            primary.delete(kind, CONSUMER).await;
        }
        let op = primary.last_op();
        let entry = primary
            .partition
            .log
            .journal()
            .inner
            .repair_entry(op)
            .unwrap();
        let (header, bytes) = entry.as_slice().split_at(size_of::<PrepareHeader>());
        let header = bytemuck::checked::from_bytes::<PrepareHeader>(header);
        assert_eq!(header.operation, operation);
        let marked = &bytes[..header.size as usize - size_of::<PrepareHeader>()];
        assert!(
            PendingConsumerOffsetCommit::decode(header, marked)
                .unwrap()
                .geo_effects
        );
        let legacy = PendingConsumerOffsetCommit::decode(header, &marked[1..]).unwrap();
        assert!(!legacy.geo_effects);
        primary
            .partition
            .pending_consumer_offset_commits
            .insert(op, legacy);
        primary.commit().await;
        let entry = primary
            .partition
            .geo_positions()
            .unwrap()
            .get(&holder)
            .unwrap();
        assert_eq!(entry.base, Some(10));
        assert_eq!(entry.position, offset(1, 20));
    }
}

#[compio::test]
async fn given_a_later_recovered_file_when_replaying_an_auto_commit_should_use_the_requested_offset()
 {
    let kind = ConsumerKind::Consumer;
    let holder = PositionHolder::Consumer(CONSUMER);
    let mut primary = Primary::of(3);
    primary.store(kind, CONSUMER, 10).await;
    primary.commit().await;
    primary.fold(&[]).await;
    primary.commit().await;
    primary.adopt(&[(holder.clone(), offset(1, 20))]).await;
    primary.commit().await;
    primary
        .partition
        .seed_recovered_consumer_offset(kind, CONSUMER, 30, 30);
    let request = store_offset_request(
        AUTO_COMMIT_CLIENT_ID,
        1,
        kind,
        CONSUMER,
        10,
        AckLevel::Quorum,
    );
    let request = primary.owned(request, kind, CONSUMER);
    primary.partition.on_request(request, None).await;
    primary.commit().await;
    assert_eq!(primary.partition.committed_offset(kind, CONSUMER), Some(30));
    assert_eq!(
        primary
            .partition
            .geo_positions()
            .unwrap()
            .get(&holder)
            .unwrap()
            .base,
        None
    );
}
