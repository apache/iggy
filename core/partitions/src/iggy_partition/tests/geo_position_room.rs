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

//! What a crowded position table drops, and what it tells the peers' old
//! positions apart by.

use std::collections::{BTreeMap, BTreeSet};

use iggy_object_store::{GeoPosition, PositionHolder, PositionValue};

use super::*;
use crate::geo_positions::{
    ADOPT_GEO_POSITIONS, GEO_POSITIONS_CROWDED, GEO_POSITIONS_PER_KIND_MAX, GeoNote, GeoPeerView,
    LocalGroup, NOTE_GEO_POSITIONS, encode_adoptions, encode_notes, encode_returns,
};
use crate::state_machine::{CommandKind, MachineCommand};

type Published = BTreeMap<PositionHolder, GeoPosition>;

const CONSUMER: u32 = 900_000;
/// Above every group id here, so the metadata proves each missing group deleted.
const NEXT_GROUP_ID: u64 = 8;
const DELETED_GROUP: GeoPosition = GeoPosition {
    reset: 1,
    value: PositionValue::Deleted,
};
const DELETED_OFFSET: GeoPosition = GeoPosition {
    reset: 1,
    value: PositionValue::Unset,
};

/// A partition whose table takes the commands of the test as committed.
struct Table {
    partition: IggyPartition<IggyMessageBus>,
    op: u64,
}

impl Table {
    fn new() -> Self {
        let mut partition = test_partition();
        partition.register_builtin_state_machines().unwrap();
        Self { partition, op: 0 }
    }

    fn apply(&mut self, kind: CommandKind, payloads: &[Vec<u8>]) {
        for payload in payloads {
            self.op += 1;
            let _applied = self
                .partition
                .state_machines
                .apply(self.op, MachineCommand { kind, payload })
                .unwrap();
        }
    }

    fn note(&mut self, notes: &[(PositionHolder, GeoNote)]) {
        self.apply(NOTE_GEO_POSITIONS, &encode_notes(notes));
    }

    fn adopt(&mut self, positions: &Published) {
        let rows: Vec<_> = positions
            .iter()
            .map(|(holder, position)| (holder.clone(), *position))
            .collect();
        self.apply(ADOPT_GEO_POSITIONS, &encode_adoptions(&rows));
    }

    /// The plain consumer `id` commits `offset`, or deletes its offset.
    fn commit(&self, id: u32, offset: Option<u64>) {
        let offsets = &self.partition.durable_consumer_offsets;
        match offset {
            Some(offset) => {
                offsets.record_explicit(ConsumerKind::Consumer, id, offset, offset);
            }
            None => {
                offsets.remove(ConsumerKind::Consumer, id);
            }
        }
    }

    fn fold(&mut self) {
        let notes = self.partition.geo_notes(&[], NEXT_GROUP_ID);
        self.note(&notes);
    }

    fn holders(&self) -> usize {
        self.partition.geo_positions().unwrap().entries().len()
    }

    fn position(&self, holder: &PositionHolder) -> Option<GeoPosition> {
        let positions = self.partition.geo_positions().unwrap();
        positions.get(holder).map(|entry| entry.position)
    }

    fn published(&self) -> Published {
        self.partition
            .geo_positions()
            .unwrap()
            .entries()
            .iter()
            .map(|(holder, entry)| (holder.clone(), entry.position))
            .collect()
    }

    fn view(&self, highest: &Published) -> GeoPeerView {
        self.partition
            .geo_peer_view(highest, &Published::new(), &Published::new())
            .unwrap()
    }

    fn forgotten(&self, peers: &[&GeoPeerView]) -> Vec<PositionHolder> {
        self.partition
            .geo_forgets(peers)
            .into_iter()
            .map(|(holder, _)| holder)
            .collect()
    }
}

fn group(name: &str) -> PositionHolder {
    PositionHolder::Group(name.to_owned())
}

fn at(reset: u64, offset: u64) -> GeoPosition {
    GeoPosition {
        reset,
        value: PositionValue::Offset(offset),
    }
}

/// `count` groups that a peer consumes, as it publishes them.
fn jobs(count: usize) -> Published {
    (0..count)
        .map(|index| (group(&format!("job-{index:05}")), at(0, 1)))
        .collect()
}

#[test]
fn given_a_table_full_of_deleted_offsets_when_a_new_consumer_stores_should_make_room_for_it() {
    let mut table = Table::new();
    let count = u32::try_from(GEO_POSITIONS_PER_KIND_MAX).unwrap();
    for id in 0..count {
        table.commit(id, Some(3));
    }
    table.fold();
    for id in 0..count {
        table.commit(id, None);
    }
    table.fold();
    assert_eq!(table.holders(), GEO_POSITIONS_PER_KIND_MAX);
    table.commit(CONSUMER, Some(3));
    assert_eq!(
        table.partition.geo_notes(&[], NEXT_GROUP_ID),
        [],
        "a full table takes no fold of a new holder"
    );

    let forgets = table.partition.geo_forgets(&[]);
    table.note(&forgets);
    table.fold();

    assert_eq!(
        table.position(&PositionHolder::Consumer(CONSUMER)),
        Some(at(0, 3))
    );
    assert!(table.partition.geo_folded(ConsumerKind::Consumer, CONSUMER));
    assert_eq!(table.holders(), GEO_POSITIONS_CROWDED + 1);
}

#[test]
fn given_a_peer_that_publishes_an_old_position_when_making_room_should_keep_the_tombstone() {
    let mut table = Table::new();
    let mut peer = jobs(GEO_POSITIONS_PER_KIND_MAX - 2);
    let (kept, dropped) = (group("billing"), group("zz-report"));
    table.adopt(&Published::from([
        (kept.clone(), DELETED_GROUP),
        (dropped.clone(), DELETED_GROUP),
    ]));
    table.adopt(&peer);
    let _: Option<GeoPosition> = peer.insert(kept.clone(), at(0, 149));
    let _: Option<GeoPosition> = peer.insert(dropped.clone(), DELETED_GROUP);

    let view = table.view(&peer);

    assert_eq!(table.forgotten(&[&view]), std::slice::from_ref(&dropped));
    let unheard = GeoPeerView::default();
    assert_eq!(
        table.forgotten(&[&view, &unheard]),
        [],
        "every peer has to confirm"
    );
    let forgets = table.partition.geo_forgets(&[&view]);
    table.note(&forgets);
    assert_eq!(table.position(&dropped), None);
    assert_eq!(table.position(&kept), Some(DELETED_GROUP));
    assert_eq!(
        table.partition.geo_adoptions(&[], &peer, true).rows,
        [],
        "neither the old position nor the remembered end comes back"
    );
}

#[test]
fn given_a_former_leader_of_a_peer_with_an_old_position_when_making_room_should_keep_the_tombstone()
{
    let mut table = Table::new();
    let mut peer = jobs(GEO_POSITIONS_PER_KIND_MAX - 1);
    let _: Option<GeoPosition> = peer.insert(group("billing"), DELETED_GROUP);
    table.adopt(&peer);
    let outdated = Published::from([(group("billing"), at(0, 149))]);

    let view = table
        .partition
        .geo_peer_view(&peer, &Published::new(), &outdated)
        .unwrap();

    assert_eq!(table.forgotten(&[&view]), []);
    assert_eq!(
        table.forgotten(&[&table.view(&peer)]),
        [group("billing")],
        "without the old object the peer confirms the tombstone"
    );
}

#[test]
fn given_a_peer_without_the_holder_when_making_room_should_keep_the_tombstone_even_if_crowded_or_empty()
 {
    let mut table = Table::new();
    let jobs = jobs(GEO_POSITIONS_PER_KIND_MAX - 1);
    table.adopt(&Published::from([(group("billing"), DELETED_GROUP)]));
    table.adopt(&jobs);
    let some: Published = jobs.clone().into_iter().take(10).collect();

    for published in [&jobs, &Published::new(), &some] {
        assert_eq!(
            table.forgotten(&[&table.view(published)]),
            Vec::<PositionHolder>::new(),
            "an absent holder never proves the peer applied the reset"
        );
    }

    let mut confirmed = jobs;
    let _: Option<GeoPosition> = confirmed.insert(group("billing"), DELETED_GROUP);
    assert_eq!(
        table.forgotten(&[&table.view(&confirmed)]),
        vec![group("billing")]
    );
}

#[test]
fn given_a_dropped_consumer_when_it_stores_again_should_win_over_the_end_that_a_peer_remembers() {
    let mut table = Table::new();
    let holder = PositionHolder::Consumer(CONSUMER);
    let count = u32::try_from(GEO_POSITIONS_CROWDED).unwrap();
    table.adopt(
        &(0..count)
            .map(|id| (PositionHolder::Consumer(id), at(0, 1)))
            .collect(),
    );
    table.fold();
    let mut peer = table.published();
    let _: Option<GeoPosition> = peer.insert(holder.clone(), DELETED_OFFSET);
    let view = table.view(&peer);
    // Before adopting the peer's ended position into `forgotten`, a returning
    // consumer waits for `geo_returns` to commit the peer's reset first.
    table.commit(CONSUMER, Some(5));
    let mut notes = table.partition.geo_notes(&[], NEXT_GROUP_ID);

    let returns = table.partition.geo_returns(&mut notes, &[&view]);

    assert_eq!(returns, [(holder.clone(), DELETED_GROUP)]);
    assert_eq!(notes, [], "the fold waits for the reset");
    let reset = encode_returns(&returns);
    let mut request = table
        .partition
        .command_request(ADOPT_GEO_POSITIONS, &reset[0], 1)
        .unwrap();
    assert!(
        table
            .partition
            .retain_geo_adoptions(&mut request, |_| None, &BTreeSet::new())
    );
    table.apply(ADOPT_GEO_POSITIONS, &encode_returns(&returns));
    table.fold();
    assert_eq!(table.position(&holder), Some(at(1, 5)));
    assert_eq!(
        table.partition.geo_adoptions(&[], &peer, false).rows,
        [],
        "the peer's end no longer wins"
    );

    // A crowded peer that missed a consumer's lifetime records its `Unset` in
    // the bounded forgotten table without consuming an active slot so the
    // origin can confirm and reuse the slot.
    let missed = PositionHolder::Consumer(CONSUMER + 1);
    let _: Option<GeoPosition> = peer.insert(missed.clone(), DELETED_OFFSET);
    let rows = table.partition.geo_adoptions(&[], &peer, false).rows;
    assert_eq!(rows, [(missed.clone(), DELETED_OFFSET)]);
    let before_holders = table.holders();
    table.adopt(&rows.into_iter().collect());
    assert_eq!(
        table.holders(),
        before_holders,
        "recording an unknown ended reset in forgotten consumes no active slot"
    );
    assert_eq!(
        table
            .partition
            .geo_positions()
            .unwrap()
            .forgotten_positions()
            .get(&missed),
        Some(&DELETED_OFFSET)
    );
    assert_eq!(
        table.partition.geo_adoptions(&[], &peer, false).rows,
        [],
        "once recorded in forgotten, the same ended position is not re-adopted"
    );
}

#[test]
fn given_a_consumer_dropped_since_the_peer_was_heard_when_it_stores_again_should_still_take_the_reset()
 {
    let mut table = Table::new();
    let holder = PositionHolder::Consumer(CONSUMER);
    let count = u32::try_from(GEO_POSITIONS_CROWDED).unwrap();
    table.adopt(
        &(0..count)
            .map(|id| (PositionHolder::Consumer(id), at(0, 1)))
            .chain([(holder.clone(), DELETED_OFFSET)])
            .collect(),
    );
    table.fold();
    let view = table.view(&table.published());

    let forgets = table.partition.geo_forgets(&[&view]);
    table.note(&forgets);
    assert_eq!(table.position(&holder), None);

    // While the local forgotten record still holds reset 1, the returning
    // consumer lifts directly from it without waiting for a peer reset.
    table.commit(CONSUMER, Some(5));
    let mut notes = table.partition.geo_notes(&[], NEXT_GROUP_ID);
    let returns = table.partition.geo_returns(&mut notes, &[&view]);
    assert_eq!(returns, []);
    assert_eq!(notes.len(), 1);

    // When a peer remembers a higher reset than the local forgotten record,
    // the returning consumer still waits to adopt the peer's reset first.
    let mut peer_higher = table.published();
    let _: Option<GeoPosition> = peer_higher.insert(
        holder.clone(),
        GeoPosition {
            reset: 2,
            value: PositionValue::Unset,
        },
    );
    let higher_view = table.view(&peer_higher);
    let mut notes_higher = table.partition.geo_notes(&[], NEXT_GROUP_ID);
    let returns_higher = table
        .partition
        .geo_returns(&mut notes_higher, &[&higher_view]);
    assert_eq!(
        returns_higher,
        [(
            holder.clone(),
            GeoPosition {
                reset: 2,
                value: PositionValue::Deleted,
            }
        )]
    );
    assert_eq!(notes_higher, []);

    table.fold();
    assert_eq!(table.position(&holder), Some(at(1, 5)));
}

#[test]
fn given_a_position_that_must_wait_when_adopting_should_say_so_and_not_for_one_without_room() {
    let table = Table::new();
    let consumer = PositionHolder::Consumer(CONSUMER);
    table.commit(CONSUMER, Some(5));

    let held = table
        .partition
        .geo_adoptions(&[], &Published::from([(consumer, at(0, 9))]), true);

    assert_eq!(held.rows, []);
    assert!(held.held_back, "the store is not folded");

    let mut full = Table::new();
    full.adopt(&jobs(GEO_POSITIONS_PER_KIND_MAX));
    let refused = full.partition.geo_adoptions(
        &[LocalGroup {
            group_id: 3,
            name: "billing".to_owned(),
            consuming: false,
        }],
        &Published::from([(group("billing"), at(0, 9))]),
        true,
    );
    assert_eq!(refused.rows, []);
    assert!(!refused.held_back, "nothing can end the wait");
}

#[test]
fn given_a_returning_consumer_whose_reset_was_adopted_when_making_room_should_not_drop_it() {
    let mut table = Table::new();
    let returning = PositionHolder::Consumer(0);
    let count = u32::try_from(GEO_POSITIONS_CROWDED).unwrap();
    // Fill with 4,032 live consumers (ids 1..=4032), so consumer 0 comes first
    // in holder order once its reset tombstone is adopted.
    table.adopt(
        &(1..=count)
            .map(|id| (PositionHolder::Consumer(id), at(0, 1)))
            .collect(),
    );
    table.fold();
    let mut peer = table.published();
    let _: Option<GeoPosition> = peer.insert(returning.clone(), DELETED_OFFSET);
    table.commit(0, Some(5));
    let mut notes = table.partition.geo_notes(&[], NEXT_GROUP_ID);
    let returns = table
        .partition
        .geo_returns(&mut notes, &[&table.view(&peer)]);
    table.apply(ADOPT_GEO_POSITIONS, &encode_returns(&returns));
    // A peer listing arrives before the next fold and sees the tombstone as
    // confirmed by the peer's remembered end.
    let view = table.view(&peer);

    assert_eq!(table.forgotten(&[&view]), []);
    table.fold();
    assert_eq!(table.position(&returning), Some(at(1, 5)));
}

#[test]
fn given_a_local_former_primary_object_with_an_old_offset_when_making_room_should_keep_the_tombstone()
 {
    let mut table = Table::new();
    let mut own = jobs(GEO_POSITIONS_PER_KIND_MAX - 1);
    let _: Option<GeoPosition> = own.insert(group("billing"), DELETED_GROUP);
    table.adopt(&own);
    let outdated = Published::from([(group("billing"), at(0, 149))]);

    let stale_own = table
        .partition
        .geo_own_view(&own, &Published::new(), &outdated)
        .unwrap();
    assert_eq!(table.forgotten(&[&stale_own]), []);

    let superseded_own = table
        .partition
        .geo_own_view(&own, &Published::new(), &Published::new())
        .unwrap();
    assert_eq!(table.forgotten(&[&superseded_own]), [group("billing")]);
}

#[test]
fn given_a_peer_that_already_forgot_a_dead_entry_when_confirming_should_confirm_via_forgotten_record()
 {
    let mut table = Table::new();
    let jobs = jobs(GEO_POSITIONS_PER_KIND_MAX - 1);
    table.adopt(&Published::from([(group("billing"), DELETED_GROUP)]));
    table.adopt(&jobs);
    let forgotten = Published::from([(group("billing"), DELETED_GROUP)]);

    let view = table
        .partition
        .geo_peer_view(&jobs, &forgotten, &Published::new())
        .unwrap();

    assert_eq!(table.forgotten(&[&view]), [group("billing")]);
}

#[test]
fn given_an_unbound_group_store_and_reserved_slot_when_checking_adoption_should_refuse_both() {
    let table = Table::new();
    let groups = [LocalGroup {
        group_id: 7,
        name: "billing".to_owned(),
        consuming: false,
    }];
    // Store an offset for group 7 before it has any GeoPositions entry.
    table.partition.durable_consumer_offsets.record_explicit(
        ConsumerKind::ConsumerGroup,
        7,
        80,
        80,
    );
    let payload = encode_adoptions(&[(group("billing"), at(1, 5))]);
    let mut request = table
        .partition
        .command_request(ADOPT_GEO_POSITIONS, &payload[0], 1)
        .unwrap();
    assert!(
        !table.partition.retain_geo_adoptions(
            &mut request,
            |name| groups
                .iter()
                .find(|group| group.name == name)
                .map(|group| group.group_id),
            &BTreeSet::new()
        ),
        "adoption must see an unfolded store for a group without an entry yet"
    );

    // Fill to 4,095 groups and reserve the last slot for a new local group.
    let mut crowded = Table::new();
    crowded.adopt(&jobs(GEO_POSITIONS_PER_KIND_MAX - 1));
    let reserved = BTreeSet::from([group("local-reserved")]);
    let peer = Published::from([(group("peer-new"), at(0, 12))]);
    let planned = crowded
        .partition
        .geo_adoptions_with_reserved(&[], &peer, true, &reserved);
    assert_eq!(planned.rows, []);
    assert!(planned.held_back);
    let peer_payload = encode_adoptions(&[(group("peer-new"), at(0, 12))]);
    let mut request = crowded
        .partition
        .command_request(ADOPT_GEO_POSITIONS, &peer_payload[0], 2)
        .unwrap();
    assert!(
        !crowded
            .partition
            .retain_geo_adoptions(&mut request, |_| None, &reserved),
        "admission must not let an adoption steal a reserved last slot"
    );
}

#[test]
fn given_bound_and_unbound_offsets_when_membership_changes_should_only_count_unbound_durable_keys()
{
    let mut table = Table::new();
    let kind = ConsumerKind::Consumer;
    table.commit(1, Some(10));
    assert_eq!(table.partition.unbound_durable_count(kind), 1);
    table.fold();
    assert_eq!(table.partition.unbound_durable_count(kind), 0);
    table.commit(2, Some(5));
    assert_eq!(table.partition.unbound_durable_count(kind), 1);
    table.commit(1, None);
    assert_eq!(table.partition.unbound_durable_count(kind), 1);
    table.fold();
    assert_eq!(table.partition.unbound_durable_count(kind), 0);
    table.commit(3, Some(20));
    assert_eq!(table.partition.unbound_durable_count(kind), 1);
    table.commit(3, None);
    assert_eq!(table.partition.unbound_durable_count(kind), 0);
}

#[test]
fn given_full_forgotten_records_when_a_consumer_returns_should_take_the_peer_reset_without_eviction()
 {
    let mut table = Table::new();
    let crowded = u32::try_from(GEO_POSITIONS_CROWDED).unwrap();
    table.adopt(
        &(0..crowded)
            .map(|id| (PositionHolder::Consumer(id), at(0, 1)))
            .collect(),
    );
    let limit = u32::try_from(crate::geo_positions::GEO_POSITIONS_FORGOTTEN_PER_KIND_MAX).unwrap();
    table.adopt(
        &(crowded..crowded + limit)
            .map(|id| (PositionHolder::Consumer(id), DELETED_OFFSET))
            .collect(),
    );
    let before = table
        .partition
        .geo_positions()
        .unwrap()
        .forgotten_positions();
    assert_eq!(before.len(), limit as usize);
    let holder = PositionHolder::Consumer(CONSUMER);
    let view = table.view(&Published::from([(holder.clone(), DELETED_OFFSET)]));
    table.commit(CONSUMER, Some(5));
    let mut notes = table.partition.geo_notes(&[], NEXT_GROUP_ID);
    let returns = table.partition.geo_returns(&mut notes, &[&view]);
    table.apply(ADOPT_GEO_POSITIONS, &encode_returns(&returns));
    table.fold();
    assert_eq!(table.position(&holder), Some(at(1, 5)));
    assert_eq!(
        table
            .partition
            .geo_positions()
            .unwrap()
            .forgotten_positions(),
        before
    );
}
