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

//! Who owns each partition of the coordinator log, as the announcements on the owner topic say.
//!
//! Every gateway reads the same announcements in the same order. So one of them is the controller
//! at each point of the topic, and a gateway that read the topic to its end knows whether it is
//! that one.
//!
//! An owner repeats its announcements. When its last one is much older than the last of all
//! gateways, the owner is gone: it crashed, and no other gateway could load the partition. The
//! times are those of Iggy, so every gateway finds the same.

use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;

use crate::coordinator::PARTITIONS;
use crate::coordinator::record::Announcement;

/// The log partition whose owner is the controller, the one gateway that changes topics.
const CONTROLLER_PARTITION: u32 = 0;

/// The owner of each log partition.
#[derive(Debug)]
pub struct Owners {
    /// The newest claim that was announced, by partition.
    announced: HashMap<u32, Owner>,
    /// The offset after the last announcement read.
    next: u64,
    /// When Iggy stored the first and the last announcement read, in microseconds.
    first: Option<u64>,
    last: u64,
    /// How far the last announcement of an owner can be from the last of all gateways.
    lifetime: Duration,
    /// The controller that every gateway names once it read this far, and when this one did.
    named: Option<(Named, Instant)>,
}

/// The node id of the controller, and its claim when it owns log partition 0. A gateway that starts
/// again, or that takes the partition back, comes with a new claim.
type Named = (u16, Option<u64>);

#[derive(Debug, Clone, Copy)]
struct Owner {
    claim: u64,
    node_id: u16,
    /// When Iggy stored the announcement, in microseconds.
    announced_at: u64,
}

impl Owners {
    pub fn new(lifetime: Duration) -> Self {
        Self {
            announced: HashMap::new(),
            next: 0,
            first: None,
            last: 0,
            lifetime,
            named: None,
        }
    }

    /// The offset after the last announcement read.
    pub const fn next(&self) -> u64 {
        self.next
    }

    /// Takes the record at `offset` of the owner topic, which Iggy stored at `stored_at`, with the
    /// announcement in it.
    pub fn take(&mut self, offset: u64, stored_at: u64, announcement: Option<Announcement>) {
        // Two reads can run at the same time and bring the same record.
        if offset < self.next {
            return;
        }
        self.next = offset + 1;
        let Some(Announcement {
            partition,
            claim,
            node_id,
        }) = announcement.filter(|announcement| announcement.partition < PARTITIONS)
        else {
            return;
        };
        let _: &mut u64 = self.first.get_or_insert(stored_at);
        self.last = stored_at;
        if self
            .owner(partition)
            .is_none_or(|owner| owner.claim <= claim)
        {
            let _: Option<Owner> = self.announced.insert(
                partition,
                Owner {
                    claim,
                    node_id,
                    announced_at: stored_at,
                },
            );
        }
        let named = self.named_by_all();
        if self.named.map(|(before, _)| before) != named {
            self.named = named.map(|named| (named, Instant::now()));
        }
    }

    /// The gateway that owns `partition`, or `None` while unknown or once it is gone.
    pub fn node_of(&self, partition: u32) -> Option<u16> {
        self.owner(partition).map(|owner| owner.node_id)
    }

    /// The controller: the owner of log partition 0. Once that one is gone, the owner of another
    /// partition with the lowest node id takes its place. `None` while unknown.
    ///
    /// The gateway `own` asks, which serves the partitions and claims that `serves` accepts: it is
    /// not the controller by an announcement from before it lost the partition.
    pub fn controller(&self, own: u16, serves: impl Fn(u32, u64) -> bool) -> Option<u16> {
        self.controller_among(|partition, owner| {
            owner.node_id != own || serves(partition, owner.claim)
        })
    }

    /// When this gateway read that the controller is the one that every gateway names now. The one
    /// before it can have found itself the controller for the last time shortly before that, and
    /// never after it.
    pub fn controller_since(&self) -> Option<Instant> {
        self.named.map(|(_, since)| since)
    }

    fn named_by_all(&self) -> Option<Named> {
        let node_id = self.controller_among(|_, _| true)?;
        Some((
            node_id,
            self.owner(CONTROLLER_PARTITION).map(|owner| owner.claim),
        ))
    }

    /// [`Self::controller`] among the owners that `counts` accepts.
    fn controller_among(&self, counts: impl Fn(u32, &Owner) -> bool) -> Option<u16> {
        let node_of = |partition: u32| {
            self.owner(partition)
                .filter(|owner| counts(partition, owner))
                .map(|owner| owner.node_id)
        };
        // The first owner of log partition 0 may still announce itself.
        let gone = self.first.is_some_and(|first| !self.is_recent(first));
        if gone && self.owner(CONTROLLER_PARTITION).is_none() {
            (0..PARTITIONS).filter_map(node_of).min()
        } else {
            node_of(CONTROLLER_PARTITION)
        }
    }

    /// The partitions and claims that the gateway `own` announced too long ago to count.
    pub fn expired(&self, own: u16) -> Vec<(u32, u64)> {
        self.announced
            .iter()
            .filter(|(_, owner)| owner.node_id == own && !self.is_recent(owner.announced_at))
            .map(|(partition, owner)| (*partition, owner.claim))
            .collect()
    }

    fn owner(&self, partition: u32) -> Option<&Owner> {
        self.announced
            .get(&partition)
            .filter(|owner| self.is_recent(owner.announced_at))
    }

    /// Whether `stored_at` is close to the last announcement. No clock takes part: while no gateway
    /// can announce, each owner stays. A clock of Iggy that jumps, forward or back, makes the owners
    /// look gone until they repeat their announcements, which they then do at once.
    fn is_recent(&self, stored_at: u64) -> bool {
        Duration::from_micros(self.last.abs_diff(stored_at)) <= self.lifetime
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIFETIME: Duration = Duration::from_mins(15);

    /// Takes the next announcement, stored at `minute`: `node_id` owns `partition` under `claim`.
    fn take(owners: &mut Owners, minute: u64, partition: u32, claim: u64, node_id: u16) {
        let announcement = Announcement {
            partition,
            claim,
            node_id,
        };
        owners.take(owners.next(), minute * 60_000_000, Some(announcement));
    }

    /// The controller as another gateway names it.
    fn controller(owners: &Owners) -> Option<u16> {
        owners.controller(99, |_, _| false)
    }

    #[test]
    fn given_an_older_claim_when_announced_late_should_keep_the_newer_owner() {
        let mut owners = Owners::new(LIFETIME);
        take(&mut owners, 0, 3, 7, 2);
        take(&mut owners, 1, 3, 6, 1);
        assert_eq!(owners.node_of(3), Some(2));
        take(&mut owners, 2, 3, 8, 1);
        assert_eq!(owners.node_of(3), Some(1));
        assert_eq!(owners.node_of(4), None, "nobody announced it");

        // The claims start over when an operator creates the log topic again.
        take(&mut owners, 18, 3, 1, 2);
        assert_eq!(owners.node_of(3), Some(2));
    }

    #[test]
    fn given_records_that_another_read_brought_when_taken_should_skip_them() {
        let mut owners = Owners::new(LIFETIME);
        take(&mut owners, 0, 3, 1, 1);
        owners.take(1, 0, None);
        take(&mut owners, 0, PARTITIONS, 1, 1);
        assert_eq!(owners.next(), 3, "also past the records it cannot use");
        let again = Announcement {
            partition: 3,
            claim: 9,
            node_id: 9,
        };
        owners.take(0, 0, Some(again));
        assert_eq!(owners.next(), 3);
        assert_eq!(owners.node_of(3), Some(1));
    }

    #[test]
    fn given_an_own_announcement_when_no_longer_served_should_name_no_controller() {
        let mut owners = Owners::new(LIFETIME);
        assert_eq!(owners.controller(1, |_, _| true), None);
        take(&mut owners, 0, 0, 4, 1);
        assert_eq!(owners.controller(1, |_, claim| claim == 4), Some(1));
        assert_eq!(owners.controller(1, |_, claim| claim == 3), None);
        assert_eq!(controller(&owners), Some(1));

        // The same when it takes the place of the owner of log partition 0.
        take(&mut owners, 16, 5, 2, 2);
        assert_eq!(controller(&owners), Some(2));
        assert_eq!(owners.controller(2, |partition, _| partition == 5), Some(2));
        assert_eq!(owners.controller(2, |partition, _| partition == 0), None);
    }

    /// A gateway adds partitions only once it was the controller for some time. That time starts over
    /// with each controller, and with the same gateway after a restart.
    #[tokio::test(start_paused = true)]
    async fn given_announcements_when_they_name_another_controller_should_tell_since_when() {
        let mut owners = Owners::new(LIFETIME);
        assert_eq!(owners.controller_since(), None);
        take(&mut owners, 0, 3, 1, 2);
        assert_eq!(owners.controller_since(), None, "no controller yet");
        // Each partition, claim and node id, and whether they name another controller.
        let announced = [
            (1, 0, 1, 1, true),
            (2, 0, 1, 1, false),
            (3, 4, 1, 3, false),
            (4, 0, 2, 1, true),
            (5, 0, 3, 2, true),
            (6, 0, 2, 1, false),
            // Gateway 2 is gone, and gateway 3 takes its place.
            (22, 4, 1, 3, true),
            (23, 5, 1, 3, false),
            (24, 0, 4, 3, true),
        ];
        for (minute, partition, claim, node_id, another) in announced {
            tokio::time::advance(Duration::from_secs(1)).await;
            let before = owners.controller_since();
            take(&mut owners, minute, partition, claim, node_id);
            let since = if another {
                Some(Instant::now())
            } else {
                before
            };
            assert_eq!(owners.controller_since(), since, "minute {minute}");
        }
    }

    #[test]
    fn given_an_owner_that_stopped_announcing_when_the_others_go_on_should_be_gone() {
        let mut owners = Owners::new(LIFETIME);
        take(&mut owners, 0, 3, 1, 1);
        take(&mut owners, 5, 4, 1, 2);
        take(&mut owners, 10, 3, 1, 1);
        take(&mut owners, 20, 3, 1, 1);
        assert_eq!(owners.node_of(4), Some(2));
        assert_eq!([1, 2].map(|own| owners.expired(own)), [vec![], vec![]]);

        take(&mut owners, 21, 3, 1, 1);
        assert_eq!(owners.node_of(4), None);
        assert_eq!(owners.node_of(3), Some(1));
        assert_eq!(
            [1, 2].map(|own| owners.expired(own)),
            [vec![], vec![(4, 1)]]
        );

        take(&mut owners, 22, 4, 1, 2);
        assert_eq!(owners.node_of(4), Some(2), "it is back");
    }

    #[test]
    fn given_a_clock_that_jumped_back_when_the_owner_repeats_itself_should_name_it() {
        let mut owners = Owners::new(LIFETIME);
        take(&mut owners, 600, 3, 1, 1);
        take(&mut owners, 600, 4, 1, 2);
        take(&mut owners, 0, 3, 1, 1);
        assert_eq!(owners.node_of(3), Some(1));
        assert_eq!(owners.expired(2), [(4, 1)]);
        take(&mut owners, 0, 4, 1, 2);
        assert_eq!(owners.node_of(4), Some(2));
    }

    #[test]
    fn given_a_controller_that_is_gone_when_nobody_takes_its_partition_should_name_the_lowest_owner()
     {
        let mut owners = Owners::new(LIFETIME);
        take(&mut owners, 0, 1, 1, 3);
        assert_eq!(controller(&owners), None, "it may still announce itself");
        take(&mut owners, 1, 0, 1, 1);
        take(&mut owners, 1, 5, 1, 1);
        take(&mut owners, 2, 2, 1, 2);
        assert_eq!(controller(&owners), Some(1));

        // Gateway 1 is gone, and gateway 3 took over the partition that it can load.
        take(&mut owners, 10, 1, 1, 3);
        take(&mut owners, 11, 5, 2, 3);
        take(&mut owners, 12, 2, 1, 2);
        assert_eq!(controller(&owners), Some(1));
        take(&mut owners, 20, 1, 1, 3);
        assert_eq!(controller(&owners), Some(2));

        take(&mut owners, 21, 0, 2, 3);
        assert_eq!(controller(&owners), Some(3), "it could load partition 0");
    }
}
