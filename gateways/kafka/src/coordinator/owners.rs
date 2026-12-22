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

use std::collections::HashMap;

use crate::coordinator::PARTITIONS;
use crate::coordinator::record::Announcement;

/// The log partition whose owner is the controller, the one gateway that changes topics.
const CONTROLLER_PARTITION: u32 = 0;

/// The owner of each log partition.
#[derive(Debug, Default)]
pub struct Owners {
    /// The newest claim that was announced, by partition.
    announced: HashMap<u32, Owner>,
    /// The offset after the last announcement read.
    next: u64,
}

#[derive(Debug, Clone, Copy)]
struct Owner {
    claim: u64,
    node_id: u16,
}

impl Owners {
    /// The offset after the last announcement read.
    pub const fn next(&self) -> u64 {
        self.next
    }

    /// Takes the record at `offset` of the owner topic, with the announcement in it.
    pub fn take(&mut self, offset: u64, announcement: Option<Announcement>) {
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
        if self
            .owner(partition)
            .is_none_or(|owner| owner.claim <= claim)
        {
            let _: Option<Owner> = self.announced.insert(partition, Owner { claim, node_id });
        }
    }

    /// The gateway that owns `partition`, or `None` while unknown.
    pub fn node_of(&self, partition: u32) -> Option<u16> {
        self.owner(partition).map(|owner| owner.node_id)
    }

    /// The controller, or `None` while unknown. The gateway `own` asks, which serves the partitions
    /// and claims that `serves` accepts: it is not the controller by an announcement from before it
    /// lost the partition.
    pub fn controller(&self, own: u16, serves: impl Fn(u32, u64) -> bool) -> Option<u16> {
        self.owner(CONTROLLER_PARTITION)
            .filter(|owner| owner.node_id != own || serves(CONTROLLER_PARTITION, owner.claim))
            .map(|owner| owner.node_id)
    }

    fn owner(&self, partition: u32) -> Option<&Owner> {
        self.announced.get(&partition)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Takes the announcement at `offset` that `node_id` owns `partition` under `claim`.
    fn take(owners: &mut Owners, offset: u64, partition: u32, claim: u64, node_id: u16) {
        let announcement = Announcement {
            partition,
            claim,
            node_id,
        };
        owners.take(offset, Some(announcement));
    }

    #[test]
    fn given_an_older_claim_when_announced_late_should_keep_the_newer_owner() {
        let mut owners = Owners::default();
        take(&mut owners, 0, 3, 7, 2);
        take(&mut owners, 1, 3, 6, 1);
        assert_eq!(owners.node_of(3), Some(2));
        take(&mut owners, 2, 3, 8, 1);
        assert_eq!(owners.node_of(3), Some(1));
        assert_eq!(owners.node_of(4), None, "nobody announced it");
    }

    #[test]
    fn given_records_that_another_read_brought_when_taken_should_skip_them() {
        let mut owners = Owners::default();
        take(&mut owners, 0, 3, 1, 1);
        owners.take(1, None);
        take(&mut owners, 2, PARTITIONS, 1, 1);
        assert_eq!(owners.next(), 3, "also past the records it cannot use");
        take(&mut owners, 0, 3, 9, 9);
        assert_eq!(owners.next(), 3);
        assert_eq!(owners.node_of(3), Some(1));
    }

    #[test]
    fn given_an_own_announcement_when_no_longer_served_should_name_no_controller() {
        let mut owners = Owners::default();
        assert_eq!(owners.controller(1, |_, _| true), None);
        take(&mut owners, 0, 0, 4, 1);
        assert_eq!(owners.controller(1, |_, claim| claim == 4), Some(1));
        assert_eq!(owners.controller(1, |_, claim| claim == 3), None);
        assert_eq!(owners.controller(2, |_, _| false), Some(1));
    }
}
