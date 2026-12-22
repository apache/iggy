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

//! Cross-voter retention starts used to raise a partition's deletion floor.
//!
//! Local retention trims leading segments on each replica by itself and never
//! commits a truncation, so the metadata floor stays at zero while the
//! physical segments start later. A migration export then promises its voters
//! more history than they hold and refuses a source that retention trimmed
//! equally on all of them.
//!
//! Each voter reports the first offset it still retains. Once every current
//! member has reported, the metadata primary raises the floor to the lowest
//! reported start, the prefix every voter has already dropped. When only some
//! voters trimmed, a member is missing and the floor stays put, so a source
//! whose copies diverge is still refused. This state is never snapshotted:
//! reports repeat on each retention pass, so a metadata failover rebuilds it.

use ahash::AHashMap;

/// First-retained offsets reported by the voters of each partition
/// incarnation, keyed by `(namespace, incarnation)`.
#[derive(Debug, Clone, Default)]
pub struct RetentionStarts {
    groups: AHashMap<(u64, u64), ReportedStarts>,
}

/// The reports of one partition incarnation under its configuration epoch.
#[derive(Debug, Clone)]
struct ReportedStarts {
    configuration_epoch: u64,
    starts: AHashMap<u8, u64>,
}

impl RetentionStarts {
    /// Record `node`'s first retained `start_offset` for an incarnation. A
    /// report under a newer configuration epoch replaces the earlier set,
    /// because a reconfigured group's members no longer share the old starts.
    /// A report from an older epoch is ignored.
    pub fn record(
        &mut self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
        start_offset: u64,
    ) {
        let reported = self
            .groups
            .entry((namespace, incarnation))
            .or_insert_with(|| ReportedStarts {
                configuration_epoch,
                starts: AHashMap::new(),
            });
        if configuration_epoch > reported.configuration_epoch {
            reported.configuration_epoch = configuration_epoch;
            reported.starts.clear();
        } else if configuration_epoch < reported.configuration_epoch {
            return;
        }
        let _: Option<u64> = reported.starts.insert(node, start_offset);
    }

    /// The delete watermark to commit for an incarnation whose every `members`
    /// voter has reported a retained start, or `None` when a member has not
    /// reported, nothing was trimmed, or the lowest reported start does not
    /// raise the current `deleted_up_to_offset`.
    ///
    /// The watermark is one below the lowest reported start, the offset every
    /// voter has already dropped, so enforcing it trims nothing new on any
    /// replica.
    #[must_use]
    pub fn ready_watermark(
        &self,
        namespace: u64,
        incarnation: u64,
        members: &[u8],
        deleted_up_to_offset: u64,
    ) -> Option<u64> {
        if members.is_empty() {
            return None;
        }
        let reported = self.groups.get(&(namespace, incarnation))?;
        let mut lowest_start = u64::MAX;
        for &node in members {
            lowest_start = lowest_start.min(*reported.starts.get(&node)?);
        }
        let watermark = lowest_start.checked_sub(1)?;
        (watermark > deleted_up_to_offset).then_some(watermark)
    }

    /// Drop the reports of an incarnation, after its floor committed or its
    /// partition was removed.
    pub fn forget(&mut self, namespace: u64, incarnation: u64) {
        let _: Option<ReportedStarts> = self.groups.remove(&(namespace, incarnation));
    }

    /// The `(namespace, incarnation)` keys with at least one report, so the
    /// metadata primary visits only partitions a voter named.
    pub fn reported_incarnations(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.groups.keys().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAMESPACE: u64 = 0x0102;
    const INCARNATION: u64 = 7;
    const MEMBERS: [u8; 3] = [0, 1, 2];

    #[test]
    fn given_every_voter_trimmed_the_same_prefix_when_reading_should_raise_the_floor_to_that_start()
    {
        let mut starts = RetentionStarts::default();
        for node in MEMBERS {
            starts.record(NAMESPACE, INCARNATION, 0, node, 20);
        }
        assert_eq!(
            starts.ready_watermark(NAMESPACE, INCARNATION, &MEMBERS, 0),
            Some(19)
        );
    }

    #[test]
    fn given_one_voter_trimmed_when_reading_should_not_raise_the_floor() {
        let mut starts = RetentionStarts::default();
        starts.record(NAMESPACE, INCARNATION, 0, 0, 20);
        assert_eq!(
            starts.ready_watermark(NAMESPACE, INCARNATION, &MEMBERS, 0),
            None
        );
    }

    #[test]
    fn given_voters_trimmed_unequally_when_reading_should_use_the_lowest_reported_start() {
        let mut starts = RetentionStarts::default();
        starts.record(NAMESPACE, INCARNATION, 0, 0, 20);
        starts.record(NAMESPACE, INCARNATION, 0, 1, 10);
        starts.record(NAMESPACE, INCARNATION, 0, 2, 20);
        assert_eq!(
            starts.ready_watermark(NAMESPACE, INCARNATION, &MEMBERS, 0),
            Some(9)
        );
    }

    #[test]
    fn given_the_floor_already_at_the_lowest_start_when_reading_should_not_raise_again() {
        let mut starts = RetentionStarts::default();
        for node in MEMBERS {
            starts.record(NAMESPACE, INCARNATION, 0, node, 20);
        }
        assert_eq!(
            starts.ready_watermark(NAMESPACE, INCARNATION, &MEMBERS, 19),
            None
        );
    }

    #[test]
    fn given_an_untrimmed_source_when_reading_should_not_raise_the_floor() {
        let mut starts = RetentionStarts::default();
        for node in MEMBERS {
            starts.record(NAMESPACE, INCARNATION, 0, node, 0);
        }
        assert_eq!(
            starts.ready_watermark(NAMESPACE, INCARNATION, &MEMBERS, 0),
            None
        );
    }

    #[test]
    fn given_a_newer_configuration_epoch_when_recording_should_discard_the_earlier_starts() {
        let mut starts = RetentionStarts::default();
        for node in MEMBERS {
            starts.record(NAMESPACE, INCARNATION, 0, node, 20);
        }
        // A single voter reports under a reconfigured epoch, so the completed
        // set is cleared and the floor is not raised until the new voters report.
        starts.record(NAMESPACE, INCARNATION, 1, 0, 30);
        assert_eq!(
            starts.ready_watermark(NAMESPACE, INCARNATION, &MEMBERS, 0),
            None
        );
    }
}
