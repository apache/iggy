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

use std::cell::Cell;

/// The views in which a replica led its partition, so that it can tell a
/// primary it handed off from one it lost.
#[derive(Debug, Default)]
pub struct PrimaryTenure {
    /// The configuration epoch and the view of the last normal view the
    /// replica led.
    led: Cell<Option<(u64, u32)>>,
    /// The view the replica asked to hand off in a primary transfer.
    handed_off: Cell<Option<u32>>,
}

/// One reading of a replica's consensus state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenureReading {
    /// The epoch of the voter set of the replica's group.
    pub configuration_epoch: u64,
    /// The replica's current view.
    pub view: u32,
    /// The replica is in normal status.
    pub normal: bool,
    /// The replica acts as the primary of `view`.
    pub leads: bool,
}

impl PrimaryTenure {
    /// Note that the replica asked to hand off its primary of `view`.
    pub fn note_handoff(&self, view: u32) {
        self.handed_off.set(Some(view));
    }

    /// Record `reading`, and return whether the replica lost its primary: it
    /// led an earlier view of the same configuration and now follows a later
    /// one, and it did not hand the earlier view off.
    pub fn observe(&self, reading: TenureReading) -> bool {
        if !reading.normal {
            return false;
        }
        if reading.leads {
            self.led
                .set(Some((reading.configuration_epoch, reading.view)));
            return false;
        }
        let Some((epoch, view)) = self.led.get() else {
            return false;
        };
        if reading.view <= view {
            return false;
        }
        self.led.set(None);
        let handed_off = self.handed_off.take() == Some(view);
        epoch == reading.configuration_epoch && !handed_off
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EPOCH: u64 = 3;
    const VIEW: u32 = 7;

    fn reading(view: u32, normal: bool, leads: bool) -> TenureReading {
        TenureReading {
            configuration_epoch: EPOCH,
            view,
            normal,
            leads,
        }
    }

    #[test]
    fn given_a_primary_when_a_later_view_makes_it_a_backup_should_count_a_lost_primary() {
        let tenure = PrimaryTenure::default();
        assert!(!tenure.observe(reading(VIEW, true, true)));
        assert!(!tenure.observe(reading(VIEW + 1, false, false)));

        assert!(tenure.observe(reading(VIEW + 2, true, false)));
        assert!(
            !tenure.observe(reading(VIEW + 2, true, false)),
            "a loss counts once"
        );
    }

    #[test]
    fn given_a_primary_that_handed_its_view_off_should_not_count_a_lost_primary() {
        let tenure = PrimaryTenure::default();
        assert!(!tenure.observe(reading(VIEW, true, true)));
        tenure.note_handoff(VIEW);

        assert!(!tenure.observe(reading(VIEW + 1, true, false)));
    }

    #[test]
    fn given_a_handoff_of_an_older_view_should_still_count_a_lost_primary() {
        let tenure = PrimaryTenure::default();
        tenure.note_handoff(VIEW - 2);
        assert!(!tenure.observe(reading(VIEW, true, true)));

        assert!(tenure.observe(reading(VIEW + 1, true, false)));
    }

    #[test]
    fn given_a_primary_that_leads_again_after_a_view_change_should_not_count_a_lost_primary() {
        let tenure = PrimaryTenure::default();
        assert!(!tenure.observe(reading(VIEW, true, true)));
        assert!(!tenure.observe(reading(VIEW + 1, false, false)));
        assert!(!tenure.observe(reading(VIEW + 3, true, true)));

        assert!(!tenure.observe(reading(VIEW + 3, true, true)));
        assert!(tenure.observe(reading(VIEW + 4, true, false)));
    }

    #[test]
    fn given_a_new_configuration_should_not_count_a_lost_primary() {
        let tenure = PrimaryTenure::default();
        assert!(!tenure.observe(reading(VIEW, true, true)));

        assert!(!tenure.observe(TenureReading {
            configuration_epoch: EPOCH + 1,
            ..reading(VIEW + 1, true, false)
        }));
    }

    #[test]
    fn given_a_replica_that_never_led_should_not_count_a_lost_primary() {
        let tenure = PrimaryTenure::default();

        assert!(!tenure.observe(reading(VIEW, true, false)));
        assert!(!tenure.observe(reading(VIEW + 1, true, false)));
    }
}
