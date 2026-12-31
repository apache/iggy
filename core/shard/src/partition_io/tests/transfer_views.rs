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

use super::*;
use partitions::state_transfer::PendingTransferRearm;

/// A re-arm backoff far past anything the tests below tick through.
const REARM_BACKOFF_TICKS: u64 = 1024;

/// A backup lagging below [`LAGGING_COMMIT_MAX`] whose transfers failed, so a
/// re-arm against `peer` waits out a long backoff.
fn waiting_backup(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    peer: u8,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    let mut backup = repairing_backup(bus, namespace, 0, LAGGING_COMMIT_MAX);
    backup.set_repair(None);
    backup.transfer_rearm = Some(PendingTransferRearm {
        peer,
        retry_at: REARM_BACKOFF_TICKS,
        priority: false,
        slot_deferred: false,
    });
    backup
}

/// The backoff charged the failures of the old primary. A newer view whose
/// primary the re-arm already names makes it due at once, and a repeated
/// `StartView` of the current view keeps the wait.
#[compio::test]
async fn given_a_long_re_arm_when_its_peer_starts_a_newer_view_should_make_it_due() {
    /// Led by [`REPAIR_PRIMARY`], like [`REPAIR_VIEW`].
    const NEW_VIEW: u32 = REPAIR_VIEW + 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, LAGGING_COMMIT_MAX).await;
    let head = *prepares.last().unwrap().header();
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    partitions.insert(namespace, waiting_backup(&bus, namespace, REPAIR_PRIMARY));
    let rearm = || partitions.get_by_ns(&namespace).unwrap().transfer_rearm;

    for view in [REPAIR_VIEW, NEW_VIEW] {
        owner
            .on_start_view(start_view_suffix(
                namespace,
                view,
                LAGGING_COMMIT_MAX,
                LAGGING_COMMIT_MAX,
                &[head],
            ))
            .await;
        let pending = rearm().unwrap();
        assert_eq!(pending.peer, REPAIR_PRIMARY);
        if view == REPAIR_VIEW {
            assert_eq!(pending.retry_at, REARM_BACKOFF_TICKS);
        } else {
            assert!(pending.retry_at <= owner.ticks());
        }
    }
    assert_eq!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .log_view(),
        NEW_VIEW
    );
}
