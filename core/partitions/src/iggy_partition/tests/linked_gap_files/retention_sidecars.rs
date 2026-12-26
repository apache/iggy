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
use crate::iggy_partition::RETENTION_SIDECAR_OVERFLOW_MAX;

pub(super) async fn check_installed_sidecar_retries(
    partition: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    obsolete: [&str; 2],
    reused_start: u64,
) {
    let live_index = config.get_index_path(1, 1, 0, reused_start);
    let live_index_bytes = std::fs::read(&live_index).unwrap();
    let counts = |partition: &IggyPartition<IggyMessageBus>| {
        (
            partition.stats.segments_count_inconsistent(),
            partition.stats.messages_count_inconsistent(),
            partition.stats.size_bytes_inconsistent(),
        )
    };
    let installed_counts = counts(partition);
    for path in obsolete {
        std::fs::remove_dir(path).unwrap();
        std::fs::write(path, b"obsolete sidecar").unwrap();
    }
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    if let Some(deadline) = partition.retention_retry_deadline() {
        let clock = partition.consensus.tick_clock();
        while clock.now() < deadline {
            clock.advance();
        }
        Box::pin(settle_partition_io(partition, config)).await;
    }
    for path in obsolete {
        assert!(!Path::new(path).exists(), "lost retry for {path}");
    }
    assert!(partition.retention_retry_deadline().is_none());
    assert_eq!(counts(partition), installed_counts);
    assert_eq!(std::fs::read(&live_index).unwrap(), live_index_bytes);
}

#[compio::test]
async fn given_more_failed_sidecars_than_retry_slots_when_access_returns_should_clean_without_restart()
 {
    for dispatched in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
        Box::pin(commit_linked(
            &mut partition,
            &config,
            &sidecar_overflow_batches(),
        ))
        .await;
        if !dispatched {
            partition.io_notifier.borrow_mut().take();
        }
        let blocked = Box::pin(retire_with_sidecar_overflow(&mut partition, &config)).await;
        let through = BLOCKED_SIDECAR_SEGMENTS as u64 * 40 + 1;
        let live_start = through + 39;
        let live_index = config.get_index_path(1, 1, 0, live_start);
        let live_index_bytes = std::fs::read(&live_index).unwrap();
        let mut reported = (0, 0);
        for _ in 0..=BLOCKED_SIDECAR_SEGMENTS {
            let Some(deadline) = partition.retention_retry_deadline() else {
                break;
            };
            let clock = partition.consensus.tick_clock();
            while clock.now() < deadline {
                clock.advance();
            }
            if dispatched {
                Box::pin(settle_partition_io(&mut partition, &config)).await;
            } else {
                let removal = Box::pin(partition.remove_sealed_segments_up_to(through)).await;
                reported.0 += removal.segments;
                reported.1 += removal.messages;
            }
        }
        assert!(blocked.iter().all(|path| !Path::new(path).exists()));
        assert!(partition.retention_retry_deadline().is_none());
        assert_eq!(named_offsets(&config, "log"), [live_start]);
        assert_eq!(std::fs::read(live_index).unwrap(), live_index_bytes);
        assert_eq!(partition.stats.segments_count_inconsistent(), 1);
        assert_eq!(partition.stats.messages_count_inconsistent(), 2);
        if !dispatched {
            assert_eq!(
                reported,
                (
                    BLOCKED_SIDECAR_SEGMENTS as u64,
                    2 * BLOCKED_SIDECAR_SEGMENTS as u64
                )
            );
        }
    }
}

#[compio::test]
async fn given_both_sidecar_batches_full_when_an_overflow_entry_recovers_should_resume_retirement()
{
    for dispatched in [true, false] {
        Box::pin(resume_saturated_retention(dispatched)).await;
    }
}

async fn resume_saturated_retention(dispatched: bool) {
    let limit = RETENTION_SIDECAR_RETRIES_MAX + RETENTION_SIDECAR_OVERFLOW_MAX;
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    let batches: Vec<_> = (0..=limit as u64 + 1)
        .map(|index| origin_batch(index * 40, 2))
        .collect();
    Box::pin(commit_linked(&mut partition, &config, &batches)).await;
    for index in 0..limit as u64 {
        let path = config.get_index_path(1, 1, 0, index * 40);
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(path).unwrap();
    }
    let waiting_start = limit as u64 * 40;
    let active_start = waiting_start + 40;
    if dispatched {
        Box::pin(partition.remove_sealed_segments_up_to(waiting_start + 1)).await;
        Box::pin(settle_partition_io(&mut partition, &config)).await;
    } else {
        partition.io_notifier.borrow_mut().take();
        for _ in 0..=limit.div_ceil(SEGMENT_REMOVAL_BUDGET_PER_PASS) {
            Box::pin(partition.remove_sealed_segments_up_to(waiting_start + 1)).await;
        }
    }
    assert_eq!(named_offsets(&config, "log"), [waiting_start, active_start]);
    assert_eq!(
        partition.stats.segments_count_inconsistent(),
        u32::try_from(limit).unwrap() + 2
    );
    assert_eq!(
        partition.maintenance.removing_sidecars.len(),
        RETENTION_SIDECAR_RETRIES_MAX
    );
    assert_eq!(
        partition.maintenance.deferred_sidecars.len(),
        RETENTION_SIDECAR_OVERFLOW_MAX
    );

    // The last overflow entry must get a turn even with every earlier
    // unlink still blocked. Freeing its slot resumes the staged retirement.
    let restored = config.get_index_path(1, 1, 0, waiting_start - 40);
    std::fs::remove_dir(&restored).unwrap();
    std::fs::write(&restored, []).unwrap();
    let deadline = partition.retention_retry_deadline().unwrap();
    let clock = partition.consensus.tick_clock();
    while clock.now() < deadline {
        clock.advance();
    }
    if dispatched {
        Box::pin(settle_partition_io(&mut partition, &config)).await;
    } else {
        for _ in 0..limit {
            // This pass does not request the still-eligible segment.
            Box::pin(partition.remove_sealed_segments_up_to(0)).await;
        }
    }
    assert!(!Path::new(&restored).exists());
    assert_eq!(named_offsets(&config, "log"), [active_start]);
    assert_eq!(
        partition.stats.segments_count_inconsistent(),
        u32::try_from(limit).unwrap()
    );
}
