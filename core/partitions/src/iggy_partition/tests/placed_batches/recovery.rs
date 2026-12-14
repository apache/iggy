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

/// `(start offset, end offset, size)` of each recovered segment.
fn bounds(recovered: &crate::RecoveredLog) -> Vec<(u64, u64, u64)> {
    recovered
        .segments
        .iter()
        .map(|recovered| {
            let segment = &recovered.segment;
            (
                segment.start_offset,
                segment.end_offset,
                segment.size.as_bytes_u64(),
            )
        })
        .collect()
}

fn log_path(config: &PartitionsConfig, start_offset: u64) -> std::path::PathBuf {
    Path::new(&config.get_partition_path(1, 1, 0)).join(format!("{start_offset:020}.log"))
}

#[compio::test]
async fn given_segments_of_placed_batches_when_booting_should_recover_their_bounds() {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(placing_partition_on_disk(root.path(), 5)).await;
    drop(partition);
    let placed = PLACED_BATCH_SIZE as u64;

    let recovered = Box::pin(recover(&config)).await.unwrap();

    assert_eq!(
        bounds(&recovered),
        [(0, 1, 2 * placed), (2, 3, 2 * placed), (4, 4, placed)]
    );
    let last = &recovered.segments[2].segment;
    assert!(!last.sealed);
    // `journal_send_record` stamps each prepare with its op.
    assert_eq!(last.start_timestamp, 5);
    assert_eq!(recovered.segments[0].segment.start_timestamp, 1);
    assert_eq!(recovered.segments[0].segment.end_timestamp, 2);
}

/// The first batch header of a segment says its shape, so a segment of
/// whole batches loads whole.
#[compio::test]
async fn given_a_segment_of_whole_batches_when_recovering_a_long_term_log_should_load_it_whole() {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(placing_partition_on_disk(root.path(), 1)).await;
    drop(partition);
    let whole = build_segment_record(IggyNamespace::new(1, 1, 0), 0);
    let length = whole.len() as u64;
    std::fs::write(log_path(&config, 0), whole).unwrap();

    let recovered = Box::pin(recover(&config)).await.unwrap();

    assert_eq!(bounds(&recovered), [(0, 0, length)]);
    assert!(!recovered.segments[0].segment.holds_placed);
}

#[compio::test]
async fn given_a_torn_last_placed_batch_when_booting_should_recover_the_batches_before_it() {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(placing_partition_on_disk(root.path(), 3)).await;
    drop(partition);
    // The last segment holds one placed batch. A crash cut the next one.
    let path = log_path(&config, 2);
    let mut bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len(), PLACED_BATCH_SIZE);
    let (torn, _) = placed_record(3);
    bytes.extend_from_slice(&torn[..PLACED_BATCH_SIZE - 7]);
    std::fs::write(&path, &bytes).unwrap();
    let placed = PLACED_BATCH_SIZE as u64;

    let recovered = Box::pin(recover(&config)).await.unwrap();

    assert_eq!(bounds(&recovered), [(0, 1, 2 * placed), (2, 2, placed)]);
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        placed,
        "the torn tail is cut off"
    );
}

/// The batch after the damaged one was appended later, so cutting the
/// segment at the damage would erase it.
#[compio::test]
async fn given_a_damaged_placed_batch_before_an_intact_one_when_booting_should_refuse_the_partition()
 {
    let root = tempfile::tempdir().unwrap();
    let (mut config, partition) = Box::pin(placing_partition_on_disk(root.path(), 0)).await;
    drop(partition);
    // One segment that holds three placed batches, the middle one damaged.
    config.segment_size = IggyByteSize::from(4 * PLACED_BATCH_SIZE as u64);
    let mut bytes = Vec::new();
    for offset in 0..3 {
        let (record, _) = placed_record(offset);
        let mut placed = PlacedBatch::decode(&record).unwrap();
        placed.header.base_offset = offset;
        placed.header.base_timestamp = 1 + offset;
        let mut stamped = vec![0; PLACED_BATCH_SIZE];
        placed.encode_into(&mut stamped);
        bytes.extend_from_slice(&stamped);
    }
    bytes[PLACED_BATCH_SIZE + COMMAND_HEADER_SIZE + 16] ^= 1;
    std::fs::write(log_path(&config, 0), &bytes).unwrap();

    let recovered = Box::pin(recover(&config)).await;

    assert!(matches!(
        recovered,
        Err(crate::PartitionRecoveryError::Refused {
            reason: crate::PartitionRecoveryRefusal::InteriorDamage { .. },
            ..
        })
    ));
    assert_eq!(std::fs::read(log_path(&config, 0)).unwrap(), bytes);
}

#[compio::test]
async fn given_a_placed_batch_at_another_offset_when_booting_should_refuse_the_partition() {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(placing_partition_on_disk(root.path(), 0)).await;
    drop(partition);
    let (record, _) = placed_record(0);
    let mut placed = PlacedBatch::decode(&record).unwrap();
    placed.header.base_offset = 9;
    let mut stamped = vec![0; PLACED_BATCH_SIZE];
    placed.encode_into(&mut stamped);
    std::fs::write(log_path(&config, 0), &stamped).unwrap();

    let recovered = Box::pin(recover(&config)).await;

    assert!(matches!(
        recovered,
        Err(crate::PartitionRecoveryError::Refused {
            reason: crate::PartitionRecoveryRefusal::OffsetDiscontinuity { .. },
            ..
        })
    ));
}

#[compio::test]
async fn given_a_rebooted_placing_partition_when_more_placed_batches_commit_should_continue_its_offsets()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(placing_partition_on_disk(root.path(), 3)).await;
    drop(partition);
    let directory = config.get_partition_path(1, 1, 0);
    let mut partition = Box::pin(rebooted_placing_partition(&config)).await;
    assert_eq!(partition.log.active_segment().end_offset, 2);

    // The test partition keeps no WAL, so its ops start over. The offsets
    // are what the segments carry across the reboot.
    let (records, _) = placed_records(2);
    Box::pin(commit_records(&mut partition, 1, &records)).await;

    assert_eq!(partition.offset.load(Ordering::Acquire), 4);
    let stored: Vec<_> = segment_file_bytes(Path::new(&directory))
        .iter()
        .flat_map(|bytes| placed_batches_in(bytes))
        .map(|placed| placed.header.base_offset)
        .collect();
    assert_eq!(stored, [0, 1, 2, 3, 4]);
}
