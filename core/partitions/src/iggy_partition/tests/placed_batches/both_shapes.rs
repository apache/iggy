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

/// Which of the five one-message batches of [`mixed_records`] are placed.
const MIXED_SHAPES: [bool; 5] = [true, true, false, false, true];

/// `(start offset, end offset, holds placed)` of each segment the shapes of
/// [`MIXED_SHAPES`] give.
const MIXED_SEGMENTS: [(u64, u64, bool); 3] = [(0, 1, true), (2, 3, false), (4, 4, true)];

/// Five one-message batches, placed or whole as [`MIXED_SHAPES`] says.
pub(super) fn mixed_records() -> (Vec<Vec<u8>>, bytes::Bytes) {
    let (whole, placed, object) = whole_and_placed(MIXED_SHAPES.len() as u64);
    let records = MIXED_SHAPES
        .iter()
        .zip(whole.into_iter().zip(placed))
        .map(|(&is_placed, (whole, placed))| if is_placed { placed } else { whole })
        .collect();
    (records, object)
}

/// A partition that keeps the long-term log under `root`, where boot
/// recovery finds its files, with the batches of [`mixed_records`]
/// committed.
pub(super) async fn long_term_partition_on_disk(
    root: &Path,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let mut partition = test_partition_with_replicas(3);
    partition.set_places_batches(true);
    partition.set_partition_dir(directory);
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    let (records, _) = mixed_records();
    Box::pin(commit_records(&mut partition, 1, &records)).await;
    (config, partition)
}

fn segment_shapes(segments: &[crate::Segment]) -> Vec<(u64, u64, bool)> {
    segments
        .iter()
        .map(|segment| {
            (
                segment.start_offset,
                segment.end_offset,
                segment.holds_placed,
            )
        })
        .collect()
}

#[compio::test]
async fn given_a_long_term_partition_when_the_batch_shape_changes_should_start_a_segment_there() {
    let root = tempfile::tempdir().unwrap();

    let (config, partition) = Box::pin(long_term_partition_on_disk(root.path())).await;

    assert_eq!(segment_shapes(partition.log.segments()), MIXED_SEGMENTS);
    let files = segment_file_bytes(Path::new(&config.get_partition_path(1, 1, 0)));
    assert_eq!(files[0].len(), 2 * PLACED_BATCH_SIZE);
    assert!(!iggy_binary_protocol::placement::is_placed(&files[1]));
    assert_eq!(placed_batches_in(&files[2]).len(), 1);
}

#[compio::test]
async fn given_segments_of_both_shapes_when_booting_should_read_the_shape_of_each_from_its_bytes() {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(long_term_partition_on_disk(root.path())).await;
    let expected: Vec<_> = partition
        .log
        .segments()
        .iter()
        .map(|segment| (segment.start_timestamp, segment.size))
        .collect();
    drop(partition);

    let recovered = Box::pin(crate::load_long_term_segments(
        &config,
        IggyNamespace::new(1, 1, 0),
        IggyByteSize::from(1024 * 1024u64),
        false,
        &PartitionStats::default(),
        None,
    ))
    .await
    .unwrap();

    let segments: Vec<_> = recovered
        .segments
        .iter()
        .map(|recovered| recovered.segment.clone())
        .collect();
    assert_eq!(segment_shapes(&segments), MIXED_SEGMENTS);
    let bounds: Vec<_> = segments
        .iter()
        .map(|segment| (segment.start_timestamp, segment.size))
        .collect();
    assert_eq!(bounds, expected);
}

#[compio::test]
async fn given_segments_of_both_shapes_when_walking_them_for_a_transfer_should_take_each_shape() {
    let root = tempfile::tempdir().unwrap();
    let (config, _partition) = Box::pin(long_term_partition_on_disk(root.path())).await;
    let files = segment_file_bytes(Path::new(&config.get_partition_path(1, 1, 0)));

    let mut walked = Vec::new();
    for (bytes, (start_offset, ..)) in files.iter().zip(MIXED_SEGMENTS) {
        let (stats, _) = crate::state_transfer::walk_segment_payload(start_offset, bytes, true)
            .await
            .unwrap();
        walked.push((start_offset, stats.end_offset, stats.holds_placed));
    }

    assert_eq!(walked, MIXED_SEGMENTS);
    // A partition that keeps no long-term log holds no placed segment.
    assert!(
        crate::state_transfer::walk_segment_payload(0, &files[0], false)
            .await
            .is_err()
    );
}

/// A long-term primary takes a send with its messages whatever its mode, and
/// a send that was uploading when the partition stopped placing still
/// commits as placed.
#[compio::test]
async fn given_a_long_term_primary_when_it_takes_sends_of_both_shapes_should_commit_each_in_its_own_segment()
 {
    let (_directory, mut partition) = Box::pin(placing_primary()).await;
    let config = repair_config();
    let whole = super::super::free_space::send_request(&partition);

    Box::pin(partition.on_request(whole, None)).await;
    assert_eq!(partition.consensus().sequencer().current_sequence(), 1);
    partition.consensus().advance_commit_max(1);
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    partition.set_places_batches(false);
    assert!(partition.keeps_long_term_log());
    assert!(partition.takes_placed_sends());
    let placed = placed_client_request(&partition, 2, 2);
    Box::pin(partition.on_placed_request(placed, None)).await;
    assert_eq!(partition.consensus().sequencer().current_sequence(), 2);
    partition.consensus().advance_commit_max(2);
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.offset.load(Ordering::Acquire), 2);
    assert_eq!(
        segment_shapes(partition.log.segments()),
        [(0, 0, false), (1, 2, true)]
    );
}

#[compio::test]
async fn given_a_long_term_backup_when_batches_of_both_shapes_arrive_should_journal_each() {
    let (_directory, mut partition) = Box::pin(placing_partition()).await;
    let (records, _) = placed_records(1);
    let whole = checksummed_segment_prepare(1, 0, 0, b"abcdefgh");
    let placed = stamped_placed_prepare(&partition, 2, 1, &records[0]);

    Box::pin(partition.apply_replicated_operation(whole))
        .await
        .unwrap();
    Box::pin(partition.apply_replicated_operation(placed))
        .await
        .unwrap();

    assert_eq!(partition.dirty_offset.load(Ordering::Relaxed), 1);
}
