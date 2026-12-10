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

/// The outputs of the merge of [`checkpoint_three_runs`]: streams 1, 0 and
/// 2, one a file. The removal of stream 3 hides nothing, so it is dropped.
const THREE_RUNS_OUTPUTS: usize = 3;

/// The outputs of the merge result that waits in `coordinator`.
fn waiting_outputs(coordinator: &SnapshotCoordinator<TestMux>) -> Vec<StreamSegmentRef> {
    coordinator
        .merge_result
        .borrow()
        .as_ref()
        .expect("no merge result waits")
        .outputs
        .clone()
}

/// The segment files in the directory of `root` that `listed` does not
/// list.
fn unlisted_segment_files(root: &Path, listed: &[StreamSegmentRef]) -> BTreeSet<String> {
    segment_file_names(root)
        .difference(&listed_file_names(listed))
        .cloned()
        .collect()
}

/// Boots a copy of `data_dir` as a crash at this instant leaves it.
/// Returns the state that the boot restored and the segment files that it
/// removed. Fails unless it removed exactly the files that the root on
/// disk does not list.
#[allow(clippy::future_not_send)]
async fn recover_crash_image(data_dir: &Path) -> (Vec<u8>, BTreeSet<String>) {
    let image = crash_image(data_dir);
    let root = image
        .path()
        .join(crate::impls::METADATA_DIR)
        .join(crate::impls::SNAPSHOT_FILE_NAME);
    let (on_disk, _) = IggySnapshot::load(&root).unwrap();
    let before = segment_file_names(&root);
    let recovered = recover_checkpoint(image.path()).await.unwrap();
    let after = segment_file_names(&root);
    assert_eq!(
        after,
        listed_file_names(on_disk.segments()),
        "a boot must keep exactly the files that its root lists"
    );
    (
        state_bytes(&recovered.mux_stm),
        before.difference(&after).cloned().collect(),
    )
}

/// The sleep of a merge after its first input, counted from one.
const FIRST_INPUT_SLEEP: usize = 1;

/// A bus whose clock stands still, so that a merge sleeps after each
/// input. Its sleep number `park_at`, counted from one, sends on `parked`
/// and waits until the test sends on `release`.
struct ParkingBus {
    now: Instant,
    park_at: usize,
    sleeps: Cell<usize>,
    parked: RefCell<Option<oneshot::Sender<()>>>,
    release: RefCell<Option<oneshot::Receiver<()>>>,
}

impl ParkingBus {
    /// The bus, the receiver that ends once it parked, and the sender
    /// that releases it.
    fn new(park_at: usize) -> (Self, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (parked, on_parked) = oneshot::channel();
        let (release, on_release) = oneshot::channel();
        let bus = Self {
            now: Instant::now(),
            park_at,
            sleeps: Cell::new(0),
            parked: RefCell::new(Some(parked)),
            release: RefCell::new(Some(on_release)),
        };
        (bus, on_parked, release)
    }
}

#[allow(clippy::future_not_send)]
impl MessageBus for ParkingBus {
    fn track_background(&self, _handle: JoinHandle<()>) {}
    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
    fn monotonic_now(&self) -> Instant {
        self.now
    }
    async fn sleep(&self, _duration: Duration) {
        self.sleeps.set(self.sleeps.get() + 1);
        if self.sleeps.get() != self.park_at {
            return;
        }
        let parked = self.parked.borrow_mut().take().unwrap();
        let release = self.release.borrow_mut().take().unwrap();
        parked.send(()).unwrap();
        release.await.unwrap();
    }
}

#[compio::test]
async fn given_bytes_in_memory_when_written_one_byte_a_chunk_should_write_the_listed_file() {
    let checkpoint = SegmentedCheckpoint::write().await;
    let segment = checkpoint.segments[0];
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(segment.file_name());

    let written = write_snapshot_file(
        &path,
        checkpoint.payloads[0].as_slice(),
        SnapshotIo::Compio,
        1,
    )
    .await
    .unwrap();

    assert_eq!(
        (written.len, written.checksum),
        (segment.len, segment.checksum)
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        std::fs::read(checkpoint.root_path().with_file_name(segment.file_name())).unwrap(),
        "chunk boundaries must not change a byte"
    );
}

/// The bytes of the segment file of `payload`, and the entry that lists
/// the file under `id`.
#[cfg(feature = "simulator")]
fn sealed_segment(id: u64, payload: &[u8]) -> (Vec<u8>, StreamSegmentRef) {
    let checksum = checkpoint_checksum(payload);
    let file = [payload, &snapshot_trailer(checksum)].concat();
    let segment = StreamSegmentRef {
        id,
        run: id,
        len: file.len() as u64,
        checksum,
    };
    (file, segment)
}

/// The payload of the file of `segment` in the directory of `root`.
#[cfg(feature = "simulator")]
fn listed_payload(root: &Path, segment: &StreamSegmentRef) -> Vec<u8> {
    let file = std::fs::read(root.with_file_name(segment.file_name())).unwrap();
    listed_segment_payload(&file, segment).unwrap().to_vec()
}

/// A sleep number that no sleep has: [`ParkingBus`] counts from one.
#[cfg(feature = "simulator")]
const NO_SLEEP: usize = 0;

#[cfg(feature = "simulator")]
#[compio::test]
async fn given_inputs_of_several_chunks_when_merging_should_write_the_same_outputs_and_yield_after_each_step()
 {
    let inputs = opaque_inputs();
    for keeps_removed in [KEEPS_REMOVED, DROPS_REMOVED] {
        let mut merge = SegmentMerge::new(OPAQUE_FILE_BYTES_MAX, keeps_removed);
        // The same merge without a yield, for the steps of each input.
        let mut stepped = SegmentMerge::new(OPAQUE_FILE_BYTES_MAX, keeps_removed);
        let mut outputs = Vec::new();
        let mut input_yields = Vec::new();
        for (position, payload) in inputs.iter().enumerate().rev() {
            let (file, segment) = sealed_segment(position as u64, payload);
            let (merged, yields) = counting_yields(merge_listed_segment(
                &mut merge,
                &file,
                &segment,
                SnapshotIo::Synchronous,
                OPAQUE_STEP_BYTES,
            ))
            .await;
            merged.unwrap();
            outputs.extend(merge.take_completed());
            let hashed_chunks = payload.len().div_ceil(OPAQUE_STEP_BYTES);
            let steps = add_in_steps(&mut stepped, payload, OPAQUE_STEP_BYTES).unwrap();
            input_yields.push((position, yields, hashed_chunks, steps));
        }
        end_in_steps(&mut merge, OPAQUE_STEP_BYTES);
        outputs.extend(merge.take_completed());

        assert_opaque_outputs(keeps_removed, &outputs, merge.counts());
        for (position, yields, hashed_chunks, steps) in input_yields {
            assert!(
                yields >= hashed_chunks + steps,
                "input {position}: {yields} yields for {hashed_chunks} chunks of the hash \
                 and {steps} steps of the merge"
            );
        }
    }
}

#[cfg(feature = "simulator")]
#[compio::test]
async fn given_a_file_of_removed_streams_when_merging_should_yield_inside_its_index() {
    const REMOVED_STREAMS: usize = 1_000;
    /// The steps of a merge that reads the index in one step and merges
    /// its entries in a second one.
    const STEPS_WITHOUT_A_CUT: usize = 2;
    let payload = removed_streams(REMOVED_STREAMS);
    let (file, segment) = sealed_segment(0, &payload);
    let mut merge = SegmentMerge::new(SEGMENT_BYTES_MAX, KEEPS_REMOVED);

    let (merged, yields) = counting_yields(merge_listed_segment(
        &mut merge,
        &file,
        &segment,
        SnapshotIo::Synchronous,
        OPAQUE_STEP_BYTES,
    ))
    .await;

    merged.unwrap();
    end_in_steps(&mut merge, OPAQUE_STEP_BYTES);
    assert_eq!(merge.take_completed(), std::slice::from_ref(&payload));
    let hashed_chunks = payload.len().div_ceil(OPAQUE_STEP_BYTES);
    let steps = add_in_steps(
        &mut SegmentMerge::new(SEGMENT_BYTES_MAX, KEEPS_REMOVED),
        &payload,
        OPAQUE_STEP_BYTES,
    )
    .unwrap();
    assert!(
        steps > STEPS_WITHOUT_A_CUT,
        "{steps} steps merged an index of {REMOVED_STREAMS} entries"
    );
    assert!(
        yields >= hashed_chunks + steps,
        "{yields} yields for {hashed_chunks} chunks of the hash and {steps} steps of the merge"
    );
}

#[cfg(feature = "simulator")]
#[compio::test]
async fn given_only_removed_streams_when_writing_their_segment_file_should_yield_between_entries_that_add_no_byte()
 {
    const REMOVED_STREAMS: usize = 1_000;
    let payload = removed_streams(REMOVED_STREAMS);
    let (file, segment) = sealed_segment(0, &payload);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(segment.file_name());
    let removed_only = || {
        SegmentEncoder::new(
            (0..REMOVED_STREAMS)
                .map(|stream_id| (stream_id, None))
                .collect(),
            SEGMENT_BYTES_MAX,
        )
    };
    let mut encoder = removed_only();

    let (written, yields) = counting_yields(write_snapshot_file(
        &path,
        &mut encoder,
        SnapshotIo::Synchronous,
        OPAQUE_STEP_BYTES,
    ))
    .await;

    let written = written.unwrap();
    assert!(!encoder.has_file(), "the removed streams took two files");
    assert_eq!(
        (written.len, written.checksum),
        (segment.len, segment.checksum)
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        file,
        "a chunk without a byte must not change the file"
    );
    // A write that cuts on bytes alone yields at most this often: each of
    // its chunks but the last one holds at least the step.
    let chunks_of_bytes = payload.len().div_ceil(OPAQUE_STEP_BYTES);
    assert!(
        yields > chunks_of_bytes,
        "{yields} yields for the {chunks_of_bytes} chunks that the bytes of the file fill: \
         no write yielded while the {REMOVED_STREAMS} entries joined the index"
    );

    // The server writes through compio. A chunk without a byte must not
    // read as a short write there.
    let compio_directory = tempfile::tempdir().unwrap();
    let compio_path = compio_directory.path().join(segment.file_name());
    let written = write_snapshot_file(
        &compio_path,
        &mut removed_only(),
        SnapshotIo::Compio,
        OPAQUE_STEP_BYTES,
    )
    .await
    .unwrap();
    assert_eq!(
        (
            written.len,
            written.checksum,
            std::fs::read(&compio_path).unwrap()
        ),
        (segment.len, segment.checksum, file),
        "a chunk without a byte must not change the file that compio writes"
    );
}

#[cfg(feature = "simulator")]
#[compio::test]
async fn given_listed_files_when_merging_should_yield_inside_each_input_and_write_the_outputs_of_a_merge_in_one_step()
 {
    /// The yields of the merge of one input below a chunk: one chunk of
    /// the hash, a step for its index and a step for its entries.
    const INPUT_YIELDS: usize = 3;
    /// The yield after the end of the open output.
    const END_YIELDS: usize = 1;
    let (directory, mut metadata) = catalog_replica();
    let inputs = checkpoint_three_runs(&metadata).await;
    metadata.coordinator.as_mut().unwrap().use_synchronous_io();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let payloads: Vec<Vec<u8>> = inputs
        .iter()
        .map(|input| listed_payload(&root, input))
        .collect();
    let (bus, _on_parked, _release) = ParkingBus::new(NO_SLEEP);

    let ((), yields) = counting_yields(coordinator.merge_segments(&bus, MERGE_REPLICA)).await;

    let outputs = waiting_outputs(coordinator);
    let written: Vec<Vec<u8>> = outputs
        .iter()
        .map(|output| listed_payload(&root, output))
        .collect();
    let (expected, _) = merged(&payloads, 0, ONE_RECORD_A_FILE, DROPS_REMOVED);
    assert_eq!(
        written, expected,
        "the files of a merge in steps must hold the outputs of a merge in one step"
    );
    // Each output is below a chunk, so its write yields once.
    let write_yields = outputs.len();
    let merge_yields = inputs.len() * INPUT_YIELDS + END_YIELDS;
    assert!(
        yields >= write_yields + merge_yields,
        "{yields} yields: the writes of {write_yields} outputs give {write_yields}, and \
         the merge of {} inputs must give {merge_yields} more",
        inputs.len()
    );

    metadata.coordinator.as_mut().unwrap().io = SnapshotIo::Compio;
    let coordinator = metadata.coordinator.as_ref().unwrap();
    commit_stream(&metadata.mux_stm, THREE_RUNS_OP + 1, "after-the-merge");
    checkpoint_at(&metadata, THREE_RUNS_OP + 1).await.unwrap();
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(listed.get(..outputs.len()), Some(&outputs[..]));
    assert_counts_of_the_listed_files(coordinator);
    assert_eq!(segment_file_names(&root), listed_file_names(&listed));
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(
        state_bytes(&recovered.mux_stm),
        state_bytes(&metadata.mux_stm)
    );
}

#[compio::test]
async fn given_a_merge_that_ended_when_checkpointing_should_list_its_outputs_in_place_of_its_inputs()
 {
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    let inputs = checkpoint_three_runs(&metadata).await;

    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;

    let outputs = waiting_outputs(coordinator);
    assert_eq!(
        coordinator.merge_result.borrow().as_ref().unwrap().inputs,
        inputs
    );
    assert_eq!(
        listed_entries(&root, &outputs),
        [(1, true), (0, true), (2, true)],
        "the newest entry of each stream, and no removed entry under no file"
    );
    assert_eq!(outputs.len(), THREE_RUNS_OUTPUTS);
    assert!(
        outputs.iter().all(|output| output.run == outputs[0].id),
        "the outputs of a merge are one run"
    );
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    let (state, removed) = recover_crash_image(directory.path()).await;
    assert_eq!(state, state_bytes(mux));
    assert_eq!(removed, listed_file_names(&outputs));

    commit_stream(mux, THREE_RUNS_OP + 1, "after-the-merge");
    checkpoint_at(&metadata, THREE_RUNS_OP + 1).await.unwrap();

    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(listed.get(..outputs.len()), Some(&outputs[..]));
    assert_eq!(listed.len(), outputs.len() + 1);
    assert!(coordinator.merge_result.borrow().is_none());
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(&listed),
        "the inputs must go once the root that adopted the merge is durable"
    );
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(mux));
}

#[compio::test]
async fn given_a_merge_above_an_older_file_when_an_input_removed_a_stream_of_that_file_should_keep_the_removal()
 {
    /// Enough that the file of the first checkpoint is more than twice
    /// the size of the two after it.
    const BASE_STREAMS: u64 = 16;
    const BASE_OP: u64 = BASE_STREAMS;
    const REMOVED_STREAM: u32 = 0;
    const CHANGED_STREAM: u32 = 1;
    const ADOPTING_STREAM: u32 = 2;
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    for stream in 0..BASE_STREAMS {
        commit_stream(mux, stream + 1, &format!("base-{stream:02}"));
    }
    checkpoint_at(&metadata, BASE_OP).await.unwrap();
    commit_stream_removal(mux, BASE_OP + 1, REMOVED_STREAM);
    checkpoint_at(&metadata, BASE_OP + 1).await.unwrap();
    // A topic, not a stream: a new stream would take the removed id.
    commit_topic(mux, BASE_OP + 2, CHANGED_STREAM, "topic");
    checkpoint_at(&metadata, BASE_OP + 2).await.unwrap();
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        first_merge_input(&listed),
        Some(1),
        "the base must stay out"
    );

    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;

    let outputs = waiting_outputs(coordinator);
    assert_eq!(
        listed_entries(&root, &outputs),
        [
            (usize::try_from(CHANGED_STREAM).unwrap(), true),
            (usize::try_from(REMOVED_STREAM).unwrap(), false),
        ],
        "above a file that holds the stream, its removal must stay"
    );
    commit_topic(mux, BASE_OP + 3, ADOPTING_STREAM, "topic");
    checkpoint_at(&metadata, BASE_OP + 3).await.unwrap();
    let adopted = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        adopted.get(..=outputs.len()),
        Some(&[&listed[..1], &outputs[..]].concat()[..])
    );
    assert_eq!(segment_file_names(&root), listed_file_names(&adopted));
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(mux));
}

#[compio::test]
async fn given_a_merge_that_left_no_entry_when_a_checkpoint_adopts_it_should_list_no_output_and_keep_the_state()
 {
    const CREATED_OP: u64 = 1;
    const REMOVED_OP: u64 = CREATED_OP + 1;
    const ADOPTING_OP: u64 = REMOVED_OP + 1;
    const REMOVED_STREAM: u32 = 0;
    // `None` changes only a user, so the root that adopts the merge lists
    // no file at all.
    for adopting_stream in [None, Some("after-the-merge")] {
        let (directory, metadata) = catalog_replica();
        let coordinator = metadata.coordinator.as_ref().unwrap();
        let root = coordinator.snapshot_path();
        let mux = &metadata.mux_stm;
        commit_stream(mux, CREATED_OP, "gone");
        checkpoint_at(&metadata, CREATED_OP).await.unwrap();
        commit_stream_removal(mux, REMOVED_OP, REMOVED_STREAM);
        checkpoint_at(&metadata, REMOVED_OP).await.unwrap();
        let inputs = coordinator.checkpoint_segments.borrow().clone();
        assert_eq!(first_merge_input(&inputs), Some(0));

        coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;

        assert_eq!(waiting_outputs(coordinator), []);
        match adopting_stream {
            Some(name) => commit_stream(mux, ADOPTING_OP, name),
            None => commit_user(mux, ADOPTING_OP, "after-the-merge"),
        }
        checkpoint_at(&metadata, ADOPTING_OP).await.unwrap();
        let listed = coordinator.checkpoint_segments.borrow().clone();
        assert_eq!(
            listed.len(),
            usize::from(adopting_stream.is_some()),
            "{adopting_stream:?}"
        );
        assert!(coordinator.merge_result.borrow().is_none());
        assert_eq!(segment_file_names(&root), listed_file_names(&listed));
        assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
        let recovered = recover_checkpoint(directory.path()).await.unwrap();
        assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(mux));
    }
}

#[compio::test]
#[allow(clippy::too_many_lines)]
async fn given_a_running_merge_when_checkpoints_end_should_remove_only_their_own_files_and_the_next_one_should_adopt_it()
 {
    const CHANGED_OP: u64 = THREE_RUNS_OP + 2;
    const ADOPTING_OP: u64 = CHANGED_OP + 1;
    let (directory, replica) = offering_replica();
    let coordinator = replica.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &replica.mux_stm;
    let inputs = checkpoint_three_runs(&replica).await;
    let (bus, on_parked, release) = ParkingBus::new(FIRST_INPUT_SLEEP);

    let checkpoints_beside_the_merge = async {
        on_parked.await.unwrap();
        let written = unlisted_segment_files(&root, &inputs);
        assert!(!written.is_empty(), "the merge parks after an output");
        assert_eq!(
            *coordinator.leftover_segments.borrow(),
            BTreeSet::new(),
            "an output of a running merge must be no leftover"
        );
        let (state, removed) = recover_crash_image(directory.path()).await;
        assert_eq!(state, state_bytes(mux));
        assert_eq!(removed, written);

        commit_topic(mux, THREE_RUNS_OP + 1, 0, "more");
        commit_stream_removal(mux, CHANGED_OP, 2);
        STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
            boundary: CheckpointBoundary::Written,
            files_before: 0,
        }));
        checkpoint_at(&replica, CHANGED_OP).await.unwrap_err();
        assert_eq!(
            unlisted_segment_files(&root, &inputs),
            written,
            "a failed checkpoint removes its own file and no output"
        );
        checkpoint_at(&replica, CHANGED_OP).await.unwrap();
        let listed = coordinator.checkpoint_segments.borrow().clone();
        assert_eq!(listed.get(..inputs.len()), Some(&inputs[..]));
        assert_eq!(unlisted_segment_files(&root, &listed), written);
        release.send(()).unwrap();
        written
    };
    let ((), written) = futures::join!(
        coordinator.merge_segments(&bus, MERGE_REPLICA),
        checkpoints_beside_the_merge
    );

    let outputs = waiting_outputs(coordinator);
    assert_eq!(outputs.len(), THREE_RUNS_OUTPUTS);
    assert!(listed_file_names(&outputs).is_superset(&written));
    commit_stream(mux, ADOPTING_OP, "after-the-merge");
    checkpoint_at(&replica, ADOPTING_OP).await.unwrap();

    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        listed.get(..outputs.len()),
        Some(&outputs[..]),
        "the outputs take the place of the inputs, under the newer files"
    );
    assert!(
        listed[outputs.len()..]
            .iter()
            .all(|file| !inputs.contains(file))
    );
    assert_eq!(segment_file_names(&root), listed_file_names(&listed));
    let state = state_bytes(mux);
    assert_eq!(loaded_state_bytes(&root), state);
    let (recovered, removed) = recover_crash_image(directory.path()).await;
    assert_eq!(recovered, state);
    assert_eq!(removed, BTreeSet::new());

    replica
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(ADOPTING_OP, ADOPTING_OP);
    let offer = replica.state_transfer_offer().await.unwrap();
    assert_eq!(offer.len(), FIRST_SEGMENT_ARTIFACT + listed.len());
    let receiver_directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(receiver_directory.path(), true).await;
    install_offer(&receiver, &offer).await.unwrap();
    assert_eq!(
        state_bytes(&receiver.mux_stm),
        state,
        "a receiver of the list with the outputs holds another state"
    );
}

#[compio::test]
async fn given_a_waiting_merge_when_the_root_that_adopts_it_fails_after_its_rename_should_keep_every_file_and_adopt_it_at_the_next_root()
 {
    const FAILED_OP: u64 = THREE_RUNS_OP + 1;
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    let inputs = checkpoint_three_runs(&metadata).await;
    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
    let outputs = waiting_outputs(coordinator);
    commit_stream(mux, FAILED_OP, "renamed");

    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Renamed));
    checkpoint_at(&metadata, FAILED_OP).await.unwrap_err();

    assert!(coordinator.root_on_disk_unknown.get());
    assert_eq!(
        waiting_outputs(coordinator),
        outputs,
        "a root write that failed must keep the result"
    );
    let (on_disk, _) = IggySnapshot::load(&root).unwrap();
    assert_eq!(on_disk.segments()[..outputs.len()], outputs);
    assert!(
        segment_file_names(&root).is_superset(&listed_file_names(&inputs)),
        "an input went while the root on disk is unknown"
    );
    let (state, removed) = recover_crash_image(directory.path()).await;
    assert_eq!(state, state_bytes(mux));
    assert_eq!(removed, listed_file_names(&inputs));

    commit_stream(mux, FAILED_OP + 1, "after-the-failure");
    checkpoint_at(&metadata, FAILED_OP + 1).await.unwrap();

    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(listed.get(..outputs.len()), Some(&outputs[..]));
    assert!(coordinator.merge_result.borrow().is_none());
    assert_eq!(segment_file_names(&root), listed_file_names(&listed));
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
}

#[compio::test]
async fn given_a_waiting_merge_when_the_checkpoint_that_adopts_it_fails_ahead_of_a_root_rename_should_remove_its_outputs_and_keep_its_inputs_listed()
 {
    const FAILED_OP: u64 = THREE_RUNS_OP + 1;
    for segment_write_fails in [true, false] {
        let (directory, metadata) = catalog_replica();
        let coordinator = metadata.coordinator.as_ref().unwrap();
        let root = coordinator.snapshot_path();
        let mux = &metadata.mux_stm;
        let inputs = checkpoint_three_runs(&metadata).await;
        coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
        assert_eq!(waiting_outputs(coordinator).len(), THREE_RUNS_OUTPUTS);
        commit_stream(mux, FAILED_OP, "failed");
        // The create of the temporary file of the root refuses a directory.
        let blocker = temporary_path(&root);
        if segment_write_fails {
            // After the merge: the write of a merge output would take the stop.
            STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
                boundary: CheckpointBoundary::Written,
                files_before: 0,
            }));
        } else {
            std::fs::create_dir(&blocker).unwrap();
        }

        let failed = checkpoint_at(&metadata, FAILED_OP).await;

        if !segment_write_fails {
            std::fs::remove_dir(&blocker).unwrap();
        }
        assert!(failed.is_err(), "{segment_write_fails}: {failed:?}");
        assert!(
            STOP_SEGMENT_WRITE_AFTER.get().is_none(),
            "the segment write must reach its boundary"
        );
        assert!(
            !coordinator.root_on_disk_unknown.get(),
            "{segment_write_fails}: no root was renamed"
        );
        assert!(
            coordinator.merge_result.borrow().is_none(),
            "{segment_write_fails}: a failed checkpoint must void the merge that it adopted"
        );
        assert_eq!(*coordinator.checkpoint_segments.borrow(), inputs);
        assert_eq!(
            segment_file_names(&root),
            listed_file_names(&inputs),
            "{segment_write_fails}: the outputs and the files of the failed checkpoint must go"
        );
        assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
        let (on_disk, _) = IggySnapshot::load(&root).unwrap();
        assert_eq!(on_disk.segments(), inputs);

        checkpoint_at(&metadata, FAILED_OP).await.unwrap();

        let listed = coordinator.checkpoint_segments.borrow().clone();
        assert_eq!(listed.get(..inputs.len()), Some(&inputs[..]));
        assert_eq!(segment_file_names(&root), listed_file_names(&listed));
        assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
        let recovered = recover_checkpoint(directory.path()).await.unwrap();
        assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(mux));
    }
}

#[compio::test]
async fn given_a_merge_whose_second_output_fails_when_the_next_checkpoint_ends_should_remove_every_output()
 {
    const OUTPUTS_BEFORE_THE_FAILURE: usize = 1;
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let inputs = checkpoint_three_runs(&metadata).await;
    let damaged = DAMAGED_MERGE_INPUTS.get();
    STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
        boundary: CheckpointBoundary::Written,
        files_before: OUTPUTS_BEFORE_THE_FAILURE,
    }));

    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;

    assert!(coordinator.merge_result.borrow().is_none());
    assert!(!coordinator.merge_running.get());
    assert_eq!(DAMAGED_MERGE_INPUTS.get(), damaged, "an output is no input");
    let written = unlisted_segment_files(&root, &inputs);
    assert_eq!(
        written.len(),
        OUTPUTS_BEFORE_THE_FAILURE + 1,
        "the outputs before the failure, and the temporary file of the failed one"
    );
    assert_eq!(coordinator.leftover_segments.borrow().len(), written.len());
    commit_stream(&metadata.mux_stm, THREE_RUNS_OP + 1, "after-the-failure");
    checkpoint_at(&metadata, THREE_RUNS_OP + 1).await.unwrap();

    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(listed.get(..inputs.len()), Some(&inputs[..]));
    assert_eq!(segment_file_names(&root), listed_file_names(&listed));
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
}

#[compio::test]
async fn given_a_merge_whose_future_is_dropped_when_a_merge_and_a_checkpoint_follow_should_remove_its_outputs()
 {
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let inputs = checkpoint_three_runs(&metadata).await;
    let (bus, on_parked, _release) = ParkingBus::new(FIRST_INPUT_SLEEP);
    let merge = Box::pin(coordinator.merge_segments(&bus, MERGE_REPLICA));
    let futures::future::Either::Right((parked, merge)) =
        futures::future::select(merge, on_parked).await
    else {
        panic!("the merge ended without parking");
    };
    parked.unwrap();

    drop(merge);

    assert!(!coordinator.merge_running.get());
    let dropped = unlisted_segment_files(&root, &inputs);
    assert!(!dropped.is_empty());
    let leftover: BTreeSet<String> = coordinator
        .leftover_segments
        .borrow()
        .iter()
        .map(|&id| segment_file_name(id))
        .collect();
    assert_eq!(leftover, dropped);
    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
    let outputs = waiting_outputs(coordinator);
    commit_stream(&metadata.mux_stm, THREE_RUNS_OP + 1, "after-the-drop");
    checkpoint_at(&metadata, THREE_RUNS_OP + 1).await.unwrap();

    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(listed.get(..outputs.len()), Some(&outputs[..]));
    assert_eq!(segment_file_names(&root), listed_file_names(&listed));
    assert_eq!(loaded_state_bytes(&root), state_bytes(&metadata.mux_stm));
}

/// When an install of a replica meets its merge.
#[derive(Debug, Clone, Copy)]
enum InstallAfter {
    /// The merge read its first input.
    FirstRead,
    /// The merge read every input and writes the rest of its outputs.
    LastRead,
    /// The merge ended, and its result waits.
    MergeEnd,
}

#[compio::test]
async fn given_an_install_during_a_merge_or_after_it_when_the_next_checkpoint_ends_should_hold_the_installed_state_and_no_output()
 {
    let checkpoint = SegmentedCheckpoint::write().await;
    let offer = segmented_source(&checkpoint)
        .state_transfer_offer()
        .await
        .unwrap();
    for moment in [
        InstallAfter::FirstRead,
        InstallAfter::LastRead,
        InstallAfter::MergeEnd,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let receiver = transfer_receiver(directory.path(), true).await;
        let coordinator = receiver.coordinator.as_ref().unwrap();
        let root = coordinator.snapshot_path();
        let inputs = checkpoint_three_runs(&receiver).await;
        let damaged = DAMAGED_MERGE_INPUTS.get();
        let park_at = match moment {
            InstallAfter::FirstRead => Some(FIRST_INPUT_SLEEP),
            InstallAfter::LastRead => Some(inputs.len()),
            InstallAfter::MergeEnd => None,
        };

        if let Some(park_at) = park_at {
            let (bus, on_parked, release) = ParkingBus::new(park_at);
            futures::join!(coordinator.merge_segments(&bus, MERGE_REPLICA), async {
                on_parked.await.unwrap();
                install_offer(&receiver, &offer).await.unwrap();
                release.send(()).unwrap();
            });
        } else {
            coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
            install_offer(&receiver, &offer).await.unwrap();
        }

        let state = state_bytes(&checkpoint.restored());
        assert_eq!(state_bytes(&receiver.mux_stm), state, "{moment:?}");
        assert_eq!(
            DAMAGED_MERGE_INPUTS.get(),
            damaged,
            "{moment:?}: an input that an install removed is no damage"
        );
        assert_eq!(
            coordinator.merge_result.borrow().is_some(),
            !matches!(moment, InstallAfter::FirstRead),
            "{moment:?}: a merge whose next input left the list ends without a result"
        );
        commit_stream(
            &receiver.mux_stm,
            SEGMENTED_CHECKPOINT_OP + 1,
            "after-the-install",
        );
        checkpoint_at(&receiver, SEGMENTED_CHECKPOINT_OP + 1)
            .await
            .unwrap();
        let listed = coordinator.checkpoint_segments.borrow().clone();
        assert!(coordinator.merge_result.borrow().is_none(), "{moment:?}");
        assert!(
            listed.iter().all(|file| !inputs.contains(file)),
            "{moment:?}"
        );
        assert_eq!(
            segment_file_names(&root),
            listed_file_names(&listed),
            "{moment:?}: an output outlived the next root"
        );
        assert_eq!(loaded_state_bytes(&root), state_bytes(&receiver.mux_stm));
    }
}

#[compio::test]
async fn given_a_damaged_listed_input_when_merging_should_log_one_error_a_try_and_leave_no_output_after_the_next_checkpoint()
 {
    const TRIES: u64 = 2;
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let inputs = checkpoint_three_runs(&metadata).await;
    break_listed_file(&root, &inputs[0], ListedFileFault::Damaged);
    let errors = DAMAGED_MERGE_INPUTS.get();

    for try_number in 1..=TRIES {
        coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;

        assert_eq!(DAMAGED_MERGE_INPUTS.get(), errors + try_number);
        assert!(coordinator.merge_result.borrow().is_none());
        assert!(!coordinator.merge_running.get());
    }

    let written = unlisted_segment_files(&root, &inputs);
    assert_eq!(
        written.len(),
        usize::try_from(TRIES).unwrap() * THREE_RUNS_OUTPUTS,
        "each try wrote every output ahead of the oldest input"
    );
    // The check after each root loads every listed file, so this root
    // lists no input: the oldest one is still damaged.
    commit_stream(&metadata.mux_stm, THREE_RUNS_OP + 1, "after-the-damage");
    checkpoint_at(&metadata, THREE_RUNS_OP + 1).await.unwrap();
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert!(listed.iter().all(|file| !inputs.contains(file)));
    assert_eq!(segment_file_names(&root), listed_file_names(&listed));
}

/// The hash of an input yields ahead of its end, so an install can
/// replace the list after the read of a damaged file and ahead of the
/// failure. The file is then damage of no list.
#[cfg(feature = "simulator")]
#[compio::test]
async fn given_a_damaged_input_that_leaves_the_list_at_a_yield_of_its_merge_when_merging_should_record_no_damage()
 {
    let (_directory, mut metadata) = catalog_replica();
    let inputs = checkpoint_three_runs(&metadata).await;
    metadata.coordinator.as_mut().unwrap().use_synchronous_io();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let newest = inputs.last().unwrap();
    break_listed_file(
        &coordinator.snapshot_path(),
        newest,
        ListedFileFault::Damaged,
    );
    let errors = DAMAGED_MERGE_INPUTS.get();

    let mut merge = Box::pin(coordinator.merge_segments(&NoopBus, MERGE_REPLICA));
    // A synchronous read never suspends, so the first `Pending` is a
    // yield inside the newest input, the first one that a merge reads.
    assert!(
        futures::poll!(&mut merge).is_pending(),
        "the merge must yield inside its first input"
    );
    // As an install replaces the list.
    coordinator.checkpoint_segments.borrow_mut().clear();
    while futures::poll!(&mut merge).is_pending() {}

    assert_eq!(
        DAMAGED_MERGE_INPUTS.get(),
        errors,
        "an input that left the list is no damage"
    );
    assert!(!coordinator.listed_segment_unreadable.get());
    assert!(coordinator.merge_result.borrow().is_none());
    assert!(!coordinator.merge_running.get());
}

/// Breaks the only file of a stream with `fault`. A checkpoint then lists
/// the file again, a merge reads it, and the checkpoint after the merge
/// must write a root that loads to the state in memory.
#[allow(clippy::future_not_send)]
async fn checkpoint_after_a_merge_read(fault: ListedFileFault) {
    const UNAWARE_OP: u64 = THREE_RUNS_OP + 1;
    const REPAIR_OP: u64 = UNAWARE_OP + 1;
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    // The check after each root loads every listed file, and the root at
    // `UNAWARE_OP` lists the broken one: no reader met it by then.
    coordinator.verify_checkpoints.set(false);
    let inputs = checkpoint_three_runs(&metadata).await;
    break_listed_file(&root, &inputs[ONLY_FILE_OF_ITS_STREAM], fault);
    commit_topic(mux, UNAWARE_OP, 0, "second-topic");
    checkpoint_at(&metadata, UNAWARE_OP).await.unwrap();
    let unaware = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        first_merge_input(&unaware),
        Some(0),
        "the merge must read the broken file"
    );

    merge_into_a_broken_input(coordinator).await;
    commit_stream(mux, REPAIR_OP, "after-the-merge");
    checkpoint_at(&metadata, REPAIR_OP).await.unwrap();

    let repaired = coordinator.checkpoint_segments.borrow().clone();
    assert_root_loads_the_state(&root, mux, &repaired);
    assert!(
        repaired.iter().all(|file| !unaware.contains(file)),
        "the root lists a file of the list that held the broken one"
    );
    let (recovered, removed) = recover_crash_image(directory.path()).await;
    assert_eq!(recovered, state_bytes(mux));
    assert_eq!(removed, BTreeSet::new());

    commit_stream(mux, REPAIR_OP + 1, "after-the-repair");
    checkpoint_at(&metadata, REPAIR_OP + 1).await.unwrap();
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        listed.get(..repaired.len()),
        Some(&repaired[..]),
        "a checkpoint on a list that reads must write only its changes"
    );
    assert_root_loads_the_state(&root, mux, &listed);
}

#[compio::test]
async fn given_a_damaged_listed_segment_file_when_a_merge_reads_it_should_write_every_stream_at_the_next_checkpoint()
 {
    Box::pin(checkpoint_after_a_merge_read(ListedFileFault::Damaged)).await;
}

#[compio::test]
async fn given_a_removed_listed_segment_file_when_a_merge_reads_it_should_write_every_stream_at_the_next_checkpoint()
 {
    Box::pin(checkpoint_after_a_merge_read(ListedFileFault::Removed)).await;
}

/// A merge runs beside the checkpoints, so it can find the file between a
/// capture and its write. That capture holds only changes. They complete
/// the old list and no other.
#[compio::test]
async fn given_a_listed_file_that_a_merge_finds_damaged_after_a_capture_when_the_capture_is_written_should_keep_the_old_list_and_write_every_stream_at_the_next_checkpoint()
 {
    const CAPTURED_OP: u64 = THREE_RUNS_OP + 1;
    const REPAIR_OP: u64 = CAPTURED_OP + 1;
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    // The check after each root loads every listed file, and the root at
    // `CAPTURED_OP` lists the damaged one.
    coordinator.verify_checkpoints.set(false);
    let inputs = checkpoint_three_runs(&metadata).await;
    commit_stream(mux, CAPTURED_OP, "captured");
    let changes = capture_at(&metadata, CAPTURED_OP);
    break_listed_file(
        &root,
        &inputs[ONLY_FILE_OF_ITS_STREAM],
        ListedFileFault::Damaged,
    );
    merge_into_a_broken_input(coordinator).await;

    coordinator.persist_capture(changes, false).await.unwrap();

    let written = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        written.get(..inputs.len()),
        Some(&inputs[..]),
        "a capture of changes was written on another list than the one it completes"
    );
    commit_stream(mux, REPAIR_OP, "after-the-write");
    checkpoint_at(&metadata, REPAIR_OP).await.unwrap();
    let repaired = coordinator.checkpoint_segments.borrow().clone();
    assert_root_loads_the_state(&root, mux, &repaired);
    assert!(repaired.iter().all(|file| !written.contains(file)));
}

#[compio::test]
async fn given_a_damaged_listed_segment_file_when_the_root_after_its_read_fails_after_its_rename_should_write_every_stream_again_at_the_next_checkpoint()
 {
    const FAILED_OP: u64 = THREE_RUNS_OP + 1;
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    let inputs = checkpoint_three_runs(&metadata).await;
    break_listed_file(
        &root,
        &inputs[ONLY_FILE_OF_ITS_STREAM],
        ListedFileFault::Damaged,
    );
    merge_into_a_broken_input(coordinator).await;
    commit_stream(mux, FAILED_OP, "renamed");

    STOP_CHECKPOINT_AFTER.set(Some(CheckpointBoundary::Renamed));
    checkpoint_at(&metadata, FAILED_OP).await.unwrap_err();

    assert_eq!(
        *coordinator.checkpoint_segments.borrow(),
        inputs,
        "a root write that failed moved the list"
    );
    let (on_disk, _) = recover_crash_image(directory.path()).await;
    assert_eq!(
        on_disk,
        state_bytes(mux),
        "the root on disk must hold every stream"
    );
    commit_stream(mux, FAILED_OP + 1, "after-the-failure");
    checkpoint_at(&metadata, FAILED_OP + 1).await.unwrap();

    let repaired = coordinator.checkpoint_segments.borrow().clone();
    assert_root_loads_the_state(&root, mux, &repaired);
    assert!(repaired.iter().all(|file| !inputs.contains(file)));
}

#[compio::test]
async fn given_a_damaged_listed_segment_file_when_an_offer_reads_it_should_refuse_and_offer_every_stream_after_the_next_checkpoint()
 {
    const REPAIR_OP: u64 = THREE_RUNS_OP + 1;
    let (_directory, replica) = offering_replica();
    let coordinator = replica.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &replica.mux_stm;
    let inputs = checkpoint_three_runs(&replica).await;
    commit_stream(mux, REPAIR_OP, "after-the-runs");
    replica
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(REPAIR_OP, REPAIR_OP);
    break_listed_file(
        &root,
        &inputs[ONLY_FILE_OF_ITS_STREAM],
        ListedFileFault::Damaged,
    );

    let refused = replica.state_transfer_offer().await;

    assert!(
        matches!(
            &refused,
            Err(StateTransferUnavailable::SnapshotUnreadable(
                SnapshotError::ChecksumMismatch { .. }
            ))
        ),
        "{:?}",
        refused.err()
    );
    checkpoint_at(&replica, REPAIR_OP).await.unwrap();
    let repaired = coordinator.checkpoint_segments.borrow().clone();
    assert_root_loads_the_state(&root, mux, &repaired);
    let offer = replica.state_transfer_offer().await.unwrap();
    assert_eq!(offer.len(), FIRST_SEGMENT_ARTIFACT + repaired.len());
    let receiver_directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(receiver_directory.path(), true).await;
    install_offer(&receiver, &offer).await.unwrap();
    assert_eq!(
        state_bytes(&receiver.mux_stm),
        state_bytes(mux),
        "a receiver of the offer holds another state"
    );
}

/// A list that holds the inputs of a waiting merge where no checkpoint or
/// install puts them. The tests set it by hand.
#[derive(Debug, Clone, Copy)]
enum MovedInputs {
    /// Under an older file, while the merge dropped the removed entries.
    UnderAnOlderFile,
    /// With another file between two of them.
    Apart,
    /// In another order.
    OutOfOrder,
}

#[compio::test]
async fn given_a_list_in_which_the_inputs_of_a_waiting_merge_moved_when_checkpointing_should_void_the_merge()
 {
    /// The position in the inputs of the file of stream 3, which a newer
    /// input removes.
    const REMOVED_STREAM_FILE: usize = 3;
    for moved in [
        MovedInputs::UnderAnOlderFile,
        MovedInputs::Apart,
        MovedInputs::OutOfOrder,
    ] {
        let (_directory, metadata) = catalog_replica();
        let coordinator = metadata.coordinator.as_ref().unwrap();
        let root = coordinator.snapshot_path();
        let mux = &metadata.mux_stm;
        let inputs = checkpoint_three_runs(&metadata).await;
        coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
        // Under the outputs, which hold no removed entry, the copy brings
        // stream 3 back.
        let removed_stream = inputs[REMOVED_STREAM_FILE];
        let file = std::fs::read(root.with_file_name(removed_stream.file_name())).unwrap();
        let copy = coordinator
            .write_segment(
                None,
                listed_segment_payload(&file, &removed_stream).unwrap(),
                &coordinator.leftover_segments,
            )
            .await
            .unwrap();
        let moved_list = match moved {
            MovedInputs::UnderAnOlderFile => [&[copy][..], &inputs].concat(),
            MovedInputs::Apart => {
                let (catalog, newer) = inputs.split_at(REMOVED_STREAM_FILE + 1);
                [catalog, &[copy], newer].concat()
            }
            MovedInputs::OutOfOrder => {
                let mut list = inputs.clone();
                list.swap(inputs.len() - 1, inputs.len() - 2);
                list
            }
        };
        let (op, checksum) = coordinator.last_checkpoint();
        coordinator.set_last_checkpoint(
            op,
            checksum,
            SNAPSHOT_FORMAT_VERSION,
            moved_list.clone(),
            coordinator.checkpoint_counts.get(),
        );

        // No new stream: it would take id 3 and hide the copy.
        commit_user(mux, THREE_RUNS_OP + 1, "after-the-move");
        checkpoint_at(&metadata, THREE_RUNS_OP + 1).await.unwrap();

        let listed = coordinator.checkpoint_segments.borrow().clone();
        assert_eq!(
            listed.get(..moved_list.len()),
            Some(&moved_list[..]),
            "{moved:?}"
        );
        assert!(coordinator.merge_result.borrow().is_none(), "{moved:?}");
        assert_eq!(
            segment_file_names(&root),
            listed_file_names(&listed),
            "{moved:?}: an output of the void merge stayed"
        );
        assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
    }
}

#[compio::test]
async fn given_a_running_or_a_waiting_merge_when_another_merge_starts_should_write_nothing() {
    let (_directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    checkpoint_three_runs(&metadata).await;
    let (bus, on_parked, release) = ParkingBus::new(FIRST_INPUT_SLEEP);

    futures::join!(coordinator.merge_segments(&bus, MERGE_REPLICA), async {
        on_parked.await.unwrap();
        let next_id = coordinator.next_segment_id.get();
        coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
        assert_eq!(
            coordinator.next_segment_id.get(),
            next_id,
            "a merge ran beside a running one"
        );
        release.send(()).unwrap();
    });
    let outputs = waiting_outputs(coordinator);
    let files = segment_file_names(&root);
    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;

    assert_eq!(waiting_outputs(coordinator), outputs);
    assert_eq!(
        segment_file_names(&root),
        files,
        "a merge ran beside a waiting result"
    );
}

/// The bytes of one segment file that holds every stream of `mux`.
fn live_stream_bytes(mux: &TestMux, op: u64) -> u64 {
    let every_stream = MetadataCapture::create(mux, op, 1, None).unwrap().changes;
    let [file] =
        <[Vec<u8>; 1]>::try_from(encode_files(every_stream, u64::MAX, usize::MAX)).unwrap();
    (file.len() + SNAPSHOT_TRAILER_LEN) as u64
}

/// The size of each run of `listed`, oldest first.
fn run_bytes(listed: &[StreamSegmentRef]) -> Vec<u64> {
    listed
        .chunk_by(|older, newer| older.run == newer.run)
        .map(|run| run.iter().map(|segment| segment.len).sum())
        .collect()
}

/// Fails unless `coordinator` holds the counts that a load of its root
/// folds from the listed files.
fn assert_counts_of_the_listed_files(coordinator: &SnapshotCoordinator<TestMux>) {
    let (loaded, _) = IggySnapshot::load(&coordinator.snapshot_path()).unwrap();
    assert_eq!(coordinator.checkpoint_counts.get(), loaded.segment_counts());
}

/// The listed bytes over the bytes of one file of every live stream.
const LISTED_TO_LIVE_MAX: u64 = 3;

/// Checkpoints `metadata` at `op`, fails unless its list is bounded, then
/// merges.
///
/// A merge stops at a run more than twice the size of the runs it reads,
/// and its outputs are no larger than its inputs. So each run but the two
/// newest is more than twice the next one, and the oldest run is more than
/// `2^(runs - 2)` times the smallest one.
#[allow(clippy::future_not_send)]
async fn checkpoint_and_merge(metadata: &SegmentedMetadata, op: u64) {
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    checkpoint_at(metadata, op).await.unwrap();
    assert_counts_of_the_listed_files(coordinator);
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(segment_file_names(&root), listed_file_names(&listed));
    let runs = run_bytes(&listed);
    let listed_bytes: u64 = runs.iter().sum();
    if let Some(&smallest) = runs.iter().min()
        && let Some(older_than_two) = runs.len().checked_sub(2)
    {
        assert!(
            u32::try_from(older_than_two).unwrap() <= (listed_bytes / smallest).ilog2(),
            "op {op}: the runs {runs:?} are not geometric"
        );
    }
    let live = live_stream_bytes(&metadata.mux_stm, op);
    assert!(
        listed_bytes <= LISTED_TO_LIVE_MAX * live,
        "op {op}: {listed_bytes} listed bytes for {live} live ones"
    );
    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
    if let Some(result) = coordinator.merge_result.borrow().as_ref() {
        let bytes = |files: &[StreamSegmentRef]| files.iter().map(|file| file.len).sum::<u64>();
        assert!(bytes(&result.outputs) <= bytes(&result.inputs), "op {op}");
    }
}

#[compio::test]
async fn given_streams_created_then_removed_and_created_again_when_a_merge_follows_each_checkpoint_should_bound_the_runs_and_the_files()
 {
    const STREAMS: u32 = 128;
    const RECREATE_STEPS: u32 = 2 * STREAMS;
    let (_directory, metadata) = catalog_replica();
    let mux = &metadata.mux_stm;
    let name = |stream: u32| format!("stream-{stream:03}");
    let mut op = 0;
    for stream in 0..STREAMS {
        op += 1;
        commit_stream(mux, op, &name(stream));
        checkpoint_and_merge(&metadata, op).await;
    }
    let runs = run_bytes(
        &metadata
            .coordinator
            .as_ref()
            .unwrap()
            .checkpoint_segments
            .borrow(),
    );
    assert!(
        runs.len() <= usize::try_from(STREAMS.ilog2()).unwrap() + 2,
        "{STREAMS} checkpoints of one stream each left the runs {runs:?}"
    );

    for step in 0..RECREATE_STEPS {
        let stream = (step / 2) % STREAMS;
        op += 1;
        if step % 2 == 0 {
            commit_stream_removal(mux, op, stream);
        } else {
            commit_stream(mux, op, &name(stream));
        }
        checkpoint_and_merge(&metadata, op).await;
    }
}

/// Commits `streams` streams under ids from 0 at ops from 1, a checkpoint,
/// the removal of the first `removed` of them, and a second checkpoint.
/// Returns the op of that checkpoint and its list. The run of the
/// removals is so small that the size rule leaves the first run out.
#[allow(clippy::future_not_send)]
async fn checkpoint_streams_then_their_removal<C, J, S>(
    metadata: &IggyMetadata<C, J, S, TestMux>,
    streams: u32,
    removed: u32,
) -> (u64, Vec<StreamSegmentRef>) {
    let mux = &metadata.mux_stm;
    let mut op = 0;
    for stream in 0..streams {
        op += 1;
        commit_stream(mux, op, &format!("stream-{stream:04}"));
    }
    checkpoint_at(metadata, op).await.unwrap();
    for stream in 0..removed {
        op += 1;
        commit_stream_removal(mux, op, stream);
    }
    checkpoint_at(metadata, op).await.unwrap();
    let listed = metadata
        .coordinator
        .as_ref()
        .unwrap()
        .checkpoint_segments
        .borrow()
        .clone();
    assert_eq!(
        first_merge_input(&listed),
        None,
        "the size rule alone must leave the oldest run out"
    );
    (op, listed)
}

/// The inputs of the merge result that waits in `coordinator`.
fn waiting_inputs(coordinator: &SnapshotCoordinator<TestMux>) -> Option<Vec<StreamSegmentRef>> {
    coordinator
        .merge_result
        .borrow()
        .as_ref()
        .map(|result| result.inputs.clone())
}

#[compio::test]
async fn given_most_streams_of_the_oldest_run_removed_when_merges_follow_the_checkpoints_should_drop_that_run_and_bound_the_listed_entries()
 {
    const STREAMS: u32 = 1_000;
    const LIVE_STREAMS: u32 = 10;
    const REMOVED_STREAMS: u32 = STREAMS - LIVE_STREAMS;
    /// The checkpoints after the removal, each after a merge.
    const LATER_CHECKPOINTS: u64 = 3;
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    let (mut op, removal_list) =
        checkpoint_streams_then_their_removal(&metadata, STREAMS, REMOVED_STREAMS).await;
    let oldest_run = removal_list[0];

    for _ in 0..LATER_CHECKPOINTS {
        coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
        op += 1;
        // A topic, not a stream: a new stream would take a removed id.
        commit_topic(mux, op, REMOVED_STREAMS, &format!("topic-{op}"));
        checkpoint_at(&metadata, op).await.unwrap();
        assert_counts_of_the_listed_files(coordinator);
    }

    let listed = coordinator.checkpoint_segments.borrow().clone();
    let entries = listed_entries(&root, &listed).len();
    assert!(
        entries <= FULL_MERGE_ENTRY_RATIO * usize::try_from(LIVE_STREAMS).unwrap(),
        "{entries} entries are listed for {LIVE_STREAMS} live streams"
    );
    assert!(!listed.contains(&oldest_run));
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(&listed),
        "the files of the dropped runs must go"
    );
    let (loaded, _) = IggySnapshot::load(&root).unwrap();
    let loaded_streams: Vec<usize> = loaded
        .snapshot()
        .streams
        .as_ref()
        .unwrap()
        .items
        .iter()
        .map(|(stream_id, _)| *stream_id)
        .collect();
    assert_eq!(
        loaded_streams,
        (REMOVED_STREAMS..STREAMS)
            .map(|stream| usize::try_from(stream).unwrap())
            .collect::<Vec<_>>()
    );
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(mux));
}

#[compio::test]
async fn given_every_stream_removed_when_a_merge_follows_the_checkpoint_should_list_no_file_and_load_no_stream()
 {
    const STREAMS: u32 = 256;
    let (directory, metadata) = catalog_replica();
    let coordinator = metadata.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let mux = &metadata.mux_stm;
    let (removal_op, _) = checkpoint_streams_then_their_removal(&metadata, STREAMS, STREAMS).await;

    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
    // A user, not a stream: the root that adopts the merge writes no file.
    commit_user(mux, removal_op + 1, "after-the-merge");
    checkpoint_at(&metadata, removal_op + 1).await.unwrap();

    assert_eq!(
        *coordinator.checkpoint_segments.borrow(),
        [],
        "every listed entry was dead"
    );
    assert_counts_of_the_listed_files(coordinator);
    assert_eq!(segment_file_names(&root), BTreeSet::new());
    let (loaded, _) = IggySnapshot::load(&root).unwrap();
    assert!(loaded.snapshot().streams.as_ref().unwrap().items.is_empty());
    assert_eq!(loaded_state_bytes(&root), state_bytes(mux));
    let recovered = recover_checkpoint(directory.path()).await.unwrap();
    assert_eq!(state_bytes(&recovered.mux_stm), state_bytes(mux));
}

#[compio::test]
async fn given_a_list_of_mostly_dead_entries_when_a_boot_or_an_install_takes_it_over_should_merge_every_file()
 {
    const STREAMS: u32 = 64;
    const REMOVED_STREAMS: u32 = 60;
    let (source_directory, source) = offering_replica();
    let (checkpoint_op, listed) =
        checkpoint_streams_then_their_removal(&source, STREAMS, REMOVED_STREAMS).await;
    source
        .consensus
        .as_ref()
        .unwrap()
        .restore_commit_state(checkpoint_op, checkpoint_op);

    let image = crash_image(source_directory.path());
    let booted = boot(image.path()).await;
    let coordinator = booted.coordinator.as_ref().unwrap();
    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
    assert_eq!(
        waiting_inputs(coordinator),
        Some(listed),
        "a boot must count the entries of the files that it folds"
    );

    let offer = source.state_transfer_offer().await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    let receiver = transfer_receiver(directory.path(), true).await;
    install_offer(&receiver, &offer).await.unwrap();
    let coordinator = receiver.coordinator.as_ref().unwrap();
    let installed = coordinator.checkpoint_segments.borrow().clone();
    assert_counts_of_the_listed_files(coordinator);
    coordinator.merge_segments(&NoopBus, MERGE_REPLICA).await;
    assert_eq!(
        waiting_inputs(coordinator),
        Some(installed),
        "an install must count the entries of the payloads that it folds"
    );
}

#[compio::test]
async fn given_checkpoint_jobs_when_each_ends_should_merge_after_it_and_the_next_job_should_adopt_the_merge()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    commit_on_primary(&md, 1..=JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);
    assert!(coordinator.merge_result.borrow().is_none(), "one run");

    commit_on_primary(&md, JOB_TRIGGER_OP + 1..=2 * JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);

    let listed = coordinator.checkpoint_segments.borrow().clone();
    let start = first_merge_input(&listed).expect("two runs of one size merge");
    assert_eq!(
        coordinator
            .merge_result
            .borrow()
            .as_ref()
            .map(|result| result.inputs.clone()),
        Some(listed[start..].to_vec()),
        "the job merges after its checkpoint"
    );
    let outputs = waiting_outputs(coordinator);
    commit_on_primary(&md, 2 * JOB_TRIGGER_OP + 1..=3 * JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert_eq!(
        listed.get(start..start + outputs.len()),
        Some(&outputs[..]),
        "the next job lists the outputs in place of the inputs"
    );
    assert_snapshot_holds_live_state(&md);
}

#[compio::test]
async fn given_no_checkpoint_job_when_the_margin_checkpoints_twice_should_merge_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (md, _jobs) = job_metadata(dir.path(), 0, 1, None).await;
    md.set_checkpoint_spawner(None);
    let coordinator = md.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();

    commit_on_primary(&md, 1..=2 * JOB_MARGIN_OP + 1).await;

    assert_eq!(COMPLETED_CHECKPOINTS.get(), 2);
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert!(
        first_merge_input(&listed).is_some(),
        "a job would merge this list"
    );
    assert!(coordinator.merge_result.borrow().is_none());
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(&listed),
        "the margin path wrote a file that no root lists"
    );
}

#[compio::test]
async fn given_a_job_whose_checkpoint_fails_when_it_ends_should_merge_nothing_and_the_next_good_job_should_merge_again()
 {
    const FAILED_OP: u64 = 3 * JOB_TRIGGER_OP;
    const RETRY_OP: u64 = FAILED_OP + JOB_RETRY_OPS;
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    commit_on_primary(&md, 1..=JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);
    commit_on_primary(&md, JOB_TRIGGER_OP + 1..=2 * JOB_TRIGGER_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert!(
        coordinator.merge_result.borrow().is_some(),
        "the second job merges two runs of one size"
    );

    commit_on_primary(&md, 2 * JOB_TRIGGER_OP + 1..=FAILED_OP - 1).await;
    // After the merge: the write of a merge output would take the stop.
    STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
        boundary: CheckpointBoundary::Written,
        files_before: 0,
    }));
    commit_on_primary(&md, FAILED_OP..=FAILED_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);

    assert!(
        STOP_SEGMENT_WRITE_AFTER.get().is_none(),
        "the segment write of the job must reach its boundary"
    );
    assert_eq!(*coordinator.checkpoint_segments.borrow(), listed);
    assert!(
        coordinator.merge_result.borrow().is_none(),
        "a job whose checkpoint failed must leave no merge result"
    );
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(&listed),
        "a job whose checkpoint failed must leave no file that the root does not list"
    );

    commit_on_primary(&md, FAILED_OP + 1..=RETRY_OP - 1).await;
    assert!(jobs.borrow().is_empty(), "no job during the backoff");
    commit_on_primary(&md, RETRY_OP..=RETRY_OP).await;
    assert_eq!(await_jobs(&jobs).await, 1);

    assert_eq!(coordinator.last_checkpoint().0, RETRY_OP);
    assert!(
        coordinator.merge_result.borrow().is_some(),
        "the job after a good checkpoint merges again"
    );
    assert_snapshot_holds_live_state(&md);
}

/// The commits of [`fill_backup_to_the_margin_after_a_merge`] after its
/// second job. Fewer than a job needs, so the margin comes first. Enough
/// that the trim of the margin checkpoint takes the journal off the
/// margin, so the job after it can start.
const COMMITS_AFTER_THE_MERGE: u64 = JOB_TRIGGER_OP / 2;

/// Brings a backup to the margin while a merge result waits: two jobs
/// ran, some commits followed, and the journal then filled ahead of the
/// commits. Returns the op of the next append, which checkpoints inline,
/// and the inputs of the merge.
#[allow(clippy::future_not_send)]
async fn fill_backup_to_the_margin_after_a_merge(
    md: &JobMetadata,
    jobs: &JobHandles,
) -> (u64, Vec<StreamSegmentRef>) {
    const MERGED_OP: u64 = 2 * JOB_TRIGGER_OP;
    const COMMITTED_OP: u64 = MERGED_OP + COMMITS_AFTER_THE_MERGE;
    let consensus = md.consensus.as_ref().unwrap();
    let coordinator = md.coordinator.as_ref().unwrap();
    let mut started = 0;
    for op in 1..=COMMITTED_OP {
        md.on_replicate(job_prepare(md, op)).await;
        consensus.advance_commit_max(op);
        md.commit_journal().await;
        started += await_jobs(jobs).await;
    }
    assert_eq!(started, 2, "one job for each half WAL of commits");
    assert_eq!(coordinator.last_checkpoint().0, MERGED_OP);
    let inputs = waiting_inputs(coordinator).expect("the second job merges two runs of one size");

    let mut next_op = COMMITTED_OP + 1;
    while !coordinator.should_checkpoint(md.journal.as_ref().unwrap()) {
        md.on_replicate(job_prepare(md, next_op)).await;
        next_op += 1;
    }
    assert!(
        jobs.borrow().is_empty(),
        "the commits must stay below the next job"
    );
    assert_eq!(
        coordinator.last_checkpoint().0,
        MERGED_OP,
        "the journal must reach the margin with no checkpoint after the merge"
    );
    (next_op, inputs)
}

/// The margin path holds `journal_gate`, so every append waits for each
/// file that it removes.
#[compio::test]
async fn given_a_job_spawner_when_a_margin_checkpoint_adopts_a_merge_should_leave_the_merge_inputs_to_the_next_job()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let consensus = md.consensus.as_ref().unwrap();
    let coordinator = md.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let (margin_op, inputs) = fill_backup_to_the_margin_after_a_merge(&md, &jobs).await;
    let input_ids: BTreeSet<u64> = inputs.iter().map(|segment| segment.id).collect();
    let input_files = listed_file_names(&inputs);

    md.on_replicate(job_prepare(&md, margin_op)).await;

    assert_eq!(
        LAST_COMPLETED_CHECKPOINT.get(),
        Some((CheckpointOrigin::Inline, CheckpointTrimmer::Margin))
    );
    assert!(jobs.borrow().is_empty());
    assert!(
        coordinator.merge_result.borrow().is_none(),
        "the margin checkpoint adopts the merge"
    );
    assert_eq!(
        *coordinator.leftover_segments.borrow(),
        input_ids,
        "the margin checkpoint must leave the merge inputs to the next job"
    );
    assert!(
        input_files.is_subset(&segment_file_names(&root)),
        "the margin checkpoint removed a merge input under the journal gate"
    );

    let job_op = coordinator.superblock_checkpoint_op.get() + JOB_TRIGGER_OP;
    for op in margin_op + 1..=job_op {
        md.on_replicate(job_prepare(&md, op)).await;
    }
    for op in consensus.commit_min() + 1..=job_op {
        consensus.advance_commit_max(op);
        md.commit_journal().await;
    }
    assert_eq!(
        await_jobs(&jobs).await,
        1,
        "a job must start off the margin"
    );

    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    assert!(
        input_files.is_disjoint(&segment_file_names(&root)),
        "the next job must remove the merge inputs"
    );
    assert_snapshot_holds_live_state(&md);
}

/// Without a job spawner the margin is the only path, so nothing else
/// would remove the files before the next boot.
#[compio::test]
async fn given_no_job_spawner_when_a_margin_checkpoint_adopts_a_merge_should_remove_the_merge_inputs()
 {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let (margin_op, inputs) = fill_backup_to_the_margin_after_a_merge(&md, &jobs).await;
    md.set_checkpoint_spawner(None);

    md.on_replicate(job_prepare(&md, margin_op)).await;

    assert_eq!(
        LAST_COMPLETED_CHECKPOINT.get(),
        Some((CheckpointOrigin::Inline, CheckpointTrimmer::Margin))
    );
    assert!(
        coordinator.merge_result.borrow().is_none(),
        "the margin checkpoint adopts the merge"
    );
    let listed = coordinator.checkpoint_segments.borrow().clone();
    assert!(
        inputs.iter().all(|input| !listed.contains(input)),
        "the root must list the outputs in place of the inputs"
    );
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(&listed),
        "the only checkpoint path must leave no file that the root does not list"
    );
}

/// The retry of a failed write needs the space of its files, on a full
/// disk too, so their removal does not wait for a job.
#[compio::test]
async fn given_a_job_spawner_when_the_write_of_a_margin_checkpoint_fails_should_remove_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 1, 3, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let (margin_op, _) = fill_backup_to_the_margin_after_a_merge(&md, &jobs).await;
    let listed = coordinator.checkpoint_segments.borrow().clone();
    let reference = coordinator.last_checkpoint();
    STOP_SEGMENT_WRITE_AFTER.set(Some(SegmentWriteStop {
        boundary: CheckpointBoundary::Written,
        files_before: 0,
    }));

    md.on_replicate(job_prepare(&md, margin_op)).await;

    assert!(
        STOP_SEGMENT_WRITE_AFTER.get().is_none(),
        "the segment write of the margin checkpoint must reach its boundary"
    );
    assert!(jobs.borrow().is_empty());
    assert_eq!(coordinator.last_checkpoint(), reference);
    assert_eq!(*coordinator.checkpoint_segments.borrow(), listed);
    assert!(
        coordinator.merge_result.borrow().is_none(),
        "the failed write makes the merge that it adopted void"
    );
    assert_eq!(*coordinator.leftover_segments.borrow(), BTreeSet::new());
    assert_eq!(
        segment_file_names(&root),
        listed_file_names(&listed),
        "a failed margin write must leave no file that the root does not list"
    );
}

#[compio::test]
async fn given_two_completed_jobs_when_logging_should_carry_the_sizes_of_what_each_wrote() {
    let dir = tempfile::tempdir().unwrap();
    let (md, jobs) = job_metadata(dir.path(), 0, 1, None).await;
    let coordinator = md.coordinator.as_ref().unwrap();
    let root = coordinator.snapshot_path();
    let streams_a_job = usize::try_from(JOB_TRIGGER_OP).unwrap();
    let mut listed_before = 0;

    for job in 1..=2 {
        let first_op = (job - 1) * JOB_TRIGGER_OP + 1;
        commit_on_primary(&md, first_op..=job * JOB_TRIGGER_OP).await;
        assert_eq!(await_jobs(&jobs).await, 1, "job {job}");

        let segments = coordinator.checkpoint_segments.borrow().clone();
        let new = &segments[listed_before..];
        assert!(!new.is_empty(), "job {job} wrote no segment file");
        assert_eq!(
            LAST_COMPLETED_SIZES.get(),
            Some(CheckpointSizes {
                changed_streams: streams_a_job,
                segment_bytes: new.iter().map(|segment| segment.len).sum(),
                root_bytes: std::fs::metadata(&root).unwrap().len(),
                listed_segments: segments.len(),
            }),
            "job {job}"
        );
        assert_eq!(
            listed_entries(&root, new).len(),
            streams_a_job,
            "job {job} must write the streams of its own commits only"
        );
        assert_snapshot_holds_live_state(&md);
        listed_before = segments.len();
    }
}
