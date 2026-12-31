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

use std::path::PathBuf;

use consensus::ChunkProgress;
use futures::executor::block_on;
use journal::durable_storage::{DurableStorage, FileMetadata, OpenMode, write_positioned};

use super::*;

const PAYLOAD_LEN: usize = 16 * 1024;
const BATCHES_PER_SEGMENT: usize = 2;

#[test]
fn given_held_logs_when_a_voter_falls_behind_twice_should_reuse_only_verified_bytes() {
    for mode in DISK_MODES {
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut config = FileBackedConfig {
            messages_required_to_save: 1,
            segment_size: IggyByteSize::from((BATCHES_PER_SEGMENT * PAYLOAD_LEN) as u64),
            ..FileBackedConfig::default()
        };
        config.partition.disk_io = mode;
        config.partition.evicted_ring_capacity = 1;
        // A transfer tail large enough to bridge the next gap would avoid a second install.
        config.partition.repair_memory_bytes_max = IggyByteSize::from(1u64);
        let (mut sim, client) =
            file_cluster(0x5EED_0241, CLUSTER_REPLICAS, namespace, false, config);
        let mut sent = Vec::new();
        append_and_commit(
            &mut sim,
            &client,
            namespace,
            &mut sent,
            BATCHES_PER_SEGMENT + 1,
            LAGGING,
        );

        // The second scan must also link segments the first install supplied.
        let mut sealed = 0;
        for (round, damage) in [(1, false), (2, true)] {
            let original = HeldLogs::capture(&sim, namespace, damage);
            assert!(
                original.prefix_index() > sealed,
                "no newly sealed segment in round {round}"
            );
            sealed = original.prefix_index();
            let missing = group_state(&sim, LAGGING, namespace).2 + 1;
            for peer in 0..LAGGING {
                *sim.network
                    .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) -=
                    Command::Prepare | Command::Commit;
            }
            let head = append_and_commit(
                &mut sim,
                &client,
                namespace,
                &mut sent,
                2 * BATCHES_PER_SEGMENT,
                1,
            );
            assert_eq!(group_state(&sim, LAGGING, namespace).2 + 1, missing);
            for peer in 0..LAGGING {
                let journal = &partition_copy(&sim, peer, namespace).log.journal().inner;
                let floor = journal.repair_retained_from();
                assert!(
                    floor.is_some_and(|floor| floor > missing),
                    "{mode:?} round {round} peer {peer} floor {floor:?}, missing {missing}, head {head}"
                );
                sim.network
                    .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(LAGGING))
                    .insert(Command::Commit);
            }

            original.verify_transfer(&mut sim, namespace, head, round, damage);
            sim.network.heal();
            assert_receiver_messages(&mut sim, namespace, &sent);
        }
    }
}

fn append_and_commit(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    sent: &mut Vec<Acknowledged>,
    count: usize,
    replica: u8,
) -> u64 {
    for _ in 0..count {
        let payload = Bytes::from(vec![u8::try_from(sent.len() + 1).unwrap(); PAYLOAD_LEN]);
        sent.push(send_one(sim, client, namespace, payload, None));
    }
    let head = sent.last().unwrap().op;
    assert!(step_until_committed(
        sim,
        replica,
        namespace,
        head,
        SETUP_TOTAL_STEPS
    ));
    head
}

struct HeldLogs {
    files: Vec<(PathBuf, FileMetadata, Vec<u8>)>,
    sealed_bytes: u64,
    prefix_bytes: u64,
    alias: PathBuf,
}

impl HeldLogs {
    fn capture(sim: &Simulator, namespace: IggyNamespace, damage: bool) -> Self {
        let disk = sim.replicas[usize::from(LAGGING)]
            .partition_storage
            .for_lifecycle();
        let log = &partition_copy(sim, LAGGING, namespace).log;
        let prefix_bytes = log.active_segment().size.as_bytes_u64();
        assert!(prefix_bytes > 0 && !log.active_segment().sealed);
        let mut files = Vec::new();
        let mut sealed_bytes = 0;
        for (segment, storage) in log.segments().iter().zip(log.storages()) {
            let path = PathBuf::from(storage.segment_and_index_paths().0.unwrap());
            let metadata = block_on(disk.metadata(&path)).unwrap();
            let mut bytes = disk.file_bytes(&path).unwrap();
            if segment.sealed {
                sealed_bytes += segment.size.as_bytes_u64();
            } else if damage {
                let offset = prefix_bytes / 2;
                let byte = &mut bytes[usize::try_from(offset).unwrap()];
                *byte ^= 1;
                let mut file = block_on(disk.open(&path, OpenMode::ReadWrite)).unwrap();
                block_on(write_positioned(&mut file, offset, &[*byte])).unwrap();
            }
            files.push((path, metadata, bytes));
        }
        // Keep the old active inode reachable after the install replaces its name.
        let alias = PathBuf::from(format!("/held-{}.log", log.active_segment().start_offset));
        block_on(disk.hard_link(&files.last().unwrap().0, &alias)).unwrap();
        Self {
            files,
            sealed_bytes,
            prefix_bytes,
            alias,
        }
    }

    fn prefix_index(&self) -> u32 {
        u32::try_from(self.files.len() - 1).unwrap()
    }

    fn verify_transfer(
        &self,
        sim: &mut Simulator,
        namespace: IggyNamespace,
        head: u64,
        round: u64,
        damage: bool,
    ) {
        assert!(
            step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
                partition_copy(sim, LAGGING, namespace)
                    .transfer()
                    .is_some_and(|session| session.target_accepted)
            }),
            "no transfer offer in round {round}"
        );
        let session = partition_copy(sim, LAGGING, namespace).transfer().unwrap();
        let nonce = session.nonce;
        let index = self.prefix_index();
        let offered = session.artifacts[index as usize].declared_len();
        let total: u64 = session
            .artifacts
            .iter()
            .map(ChunkProgress::declared_len)
            .sum();
        let suffix = offered.checked_sub(self.prefix_bytes).unwrap();
        assert!(suffix > 0);
        assert!(
            step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
                sim.transfer_history
                    .partition_counts(namespace, LAGGING)
                    .nonempty_completions
                    == round
            }),
            "round {round} stalled: {:?}",
            sim.transfer_history.partition(namespace, LAGGING)
        );
        let records = sim.transfer_history.partition(namespace, LAGGING);
        let installed = records
            .iter()
            .find(|record| record.session == nonce)
            .unwrap();
        assert_eq!(installed.install, Some(InstallResult::Installed));
        assert_eq!(installed.applied_op, Some(head));
        assert!(
            installed
                .requested_ranges
                .iter()
                .all(|range| range.artifact >= index)
        );
        let ranges: Vec<_> = installed
            .requested_ranges
            .iter()
            .filter(|range| range.artifact == index)
            .map(|range| (range.offset, u64::from(range.len)))
            .collect();
        let mut expected = vec![(self.prefix_bytes, suffix)];
        if damage {
            expected.push((0, offered));
        }
        assert_eq!(ranges, expected);
        let reused = self.sealed_bytes + if damage { 0 } else { self.prefix_bytes };
        let repulled = if damage { suffix } else { 0 };
        assert_eq!(installed.reused_bytes, reused);
        assert_eq!(installed.fetched_bytes, total - reused + repulled);

        let disk = sim.replicas[usize::from(LAGGING)]
            .partition_storage
            .for_lifecycle();
        for (position, (path, old, bytes)) in self.files.iter().enumerate() {
            let installed = block_on(disk.metadata(path)).unwrap();
            let sealed = position < index as usize;
            assert_eq!(old.same_file(&installed), sealed, "inode of {path:?}");
            let original = if sealed { path } else { &self.alias };
            assert!(
                disk.file_bytes(original).as_ref() == Some(bytes),
                "changed live inode at {path:?}"
            );
        }
    }
}
