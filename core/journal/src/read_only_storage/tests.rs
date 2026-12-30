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
use crate::DurableAppend;
use crate::PartitionPrepareJournal;
use crate::partition_journal::{FRONTIER_FILE_NAME, PARTITION_WAL_BLOCK_SIZE};
use iggy_binary_protocol::{Command, Operation, PrepareHeader};
use server_common::Message;
use server_common::iobuf::Owned;
use std::collections::BTreeMap;
use tempfile::tempdir;
use twox_hash::XxHash3_64;

const DATA_FILE: &str = "prepares-0.wal";

#[compio::test]
async fn given_a_torn_record_past_the_frontier_when_opening_over_read_only_storage_should_plan_the_cut_and_keep_every_byte()
 {
    let directory = tempdir().expect("temporary directory");
    let wal = directory.path().join("wal");
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
    let mut journal = PartitionPrepareJournal::open(&wal, 42, 7)
        .await
        .expect("open the WAL");
    journal
        .append(first.into_frozen())
        .await
        .expect("append op 1");
    journal
        .append_buffered(second.into_frozen())
        .await
        .expect("append op 2");
    let torn_at = std::fs::metadata(wal.join(DATA_FILE))
        .expect("data file")
        .len();
    journal
        .append_buffered(third.into_frozen())
        .await
        .expect("append op 3");
    drop(journal);
    let data = wal.join(DATA_FILE);
    let mut records = std::fs::read(&data).expect("read the data file");
    let torn_length = records.len() as u64;
    records[usize::try_from(torn_at).expect("position")..].fill(0);
    std::fs::write(&data, &records).expect("tear op 3");
    let before = every_file(directory.path());

    let storage = ReadOnlyStorage::new(directory.path()).expect("overlay");
    let inspected = PartitionPrepareJournal::open_with_storage(&wal, 42, 7, storage.clone())
        .await
        .expect("a torn tail does not refuse the open");

    assert_eq!(inspected.head(), 2);
    assert!(
        storage
            .planned_changes()
            .contains(&PlannedChange::Truncate {
                path: data.clone(),
                from: torn_length,
                to: torn_at,
            }),
        "{:?}",
        storage.planned_changes()
    );
    drop(inspected);
    assert_eq!(every_file(directory.path()), before);

    let recovered = PartitionPrepareJournal::open(&wal, 42, 7)
        .await
        .expect("live recovery");
    assert_eq!(recovered.head(), 2);
    assert_eq!(std::fs::metadata(&data).expect("data file").len(), torn_at);
}

#[compio::test]
async fn given_a_lost_newest_frontier_slot_when_opening_over_read_only_storage_should_adopt_the_records_and_plan_the_publication()
 {
    let directory = tempdir().expect("temporary directory");
    let wal = directory.path().join("wal");
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let mut journal = PartitionPrepareJournal::open(&wal, 42, 7)
        .await
        .expect("open the WAL");
    journal
        .append(first.into_frozen())
        .await
        .expect("append op 1");
    journal
        .append(second.into_frozen())
        .await
        .expect("append op 2");
    drop(journal);
    let frontier = wal.join(FRONTIER_FILE_NAME);
    let slots = std::fs::read(&frontier).expect("read the frontier");
    let mut lost = None;
    for slot in [0, PARTITION_WAL_BLOCK_SIZE] {
        let mut damaged = slots.clone();
        damaged[slot..slot + PARTITION_WAL_BLOCK_SIZE].fill(0);
        std::fs::write(&frontier, &damaged).expect("lose one slot");
        if PartitionPrepareJournal::published_head(&wal)
            .await
            .expect("read the frontier")
            == Some(1)
        {
            lost = Some(damaged);
            break;
        }
    }
    let lost = lost.expect("one slot publishes op 2");
    std::fs::write(&frontier, &lost).expect("lose the newest slot");
    let before = every_file(directory.path());

    let storage = ReadOnlyStorage::new(directory.path()).expect("overlay");
    let inspected = PartitionPrepareJournal::open_with_storage(&wal, 42, 7, storage.clone())
        .await
        .expect("every record past the surviving slot verifies");

    assert_eq!(inspected.head(), 2);
    assert!(
        storage.planned_changes().iter().any(|change| matches!(
            change,
            PlannedChange::Write { path, .. } if *path == frontier
        )),
        "{:?}",
        storage.planned_changes()
    );
    drop(inspected);
    assert_eq!(every_file(directory.path()), before);
}

#[compio::test]
async fn given_a_link_out_of_the_data_directory_when_opening_should_refuse_it() {
    let directory = tempdir().expect("temporary directory");
    let root = directory.path().join("data");
    let outside = directory.path().join("outside");
    std::fs::create_dir(&root).expect("data directory");
    std::fs::write(&outside, b"foreign").expect("outside file");
    std::os::unix::fs::symlink(&outside, root.join("link")).expect("link");
    std::fs::write(root.join("inside"), b"own").expect("inside file");
    std::os::unix::fs::symlink(root.join("inside"), root.join("near")).expect("link");
    let storage = ReadOnlyStorage::new(&root).expect("overlay");

    for refused in [root.join("link"), root.join("..").join("outside")] {
        let error = storage
            .open(&refused, OpenMode::Read)
            .await
            .err()
            .expect("refused");
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied, "{error}");
    }
    let near = storage
        .open(&root.join("near"), OpenMode::Read)
        .await
        .expect("a link inside the directory");
    assert_eq!(near.read(0, 3).await.expect("read"), b"own");
    let listing = storage.entries(&root).await.err().expect("links refused");
    assert_eq!(listing.kind(), io::ErrorKind::InvalidData, "{listing}");
}

#[compio::test]
async fn given_projected_file_names_when_checking_the_layout_should_leave_the_overlay_unchanged() {
    let directory = tempdir().unwrap();
    let root = directory.path();
    let file = root.join("file");
    let link = root.join("link");
    let missing = root.join("missing");
    std::fs::write(&file, b"retained").unwrap();
    std::os::unix::fs::symlink(&file, &link).unwrap();
    let storage = ReadOnlyStorage::new(root).unwrap();
    let _through_link = storage.open(&link, OpenMode::Read).await.unwrap();
    assert_eq!(
        storage.check_file_or_absent(&link).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        storage.check_file_or_absent(root).unwrap_err().kind(),
        io::ErrorKind::IsADirectory
    );
    storage.check_file_or_absent(&missing).unwrap();
    storage.check_file_or_absent(&file).unwrap();
    let projected = root.join("projected");
    storage.hard_link(&file, &projected).await.unwrap();
    storage.remove_file(&file).await.unwrap();
    let changes = storage.planned_changes();
    storage.check_file_or_absent(&projected).unwrap();
    storage.check_file_or_absent(&file).unwrap();
    assert_eq!(storage.planned_changes(), changes);
    assert!(!projected.exists());
    assert_eq!(std::fs::read(file).unwrap(), b"retained");
}

#[compio::test]
async fn given_changes_through_the_storage_when_reading_back_should_see_them_and_leave_the_disk_unchanged()
 {
    let directory = tempdir().expect("temporary directory");
    let root = directory.path();
    std::fs::create_dir(root.join("tree")).expect("tree");
    std::fs::write(root.join("tree").join("leaf"), b"leaf").expect("leaf");
    std::fs::write(root.join("file"), b"0123456789").expect("file");
    let before = every_file(root);
    let storage = ReadOnlyStorage::new(root).expect("overlay");

    let mut file = storage
        .open(&root.join("file"), OpenMode::ReadWrite)
        .await
        .expect("open");
    file.write(8, b"ab".to_vec()).await.expect("write");
    file.write(12, b"cd".to_vec()).await.expect("extend");
    assert_eq!(file.length().await.expect("length"), 14);
    assert_eq!(file.read(6, 8).await.expect("read"), b"67ab\0\0cd");
    file.truncate(9).await.expect("cut");
    assert_eq!(file.read(0, 9).await.expect("read"), b"01234567a");
    assert!(file.read(0, 10).await.is_err());
    storage
        .rename(&root.join("file"), &root.join("renamed"))
        .await
        .expect("rename");
    storage
        .hard_link(&root.join("renamed"), &root.join("linked"))
        .await
        .expect("link");
    storage
        .remove_tree(&root.join("tree"))
        .await
        .expect("remove the tree");
    storage
        .create_directories(&root.join("tree").join("nested"))
        .await
        .expect("create directories");
    let linked = storage
        .open(&root.join("linked"), OpenMode::Read)
        .await
        .expect("open the link");
    assert_eq!(linked.read(0, 9).await.expect("read"), b"01234567a");
    assert!(!storage.exists(&root.join("file")).await.expect("exists"));
    assert!(
        !storage
            .exists(&root.join("tree").join("leaf"))
            .await
            .expect("exists")
    );
    let names: Vec<(OsString, bool)> = storage
        .entries(root)
        .await
        .expect("list")
        .into_iter()
        .map(|entry| (entry.name, entry.directory))
        .collect();
    assert_eq!(
        names,
        [
            (OsString::from("linked"), false),
            (OsString::from("renamed"), false),
            (OsString::from("tree"), true),
        ]
    );
    assert_eq!(
        storage.planned_changes(),
        [
            PlannedChange::Write {
                path: root.join("file"),
                offset: 8,
                length: 2,
            },
            PlannedChange::Write {
                path: root.join("file"),
                offset: 12,
                length: 2,
            },
            PlannedChange::Truncate {
                path: root.join("file"),
                from: 14,
                to: 9,
            },
            PlannedChange::Rename {
                source: root.join("file"),
                target: root.join("renamed"),
            },
            PlannedChange::HardLink {
                source: root.join("renamed"),
                target: root.join("linked"),
            },
            PlannedChange::RemoveTree {
                path: root.join("tree"),
            },
            PlannedChange::CreateDirectory {
                path: root.join("tree"),
            },
            PlannedChange::CreateDirectory {
                path: root.join("tree").join("nested"),
            },
        ]
    );
    assert_eq!(every_file(root), before);
}

#[compio::test]
async fn given_a_name_republished_through_another_link_when_listing_changes_should_report_none() {
    let directory = tempdir().expect("temporary directory");
    let root = directory.path();
    std::fs::write(root.join("body"), b"segment").expect("body");
    std::fs::hard_link(root.join("body"), root.join("public")).expect("public name");
    let before = every_file(root);
    let storage = ReadOnlyStorage::new(root).expect("overlay");

    storage
        .hard_link(&root.join("body"), &root.join("public.tmp"))
        .await
        .expect("link");
    storage
        .rename(&root.join("public.tmp"), &root.join("public"))
        .await
        .expect("rename onto the same file");
    storage
        .remove_file(&root.join("public.tmp"))
        .await
        .expect("remove the second name");

    assert_eq!(storage.planned_changes(), []);
    assert_eq!(every_file(root), before);
}

#[compio::test]
async fn given_disk_names_when_comparing_identity_should_match_disk_storage() {
    let directory = tempdir().unwrap();
    let root = directory.path();
    let retained = root.join("retained");
    let public = root.join("0.log");
    let copy = root.join("copy");
    let missing = root.join("missing");
    let symlink = root.join("symlink");
    let dangling = root.join("dangling");
    let looped = root.join("loop");
    std::fs::write(&retained, b"segment").unwrap();
    std::fs::hard_link(&retained, &public).unwrap();
    std::fs::write(&copy, b"segment").unwrap();
    std::os::unix::fs::symlink(&retained, &symlink).unwrap();
    std::os::unix::fs::symlink(&missing, &dangling).unwrap();
    std::os::unix::fs::symlink(&looped, &looped).unwrap();

    let disk = DiskStorage::default();
    let storage = ReadOnlyStorage::new(root).unwrap();
    let cases: [(&Path, &Path, bool); 9] = [
        (&retained, &public, true),
        (&retained, &copy, false),
        (&retained, &missing, false),
        (&missing, &missing, false),
        (&symlink, &retained, false),
        (&symlink, &symlink, false),
        (&dangling, &dangling, false),
        (&looped, &looped, false),
        (root, root, false),
    ];
    for (left, right, same) in cases {
        assert_eq!(disk.same_file(left, right).await.unwrap(), same);
        assert_eq!(storage.same_file(left, right).await.unwrap(), same);
        assert_eq!(storage.same_file(right, left).await.unwrap(), same);
    }
    let _alias = storage.open(&symlink, OpenMode::Read).await.unwrap();
    assert!(!storage.same_file(&symlink, &retained).await.unwrap());
    assert!(storage.same_file(&retained, &public).await.unwrap());
    assert_eq!(storage.planned_changes(), []);
    storage.remove_file(&symlink).await.unwrap();
    storage.hard_link(&retained, &symlink).await.unwrap();
    assert!(storage.same_file(&symlink, &retained).await.unwrap());
    assert!(!disk.same_file(&symlink, &retained).await.unwrap());
}

#[compio::test]
async fn given_projected_publication_when_comparing_identity_should_use_current_links() {
    let directory = tempdir().unwrap();
    let root = directory.path();
    let retained = root.join("retained");
    let public = root.join("0.log");
    let copy = root.join("copy");
    let staging = root.join("staging");
    let fresh = root.join("fresh");
    let fresh_alias = root.join("fresh-alias");
    let tree = root.join("tree");
    let leaf = tree.join("leaf");
    std::fs::write(&retained, b"segment").unwrap();
    std::fs::hard_link(&retained, &public).unwrap();
    std::fs::write(&copy, b"segment").unwrap();
    std::fs::create_dir(&tree).unwrap();
    std::fs::hard_link(&retained, &leaf).unwrap();
    let before = every_file(root);

    let storage = ReadOnlyStorage::new(root).unwrap();
    storage.remove_file(&public).await.unwrap();
    assert!(!storage.same_file(&public, &retained).await.unwrap());
    assert!(!storage.same_file(&public, &public).await.unwrap());

    storage.hard_link(&copy, &public).await.unwrap();
    assert!(storage.same_file(&public, &copy).await.unwrap());
    assert!(!storage.same_file(&public, &retained).await.unwrap());

    storage.hard_link(&retained, &staging).await.unwrap();
    storage.rename(&staging, &public).await.unwrap();
    assert!(storage.same_file(&public, &retained).await.unwrap());
    assert!(!storage.same_file(&public, &copy).await.unwrap());
    assert!(!storage.same_file(&public, &staging).await.unwrap());

    let _fresh = storage.open(&fresh, OpenMode::Create).await.unwrap();
    let _new_public = storage.open(&staging, OpenMode::Create).await.unwrap();
    storage.hard_link(&fresh, &fresh_alias).await.unwrap();
    assert!(storage.same_file(&fresh, &fresh_alias).await.unwrap());
    assert!(!storage.same_file(&fresh, &staging).await.unwrap());
    assert!(!storage.same_file(&fresh, &retained).await.unwrap());
    storage.rename(&staging, &fresh).await.unwrap();
    assert!(!storage.same_file(&fresh, &fresh_alias).await.unwrap());
    assert!(storage.same_file(&fresh_alias, &fresh_alias).await.unwrap());

    storage.remove_tree(&tree).await.unwrap();
    assert!(!storage.same_file(&leaf, &retained).await.unwrap());
    storage.create_directories(&tree).await.unwrap();
    assert!(!storage.same_file(&leaf, &retained).await.unwrap());
    storage.remove_tree(&tree).await.unwrap();
    storage.rename(&fresh, &tree).await.unwrap();
    assert_eq!(
        storage
            .same_file(&leaf, &retained)
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotADirectory
    );

    assert_eq!(every_file(root), before);
    let disk = DiskStorage::default();
    assert!(disk.same_file(&retained, &public).await.unwrap());
    assert!(!disk.same_file(&copy, &public).await.unwrap());
}

#[compio::test]
async fn given_paths_outside_the_root_when_comparing_identity_should_refuse_either_path() {
    let directory = tempdir().unwrap();
    let root = directory.path().join("data");
    let outside = directory.path().join("outside");
    std::fs::create_dir(&root).unwrap();
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("foreign"), b"foreign").unwrap();
    std::os::unix::fs::symlink(outside.join("foreign"), root.join("link")).unwrap();
    std::os::unix::fs::symlink(&outside, root.join("escape")).unwrap();
    let storage = ReadOnlyStorage::new(&root).unwrap();
    let missing = root.join("missing");

    for escaped in [
        root.join("../outside/foreign"),
        root.join("link"),
        root.join("escape/foreign"),
        root.join("escape/missing"),
    ] {
        for (left, right) in [(&escaped, &missing), (&missing, &escaped)] {
            assert_eq!(
                storage.same_file(left, right).await.unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
    }
}

/// Every directory and file under `directory`, each file with its bytes.
fn every_file(directory: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![directory.to_owned()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).expect("list") {
            let path = entry.expect("entry").path();
            let contents = if path.is_dir() {
                pending.push(path.clone());
                None
            } else {
                Some(std::fs::read(&path).expect("read"))
            };
            let _: Option<Option<Vec<u8>>> = entries.insert(path, contents);
        }
    }
    entries
}

fn prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    let length = size_of::<PrepareHeader>() + 16;
    let mut buffer = Owned::<4096>::zeroed(length);
    buffer.as_mut_slice()[size_of::<PrepareHeader>()..].fill(u8::try_from(op).expect("small op"));
    let checksum_body = XxHash3_64::oneshot(&buffer.as_slice()[size_of::<PrepareHeader>()..]);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.command = Command::Prepare;
    header.operation = Operation::SendMessages;
    header.group = 42;
    header.op = op;
    header.parent = parent;
    header.size = u32::try_from(length).expect("small prepare");
    header.checksum_body = u128::from(checksum_body);
    header.checksum = header.identity_checksum();
    Message::try_from(buffer).expect("prepare")
}

#[compio::test]
async fn given_disk_links_when_an_overlay_truncates_and_rewrites_should_share_one_inode() {
    let root = tempdir().unwrap();
    let path = root.path().join("log");
    let other = root.path().join("alias");
    std::fs::write(&path, b"0123456789").unwrap();
    std::fs::hard_link(&path, &other).unwrap();
    let storage = ReadOnlyStorage::new(root.path()).unwrap();
    let linked = storage.open(&other, OpenMode::Read).await.unwrap();
    let mut file = storage.open(&path, OpenMode::Create).await.unwrap();
    assert_eq!(linked.length().await.unwrap(), 0);
    file.write(0, b"abcdefghij".to_vec()).await.unwrap();
    file.write(2, b"XYZ".to_vec()).await.unwrap();
    file.write(4, b"5678".to_vec()).await.unwrap();
    assert_eq!(linked.read(1, 8).await.unwrap(), b"bXY5678i");
    file.truncate(5).await.unwrap();
    file.truncate(10).await.unwrap();
    assert_eq!(linked.read(2, 7).await.unwrap(), b"XY5\0\0\0\0");
    assert!(file.write(u64::MAX, vec![1]).await.is_err());
    assert_eq!(std::fs::read(&other).unwrap(), b"0123456789");
}

#[compio::test]
async fn given_a_nested_directory_when_renaming_in_memory_should_move_only_visible_entries() {
    let root = tempdir().unwrap();
    let old = root.path().join("old");
    let new = root.path().join("new");
    std::fs::create_dir_all(old.join("nested")).unwrap();
    std::fs::write(old.join("nested/file"), b"bytes").unwrap();
    std::fs::write(old.join("removed"), b"gone").unwrap();
    let storage = ReadOnlyStorage::new(root.path()).unwrap();
    storage.remove_file(&old.join("removed")).await.unwrap();
    storage.rename(&old, &new).await.unwrap();
    assert!(!storage.exists(&old).await.unwrap());
    assert!(!storage.exists(&old.join("nested/file")).await.unwrap());
    assert!(!storage.exists(&new.join("removed")).await.unwrap());
    assert_eq!(
        storage
            .open(&new.join("nested/file"), OpenMode::Read)
            .await
            .unwrap()
            .read(0, 5)
            .await
            .unwrap(),
        b"bytes"
    );
    assert!(old.join("nested/file").exists() && !new.exists());
}

#[compio::test]
async fn given_a_wal_tail_relink_when_verifying_segments_should_require_the_same_served_prefix() {
    let root = tempdir().unwrap();
    let original = root.path().join("archive");
    let public = root.path().join("0.log");
    std::fs::write(&original, b"0123456789").unwrap();
    std::fs::hard_link(&original, &public).unwrap();
    let storage = ReadOnlyStorage::new(root.path()).unwrap();
    let mut file = storage.open(&original, OpenMode::ReadWrite).await.unwrap();
    file.truncate(8).await.unwrap();
    storage.remove_file(&public).await.unwrap();
    assert!(
        !storage
            .preserves_prefix(&public, &original, 8)
            .await
            .unwrap()
    );
    storage.hard_link(&original, &public).await.unwrap();
    assert!(storage.preserves_prefix(&public, &public, 8).await.unwrap());
    assert!(!storage.preserves_prefix(&public, &public, 9).await.unwrap());
    file.write(6, b"AB".to_vec()).await.unwrap();
    assert!(storage.preserves_prefix(&public, &public, 6).await.unwrap());
    assert!(!storage.preserves_prefix(&public, &public, 7).await.unwrap());
}

#[compio::test]
async fn given_a_wal_cut_through_a_hard_link_when_republishing_should_check_the_unopened_alias() {
    let root = tempdir().unwrap();
    let retained = root.path().join("retained");
    let public = root.path().join("0.log");
    let staging = root.path().join("0.log.staging");
    std::fs::write(&retained, b"0123456789").unwrap();
    std::fs::hard_link(&retained, &public).unwrap();
    let storage = ReadOnlyStorage::new(root.path()).unwrap();
    let mut file = storage.open(&retained, OpenMode::ReadWrite).await.unwrap();
    file.truncate(8).await.unwrap();
    storage.hard_link(&retained, &staging).await.unwrap();
    storage.rename(&staging, &public).await.unwrap();
    assert!(storage.preserves_prefix(&public, &public, 8).await.unwrap());
    assert!(!storage.preserves_prefix(&public, &public, 9).await.unwrap());
    file.write(6, b"AB".to_vec()).await.unwrap();
    assert!(storage.preserves_prefix(&public, &public, 6).await.unwrap());
    assert!(!storage.preserves_prefix(&public, &public, 7).await.unwrap());
    let alias = storage.open(&public, OpenMode::Read).await.unwrap();
    assert_eq!(alias.length().await.unwrap(), 8);
    assert_eq!(alias.read(0, 8).await.unwrap(), b"012345AB");
    assert_eq!(std::fs::read(&public).unwrap(), b"0123456789");
}

#[compio::test]
async fn given_copied_wal_links_when_republishing_should_compare_only_the_served_bytes() {
    let root = tempdir().unwrap();
    let retained = root.path().join("retained");
    let public = root.path().join("0.log");
    let staging = root.path().join("0.log.staging");
    let mut data = vec![42; 168_366];
    let size = data.len() as u64;
    std::fs::write(&retained, &data).unwrap();
    assert_eq!(std::fs::copy(&retained, &public).unwrap(), size);
    let storage = ReadOnlyStorage::new(root.path()).unwrap();
    storage.hard_link(&retained, &staging).await.unwrap();
    storage.rename(&staging, &public).await.unwrap();
    assert!(
        storage
            .preserves_prefix(&public, &public, size)
            .await
            .unwrap()
    );
    assert!(
        !storage
            .preserves_prefix(&public, &public, size + 1)
            .await
            .unwrap()
    );

    *data.last_mut().unwrap() ^= 1;
    std::fs::write(&public, &data).unwrap();
    assert!(
        storage
            .preserves_prefix(&public, &public, size - 1)
            .await
            .unwrap()
    );
    assert!(
        !storage
            .preserves_prefix(&public, &public, size)
            .await
            .unwrap()
    );
    std::fs::write(&public, &data[..128]).unwrap();
    assert!(
        !storage
            .preserves_prefix(&public, &public, size)
            .await
            .unwrap()
    );
}

#[compio::test]
async fn given_a_directory_when_renaming_a_file_over_it_should_leave_the_overlay_unchanged() {
    let directory = tempdir().unwrap();
    let source = directory.path().join("log");
    let target = directory.path().join("store");
    std::fs::write(&source, b"data").unwrap();
    std::fs::create_dir(&target).unwrap();
    let storage = ReadOnlyStorage::new(directory.path()).unwrap();
    assert_eq!(
        storage.rename(&source, &target).await.unwrap_err().kind(),
        io::ErrorKind::IsADirectory
    );
    assert!(storage.exists(&source).await.unwrap());
    assert!(storage.entries(&target).await.unwrap().is_empty());
}

#[compio::test]
async fn given_an_existing_file_when_opened_create_new_write_only_should_refuse_and_keep_bytes() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("scratch.tmp");
    std::fs::write(&path, b"existing").unwrap();
    let storage = ReadOnlyStorage::new(directory.path()).unwrap();

    let Err(error) = storage.open(&path, OpenMode::CreateNewWriteOnly).await else {
        panic!("O_EXCL must refuse an existing path");
    };

    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    let file = storage.open(&path, OpenMode::Read).await.unwrap();
    assert_eq!(file.read(0, 8).await.unwrap(), b"existing");
}
