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
use tempfile::TempDir;

const SHARED_MEMORY: &str = "/dev/shm";

#[test]
fn given_a_stopped_tree_when_staging_should_publish_a_byte_copy_with_links() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let before = snapshot(&source);
    let generation = root.path().join("generation-1");

    let staged = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    )
    .expect("stage");

    assert_eq!(staged.manifest.placement, Placement::Local);
    assert_eq!(
        snapshot(&generation),
        before,
        "the generation is a byte copy"
    );
    assert_eq!(snapshot(&source), before, "the source is untouched");
    let original = fs::metadata(generation.join("metadata/journal.wal")).expect("original");
    let linked = fs::metadata(generation.join("partitions/0/journal.wal")).expect("link");
    assert_eq!(original.ino(), linked.ino(), "the hard link stays one file");
    let source_inode = fs::metadata(source.join("metadata/journal.wal"))
        .expect("source")
        .ino();
    assert_ne!(original.ino(), source_inode, "never linked to the source");
    assert_eq!(
        fs::read_link(generation.join("current")).expect("link"),
        PathBuf::from("metadata")
    );
    let (verified, digest) = verify_generation(&generation).expect("verify");
    assert_eq!((verified, digest), (staged.manifest, staged.digest));
    assert!(!root.path().join(".generation-1.staging").exists());
    assert!(!root.path().join(".generation-1.staging-plan").exists());
}

#[test]
fn given_an_interrupted_copy_when_staging_again_should_resume_and_verify_the_copied_entries() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let generation = root.path().join("generation-1");
    let mut seen = 0;

    let interrupted = stage(&request(&source, &generation), |entry| {
        if matches!(entry.kind, EntryKind::File { .. }) {
            seen += 1;
        }
        if seen == 2 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    let partial = root
        .path()
        .join(".generation-1.staging/metadata/journal.wal");
    fs::write(&partial, b"torn by the crash").expect("damage a recorded copy");
    let resumed = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    )
    .expect("resume");

    assert!(
        matches!(interrupted, Err(StagingError::Interrupted { .. })),
        "{interrupted:?}"
    );
    assert_eq!(resumed.resumed, 1, "only the intact copy is kept");
    assert_eq!(snapshot(&generation), snapshot(&source));
    let _: (Manifest, Digest) = verify_generation(&generation).expect("verify");
}

#[test]
fn given_torn_progress_when_staging_twice_more_should_resume_the_valid_prefix() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let generation = root.path().join("generation-1");
    let request = request(&source, &generation);
    for limit in [2, 3] {
        let mut files = 0;
        let interrupted = stage(&request, |entry| {
            files += usize::from(matches!(entry.kind, EntryKind::File { .. }));
            if files == limit {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        assert!(matches!(interrupted, Err(StagingError::Interrupted { .. })));
        if limit == 2 {
            truncate_by(&Paths::of(&generation).progress, 1);
        }
    }
    let resumed = stage(&request, |_| ControlFlow::Continue(())).expect("resume again");
    assert_eq!(resumed.resumed, 3);
}

#[test]
fn given_overlapping_roots_when_staging_should_refuse_before_writing() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());

    let inside = stage(&request(&source, &source.join("generation")), |_| {
        ControlFlow::Continue(())
    });
    let around = stage(
        &request(&source, root.path()),
        |_| ControlFlow::Continue(()),
    );

    assert!(
        matches!(inside, Err(StagingError::OverlappingRoots { .. })),
        "{inside:?}"
    );
    assert!(
        matches!(around, Err(StagingError::OverlappingRoots { .. })),
        "{around:?}"
    );
    assert!(!source.join("generation").exists());
}

#[test]
fn given_a_link_out_of_the_tree_when_staging_should_refuse() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    fs::write(root.path().join("outside"), b"secret").expect("outside file");
    symlink("../../outside", source.join("metadata/escape")).expect("link");
    let generation = root.path().join("generation-1");

    let refused = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    );

    assert!(
        matches!(&refused, Err(StagingError::SymlinkOutside { target, .. }) if target == Path::new("../../outside")),
        "{refused:?}"
    );
    assert!(!generation.exists());
}

#[test]
fn given_a_torn_plan_or_manifest_when_staging_or_verifying_should_refuse() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let generation = root.path().join("generation-1");
    let interrupted = stage(&request(&source, &generation), |_| ControlFlow::Break(()));
    let plan = root.path().join(".generation-1.staging-plan");
    let original_plan = fs::read(&plan).unwrap();
    truncate_by(&plan, 3);

    let torn_plan = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    );
    assert!(discard(&generation).is_err());
    fs::write(&plan, original_plan).unwrap();
    discard(&generation).expect("discard the attempt");
    let staged = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    )
    .expect("stage");
    truncate_by(&staged.manifest_path, 1);
    let torn_manifest = verify_generation(&generation);

    assert!(
        matches!(interrupted, Err(StagingError::Interrupted { copied: 1 })),
        "{interrupted:?}"
    );
    assert!(
        matches!(&torn_plan, Err(StagingError::TornManifest(path)) if *path == plan),
        "{torn_plan:?}"
    );
    assert!(
        matches!(&torn_manifest, Err(StagingError::TornManifest(path)) if *path == staged.manifest_path),
        "{torn_manifest:?}"
    );
}

#[test]
fn given_a_source_changed_since_an_interrupted_attempt_when_resuming_should_refuse_the_stale_plan()
{
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let generation = root.path().join("generation-1");
    let interrupted = stage(&request(&source, &generation), |_| ControlFlow::Break(()));
    fs::write(source.join("metadata/snapshot.bin"), b"a later checkpoint").expect("write");

    let stale = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    );

    assert!(
        matches!(interrupted, Err(StagingError::Interrupted { copied: 1 })),
        "{interrupted:?}"
    );
    assert!(
        matches!(stale, Err(StagingError::StaleManifest(_))),
        "{stale:?}"
    );
    assert!(!generation.exists());
}

#[test]
fn given_a_published_generation_when_source_bytes_change_in_place_should_refuse_it() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let generation = root.path().join("generation-1");
    let request = request(&source, &generation);
    let _staged = stage(&request, |_| ControlFlow::Continue(())).expect("stage");
    fs::write(source.join("storage.identity"), [8_u8; 47]).expect("replace");
    assert!(stage(&request, |_| ControlFlow::Continue(())).is_err());
}

#[test]
fn given_a_published_generation_when_its_source_or_bytes_change_should_refuse_it() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let generation = root.path().join("generation-1");
    let staged = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    )
    .expect("stage");

    let again = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    )
    .expect("again");
    fs::write(generation.join("metadata/snapshot.bin"), b"bit rot").expect("damage");
    let damaged = verify_generation(&generation);
    fs::write(source.join("metadata/extra"), b"later write").expect("write");
    let stale = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    );

    assert_eq!(
        again.digest, staged.digest,
        "a published copy is returned as is"
    );
    assert!(
        matches!(&damaged, Err(StagingError::Mismatch { path, .. }) if path.ends_with("metadata/snapshot.bin")),
        "{damaged:?}"
    );
    assert!(
        matches!(stale, Err(StagingError::StaleManifest(_))),
        "{stale:?}"
    );
}

#[test]
fn given_a_quota_below_the_tree_when_staging_should_refuse_before_writing_anything() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let generation = root.path().join("generation-1");
    let small = StagingRequest {
        quota: Some(8 * BLOCK_BYTES),
        ..request(&source, &generation)
    };
    let reserved = StagingRequest {
        reserve: u64::MAX / 2,
        ..request(&source, &generation)
    };

    let over_quota = stage(&small, |_| ControlFlow::Continue(()));
    let over_volume = stage(&reserved, |_| ControlFlow::Continue(()));

    assert!(
        matches!(over_quota, Err(StagingError::InsufficientSpace { available, .. }) if available == 8 * BLOCK_BYTES),
        "{over_quota:?}"
    );
    assert!(
        matches!(over_volume, Err(StagingError::InsufficientSpace { .. })),
        "{over_volume:?}"
    );
    let leftovers: Vec<_> = fs::read_dir(root.path())
        .expect("list")
        .filter_map(Result::ok)
        .map(|entry| entry.file_name())
        .filter(|name| name != "node-0")
        .collect();
    assert!(leftovers.is_empty(), "nothing was written: {leftovers:?}");
}

#[test]
fn given_two_volumes_when_staging_across_them_should_record_the_placement() {
    let root = TempDir::new().expect("root");
    let source = data_tree(root.path());
    let shared = Path::new(SHARED_MEMORY);
    let other_volume = shared.is_dir()
        && fs::metadata(shared).expect("shared memory").dev()
            != fs::metadata(root.path()).expect("root").dev();
    if !other_volume {
        eprintln!("no second filesystem at {SHARED_MEMORY}, only the local placement is checked");
    }
    let remote = TempDir::new_in(if other_volume { shared } else { root.path() }).expect("remote");
    let local = root.path().join("generation-local");
    let across = remote.path().join("generation-remote");

    let staged_local =
        stage(&request(&source, &local), |_| ControlFlow::Continue(())).expect("local");
    let staged_across =
        stage(&request(&source, &across), |_| ControlFlow::Continue(())).expect("across");

    assert_eq!(staged_local.manifest.placement, Placement::Local);
    let expected = if other_volume {
        Placement::CrossVolume
    } else {
        Placement::Local
    };
    assert_eq!(staged_across.manifest.placement, expected);
    assert_eq!(snapshot(&across), snapshot(&source));
}

fn request(source: &Path, generation: &Path) -> StagingRequest {
    StagingRequest {
        source: source.to_path_buf(),
        generation: generation.to_path_buf(),
        reserve: 0,
        quota: None,
    }
}

/// A small data directory: nested files, a WAL body linked from a partition and a relative link.
fn data_tree(root: &Path) -> PathBuf {
    let source = root.join("node-0");
    fs::create_dir_all(source.join("metadata")).expect("metadata");
    fs::create_dir_all(source.join("partitions/0")).expect("partition");
    fs::write(source.join("storage.identity"), [7_u8; 47]).expect("identity");
    fs::write(source.join("metadata/snapshot.bin"), vec![1_u8; 10_000]).expect("snapshot");
    fs::write(source.join("metadata/journal.wal"), b"metadata prepares").expect("wal");
    fs::hard_link(
        source.join("metadata/journal.wal"),
        source.join("partitions/0/journal.wal"),
    )
    .expect("hard link");
    fs::write(source.join("partitions/0/00000.log"), vec![2_u8; 5000]).expect("segment");
    fs::set_permissions(
        source.join("partitions/0/00000.log"),
        fs::Permissions::from_mode(0o600),
    )
    .expect("mode");
    symlink("metadata", source.join("current")).expect("link");
    source
}

/// Every path below `root` with its bytes or link text.
fn snapshot(root: &Path) -> BTreeMap<String, Vec<u8>> {
    scan_paths(root)
        .expect("scan")
        .into_iter()
        .map(|relative| {
            let path = root.join(&relative);
            let metadata = fs::symlink_metadata(&path).expect("metadata");
            let content = if metadata.file_type().is_symlink() {
                fs::read_link(&path)
                    .expect("link")
                    .into_os_string()
                    .into_encoded_bytes()
            } else if metadata.is_file() {
                fs::read(&path).expect("read")
            } else {
                Vec::new()
            };
            (relative, content)
        })
        .collect()
}

fn truncate_by(path: &Path, bytes: u64) {
    let file = OpenOptions::new().write(true).open(path).expect("open");
    let length = file.metadata().expect("metadata").len();
    file.set_len(length - bytes).expect("truncate");
}

#[test]
fn given_progress_left_after_publication_when_reopening_should_clean_it_up() {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    let generation = root.path().join("generation");
    let requested = request(&source, &generation);
    let _staged = stage(&requested, |_| ControlFlow::Continue(())).unwrap();
    let paths = Paths::of(&generation);
    write_record(
        &paths.plan,
        &CopyPlan {
            inventory: scan(&source).unwrap(),
            directory: directory_identity(&generation).unwrap(),
            temporary: PathBuf::new(),
        },
    )
    .unwrap();
    fs::write(&paths.progress, b"leftover").unwrap();
    let _reopened = stage(&requested, |_| ControlFlow::Continue(())).unwrap();
    assert!(!paths.plan.exists() && !paths.progress.exists());
}

#[test]
fn given_a_record_larger_than_one_frame_when_reopening_should_check_every_frame() {
    let root = TempDir::new().unwrap();
    let path = root.path().join("manifest");
    let data = vec![42; MAX_FRAME_BYTES + 100];
    write_framed(&path, &data).unwrap();
    let mut bytes = fs::read(&path).unwrap();
    assert_eq!(record_bytes(&path, &bytes).unwrap(), data);
    *bytes.last_mut().unwrap() ^= 1;
    assert!(matches!(
        record_bytes(&path, &bytes),
        Err(StagingError::TornManifest(_))
    ));
}

#[test]
fn given_an_absolute_link_back_to_the_source_when_staging_should_refuse_it() {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    symlink(source.join("metadata"), source.join("absolute")).unwrap();
    assert!(matches!(
        backup_bytes(&source),
        Err(StagingError::SymlinkOutside { .. })
    ));
}

#[test]
fn given_a_verified_backup_when_making_a_rehearsal_copy_should_keep_the_layout_without_staging_records()
 {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    let generation = root.path().join("backup");
    let staged = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    )
    .unwrap();
    let target = root.path().join("rehearsal");
    rehearsal_copy(&generation, staged.digest, &target).unwrap();
    verify_tree(&target, &staged.manifest).unwrap();
    assert!(!Paths::of(&target).plan.exists());
    assert!(!Paths::of(&target).progress.exists());
}

#[test]
fn given_a_link_traversed_before_parent_when_staging_should_refuse_an_escape() {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    symlink(".", source.join("b")).unwrap();
    symlink("b/..", source.join("a")).unwrap();
    assert!(matches!(
        backup_bytes(&source),
        Err(StagingError::SymlinkOutside { .. })
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn given_an_unsupported_attribute_when_scanning_should_name_it() {
    let root = TempDir::new().unwrap();
    match rustix::fs::lsetxattr(
        root.path(),
        "user.iggy-test",
        b"data",
        rustix::fs::XattrFlags::empty(),
    ) {
        Err(rustix::io::Errno::NOTSUP) => return,
        result => result.unwrap(),
    }
    let failure = backup_bytes(root.path()).unwrap_err().to_string();
    assert!(failure.contains("user.iggy-test"), "{failure}");
}

#[cfg(target_os = "linux")]
#[test]
fn given_selinux_when_checking_attributes_should_allow_only_the_host_label() {
    let path = Path::new("backup");
    check_attributes(path, b"security.selinux\0").unwrap();
    let failure =
        check_attributes(path, b"security.selinux\0system.posix_acl_default\0").unwrap_err();
    assert!(
        matches!(failure, StagingError::UnsupportedAttribute { name, .. } if name=="system.posix_acl_default")
    );
}

#[test]
fn given_occupied_staging_paths_when_copying_should_preserve_unowned_data() {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    let generation = root.path().join("copy");
    let paths = Paths::of(&generation);
    fs::create_dir(&paths.staging).unwrap();
    let marker = paths.staging.join("existing");
    fs::write(&marker, b"unrelated").unwrap();
    for input in [&paths.staging, &source] {
        assert!(stage(&request(input, &generation), |_| ControlFlow::Continue(())).is_err());
        assert_eq!(fs::read(&marker).unwrap(), b"unrelated");
    }
}

#[test]
fn given_a_replaced_temporary_tree_when_resuming_should_preserve_the_replacement() {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    let generation = root.path().join("copy");
    let paths = Paths::of(&generation);
    let request = request(&source, &generation);
    let _interrupted = stage(&request, |_| ControlFlow::Break(()));
    fs::rename(&paths.staging, root.path().join("interrupted")).unwrap();
    fs::create_dir(&paths.staging).unwrap();
    let marker = paths.staging.join("storage.identity");
    fs::write(&marker, b"unrelated").unwrap();
    assert!(stage(&request, |_| ControlFlow::Continue(())).is_err());
    assert_eq!(fs::read(marker).unwrap(), b"unrelated");
}

#[test]
fn given_a_link_that_reenters_the_source_when_staging_should_refuse_before_copy() {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    symlink("../node-0/metadata", source.join("escape")).unwrap();
    assert!(matches!(
        backup_bytes(&source),
        Err(StagingError::SymlinkOutside { .. })
    ));
    assert!(
        stage(&request(&source, &root.path().join("copy")), |_| {
            ControlFlow::Continue(())
        })
        .is_err()
    );
}

#[test]
fn given_an_incomplete_copy_when_resuming_should_reclaim_partial_bytes_before_checking_capacity() {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    let generation = root.path().join("copy");
    let mut request = request(&source, &generation);
    let _interrupted = stage(&request, |_| ControlFlow::Break(()));
    let partial = Paths::of(&generation).staging.join("storage.identity");
    fs::write(&partial, b"partial").unwrap();
    request.reserve = u64::MAX;
    assert!(matches!(
        stage(&request, |_| ControlFlow::Continue(())),
        Err(StagingError::InsufficientSpace { .. })
    ));
    assert!(!partial.exists());
}

#[test]
fn given_read_only_directories_when_staging_and_rehearsing_should_preserve_their_contents_and_modes()
 {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    let generation = root.path().join("backup");
    let rehearsal = root.path().join("rehearsal");
    for directory in ["partitions/0", "partitions"] {
        fs::set_permissions(source.join(directory), fs::Permissions::from_mode(0o555)).unwrap();
    }

    let staged = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    )
    .unwrap();
    verify_tree(&generation, &staged.manifest).unwrap();
    rehearsal_copy(&generation, staged.digest, &rehearsal).unwrap();
    verify_tree(&rehearsal, &staged.manifest).unwrap();

    for tree in [source, generation, rehearsal] {
        for directory in ["partitions", "partitions/0"] {
            let path = tree.join(directory);
            assert_eq!(fs::metadata(&path).unwrap().mode() & MODE_BITS, 0o555);
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
}

#[test]
fn given_a_plan_written_before_rename_when_staging_should_resume_the_recorded_directory() {
    let root = TempDir::new().unwrap();
    let source = data_tree(root.path());
    let generation = root.path().join("copy");
    let paths = Paths::of(&generation);
    let temporary = TempDir::new_in(root.path()).unwrap();
    let directory = directory_identity(temporary.path()).unwrap();
    write_record(
        &paths.plan,
        &CopyPlan {
            inventory: scan(&source).unwrap(),
            directory,
            temporary: temporary.path().to_owned(),
        },
    )
    .unwrap();
    let staged = stage(
        &request(&source, &generation),
        |_| ControlFlow::Continue(()),
    )
    .unwrap();
    assert_eq!(directory_identity(&generation).unwrap(), directory);
    verify_tree(&generation, &staged.manifest).unwrap();
    assert!(!paths.plan.exists() && !temporary.path().exists());
}
