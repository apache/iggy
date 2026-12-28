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

#[tokio::test]
async fn given_a_marker_path_that_cannot_be_written_when_sealing_should_stop_while_the_source_takes_writes()
 {
    let directory = tempdir().expect("directory");
    let source = spread_source(directory.path());
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let mut world = Fake {
        source_directories: data_directories(&source),
        ..Fake::default()
    };
    let lost = directory.path().join("disk-2");
    fs::remove_dir(&lost).expect("lose a disk");
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Io { ref path, .. }) if path.starts_with(&lost)
    ));
    assert!(
        journal
            .state()
            .open_plan()
            .expect("plan")
            .seal_intent()
            .is_none(),
        "the source still takes writes"
    );
    fs::create_dir(&lost).expect("replace the disk");
    drive(&mut journal, &mut world, false)
        .await
        .expect("complete");
    for slot in &source.slots {
        let marker = grant_marker(&slot.data_directory);
        assert!(marker.exists());
        assert!(!marker.with_added_extension("probe").exists());
    }
}

#[tokio::test]
async fn given_a_disk_that_loses_its_marker_path_after_the_seal_when_granting_should_open_on_the_other_markers()
 {
    let directory = tempdir().expect("directory");
    let source = spread_source(directory.path());
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let mut world = Fake {
        fail: Some(Effect::Fence),
        source_directories: data_directories(&source),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    fs::remove_dir(directory.path().join("disk-1")).expect("lose a disk after the seal");
    drive(&mut journal, &mut world, false)
        .await
        .expect("open on the other markers");
    let plan = journal.state().latest_plan().expect("plan");
    assert_eq!(plan.terminal, Some(Terminal::Completed));
    assert_eq!(world.opens, 1);
    let marker = grant_marker(&source.slots[0].data_directory);
    assert!(matches!(
        ensure_available(&source),
        Err(MigrationError::GrantRecorded { id, marker: ref path })
            if id == plan.plan.id && *path == marker
    ));
}

#[tokio::test]
async fn given_no_marker_path_left_after_the_seal_when_granting_should_stop_before_the_destination_opens()
 {
    let directory = tempdir().expect("directory");
    let source = spread_source(directory.path());
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let mut world = Fake {
        fail: Some(Effect::Fence),
        source_directories: data_directories(&source),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    for id in 0..3 {
        fs::remove_dir(directory.path().join(format!("disk-{id}"))).expect("lose every disk");
    }
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Io { .. })
    ));
    let plan = journal.state().open_plan().expect("plan");
    assert!(plan.granted());
    assert!(plan.outstanding_migration().is_none());
    assert_eq!(world.opens, 0);
    fs::create_dir(directory.path().join("disk-2")).expect("replace one disk");
    drive(&mut journal, &mut world, false)
        .await
        .expect("complete");
    assert_eq!(world.opens, 1);
}

#[tokio::test]
async fn given_a_certified_grant_when_every_marker_path_is_lost_should_resume_on_the_recorded_marker()
 {
    let directory = tempdir().expect("directory");
    let source = spread_source(directory.path());
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let mut world = Fake {
        fail: Some(Effect::Open),
        source_directories: data_directories(&source),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    let plan = journal.state().open_plan().expect("plan");
    assert!(!plan.needs_certificate(), "the grant is certified");
    for id in 0..3 {
        fs::remove_dir_all(directory.path().join(format!("disk-{id}"))).expect("lose every disk");
    }
    drive(&mut journal, &mut world, false)
        .await
        .expect("resume on the marker the journal recorded");
    assert_eq!(world.opens, 1);
    assert_eq!(
        journal.state().latest_plan().expect("plan").terminal,
        Some(Terminal::Completed)
    );
}

#[tokio::test]
async fn given_durable_markers_when_driving_past_the_grant_should_not_write_them_again() {
    let directory = tempdir().expect("directory");
    let source = spread_source(directory.path());
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let removed = grant_marker(&source.slots[0].data_directory);
    let mut world = Fake {
        source_directories: data_directories(&source),
        remove_at: Some((Effect::Attest, removed.clone())),
        ..Fake::default()
    };
    drive(&mut journal, &mut world, false)
        .await
        .expect("complete");
    assert_eq!(world.opens, 1);
    assert!(
        !removed.exists(),
        "the steps after the first durable write leave the markers alone"
    );
    for slot in &source.slots[1..] {
        assert!(grant_marker(&slot.data_directory).exists());
    }
}

#[tokio::test]
async fn given_a_journal_copy_from_before_the_grant_when_starting_a_restored_voter_should_refuse_it()
 {
    let directory = tempdir().expect("directory");
    let mut source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    source.slots = (0..3)
        .map(|id| {
            let mut slot = voter(id, directory.path());
            slot.data_directory = directory.path().join(format!("source-{id}"));
            fs::create_dir(&slot.data_directory).expect("data directory");
            write_identity(&slot.data_directory, id, 11 + u128::from(id));
            slot
        })
        .collect();
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    for (deployment, uid) in [
        (&source, plan.plan.source.uid),
        (&target, plan.plan.target.uid),
    ] {
        reserve(
            journal.directory(),
            plan,
            &mut lock(deployment).expect("lock"),
            uid,
        )
        .expect("reserve");
    }
    let copy = directory.path().join("source-copy");
    copy_directory(&source.journal, &copy);
    let mut world = Fake {
        source_directories: data_directories(&source),
        ..Fake::default()
    };
    drive(&mut journal, &mut world, false)
        .await
        .expect("complete");
    let id = journal.state().latest_plan().expect("plan").plan.id;
    drop(journal);
    fs::remove_dir_all(&source.journal).expect("damaged journal");
    fs::rename(&copy, &source.journal).expect("copy from between reservation and grant");
    assert!(matches!(
        ensure_voter_start(&source, NodeSlot(0)),
        Err(MigrationError::GrantRecorded { id: granted, .. }) if granted == id
    ));
}

#[test]
fn given_an_unreadable_marker_of_another_voter_when_starting_a_voter_should_refuse_only_that_voter()
{
    let directory = tempdir().expect("directory");
    let source = spread_source(directory.path());
    let unreadable = grant_marker(&source.slots[1].data_directory);
    fs::create_dir(&unreadable).expect("a marker path that cannot be read");
    ensure_voter_start(&source, NodeSlot(0)).expect("a healthy voter starts");
    assert!(matches!(
        ensure_voter_start(&source, NodeSlot(1)),
        Err(MigrationError::Io { ref path, .. }) if *path == unreadable
    ));
    assert!(matches!(
        ensure_available(&source),
        Err(MigrationError::Io { ref path, .. }) if *path == unreadable
    ));
}

/// A source deployment whose three voters keep their data directories on
/// separate parents, so a test can take one marker path away.
fn spread_source(directory: &Path) -> Deployment {
    let mut source = deployment(directory, "source");
    source.slots = (0..3)
        .map(|id| {
            let mut slot = voter(id, directory);
            let disk = directory.join(format!("disk-{id}"));
            fs::create_dir(&disk).expect("disk");
            slot.data_directory = disk.join("data");
            slot
        })
        .collect();
    drop(lock(&source).expect("deployment journal"));
    source
}

fn data_directories(deployment: &Deployment) -> Vec<PathBuf> {
    deployment
        .slots
        .iter()
        .map(|slot| slot.data_directory.clone())
        .collect()
}
