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

#[test]
fn given_a_signing_key_record_when_reading_should_refuse_legacy_torn_foreign_and_unknown_records() {
    let directory = tempdir().expect("directory");
    let journal = accepted(directory.path());
    let transfer = journal.state().open_plan().expect("plan").plan.clone();
    let path = directory.path().join(format!("{}.key", transfer.id));
    let record = fs::read(&path).expect("record");
    assert_eq!(
        fs::metadata(&path).expect("metadata").permissions().mode() & 0o777,
        0o600
    );
    let seed = signing_key(directory.path(), &transfer).expect("seed");
    assert_eq!(
        MigrationOpening::verification_key(&seed).expect("key"),
        transfer.verification_key
    );

    let other = MigrationId::generate().expect("id");
    let frame = |format: u32, id: MigrationId, key_seed: &[u8]| {
        let mut payload = format.to_le_bytes().to_vec();
        payload.extend_from_slice(&u128::from(id).to_le_bytes());
        payload.extend_from_slice(key_seed);
        encode_frame(&payload).expect("frame")
    };
    let payload = single_frame(&record).expect("payload").to_vec();
    let seed_bytes = &payload[payload.len() - 32..];
    let mut damaged = record.clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    for (case, bytes, reason) in [
        ("legacy raw seed", seed_bytes.to_vec(), "torn"),
        ("torn record", record[..record.len() - 1].to_vec(), "torn"),
        ("damaged record", damaged, "torn"),
        (
            "unknown format",
            frame(KEY_FORMAT + 1, transfer.id, seed_bytes),
            "unknown format",
        ),
        (
            "another migration",
            frame(KEY_FORMAT, other, seed_bytes),
            "another migration",
        ),
        (
            "another key",
            frame(KEY_FORMAT, transfer.id, &[9; 32]),
            "does not match",
        ),
    ] {
        fs::write(&path, bytes).expect("write");
        assert!(
            matches!(
                signing_key(directory.path(), &transfer),
                Err(MigrationError::Changed(text)) if text.contains(reason)
            ),
            "{case}"
        );
    }
    fs::write(&path, &record).expect("restore");
    assert_eq!(
        *signing_key(directory.path(), &transfer).expect("seed again"),
        *seed
    );
}

#[tokio::test]
async fn given_a_revocation_record_when_reading_should_track_delivery_and_fail_closed_on_damage() {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Seal),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    drive(&mut journal, &mut world, true).await.expect("abort");
    let plan = journal.state().latest_plan().expect("plan");
    assert_eq!(plan.terminal, Some(Terminal::Cancelled));
    let signature = MigrationSignature::from([3; 64]);
    assert!(!revocation_pending(directory.path(), plan).expect("none"));

    write_revocation(directory.path(), plan, RevocationState::Pending, signature).expect("pending");
    assert!(revocation_pending(directory.path(), plan).expect("pending"));
    let record = read_revocation(directory.path(), plan)
        .expect("read")
        .expect("record");
    assert_eq!(record.signature, Some(signature));
    write_revocation(
        directory.path(),
        plan,
        RevocationState::Delivered,
        signature,
    )
    .expect("delivered");
    assert!(!revocation_pending(directory.path(), plan).expect("delivered"));

    write_revocation(
        directory.path(),
        plan,
        RevocationState::Discarded,
        signature,
    )
    .expect("discarded");
    assert!(!revocation_pending(directory.path(), plan).expect("discarded"));
    assert_eq!(
        read_revocation(directory.path(), plan)
            .expect("read discarded")
            .expect("record")
            .state,
        RevocationState::Discarded
    );

    let path = directory
        .path()
        .join(format!("g{}.revocation", plan.generation.0));
    let valid = fs::read(&path).expect("record");
    let encoded = |revocation: &Revocation| {
        encode_frame(&serde_json::to_vec(revocation).expect("json")).expect("frame")
    };
    for (case, bytes) in [
        (
            "legacy signature file",
            serde_json::to_vec(&signature).expect("json"),
        ),
        ("torn record", valid[..valid.len() - 1].to_vec()),
        (
            "unknown format",
            encoded(&Revocation {
                format: REVOCATION_FORMAT + 1,
                ..record.clone()
            }),
        ),
        (
            "another migration",
            encoded(&Revocation {
                migration: MigrationId::generate().expect("id"),
                ..record.clone()
            }),
        ),
        (
            "another generation",
            encoded(&Revocation {
                generation: PlanGeneration(plan.generation.0 + 1),
                ..record.clone()
            }),
        ),
        (
            "another destination operation",
            encoded(&Revocation {
                operation: Some(20),
                ..record
            }),
        ),
    ] {
        fs::write(&path, bytes).expect("write");
        assert!(
            matches!(
                revocation_pending(directory.path(), plan),
                Err(MigrationError::Changed(_) | MigrationError::Codec(_))
            ),
            "{case}"
        );
    }
}

#[tokio::test]
async fn given_a_lost_close_reply_when_cancelling_offline_should_keep_pending_revocation_by_request_id_and_key()
 {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Close),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    let close_request = journal
        .state()
        .open_plan()
        .expect("open plan")
        .dispatched_close_request()
        .expect("close dispatched");
    drive(&mut journal, &mut world, true).await.expect("abort");
    let plan = journal.state().latest_plan().expect("plan");
    assert_eq!(plan.terminal, Some(Terminal::Cancelled));
    assert!(plan.target_operation().is_err());
    assert!(revocation_pending(directory.path(), plan).expect("pending"));
    let record = read_revocation(directory.path(), plan)
        .expect("read")
        .expect("record");
    assert_eq!(record.operation, None);
    assert_eq!(record.close_request, Some(close_request));
    assert_eq!(record.signature, None);
    assert_eq!(record.state, RevocationState::Pending);
    assert!(signing_key(directory.path(), &plan.plan).is_ok());
}

#[tokio::test]
async fn given_a_crash_before_or_after_key_deletion_when_resuming_should_finish_once_without_the_key()
 {
    for (case, world) in [
        (
            "crash before the key is deleted",
            Fake {
                fail: Some(Effect::Verify),
                ..Fake::default()
            },
        ),
        (
            "crash after the key is deleted",
            Fake {
                fail_release: true,
                ..Fake::default()
            },
        ),
    ] {
        let mut world = world;
        let directory = tempdir().expect("directory");
        let mut journal = accepted(directory.path());
        let id = journal.state().open_plan().expect("plan").plan.id;
        let path = directory.path().join(format!("{id}.key"));
        assert!(
            matches!(
                drive(&mut journal, &mut world, false).await,
                Err(MigrationError::Pending)
            ),
            "{case}"
        );
        assert_eq!(path.exists(), !world.fail_release, "{case}");
        world.fail_release = false;
        drop(journal);
        let (mut reopened, _) = Journal::open(directory.path()).expect("reopen");
        drive(&mut reopened, &mut world, false)
            .await
            .expect("resume");
        assert!(!path.exists(), "{case}");
        assert_eq!(world.opens, 1, "{case}");
        assert_eq!(
            terminal(&reopened).expect("terminal"),
            Terminal::Completed,
            "{case}"
        );
    }
}
