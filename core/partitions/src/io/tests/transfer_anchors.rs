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

use std::{fs, io};

use futures::channel::oneshot;
use futures::future::{Either, pending, select};

use crate::io::{TransferFileJob, TransferFileResult};
use crate::segment_anchor::{SegmentAnchor, anchor_path, read_anchor};
use crate::segment_chain::chain_path;
use crate::state_transfer::{
    DIRECTORY_SYNC_CALLS, PartitionInstallError, STAGING_SUFFIX, fsync_dir,
};

const OLD_CHAIN: &[u8] = b"old chain";
const NEW_CHAIN: &[u8] = b"new chain";

fn anchors() -> [SegmentAnchor; 3] {
    [0, 10, 20].map(|start| SegmentAnchor {
        planted_start: start + 10,
        sealed_start: start,
        sealed_end: start + 3,
    })
}

async fn sweep(
    directory: &str,
    anchors: &[SegmentAnchor],
    sync_directory: impl AsyncFnMut(&str) -> io::Result<()>,
) -> Result<(), PartitionInstallError> {
    let result = TransferFileJob::sweep(
        &crate::WalStorage::default(),
        directory.to_owned(),
        vec![],
        false,
        Vec::new(),
        crate::state_transfer::InstallSidecarSweep::default(),
        Some(NEW_CHAIN.to_vec()),
        crate::io::InstallProofs {
            anchors: anchors.to_vec(),
            local_expiry: crate::io::InstallLocalExpiry::Clear,
            retained_front: None,
        },
        sync_directory,
    )
    .await;
    let TransferFileResult::Swept(outcome) = result else {
        panic!("expected a finished sweep");
    };
    outcome.map(|_| ())
}

async fn assert_anchors(directory: &str, anchors: &[SegmentAnchor]) {
    for &anchor in anchors {
        assert_eq!(
            read_anchor(directory, anchor.planted_start).await.unwrap(),
            Some(anchor)
        );
    }
}

#[compio::test]
async fn given_gap_anchors_when_sweeping_should_sync_all_names_once_before_replacing_the_chain() {
    let records = anchors();
    for batch in [&records[..0], &records[..1], &records[..]] {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().to_str().unwrap();
        let chain = chain_path(directory);
        fs::write(&chain, OLD_CHAIN).unwrap();
        let mut syncs = Vec::new();
        let before = DIRECTORY_SYNC_CALLS.get();
        sweep(directory, batch, async |path: &str| {
            assert_anchors(path, batch).await;
            syncs.push(fs::read(&chain)?);
            fsync_dir(path).await
        })
        .await
        .unwrap();
        assert_eq!(DIRECTORY_SYNC_CALLS.get() - before, syncs.len());
        if batch.is_empty() {
            assert_eq!(syncs, [NEW_CHAIN]);
        } else {
            assert_eq!(syncs, [OLD_CHAIN, NEW_CHAIN]);
        }
    }
}

#[compio::test]
async fn given_a_failed_anchor_rename_when_retrying_should_finish_the_batch_before_the_chain() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().to_str().unwrap();
    let records = anchors();
    let chain = chain_path(directory);
    fs::write(&chain, OLD_CHAIN).unwrap();
    let blocked = anchor_path(directory, records[1].planted_start);
    fs::create_dir(&blocked).unwrap();

    assert!(matches!(
        sweep(directory, &records, fsync_dir).await,
        Err(PartitionInstallError::SwapIo { .. })
    ));
    assert_anchors(directory, &records[..1]).await;
    let staging = format!("{blocked}{STAGING_SUFFIX}");
    assert_eq!(fs::read(&staging).unwrap(), records[1].to_bytes());
    assert_eq!(
        read_anchor(directory, records[2].planted_start)
            .await
            .unwrap(),
        None
    );
    assert_eq!(fs::read(&chain).unwrap(), OLD_CHAIN);

    fs::remove_dir(blocked).unwrap();
    sweep(directory, &records, fsync_dir).await.unwrap();
    assert_anchors(directory, &records).await;
    assert!(!fs::exists(&staging).unwrap());
    assert_eq!(fs::read(chain).unwrap(), NEW_CHAIN);
}

#[compio::test]
async fn given_a_failed_directory_sync_when_retrying_should_sync_visible_anchors_again() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().to_str().unwrap();
    let records = anchors();
    let chain = chain_path(directory);
    fs::write(&chain, OLD_CHAIN).unwrap();

    for _ in 0..2 {
        let result = sweep(directory, &records, async |_: &str| {
            Err(io::ErrorKind::Interrupted.into())
        })
        .await;
        assert!(matches!(
            result,
            Err(PartitionInstallError::SwapIo { source, .. })
                if source.kind() == io::ErrorKind::Interrupted
        ));
        assert_anchors(directory, &records).await;
        assert_eq!(fs::read(&chain).unwrap(), OLD_CHAIN);
    }
    sweep(directory, &records, fsync_dir).await.unwrap();
    assert_eq!(fs::read(chain).unwrap(), NEW_CHAIN);
}

#[compio::test]
async fn given_a_pending_anchor_sync_when_cancelled_should_leave_the_previous_chain_in_place() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().to_str().unwrap();
    let records = anchors();
    let chain = chain_path(directory);
    fs::write(&chain, OLD_CHAIN).unwrap();

    let (reached, waiting) = oneshot::channel();
    let mut reached = Some(reached);
    let attempt = sweep(directory, &records, async |_: &str| {
        reached.take().unwrap().send(()).unwrap();
        pending().await
    });
    let Either::Right((Ok(()), interrupted)) = select(Box::pin(attempt), waiting).await else {
        panic!("sweep ended before reaching the anchor sync");
    };
    drop(interrupted);
    assert_anchors(directory, &records).await;
    assert_eq!(fs::read(&chain).unwrap(), OLD_CHAIN);
    sweep(directory, &records, fsync_dir).await.unwrap();
    assert_eq!(fs::read(chain).unwrap(), NEW_CHAIN);
}
