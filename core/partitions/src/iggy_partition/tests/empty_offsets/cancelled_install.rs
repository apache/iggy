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
use crate::IggyPartitions;
use crate::state_transfer::ConsumerOffsetsWire;
use server_common::sharding::ShardId;

fn offer(receiver: &IggyPartition<RecordingBus>, offsets: &[(u32, u64)]) -> Vec<u8> {
    ConsumerOffsetsWire {
        dedup_capacity: receiver.dedup().capacity(),
        external_groups: offsets.to_vec(),
        ..Default::default()
    }
    .encode()
}

#[compio::test]
async fn given_cancelled_offset_cleanup_when_retrying_should_settle_before_reusing_the_id() {
    let (directory, mut receiver) = transfer_receiver();
    let config = repair_config();
    let offsets = directory.path().join("offsets/external_groups");
    let orphan = offsets.join("41.tmp");
    let first = offer(&receiver, &[(41, 61)]);
    let second = offer(&receiver, &[(42, 62)]);
    let third = offer(&receiver, &[(41, 63), (43, 64)]);

    receiver
        .queue_state_transfer_install(1, Vec::new(), &first, 0)
        .unwrap();
    let crate::PartitionIoStep::Ready(old_plan) = Box::pin(receiver.resume_io(&config)).await
    else {
        panic!("the first offer must stage its offset");
    };
    let mut install = Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &first));
    assert!(futures::poll!(install.as_mut()).is_pending());
    drop(install);
    receiver.settle_inline_install_io().await;
    assert!(orphan.is_file());

    let (started, release, finished) =
        crate::io::test_file_op::hold(orphan.to_str().unwrap().to_owned(), 0);
    let mut retry = Box::pin(receiver.install_state_transfer(&config, 2, Vec::new(), &second));
    assert!(matches!(
        futures::future::select(started, retry.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(retry);
    assert!(receiver.capture_io(old_plan, &config).unwrap().is_none());
    assert!(!receiver.writers_idle());
    assert!(offsets.join("42.tmp").is_file());

    let mut retry = Box::pin(receiver.install_state_transfer(&config, 3, Vec::new(), &third));
    assert!(futures::poll!(retry.as_mut()).is_pending());
    drop(retry);
    release.send(()).unwrap();
    finished.await.unwrap();
    Box::pin(receiver.install_state_transfer(&config, 3, Vec::new(), &third))
        .await
        .unwrap();
    assert!(receiver.writers_idle());
    for (id, value) in [(41, 63), (43, 64)] {
        assert_eq!(receiver.external_group_offset(id), Some(value));
        assert_eq!(
            std::fs::read(offsets.join(id.to_string())).unwrap(),
            crate::offset_storage::encode_offset_record(value)
        );
        assert!(!offsets.join(format!("{id}.tmp")).exists());
    }
    assert!(!offsets.join("42.tmp").exists());
    assert!(!offsets.join("42").exists());
}

#[compio::test]
async fn given_a_failed_orphan_unlink_when_installing_should_commit_and_retry_the_unlink_later() {
    let (directory, mut receiver) = transfer_receiver();
    let config = repair_config();
    let offsets = directory.path().join("offsets/external_groups");
    let orphan = offsets.join("99.tmp");
    std::fs::write(&orphan, []).unwrap();
    let incoming = offer(&receiver, &[(42, 62)]);
    let (started, release, finished) =
        crate::io::test_file_op::hold(orphan.to_str().unwrap().to_owned(), 0);
    let mut install = Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &incoming));
    assert!(matches!(
        futures::future::select(started, install.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    std::fs::remove_file(&orphan).unwrap();
    std::fs::create_dir(&orphan).unwrap();
    release.send(()).unwrap();
    finished.await.unwrap();
    install.await.unwrap();
    assert!(orphan.is_dir());
    assert_eq!(receiver.external_group_offset(42), Some(62));
    assert_eq!(
        std::fs::read(offsets.join("42")).unwrap(),
        crate::offset_storage::encode_offset_record(62)
    );
    assert_eq!(
        receiver.stranded_consumer_offset_count(ConsumerKind::ExternalGroup),
        0
    );

    std::fs::remove_dir(&orphan).unwrap();
    std::fs::write(&orphan, []).unwrap();
    receiver.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    receiver
        .queue_state_transfer_install(2, Vec::new(), &incoming, 0)
        .unwrap();
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert!(!orphan.exists());
    assert!(!offsets.join("42.tmp").exists());
    assert_eq!(receiver.external_group_offset(42), Some(62));
}

#[compio::test]
async fn given_an_unmounted_receiver_when_draining_should_wait_for_its_cancelled_unlink() {
    let (directory, mut receiver) = transfer_receiver();
    let config = repair_config();
    let offsets = directory.path().join("offsets/external_groups");
    let orphan = offsets.join("99.tmp");
    std::fs::write(&orphan, []).unwrap();
    let incoming = offer(&receiver, &[(42, 62)]);
    let (started, release, finished) =
        crate::io::test_file_op::hold(orphan.to_str().unwrap().to_owned(), 0);
    let mut install = Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &incoming));
    assert!(matches!(
        futures::future::select(started, install.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(install);
    let teardown = receiver.capture_teardown();
    drop(receiver);
    let mut drain = Box::pin(teardown.clone().drain());
    assert!(futures::poll!(drain.as_mut()).is_pending());
    drop(drain);
    let mut drain = Box::pin(teardown.drain());
    assert!(futures::poll!(drain.as_mut()).is_pending());
    release.send(()).unwrap();
    finished.await.unwrap();
    drain.await.unwrap();
    assert!(!orphan.exists());
    assert!(offsets.join("42.tmp").is_file());
    assert!(!offsets.join("42").exists());
}

#[compio::test]
async fn given_a_cancelled_install_when_mounted_should_finish_the_original_offer() {
    let (directory, mut receiver) = transfer_receiver();
    let config = repair_config();
    let offsets = directory.path().join("offsets/external_groups");
    let orphan = offsets.join("99.tmp");
    std::fs::write(&orphan, []).unwrap();
    let incoming = offer(&receiver, &[(42, 62)]);
    let (started, release, finished) =
        crate::io::test_file_op::hold(orphan.to_str().unwrap().to_owned(), 0);
    let mut install = Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &incoming));
    assert!(matches!(
        futures::future::select(started, install.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(install);

    let (notified, mut wake) = futures::channel::mpsc::unbounded();
    let namespace = receiver.namespace();
    let partitions = IggyPartitions::new(ShardId::new(0), config);
    partitions.set_io_notifier(
        Rc::new(move |_, _| notified.unbounded_send(()).unwrap()),
        crate::largest_legal_job_charge().unwrap(),
    );
    partitions.insert(namespace, receiver);
    let receiver = partitions.get_io_owner(&namespace).unwrap();
    wake.try_recv().unwrap();
    assert!(matches!(
        Box::pin(receiver.resume_io(partitions.config())).await,
        crate::PartitionIoStep::Pending
    ));
    assert!(!receiver.needs_io_retry());
    release.send(()).unwrap();
    finished.await.unwrap();
    futures::StreamExt::next(&mut wake).await.unwrap();
    Box::pin(finish_install_io(receiver)).await.unwrap();
    assert!(receiver.writers_idle());
    assert_eq!(receiver.external_group_offset(42), Some(62));
    assert_eq!(
        std::fs::read(offsets.join("42")).unwrap(),
        crate::offset_storage::encode_offset_record(62)
    );
    assert!(!orphan.exists());
    assert!(!offsets.join("42.tmp").exists());
}
