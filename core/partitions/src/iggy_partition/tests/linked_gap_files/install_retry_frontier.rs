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
use futures::channel::oneshot;

fn empty_install_wire(next_offset: u64) -> ConsumerOffsetsWire {
    ConsumerOffsetsWire {
        next_offset,
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        ..Default::default()
    }
}

#[compio::test]
async fn given_a_queued_install_after_its_frontier_write_should_refuse_a_second_queue() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    receiver.io_notifier.borrow_mut().take();
    let directory = config.get_partition_path(1, 1, 0);
    let store = Rc::new(
        PingPongSuperblock::open(Path::new(&directory))
            .await
            .unwrap(),
    );
    receiver.set_superblock(Rc::clone(&store), None);
    receiver
        .queue_state_transfer_install(1, Vec::new(), &empty_install_wire(42).encode(), 0)
        .unwrap();
    for _ in 0..16 {
        if receiver.durable_offset_frontier.get() == 42 {
            break;
        }
        let step = Box::pin(receiver.resume_io(&config)).await;
        if let crate::PartitionIoStep::Ready(plan) = step {
            Box::pin(execute_partition_io_plan(&mut receiver, &config, plan)).await;
        } else {
            assert!(
                matches!(step, crate::PartitionIoStep::Progress),
                "the install stopped before its frontier write"
            );
        }
    }
    assert_eq!(receiver.durable_offset_frontier.get(), 42);
    assert_eq!(receiver.offset_frontier(), 0);
    let result =
        receiver.queue_state_transfer_install(1, Vec::new(), &empty_install_wire(41).encode(), 0);
    assert!(
        matches!(result, Err(PartitionInstallError::SwapIo { .. })),
        "{result:?}"
    );
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert_eq!(receiver.offset_frontier(), 42);
}

#[compio::test]
async fn given_a_retry_stopped_in_offset_staging_should_keep_the_established_install_frontier() {
    for (cached, fail_staging) in [(0, false), (0, true), (99, false)] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
        receiver.io_notifier.borrow_mut().take();
        let directory = config.get_partition_path(1, 1, 0);
        let store = PingPongSuperblock::open(Path::new(&directory))
            .await
            .unwrap();
        let recovered = recorded_state(cached, cached);
        if cached > 0 {
            store.write(&recovered.to_bytes()).await.unwrap();
        }
        receiver.set_superblock(Rc::new(store), Some(&recovered));
        assert!(receiver.persistence.is_none());
        let log = config.get_messages_path(1, 1, 0, 0);
        let (started, release, finished) = crate::io::test_file_op::hold(log, 0);
        let established = empty_install_wire(42).encode();
        let mut first =
            Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &established));
        assert!(matches!(
            futures::future::select(started, first.as_mut()).await,
            futures::future::Either::Left((Ok(()), _))
        ));
        drop(first);
        release.send(()).unwrap();
        finished.await.unwrap();
        receiver.settle_inline_install_io().await;

        let mut unestablished = empty_install_wire(43);
        unestablished.consumers.push((7, 1));
        let unestablished = unestablished.encode();
        let offset_dir = receiver
            .consumer_offsets_dir(ConsumerKind::Consumer)
            .unwrap()
            .to_owned();
        if fail_staging {
            std::fs::remove_dir(&offset_dir).unwrap();
            std::fs::write(&offset_dir, []).unwrap();
            let result =
                Box::pin(receiver.install_state_transfer(&config, 3, Vec::new(), &unestablished))
                    .await;
            assert!(
                matches!(
                    result,
                    Err(PartitionInstallError::ConvergeFailed { frontier: 42, .. })
                ),
                "{result:?}"
            );
            std::fs::remove_file(&offset_dir).unwrap();
            std::fs::create_dir(&offset_dir).unwrap();
        } else {
            let mut second =
                Box::pin(receiver.install_state_transfer(&config, 3, Vec::new(), &unestablished));
            std::future::poll_fn(|cx| {
                assert!(second.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(second);
            assert!(receiver.inline_install_io_pending());
        }

        let stale = empty_install_wire(41).encode();
        let result =
            Box::pin(receiver.install_state_transfer(&config, 2, Vec::new(), &stale)).await;
        assert!(
            matches!(
                result,
                Err(PartitionInstallError::OfferRewindsDurableData {
                    offer_next_offset: 41,
                    local_next_offset: 42,
                })
            ),
            "cached={cached} fail_staging={fail_staging}: {result:?}"
        );
        if !fail_staging {
            let result = receiver.queue_state_transfer_install(1, Vec::new(), &stale, 0);
            assert!(
                matches!(result, Err(PartitionInstallError::SwapIo { .. })),
                "queue replaced an active install: {result:?}"
            );
        }
        Box::pin(receiver.install_state_transfer(&config, 2, Vec::new(), &established))
            .await
            .unwrap();
        assert_eq!(receiver.offset_frontier(), 42);
    }
}

#[compio::test]
async fn given_a_commit_before_an_in_memory_frontier_when_installing_should_keep_serving() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    receiver.io_notifier.borrow_mut().take();
    let first = checksummed_segment_prepare(1, 0, 0, b"first");
    let held = checksummed_segment_prepare(2, first.header().checksum, 1, b"second");
    let expected = held.as_slice().to_vec();
    for prepare in [first, held] {
        receiver
            .log
            .journal()
            .inner
            .append(prepare.into_frozen())
            .await
            .unwrap();
    }
    let mut offsets = empty_install_wire(42);
    offsets.consumers.push((7, 1));
    receiver
        .queue_state_transfer_install(1, Vec::new(), &offsets.encode(), 0)
        .unwrap();
    // The queued file job stages the replacement, then two slices enter
    // Drain and Frontier. The latter has no superblock to write.
    let step = Box::pin(receiver.resume_io(&config)).await;
    let crate::PartitionIoStep::Ready(plan) = step else {
        panic!("expected staged offsets")
    };
    Box::pin(execute_partition_io_plan(&mut receiver, &config, plan)).await;
    for _ in 0..2 {
        assert!(matches!(
            Box::pin(receiver.resume_io(&config)).await,
            crate::PartitionIoStep::Progress
        ));
    }
    let offset = receiver
        .persisted_offset_path(ConsumerKind::Consumer, 7)
        .unwrap();
    let temp = format!(
        "{offset}{}",
        crate::offset_storage::OFFSET_REPLACEMENT_SUFFIX
    );
    assert!(Path::new(&temp).exists());
    receiver.consensus().advance_commit_max(2);
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::OfferErasesHeldOps {
                commit_op: 1,
                held_max: 2
            })
        ),
        "{outcome:?}"
    );
    assert!(!Path::new(&temp).exists());
    assert!(receiver.fatal().is_none());
    assert_eq!(
        receiver
            .log
            .journal()
            .inner
            .repair_entry(2)
            .unwrap()
            .as_slice(),
        expected
    );
    Box::pin(receiver.commit_journal(&config)).await;
    assert_eq!(receiver.consensus().commit_min(), 2);
}

#[compio::test]
async fn given_a_commit_during_retry_staging_when_refusing_should_preserve_the_prepare() {
    Box::pin(protect_prepare_after_live_unlink(true)).await;
}

#[compio::test]
async fn given_a_commit_after_live_unlink_when_installing_should_keep_the_original_prepare() {
    Box::pin(protect_prepare_after_live_unlink(false)).await;
}

async fn protect_prepare_after_live_unlink(retry_during_staging: bool) {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    receiver.io_notifier.borrow_mut().take();
    let held = checksummed_segment_prepare(4, 0, 2, b"kept for repair");
    let expected = held.as_slice().to_vec();
    receiver
        .log
        .journal()
        .inner
        .append(held.into_frozen())
        .await
        .unwrap();
    let log = config.get_messages_path(1, 1, 0, 0);
    let (entered, release, finished) = crate::io::test_file_op::hold(log, 0);
    let offsets = empty_install_wire(42).encode();
    let mut first = Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &offsets));
    assert!(matches!(
        futures::future::select(entered, first.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(first);
    release.send(()).unwrap();
    finished.await.unwrap();
    receiver.settle_inline_install_io().await;

    let offered = if retry_during_staging {
        let mut offsets = empty_install_wire(43);
        offsets.consumers.push((7, 1));
        let offsets = offsets.encode();
        let mut retry = Box::pin(receiver.install_state_transfer(&config, 3, Vec::new(), &offsets));
        std::future::poll_fn(|cx| {
            assert!(retry.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(retry);
        assert!(receiver.inline_install_io_pending());
        3
    } else {
        1
    };
    receiver.consensus().advance_commit_max(4);
    // Stop when the refusal is known, before its result is delivered.
    for _ in 0..64 {
        if receiver.fatal().is_some() {
            break;
        }
        let step = Box::pin(receiver.resume_io(&config)).await;
        if matches!(step, crate::PartitionIoStep::Progress) {
            continue;
        }
        let crate::PartitionIoStep::Ready(plan) = step else {
            panic!("install stopped before protecting the journal");
        };
        Box::pin(execute_partition_io_plan(&mut receiver, &config, plan)).await;
    }
    assert!(receiver.fatal().is_some());
    let replacement = if retry_during_staging {
        // A bad offer arriving during DiscardOffsets must see the old refusal.
        Vec::new()
    } else {
        // With no staged offsets one more step moves the refusal to Done.
        assert!(matches!(
            Box::pin(receiver.resume_io(&config)).await,
            crate::PartitionIoStep::Progress
        ));
        empty_install_wire(44).encode()
    };
    let outcome =
        Box::pin(receiver.install_state_transfer(&config, 4, Vec::new(), &replacement)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::OfferErasesHeldOps {
                commit_op,
                held_max: 4
            }) if commit_op == offered
        ),
        "{outcome:?}"
    );
    assert!(receiver.fatal().is_some());
    assert_eq!(
        receiver
            .log
            .journal()
            .inner
            .repair_entry(4)
            .unwrap()
            .as_slice(),
        expected
    );
}

type WriteGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

struct HeldInstallSuperblock {
    inner: PingPongSuperblock,
    first: RefCell<Option<WriteGate>>,
    persist_first: bool,
}

impl SuperblockStore for HeldInstallSuperblock {
    async fn write(&self, payload: &[u8]) -> std::io::Result<()> {
        let first = self.first.borrow_mut().take();
        if let Some((started, release)) = first {
            if self.persist_first {
                self.inner.write(payload).await?;
            }
            started.send(()).unwrap();
            release.await.unwrap();
            if self.persist_first {
                return Ok(());
            }
            return Err(std::io::Error::other("first install did not write"));
        }
        self.inner.write(payload).await
    }

    async fn read_latest(&self) -> std::io::Result<SuperblockContents> {
        self.inner.read_latest().await
    }
}

async fn isolated_install_receiver<SB: SuperblockStore>(
    config: &PartitionsConfig,
    directory: &str,
) -> IggyPartition<IggyMessageBus, SB> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let consensus = VsrConsensus::new(
        TEST_CLUSTER,
        0,
        3,
        namespace.inner(),
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut receiver = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(1024 * 1024),
    );
    set_offset_dirs_under(&mut receiver, Path::new(directory));
    receiver.set_partition_dir(directory.to_owned());
    receiver.log.retire_front().unwrap();
    receiver.install_empty_segment(config, 0).await.unwrap();
    receiver
}

#[compio::test]
async fn given_cancelled_queued_superblock_write_when_resuming_should_finish_install() {
    Box::pin(resume_cancelled_frontier_write(false)).await;
}

#[compio::test]
async fn given_a_commit_during_the_frontier_write_when_resuming_should_keep_the_held_prepare() {
    Box::pin(resume_cancelled_frontier_write(true)).await;
}

async fn resume_cancelled_frontier_write(late_commit: bool) {
    let root = tempfile::tempdir().unwrap();
    let mut config = repair_config();
    config.path_layout.streams_root = root.path().to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    let mut receiver = Box::pin(isolated_install_receiver(&config, &directory)).await;
    let (started, mut entered) = oneshot::channel();
    let (release, released) = oneshot::channel();
    receiver.set_superblock(
        Rc::new(HeldInstallSuperblock {
            inner: PingPongSuperblock::open(Path::new(&directory))
                .await
                .unwrap(),
            first: RefCell::new(Some((started, released))),
            persist_first: true,
        }),
        None,
    );
    if late_commit {
        let held = checksummed_segment_prepare(2, 0, 1, b"held");
        receiver
            .log
            .journal()
            .inner
            .append(held.into_frozen())
            .await
            .unwrap();
    }
    receiver
        .queue_state_transfer_install(1, Vec::new(), &empty_install_wire(42).encode(), 0)
        .unwrap();

    for _ in 0..16 {
        let step = match futures::future::select(
            &mut entered,
            Box::pin(receiver.resume_io(&config)),
        )
        .await
        {
            futures::future::Either::Left((Ok(()), pending)) => {
                drop(pending);
                break;
            }
            futures::future::Either::Left((Err(_), _)) => panic!("superblock write was dropped"),
            futures::future::Either::Right((step, _)) => step,
        };
        if matches!(step, crate::PartitionIoStep::Progress) {
            continue;
        }
        let crate::PartitionIoStep::Ready(plan) = step else {
            panic!("install stopped before the superblock write");
        };
        Box::pin(execute_partition_io_plan(&mut receiver, &config, plan)).await;
    }
    assert!(receiver.inline_install_io_pending());
    assert_eq!(receiver.durable_offset_frontier.get(), 0);
    if late_commit {
        receiver.consensus().advance_commit_max(2);
    }
    release.send(()).unwrap();

    assert!(matches!(
        Box::pin(receiver.resume_io(&config)).await,
        crate::PartitionIoStep::Progress
    ));
    assert_eq!(receiver.durable_offset_frontier.get(), 42);
    let result = Box::pin(finish_install_io(&mut receiver)).await;
    if late_commit {
        assert!(
            matches!(
                result,
                Err(PartitionInstallError::OfferErasesHeldOps {
                    commit_op: 1,
                    held_max: 2
                })
            ),
            "{result:?}"
        );
        assert!(receiver.log.journal().inner.holds_op(2));
        assert!(receiver.fatal().is_some());
    } else {
        result.unwrap();
        assert_eq!(receiver.offset_frontier(), 42);
    }
}

#[compio::test]
async fn given_cancelled_superblock_io_when_retrying_should_settle_the_write_before_admission() {
    for persist_first in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let mut config = repair_config();
        config.path_layout.streams_root = root.path().to_string_lossy().into_owned();
        let directory = config.get_partition_path(1, 1, 0);
        let mut receiver = Box::pin(isolated_install_receiver(&config, &directory)).await;
        let (started, entered) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let store = Rc::new(HeldInstallSuperblock {
            inner: PingPongSuperblock::open(Path::new(&directory))
                .await
                .unwrap(),
            first: RefCell::new(Some((started, released))),
            persist_first,
        });
        receiver.set_superblock(Rc::clone(&store), None);
        let high = empty_install_wire(42).encode();
        let mut first = Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &high));
        assert!(matches!(
            futures::future::select(entered, first.as_mut()).await,
            futures::future::Either::Left((Ok(()), _))
        ));
        drop(first);
        assert_eq!(receiver.durable_offset_frontier.get(), 0);
        assert_eq!(
            matches!(
                store.read_latest().await.unwrap(),
                SuperblockContents::Present(_)
            ),
            persist_first
        );

        let low = empty_install_wire(41).encode();
        let mut retry = Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &low));
        std::future::poll_fn(|cx| {
            assert!(retry.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(release.send(()).is_ok(), "the cancelled writer was dropped");
        let result = retry.await;
        if persist_first {
            assert!(
                matches!(
                    result,
                    Err(PartitionInstallError::OfferRewindsDurableData {
                        offer_next_offset: 41,
                        local_next_offset: 42,
                    })
                ),
                "{result:?}"
            );
        } else {
            // The failed write can back off I/O, but never sets a rewind floor.
            if matches!(
                result,
                Err(PartitionInstallError::FrontierNotDurable { frontier: 41 })
            ) {
                receiver.superblock_retry_after_micros.set(0);
                Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &low))
                    .await
                    .unwrap();
            } else {
                let _ = result.unwrap();
            }
            assert_eq!(receiver.offset_frontier(), 41);
        }
    }
}

#[compio::test]
async fn given_an_in_flight_convergence_unlink_when_install_is_cancelled_should_wait_before_restaging()
 {
    Box::pin(reinstall_after_held_unlink(
        HeldUnlinkPhase::InstallConvergence {
            keep_obstruction: false,
        },
    ))
    .await;
}

#[compio::test]
async fn given_cancelled_convergence_when_a_stale_offer_arrives_should_report_the_original_failure()
{
    Box::pin(reinstall_after_held_unlink(
        HeldUnlinkPhase::InstallConvergence {
            keep_obstruction: true,
        },
    ))
    .await;
}

#[cfg(unix)]
#[compio::test]
async fn given_an_undeletable_convergence_anchor_should_not_plant_at_its_name() {
    Box::pin(install_with_blocked_sidecars(true, true)).await;
}
