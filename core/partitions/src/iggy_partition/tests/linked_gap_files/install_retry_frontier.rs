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
                Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &unestablished))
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
                Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &unestablished));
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
            Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &stale)).await;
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
        Box::pin(receiver.install_state_transfer(&config, 1, Vec::new(), &established))
            .await
            .unwrap();
        assert_eq!(receiver.offset_frontier(), 42);
    }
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
    release.send(()).unwrap();

    assert!(matches!(
        Box::pin(receiver.resume_io(&config)).await,
        crate::PartitionIoStep::Progress
    ));
    assert_eq!(receiver.durable_offset_frontier.get(), 42);
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert_eq!(receiver.offset_frontier(), 42);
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
