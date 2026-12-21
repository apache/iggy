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

/// Bus whose `send_to_client` parks forever while `stall` is set,
/// recording each parked send in `stall_hits`. Models a client whose
/// connection writer stalled, so an `on_ack` driver suspends at a wire
/// send — an await the test can then cancel the driver at.
#[derive(Debug, Default)]
struct StallBus {
    stall: std::cell::Cell<bool>,
    stall_hits: std::cell::Cell<u32>,
}

// Cell fields make the futures !Send; fine on the single-threaded shard.
impl MessageBus for StallBus {
    fn track_background(&self, _handle: JoinHandle<()>) {}
    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        if self.stall.get() {
            self.stall_hits.set(self.stall_hits.get() + 1);
            std::future::pending::<()>().await;
        }
        Ok(())
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the stub stalls only client sends and accepts every replica send at once"
    )]
    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
}

/// Reproduces the `commit_min must advance sequentially` shard-0 crash.
///
/// `on_ack` drains (pops) the committable prefix off the pipeline and only
/// then applies it, with awaits in between (journal read, wire send). Any
/// driver of `on_ack` that is dropped at one of those awaits — a hyper
/// HTTP handler future canceled by peer disconnect (`http/state.rs`), or
/// any parked in-process submitter — strands the popped-but-unapplied
/// entries: nothing can re-apply them (`repair_primary_self_acks` is
/// re-ack-only, above `commit_max`), `commit_min` is pinned below
/// `commit_max` (every login rejected `NotCaughtUp`), and the next commit
/// that quorums panics the shard.
///
/// The test parks a driver mid-commit exactly there, cancels it, and then
/// delivers the next ack. Correct behavior: the stranded op is still in
/// the pipeline and the late ack commits it and everything after it, in
/// order. Broken behavior: panic "expected 2, got 3".
#[compio::test]
async fn dropped_on_ack_driver_must_not_lose_popped_commits() {
    use std::future::Future;

    const CLIENT: u128 = 1;
    // The session is the Register op's commit number; it must be > 0 and
    // sort at-or-under the commits of the three ops below (1..=3).
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;

    let dir = tempfile::tempdir().unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        StallBus::default(),
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            None,
        );
    let consensus = md.consensus.as_ref().unwrap();

    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    // Three prepares through the real primary path: pipeline entry, WAL
    // append, self-ack onto the loopback queue.
    for (i, name) in ["s1", "s2", "s3"].iter().enumerate() {
        let prepare = md
            .prepare_request(create_stream_request(CLIENT, i as u64 + 1, name))
            .expect("CreateStream is client-allowed");
        consensus.pipeline_message(PlaneKind::Metadata, &prepare);
        md.on_replicate(prepare).await;
    }
    let mut loopback = Vec::new();
    consensus.drain_loopback_into(&mut loopback);
    let mut acks = loopback
        .into_iter()
        .map(|message| {
            message
                .try_into_typed::<PrepareOkHeader>()
                .expect("loopback holds self PrepareOks")
        })
        .collect::<Vec<_>>();
    assert_eq!(acks.len(), 3, "one self-ack per replicated prepare");
    let ack3 = acks.pop().unwrap();
    let ack2 = acks.pop().unwrap();
    let ack1 = acks.pop().unwrap();

    // Ack op 2 first: quorum for op 2 alone, but the contiguous prefix
    // still starts at the un-acked op 1, so nothing commits yet.
    md.on_ack(ack2).await;
    assert_eq!(consensus.commit_max(), 0);
    assert_eq!(consensus.commit_min(), 0);

    // Ack op 1: the quorum walk covers ops 1..=2, so this single driver
    // commits both. Poll it by hand until it parks at a stalled wire
    // send mid-`on_ack`, then cancel it — the moral equivalent of hyper
    // dropping an HTTP handler future on peer disconnect.
    consensus.message_bus().stall.set(true);
    {
        let mut driver = Box::pin(md.on_ack(ack1));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut parked_at_send = false;
        for _ in 0..1_000 {
            assert!(
                driver.as_mut().poll(&mut cx).is_pending(),
                "driver must park at the stalled wire send, not complete"
            );
            if consensus.message_bus().stall_hits.get() > 0 {
                parked_at_send = true;
                break;
            }
            // Let the runtime process the journal-read completion the
            // driver is waiting on, then poll again.
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert!(
            parked_at_send,
            "driver never reached a wire send (commit_min={})",
            consensus.commit_min()
        );
        // Cancel mid-`on_ack`, with at least op 1 applied and the reply
        // send in flight.
        drop(driver);
    }
    consensus.message_bus().stall.set(false);
    assert_eq!(consensus.commit_max(), 2, "quorum walk advanced commit_max");
    assert!(
        consensus.commit_min() >= 1,
        "driver applied op 1 before parking at the wire send"
    );

    // Whatever the canceled driver left behind must still be
    // committable: delivering the ack for op 3 has to commit every
    // remaining op, in order. The broken commit path lost op 2 with the
    // dropped driver (popped, never applied) and panics here with
    // "commit_min must advance sequentially: expected 2, got 3".
    md.on_ack(ack3).await;
    assert_eq!(
        consensus.commit_min(),
        3,
        "late ack must commit the stranded op 2 and then op 3"
    );
    assert_eq!(consensus.commit_max(), 3);
    assert!(
        is_caught_up_primary(consensus),
        "gate must reopen once the prefix is fully applied"
    );
}

/// A backup admits the prepare its JOURNAL needs next, even when its
/// sequencer has run ahead of the journal.
///
/// The two frontiers legitimately disagree: `on_start_view` sets the sequencer
/// to the view's announced head, deliberately ahead of what this replica
/// holds, because the bodies arrive afterwards by retransmit or repair. Gating
/// admission on the sequencer therefore rejected exactly the prepare that
/// would heal the log: a backup with journal head 44 refusing op 45 because
/// its adopted head said to expect 46. The primary retransmits that op
/// forever, every backup logs an out-of-order gap, it never reaches a commit
/// quorum, and its client is never answered. Systematic for any rejoining
/// replica, so the deterministic simulator wedged on every metadata workload
/// under crash/restart injection until this was gated on the journal.
#[compio::test]
async fn backup_admits_the_prepare_its_journal_needs_despite_a_leading_sequencer() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;
    /// Stands in for a head adopted from a `StartView` whose bodies have not
    /// arrived, so it sits well above the empty journal.
    const ADOPTED_HEAD: u64 = 5;

    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR)).unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    // Replica 1 of 3 at view 0, so `primary_index(0) == 0` makes this a backup
    // and `on_replicate` takes the gap-check branch.
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            Some(dir.path().to_path_buf()),
        );
    let consensus = md.consensus.as_ref().unwrap();
    assert!(
        consensus.is_follower(),
        "replica 1 of 3 at view 0 must be a backup for this to exercise the gap check"
    );
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    // Minted while the sequencer is still at 0, so it carries op 1: exactly
    // what the empty journal needs next.
    let prepare = md
        .prepare_request(create_stream_request(CLIENT, 1, "s1"))
        .expect("CreateStream is client-allowed");
    assert_eq!(prepare.header().op, 1, "the first prepare must be op 1");

    // Now run the sequencer ahead, as adopting a started view does.
    consensus.sequencer().set_sequence(ADOPTED_HEAD);
    let journal = md.journal.as_ref().unwrap();
    assert_eq!(
        journal.last_op(),
        None,
        "the journal must still be empty, else the divergence under test is absent"
    );

    md.on_replicate(prepare).await;

    assert!(
        journal.header(1).is_some(),
        "backup dropped the prepare its journal needed next because its sequencer \
         was ahead; the primary's retransmit of this op can never be accepted, so \
         the op never commits and its client never gets a reply"
    );
}

/// The walk cap bounds ONE `commit_journal` call, not the backlog.
///
/// The resident `(commit_min, commit_max]` run after a repair window or a
/// rejoin is the whole backlog, and the walk applies each op with no await
/// the pump can interleave, so an uncapped call holds the shard for all of
/// it. Every caller is re-driven every tick, so stopping short loses
/// nothing; a cap that did NOT resume would pin `commit_min` until the next
/// op to commit trips `advance_commit_min`'s sequential assert.
#[compio::test]
async fn commit_journal_stops_at_the_walk_cap_and_resumes_on_the_next_call() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;
    /// The cap, as an op count.
    const CAP: u64 = COMMIT_WALK_OPS_MAX as u64;
    /// One op past the cap, so the first call must stop short and the
    /// second must have something left to finish.
    const OPS: u64 = CAP + 1;

    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR)).unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    // Replica 1 of 3 at view 0: a backup, so `on_replicate` journals each
    // prepare without the primary's pipeline commit path running under it.
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            Some(dir.path().to_path_buf()),
        );
    let consensus = md.consensus.as_ref().unwrap();
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    for request in 1..=OPS {
        let prepare = md
            .prepare_request(create_stream_request(
                CLIENT,
                request,
                &format!("s{request}"),
            ))
            .expect("CreateStream is client-allowed");
        md.on_replicate(prepare).await;
    }
    let journal = md.journal.as_ref().unwrap();
    assert_eq!(journal.last_op(), Some(OPS), "every op must be resident");
    assert_eq!(consensus.commit_min(), 0, "no commit heartbeat has landed");

    // What a repair window or a rejoin leaves behind: the whole run
    // committed by the group and resident here, none of it walked.
    consensus.advance_commit_max(OPS);

    assert_eq!(md.commit_journal().await, CommitWalkStop::WalkCap);
    assert_eq!(
        consensus.commit_min(),
        CAP,
        "one call walked the whole backlog; the pump is blocked for as long \
         as the resident run is, however long that is"
    );

    assert_eq!(md.commit_journal().await, CommitWalkStop::CaughtUp);
    assert_eq!(
        consensus.commit_min(),
        OPS,
        "the walk did not resume where it stopped, so `commit_min` is pinned \
         below `commit_max` with no other re-driver"
    );
}

/// The walk leaves the pipeline head to `on_ack` and says so.
///
/// A primary-elect inherits a committed head at `commit_min + 1` and the
/// walk moves nothing over it. `tick_metadata`'s stall detector truncates
/// on `BodyMissing` only, so this has to come back as `PipelineHead` with
/// the prepare still journaled for the pipeline driver to read.
#[compio::test]
async fn given_committed_pipeline_head_at_next_op_when_walking_should_stop_as_pipeline_head() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;

    let dir = tempfile::tempdir().unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            None,
        );
    let consensus = md.consensus.as_ref().unwrap();
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    let prepare = md
        .prepare_request(create_stream_request(CLIENT, 1, "s1"))
        .expect("CreateStream is client-allowed");
    consensus.pipeline_message(PlaneKind::Metadata, &prepare);
    md.on_replicate(prepare).await;
    // Committed with no driver to apply it: the inherited-head shape.
    consensus.advance_commit_max(1);

    assert_eq!(md.commit_journal().await, CommitWalkStop::PipelineHead);
    assert_eq!(
        consensus.commit_min(),
        0,
        "the walk applied the pipeline head"
    );
    assert!(
        md.journal.as_ref().unwrap().handle().header(1).is_some(),
        "the head's prepare must stay journaled for the pipeline driver"
    );

    md.resume_stranded_commits().await;
    assert_eq!(
        consensus.commit_min(),
        1,
        "the pipeline driver commits the head the walk left to it"
    );
}

/// A committed op with no resident header is a plain gap: the walk names it
/// as `HeaderMissing`, never as a missing body that needs truncating.
#[compio::test]
async fn given_committed_op_without_header_when_walking_should_stop_as_header_missing() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;
    const RESIDENT_OPS: u64 = 2;

    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR)).unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    // A backup, so no pipeline head caps the walk.
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            Some(dir.path().to_path_buf()),
        );
    let consensus = md.consensus.as_ref().unwrap();
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    for request in 1..=RESIDENT_OPS {
        let prepare = md
            .prepare_request(create_stream_request(
                CLIENT,
                request,
                &format!("s{request}"),
            ))
            .expect("CreateStream is client-allowed");
        md.on_replicate(prepare).await;
    }
    consensus.advance_commit_max(RESIDENT_OPS + 1);

    assert_eq!(
        md.commit_journal().await,
        CommitWalkStop::HeaderMissing {
            op: RESIDENT_OPS + 1
        }
    );
    assert_eq!(
        consensus.commit_min(),
        RESIDENT_OPS,
        "the walk applies the resident run before stopping at the gap"
    );
}

/// Bus that records every frame sent to a replica.
#[derive(Debug, Default)]
struct ReplicaSendSpyBus {
    replica_sends: RefCell<Vec<(u8, Frozen<MESSAGE_ALIGN>)>>,
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the spy records replica sends in memory and never waits"
)]
impl MessageBus for ReplicaSendSpyBus {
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
        replica: u8,
        data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        self.replica_sends.borrow_mut().push((replica, data));
        Ok(())
    }
    fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
}

/// `(target replica, op, prepare checksum)` of every `PrepareOk` sent on `bus`.
fn sent_prepare_oks(bus: &ReplicaSendSpyBus) -> Vec<(u8, u64, u128)> {
    bus.replica_sends
        .borrow()
        .iter()
        .filter_map(|(replica, frame)| {
            bytemuck::checked::try_from_bytes::<PrepareOkHeader>(frame.as_slice())
                .ok()
                .filter(|header| header.command == Command::PrepareOk)
                .map(|header| (*replica, header.op, header.prepare_checksum))
        })
        .collect()
}

/// The ops of the prepares sent to `replica`, in send order.
fn sent_prepare_ops(bus: &ReplicaSendSpyBus, replica: u8) -> Vec<u64> {
    bus.replica_sends
        .borrow()
        .iter()
        .filter(|(target, _)| *target == replica)
        .filter_map(|(_, frame)| {
            let header = frame.as_slice().get(..size_of::<PrepareHeader>())?;
            bytemuck::checked::try_from_bytes::<PrepareHeader>(header)
                .ok()
                .filter(|header| header.command == Command::Prepare)
                .map(|header| header.op)
        })
        .collect()
}

/// A node that entered a configuration in place may hold, past its head,
/// an uncommitted prepare an older view journaled. The primary of the
/// current view decides that op: the backup journals and acks its prepare
/// in place of the stale one.
#[compio::test]
async fn given_a_stale_uncommitted_prepare_at_the_next_op_when_the_primary_sends_another_should_replace_and_ack_it()
 {
    const CLIENT: u128 = 1;
    const PRIMARY: u8 = 0;

    let dir = tempfile::tempdir().expect("directory");
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR))
        .expect("metadata directory");
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .expect("journal");
    // Replica 1 of 3 at view 3: a backup of replica 0.
    let mut consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        ReplicaSendSpyBus::default(),
        LocalPipeline::new(),
    );
    consensus.init();
    consensus.set_view(3);
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            Some(dir.path().to_path_buf()),
        );
    let consensus = md.consensus.as_ref().expect("consensus");
    md.client_table
        .borrow_mut()
        .commit_register(CLIENT, 7, [0x5a; 32], register_reply(CLIENT, 1))
        .expect("register");

    let current = md
        .prepare_request(create_stream_request(CLIENT, 1, "s1"))
        .expect("CreateStream is client-allowed");
    let op = current.header().op;
    let stale = consensus::seal_prepare_checksum(current.clone().transmute_header(
        |old, header: &mut PrepareHeader| {
            *header = old;
            header.view = 2;
            header.timestamp += 1;
        },
    ));
    md.journal
        .as_ref()
        .expect("journal")
        .handle()
        .append(stale)
        .await
        .expect("the stale prepare");
    consensus.sequencer().set_sequence(op - 1);

    md.on_replicate(current.clone()).await;

    assert_eq!(
        sent_prepare_oks(consensus.message_bus()),
        vec![(PRIMARY, op, current.header().checksum)],
        "the backup must ack the current view's prepare"
    );
    assert_eq!(
        md.journal
            .as_ref()
            .expect("journal")
            .handle()
            .header(usize::try_from(op).expect("op"))
            .map(|header| header.checksum),
        Some(current.header().checksum),
        "the journal must hold the current view's prepare"
    );
}

/// A backup re-acks the retransmit of an op it already applied.
///
/// A `DoViewChange` caps its commit at the sender's head, so a backup that
/// learned a commit without holding the op hands the next primary a lower
/// commit than the cluster reached. That primary restarts the op as
/// uncommitted and retransmits it. With the third replica down, this backup's
/// ack is the only quorum the op can get: dropping the retransmit keeps the
/// primary below its recovery barrier, refusing every metadata request.
///
/// A prepare naming a different prepare at the applied op is no retransmit:
/// it contradicts a committed op, so it is refused and counted.
#[compio::test]
async fn given_an_applied_op_when_the_primary_retransmits_it_should_ack_only_the_journaled_copy() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;
    const PRIMARY: u8 = 0;

    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR)).unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    // Replica 1 of 3 at view 0: a backup of replica 0.
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        ReplicaSendSpyBus::default(),
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            Some(dir.path().to_path_buf()),
        );
    let consensus = md.consensus.as_ref().unwrap();
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    let prepare = md
        .prepare_request(create_stream_request(CLIENT, 1, "s1"))
        .expect("CreateStream is client-allowed");
    let op = prepare.header().op;
    let checksum = prepare.header().checksum;
    let conflicting = consensus::seal_prepare_checksum(prepare.clone().transmute_header(
        |old, header: &mut PrepareHeader| {
            *header = old;
            header.timestamp += 1;
        },
    ));
    assert!(
        verify_prepare_integrity(conflicting.header(), conflicting.as_slice()).is_ok(),
        "the conflicting prepare must reach the commit fence, not the integrity check"
    );
    md.on_replicate(prepare.clone()).await;
    consensus.advance_commit_max(op);
    md.commit_journal().await;
    assert_eq!(
        consensus.commit_min(),
        op,
        "the backup must apply the op first"
    );
    consensus.message_bus().replica_sends.borrow_mut().clear();

    md.on_replicate(prepare).await;
    assert_eq!(
        sent_prepare_oks(consensus.message_bus()),
        vec![(PRIMARY, op, checksum)],
        "the retransmit of an applied op went unacked, so a primary that restarted \
         it as uncommitted never reaches quorum while the third replica is down"
    );
    consensus.message_bus().replica_sends.borrow_mut().clear();

    md.on_replicate(conflicting).await;
    assert!(
        sent_prepare_oks(consensus.message_bus()).is_empty(),
        "a prepare that conflicts with the journaled op must never be acked"
    );
    assert_eq!(
        consensus.applied_log_contradictions(),
        1,
        "a prepare naming another prepare at an applied op must be reported, not \
         skipped as an old retransmit"
    );
}

/// A state-transfer receiver admits the first live prepare above the floor it
/// installed, instead of waiting for an op the snapshot already contains.
///
/// `install_state_transfer` moves the snapshot floor, the commit floor, the
/// sequencer and `commit_max`, and leaves the WAL head where it was: the
/// snapshot IS every op below the floor, so there is nothing left to append
/// for them. A gap check reading `last_op` alone therefore has the receiver
/// ask for `last_op + 1`, an op inside the snapshot that no peer will send
/// again, and it drops every live prepare forever.
///
/// Nothing recovers it. An offer built on a quiet cluster carries `commit_op
/// == snapshot_seq`, so the install lands `commit_min == commit_max` and
/// `maybe_request_metadata_repair`, gated on `commit_min < commit_max`, never
/// arms; repair is the only path that could refill the head. With the
/// other backup down the primary needs this replica's ack to commit at all,
/// so a 3-node cluster still inside its quorum stops serving metadata.
#[compio::test]
async fn state_transfer_receiver_admits_the_first_prepare_above_the_installed_floor() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;
    /// The `snapshot_seq` of a transferred offer, far above anything this
    /// replica's own WAL holds.
    const INSTALLED_FLOOR: u64 = 400;

    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR)).unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    // Replica 1 of 3 at view 0, so `primary_index(0) == 0` makes this a backup
    // and `on_replicate` takes the gap-check branch.
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            Some(dir.path().to_path_buf()),
        );
    let consensus = md.consensus.as_ref().unwrap();
    assert!(
        consensus.is_follower(),
        "replica 1 of 3 at view 0 must be a backup for this to exercise the gap check"
    );
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    // Give the WAL a head far below the floor about to be installed, which is
    // what a replica that fell behind its peers' retention actually carries.
    let first = md
        .prepare_request(create_stream_request(CLIENT, 1, "s1"))
        .expect("CreateStream is client-allowed");
    md.on_replicate(first).await;
    let journal = md.journal.as_ref().unwrap();
    assert_eq!(
        journal.last_op(),
        Some(1),
        "the WAL head must sit below the installed floor, else the divergence \
         under test is absent"
    );

    // Exactly the frontiers `install_state_transfer` leaves for a quiet-cluster
    // offer, where the manifest's `commit_op` equals its `snapshot_seq`.
    journal.set_snapshot_op(INSTALLED_FLOOR);
    consensus.set_commit_floor(INSTALLED_FLOOR);
    consensus.sequencer().set_sequence(INSTALLED_FLOOR);
    consensus.advance_commit_max(INSTALLED_FLOOR);
    assert_eq!(
        consensus.commit_min(),
        consensus.commit_max(),
        "the wedge needs an install with no repair left to arm; diverged \
         frontiers heal through `maybe_request_metadata_repair`"
    );

    let next = md
        .prepare_request(create_stream_request(CLIENT, 2, "s2"))
        .expect("CreateStream is client-allowed");
    assert_eq!(
        next.header().op,
        INSTALLED_FLOOR + 1,
        "the primary numbers the next op off the installed floor"
    );

    md.on_replicate(next).await;

    assert!(
        journal
            .header(usize::try_from(INSTALLED_FLOOR + 1).unwrap())
            .is_some(),
        "state-transfer receiver dropped the first prepare above its installed \
         floor; the ops the snapshot already holds are never re-sent, and with \
         `commit_min == commit_max` no repair arms, so this op never commits"
    );
}

#[compio::test]
async fn given_committed_receipts_when_checkpoint_stops_at_each_boundary_should_reopen_them() {
    const CLIENT: u128 = 1;
    for boundary in [
        CheckpointBoundary::TableCaptured,
        CheckpointBoundary::TemporaryCreated,
        CheckpointBoundary::Written,
        CheckpointBoundary::FileSynced,
        CheckpointBoundary::Renamed,
        CheckpointBoundary::DirectorySynced,
        CheckpointBoundary::SuperblockWritten,
        CheckpointBoundary::WalDrained,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let metadata_directory = directory.path().join(crate::impls::METADATA_DIR);
        std::fs::create_dir_all(&metadata_directory).unwrap();
        let journal = PrepareJournal::open(&metadata_directory.join("journal.wal"), 0)
            .await
            .unwrap();
        let superblock = journal::superblock::PingPongSuperblock::open(&metadata_directory)
            .await
            .unwrap();
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            server_common::sharding::METADATA_GROUP,
            NoopBus,
            LocalPipeline::new(),
        );
        consensus.init();
        let metadata: IggyMetadata<_, PrepareJournal, (), TestMux> = IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            Some(Rc::new(superblock)),
            TestMux::new((session_users(), (StreamsInner::new().into(), ()))),
            Some(directory.path().to_path_buf()),
        );
        let registration = metadata
            .submit_register_in_process(
                CLIENT,
                0,
                RegisterRequest {
                    credential: CredentialProof::account(1, 1),
                    bind_verifier: [0x5a; 32],
                },
            )
            .await
            .unwrap();
        let consensus = metadata.consensus.as_ref().unwrap();
        let journal = metadata.journal.as_ref().unwrap();
        metadata.set_checkpoint_margin(usize::MAX);
        metadata.checkpoint_if_needed(consensus, journal).await;
        metadata.set_checkpoint_margin(0);
        for request in 1..=3 {
            let message = create_stream_request(CLIENT, request, &format!("receipt-{request}"))
                .transmute_header(|old, header: &mut RoutedRequestHeader| {
                    *header = old;
                    header.session = registration.epoch;
                });
            let reply = metadata.submit_request_in_process(message).await.unwrap();
            assert_eq!(
                iggy_binary_protocol::result_code(&reply.as_slice()[size_of::<ReplyHeader>()..]),
                Some(0)
            );
        }
        let expected = metadata
            .client_table
            .borrow()
            .get_reply(CLIENT)
            .unwrap()
            .clone()
            .into_wire_bytes()
            .as_slice()
            .to_vec();
        let committed = consensus.commit_min();
        metadata.set_checkpoint_margin(usize::MAX);
        STOP_CHECKPOINT_AFTER.set(Some(boundary));
        if boundary == CheckpointBoundary::TableCaptured {
            metadata.checkpoint_if_needed(consensus, journal).await;
        } else {
            metadata.state_transfer_offer().await.unwrap();
            let held = SNAPSHOT_IO.lock().await;
            let mut checkpoint = Box::pin(metadata.checkpoint_if_needed(consensus, journal));
            assert!(futures::poll!(&mut checkpoint).is_pending());
            assert!(
                matches!(
                    metadata.state_transfer_offer().await,
                    Err(StateTransferUnavailable::SnapshotReplaced)
                ),
                "{boundary:?}: the snapshot write must refuse an offer"
            );
            drop(held);
            checkpoint.await;
            assert!(
                metadata.transfer_offer_cache.borrow().is_none(),
                "{boundary:?}: an offer cached before the snapshot write must not outlive it"
            );
        }
        assert!(
            STOP_CHECKPOINT_AFTER.get().is_none(),
            "{boundary:?} must be reached"
        );
        drop(metadata);
        let recovered = crate::impls::recovery::recover::<TestMux>(
            directory.path(),
            crate::impls::recovery::ReplicaIdentity {
                cluster: 1,
                replica_id: 0,
                replica_count: 1,
            },
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .unwrap_or_else(|error| panic!("{boundary:?}: {error}"));
        let consensus::client_table::RequestStatus::Duplicate(reply) = recovered
            .client_table
            .check_request(CLIENT, registration.epoch, 3, Operation::CreateStream)
        else {
            panic!("{boundary:?}: latest unresolved result must remain replayable");
        };
        assert_eq!(
            reply.into_wire_bytes().as_slice(),
            expected,
            "{boundary:?}: latest receipt identity and body must survive reopen"
        );
        assert_eq!(recovered.client_table.get_user_id(CLIENT), Some(0));
        for request in 1..3 {
            assert!(
                matches!(
                    recovered.client_table.check_request(
                        CLIENT,
                        registration.epoch,
                        request,
                        Operation::CreateStream
                    ),
                    consensus::client_table::RequestStatus::Duplicate(_)
                        | consensus::client_table::RequestStatus::AlreadyApplied { .. }
                ),
                "{boundary:?}: earlier acknowledged request {request} must not execute again"
            );
        }
        assert_eq!(recovered.client_table.get_watermark(CLIENT), Some(3));
        assert!(
            recovered
                .last_journaled_op
                .or_else(|| recovered
                    .snapshot
                    .as_ref()
                    .map(IggySnapshot::sequence_number))
                .is_some_and(|op| op >= committed),
            "{boundary:?}: reopened state must cover the acknowledged prefix"
        );
    }
}

/// A checkpoint reclaims the WAL prefix the snapshot supersedes, but must
/// stop one op short of the checkpoint op itself.
///
/// That op is the replica's commit point, and its `DoViewChange` suffix is
/// floored there. The merge scans the commit point and may not discard it,
/// so a sender with no header to put there is deferring to a peer; when
/// every sender has checkpointed at the same op the view change deadlocks
/// (`dvc_merge::merge_dvc_quorum`). Checkpoints fire on local journal
/// occupancy, which is symmetric across replicas seeing the same ops, so
/// "every sender" is the ordinary case, not a coincidence.
#[compio::test]
async fn checkpoint_drain_retains_the_commit_point_header() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;
    const OPS: u64 = 5;
    const CHECKPOINT_OP: u64 = 3;

    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR)).unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            Some(dir.path().to_path_buf()),
        );
    let consensus = md.consensus.as_ref().unwrap();
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    for op in 1..=OPS {
        let prepare = md
            .prepare_request(create_stream_request(CLIENT, op, &format!("s{op}")))
            .expect("CreateStream is client-allowed");
        consensus.pipeline_message(PlaneKind::Metadata, &prepare);
        md.on_replicate(prepare).await;
    }

    let journal = md.journal.as_ref().unwrap();
    md.coordinator
        .as_ref()
        .expect("data_dir present arms the coordinator")
        .drain(journal, CHECKPOINT_OP)
        .await
        .expect("drain the snapshotted prefix");

    let header_at = |op: u64| journal.header(usize::try_from(op).expect("test ops fit usize"));
    for op in 1..CHECKPOINT_OP {
        assert!(
            header_at(op).is_none(),
            "op {op} is below the checkpoint and must be reclaimed"
        );
    }
    assert!(
        header_at(CHECKPOINT_OP).is_some(),
        "the checkpoint op is the commit point and must stay describable in a DVC"
    );
    for op in CHECKPOINT_OP + 1..=OPS {
        assert!(header_at(op).is_some(), "op {op} was never snapshotted");
    }
}

/// Reproduces the single-node "metadata prepare queue is full" wedge
///
/// `checkpoint_if_needed` runs inside `on_replicate`, once per submit.
/// Under a concurrent login/create burst, several `on_replicate` futures
/// cross the forced-checkpoint boundary (journal `remaining_capacity <=
/// CHECKPOINT_MARGIN`, i.e. op `SLOTS - MARGIN = 960`) together, and
/// every one of them runs a full checkpoint concurrently. The concurrent
/// `journal.drain()` calls race on the one fixed `wal.tmp`: the losers
/// surface `snapshot I/O error: No such file or directory` (or a short
/// read after the winner's reopen). Fatally, `on_replicate` then dropped
/// the loser's prepare — AFTER `pipeline_message` had pushed the pipeline
/// entry and pre-advanced the sequencer — so the op was never journaled,
/// never acked, never committed. The commit frontier gaps permanently:
/// logins first bounce `NotCaughtUp`, in-flight clients wedge
/// (`InProgress` on logout), and once the pipeline fills every submit is
/// rejected `PipelineFull` forever.
///
/// Correct behavior: checkpoints are single-flight, a failed or skipped
/// checkpoint never discards a pipelined prepare, all racers' ops are
/// journaled and commit, and the caught-up gate reopens.
#[compio::test]
async fn concurrent_checkpoint_boundary_must_not_drop_prepares() {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ACTING_USER: u32 = 7;
    /// Few enough that the fill below stays short.
    const SLOTS: usize = 1024;
    /// One op below the forced-checkpoint trigger: the journal holds
    /// `SLOTS` slots and forces a checkpoint when 64 or fewer remain.
    const FILL: u64 = 960;

    let dir = tempfile::tempdir().unwrap();
    // Bootstrap creates the metadata dir; the coordinator's snapshot
    // persist expects it to exist.
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR)).unwrap();
    let journal = journal::prepare_journal::PrepareJournal::open_with_slots(
        &dir.path().join("journal.wal"),
        0,
        SLOTS,
    )
    .await
    .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    // `data_dir` present => SnapshotCoordinator armed, checkpoints live.
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            Some(dir.path().to_path_buf()),
        );
    let consensus = md.consensus.as_ref().unwrap();
    md.client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    // Fill to one op under the boundary through the real primary path,
    // acking each op so `commit_min` tracks `last_op` and the pipeline
    // stays shallow — the steady state the production server was in.
    let mut loopback = Vec::new();
    for i in 1..=FILL {
        let prepare = md
            .prepare_request(create_stream_request(CLIENT, i, &format!("s{i}")))
            .expect("CreateStream is client-allowed");
        consensus.pipeline_message(PlaneKind::Metadata, &prepare);
        md.on_replicate(prepare).await;
        loopback.clear();
        consensus.drain_loopback_into(&mut loopback);
        let ack = loopback
            .pop()
            .expect("one self-ack per prepare")
            .try_into_typed::<PrepareOkHeader>()
            .expect("loopback holds self PrepareOks");
        md.on_ack(ack).await;
    }
    assert_eq!(consensus.commit_min(), FILL);
    assert_eq!(
        md.journal.as_ref().unwrap().remaining_capacity(),
        Some(64),
        "fill must stop exactly at the forced-checkpoint boundary"
    );

    // Three submits race across the boundary — the concurrent
    // login/create burst from the incident. Every racer sees
    // `remaining_capacity <= CHECKPOINT_MARGIN` before any drain
    // completes.
    let md_ref = &md;
    let race = |request: u64, name: String| async move {
        let prepare = md_ref
            .prepare_request(create_stream_request(CLIENT, request, &name))
            .expect("CreateStream is client-allowed");
        consensus.pipeline_message(PlaneKind::Metadata, &prepare);
        md_ref.on_replicate(prepare).await;
    };
    futures::join!(
        race(FILL + 1, format!("s{}", FILL + 1)),
        race(FILL + 2, format!("s{}", FILL + 2)),
        race(FILL + 3, format!("s{}", FILL + 3)),
    );

    // Every racer's prepare must be durably journaled: a dropped one is
    // unrepairable (nothing re-prepares it) and gaps the frontier.
    let journal = md.journal.as_ref().unwrap();
    for op in FILL + 1..=FILL + 3 {
        assert!(
            journal
                .header(usize::try_from(op).expect("test ops fit in usize"))
                .is_some(),
            "op {op} vanished from the WAL: a failed checkpoint dropped a pipelined prepare"
        );
    }
    // The checkpoint itself must have happened — once: WAL reclaimed,
    // snapshot on disk.
    assert!(
        journal.remaining_capacity().unwrap() > 900,
        "checkpoint must have drained the snapshotted prefix, got {:?}",
        journal.remaining_capacity()
    );
    assert!(
        dir.path()
            .join(crate::impls::METADATA_DIR)
            .join("snapshot.bin")
            .exists(),
        "checkpoint must persist the snapshot"
    );

    // The self-acks commit all three racers; any gap here is the
    // production wedge (commit frontier pinned, PipelineFull forever).
    loopback.clear();
    consensus.drain_loopback_into(&mut loopback);
    assert_eq!(loopback.len(), 3, "one self-ack per racer");
    for message in loopback {
        let ack = message
            .try_into_typed::<PrepareOkHeader>()
            .expect("loopback holds self PrepareOks");
        md.on_ack(ack).await;
    }
    assert_eq!(
        consensus.commit_min(),
        FILL + 3,
        "commit frontier must cross the checkpoint boundary"
    );
    assert!(
        is_caught_up_primary(consensus),
        "caught-up gate must reopen after the boundary"
    );
}

/// Each submit claims its op and then waits on `journal_gate`. A submit that
/// arrives after a release must not take the gate ahead of the submits that
/// wait for it: a backup takes only the next op, so it drops a prepare that
/// comes early, and the op waits for a retransmit. The test holds the gate,
/// as a slow WAL append does. The submits run in spawned tasks, as in the
/// server, because a `join!` driver polls its futures in arrival order and
/// hides the overtake.
#[compio::test]
async fn given_a_submit_waiting_on_the_journal_gate_when_another_submit_arrives_should_send_in_op_order()
 {
    let (_dir, metadata) = primary_on_spy_bus([1, 2]).await;
    let submit = |client: u128| {
        let metadata = Rc::clone(&metadata);
        compio::runtime::spawn(async move {
            metadata
                .on_request(create_stream_request(client, 1, &format!("s{client}")))
                .await;
        })
    };
    let consensus = metadata.consensus.as_ref().unwrap();

    let held = metadata.journal_gate.try_acquire().unwrap();
    let waiting = submit(1);
    yield_now().await;
    assert_eq!(
        consensus.pipeline_len(),
        1,
        "the first submit claims op 1 and waits on the gate"
    );
    let late = submit(2);
    drop(held);
    waiting.await.unwrap();
    late.await.unwrap();

    for backup in 1..=2 {
        assert_eq!(
            sent_prepare_ops(consensus.message_bus(), backup),
            [1, 2],
            "backup {backup} takes only the next op"
        );
    }
}

/// An in-process submit runs `on_replicate` on the caller's task, so it can
/// sit on `journal_gate` while the shard adopts a `StartView`. Granted the
/// gate afterwards, its prepare is the next op of the adopted journal and
/// the follower path would take it for one of the new view. A checkpoint it
/// ran first would keep the reconcile of the view waiting on the gate.
#[compio::test]
async fn given_a_submit_waiting_on_the_journal_gate_when_a_view_is_adopted_meanwhile_should_drop_the_prepare()
 {
    const CLIENT: u128 = 1;
    let (_dir, metadata) = primary_on_spy_bus([CLIENT]).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    commit_on_spy_bus_primary(&metadata, create_stream_request(CLIENT, 1, "committed")).await;
    assert_eq!(
        consensus.commit_min(),
        1,
        "op 1 gives a checkpoint a subject"
    );
    // Each prepare from here on finds the journal at the margin.
    metadata.set_checkpoint_margin(usize::MAX);

    let held = metadata.journal_gate.try_acquire().unwrap();
    let waiting = compio::runtime::spawn({
        let metadata = Rc::clone(&metadata);
        async move {
            metadata
                .submit_request_in_process(create_stream_request(CLIENT, 2, "stale"))
                .await
        }
    });
    yield_now().await;
    assert_eq!(
        consensus.pipeline_len(),
        1,
        "the submit claims op 2 and waits on the gate"
    );
    adopt_view(consensus, 1, 1);
    drop(held);
    let reply = waiting.await.unwrap().unwrap();

    assert_eq!(
        iggy_binary_protocol::result_code(reply.body()),
        Some(IggyError::TransientNotCommitted.as_code()),
        "the caller learns the outcome is unknown and retries"
    );
    assert!(
        metadata
            .journal
            .as_ref()
            .unwrap()
            .handle()
            .header(2)
            .is_none(),
        "a prepare of view 0 must not enter the journal of view 1"
    );
    assert_eq!(
        metadata.coordinator.as_ref().unwrap().last_checkpoint().0,
        0,
        "a prepare of view 0 must not run a checkpoint in view 1"
    );
    for backup in 1..=2 {
        assert_eq!(
            sent_prepare_ops(consensus.message_bus(), backup),
            [1],
            "backup {backup} must not be sent a prepare of the view that ended"
        );
    }
}

/// The submit holds `journal_gate` across the forced checkpoint, and the
/// snapshot write yields to the shard. A `StartView` adopted meanwhile makes
/// this replica a backup of the new view before the prepare is appended.
#[compio::test]
async fn given_a_submit_inside_its_checkpoint_when_a_view_is_adopted_meanwhile_should_drop_the_prepare()
 {
    const CLIENT: u128 = 1;
    let (_dir, metadata) = primary_on_spy_bus([CLIENT]).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    commit_on_spy_bus_primary(&metadata, create_stream_request(CLIENT, 1, "committed")).await;
    assert_eq!(
        consensus.commit_min(),
        1,
        "op 1 gives the checkpoint a subject"
    );
    // Each prepare from here on finds the journal at the margin.
    metadata.set_checkpoint_margin(usize::MAX);

    let checkpointing = compio::runtime::spawn({
        let metadata = Rc::clone(&metadata);
        async move {
            metadata
                .submit_request_in_process(create_stream_request(CLIENT, 2, "stale"))
                .await
        }
    });
    yield_now().await;
    assert!(
        metadata.checkpoint_lock.try_acquire().is_none(),
        "the submit must be inside its checkpoint"
    );
    adopt_view(consensus, 1, 1);
    let reply = checkpointing.await.unwrap().unwrap();

    assert_eq!(
        iggy_binary_protocol::result_code(reply.body()),
        Some(IggyError::TransientNotCommitted.as_code()),
        "the caller learns the outcome is unknown and retries"
    );
    assert!(
        metadata
            .journal
            .as_ref()
            .unwrap()
            .handle()
            .header(2)
            .is_none(),
        "a prepare of view 0 must not enter the journal of view 1"
    );
    assert_eq!(
        consensus.sequencer().current_sequence(),
        1,
        "a prepare of view 0 must not move the sequencer of view 1"
    );
    for backup in 1..=2 {
        assert_eq!(
            sent_prepare_ops(consensus.message_bus(), backup),
            [1],
            "backup {backup} must not be sent a prepare of the view that ended"
        );
    }
}

/// A prepare granted the gate during a view change still lands, on the
/// follower path when another replica leads the next view. That view can be
/// adopted while the prepare appends, and its op is not one of the view's log.
#[compio::test]
async fn given_a_submit_inside_its_append_when_a_view_is_adopted_meanwhile_should_keep_the_sequencer_of_the_view()
 {
    const CLIENT: u128 = 1;
    const NEXT_VIEW: u32 = 2;
    let (_dir, metadata) = primary_on_spy_bus([CLIENT]).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap();

    let held = metadata.journal_gate.try_acquire().unwrap();
    let appending = compio::runtime::spawn({
        let metadata = Rc::clone(&metadata);
        async move {
            metadata
                .submit_request_in_process(create_stream_request(CLIENT, 1, "stale"))
                .await
        }
    });
    yield_now().await;
    assert_eq!(
        consensus.pipeline_len(),
        1,
        "the submit claims op 1 and waits on the gate"
    );
    // A primary joins only a vote of a replica that is two views ahead.
    let vote = StartViewChangeHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 1,
        size: u32::try_from(size_of::<StartViewChangeHeader>()).unwrap(),
        view: NEXT_VIEW,
        release: 0,
        command: Command::StartViewChange,
        replica: 1,
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        group: server_common::sharding::METADATA_GROUP,
        partition_incarnation: 0,
        reserved: [0; 112],
    };
    consensus.handle_start_view_change(PlaneKind::Metadata, &vote);
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::ViewChange, NEXT_VIEW),
        "the replica must be changing to view {NEXT_VIEW}"
    );
    drop(held);
    yield_now().await;
    assert!(
        journal.handle().header(1).is_none(),
        "the write must still be in flight"
    );
    adopt_view(consensus, NEXT_VIEW, 0);
    appending.await.unwrap().unwrap();

    assert!(
        journal.handle().header(1).is_some(),
        "the write in flight lands, for the reconcile of the view to remove"
    );
    assert_eq!(
        consensus.sequencer().current_sequence(),
        0,
        "a prepare of view 0 must not move the sequencer of view {NEXT_VIEW}"
    );
}

/// The primary of a three-replica group at view 0, on a bus that records its
/// sends, with a session for each of `clients` and checkpoints armed.
async fn primary_on_spy_bus(
    clients: impl IntoIterator<Item = u128>,
) -> (
    tempfile::TempDir,
    Rc<IggyMetadata<VsrConsensus<ReplicaSendSpyBus>, PrepareJournal, (), TestMux>>,
) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join(crate::impls::METADATA_DIR)).unwrap();
    let journal = PrepareJournal::open(&dir.path().join("journal.wal"), 0)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        server_common::sharding::METADATA_GROUP,
        ReplicaSendSpyBus::default(),
        LocalPipeline::new(),
    );
    consensus.init();
    grant_metadata_quorum_lease(&consensus);
    let metadata = Rc::new(IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        TestMux::default(),
        Some(dir.path().to_path_buf()),
    ));
    for client in clients {
        metadata
            .client_table
            .borrow_mut()
            .commit_register(client, 0, [0x5a; 32], register_reply(client, 1))
            .unwrap();
    }
    (dir, metadata)
}

/// Commits `request` as the next op of that primary: its own ack and the
/// ack of backup 1 make the quorum.
async fn commit_on_spy_bus_primary(
    metadata: &IggyMetadata<VsrConsensus<ReplicaSendSpyBus>, PrepareJournal, (), TestMux>,
    request: Message<RoutedRequestHeader>,
) {
    const BACKUP: u8 = 1;
    let consensus = metadata.consensus.as_ref().unwrap();
    let prepare = metadata.prepare_request(request).unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &prepare);
    metadata.on_replicate(prepare).await;
    let mut loopback = Vec::new();
    consensus.drain_loopback_into(&mut loopback);
    let own_ack = loopback
        .pop()
        .unwrap()
        .try_into_typed::<PrepareOkHeader>()
        .unwrap();
    let backup_ack: Message<PrepareOkHeader> =
        Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>()).transmute_header(|_, ack| {
            *ack = PrepareOkHeader {
                replica: BACKUP,
                ..*own_ack.header()
            };
        });
    metadata.on_ack(own_ack).await;
    metadata.on_ack(backup_ack).await;
}

/// Adopts `view` from its primary with a log that ends at the committed
/// `head`, as the shard does on a `StartView`.
pub(super) fn adopt_view<B: MessageBus>(consensus: &VsrConsensus<B>, view: u32, head: u64) {
    let start_view = StartViewHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 1,
        size: u32::try_from(size_of::<StartViewHeader>()).unwrap(),
        view,
        release: 0,
        command: Command::StartView,
        replica: consensus.primary_index(view),
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        op: head,
        commit: head,
        group: server_common::sharding::METADATA_GROUP,
        partition_incarnation: 0,
        reserved: [0; 80],
        incarnation: 0,
    };
    let adopted = consensus.handle_start_view(PlaneKind::Metadata, &start_view, &[]);
    assert!(!adopted.is_empty(), "the replica adopts view {view}");
}
