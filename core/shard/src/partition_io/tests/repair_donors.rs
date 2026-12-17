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

/// Seven replicas: the requester committed ops 1..=2 in view 1, adopted view 2
/// at op 2 and learned commit 3 from view 2's primary. A stale donor serves the
/// op 3 view 1 prepared, which view 2 replaced. Nothing the requester holds
/// vouches for it, so it is refused and the window is re-requested from the
/// primary, whose op 3 commits instead.
#[compio::test]
async fn given_a_stale_donor_serving_an_abandoned_op_when_commit_covers_it_should_commit_the_primary_op()
 {
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = capture_repair_requests(&bus);
    crate::test_support::connect_replica_on(&bus, STALE_SHAPE_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let (abandoned, committed) = Box::pin(requester_past_an_abandoned_op(
        &owner,
        &bus,
        namespace,
        STALE_SHAPE_DONOR,
    ))
    .await;

    owner.on_repair_prepare(as_repair_prepare(abandoned)).await;
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    assert_eq!(
        partition.consensus().commit_min(),
        STALE_SHAPE_COMMITTED,
        "the abandoned op committed"
    );
    assert!(!partition.log.journal().inner.holds_op(STALE_SHAPE_OP));
    let session = partition.repair().copied().unwrap();
    assert_eq!(session.peer, STALE_SHAPE_PRIMARY);
    assert_ne!(session.nonce, STALE_SHAPE_NONCE);
    let request = requests.borrow_mut().pop().expect("a re-request");
    assert_eq!(
        (
            request.0,
            request.1.nonce,
            request.1.from_op,
            request.1.to_op
        ),
        (
            STALE_SHAPE_PRIMARY,
            session.nonce,
            STALE_SHAPE_OP,
            STALE_SHAPE_OP
        )
    );

    owner
        .on_repair_range_reply(&repair_done(
            namespace,
            STALE_SHAPE_DONOR,
            STALE_SHAPE_NONCE,
            STALE_SHAPE_OP,
        ))
        .await;
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(
        partition
            .repair()
            .map(|standing| (standing.peer, standing.nonce)),
        Some((session.peer, session.nonce))
    );
    assert!(!partition.log.journal().inner.holds_op(STALE_SHAPE_OP));
    assert!(requests.borrow().is_empty());

    commit_from_primary(&owner, namespace, &committed, session.nonce).await;
}

/// Bodies name no sender, so a body that the session's peer did not serve
/// is told apart only by the gates: one nothing vouches for is refused, and
/// the session against the primary stands.
#[compio::test]
async fn given_a_body_from_a_peer_outside_the_session_when_nothing_vouches_for_it_should_refuse_it()
{
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = capture_repair_requests(&bus);
    crate::test_support::connect_replica_on(&bus, STALE_SHAPE_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let (abandoned, committed) = Box::pin(requester_past_an_abandoned_op(
        &owner,
        &bus,
        namespace,
        STALE_SHAPE_PRIMARY,
    ))
    .await;

    owner.on_repair_prepare(as_repair_prepare(abandoned)).await;
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    assert_eq!(partition.consensus().commit_min(), STALE_SHAPE_COMMITTED);
    assert!(!partition.log.journal().inner.holds_op(STALE_SHAPE_OP));
    let session = partition.repair().copied().unwrap();
    assert_eq!(
        (session.peer, session.nonce),
        (STALE_SHAPE_PRIMARY, STALE_SHAPE_NONCE)
    );
    assert!(requests.borrow().is_empty());

    commit_from_primary(&owner, namespace, &committed, session.nonce).await;
}

/// Repair rotates off a peer that served an abandoned branch. The primary's
/// prepares are never spliced onto the bodies that branch left unproven, the
/// proof walk removes the branch from the view's head down, and the old
/// peer's late bodies and terminator change nothing.
#[compio::test]
async fn given_an_abandoned_branch_from_the_previous_peer_when_repair_rotates_should_never_splice_it()
 {
    const REPLICAS: u8 = 5;
    const REQUESTER: u8 = 4;
    const OLD_PEER: u8 = 1;
    const OLD_NONCE: u128 = 1;
    const NEW_VIEW: u32 = 2;
    const PRIMARY: u8 = 2;
    const APPLIED: u64 = 2;
    const FORK: u64 = 3;
    const HEAD: u64 = 6;
    const CHUNK: u64 = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = capture_repair_requests(&bus);
    crate::test_support::connect_replica_on(&bus, PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_chunk_max(CHUNK);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let abandoned = abandoned_branch(&prepares, FORK);
    let canonical = |op: u64| prepares[usize::try_from(op - 1).unwrap()].clone();
    let branch = |op: u64| abandoned[usize::try_from(op - FORK).unwrap()].clone();
    let checksum = |prepare: Message<PrepareHeader>| Some(prepare.header().checksum);
    let mut partition =
        repairing_replica(&bus, namespace, (REQUESTER, REPLICAS), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for op in 1..=APPLIED {
        partition.on_replicate(canonical(op)).await;
    }
    partition.consensus().advance_commit_max(APPLIED);
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    assert_eq!(partition.consensus().commit_min(), APPLIED);
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            HEAD,
            HEAD,
            &[*canonical(HEAD).header()],
        ))
        .await;
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    assert!(partition.consensus().view_log_unproven());
    let session = partition.repair_mut().unwrap();
    session.peer = OLD_PEER;
    session.nonce = OLD_NONCE;
    requests.borrow_mut().clear();
    let held = |op: u64| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .unwrap()
            .log
            .journal()
            .inner
            .header_by_op(op)
            .map(|header| header.checksum)
    };

    // The view's head bridges op 6, so the walk asks for 3..=5. The old peer
    // serves them with its op 3 delayed. Nothing held is next to op 4, so it
    // waits for the walk; op 5 does not chain to the view's head.
    for op in FORK + 1..=HEAD {
        owner.on_repair_prepare(as_repair_prepare(branch(op))).await;
    }
    assert_eq!(held(4), checksum(branch(4)));
    assert_eq!(held(5), None);
    assert_eq!(held(HEAD), None);
    let session = partition.repair().copied().unwrap();
    assert_eq!(session.peer, PRIMARY);
    assert_ne!(session.nonce, OLD_NONCE);
    // The branch's op 4 is held below the hole, so the window starts above it.
    let request = requests.borrow_mut().pop().expect("a re-request");
    assert_eq!(
        (
            request.0,
            request.1.nonce,
            request.1.from_op,
            request.1.to_op
        ),
        (PRIMARY, session.nonce, HEAD - 1, HEAD - 1)
    );
    owner
        .on_repair_range_reply(&repair_done(namespace, OLD_PEER, OLD_NONCE, HEAD - 1))
        .await;
    assert_eq!(
        partition
            .repair()
            .map(|standing| (standing.peer, standing.nonce)),
        Some((session.peer, session.nonce))
    );
    assert!(requests.borrow().is_empty());

    // The primary's chunk. Op 3 chains to the committed prefix but not to the
    // branch's op 4 above it. Op 5 chains to the view's head, and the walk
    // removes the branch's op 4.
    owner
        .on_repair_prepare(as_repair_prepare(canonical(FORK)))
        .await;
    assert_eq!(held(FORK), None, "op 3 spliced under the abandoned branch");
    for op in FORK + 1..HEAD {
        owner
            .on_repair_prepare(as_repair_prepare(canonical(op)))
            .await;
    }
    assert_eq!(held(4), None);
    assert_eq!(held(5), checksum(canonical(5)));

    for op in FORK + 1..=HEAD {
        owner.on_repair_prepare(as_repair_prepare(branch(op))).await;
    }
    owner
        .on_repair_range_reply(&repair_done(namespace, OLD_PEER, OLD_NONCE, HEAD - 1))
        .await;
    assert_eq!(held(4), None, "a late body from the old peer was journaled");
    assert_eq!(held(5), checksum(canonical(5)));
    assert_eq!(
        held(HEAD),
        None,
        "a late body from the old peer was journaled"
    );
    assert!(requests.borrow().is_empty());

    for (served_through, window) in [(HEAD - 1, FORK..=4), (4, HEAD..=HEAD)] {
        owner
            .on_repair_range_reply(&repair_done(
                namespace,
                PRIMARY,
                session.nonce,
                served_through,
            ))
            .await;
        let request = requests.borrow_mut().pop().expect("the next chunk");
        assert_eq!(request.1.from_op..=request.1.to_op, window);
        for op in window {
            owner
                .on_repair_prepare(as_repair_prepare(canonical(op)))
                .await;
        }
    }
    assert!(!partition.consensus().view_log_unproven());
    owner
        .on_repair_prepare(as_repair_prepare(branch(FORK)))
        .await;
    assert_eq!(held(FORK), checksum(canonical(FORK)));

    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    while partition.consensus().commit_min() < HEAD {
        let before = partition.consensus().commit_min();
        partition
            .commit_journal(owner.plane.partitions().config())
            .await;
        assert!(partition.consensus().commit_min() > before);
    }
    for op in FORK..=HEAD {
        assert_eq!(held(op), checksum(canonical(op)), "op {op}");
    }
}

#[compio::test]
async fn given_a_blank_start_view_head_when_repair_arrives_should_preserve_and_prove_history() {
    const HEAD: u64 = 3;
    for held in [false, true] {
        for canonical in [true, false] {
            let (bus, _probes) = probe_capturing_bus();
            let (owner, _sender) = test_owner(&bus, None);
            let namespace = IggyNamespace::new(0, 0, 0);
            let prepares = Box::pin(blank_head_backup(&owner, &bus, namespace, HEAD, held)).await;
            let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
            // Bodies stamped in an older view prove nothing, but stay held.
            assert!(partition.consensus().view_log_unproven());
            assert!((1..=HEAD).all(|op| partition.log.journal().inner.holds_op(op)));
            assert!(partition.view_fence_unanchored());
            partition
                .commit_journal(owner.plane.partitions().config())
                .await;
            assert_eq!(partition.consensus().commit_min(), 0);

            let head = *prepares.last().unwrap().header();
            let answer = if canonical { head } else { forked(head) };
            owner
                .on_start_view(start_view_suffix(
                    namespace,
                    BLANK_HEAD_VIEW,
                    HEAD,
                    HEAD,
                    &[answer],
                ))
                .await;
            let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
            partition
                .commit_journal(owner.plane.partitions().config())
                .await;
            if canonical {
                assert!(!partition.view_fenced());
                assert_eq!(partition.consensus().commit_min(), HEAD);
            } else {
                assert!(
                    partition.consensus().commit_min() < HEAD,
                    "held={held}: a head the view names differently must not commit"
                );
            }
        }
    }
}

#[compio::test]
async fn given_a_probe_answer_naming_a_held_entry_differently_when_proving_should_not_commit_it() {
    const HEAD: u64 = 4;
    let (bus, _probes) = probe_capturing_bus();
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = Box::pin(blank_head_backup(&owner, &bus, namespace, HEAD, true)).await;
    let headers: Vec<_> = prepares.iter().map(|prepare| *prepare.header()).collect();
    // The lowest sealed header anchors the fence below the diverging head.
    let answer = [forked(headers[3]), headers[2], headers[1]];
    owner
        .on_start_view(start_view_suffix(
            namespace,
            BLANK_HEAD_VIEW,
            HEAD,
            HEAD,
            &answer,
        ))
        .await;
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    assert!(partition.consensus().commit_min() < HEAD);
    assert!(partition.view_truncation_pending() || !partition.log.journal().inner.holds_op(HEAD));
}

const BLANK_HEAD_VIEW: u32 = 3;

/// A bus that records the `RequestStartView` probes sent to the view's primary.
fn probe_capturing_bus() -> (Rc<IggyMessageBus>, Rc<RefCell<Vec<RequestStartViewHeader>>>) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let probes = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&probes);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::RequestStartView {
            let probe = Message::<RequestStartViewHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            captured.borrow_mut().push(*probe.header());
        }
        Ok(())
    }));
    let primary = u8::try_from(BLANK_HEAD_VIEW % 3).unwrap();
    crate::test_support::connect_replica_on(&bus, primary, 1);
    (bus, probes)
}

/// A backup that adopted [`BLANK_HEAD_VIEW`] from a `StartView` with a blank head
/// and then received the history up to `head` through repair, in bodies stamped
/// by an older view that the view's log does not vouch for. With `journaled`, it
/// held that history before the adoption.
async fn blank_head_backup(
    owner: &IoTestShard,
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    head: u64,
    journaled: bool,
) -> Vec<Message<PrepareHeader>> {
    let prepares = primary_prepares(bus, namespace, head).await;
    let mut partition = repairing_replica(bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    if journaled {
        for prepare in &prepares {
            partition.on_replicate(prepare.clone()).await;
        }
    }
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    owner
        .on_start_view(start_view_suffix(
            namespace,
            BLANK_HEAD_VIEW,
            head,
            head,
            &[consensus::dvc_blank(head)],
        ))
        .await;
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert!(partition.consensus().view_log_unproven());
    assert!(!partition.view_truncation_pending());
    assert_eq!(partition.log.journal().inner.holds_op(head), journaled);
    let repaired: Vec<_> = if journaled {
        prepares.last().into_iter().cloned().collect()
    } else {
        prepares.clone()
    };
    for prepare in repaired.into_iter().rev() {
        owner
            .on_repair_prepare(prepare.transmute_header(
                |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
                    repaired.0 = header;
                    repaired.0.command = Command::RepairPrepare;
                },
            ))
            .await;
    }
    prepares
}

/// A sealed header at the same op and on the same parent as `header`, naming a
/// different entry.
fn forked(header: PrepareHeader) -> PrepareHeader {
    let mut fork = header;
    fork.checksum_body ^= 1;
    fork.checksum = fork.identity_checksum();
    assert_ne!(fork.checksum, header.checksum);
    fork
}

#[compio::test]
async fn given_a_blank_start_view_head_when_repair_arrives_should_require_vouched_history() {
    const HEAD: u64 = 1;
    const NEW_VIEW: u32 = 3;
    for held in [false, true] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let prepares = primary_prepares(&bus, namespace, HEAD).await;
        let prepare = prepares.into_iter().next().unwrap();
        let mut partition =
            repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
        partition.set_repair(None);
        if held {
            partition.on_replicate(prepare.clone()).await;
        }
        owner.plane.partitions().remove(&namespace).unwrap();
        owner.plane.partitions().insert(namespace, partition);
        owner
            .on_start_view(start_view_suffix(
                namespace,
                NEW_VIEW,
                HEAD,
                HEAD,
                &[consensus::dvc_blank(HEAD)],
            ))
            .await;
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        assert!(partition.consensus().view_log_unproven());
        assert!(!partition.view_truncation_pending());
        assert_eq!(partition.log.journal().inner.holds_op(HEAD), held);
        let vouched =
            consensus::restamp_prepare_view(prepare.clone().into_frozen(), NEW_VIEW).unwrap();
        let vouched =
            Message::<PrepareHeader>::try_from(Owned::copy_from_slice(vouched.as_slice())).unwrap();
        let repaired = prepare.transmute_header(
            |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
                repaired.0 = header;
                repaired.0.command = Command::RepairPrepare;
            },
        );
        owner.on_repair_prepare(repaired).await;
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        assert!(partition.consensus().view_log_unproven());
        assert_eq!(partition.consensus().commit_min(), 0);
        let repaired = vouched.transmute_header(
            |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
                repaired.0 = header;
                repaired.0.command = Command::RepairPrepare;
            },
        );
        owner.on_repair_prepare(repaired).await;
        let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
        assert!(!partition.consensus().view_log_unproven());
        partition
            .commit_journal(owner.plane.partitions().config())
            .await;
        assert_eq!(partition.consensus().commit_min(), HEAD);
    }
}

/// The primary retransmits an op until the backup acknowledges it. Journal
/// repair can take minutes to reach one partition of a busy node. So the
/// retransmit of a missing head must prove the log of the view, as its
/// repaired copy does.
#[compio::test]
async fn given_a_hole_at_a_blank_start_view_head_when_its_retransmit_arrives_should_prove_the_view_log()
 {
    const HEAD: u64 = 1;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let prepare = prepares.into_iter().next().unwrap();
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            HEAD,
            HEAD,
            &[consensus::dvc_blank(HEAD)],
        ))
        .await;
    let retransmit = consensus::restamp_prepare_view(prepare.into_frozen(), NEW_VIEW).unwrap();
    let retransmit =
        Message::<PrepareHeader>::try_from(Owned::copy_from_slice(retransmit.as_slice())).unwrap();

    owner.on_message(MessageBag::Prepare(retransmit)).await;

    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert!(
        partition.log.journal().inner.holds_op(HEAD),
        "the retransmit must fill the hole at the head"
    );
    assert!(
        !partition.consensus().view_log_unproven(),
        "the filled head must prove the log of the view"
    );
    assert_eq!(partition.consensus().commit_min(), HEAD);
}

/// The seven-replica stale-donor shape of
/// [`requester_past_an_abandoned_op`]: view 2's primary, a donor still on view
/// 1's log and the requester between them.
const STALE_SHAPE_REPLICAS: u8 = 7;

const STALE_SHAPE_REQUESTER: u8 = 4;

const STALE_SHAPE_DONOR: u8 = 3;

const STALE_SHAPE_VIEW: u32 = 2;

const STALE_SHAPE_PRIMARY: u8 = 2;

const STALE_SHAPE_COMMITTED: u64 = 2;

const STALE_SHAPE_OP: u64 = 3;

const STALE_SHAPE_NONCE: u128 = 1;

/// Installs a requester that committed ops 1..=2 in view 1, adopted
/// [`STALE_SHAPE_VIEW`] at op 2 and learned commit 3 from its primary, with a
/// repair session for op 3 against `peer`. Returns view 1's op 3, which the
/// view replaced, and the op 3 the view's primary prepared.
async fn requester_past_an_abandoned_op(
    owner: &IoTestShard,
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    peer: u8,
) -> (Message<PrepareHeader>, Message<PrepareHeader>) {
    let mut prepares = primary_prepares(bus, namespace, STALE_SHAPE_OP).await;
    let abandoned = prepares.pop().unwrap();
    let committed = abandoned
        .clone()
        .transmute_header(|previous, header: &mut PrepareHeader| {
            *header = previous;
            header.view = STALE_SHAPE_VIEW;
            header.timestamp += 1;
            header.checksum = header.identity_checksum();
        });
    let mut partition = repairing_replica(
        bus,
        namespace,
        (STALE_SHAPE_REQUESTER, STALE_SHAPE_REPLICAS),
        peer,
        0,
        0,
    );
    partition.set_repair(None);
    for prepare in &prepares {
        partition.on_replicate(prepare.clone()).await;
    }
    partition
        .consensus()
        .advance_commit_max(STALE_SHAPE_COMMITTED);
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    owner
        .on_start_view(start_view_suffix(
            namespace,
            STALE_SHAPE_VIEW,
            STALE_SHAPE_COMMITTED,
            STALE_SHAPE_COMMITTED,
            &[*prepares.last().unwrap().header()],
        ))
        .await;
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    assert_eq!(partition.consensus().commit_min(), STALE_SHAPE_COMMITTED);
    assert!(!partition.consensus().view_log_unproven());
    partition.consensus().advance_commit_max(STALE_SHAPE_OP);
    partition.set_repair(Some(RepairSession {
        nonce: STALE_SHAPE_NONCE,
        view: STALE_SHAPE_VIEW,
        from_op: STALE_SHAPE_OP,
        commit_to_op: STALE_SHAPE_OP,
        fetch_to_op: STALE_SHAPE_OP,
        floor: None,
        floor_pulled_from: 0,
        requested_from: Some(STALE_SHAPE_OP),
        peer,
        idle_ticks: 0,
    }));
    (abandoned, committed)
}

/// The primary of [`STALE_SHAPE_VIEW`] serves `committed` to the session
/// `nonce`, which then commits it.
async fn commit_from_primary(
    owner: &IoTestShard,
    namespace: IggyNamespace,
    committed: &Message<PrepareHeader>,
    nonce: u128,
) {
    owner
        .on_repair_prepare(as_repair_prepare(committed.clone()))
        .await;
    owner
        .on_repair_range_reply(&repair_done(
            namespace,
            STALE_SHAPE_PRIMARY,
            nonce,
            STALE_SHAPE_OP,
        ))
        .await;
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    assert_eq!(partition.consensus().commit_min(), STALE_SHAPE_OP);
    assert_eq!(
        partition
            .log
            .journal()
            .inner
            .header_by_op(STALE_SHAPE_OP)
            .map(|header| header.checksum),
        Some(committed.header().checksum)
    );
}

/// The branch an earlier view's primary prepared on top of op `fork - 1` and
/// no later view committed: another prepare at each op of `canonical` from
/// `fork` on, each chained to the branch's previous op.
fn abandoned_branch(
    canonical: &[Message<PrepareHeader>],
    fork: u64,
) -> Vec<Message<PrepareHeader>> {
    let fork = usize::try_from(fork).unwrap();
    let mut parent = canonical[fork - 2].header().checksum;
    canonical[fork - 1..]
        .iter()
        .map(|prepare| {
            let chained_to = parent;
            let abandoned =
                prepare
                    .clone()
                    .transmute_header(|previous, header: &mut PrepareHeader| {
                        *header = previous;
                        header.timestamp += 1;
                        header.parent = chained_to;
                        header.checksum = header.identity_checksum();
                    });
            parent = abandoned.header().checksum;
            abandoned
        })
        .collect()
}

/// Every `RequestPrepares` the shard sends to a claimed replica, with that
/// replica.
fn capture_repair_requests(bus: &IggyMessageBus) -> Rc<RefCell<Vec<(u8, RequestPreparesHeader)>>> {
    let requests = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&requests);
    bus.set_replica_forward_fn(Box::new(move |replica, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::RequestPrepares {
            let request = Message::<RequestPreparesHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            captured.borrow_mut().push((replica, *request.header()));
        }
        Ok(())
    }));
    requests
}

/// The primary of the view that [`backup_whose_proof_climbed`] adopts.
const NEW_PRIMARY: u8 = 0;

/// A backup whose view proof climbed to the head of the new view, the last op
/// it lacks and the one it asked for, with the prepare of that op.
async fn backup_whose_proof_climbed() -> (IoTestShard, IggyNamespace, Message<PrepareHeader>) {
    const APPLIED: u64 = 2;
    const NEW_HEAD: u64 = 6;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = capture_repair_requests(&bus);
    crate::test_support::connect_replica_on(&bus, NEW_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut prepares = primary_prepares(&bus, namespace, NEW_HEAD).await;
    let applied = usize::try_from(APPLIED).unwrap();
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for prepare in &prepares[..applied] {
        partition.on_replicate(prepare.clone()).await;
    }
    partition.consensus().advance_commit_max(APPLIED);
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            NEW_HEAD,
            NEW_HEAD,
            &[*prepares.last().unwrap().header()],
        ))
        .await;
    for prepare in prepares[applied..prepares.len() - 1].iter().rev() {
        owner
            .on_repair_prepare(as_repair_prepare(prepare.clone()))
            .await;
    }
    let last = requests
        .borrow()
        .last()
        .map(|(peer, request)| (*peer, request.from_op));
    assert_eq!(
        last,
        Some((NEW_PRIMARY, NEW_HEAD)),
        "the climbed proof op is requested"
    );
    (owner, namespace, prepares.pop().unwrap())
}

/// The request for an op that the view proof climbed to is a request of its
/// own, so the stall retry waits by how late that op arrived.
#[compio::test]
async fn given_a_view_proof_that_climbs_when_its_op_arrives_late_should_wait_longer_before_asking_again()
 {
    const WAITED_TICKS: u32 = 50;
    const RETRY_TICKS: u32 = 1_000;
    let (owner, namespace, head) = Box::pin(backup_whose_proof_climbed()).await;

    for _ in 0..WAITED_TICKS {
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace)
            .unwrap()
            .age_repair_request();
    }
    owner.on_repair_prepare(as_repair_prepare(head)).await;

    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(
        partition.repair_answer_wait_ticks(RETRY_TICKS),
        2 * WAITED_TICKS
    );
}

/// What a donor served, and how long its answer took, says nothing about the
/// primary that replaces it.
#[compio::test]
async fn given_a_donor_that_served_when_repair_turns_to_the_primary_should_count_none_of_it_for_the_primary()
 {
    const DONOR: u8 = REPAIR_PRIMARY;
    const DONOR_WAITED_TICKS: u32 = 50;
    const RETRY_TICKS: u32 = 1_000;
    let (owner, namespace, head) = Box::pin(backup_whose_proof_climbed()).await;
    {
        let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
        partition.repair_mut().unwrap().peer = DONOR;
        partition.note_silent_repair_retry();
        assert_eq!(
            partition.repair_retry_backoff_shift(),
            1,
            "the donor served"
        );
        for _ in 0..DONOR_WAITED_TICKS {
            partition.age_repair_request();
        }
    }

    let refused = head
        .clone()
        .transmute_header(|previous, header: &mut PrepareHeader| {
            *header = previous;
            header.timestamp += 1;
            header.checksum = header.identity_checksum();
        });
    owner.on_repair_prepare(as_repair_prepare(refused)).await;

    {
        let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
        assert_eq!(partition.repair().unwrap().peer, NEW_PRIMARY);
        partition.note_silent_repair_retry();
        assert_eq!(partition.repair_retry_backoff_shift(), 0);
    }
    owner.on_repair_prepare(as_repair_prepare(head)).await;
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(partition.repair_answer_wait_ticks(RETRY_TICKS), 0);
}
