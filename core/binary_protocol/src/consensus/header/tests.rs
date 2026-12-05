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

use std::mem::offset_of;

// The byte-level twin exists for frames whose operation byte does not
// cast; if it ever disagrees with the typed method, a genuine
// newer-release prepare would be reported as corruption.
#[test]
fn given_a_prepare_restamped_with_another_epoch_when_hashing_should_keep_its_identity() {
    let header = PrepareHeader {
        command: Command::Prepare,
        view: 3,
        op: 11,
        parent: 0xBEEF,
        operation: Operation::SendMessages,
        size: u32::try_from(HEADER_SIZE).expect("header size fits in u32"),
        ..Default::default()
    };
    let moved = PrepareHeader {
        configuration_epoch: 4,
        view: 1,
        ..header
    };

    assert_eq!(header.identity_checksum(), moved.identity_checksum());
    assert_eq!(
        prepare_identity_checksum_bytes(
            bytemuck::bytes_of(&moved)
                .try_into()
                .expect("prepare is one header")
        ),
        moved.identity_checksum()
    );
    let other_op = PrepareHeader { op: 12, ..moved };
    assert_ne!(header.identity_checksum(), other_op.identity_checksum());
}

#[test]
fn given_every_replica_header_when_read_as_generic_should_expose_the_same_epoch_offset() {
    const {
        assert!(offset_of!(PrepareHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET);
        assert!(offset_of!(PrepareOkHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET);
        assert!(
            offset_of!(PrepareProgressHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET
        );
        assert!(
            offset_of!(StartViewChangeHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET
        );
        assert!(offset_of!(DoViewChangeHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET);
        assert!(offset_of!(StartViewHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET);
        assert!(
            offset_of!(RequestStartViewHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET
        );
        assert!(
            offset_of!(RequestPreparesHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET
        );
        assert!(
            offset_of!(RepairRangeReplyHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET
        );
        assert!(
            offset_of!(RequestStateTransferHeader, configuration_epoch)
                == CONFIGURATION_EPOCH_OFFSET
        );
        assert!(
            offset_of!(StateTransferTargetHeader, configuration_epoch)
                == CONFIGURATION_EPOCH_OFFSET
        );
        assert!(
            offset_of!(RequestStateChunkHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET
        );
        assert!(offset_of!(StateChunkHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET);
    }
    let prepare = PrepareHeader {
        command: Command::Prepare,
        configuration_epoch: 7,
        ..Default::default()
    };
    let generic: &GenericHeader = bytemuck::checked::from_bytes(bytemuck::bytes_of(&prepare));
    assert_eq!(generic.configuration_epoch, 7);
    let request = RequestHeader::default();
    let generic: &GenericHeader = bytemuck::checked::from_bytes(bytemuck::bytes_of(&request));
    assert_eq!(generic.configuration_epoch, 0);
}

#[test]
fn byte_level_identity_checksum_matches_the_typed_method() {
    let mut header = PrepareHeader {
        command: Command::Prepare,
        view: 42,
        op: 7,
        client: 0xCAFE,
        operation: Operation::CreateStream,
        size: u32::try_from(HEADER_SIZE).expect("header size fits in u32"),
        ..Default::default()
    };
    header.checksum = header.identity_checksum();

    let bytes: &[u8; HEADER_SIZE] = bytemuck::bytes_of(&header)
        .try_into()
        .expect("a consensus header is HEADER_SIZE bytes");
    assert_eq!(
        prepare_identity_checksum_bytes(bytes),
        header.identity_checksum()
    );
}
use super::CONFIGURATION_EPOCH_OFFSET;

use super::ReportClusterTransitionRequest;

use super::prepare_identity_checksum_bytes;
use super::{
    Command, CommitHeader, CommitReplyHeader, ConsensusError, ConsensusHeader, DoViewChangeHeader,
    EvictionHeader, EvictionReason, ForwardCompletionHeader, ForwardLogoutHeader,
    ForwardLogoutOutcome, ForwardLogoutResultHeader, ForwardRegisterHeader, ForwardRegisterOutcome,
    ForwardRegisterResultHeader, GenericHeader, HEADER_SIZE, LIFECYCLE_BATCH_HEADER_SIZE,
    LIFECYCLE_COMPLETION_SIZE, LIFECYCLE_COMPLETIONS_MAX, Operation, PrepareHeader,
    PrepareOkHeader, PrepareProgressHeader, RepairPrepareHeader, RepairRangeReplyHeader,
    ReplyHeader, RequestHeader, RequestPreparesHeader, RequestStartViewHeader,
    RequestStateChunkHeader, RequestStateTransferHeader, RoutedRequestHeader,
    StartViewChangeHeader, StartViewHeader, StateChunkHeader, StateTransferTargetHeader,
};

use crate::WireEncode;
use aligned_vec::{AVec, ConstAlign};

// bytemuck requires 16-byte alignment (see `ConsensusHeader` trait doc).
// `BytesMut::zeroed` works on glibc by accident, fails under Miri.
fn aligned_zeroed(size: usize) -> AVec<u8, ConstAlign<16>> {
    let mut v: AVec<u8, ConstAlign<16>> = AVec::new(16);
    v.resize(size, 0);
    v
}

/// A header-sized frame that satisfies `bytemuck`'s 16-byte alignment.
#[repr(C, align(16))]
struct AlignedFrame([u8; HEADER_SIZE]);

/// A minimal well-formed header of type `H`: own command and size, everything
/// else zero. Enough for the seal, which reads bytes rather than fields.
fn control_header<H: ConsensusHeader>() -> H {
    const COMMAND_OFF: usize = std::mem::offset_of!(GenericHeader, command);
    const SIZE_OFF: usize = std::mem::offset_of!(GenericHeader, size);

    let frame_len = u32::try_from(HEADER_SIZE).expect("HEADER_SIZE fits u32");
    let mut frame = AlignedFrame([0u8; HEADER_SIZE]);
    frame.0[COMMAND_OFF] = H::COMMAND as u8;
    frame.0[SIZE_OFF..SIZE_OFF + 4].copy_from_slice(&frame_len.to_le_bytes());
    *bytemuck::checked::try_from_bytes::<H>(&frame.0).expect("a zeroed frame is a valid header")
}

/// Seal a header, flip one bit at `offset`, and report `verify_frame`'s verdict.
fn tamper<H: ConsensusHeader>(mut header: H, offset: usize) -> Result<(), ConsensusError> {
    header.seal();
    let mut frame = AlignedFrame([0u8; HEADER_SIZE]);
    frame.0.copy_from_slice(bytemuck::bytes_of(&header));
    frame.0[offset] ^= 0x01;
    let tampered = bytemuck::checked::try_from_bytes::<H>(&frame.0)
        .expect("a single flipped bit stays a valid bit pattern here");
    tampered.verify_frame()
}

#[test]
fn given_a_sealed_control_header_when_verifying_should_accept() {
    macro_rules! seals {
        ($($header:ty),+ $(,)?) => {$({
            assert!(
                <$header>::FRAME_SEALED,
                "{} is a replica-to-replica control header and must seal",
                stringify!($header),
            );
            let mut header = control_header::<$header>();
            header.seal();
            assert_eq!(
                header.verify_frame(),
                Ok(()),
                "{} must accept its own seal",
                stringify!($header),
            );
        })+};
    }
    seals!(
        PrepareOkHeader,
        CommitHeader,
        CommitReplyHeader,
        PrepareProgressHeader,
        StartViewChangeHeader,
        DoViewChangeHeader,
        StartViewHeader,
        RequestStartViewHeader,
        RequestPreparesHeader,
        RepairRangeReplyHeader,
        RequestStateTransferHeader,
        StateTransferTargetHeader,
        RequestStateChunkHeader,
        StateChunkHeader,
        ForwardRegisterHeader,
        ForwardRegisterResultHeader,
        ForwardLogoutHeader,
        ForwardLogoutResultHeader,
        ForwardCompletionHeader,
    );
}

#[test]
fn given_any_covered_byte_when_flipped_should_reject() {
    // Why this seal exists. A `DoViewChange` nack bitset is a new primary's
    // authority to truncate: two nacks on three replicas reach
    // `quorum_nack_prepare` and discard a committed, client-acked op. The bitsets
    // ride the header, and TCP's checksum will not reliably catch one bit.
    // Every byte past `checksum` is covered, `checksum_body` included.
    for offset in size_of::<u128>()..HEADER_SIZE {
        let header = control_header::<DoViewChangeHeader>();
        // Skip offsets where the flipped bit is an invalid bit pattern, which
        // `try_from_bytes` rejects one layer earlier.
        if offset == std::mem::offset_of!(DoViewChangeHeader, command) {
            continue;
        }
        assert!(
            matches!(
                tamper(header, offset),
                Err(ConsensusError::FrameChecksumMismatch { .. })
            ),
            "byte {offset} is inside the seal and must be covered"
        );
    }
}

#[test]
fn given_a_sealed_partition_control_frame_when_its_incarnation_changes_should_reject() {
    const INCARNATION: u64 = 0x0123_4567_89AB_CDEF;
    macro_rules! check_incarnation {
        ($($header:ty),+ $(,)?) => {$({
            let mut header = control_header::<$header>();
            assert_eq!(header.partition_incarnation, 0);
            header.partition_incarnation = INCARNATION;
            let offset = offset_of!($header, partition_incarnation);
            assert_eq!(
                &bytemuck::bytes_of(&header)[offset..offset + size_of::<u64>()],
                &INCARNATION.to_le_bytes(),
            );
            for byte in offset..offset + size_of::<u64>() {
                assert!(
                    matches!(tamper(header, byte), Err(ConsensusError::FrameChecksumMismatch { .. })),
                    "{} incarnation byte {byte} must be sealed",
                    stringify!($header),
                );
            }
        })+};
    }
    check_incarnation!(
        PrepareProgressHeader,
        StartViewChangeHeader,
        DoViewChangeHeader,
        StartViewHeader,
        RequestStartViewHeader,
        RequestPreparesHeader,
        RepairRangeReplyHeader,
        RequestStateTransferHeader,
        StateTransferTargetHeader,
        RequestStateChunkHeader,
        StateChunkHeader,
    );
}

#[test]
fn given_an_unsealed_control_header_when_verifying_should_reject() {
    // No presence-keying: a zero checksum is a corrupt frame, not an old one.
    // Keying on "does this look sealed" leaves the layer bypassable by zeroing
    // the one field that decides whether anything is checked.
    let header = control_header::<DoViewChangeHeader>();
    assert_eq!(header.checksum, 0);
    assert!(matches!(
        header.verify_frame(),
        Err(ConsensusError::FrameChecksumMismatch { found: 0, .. })
    ));
}

#[test]
fn given_an_identity_or_client_header_when_verifying_should_abstain() {
    // `PrepareHeader` spends `checksum` on `identity_checksum`, which excludes
    // `view` so a re-stamped prepare keeps one identity; the client-facing three
    // are sealed on neither side yet. All must parse unchanged.
    const {
        assert!(!PrepareHeader::FRAME_SEALED);
        assert!(!RepairPrepareHeader::FRAME_SEALED);
        assert!(!RequestHeader::FRAME_SEALED);
        assert!(!ReplyHeader::FRAME_SEALED);
        assert!(!EvictionHeader::FRAME_SEALED);
        assert!(!GenericHeader::FRAME_SEALED);
    }

    let prepare = PrepareHeader {
        command: Command::Prepare,
        checksum: 0xdead_beef,
        ..Default::default()
    };
    assert_eq!(prepare.verify_frame(), Ok(()));
}

const DVC_PARTITION_INCARNATION: u64 = 0x0123_4567_89ab_cdef;

/// A `DoViewChange` as a sender stamps it, with an empty suffix.
fn do_view_change(flags: u8) -> DoViewChangeHeader {
    let mut header = control_header::<DoViewChangeHeader>();
    header.view = 7;
    header.log_view = 5;
    header.op = 42;
    header.commit = 40;
    header.group = 9;
    header.flags = flags;
    header.partition_incarnation = DVC_PARTITION_INCARNATION;
    header.seal();
    header
}

#[test]
fn given_untrusted_flag_when_round_tripped_should_keep_flag_and_field_offsets() {
    let header = do_view_change(DoViewChangeHeader::FLAG_UNTRUSTED_LOG);
    let mut frame = AlignedFrame([0u8; HEADER_SIZE]);
    frame.0.copy_from_slice(bytemuck::bytes_of(&header));

    assert_eq!(frame.0[156], DoViewChangeHeader::FLAG_UNTRUSTED_LOG);
    assert_eq!(frame.0[128..136], 42u64.to_le_bytes());
    assert_eq!(frame.0[136..144], 40u64.to_le_bytes());
    assert_eq!(frame.0[144..152], 9u64.to_le_bytes());
    assert_eq!(frame.0[152..156], 5u32.to_le_bytes());
    assert!(frame.0[157..216].iter().all(|&byte| byte == 0));
    assert_eq!(frame.0[216..224], DVC_PARTITION_INCARNATION.to_le_bytes());

    let decoded = bytemuck::checked::try_from_bytes::<DoViewChangeHeader>(&frame.0)
        .expect("a stamped header is a valid bit pattern");
    assert_eq!(*decoded, header);
    assert!(decoded.untrusted_log());
    assert_eq!(decoded.verify_frame(), Ok(()));
    assert_eq!(decoded.validate(), Ok(()));
}

#[test]
fn given_scanned_flag_when_round_tripped_should_keep_both_flags_and_validate() {
    let flags = DoViewChangeHeader::FLAG_UNTRUSTED_LOG | DoViewChangeHeader::FLAG_LOG_SCANNED;
    let header = do_view_change(flags);
    let mut frame = AlignedFrame([0u8; HEADER_SIZE]);
    frame.0.copy_from_slice(bytemuck::bytes_of(&header));

    assert_eq!(frame.0[156], 0b11);
    assert!(frame.0[157..216].iter().all(|&byte| byte == 0));
    let decoded = bytemuck::checked::try_from_bytes::<DoViewChangeHeader>(&frame.0)
        .expect("a stamped header is a valid bit pattern");
    assert_eq!(*decoded, header);
    assert!(decoded.untrusted_log());
    assert!(decoded.log_scanned());
    assert_eq!(decoded.verify_frame(), Ok(()));
    assert_eq!(decoded.validate(), Ok(()));
}

#[test]
fn given_zero_flags_when_decoded_should_read_as_trusted() {
    // What a build predating the flag sends in the same bytes.
    let header = do_view_change(0);
    assert!(!header.untrusted_log());
    assert!(!header.log_scanned());
    assert_eq!(header.validate(), Ok(()));
}

#[test]
fn given_unknown_flag_bit_when_validating_should_reject() {
    let known = DoViewChangeHeader::FLAGS_KNOWN;
    assert!(do_view_change(known).no_history_record());
    assert!(do_view_change(known).copy_gone());
    assert_eq!(do_view_change(known).validate(), Ok(()));
    for bit in 4..u8::BITS {
        let header = do_view_change(known | (1 << bit));
        assert!(
            matches!(header.validate(), Err(ConsensusError::InvalidField(_))),
            "flag bit {bit} has no meaning yet and must not be read past"
        );
    }
}

#[test]
fn given_a_recovery_challenge_without_progress_fields_when_validating_should_accept() {
    let probe = recovery_progress(PrepareProgressHeader::RECOVERY_PROBE);
    let mut high_half_only = probe;
    high_half_only.nonce = 0;
    high_half_only.observed_op = 1;
    let mut ready_reply = recovery_progress(PrepareProgressHeader::RECOVERY_REPLY);
    ready_reply.ready = 1;
    let mut unrecorded_reply = recovery_progress(PrepareProgressHeader::RECOVERY_REPLY);
    unrecorded_reply.recovery_flags = PrepareProgressHeader::NO_HISTORY_RECORD;
    let mut gone_reply = recovery_progress(PrepareProgressHeader::RECOVERY_REPLY);
    gone_reply.recovery_flags =
        PrepareProgressHeader::HISTORY_MISSING | PrepareProgressHeader::COPY_GONE;
    let mut empty_probe = probe;
    empty_probe.recovery_flags = PrepareProgressHeader::STORAGE_EMPTY;
    empty_probe.retired_nodes = 1 << 2;
    let mut retiring_reply = recovery_progress(PrepareProgressHeader::RECOVERY_REPLY);
    retiring_reply.retired_nodes = 1 << 2;
    let mut progress_probe = control_header::<PrepareProgressHeader>();
    progress_probe.kind = PrepareProgressHeader::PROBE;
    progress_probe.received_op = 3;
    progress_probe.held_op = 3;
    progress_probe.commit_op = 2;

    for (header, case) in [
        (probe, "probe"),
        (high_half_only, "challenge in the high half only"),
        (
            recovery_progress(PrepareProgressHeader::RECOVERY_REPLY),
            "reply that is not ready",
        ),
        (ready_reply, "ready reply"),
        (unrecorded_reply, "reply without a history record"),
        (gone_reply, "reply of a copy gone from its disk"),
        (
            empty_probe,
            "probe of an empty store asking to retire a node",
        ),
        (retiring_reply, "reply naming a retired node"),
        (progress_probe, "progress probe with a zero nonce"),
    ] {
        assert_eq!(header.validate(), Ok(()), "{case}");
    }
}

#[test]
fn given_a_malformed_recovery_frame_when_validating_should_reject_each_rule() {
    let malformed = |kind: u8, patch: fn(&mut PrepareProgressHeader)| {
        let mut header = recovery_progress(kind);
        patch(&mut header);
        header
    };
    let probe = PrepareProgressHeader::RECOVERY_PROBE;
    let reply = PrepareProgressHeader::RECOVERY_REPLY;
    for (header, case) in [
        (malformed(reply + 1, |_| {}), "unknown kind"),
        (
            malformed(reply, |header| header.ready = 2),
            "ready above one",
        ),
        (
            malformed(probe, |header| header.nonce = 0),
            "probe with a zero challenge",
        ),
        (
            malformed(reply, |header| header.nonce = 0),
            "reply with a zero challenge",
        ),
        (
            malformed(reply, |header| header.received_op = 1),
            "received op on a recovery frame",
        ),
        (
            malformed(probe, |header| header.held_op = 1),
            "held op on a recovery frame",
        ),
        (
            malformed(reply, |header| header.commit_op = 1),
            "commit op on a recovery frame",
        ),
        (malformed(probe, |header| header.ready = 1), "ready probe"),
        (
            malformed(probe, |header| header.incarnation = 0),
            "probe without the sender's incarnation",
        ),
        (
            malformed(reply, |header| header.incarnation = 0),
            "reply without the sender's incarnation",
        ),
        (
            malformed(probe, |header| {
                header.recovery_flags = PrepareProgressHeader::NO_HISTORY_RECORD;
            }),
            "probe with a reply flag",
        ),
        (
            malformed(reply, |header| {
                header.recovery_flags = PrepareProgressHeader::STORAGE_EMPTY;
            }),
            "reply with a probe flag",
        ),
        (
            malformed(reply, |header| header.recovery_flags = 1 << 4),
            "unknown recovery flag",
        ),
        (
            malformed(PrepareProgressHeader::PROBE, |header| {
                header.nonce = 1;
                header.incarnation = 0;
                header.retired_nodes = 1;
            }),
            "progress probe naming a retired node",
        ),
        (
            malformed(PrepareProgressHeader::PROBE, |header| {
                header.nonce = 1;
                header.incarnation = 3;
            }),
            "progress probe with an incarnation",
        ),
        (
            malformed(PrepareProgressHeader::REPLY, |header| {
                header.incarnation = 0;
                header.recovery_flags = PrepareProgressHeader::NO_HISTORY_RECORD;
            }),
            "progress reply with a recovery flag",
        ),
    ] {
        assert!(
            matches!(header.validate(), Err(ConsensusError::InvalidField(_))),
            "{case}"
        );
    }
}

#[test]
fn given_a_recovery_frame_when_reading_the_challenge_should_join_both_halves() {
    let mut header = recovery_progress(PrepareProgressHeader::RECOVERY_PROBE);
    header.observed_op = 0xFEDC_BA98_7654_3210;
    assert_eq!(
        header.recovery_challenge(),
        0xFEDC_BA98_7654_3210_0123_4567_89AB_CDEF
    );
}

/// A recovery frame with a challenge in the low half, the sender's
/// incarnation and no progress fields.
fn recovery_progress(kind: u8) -> PrepareProgressHeader {
    let mut header = control_header::<PrepareProgressHeader>();
    header.kind = kind;
    header.nonce = 0x0123_4567_89AB_CDEF;
    header.group = 9;
    header.partition_incarnation = 5;
    header.incarnation = 0x0F0E_0D0C;
    header
}

#[test]
fn all_headers_are_256_bytes() {
    assert_eq!(size_of::<GenericHeader>(), 256);
    assert_eq!(size_of::<RequestHeader>(), 256);
    assert_eq!(size_of::<ReplyHeader>(), 256);
    assert_eq!(size_of::<PrepareHeader>(), 256);
    assert_eq!(size_of::<PrepareOkHeader>(), 256);
    assert_eq!(size_of::<CommitHeader>(), 256);
    assert_eq!(size_of::<StartViewChangeHeader>(), 256);
    assert_eq!(size_of::<DoViewChangeHeader>(), 256);
    assert_eq!(size_of::<StartViewHeader>(), 256);
}

#[test]
fn generic_header_zero_copy() {
    let buf = aligned_zeroed(256);
    let header: &GenericHeader = bytemuck::checked::try_from_bytes(&buf).unwrap();
    assert_eq!(header.command, Command::Reserved);
    assert_eq!(header.size, 0);
}

#[test]
fn request_header_zero_copy() {
    let mut buf = aligned_zeroed(256);
    buf[60] = Command::Request as u8;
    // client offset = 60 + 1 (replica) + 66 (reserved_frame) = 128.
    // validate rejects client == 0.
    buf[128] = 1;
    // Register (session 0, request 0 are its required values); a zeroed
    // operation is `Reserved`, which validate rejects.
    buf[std::mem::offset_of!(RequestHeader, operation)] = Operation::Register as u8;
    let header: &RequestHeader = bytemuck::checked::try_from_bytes(&buf).unwrap();
    assert_eq!(header.command, Command::Request);
    assert!(header.validate().is_ok());
}

#[test]
fn request_header_wrong_command_fails_validation() {
    let buf = aligned_zeroed(256);
    let header: &RequestHeader = bytemuck::checked::try_from_bytes(&buf).unwrap();
    assert!(header.validate().is_err());
}

// `Reserved` is the zero discriminant and never a real client op. Ingress
// must reject it, since the operation gate that would otherwise catch it
// runs after the dedup preflight.
#[test]
fn request_reserved_operation_rejected() {
    let header = RequestHeader {
        command: Command::Request,
        client: 1,
        operation: Operation::Reserved,
        session: 1,
        request: 1,
        ..RequestHeader::default()
    };
    assert!(header.validate().is_err());
}

#[test]
fn request_register_nonzero_session_rejected() {
    let header = RequestHeader {
        command: Command::Request,
        operation: Operation::Register,
        session: 5,
        request: 0,
        ..RequestHeader::default()
    };
    assert!(header.validate().is_err());
}

#[test]
fn request_register_nonzero_request_rejected() {
    let header = RequestHeader {
        command: Command::Request,
        operation: Operation::Register,
        session: 0,
        request: 1,
        ..RequestHeader::default()
    };
    assert!(header.validate().is_err());
}

#[test]
fn request_non_register_valid() {
    let header = RequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        client: 0xCAFE,
        session: 10,
        request: 1,
        ..RequestHeader::default()
    };
    assert!(header.validate().is_ok());
}

#[test]
fn request_non_register_zero_session_rejected() {
    let header = RequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        session: 0,
        request: 1,
        ..RequestHeader::default()
    };
    assert!(header.validate().is_err());
}

#[test]
fn request_non_register_zero_request_rejected() {
    let header = RequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        session: 10,
        request: 0,
        ..RequestHeader::default()
    };
    assert!(header.validate().is_err());
}

#[test]
fn reply_header_zero_copy() {
    let mut buf = aligned_zeroed(256);
    buf[60] = Command::Reply as u8;
    let header: &ReplyHeader = bytemuck::checked::try_from_bytes(&buf).unwrap();
    assert_eq!(header.command, Command::Reply);
    assert!(header.validate().is_ok());
}

// `status` is carved from the reserved tail; the SDK reply funnel peeks it
// at this offset before any body decode, and four foreign SDKs hardcode
// it, so a layout drift must trip here.
#[test]
fn reply_header_status_offset_and_size_pinned() {
    use std::mem::offset_of;
    assert_eq!(size_of::<ReplyHeader>(), HEADER_SIZE);
    assert_eq!(offset_of!(ReplyHeader, status), 216);
    assert_eq!(offset_of!(ReplyHeader, reserved), 220);
    assert_eq!(
        offset_of!(ReplyHeader, reserved) + size_of::<[u8; 36]>(),
        HEADER_SIZE
    );
}

// Routing must preserve the client prefix, including the command code
// in `reserved[0..4]` and the captured partition context.
#[test]
fn routed_request_group_claims_reserved_tail() {
    use std::mem::offset_of;
    assert_eq!(
        offset_of!(RoutedRequestHeader, reserved),
        offset_of!(RequestHeader, reserved)
    );
    assert_eq!(
        offset_of!(RoutedRequestHeader, group),
        offset_of!(RequestHeader, reserved) + 52
    );
    assert_eq!(offset_of!(RoutedRequestHeader, group), 248);
    assert_eq!(
        offset_of!(RoutedRequestHeader, group) + size_of::<u64>(),
        HEADER_SIZE
    );
}

// The routed shape is decoded straight off the peer wire, so it must
// enforce the same field rules as the client boundary; a command-only
// validate lets a forged `client = 0` frame reach the client table's
// hard assert.
#[test]
fn routed_request_zero_client_rejected() {
    let header = RoutedRequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        session: 10,
        request: 1,
        ..RoutedRequestHeader::default()
    };
    assert!(header.validate().is_err());
}

#[test]
fn routed_request_reserved_operation_rejected() {
    let header = RoutedRequestHeader {
        command: Command::Request,
        client: 0xCAFE,
        session: 10,
        request: 1,
        ..RoutedRequestHeader::default()
    };
    assert!(header.validate().is_err());
}

#[test]
fn routed_request_default_fails_validate() {
    assert!(RoutedRequestHeader::default().validate().is_err());
}

#[test]
fn routed_request_valid_fields_accepted() {
    let header = RoutedRequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        client: 0xCAFE,
        session: 10,
        request: 1,
        group: 7,
        ..RoutedRequestHeader::default()
    };
    assert!(header.validate().is_ok());
}

// A nonzero status rides the reserved region, which reply `validate` does
// not inspect: a status-bearing reply stays valid so the SDK can peek it.
#[test]
fn reply_header_nonzero_status_still_validates() {
    let header = ReplyHeader {
        command: Command::Reply,
        status: 41,
        ..ReplyHeader::default()
    };
    assert!(header.validate().is_ok());
}

#[test]
fn reply_from_prepare_echoes_the_prepare_and_positions_at_its_op() {
    let prepare = PrepareHeader {
        checksum: 1,
        checksum_body: 2,
        cluster: 3,
        size: 4,
        view: 5,
        release: 6,
        command: Command::Prepare,
        replica: 7,
        reserved_frame: [8; 58],
        configuration_epoch: 0,
        client: 9,
        parent: 10,
        request_checksum: 11,
        op: 12,
        commit: 13,
        timestamp: 14,
        request: 15,
        operation: Operation::CreateStream,
        operation_padding: [16; 7],
        group: 17,
        user_id: 18,
        retry_capacity: 31,
        partition_incarnation: 19,
        reserved: [23; 8],
        session: 37,
    };
    let reply = ReplyHeader::from_prepare(&prepare, 20);
    assert_eq!(reply.cluster, 3);
    assert_eq!(reply.size, 20);
    assert_eq!(reply.view, 5);
    assert_eq!(reply.release, 6);
    assert_eq!(reply.command, Command::Reply);
    assert_eq!(reply.replica, 7);
    assert_eq!(reply.request_checksum, 11);
    assert_eq!(reply.client, 9);
    assert_eq!(reply.op, 12);
    assert_eq!(reply.commit, 12, "the prepare's op, not its commit");
    assert_eq!(reply.timestamp, 14);
    assert_eq!(reply.request, 15);
    assert_eq!(reply.operation, Operation::CreateStream);
    assert_eq!(reply.checksum, 0);
    assert_eq!(reply.checksum_body, 0);
    assert_eq!(reply.reserved_frame, [0; 66]);
    assert_eq!(reply.context, 0);
    assert_eq!(reply.operation_padding, [0; 7]);
    assert_eq!(reply.status, 0);
    assert_eq!(reply.reserved, [ReplyHeader::COMMITTED_RESULT, 0, 0, 0]);
    assert!(reply.has_committed_result());
    assert_eq!(reply.reserved_tail, [0; 24]);
    assert_eq!(reply.partition_incarnation, 19);
}

#[test]
fn given_unknown_marker_or_denial_when_reading_reply_should_not_prove_commit() {
    let mut reply = ReplyHeader::from_prepare(
        &PrepareHeader::default(),
        u32::try_from(HEADER_SIZE).unwrap(),
    );
    for marker in [0, 2, u8::MAX] {
        reply.reserved[0] = marker;
        assert!(!reply.has_committed_result());
    }
    reply.reserved[0] = ReplyHeader::COMMITTED_RESULT;
    reply.status = 1;
    assert!(!reply.has_committed_result());
    reply.status = 0;
    reply.command = Command::Eviction;
    assert!(!reply.has_committed_result());
}

#[test]
fn given_committed_result_when_cleared_should_change_only_the_marker_byte() {
    let committed = ReplyHeader::from_prepare(
        &PrepareHeader {
            cluster: 3,
            view: 5,
            release: 6,
            replica: 7,
            client: 9,
            request_checksum: 11,
            op: 12,
            timestamp: 14,
            request: 15,
            operation: Operation::CreateStream,
            partition_incarnation: 19,
            ..PrepareHeader::default()
        },
        u32::try_from(HEADER_SIZE).unwrap(),
    );
    assert!(committed.has_committed_result());
    let mut cleared = committed;
    cleared.clear_committed_result();
    assert!(!cleared.has_committed_result());
    let changed: Vec<usize> = bytemuck::bytes_of(&committed)
        .iter()
        .zip(bytemuck::bytes_of(&cleared))
        .enumerate()
        .filter(|(_, (before, after))| before != after)
        .map(|(offset, _)| offset)
        .collect();
    assert_eq!(changed, [offset_of!(ReplyHeader, reserved)]);
}

#[test]
fn reply_echoing_copies_the_frame_and_request_identity_only() {
    let request = RoutedRequestHeader {
        checksum: 1,
        checksum_body: 2,
        cluster: 3,
        size: 4,
        view: 5,
        release: 6,
        command: Command::Request,
        replica: 7,
        reserved_frame: [8; 66],
        client: 9,
        request_checksum: 10,
        timestamp: 11,
        request: 12,
        operation: Operation::CreateTopic,
        operation_padding: [13; 7],
        session: 14,
        user_id: 15,
        reserved: [16; 4],
        partition_incarnation: 19,
        owner_generation: 29,
        minimum_metadata_op: 31,
        reserved_tail: [0; 16],
        metadata_watermark: 17,
        group: 17,
    };
    let reply = ReplyHeader::echoing(&request, 18);
    assert_eq!(reply.cluster, 3);
    assert_eq!(reply.size, 18);
    assert_eq!(reply.view, 5);
    assert_eq!(reply.release, 6);
    assert_eq!(reply.command, Command::Reply);
    assert_eq!(reply.replica, 7);
    assert_eq!(reply.request_checksum, 10);
    assert_eq!(reply.timestamp, 11);
    assert_eq!(reply.request, 12);
    assert_eq!(reply.operation, Operation::CreateTopic);
    // Left to the caller: the client identity and the position fields.
    assert_eq!(reply.client, 0);
    assert_eq!(reply.op, 0);
    assert_eq!(reply.commit, 0);
    assert_eq!(reply.status, 0);
    assert_eq!(reply.checksum, 0);
    assert_eq!(reply.checksum_body, 0);
    assert_eq!(reply.reserved_frame, [0; 66]);
    assert_eq!(reply.context, 0);
    assert_eq!(reply.operation_padding, [0; 7]);
    assert_eq!(reply.reserved, [0; 4]);
    assert!(!reply.has_committed_result());
    assert_eq!(reply.reserved_tail, [0; 24]);
    assert_eq!(reply.partition_incarnation, 19);
}

// Wire-discriminant pin: any change breaks SDK decoders.
#[test]
fn eviction_reason_discriminants_pinned() {
    assert_eq!(EvictionReason::Reserved as u8, 0);
    assert_eq!(EvictionReason::NoSession as u8, 1);
    assert_eq!(EvictionReason::ClientReleaseTooLow as u8, 2);
    assert_eq!(EvictionReason::ClientReleaseTooHigh as u8, 3);
    assert_eq!(EvictionReason::InvalidRequestOperation as u8, 4);
    assert_eq!(EvictionReason::InvalidRequestBody as u8, 5);
    assert_eq!(EvictionReason::InvalidRequestBodySize as u8, 6);
    assert_eq!(EvictionReason::SessionTooLow as u8, 7);
    assert_eq!(EvictionReason::SessionReleaseMismatch as u8, 8);
    assert_eq!(EvictionReason::InvalidCredentials as u8, 9);
    assert_eq!(EvictionReason::InvalidToken as u8, 10);
    assert_eq!(EvictionReason::UserInactive as u8, 11);
    assert_eq!(EvictionReason::SessionError as u8, 12);
    assert_eq!(EvictionReason::StaleClient as u8, 13);
    assert_eq!(EvictionReason::IncompatibleProtocol as u8, 14);
    assert_eq!(EvictionReason::MalformedLogin as u8, 15);
}

#[test]
fn eviction_incompatible_protocol_accepts_valid_window() {
    let header = EvictionHeader::incompatible_protocol(0, 0, 0, 0xCAFE, 2, 1);
    assert!(header.validate().is_ok());
    assert_eq!(header.reason, EvictionReason::IncompatibleProtocol);
    assert_eq!(header.server_protocol_version, 2);
    assert_eq!(header.server_protocol_version_min, 1);
}

#[test]
fn eviction_incompatible_protocol_rejects_inverted_window() {
    let header = EvictionHeader::incompatible_protocol(0, 0, 0, 0xCAFE, 1, 2);
    assert!(header.validate().is_err());
}

#[test]
fn eviction_incompatible_protocol_rejects_zero_min() {
    let header = EvictionHeader::incompatible_protocol(0, 0, 0, 0xCAFE, 1, 0);
    assert!(header.validate().is_err());
}

// Protocol window is IncompatibleProtocol-only; nonzero elsewhere is
// smuggling, same rule as the reserved-byte guards.
#[test]
fn eviction_validate_rejects_window_on_other_reason() {
    let mut header = EvictionHeader::new(0, 0, 0, 0xCAFE, EvictionReason::NoSession);
    header.server_protocol_version = 1;
    assert!(header.validate().is_err());
}

#[test]
fn eviction_validate_rejects_zero_client() {
    let header = EvictionHeader::new(0, 0, 0, 0, EvictionReason::NoSession);
    assert!(header.validate().is_err());
}

#[test]
fn eviction_validate_rejects_reserved_reason() {
    let header = EvictionHeader::new(0, 0, 0, 1, EvictionReason::Reserved);
    assert!(header.validate().is_err());
}

// Reserved bytes guard: blocks forward-incompat smuggling.
#[test]
fn eviction_validate_rejects_nonzero_reserved() {
    let mut header = EvictionHeader::new(0, 0, 0, 1, EvictionReason::NoSession);
    header.reserved[0] = 1;
    assert!(header.validate().is_err());
}

#[test]
fn eviction_validate_accepts_well_formed_frame() {
    let header = EvictionHeader::new(0, 0, 0, 0xCAFE, EvictionReason::NoSession);
    assert!(header.validate().is_ok());
}

#[test]
fn eviction_header_is_256_bytes() {
    assert_eq!(size_of::<EvictionHeader>(), 256);
}

/// A sealed, well-formed `ForwardRegister` ready to be mutated per test.
fn forward_register() -> ForwardRegisterHeader {
    let mut header = ForwardRegisterHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 7,
        size: u32::try_from(
            HEADER_SIZE + crate::requests::users::login_register::REGISTER_REQUEST_BYTES,
        )
        .expect("Register size fits u32"),
        view: 3,
        release: 0,
        command: Command::ForwardRegister,
        replica: 2,
        reserved_frame: [0; 66],
        client: 0xCAFE,
        nonce: 0xF00D,
        user_id: 41,
        reserved: [0; 92],
    };
    header.seal();
    header
}

/// A sealed, well-formed `ForwardRegisterResult` ready to be mutated.
fn forward_register_result(outcome: ForwardRegisterOutcome) -> ForwardRegisterResultHeader {
    let mut header = ForwardRegisterResultHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 7,
        size: u32::try_from(HEADER_SIZE).expect("HEADER_SIZE fits u32"),
        view: 3,
        release: 0,
        command: Command::ForwardRegisterResult,
        replica: 0,
        reserved_frame: [0; 66],
        nonce: 0xF00D,
        client: 0xCAFE,
        epoch: u64::from(outcome == ForwardRegisterOutcome::Ok) * 91,
        watermark: u64::from(outcome == ForwardRegisterOutcome::Ok) * 12,
        reserved: [0; 79],
        outcome,
    };
    header.seal();
    header
}

#[test]
fn forward_register_round_trips_through_generic_bytes() {
    for (command, bytes) in [
        (
            Command::ForwardRegister,
            bytemuck::bytes_of(&forward_register()).to_vec(),
        ),
        (
            Command::ForwardRegisterResult,
            bytemuck::bytes_of(&forward_register_result(ForwardRegisterOutcome::Ok)).to_vec(),
        ),
        (
            Command::ForwardRegisterResult,
            bytemuck::bytes_of(&forward_register_result(
                ForwardRegisterOutcome::Unauthenticated,
            ))
            .to_vec(),
        ),
    ] {
        // 16-byte alignment: `Vec<u8>` requests align=1 and fails Miri.
        let mut buf = aligned_zeroed(HEADER_SIZE);
        buf.copy_from_slice(&bytes);
        let generic = bytemuck::checked::try_from_bytes::<GenericHeader>(&buf)
            .expect("a forward-register frame is a valid generic header");
        assert_eq!(generic.command, command);
        assert_eq!(
            generic.size as usize,
            HEADER_SIZE
                + if command == Command::ForwardRegister {
                    crate::requests::users::login_register::REGISTER_REQUEST_BYTES
                } else {
                    0
                }
        );
    }

    let buf = {
        let mut buf = aligned_zeroed(HEADER_SIZE);
        buf.copy_from_slice(bytemuck::bytes_of(&forward_register()));
        buf
    };
    let typed = bytemuck::checked::try_from_bytes::<ForwardRegisterHeader>(&buf)
        .expect("round-trips into its own type");
    assert_eq!(typed.verify_frame(), Ok(()));
    assert_eq!(typed.validate(), Ok(()));
    assert_eq!(typed.user_id, 41);
    assert_eq!(typed.nonce, 0xF00D);

    let buf = {
        let mut buf = aligned_zeroed(HEADER_SIZE);
        buf.copy_from_slice(bytemuck::bytes_of(&forward_register_result(
            ForwardRegisterOutcome::ClientIdOwnedByAnotherUser,
        )));
        buf
    };
    let typed = bytemuck::checked::try_from_bytes::<ForwardRegisterResultHeader>(&buf)
        .expect("round-trips into its own type");
    assert_eq!(typed.verify_frame(), Ok(()));
    assert_eq!(typed.validate(), Ok(()));
    assert_eq!(
        typed.outcome,
        ForwardRegisterOutcome::ClientIdOwnedByAnotherUser
    );
}

// The seal is the whole trust story for `user_id`: the primary proposes a
// register under it without re-verifying credentials, so a flipped bit
// must not reach the proposal.
#[test]
fn forward_register_tampered_user_id_fails_the_seal() {
    const USER_ID_OFFSET: usize = std::mem::offset_of!(ForwardRegisterHeader, user_id);

    assert!(matches!(
        tamper(forward_register(), USER_ID_OFFSET),
        Err(ConsensusError::FrameChecksumMismatch { .. })
    ));
}

#[test]
fn forward_register_validate_rejects_malformed_frames() {
    let mut zero_client = forward_register();
    zero_client.client = 0;
    assert!(matches!(
        zero_client.validate(),
        Err(ConsensusError::InvalidField(_))
    ));

    let mut zero_nonce = forward_register();
    zero_nonce.nonce = 0;
    assert!(matches!(
        zero_nonce.validate(),
        Err(ConsensusError::InvalidField(_))
    ));

    let mut dirty_reserved = forward_register();
    dirty_reserved.reserved[0] = 1;
    assert!(matches!(
        dirty_reserved.validate(),
        Err(ConsensusError::InvalidField(_))
    ));

    let mut wrong_size = forward_register();
    wrong_size.size = 512;
    assert!(matches!(
        wrong_size.validate(),
        Err(ConsensusError::InvalidSize { .. })
    ));

    let mut result_zero_nonce = forward_register_result(ForwardRegisterOutcome::Ok);
    result_zero_nonce.nonce = 0;
    assert!(matches!(
        result_zero_nonce.validate(),
        Err(ConsensusError::InvalidField(_))
    ));

    let mut failed_with_bind = forward_register_result(ForwardRegisterOutcome::NotPrimary);
    failed_with_bind.epoch = 91;
    failed_with_bind.watermark = 12;
    assert!(matches!(
        failed_with_bind.validate(),
        Err(ConsensusError::InvalidField(_))
    ));
    failed_with_bind.epoch = 0;
    failed_with_bind.watermark = 0;
    assert_eq!(failed_with_bind.validate(), Ok(()));
}

// An unknown outcome is rejected by the bit-pattern check, one layer
// before `validate` ever runs.
#[test]
fn forward_register_result_rejects_unknown_outcome() {
    const OUTCOME_OFFSET: usize = std::mem::offset_of!(ForwardRegisterResultHeader, outcome);

    let mut buf = aligned_zeroed(HEADER_SIZE);
    buf.copy_from_slice(bytemuck::bytes_of(&forward_register_result(
        ForwardRegisterOutcome::Ok,
    )));
    buf[OUTCOME_OFFSET] = u8::MAX;
    assert!(bytemuck::checked::try_from_bytes::<ForwardRegisterResultHeader>(&buf).is_err());
}

// Wire-discriminant pin: reordering reinterprets a live cluster's frames.
#[test]
fn forward_register_outcome_discriminants_pinned() {
    assert_eq!(ForwardRegisterOutcome::Ok as u8, 0);
    assert_eq!(ForwardRegisterOutcome::NotPrimary as u8, 1);
    assert_eq!(ForwardRegisterOutcome::NotCaughtUp as u8, 2);
    assert_eq!(ForwardRegisterOutcome::PipelineFull as u8, 3);
    assert_eq!(ForwardRegisterOutcome::InProgress as u8, 4);
    assert_eq!(ForwardRegisterOutcome::Canceled as u8, 5);
    assert_eq!(ForwardRegisterOutcome::ClientIdOwnedByAnotherUser as u8, 6);
    assert_eq!(ForwardRegisterOutcome::Unauthenticated as u8, 7);
}

fn forward_logout() -> ForwardLogoutHeader {
    let mut header = ForwardLogoutHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 7,
        size: u32::try_from(HEADER_SIZE).expect("HEADER_SIZE fits u32"),
        view: 3,
        release: 0,
        command: Command::ForwardLogout,
        replica: 2,
        reserved_frame: [0; 66],
        client: 0xCAFE,
        nonce: 0xF00D,
        session: 91,
        request: 12,
        reserved: [0; 80],
    };
    header.seal();
    header
}

fn forward_logout_result(outcome: ForwardLogoutOutcome) -> ForwardLogoutResultHeader {
    let mut header = ForwardLogoutResultHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 7,
        size: u32::try_from(HEADER_SIZE).expect("HEADER_SIZE fits u32"),
        view: 3,
        release: 0,
        command: Command::ForwardLogoutResult,
        replica: 0,
        reserved_frame: [0; 66],
        nonce: 0xF00D,
        client: 0xCAFE,
        commit: if outcome == ForwardLogoutOutcome::Ok {
            92
        } else {
            0
        },
        reserved: [0; 87],
        outcome,
    };
    header.seal();
    header
}

#[test]
fn forward_logout_headers_round_trip_and_validate() {
    let forward = forward_logout();
    assert_eq!(forward.verify_frame(), Ok(()));
    assert_eq!(forward.validate(), Ok(()));

    for outcome in [
        ForwardLogoutOutcome::Ok,
        ForwardLogoutOutcome::NotPrimary,
        ForwardLogoutOutcome::PipelineFull,
        ForwardLogoutOutcome::InProgress,
        ForwardLogoutOutcome::Canceled,
    ] {
        let result = forward_logout_result(outcome);
        assert_eq!(result.verify_frame(), Ok(()));
        assert_eq!(result.validate(), Ok(()));
        let mut bytes = aligned_zeroed(HEADER_SIZE);
        bytes.copy_from_slice(bytemuck::bytes_of(&result));
        let generic = bytemuck::checked::try_from_bytes::<GenericHeader>(&bytes)
            .expect("forward logout result is a valid generic header");
        assert_eq!(generic.command, Command::ForwardLogoutResult);
    }
}

#[test]
fn forward_logout_validate_rejects_malformed_frames() {
    let mut header = forward_logout();
    header.client = 0;
    assert!(matches!(
        header.validate(),
        Err(ConsensusError::InvalidField(_))
    ));
    header = forward_logout();
    header.nonce = 0;
    assert!(matches!(
        header.validate(),
        Err(ConsensusError::InvalidField(_))
    ));
    header = forward_logout();
    header.session = 0;
    assert!(matches!(
        header.validate(),
        Err(ConsensusError::InvalidField(_))
    ));
    header = forward_logout();
    header.request = 0;
    assert!(matches!(
        header.validate(),
        Err(ConsensusError::InvalidField(_))
    ));
    header = forward_logout();
    header.reserved[0] = 1;
    assert!(matches!(
        header.validate(),
        Err(ConsensusError::InvalidField(_))
    ));

    let mut result = forward_logout_result(ForwardLogoutOutcome::NotPrimary);
    result.commit = 92;
    assert!(matches!(
        result.validate(),
        Err(ConsensusError::InvalidField(_))
    ));
}

#[test]
fn forward_logout_result_rejects_unknown_outcome() {
    const OUTCOME_OFFSET: usize = std::mem::offset_of!(ForwardLogoutResultHeader, outcome);

    let mut bytes = aligned_zeroed(HEADER_SIZE);
    bytes.copy_from_slice(bytemuck::bytes_of(&forward_logout_result(
        ForwardLogoutOutcome::Ok,
    )));
    bytes[OUTCOME_OFFSET] = u8::MAX;
    assert!(bytemuck::checked::try_from_bytes::<ForwardLogoutResultHeader>(&bytes).is_err());
}

#[test]
fn forward_logout_outcome_discriminants_pinned() {
    assert_eq!(ForwardLogoutOutcome::Ok as u8, 0);
    assert_eq!(ForwardLogoutOutcome::NotPrimary as u8, 1);
    assert_eq!(ForwardLogoutOutcome::PipelineFull as u8, 2);
    assert_eq!(ForwardLogoutOutcome::InProgress as u8, 3);
    assert_eq!(ForwardLogoutOutcome::Canceled as u8, 4);
    assert_eq!(ForwardLogoutOutcome::RequestTooOld as u8, 5);
    assert_eq!(ForwardLogoutOutcome::OperationMismatch as u8, 6);
}

fn static_disk_report() -> ReportClusterTransitionRequest {
    ReportClusterTransitionRequest::BindStaticDisk {
        slot: 2,
        incarnation: 7,
    }
}

/// A revocation, a retention truncation, a transition report, or else a
/// lifecycle batch of one completion.
fn forward_completion(operation: Operation) -> ForwardCompletionHeader {
    let (body_size, reporter) = match operation {
        Operation::CompleteConsumerGroupRevocation => {
            (ForwardCompletionHeader::REVOCATION_BODY_SIZE, 0)
        }
        Operation::TruncatePartition => {
            (ForwardCompletionHeader::RETENTION_TRUNCATION_BODY_SIZE, 0)
        }
        Operation::ReportClusterTransition => (static_disk_report().to_bytes().len(), 0),
        _ => (LIFECYCLE_BATCH_HEADER_SIZE + LIFECYCLE_COMPLETION_SIZE, 5),
    };
    let mut header = ForwardCompletionHeader {
        checksum: 0,
        checksum_body: 0xB0D7,
        cluster: 7,
        size: u32::try_from(HEADER_SIZE + body_size).expect("the frame size fits u32"),
        view: 3,
        release: 0,
        command: Command::ForwardCompletion,
        replica: 2,
        reserved_frame: [0; 66],
        reporter,
        operation,
        reserved: [0; 125],
    };
    header.seal();
    header
}

#[test]
fn given_sealed_forward_completion_when_parsed_should_keep_every_field() {
    for operation in [
        Operation::CompleteLifecycle,
        Operation::CompleteConsumerGroupRevocation,
        Operation::TruncatePartition,
        Operation::ReportClusterTransition,
    ] {
        let header = forward_completion(operation);
        let mut bytes = aligned_zeroed(HEADER_SIZE);
        bytes.copy_from_slice(bytemuck::bytes_of(&header));
        let generic = bytemuck::checked::try_from_bytes::<GenericHeader>(&bytes)
            .expect("a forward completion is a valid generic header");
        assert_eq!(generic.command, Command::ForwardCompletion);
        let parsed = bytemuck::checked::try_from_bytes::<ForwardCompletionHeader>(&bytes)
            .expect("a forward completion parses as its own header");
        assert_eq!(parsed, &header);
        assert_eq!(parsed.verify_frame(), Ok(()));
        assert_eq!(parsed.validate(), Ok(()));
        assert_eq!(parsed.operation(), operation);
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn given_forward_completion_when_malformed_should_fail_validation() {
    let mut header = forward_completion(Operation::CompleteLifecycle);
    header.command = Command::ForwardLogout;
    assert!(matches!(
        header.validate(),
        Err(ConsensusError::InvalidCommand { .. })
    ));
    for operation in [
        Operation::Reserved,
        Operation::RemoveConsumerGroupMember,
        Operation::DeleteSegments,
        Operation::DeleteTopic,
        Operation::InstallConsumerGroupOwner,
    ] {
        assert!(
            matches!(
                forward_completion(operation).validate(),
                Err(ConsensusError::InvalidField(_))
            ),
            "{operation:?} is not a partition completion"
        );
    }
    header = forward_completion(Operation::CompleteLifecycle);
    header.size = u32::try_from(HEADER_SIZE).expect("HEADER_SIZE fits u32");
    assert!(matches!(
        header.validate(),
        Err(ConsensusError::InvalidField(_))
    ));
    header = forward_completion(Operation::CompleteLifecycle);
    header.reserved[0] = 1;
    assert!(matches!(
        header.validate(),
        Err(ConsensusError::InvalidField(_))
    ));
    let lifecycle_body =
        |completions| LIFECYCLE_BATCH_HEADER_SIZE + completions * LIFECYCLE_COMPLETION_SIZE;
    let revocation_body = ForwardCompletionHeader::REVOCATION_BODY_SIZE;
    let static_disk_body = static_disk_report().to_bytes().len();
    let confirmed_body = ReportClusterTransitionRequest::Confirmed {
        operation_id: 9,
        namespace: 1,
        partition_incarnation: 1,
        target_epoch: 1,
        confirm_op: 4,
        acked_nodes: 0b10,
    }
    .to_bytes()
    .len();
    for (operation, body_size, fits) in [
        (Operation::ReportClusterTransition, static_disk_body, true),
        (Operation::ReportClusterTransition, confirmed_body, true),
        (
            Operation::ReportClusterTransition,
            static_disk_body + 1,
            false,
        ),
        (Operation::ReportClusterTransition, 1, false),
        (Operation::CompleteLifecycle, lifecycle_body(1), true),
        (
            Operation::CompleteLifecycle,
            lifecycle_body(LIFECYCLE_COMPLETIONS_MAX),
            true,
        ),
        (Operation::CompleteLifecycle, lifecycle_body(0), false),
        (Operation::CompleteLifecycle, lifecycle_body(1) + 1, false),
        (
            Operation::CompleteLifecycle,
            lifecycle_body(LIFECYCLE_COMPLETIONS_MAX + 1),
            false,
        ),
        (
            Operation::CompleteConsumerGroupRevocation,
            revocation_body,
            true,
        ),
        (
            Operation::CompleteConsumerGroupRevocation,
            revocation_body - 1,
            false,
        ),
        (
            Operation::CompleteConsumerGroupRevocation,
            revocation_body + 1,
            false,
        ),
    ] {
        header = forward_completion(operation);
        header.size = u32::try_from(HEADER_SIZE + body_size).expect("the frame size fits u32");
        assert_eq!(
            header.validate().is_ok(),
            fits,
            "{operation:?} with a body of {body_size} bytes"
        );
    }
    header = forward_completion(Operation::CompleteConsumerGroupRevocation);
    header.reporter = 5;
    assert!(
        matches!(header.validate(), Err(ConsensusError::InvalidField(_))),
        "a forward revocation names no reporter"
    );
    header = forward_completion(Operation::CompleteLifecycle);
    header.release = 1;
    assert!(
        matches!(header.validate(), Err(ConsensusError::InvalidField(_))),
        "a forward completion carries no release"
    );
    header = forward_completion(Operation::CompleteLifecycle);
    header.reserved_frame[0] = 1;
    assert!(
        matches!(header.validate(), Err(ConsensusError::InvalidField(_))),
        "the frame prefix reserved bytes must be zero"
    );
}
#[test]
fn given_forward_retention_truncation_when_malformed_should_fail_validation() {
    let truncation_body = ForwardCompletionHeader::RETENTION_TRUNCATION_BODY_SIZE;
    assert_eq!(truncation_body, 32, "the relayed truncation body is pinned");
    for (body_size, fits) in [
        (truncation_body, true),
        // The body of a truncation that names no incarnation.
        (truncation_body - size_of::<u64>(), false),
        (truncation_body - 1, false),
        (truncation_body + 1, false),
        (0, false),
    ] {
        let mut header = forward_completion(Operation::TruncatePartition);
        header.size = u32::try_from(HEADER_SIZE + body_size).expect("the frame size fits u32");
        assert_eq!(
            header.validate().is_ok(),
            fits,
            "a truncation with a body of {body_size} bytes"
        );
    }
    let mut header = forward_completion(Operation::TruncatePartition);
    header.reporter = 5;
    assert!(
        matches!(header.validate(), Err(ConsensusError::InvalidField(_))),
        "a forward truncation names no reporter"
    );
    header = forward_completion(Operation::TruncatePartition);
    header.reserved[0] = 1;
    assert!(
        matches!(header.validate(), Err(ConsensusError::InvalidField(_))),
        "a forward truncation carries nothing in the reserved bytes"
    );
}
