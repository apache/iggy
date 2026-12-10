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
use iggy_binary_protocol::responses::topics::get_topic::GetTopicResponse;
use iggy_binary_protocol::{WireDecode, result_section_len};
use iggy_common::MATERIALIZED_SEGMENTS_FLOOR;

const CREATE_TOPIC_CLIENT: u128 = 0x1337;
/// Slab id 0 is the root user, which the recovery seed installs.
const CREATE_TOPIC_USER: u32 = 0;
const LEGACY_CREATE_REQUEST: u64 = 2;
const CURRENT_CREATE_REQUEST: u64 = 3;
/// Op the checkpoint half of the create-receipt tests captures.
const CREATE_TOPIC_CHECKPOINT_OP: u64 = 3;
/// The revision 8 encoding of the `legacy` create request: one partition and
/// no initial-segment-count section.
///
/// Frozen bytes, not a body built with this build's encoder, so a matching
/// encoder and decoder change cannot hide an incompatibility with real
/// revision 8 journals. A body without the section is what revision 8 wrote.
const LEGACY_CREATE_TOPIC_BODY: &[u8] = &[
    17, 0, 0, 0, // request size
    1, 4, 0, 0, 0, 0, // stream id: numeric 0
    1, 0, 0, 0, // partitions
    6, b'l', b'e', b'g', b'a', b'c', b'y', // name
    0, 0, 0, 0, // derived options
    1, 0, 0, 0, // assignments
    0, 0, 0, 0, // partition id
    1, 0, 0, 0, 0, 0, 0, 0, // group id
    0, 0, 0, 0, // initial view
];
type CreateTopicStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;

/// A client-attributed prepare whose body is the operation's request bytes,
/// as the admission path journals it.
fn make_client_prepare_with_body(
    op: u64,
    operation: Operation,
    client: u128,
    user_id: u32,
    request: u64,
    body: &[u8],
) -> Message<PrepareHeader> {
    let total_size = HEADER_SIZE + body.len();
    let mut buffer = Owned::<4096>::zeroed(total_size);
    buffer.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
    let checksum_body = u128::from(iggy_common::calculate_checksum(
        &buffer.as_slice()[HEADER_SIZE..],
    ));
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..HEADER_SIZE],
    );
    header.size = total_size as u32;
    header.command = Command::Prepare;
    header.op = op;
    header.commit = op.saturating_sub(1);
    header.operation = operation;
    header.client = client;
    header.user_id = user_id;
    header.request = request;
    header.session = 1;
    header.retry_capacity = consensus::CLIENTS_TABLE_MAX as u32;
    header.checksum_body = checksum_body;
    Message::try_from(buffer).unwrap()
}

/// The replicated create body for one partition as this build writes it, with
/// the count its reply reports stamped.
fn create_topic_body(stream_id: u32, name: &str) -> bytes::Bytes {
    CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count: 1,
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: MATERIALIZED_SEGMENTS_FLOOR,
    }
    .to_bytes()
}

/// Journals a register, a stream and two creates, then recovers the state and
/// the rebuilt client table. The first create carries the body older builds
/// wrote, so replay must reproduce the zero-segment receipt it recorded; the
/// second carries the count this build stamps.
#[allow(clippy::future_not_send)]
async fn recover_create_topic_receipts(
    data_dir: &Path,
    include_current: bool,
) -> RecoveredMetadata<CreateTopicStm> {
    let metadata_dir = data_dir.join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let current_body = create_topic_body(0, "fresh");
    assert_eq!(
        CreateTopicWithAssignmentsRequest::decode_from(LEGACY_CREATE_TOPIC_BODY)
            .unwrap()
            .initial_segments_count,
        0,
        "the frozen revision 8 body must decode without the count section"
    );

    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        journal
            .append(make_client_prepare(
                1,
                Operation::Register,
                CREATE_TOPIC_CLIENT,
                CREATE_TOPIC_USER,
                0,
            ))
            .await
            .unwrap();
        journal
            .append(make_client_prepare_with_body(
                2,
                Operation::CreateStream,
                CREATE_TOPIC_CLIENT,
                CREATE_TOPIC_USER,
                1,
                &CreateStreamRequest {
                    name: WireName::new("stream").unwrap(),
                    options: WireOptions::empty(),
                }
                .to_bytes(),
            ))
            .await
            .unwrap();
        for (op, request, body) in [
            (3, LEGACY_CREATE_REQUEST, LEGACY_CREATE_TOPIC_BODY),
            (4, CURRENT_CREATE_REQUEST, current_body.as_ref()),
        ] {
            if op == 4 && !include_current {
                continue;
            }
            journal
                .append(make_client_prepare_with_body(
                    op,
                    Operation::CreateTopicWithAssignments,
                    CREATE_TOPIC_CLIENT,
                    CREATE_TOPIC_USER,
                    request,
                    body,
                ))
                .await
                .unwrap();
        }
        journal.storage_ref().fsync().await.unwrap();
    }

    recover::<CreateTopicStm>(
        data_dir,
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |stm| stm.users().ensure_root_user("root", "hash"),
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap()
}

/// Retries a create through the rebuilt table and decodes the receipt it
/// replays, which must name the topic the request created and report the
/// segment count that request recorded.
fn assert_create_topic_receipt(
    recovered: &RecoveredMetadata<CreateTopicStm>,
    request: u64,
    expected_name: &str,
    expected_segments_count: u32,
) {
    let cached = match recovered.client_table.check_request(
        CREATE_TOPIC_CLIENT,
        1,
        request,
        Operation::CreateTopicWithAssignments,
    ) {
        consensus::client_table::RequestStatus::Duplicate(cached) => cached,
        other => panic!("expected a cached create receipt for request {request}, got {other:?}"),
    };
    let reply = cached.into_message();
    assert_eq!(
        result_code(reply.body()),
        Some(0),
        "the replayed create must have committed, not returned an error"
    );
    // The committed reply prefixes the payload with the empty result section.
    let payload_at = result_section_len(reply.body()).expect("reply carries a result section");
    let (topic, consumed) =
        GetTopicResponse::decode(&reply.body()[payload_at..]).expect("create reply decodes");
    assert_eq!(payload_at + consumed, reply.body().len());
    assert_eq!(topic.topic.name.as_str(), expected_name);
    assert_eq!(topic.partitions.len(), 1);
    assert_eq!(topic.partitions[0].segments_count, expected_segments_count);
}

#[compio::test]
async fn given_legacy_and_current_create_topic_entries_when_replaying_should_reproduce_each_receipt()
 {
    let dir = tempdir().unwrap();
    let recovered = recover_create_topic_receipts(dir.path(), true).await;

    assert_create_topic_receipt(&recovered, LEGACY_CREATE_REQUEST, "legacy", 0);
    assert_create_topic_receipt(
        &recovered,
        CURRENT_CREATE_REQUEST,
        "fresh",
        MATERIALIZED_SEGMENTS_FLOOR,
    );
}

#[compio::test]
async fn given_a_checkpointed_legacy_create_topic_receipt_when_recovering_should_keep_it() {
    let source = tempdir().unwrap();
    let replayed = recover_create_topic_receipts(source.path(), false).await;

    // The checkpoint an older build would have written after committing the
    // create: the state it left and the receipt bytes the replay reproduced.
    let checkpoint_dir = tempdir().unwrap();
    let checkpoint_metadata = checkpoint_dir.path().join("metadata");
    std::fs::create_dir_all(&checkpoint_metadata).unwrap();
    let mut checkpoint =
        <IggySnapshot as Snapshot>::create(&replayed.mux_stm, CREATE_TOPIC_CHECKPOINT_OP, 0)
            .unwrap();
    checkpoint.snapshot_mut().client_table = Some(replayed.client_table.to_snapshot());
    checkpoint
        .persist(&checkpoint_metadata.join("snapshot.bin"))
        .await
        .unwrap();

    let restored = recover::<CreateTopicStm>(
        checkpoint_dir.path(),
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |stm| stm.users().ensure_root_user("root", "hash"),
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert_create_topic_receipt(&restored, LEGACY_CREATE_REQUEST, "legacy", 0);
}
