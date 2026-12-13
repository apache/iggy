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
use iggy_binary_protocol::{ReplyHeader, WireDecode, result_section_len};
use iggy_common::MATERIALIZED_SEGMENTS_FLOOR;

const CREATE_TOPIC_CLIENT: u128 = 0x1337;
/// Slab id 0 is the root user, which the recovery seed installs.
const CREATE_TOPIC_USER: u32 = 0;
const LEGACY_CREATE_REQUEST: u64 = 2;
const CURRENT_CREATE_REQUEST: u64 = 3;
/// Op the checkpoint half of the create-receipt tests captures.
const CREATE_TOPIC_CHECKPOINT_OP: u64 = 3;
// Captured at 7a873b5f02 (revision 8) on a single replica. The primary
// admitted "legacy" with one partition and no explicit options. Its reply
// repeats the same length-prefixed defaults, including replication_factor.
const LEGACY_DERIVED_OPTIONS: &[u8] = b"\x2d\x02\0\0\
    \x02\x15\0\0\0compression_algorithm\x02\x04\0\0\0none\
    \x02\x1a\0\0\0consumer_offset_durability\x02\x0a\0\0\0replicated\
    \x02\x0a\0\0\0durability\x02\x0a\0\0\0replicated\
    \x02\x13\0\0\0local_retention_age\x0c\x08\0\0\0\0\x60\xd7\x1d\x14\0\0\0\
    \x02\x14\0\0\0local_retention_size\x0c\x08\0\0\0\xff\xff\xff\xff\xff\xff\xff\xff\
    \x02\x0e\0\0\0max_topic_size\x0c\x08\0\0\0\xff\xff\xff\xff\xff\xff\xff\xff\
    \x02\x0e\0\0\0message_expiry\x0c\x08\0\0\0\xff\xff\xff\xff\xff\xff\xff\xff\
    \x02\x19\0\0\0messages_required_to_save\x0b\x04\0\0\0\0\x04\0\0\
    \x02\x17\0\0\0partition_resize_policy\x02\x07\0\0\0mutable\
    \x02\x14\0\0\0preallocate_segments\x03\x01\0\0\0\0\
    \x02\x12\0\0\0replication_factor\x0b\x04\0\0\0\x01\0\0\0\
    \x02\x0f\0\0\0segment_max_age\x0c\x08\0\0\0\xff\xff\xff\xff\xff\xff\xff\xff\
    \x02\x0c\0\0\0segment_size\x0c\x08\0\0\0\0\0\0\x40\0\0\0\0\
    \x02\x21\0\0\0size_of_messages_required_to_save\x0c\x08\0\0\0\0\0\x10\0\0\0\0\0\
    \x02\x0e\0\0\0tiered_storage\x03\x01\0\0\0\0\
    \x02\x0a\0\0\0topic_type\x02\x06\0\0\0normal";
const LEGACY_CREATE_TOPIC_BODY: &[&[u8]] = &[
    b"\x11\0\0\0\x01\x04\0\0\0\0\x01\0\0\0\x06legacy",
    LEGACY_DERIVED_OPTIONS,
    b"\x01\0\0\0\0\0\0\0\x01\0\0\0\0\0\0\0\0\0\0\0\x01\0",
];
// Cached result and topic details at metadata op 3 with a zero timestamp.
const LEGACY_CREATE_TOPIC_REPLY: &[&[u8]] = &[
    b"\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x01\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x06legacy\0\0\0\0",
    LEGACY_DERIVED_OPTIONS,
    b"\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\
      \x01\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x03\0\0\0\0\0\0\0\x01\0\0",
];

type CreateTopicStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;

/// Journals a register, a stream and two creates, then recovers the state and
/// the rebuilt client table. The first create carries the body older builds
/// wrote, so replay must reproduce the zero-segment receipt it recorded; the
/// second carries the count this build stamps.
async fn recover_create_topic_receipts(
    data_dir: &Path,
    include_current: bool,
) -> RecoveredMetadata<CreateTopicStm> {
    let metadata_dir = data_dir.join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let legacy_body = LEGACY_CREATE_TOPIC_BODY.concat();
    let mut current = CreateTopicWithAssignmentsRequest::decode_from(&legacy_body).unwrap();
    assert_eq!(current.initial_segments_count, 0);
    current.request.name = WireName::new("fresh").unwrap();
    current.partitions[0].consensus_group_id += 1;
    current.initial_segments_count = MATERIALIZED_SEGMENTS_FLOOR;
    let current_body = current.to_bytes();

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
            (3, LEGACY_CREATE_REQUEST, legacy_body.as_slice()),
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

fn create_topic_receipt(
    recovered: &RecoveredMetadata<CreateTopicStm>,
    request: u64,
) -> Message<ReplyHeader> {
    let status = recovered.client_table.check_request(
        CREATE_TOPIC_CLIENT,
        1,
        request,
        Operation::CreateTopicWithAssignments,
    );
    let consensus::client_table::RequestStatus::Duplicate(cached) = status else {
        panic!("expected a cached create receipt for request {request}, got {status:?}");
    };
    cached.into_message()
}

#[compio::test]
async fn given_legacy_and_current_create_topic_entries_when_replaying_should_reproduce_each_receipt()
 {
    let dir = tempdir().unwrap();
    let recovered = recover_create_topic_receipts(dir.path(), true).await;

    assert_eq!(
        create_topic_receipt(&recovered, LEGACY_CREATE_REQUEST).body(),
        LEGACY_CREATE_TOPIC_REPLY.concat(),
    );

    let reply = create_topic_receipt(&recovered, CURRENT_CREATE_REQUEST);
    assert_eq!(result_code(reply.body()), Some(0));
    let payload_at = result_section_len(reply.body()).unwrap();
    let topic = GetTopicResponse::decode_from(&reply.body()[payload_at..]).unwrap();
    assert_eq!(topic.topic.name.as_str(), "fresh");
    assert_eq!(topic.partitions.len(), 1);
    assert_eq!(
        topic.partitions[0].segments_count,
        MATERIALIZED_SEGMENTS_FLOOR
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

    assert_eq!(
        create_topic_receipt(&restored, LEGACY_CREATE_REQUEST).body(),
        LEGACY_CREATE_TOPIC_REPLY.concat(),
    );
}
