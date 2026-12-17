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

//! On-disk format backwards compatibility.
//!
//! A server built from the master tip the change merges onto (the BASELINE)
//! writes a rich data directory. The same directory is then booted under
//! the build under test, and everything must read back unchanged:
//!
//! - A checkpointed metadata snapshot holding topics with every option key,
//!   partitions with a deletion watermark, consumer groups, users with
//!   permissions and personal access tokens, all created BEFORE the
//!   checkpoint fires, plus an uncheckpointed WAL tail holding one more of
//!   each, created after it. The snapshot and the WAL encode the same types
//!   differently, and either can break on its own.
//! - Sealed and active segments in a non-zero partition, holding messages
//!   with explicit ids, typed user headers and payload lengths that vary
//!   inside every batch, and a partial segment deletion.
//! - Individual and group consumer offsets.
//!
//! # Two halves, two source trees
//!
//! The seed half runs from the baseline's own source, so it talks to the
//! baseline through the baseline's SDK and a client protocol change in the
//! build under test cannot fail it. It copies the data directory to
//! `COMPAT_BASELINE_DATA` and writes everything it read from the baseline
//! into a JSON record beside it. The verify half runs from the build under
//! test, boots on a copy of that directory and compares against the record.
//! The harness owns the server's data path, so the directory travels by copy
//! in both directions.
//!
//! # Why every assertion here is about DATA
//!
//! Three failure modes reach exit code 0 with a server that boots and serves:
//!
//! - A partition whose durable state cannot be read is REFUSED and boot
//!   continues. Only the log says so, in a line that starts with
//!   [`PARTITION_REFUSED_MARKER`].
//! - A topic loses a single storage option, per key, with no log line at
//!   all: `TopicCreateOptions::parse_committed` deliberately discards
//!   per-entry parse errors so one unreadable key cannot drop the rest.
//! - A segment misparse can truncate a torn tail while the messages a test
//!   happens to poll still read back fine, because segment batch headers
//!   carry no magic and no version.
//!
//! So the test asserts that marker is absent, re-reads every seeded
//! option value AND its provenance flag, compares every stored message field
//! against a read taken from the baseline, and byte-compares the segment
//! files across the swap. It stops producing MID-segment on purpose: boot
//! unseals the last segment, so a chain that ends on a rotation boundary
//! would only ever hand that path an empty file.
//!
//! # Each binary reads its own configuration schema
//!
//! The baseline uses its extracted config and a test-only launcher that maps
//! current harness environment names to the baseline's system-prefixed names.
//! The verify half copies supported values into the current schema and points
//! `IGGY_CONFIG_PATH` at the result. Removed settings stay out of the
//! replacement config. This isolates storage compatibility from the
//! deliberately breaking public configuration rename.
//!
//! Topic creation likewise uses the baseline options block. The new durability
//! keys are omitted. Retired durable settings are deliberately not seeded. After the
//! swap, retired metadata options are discarded and both new policies derive
//! their independent replicated defaults. Production SDKs gain no fallback.
//!
//! `IGGY_TEST_VERBOSE` makes the harness inherit the server's stdout instead
//! of capturing it, which would make the marker check vacuous. The
//! graceful-shutdown assertion below is taken on the same log and fails
//! loudly in that case rather than passing on an empty file.

use crate::server::tiered_storage_fs::{
    STREAM as TIERED_STREAM, TOPIC as TIERED_TOPIC, create_tiered_topic, fs_store_envs,
    send_every_message, wait_for_eviction,
};
use bytes::Bytes;
use iggy::prelude::*;
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::consensus::PrepareHeader;
use iggy_binary_protocol::primitives::identifier::WireName;
use iggy_binary_protocol::requests::topics::create_topic::CreateTopicRequest;
use iggy_common::OptionsProvenance;
use iggy_common::wire_conversions::{
    identifier_to_wire, resource_options_from_wire, resource_options_to_wire,
};
use integration::harness::{
    TestHarness, TestServerConfig, USER_PASSWORD, cargo_bin_path, disk, resolve_config_paths,
    wait_for_consumer_group_assignment,
};
use serde::{Deserialize, Serialize};
use serial_test::parallel;
use server_common::diagnostics::PARTITION_REFUSED_MARKER;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::time::sleep;

/// Absolute path to the baseline `iggy-server` binary. See
/// [`baseline_path_from_env`] for why a relative value is refused.
///
/// NOT `IGGY_`-prefixed on purpose: the harness forwards every parent
/// `IGGY_*` variable to the server child, where an unknown name trips a
/// `debug_assert` and kills the debug build this test runs against.
const BASELINE_SERVER_ENV: &str = "COMPAT_BASELINE_SERVER";

/// Absolute path to the baseline's `core/server/config.toml`.
/// Same naming rule as [`BASELINE_SERVER_ENV`].
const BASELINE_CONFIG_ENV: &str = "COMPAT_BASELINE_CONFIG";

/// Absolute path of the data directory the seed half writes and the verify
/// half boots from. The seed's record sits beside it, see [`record_path`].
/// Same naming rule as [`BASELINE_SERVER_ENV`].
const BASELINE_DATA_ENV: &str = "COMPAT_BASELINE_DATA";

/// Selects the server's config file, ahead of the relative default path the
/// module documentation warns about.
const CONFIG_PATH_ENV: &str = "IGGY_CONFIG_PATH";

/// The file under the data directory that names the storage format of the
/// build that created it.
const STORAGE_FORMAT_FILE: &str = "storage-format";

/// What every build since the storage format gate says when it refuses a data
/// directory.
const UNSUPPORTED_STORAGE: &str = "startup refused without modifying data";

/// How long the baseline may take to refuse a data directory. It refuses
/// before it binds a port or opens a partition.
const REFUSAL_DEADLINE: Duration = Duration::from_secs(60);

const JOURNAL_SLOTS_KEY: &str = "metadata.journal_slots";

/// `metadata.journal_slots` floor for `prepare_queue_depth = 32`
/// (`4 * max(64, 32)`). A checkpoint starts once half of it, 128 ops,
/// committed past the last one.
const JOURNAL_SLOTS: &str = "256";

/// Committed metadata ops between checkpoints at [`JOURNAL_SLOTS`].
const CHECKPOINT_EVERY: u32 = 128;

/// Stream creates that drive the metadata plane past its first checkpoint.
/// Everything seeded before them lands in the snapshot. The seed and the WAL
/// tail end far from the second checkpoint, so no tail record lands in a
/// snapshot.
const SEED_STREAMS: u32 = 180;

/// Stream creates issued after the checkpoint, so recovery must fold a
/// snapshot AND replay a WAL suffix on top of it.
const WAL_TAIL_STREAMS: u32 = 5;

const DATA_STREAM: &str = "compat-data";
const DATA_TOPIC: &str = "data";
/// Created after the checkpoint, so its options only exist as a WAL record.
const WAL_TAIL_TOPIC: &str = "tail";
const COMPRESSION_STREAM: &str = "compat-compression";
const COMPRESSION_TOPIC: &str = "compression";
const OFFSET_CONSUMER: &str = "compat-offset-consumer";
const READBACK_CONSUMER: &str = "compat-readback";
const OFFSET_GROUP: &str = "compat-offset-group";
const TRANSIENT_GROUP: &str = "compat-transient-group";
const COMPAT_USER: &str = "compat-user";
const COMPAT_PAT: &str = "compat-pat";
const WAL_TAIL_USER: &str = "compat-tail-user";
const WAL_TAIL_PAT: &str = "compat-tail-pat";

/// Partitions per seeded topic. Non-default (the default is 1), so the count
/// is itself a recovered value, and more than one so [`SEEDED_PARTITION`]
/// can be non-zero.
const PARTITIONS_COUNT: u32 = 2;

/// The partition every message and offset check targets. Non-zero on
/// purpose: the segment batch header carries the partition id, and a field
/// that decoded as 0 is indistinguishable from a correct one when the only
/// seeded partition is 0. Partition 0 stays empty.
const SEEDED_PARTITION: u32 = 1;

/// Exactly `MIN_TOPIC_SEGMENT_SIZE`, and a 512-byte multiple, so it passes
/// create-time validation while keeping the produced data small.
const SEGMENT_SIZE_BYTES: u64 = 1024 * 1024;

/// Byte flush threshold. Together with `messages_required_to_save = 1` it
/// forces every committed message onto a segment file, instead of leaving it
/// in the in-memory journal until the shutdown flush.
const FLUSH_SIZE_BYTES: u64 = 4096;

/// Seeded `message_expiry`, far enough out that nothing expires mid-run.
///
/// The value matters only in that it is NOT the default (`NeverExpire`): a key
/// lost across the swap is re-derived at its default, so seeding the default
/// would make the assertion pass either way.
const MESSAGE_EXPIRY_SECS: u64 = 30 * 24 * 60 * 60;
const WAL_TAIL_MESSAGE_EXPIRY_SECS: u64 = 7 * 24 * 60 * 60;

/// Seeded `max_topic_size`. Non-default for the same reason (the default is
/// `Unlimited`), and far above the few MiB this test produces so retention
/// never trims a segment.
const MAX_TOPIC_SIZE_BYTES: u64 = 512 * 1024 * 1024;
const WAL_TAIL_MAX_TOPIC_SIZE_BYTES: u64 = 256 * 1024 * 1024;

/// Base payload length; [`payload_for`] adds [`PAYLOAD_STEP`] per position
/// inside a batch.
const PAYLOAD_SIZE: usize = 16 * 1024;
const PAYLOAD_STEP: usize = 64;

/// Messages a segment holds before the append that crosses
/// [`SEGMENT_SIZE_BYTES`] seals it. One [`SEND_BATCH`] costs 272304 bytes on
/// disk: a 256-byte batch header, then per message a 48-byte frame header,
/// the 91 bytes of [`user_headers_for`] and the payload, whose lengths sum
/// to 269824 over the 16 positions of [`payload_for`]. Three batches stay
/// under 1 MiB, the fourth crosses it.
const MESSAGES_PER_SEGMENT: u64 = 4 * SEND_BATCH;

/// Sealed segments the seed leaves behind, before the deletion in step 3.
const SEALED_SEGMENTS: u64 = 5;

/// Messages left in the ACTIVE segment once production stops.
///
/// Non-zero on purpose. Boot unseals the last segment, and a run that stopped
/// on a segment boundary reopens an EMPTY file, so neither the unseal nor a
/// torn-tail truncation of a partially written segment is ever exercised.
/// Not a multiple of [`SEND_BATCH`] either, so the final batch is short.
const ACTIVE_SEGMENT_MESSAGES: u64 = 10;

const PRODUCED_MESSAGES: u64 = SEALED_SEGMENTS * MESSAGES_PER_SEGMENT + ACTIVE_SEGMENT_MESSAGES;

const SEND_BATCH: u64 = 16;

/// Segment logs (the sealed ones plus the active one) the seed waits for
/// before deleting one, so a sealed segment is still left behind.
const MIN_SEGMENTS_BEFORE_DELETE: usize = 4;

/// Seeded personal access token expiry. Non-default (the default is
/// `NeverExpire`, which reads back as `None`) so a dropped or misread field
/// cannot pass as the default.
const PAT_EXPIRY_SECS: u64 = 7 * 24 * 60 * 60;
const WAL_TAIL_PAT_EXPIRY_SECS: u64 = 3 * 24 * 60 * 60;

/// Contiguous messages re-polled after the swap.
const READBACK_COUNT: u32 = 16;

/// Bound on every [`wait_until`] probe loop and on the group assignment wait.
///
/// Kept small because the seed half has to finish inside nextest's 300s hard
/// kill (`slow-timeout` x `terminate-after` in `.config/nextest.toml`, and the
/// driving script deliberately runs without `--profile ci`). One boot at 60s
/// plus one stop at 5s plus six of these waits is 125s. A SIGKILL past
/// that budget would take the named `wait_until` message with it, losing the
/// diagnostic in exactly the run that needed it. At a 200ms
/// [`POLL_INTERVAL`] this is still ~50 probes per wait.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Logged by `iggy-server`'s `main` once shutdown ran to completion. A stop
/// that escalated to `SIGKILL` leaves crash-recovery state behind, which
/// would make the next boot exercise crash recovery and compatibility at the
/// same time.
const GRACEFUL_SHUTDOWN_MARKER: &str = "server shutdown complete";

/// Everything the seed half read from the baseline that the verify half
/// compares against. Names, topic options and message generators are not
/// here: both halves share them through this file.
#[derive(Serialize, Deserialize)]
struct BaselineRecord {
    data_stream_id: u32,
    data_topic_id: u32,
    compression_stream_id: u32,
    streams: BTreeMap<u32, String>,
    retained_segments: Vec<String>,
    /// Blake3 of every comparable file, so the verify half can tell that its
    /// directory is the one this record describes.
    segment_digests: BTreeMap<String, String>,
    first_retained_offset: u64,
    retained_window: Vec<RecordedMessage>,
    last_message: Vec<RecordedMessage>,
    user_permissions: Permissions,
    wal_tail_user_permissions: Permissions,
    token: SeededToken,
    wal_tail_token: SeededToken,
}

/// A polled message with its stored bytes kept exact. `IggyMessage`'s own
/// serde form rebuilds user headers from a decoded map.
#[derive(Serialize, Deserialize)]
struct RecordedMessage {
    header: IggyMessageHeader,
    payload: String,
    user_headers: Option<String>,
}

impl From<IggyMessage> for RecordedMessage {
    fn from(message: IggyMessage) -> Self {
        Self {
            header: message.header,
            payload: hex::encode(message.payload),
            user_headers: message.user_headers.map(hex::encode),
        }
    }
}

impl TryFrom<RecordedMessage> for IggyMessage {
    type Error = hex::FromHexError;

    fn try_from(recorded: RecordedMessage) -> Result<Self, Self::Error> {
        Ok(Self {
            header: recorded.header,
            payload: Bytes::from(hex::decode(recorded.payload)?),
            user_headers: recorded
                .user_headers
                .map(hex::decode)
                .transpose()?
                .map(Bytes::from),
        })
    }
}

/// A personal access token as the baseline handed it out: the raw token a
/// later login presents, and the stored expiry a listing must reproduce.
#[derive(Serialize, Deserialize)]
struct SeededToken {
    raw: String,
    expiry_at: IggyTimestamp,
}

#[tokio::test]
#[parallel]
#[ignore = "needs a baseline iggy-server built from master, run via scripts/ci/storage-compat.sh"]
async fn given_baseline_server_when_seeding_data_directory_should_record_what_it_serves() {
    let baseline = baseline_server_binary();
    let baseline_config = baseline_server_config();
    let seed_directory = baseline_data_directory();
    assert!(
        !seed_directory.exists(),
        "{BASELINE_DATA_ENV}={} already exists. The seed refuses to write into it, so a stale \
         directory can never be verified against a fresh record.",
        seed_directory.display()
    );
    let fixture = tempfile::tempdir().unwrap();
    let baseline_document: toml::Value =
        toml::from_str(&fs::read_to_string(&baseline_config).unwrap()).unwrap();
    let launcher = baseline_launcher(fixture.path(), &baseline, &baseline_document);

    let overrides = HashMap::from([(JOURNAL_SLOTS_KEY.to_string(), JOURNAL_SLOTS.to_string())]);
    assert_overrides_known_to_the_baseline(&overrides, &baseline_config);
    let mut envs = resolve_config_paths(&overrides)
        .expect("metadata.journal_slots resolves against the live config catalog");
    envs.insert(CONFIG_PATH_ENV.to_string(), baseline_config.clone());

    let mut harness = TestHarness::builder()
        .cluster_nodes(1)
        .server(
            TestServerConfig::builder()
                .executable_path(launcher.to_string_lossy().into_owned())
                .extra_envs(envs)
                .build(),
        )
        .build()
        .unwrap();
    harness.start().await.unwrap_or_else(|error| {
        panic!(
            "the baseline server did not start. It boots on the merge base's own config file, \
             so a Config(...) error below means the harness fed it something the merge base \
             does not carry: {error}"
        )
    });

    let data_path = harness.server().data_path();
    let client = harness.tcp_root_client().await.unwrap();

    // 1. The topic carrying the segment chain. The flush thresholds are load
    //    bearing: without them committed messages stay in the journal and the
    //    partition directory looks empty until shutdown.
    let data_stream_details = client
        .create_stream(DATA_STREAM, &StreamCreateOptions::default())
        .await
        .unwrap();
    let data_stream = Identifier::numeric(data_stream_details.id).unwrap();
    let data_topic_details =
        create_baseline_topic(&client, &data_stream, DATA_TOPIC, &data_topic_options())
            .await
            .unwrap();
    let data_topic = Identifier::numeric(data_topic_details.id).unwrap();
    let partition = partition_dir(
        &data_path,
        data_stream_details.id,
        data_topic_details.id,
        SEEDED_PARTITION,
    );

    // 2. Produce past [`SEALED_SEGMENTS`] rotations and then stop MID-segment.
    //    A segment rolls on the append that crosses the target, so the
    //    crossing batch lands whole and the tail batch stays in the active one.
    let mut produced = 0u64;
    while produced < PRODUCED_MESSAGES {
        let batch_end = (produced + SEND_BATCH).min(PRODUCED_MESSAGES);
        let mut batch: Vec<IggyMessage> = (produced..batch_end).map(seeded_message).collect();
        client
            .send_messages(
                &data_stream,
                &data_topic,
                &Partitioning::partition_id(SEEDED_PARTITION),
                &mut batch,
            )
            .await
            .unwrap_or_else(|error| panic!("send messages {produced}..{batch_end}: {error}"));
        produced = batch_end;
    }

    wait_until(
        "the produced messages to seal enough segments",
        async || {
            let logs = segment_logs(&partition);
            if logs.len() >= MIN_SEGMENTS_BEFORE_DELETE {
                Ok(())
            } else {
                Err(format!(
                    "{} holds {} segment log(s) ({logs:?}), need {MIN_SEGMENTS_BEFORE_DELETE}",
                    partition.display(),
                    logs.len()
                ))
            }
        },
    )
    .await;
    let before_delete = segment_logs(&partition);

    // 3. Delete the oldest sealed segment, BEFORE any consumer offset exists:
    //    a committed offset is a retention barrier the removal stops at. The
    //    ack only records the truncation watermark; the reconciler removes the
    //    files on a later commit-driven pass.
    client
        .delete_segments(&data_stream, &data_topic, SEEDED_PARTITION, 1)
        .await
        .unwrap();
    let deleted_segment = before_delete[0].clone();
    wait_until("the deleted segment to leave disk", async || {
        let logs = segment_logs(&partition);
        if logs.contains(&deleted_segment) {
            Err(format!(
                "{deleted_segment} is still present in {} ({logs:?})",
                partition.display()
            ))
        } else {
            Ok(())
        }
    })
    .await;

    let retained = segment_logs(&partition);
    assert!(
        retained.len() >= 2,
        "the seed must keep at least one sealed segment beside the active one, got {retained:?}"
    );
    let first_retained_offset = base_offset_of(&retained[0]);
    assert!(
        first_retained_offset > 0,
        "deleting the oldest segment must move the partition's first offset off zero, \
         segments before={before_delete:?} after={retained:?}"
    );

    // 4. Both offset flavours, so `offsets/consumers/` and `offsets/groups/`
    //    are populated.
    let offset_consumer = Consumer::new(Identifier::named(OFFSET_CONSUMER).unwrap());
    client
        .store_consumer_offset(
            &offset_consumer,
            &data_stream,
            &data_topic,
            Some(SEEDED_PARTITION),
            first_retained_offset,
        )
        .await
        .unwrap();

    client
        .create_consumer_group(&data_stream, &data_topic, OFFSET_GROUP)
        .await
        .unwrap();
    // Storing a GROUP offset is a partition op gated on ownership: a caller
    // that only created the group owns no partition, so the server refuses
    // the store. The join alone is not enough either: the group lists a
    // partition under the member only once the partition durably installs
    // that owner.
    client
        .join_consumer_group(
            &data_stream,
            &data_topic,
            &Identifier::named(OFFSET_GROUP).unwrap(),
        )
        .await
        .unwrap();
    let offset_group = Consumer::group(Identifier::named(OFFSET_GROUP).unwrap());
    wait_for_consumer_group_assignment(
        &client,
        &data_stream,
        &data_topic,
        &offset_group.id,
        1,
        SETTLE_TIMEOUT,
    )
    .await;
    client
        .store_consumer_offset(
            &offset_group,
            &data_stream,
            &data_topic,
            Some(SEEDED_PARTITION),
            first_retained_offset,
        )
        .await
        .unwrap();

    for kind in ["consumers", "groups"] {
        let dir = partition.join("offsets").join(kind);
        wait_until(&format!("the {kind} offset to reach disk"), async || {
            let count = fs::read_dir(&dir).map_or(0, |entries| entries.flatten().count());
            if count > 0 {
                Ok(())
            } else {
                Err(format!("{} holds no offset file", dir.display()))
            }
        })
        .await;
    }

    // 5. A second topic, in its own stream: the only snapshot topic that sends
    //    `compression_algorithm`.
    let compression_stream_details = client
        .create_stream(COMPRESSION_STREAM, &StreamCreateOptions::default())
        .await
        .unwrap();
    let compression_stream = Identifier::numeric(compression_stream_details.id).unwrap();
    create_baseline_topic(
        &client,
        &compression_stream,
        COMPRESSION_TOPIC,
        &compression_topic_options(),
    )
    .await
    .unwrap();

    // 6. A user with permissions at every level, and a personal access token.
    let permissions = seeded_permissions(data_stream_details.id, data_topic_details.id);
    client
        .create_user(
            COMPAT_USER,
            USER_PASSWORD,
            UserStatus::Active,
            Some(permissions.clone()),
            &UserCreateOptions::default(),
        )
        .await
        .unwrap();
    let seeded_user = client
        .get_user(&Identifier::named(COMPAT_USER).unwrap())
        .await
        .unwrap()
        .expect("the baseline lists the user it just created");
    assert_eq!(
        seeded_user.permissions,
        Some(permissions.clone()),
        "the baseline must report the permissions exactly as seeded, or a post-swap mismatch \
         could not be attributed to the swap"
    );
    let pat = create_token(&client, COMPAT_PAT, PAT_EXPIRY_SECS).await;

    // 7. Drive the metadata plane past its first forced checkpoint. Everything
    //    above is now in `snapshot.bin` and the segment files that it lists,
    //    which the second boot must fold in as its recovery floor; everything
    //    below only exists as WAL records replayed on top of them.
    for index in 0..SEED_STREAMS {
        client
            .create_stream(
                &format!("compat-seed-{index}"),
                &StreamCreateOptions::default(),
            )
            .await
            .unwrap_or_else(|error| panic!("create seed stream {index}: {error}"));
    }

    let snapshot_path = data_path.join("metadata").join("snapshot.bin");
    wait_until(
        "the metadata checkpoint to persist a snapshot",
        async || match fs::metadata(&snapshot_path).map(|meta| meta.len()) {
            Ok(len) if len > 0 => Ok(()),
            other => Err(format!(
                "{SEED_STREAMS} committed stream creates must cross the {CHECKPOINT_EVERY}-op \
                 checkpoint and persist a non-empty snapshot at {}, got {other:?}",
                snapshot_path.display()
            )),
        },
    )
    .await;

    // 8. One more of each rich type past the checkpoint, so the WAL encodings
    //    are exercised as well: a topic with every option key, a user with
    //    permissions, a token, a group whose membership churned, and streams.
    let tail_topic_details = create_baseline_topic(
        &client,
        &data_stream,
        WAL_TAIL_TOPIC,
        &wal_tail_topic_options(),
    )
    .await
    .unwrap();
    let tail_permissions = seeded_permissions(data_stream_details.id, tail_topic_details.id);
    client
        .create_user(
            WAL_TAIL_USER,
            USER_PASSWORD,
            UserStatus::Active,
            Some(tail_permissions.clone()),
            &UserCreateOptions::default(),
        )
        .await
        .unwrap();
    let tail_pat = create_token(&client, WAL_TAIL_PAT, WAL_TAIL_PAT_EXPIRY_SECS).await;
    client
        .create_consumer_group(&data_stream, &data_topic, TRANSIENT_GROUP)
        .await
        .unwrap();
    let transient_group = Identifier::named(TRANSIENT_GROUP).unwrap();
    client
        .join_consumer_group(&data_stream, &data_topic, &transient_group)
        .await
        .unwrap();
    client
        .leave_consumer_group(&data_stream, &data_topic, &transient_group)
        .await
        .unwrap();

    for index in 0..WAL_TAIL_STREAMS {
        client
            .create_stream(
                &format!("compat-tail-{index}"),
                &StreamCreateOptions::default(),
            )
            .await
            .unwrap_or_else(|error| panic!("create tail stream {index}: {error}"));
    }

    // 9. What the baseline serves, captured for a field-by-field comparison
    //    after the swap. Checked against the seed first, so a post-swap
    //    mismatch can be attributed to the swap.
    let expected_streams = stream_catalog(&client).await;
    assert_eq!(
        expected_streams.len(),
        (SEED_STREAMS + WAL_TAIL_STREAMS + 2) as usize,
        "the seed must have created every stream before the swap"
    );
    let readback = Consumer::new(Identifier::named(READBACK_CONSUMER).unwrap());
    let last_offset = PRODUCED_MESSAGES - 1;
    let retained_before = poll_window(
        &client,
        &data_stream,
        &data_topic,
        &readback,
        first_retained_offset,
        READBACK_COUNT,
    )
    .await;
    assert_seeded_messages(
        "the retained window",
        &retained_before,
        first_retained_offset,
        READBACK_COUNT as usize,
    );
    let tail_before = poll_window(
        &client,
        &data_stream,
        &data_topic,
        &readback,
        last_offset,
        1,
    )
    .await;
    assert_seeded_messages("the last produced message", &tail_before, last_offset, 1);

    drop(client);
    harness.stop().await.unwrap();
    assert_graceful_shutdown(&harness, "the baseline server");

    let baseline_files = disk::collect_comparable_files(&data_path, false);
    assert!(
        baseline_files.keys().any(|rel| rel.starts_with("streams/")
            && Path::new(rel)
                .extension()
                .is_some_and(|extension| extension == "log")),
        "the baseline wrote no segment .log under {}, so the byte comparison would be vacuous \
         (found: {:?})",
        data_path.display(),
        baseline_files.keys().collect::<Vec<_>>()
    );

    // The active segment must be PARTIALLY filled: anything at or above the
    // target is a sealed one. Boot unseals the last segment, so an empty
    // active segment leaves both the reopen and any torn-tail truncation the
    // comparison below would catch unreachable.
    let active_segment = retained.last().expect("the retained chain is non-empty");
    let active_relative = partition
        .strip_prefix(&data_path)
        .expect("the partition directory sits under the data directory")
        .join(active_segment)
        .to_string_lossy()
        .replace('\\', "/");
    let active_bytes = baseline_files
        .get(&active_relative)
        .unwrap_or_else(|| panic!("the baseline wrote no {active_relative}"))
        .len() as u64;
    assert!(
        active_bytes > 0 && active_bytes < SEGMENT_SIZE_BYTES,
        "{active_segment} holds {active_bytes} byte(s), so it is not a partially filled active \
         segment. Production must stop between two rotations: PRODUCED_MESSAGES \
         ({PRODUCED_MESSAGES}) must not be a multiple of MESSAGES_PER_SEGMENT \
         ({MESSAGES_PER_SEGMENT}), and the on-disk batch cost the latter is derived from must \
         still hold. Segments: {retained:?}"
    );

    copy_directory(&data_path, &seed_directory);
    let record = BaselineRecord {
        data_stream_id: data_stream_details.id,
        data_topic_id: data_topic_details.id,
        compression_stream_id: compression_stream_details.id,
        streams: expected_streams,
        retained_segments: retained,
        segment_digests: segment_digests(&baseline_files),
        first_retained_offset,
        retained_window: retained_before
            .into_iter()
            .map(RecordedMessage::from)
            .collect(),
        last_message: tail_before.into_iter().map(RecordedMessage::from).collect(),
        user_permissions: permissions,
        wal_tail_user_permissions: tail_permissions,
        token: pat,
        wal_tail_token: tail_pat,
    };
    fs::write(
        record_path(&seed_directory),
        serde_json::to_vec_pretty(&record).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
#[parallel]
#[ignore = "needs a data directory seeded by the baseline, run via scripts/ci/storage-compat.sh"]
async fn given_baseline_data_directory_when_booted_by_build_under_test_should_read_back_the_record()
{
    let baseline_config = baseline_server_config();
    let seed_directory = baseline_data_directory();
    let record_file = record_path(&seed_directory);
    let record: BaselineRecord =
        serde_json::from_slice(&fs::read(&record_file).unwrap_or_else(|error| {
            panic!(
                "reading the seed record {}: {error}. The baseline's seed test writes it.",
                record_file.display()
            )
        }))
        .unwrap_or_else(|error| {
            panic!(
                "the seed record {} does not parse: {error}. The baseline's seed test and this \
                 verify test disagree on the record shape.",
                record_file.display()
            )
        });

    let baseline_files = disk::collect_comparable_files(&seed_directory, false);
    assert_eq!(
        segment_digests(&baseline_files),
        record.segment_digests,
        "the segment files under {} are not the ones the seed recorded (directory left, record \
         right), so the directory and its record come from different seed runs or the \
         directory changed after the seed",
        seed_directory.display()
    );

    let fixture = tempfile::tempdir().unwrap();
    let baseline_document: toml::Value =
        toml::from_str(&fs::read_to_string(&baseline_config).unwrap()).unwrap();
    let replacement_config = fixture.path().join("replacement.toml");
    let current_document: toml::Value =
        toml::from_str(include_str!("../../../server/config.toml")).unwrap();
    fs::write(
        &replacement_config,
        toml::to_string(&replacement_configuration(
            &baseline_document,
            current_document,
        ))
        .unwrap(),
    )
    .unwrap();

    let overrides = HashMap::from([(JOURNAL_SLOTS_KEY.to_string(), JOURNAL_SLOTS.to_string())]);
    let mut envs = resolve_config_paths(&overrides)
        .expect("metadata.journal_slots resolves against the live config catalog");
    envs.insert(
        CONFIG_PATH_ENV.to_string(),
        replacement_config.to_string_lossy().into_owned(),
    );

    // No executable path: the harness boots the cargo-built binary of the
    // crate under test.
    let mut harness = TestHarness::builder()
        .cluster_nodes(1)
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .build()
        .unwrap();
    let data_path = harness.server().data_path();
    copy_directory(&seed_directory, &data_path);
    harness.start().await.unwrap_or_else(|error| {
        panic!(
            "the server under test did not start on the data directory the baseline wrote. \
             A Config(...) error below is a configuration break rather than a storage one: \
             this branch dropped or renamed a key the merge base's config file still sets, or \
             added a field without a `#[serde(default)]`: {error}"
        )
    });

    let client = harness.tcp_root_client().await.unwrap();
    let data_stream = Identifier::numeric(record.data_stream_id).unwrap();
    let data_topic = Identifier::numeric(record.data_topic_id).unwrap();
    let compression_stream = Identifier::numeric(record.compression_stream_id).unwrap();
    let partition = partition_dir(
        &data_path,
        record.data_stream_id,
        record.data_topic_id,
        SEEDED_PARTITION,
    );
    let readback = Consumer::new(Identifier::named(READBACK_CONSUMER).unwrap());
    let offset_consumer = Consumer::new(Identifier::named(OFFSET_CONSUMER).unwrap());
    let offset_group = Consumer::group(Identifier::named(OFFSET_GROUP).unwrap());
    let first_retained_offset = record.first_retained_offset;
    let last_offset = PRODUCED_MESSAGES - 1;
    let retained_before = record
        .retained_window
        .into_iter()
        .map(IggyMessage::try_from)
        .collect::<Result<Vec<_>, _>>()
        .expect("the recorded retained window is hex");
    let tail_before = record
        .last_message
        .into_iter()
        .map(IggyMessage::try_from)
        .collect::<Result<Vec<_>, _>>()
        .expect("the recorded last message is hex");

    // Ids AND names: later reads resolve by numeric id, so a corrupted name
    // would pass a bare count.
    assert_eq!(
        stream_catalog(&client).await,
        record.streams,
        "streams written by the baseline must all recover with their ids and names, both the \
         checkpointed prefix and the WAL tail"
    );

    assert_topic_recovered(&client, &data_stream, DATA_TOPIC, &data_topic_options()).await;
    assert_topic_recovered(
        &client,
        &data_stream,
        WAL_TAIL_TOPIC,
        &wal_tail_topic_options(),
    )
    .await;
    assert_topic_recovered(
        &client,
        &compression_stream,
        COMPRESSION_TOPIC,
        &compression_topic_options(),
    )
    .await;

    assert_eq!(
        segment_logs(&partition),
        record.retained_segments,
        "the segment chain must recover exactly as the baseline left it"
    );

    assert_messages_identical(
        "the retained window",
        &retained_before,
        &poll_window(
            &client,
            &data_stream,
            &data_topic,
            &readback,
            first_retained_offset,
            READBACK_COUNT,
        )
        .await,
    );
    assert_messages_identical(
        "the last produced message",
        &tail_before,
        &poll_window(
            &client,
            &data_stream,
            &data_topic,
            &readback,
            last_offset,
            1,
        )
        .await,
    );

    let stored = client
        .get_consumer_offset(
            &offset_consumer,
            &data_stream,
            &data_topic,
            Some(SEEDED_PARTITION),
        )
        .await
        .unwrap()
        .expect("the individual consumer offset survives the swap");
    assert_eq!(
        stored.stored_offset, first_retained_offset,
        "individual consumer offset"
    );
    let stored_group = client
        .get_consumer_offset(
            &offset_group,
            &data_stream,
            &data_topic,
            Some(SEEDED_PARTITION),
        )
        .await
        .unwrap()
        .expect("the group consumer offset survives the swap");
    assert_eq!(
        stored_group.stored_offset, first_retained_offset,
        "group consumer offset"
    );
    assert_eq!(
        disk::read_replicated_consumer_offset(&data_path),
        Some(first_retained_offset),
        "the on-disk offset record must decode to the offset the baseline stored"
    );

    assert_user_recovered(&harness, &client, COMPAT_USER, &record.user_permissions).await;
    assert_user_recovered(
        &harness,
        &client,
        WAL_TAIL_USER,
        &record.wal_tail_user_permissions,
    )
    .await;
    assert_token_recovered(&harness, &client, COMPAT_PAT, &record.token).await;
    assert_token_recovered(&harness, &client, WAL_TAIL_PAT, &record.wal_tail_token).await;

    let groups = client
        .get_consumer_groups(&data_stream, &data_topic)
        .await
        .unwrap();
    let group_names: Vec<&str> = groups.iter().map(|group| group.name.as_str()).collect();
    assert!(
        group_names.contains(&OFFSET_GROUP) && group_names.contains(&TRANSIENT_GROUP),
        "both consumer groups must survive the swap, got {group_names:?}"
    );

    drop(client);
    harness.stop().await.unwrap();

    // Taken after the readback so the non-blocking stdout appender has had the
    // whole run to drain, and after a positive marker so an uncaptured log
    // fails loudly instead of passing the absence check vacuously.
    assert_graceful_shutdown(&harness, "the server under test");
    let stdout = harness.server().stdout_plain();
    assert!(
        !stdout.contains(PARTITION_REFUSED_MARKER),
        "the server under test refused a partition rather than reading the baseline's \
         durable state; boot still exits 0, so only the log says so. Server stdout:\n{stdout}"
    );

    assert_segments_identical(
        &baseline_files,
        &disk::collect_comparable_files(&data_path, false),
    );
}

/// A partition of a tiered topic keeps a chain file, and its older segments
/// live only in the object store. A build from before tiered storage would
/// read it as a partition that lost data, so a baseline with another storage
/// format must refuse the whole directory and leave it as it was.
///
/// Run it with a baseline from before the storage format of the build under
/// test: `COMPAT_BASELINE_SERVER` and `COMPAT_BASELINE_CONFIG` as for the
/// seed half. A baseline with the same format fails it.
#[tokio::test]
#[parallel]
#[ignore = "needs a baseline iggy-server and its config, see the test's documentation"]
async fn given_a_tiered_data_directory_when_a_baseline_with_another_storage_format_boots_on_it_should_refuse_it_unchanged()
 {
    let baseline = baseline_server_binary();
    let baseline_config = baseline_server_config();
    let fixture = tempfile::tempdir().unwrap();
    let baseline_document: toml::Value =
        toml::from_str(&fs::read_to_string(&baseline_config).unwrap()).unwrap();
    let launcher = baseline_launcher(fixture.path(), &baseline, &baseline_document);

    let baseline_format = {
        let envs = HashMap::from([(CONFIG_PATH_ENV.to_string(), baseline_config.clone())]);
        let mut harness = TestHarness::builder()
            .cluster_nodes(1)
            .server(
                TestServerConfig::builder()
                    .executable_path(launcher.to_string_lossy().into_owned())
                    .extra_envs(envs)
                    .build(),
            )
            .build()
            .unwrap();
        harness
            .start()
            .await
            .expect("the baseline boots on an empty data directory");
        let format = fs::read(harness.server().data_path().join(STORAGE_FORMAT_FILE)).unwrap();
        harness.stop().await.unwrap();
        format
    };

    let store = tempfile::tempdir().unwrap();
    let mut harness = TestHarness::builder()
        .cluster_nodes(1)
        .server(
            TestServerConfig::builder()
                .extra_envs(fs_store_envs(store.path()))
                .build(),
        )
        .build()
        .unwrap();
    harness.start().await.unwrap();
    let data_path = harness.server().data_path();
    let client = harness.tcp_root_client().await.unwrap();
    let stream = Identifier::named(TIERED_STREAM).unwrap();
    let topic = Identifier::named(TIERED_TOPIC).unwrap();
    client
        .create_stream(TIERED_STREAM, &StreamCreateOptions::default())
        .await
        .unwrap();
    create_tiered_topic(&client, &stream).await;
    send_every_message(&client, &stream, &topic).await;
    wait_for_eviction(store.path(), &data_path).await;
    drop(client);
    harness.stop().await.unwrap();

    let format = fs::read(data_path.join(STORAGE_FORMAT_FILE)).unwrap();
    assert_ne!(
        String::from_utf8_lossy(&format),
        String::from_utf8_lossy(&baseline_format),
        "the baseline writes the storage format of the build under test, so it would read the \
         tiered partitions as its own. Either the build under test kept a format it changed, or \
         the baseline is not from before it"
    );
    let directory = fixture.path().join("data");
    copy_directory(&data_path, &directory);
    let before = every_file(&directory);
    assert!(
        before.keys().any(|path| path.ends_with("remote.chain")),
        "the data directory holds no chain file: {:?}",
        before.keys().collect::<Vec<_>>()
    );

    let mut baseline = Command::new(&launcher)
        .env("IGGY_PATH", &directory)
        .env(CONFIG_PATH_ENV, &baseline_config)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + REFUSAL_DEADLINE;
    let status = loop {
        if let Some(status) = baseline.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = baseline.kill();
            let _ = baseline.wait();
            panic!(
                "the baseline still runs {REFUSAL_DEADLINE:?} after it booted on a directory of \
                 storage format {:?}",
                String::from_utf8_lossy(&format)
            );
        }
        sleep(Duration::from_millis(100)).await;
    };
    let output = baseline.wait_with_output().unwrap();
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    assert!(!status.success(), "the baseline exited with {status}");
    assert!(
        said.contains(UNSUPPORTED_STORAGE),
        "the baseline exited with {status} for another reason than the storage format: {said}"
    );
    assert!(
        every_file(&directory) == before,
        "the baseline changed the data directory it refused"
    );
}

#[test]
#[parallel]
#[ignore = "requires a checkpointed compatibility seed with a referenced stream segment"]
fn given_a_stopped_storage_fixture_when_preflighting_should_report_damage_without_mutation() {
    assert_preflight_handles_damage(&baseline_data_directory());
}

#[tokio::test]
#[parallel]
async fn given_a_stopped_current_replica_when_preflighting_should_detect_damage_and_preserve_its_files()
 {
    let mut harness = TestHarness::builder()
        .cluster_nodes(1)
        .server(
            TestServerConfig::builder()
                .extra_envs(HashMap::from([(
                    "IGGY_METADATA_JOURNAL_SLOTS".to_owned(),
                    JOURNAL_SLOTS.to_owned(),
                )]))
                .build(),
        )
        .build()
        .unwrap();
    harness.start().await.unwrap();
    let client = harness.tcp_root_client().await.unwrap();
    let directory = harness.server().data_path();
    for index in 0..SEED_STREAMS {
        client
            .create_stream(
                &format!("preflight-{index}"),
                &StreamCreateOptions::default(),
            )
            .await
            .unwrap();
    }
    drop(client);
    harness.stop().await.unwrap();
    assert_preflight_handles_damage(&directory);
}

fn assert_preflight_handles_damage(source: &Path) {
    let fixture = tempfile::tempdir().unwrap();
    let config = fixture.path().join("preflight.toml");
    fs::write(&config, include_str!("../../../server/config.toml")).unwrap();
    let server =
        cargo_bin_path("iggy-server").expect("build the candidate server before preflight");
    let metadata = source.join("metadata");
    let segment = fs::read_dir(&metadata)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .find(|name| name.to_string_lossy().starts_with("streams-"))
        .expect("the seed contains a checkpoint stream segment");
    let recognized_old_marker = b"IGGY-REVISION-CHECKSUMS-1\n";

    for (case, expected_error) in [
        ("intact", None),
        ("old-marker", None),
        ("missing-segment", Some("snapshot I/O error")),
        ("corrupt-segment", Some("snapshot checksum mismatch")),
        ("corrupt-snapshot", Some("snapshot checksum mismatch")),
        ("torn-wal", None),
        ("interior-wal", Some("mid-file WAL corruption")),
    ] {
        let directory = fixture.path().join(case);
        copy_directory(source, &directory);
        let local = directory.join("metadata");
        if matches!(case, "old-marker" | "corrupt-snapshot") {
            fs::write(directory.join(STORAGE_FORMAT_FILE), recognized_old_marker).unwrap();
        }
        match case {
            "missing-segment" => fs::remove_file(local.join(&segment)).unwrap(),
            "corrupt-segment" => flip_first_byte(&local.join(&segment)),
            "corrupt-snapshot" => flip_first_byte(&local.join("snapshot.bin")),
            "interior-wal" => {
                let path = local.join("journal.wal");
                let bytes = fs::read(&path).unwrap();
                assert!(bytes.len() >= size_of::<PrepareHeader>());
                let mut damaged = vec![255; size_of::<PrepareHeader>()];
                damaged.extend_from_slice(&bytes);
                fs::write(&path, damaged).unwrap();
            }
            "torn-wal" => {
                let path = local.join("journal.wal");
                let mut bytes = fs::read(&path).unwrap();
                bytes.push(255);
                fs::write(&path, bytes).unwrap();
            }
            _ => {}
        }
        let before = every_file(&directory);
        let mut command = assert_cmd::Command::new(&server);
        command
            .arg("--storage-preflight")
            .env(CONFIG_PATH_ENV, &config)
            .env("IGGY_PATH", &directory)
            .env("IGGY_METADATA_JOURNAL_SLOTS", JOURNAL_SLOTS)
            .timeout(REFUSAL_DEADLINE);
        let assertion = command.assert();
        if let Some(expected_error) = expected_error {
            let output = assertion.failure().get_output().stderr.clone();
            let diagnostic = String::from_utf8_lossy(&output);
            assert!(
                diagnostic.contains(expected_error),
                "{case}: expected {expected_error:?}, got {diagnostic}"
            );
            if matches!(case, "missing-segment" | "corrupt-segment") {
                assert!(
                    diagnostic.contains(&*segment.to_string_lossy()),
                    "{case}: no referenced segment identity in {diagnostic}"
                );
            }
        } else {
            let output = assertion.success().get_output().stdout.clone();
            let report = String::from_utf8_lossy(&output);
            if case == "torn-wal" {
                let cutoff = fs::metadata(source.join("metadata/journal.wal"))
                    .unwrap()
                    .len();
                assert!(
                    report.contains(&format!(
                        "Boot would truncate the metadata WAL at byte {cutoff} "
                    )) && report.contains("leftover bytes shorter than a header"),
                    "missing tail repair in {report}"
                );
            } else {
                assert!(
                    !report.contains("Boot would truncate the metadata WAL"),
                    "{case}: {report}"
                );
            }
            assert!(
                report.contains("Local storage preflight passed"),
                "{case}: expected the preflight success report"
            );
        }
        assert!(
            every_file(&directory) == before,
            "{case} changed source files"
        );
        println!("Local metadata preflight {case} preserved all regular files.");
    }
}

fn flip_first_byte(path: &Path) {
    let mut bytes = fs::read(path).unwrap();
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
}

/// Every file under `root`, by its path below `root`, with its bytes.
fn every_file(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let relative = path.strip_prefix(root).unwrap().display().to_string();
                files.insert(relative, fs::read(&path).unwrap());
            }
        }
    }
    files
}

/// Resolve one of the baseline artefacts to an absolute, existing path.
///
/// The absolute requirement is not cosmetic for the binary. `ServerHandle::start`
/// only spawns the configured path directly when it has more than one component
/// or already exists; a bare name that does not exist falls through to
/// `cargo_bin_path`, which resolves the binary of the crate under test. So
/// a single-component value would boot the HEAD build while the test reported
/// it as the baseline, comparing master against master and passing forever.
/// The same silent-green family as running a stale binary.
fn baseline_path_from_env(variable: &str, artefact: &str) -> String {
    let raw = std::env::var(variable).unwrap_or_else(|_| {
        panic!(
            "{variable} is unset. It must be an ABSOLUTE path to the baseline {artefact}. \
             Without it this test would run entirely on the build under test and prove nothing, \
             so it refuses to run. Use scripts/ci/storage-compat.sh, which builds the baseline \
             and exports every variable this test reads."
        )
    });

    let path = PathBuf::from(&raw);
    assert!(
        path.is_absolute(),
        "{variable}={raw:?} is relative. It must be an ABSOLUTE path: a bare name that does not \
         exist on disk is silently resolved as the build under test, which would compare master \
         against master and report green forever."
    );
    let resolved = fs::canonicalize(&path).unwrap_or_else(|error| {
        panic!(
            "{variable}={raw:?} does not resolve: {error}. It must point at the baseline \
             {artefact}."
        )
    });
    assert!(
        resolved.is_file(),
        "{variable}={raw:?} resolves to {}, which is not a file.",
        resolved.display()
    );
    resolved.display().to_string()
}

fn baseline_server_binary() -> String {
    baseline_path_from_env(BASELINE_SERVER_ENV, "iggy-server binary")
}

fn baseline_server_config() -> String {
    baseline_path_from_env(BASELINE_CONFIG_ENV, "core/server/config.toml")
}

/// Absolute because the two halves run from different source trees, each with
/// its own crate directory as the working directory, so a relative value
/// would name two different places.
fn baseline_data_directory() -> PathBuf {
    let raw = std::env::var(BASELINE_DATA_ENV).unwrap_or_else(|_| {
        panic!(
            "{BASELINE_DATA_ENV} is unset. It must be an ABSOLUTE path to the data directory the \
             seed half writes and the verify half boots from. Use scripts/ci/storage-compat.sh, \
             which runs both halves on one directory."
        )
    });
    let path = PathBuf::from(&raw);
    assert!(
        path.is_absolute(),
        "{BASELINE_DATA_ENV}={raw:?} is relative. The seed and verify halves run from different \
         crate directories, so it must be ABSOLUTE."
    );
    path
}

fn record_path(data_directory: &Path) -> PathBuf {
    let mut path = data_directory.as_os_str().to_owned();
    path.push(".json");
    PathBuf::from(path)
}

fn segment_digests(files: &BTreeMap<String, Vec<u8>>) -> BTreeMap<String, String> {
    files
        .iter()
        .map(|(relative, bytes)| (relative.clone(), blake3::hash(bytes).to_hex().to_string()))
        .collect()
}

fn copy_directory(source: &Path, destination: &Path) {
    fs::create_dir_all(destination)
        .unwrap_or_else(|error| panic!("creating {}: {error}", destination.display()));
    let entries = fs::read_dir(source)
        .unwrap_or_else(|error| panic!("listing {}: {error}", source.display()));
    for entry in entries {
        let entry = entry.unwrap_or_else(|error| panic!("listing {}: {error}", source.display()));
        let target = destination.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_directory(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).unwrap_or_else(|error| {
                panic!(
                    "copying {} to {}: {error}",
                    entry.path().display(),
                    target.display()
                )
            });
        }
    }
}

/// Refuse an override the baseline binary cannot read.
///
/// Every override travels to both binaries as an `IGGY_*` variable, and an
/// unknown name trips a `debug_assert` in the server's env provider, which
/// takes the debug baseline down at boot with no mention of the variable.
/// `resolve_config_paths` cannot catch that: it validates against the catalog
/// of the build under test, which is the wrong side of the swap. The baseline
/// config file spells out every knob that build has, so it stands in for the
/// catalog here.
fn assert_overrides_known_to_the_baseline(overrides: &HashMap<String, String>, config: &str) {
    let raw = fs::read_to_string(config)
        .unwrap_or_else(|error| panic!("reading the baseline config {config}: {error}"));
    let doc: toml::Value = toml::from_str(&raw)
        .unwrap_or_else(|error| panic!("parsing the baseline config {config}: {error}"));

    for path in overrides.keys() {
        // The `system.` fallback mirrors `resolve_config_paths`.
        let prefixed = format!("system.{path}");
        let known = [path.as_str(), prefixed.as_str()]
            .into_iter()
            .any(|candidate| config_key(&doc, candidate).is_some());
        assert!(
            known,
            "the override '{path}' names no key in the baseline config {config}, so the \
             baseline server has no such config leaf and dies on the variable at boot. Drive \
             the behaviour through a key that already exists on the merge base."
        );
    }
}

fn config_key<'a>(doc: &'a toml::Value, path: &str) -> Option<&'a toml::Value> {
    path.split('.').try_fold(doc, |node, key| node.get(key))
}

async fn create_baseline_topic(
    client: &IggyClient,
    stream: &Identifier,
    name: &str,
    options: &TopicCreateOptions,
) -> Result<TopicDetails, IggyError> {
    let legacy = resource_options_from_wire(&options.to_explicit_wire(|_| false)?, true)?;
    let request = CreateTopicRequest {
        stream_id: identifier_to_wire(stream)?,
        partitions_count: options.partitions_count.unwrap_or(1),
        name: WireName::new(name).unwrap(),
        options: resource_options_to_wire(&legacy, OptionsProvenance::All)?,
    };
    client
        .send_binary_request(
            iggy_binary_protocol::codes::CREATE_TOPIC_CODE,
            request.to_bytes(),
        )
        .await?;
    Ok(client
        .get_topic(stream, &Identifier::named(name)?)
        .await?
        .expect("baseline-created topic"))
}

fn replacement_configuration(baseline: &toml::Value, mut replacement: toml::Value) -> toml::Value {
    fn overlay(node: &mut toml::Value, path: &str, baseline: &toml::Value) {
        if let toml::Value::Table(table) = node {
            for (key, value) in table {
                let path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                overlay(value, &path, baseline);
            }
        } else if let Some(value) =
            config_key(baseline, path).or_else(|| config_key(baseline, &format!("system.{path}")))
        {
            *node = value.clone();
        }
    }
    overlay(&mut replacement, "", baseline);
    replacement
}

fn baseline_launcher(directory: &Path, binary: &str, baseline: &toml::Value) -> PathBuf {
    fn mappings(value: &toml::Value, path: &str, output: &mut String) {
        if let toml::Value::Table(table) = value {
            for (key, value) in table {
                mappings(value, &format!("{path}_{key}"), output);
            }
        } else {
            let suffix = path.to_uppercase();
            let current = format!("IGGY{suffix}");
            let legacy = format!("IGGY_SYSTEM{suffix}");
            writeln!(output, "if [ \"${{{current}+set}}\" = set ]; then export {legacy}=\"${{{current}}}\"; unset {current}; fi").unwrap();
        }
    }
    let mut script = String::from("#!/bin/sh\n");
    if let Some(system) = baseline.get("system") {
        mappings(system, "", &mut script);
    }
    writeln!(script, "exec '{}' \"$@\"", binary.replace('\'', "'\\''")).unwrap();
    let path = directory.join("baseline-server");
    fs::write(&path, script).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    path
}

/// Options of the topic that carries the segment chain. Every key but
/// `compression_algorithm` is sent, so that one must come back derived while
/// the rest come back explicit.
fn data_topic_options() -> TopicCreateOptions {
    TopicCreateOptions {
        partitions_count: Some(PARTITIONS_COUNT),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::new_from_secs(
            MESSAGE_EXPIRY_SECS,
        ))),
        max_topic_size: Some(MaxTopicSize::Custom(IggyByteSize::from(
            MAX_TOPIC_SIZE_BYTES,
        ))),
        segment_size: Some(IggyByteSize::from(SEGMENT_SIZE_BYTES)),
        durability: iggy_common::Durability::Persisted,
        messages_required_to_save: Some(1),
        size_of_messages_required_to_save: Some(IggyByteSize::from(FLUSH_SIZE_BYTES)),
        // Left at the default, so only its provenance flag can tell a
        // surviving key from a re-derived one. Turning it on would reserve
        // the whole segment up front, which changes the shape of the active
        // segment the byte comparison certifies.
        preallocate_segments: Some(false),
        ..TopicCreateOptions::default()
    }
}

/// Options of the topic created after the checkpoint. Different values from
/// [`data_topic_options`] where a key has a usable one, so a record attributed
/// to the wrong topic cannot pass, and a different unsent key
/// (`durability`) for the provenance check.
fn wal_tail_topic_options() -> TopicCreateOptions {
    TopicCreateOptions {
        partitions_count: Some(PARTITIONS_COUNT),
        compression_algorithm: Some(CompressionAlgorithm::Gzip),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::new_from_secs(
            WAL_TAIL_MESSAGE_EXPIRY_SECS,
        ))),
        max_topic_size: Some(MaxTopicSize::Custom(IggyByteSize::from(
            WAL_TAIL_MAX_TOPIC_SIZE_BYTES,
        ))),
        segment_size: Some(IggyByteSize::from(2 * SEGMENT_SIZE_BYTES)),
        messages_required_to_save: Some(1),
        size_of_messages_required_to_save: Some(IggyByteSize::from(2 * FLUSH_SIZE_BYTES)),
        preallocate_segments: Some(false),
        ..TopicCreateOptions::default()
    }
}

/// Options of the second topic in the snapshot, the only one there that sends
/// `compression_algorithm`. It is stored topic metadata only (the server
/// compresses nothing), so Gzip is just a non-default value that must
/// round-trip.
fn compression_topic_options() -> TopicCreateOptions {
    TopicCreateOptions {
        partitions_count: Some(PARTITIONS_COUNT),
        compression_algorithm: Some(CompressionAlgorithm::Gzip),
        messages_required_to_save: Some(1),
        ..TopicCreateOptions::default()
    }
}

/// Deterministic message for `offset`: an explicit id, typed user headers and
/// the [`payload_for`] payload, so a readback can name exactly which message
/// diverged.
fn seeded_message(offset: u64) -> IggyMessage {
    IggyMessage::builder()
        .id(message_id_for(offset))
        .payload(payload_for(offset))
        .user_headers(user_headers_for(offset))
        .build()
        .unwrap()
}

/// Both 64-bit halves non-zero and unequal, so a swapped, truncated or zeroed
/// half cannot pass. The builder's default id is 0.
fn message_id_for(offset: u64) -> u128 {
    ((u128::from(offset) + 1) << 64) | u128::from(u64::MAX - offset)
}

/// One value of each of four kinds. Fixed width, so every message costs the
/// same header bytes and the segment math in [`MESSAGES_PER_SEGMENT`] holds.
#[expect(
    clippy::cast_precision_loss,
    reason = "the ratio header only needs one fixed value per offset, and the cast rounds the same way on every run"
)]
fn user_headers_for(offset: u64) -> BTreeMap<HeaderKey, HeaderValue> {
    BTreeMap::from([
        (
            HeaderKey::try_from("offset").unwrap(),
            HeaderValue::from(offset),
        ),
        (
            HeaderKey::try_from("origin").unwrap(),
            HeaderValue::try_from(format!("compat-{offset:06}")).unwrap(),
        ),
        (
            HeaderKey::try_from("even").unwrap(),
            HeaderValue::from(offset.is_multiple_of(2)),
        ),
        (
            HeaderKey::try_from("ratio").unwrap(),
            HeaderValue::from(1.0 / (offset as f64 + 1.0)),
        ),
    ])
}

/// Prefixed with its own offset, then padded to a length that varies with
/// the position inside the batch, so a decoder that reused one message's
/// `payload_length` for the next cannot pass. The pattern repeats every
/// [`SEND_BATCH`], so every batch costs the same on disk.
fn payload_for(offset: u64) -> Bytes {
    let mut bytes = format!("compat-message-{offset:06}").into_bytes();
    bytes.resize(
        PAYLOAD_SIZE + (offset % SEND_BATCH) as usize * PAYLOAD_STEP,
        b'.',
    );
    Bytes::from(bytes)
}

/// Alternating bits at every level. All-true (the harness default) reads back
/// identical under any field permutation, and a level left `None` cannot tell
/// a dropped map from one never seeded.
fn seeded_permissions(stream_id: u32, topic_id: u32) -> Permissions {
    Permissions {
        global: GlobalPermissions {
            manage_servers: false,
            read_servers: true,
            manage_users: false,
            read_users: true,
            manage_streams: false,
            read_streams: true,
            manage_topics: false,
            read_topics: true,
            poll_messages: false,
            send_messages: true,
        },
        streams: Some(BTreeMap::from([(
            stream_id as usize,
            StreamPermissions {
                manage_stream: true,
                read_stream: false,
                manage_topics: true,
                read_topics: false,
                poll_messages: true,
                send_messages: false,
                topics: Some(BTreeMap::from([(
                    topic_id as usize,
                    TopicPermissions {
                        manage_topic: false,
                        read_topic: true,
                        poll_messages: false,
                        send_messages: true,
                    },
                )])),
            },
        )])),
    }
}

async fn create_token(client: &IggyClient, name: &str, expiry_secs: u64) -> SeededToken {
    let raw = client
        .create_personal_access_token(
            name,
            PersonalAccessTokenExpiry::ExpireDuration(IggyDuration::new_from_secs(expiry_secs)),
        )
        .await
        .unwrap()
        .token;
    let expiry_at = client
        .get_personal_access_tokens()
        .await
        .unwrap()
        .into_iter()
        .find(|token| token.name == name)
        .and_then(|token| token.expiry_at)
        .unwrap_or_else(|| panic!("the baseline lists {name} with its expiry"));
    SeededToken { raw, expiry_at }
}

/// Stream id to name, the identity the metadata plane must recover.
async fn stream_catalog(client: &(impl StreamClient + Sync)) -> BTreeMap<u32, String> {
    client
        .get_streams()
        .await
        .unwrap()
        .into_iter()
        .map(|stream| (stream.id, stream.name))
        .collect()
}

/// `count` messages from `offset` in [`SEEDED_PARTITION`], without committing
/// an offset: that would add a retention barrier and a stored record of its
/// own.
async fn poll_window(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    consumer: &Consumer,
    offset: u64,
    count: u32,
) -> Vec<IggyMessage> {
    let polled = client
        .poll_messages(
            stream,
            topic,
            SEEDED_PARTITION,
            consumer,
            &PollingStrategy::offset(offset),
            PollOptions {
                count,
                ..PollOptions::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("poll {count} message(s) from offset {offset}: {error}"));
    assert_eq!(
        polled.partition_id, SEEDED_PARTITION,
        "the poll must be served from the seeded partition"
    );
    polled.messages
}

/// The baseline's own readback of what it was asked to store. Verified before
/// the swap, so the captured messages are a trustworthy oracle for the
/// field-by-field comparison after it.
fn assert_seeded_messages(what: &str, messages: &[IggyMessage], first_offset: u64, count: usize) {
    assert_eq!(
        messages.len(),
        count,
        "{what}: the baseline must serve every seeded message from offset {first_offset}"
    );
    for (index, message) in messages.iter().enumerate() {
        let offset = first_offset + index as u64;
        assert_eq!(message.header.offset, offset, "{what}: offset");
        assert_eq!(
            message.header.id,
            message_id_for(offset),
            "{what}: id of the message at offset {offset}"
        );
        assert_eq!(
            message.user_headers_map().unwrap(),
            Some(user_headers_for(offset)),
            "{what}: user headers of the message at offset {offset}"
        );
        assert!(
            message.payload == payload_for(offset),
            "{what}: the payload of the message at offset {offset} ({} bytes) is not the seeded one",
            message.payload.len()
        );
    }
}

/// Every stored field. The header carries the id, both timestamps, the
/// checksum and the lengths, and a payload comparison alone would pass a
/// misread of any of them.
fn assert_messages_identical(what: &str, baseline: &[IggyMessage], current: &[IggyMessage]) {
    assert_eq!(
        baseline.len(),
        current.len(),
        "{what}: message count after the swap"
    );
    for (before, after) in baseline.iter().zip(current) {
        let offset = before.header.offset;
        assert_eq!(
            after.header, before.header,
            "{what}: header of the message at offset {offset} (post-swap left, baseline right)"
        );
        assert_eq!(
            after.user_headers, before.user_headers,
            "{what}: user headers of the message at offset {offset} (post-swap left, baseline \
             right)"
        );
        assert!(
            after.payload == before.payload,
            "{what}: the payload of the message at offset {offset} differs after the swap ({} vs \
             {} bytes)",
            after.payload.len(),
            before.payload.len()
        );
    }
}

/// Per-key option degradation is silent, so every seeded value is re-read,
/// and with it the provenance flag: admission refills a key it cannot read
/// from the built-in default and marks it derived, which the value check
/// alone cannot catch for a key seeded at its default (`preallocate_segments`
/// has no usable non-default value here). The unsent key must come back
/// derived, or provenance stopped round-tripping and the explicit checks
/// prove nothing.
async fn assert_topic_recovered(
    client: &IggyClient,
    stream: &Identifier,
    name: &str,
    seed: &TopicCreateOptions,
) {
    let topic = client
        .get_topic(stream, &Identifier::named(name).unwrap())
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("the topic {name} must survive the swap"));

    // Masked to the keys the seed sent: `from_resource_options` fills the
    // rest from the derived defaults, which the seed leaves `None`.
    let recovered = TopicCreateOptions::from_resource_options(&topic.options);
    let recovered = TopicCreateOptions {
        partitions_count: seed.partitions_count.map(|_| topic.partitions_count),
        compression_algorithm: seed
            .compression_algorithm
            .map(|_| topic.resolved_options().compression_algorithm),
        message_expiry: seed
            .message_expiry
            .map(|_| topic.resolved_options().message_expiry),
        max_topic_size: seed
            .max_topic_size
            .map(|_| topic.resolved_options().max_topic_size),
        segment_size: seed.segment_size.and(recovered.segment_size),
        durability: recovered.durability,
        consumer_offset_durability: recovered.consumer_offset_durability,
        partition_resize_policy: seed
            .partition_resize_policy
            .and(recovered.partition_resize_policy),
        messages_required_to_save: seed
            .messages_required_to_save
            .and(recovered.messages_required_to_save),
        size_of_messages_required_to_save: seed
            .size_of_messages_required_to_save
            .and(recovered.size_of_messages_required_to_save),
        preallocate_segments: seed
            .preallocate_segments
            .and(recovered.preallocate_segments),
        replication_factor: seed.replication_factor.and(recovered.replication_factor),
        segment_max_age: seed.segment_max_age.and(recovered.segment_max_age),
        tiered_storage: seed.tiered_storage.and(recovered.tiered_storage),
        local_retention_age: seed.local_retention_age.and(recovered.local_retention_age),
        local_retention_size: seed
            .local_retention_size
            .and(recovered.local_retention_size),
        topic_type: seed.topic_type.and(recovered.topic_type),
        geo_mode: seed.geo_mode.and(recovered.geo_mode),
        // No default is derived for them, so they read back as sent.
        geo_durations: recovered.geo_durations,
        read_cache: recovered.read_cache,
        raw: BTreeMap::new(),
    };
    assert_eq!(
        &recovered,
        &TopicCreateOptions {
            durability: Durability::Replicated,
            consumer_offset_durability: Durability::Replicated,
            ..seed.clone()
        },
        "{name}: every seeded value must read back as the baseline stored it (recovered left, \
         seed right); a lost key silently reverts to the shard-wide default with no log line"
    );

    for (key, sent) in [
        (
            topic_option_keys::COMPRESSION_ALGORITHM,
            seed.compression_algorithm.is_some(),
        ),
        (
            topic_option_keys::MESSAGE_EXPIRY,
            seed.message_expiry.is_some(),
        ),
        (
            topic_option_keys::MAX_TOPIC_SIZE,
            seed.max_topic_size.is_some(),
        ),
        (topic_option_keys::SEGMENT_SIZE, seed.segment_size.is_some()),
        (
            topic_option_keys::MESSAGES_REQUIRED_TO_SAVE,
            seed.messages_required_to_save.is_some(),
        ),
        (
            topic_option_keys::SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
            seed.size_of_messages_required_to_save.is_some(),
        ),
        (
            topic_option_keys::PREALLOCATE_SEGMENTS,
            seed.preallocate_segments.is_some(),
        ),
    ] {
        let option = topic
            .options
            .get(&HeaderKey::from_str(key).unwrap())
            .unwrap_or_else(|| panic!("{name}: {key} is GONE from the topic's options"));
        assert_eq!(
            option.explicit, sent,
            "{name}: {key} provenance. A seeded key that came back DERIVED was dropped and \
             refilled from the built-in default; an unsent key that came back EXPLICIT means \
             provenance no longer distinguishes a surviving option from a re-derived one"
        );
    }
}

/// Listing proves the metadata; the password hash is a separate field, and a
/// user that lists fine but cannot log in is still locked out. The login uses
/// a fresh, unauthenticated connection, so the root session vouches for
/// nothing.
async fn assert_user_recovered(
    harness: &TestHarness,
    client: &IggyClient,
    name: &str,
    permissions: &Permissions,
) {
    let user = client
        .get_user(&Identifier::named(name).unwrap())
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("the user {name} must survive the swap"));
    assert_eq!(user.status, UserStatus::Active, "{name}: status");
    assert_eq!(
        user.permissions.as_ref(),
        Some(permissions),
        "{name}: permissions must survive the swap bit for bit at the global, stream and topic \
         level"
    );
    let by_password = harness.tcp_new_client().await.unwrap();
    by_password
        .login_user(name, USER_PASSWORD)
        .await
        .unwrap_or_else(|error| {
            panic!("{name}: the seeded password must still authenticate after the swap: {error}")
        });
}

/// Same split as [`assert_user_recovered`]: the token hash is not in the
/// listing, so only a login proves it.
async fn assert_token_recovered(
    harness: &TestHarness,
    client: &IggyClient,
    name: &str,
    seeded: &SeededToken,
) {
    let tokens = client.get_personal_access_tokens().await.unwrap();
    let token = tokens
        .iter()
        .find(|token| token.name == name)
        .unwrap_or_else(|| {
            panic!(
                "the personal access token {name} must survive the swap, got {:?}",
                tokens.iter().map(|token| &token.name).collect::<Vec<_>>()
            )
        });
    assert_eq!(token.expiry_at, Some(seeded.expiry_at), "{name}: expiry");
    let by_token = harness.tcp_new_client().await.unwrap();
    by_token
        .login_with_personal_access_token(&seeded.raw)
        .await
        .unwrap_or_else(|error| {
            panic!(
                "{name}: the seeded personal access token must still authenticate after the \
                 swap: {error}"
            )
        });
}

fn partition_dir(data_path: &Path, stream_id: u32, topic_id: u32, partition_id: u32) -> PathBuf {
    data_path.join(format!(
        "streams/{stream_id}/topics/{topic_id}/partitions/{partition_id}"
    ))
}

/// Segment log file names in a partition directory, in offset order (they are
/// zero-padded base offsets, so lexical order is offset order).
fn segment_logs(partition: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(partition).map_or_default(|entries| {
        entries
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| {
                Path::new(name)
                    .extension()
                    .is_some_and(|extension| extension == "log")
            })
            .collect()
    });
    names.sort();
    names
}

fn base_offset_of(segment_log: &str) -> u64 {
    segment_log
        .trim_end_matches(".log")
        .parse()
        .unwrap_or_else(|error| {
            panic!("segment {segment_log} is not named for a base offset: {error}")
        })
}

fn assert_graceful_shutdown(harness: &TestHarness, who: &str) {
    assert!(
        harness.server().stdout_contains(GRACEFUL_SHUTDOWN_MARKER),
        "{who} did not log {GRACEFUL_SHUTDOWN_MARKER:?}. Either the stop escalated to SIGKILL, \
         leaving crash-recovery state that confounds the compatibility verdict, or stdout was \
         not captured at all (IGGY_TEST_VERBOSE makes the harness inherit it, which would also \
         make the marker check vacuous). Server stdout:\n{}",
        harness.server().stdout_plain()
    );
}

/// Byte-compare the segment files across the binary swap.
///
/// Segment batch headers carry no magic and no version, and recovery is
/// allowed to truncate a torn tail, so a misparse can shorten a `.log` while
/// every message a test happens to poll still reads back correctly.
fn assert_segments_identical(
    baseline: &BTreeMap<String, Vec<u8>>,
    current: &BTreeMap<String, Vec<u8>>,
) {
    let mut problems = Vec::new();
    for (rel, baseline_bytes) in baseline {
        match current.get(rel) {
            None => problems.push(format!(
                "`{rel}` was written by the baseline but is GONE after the swap"
            )),
            Some(bytes) if bytes != baseline_bytes => {
                problems.push(disk::describe_mismatch(rel, 0, baseline_bytes, 1, bytes));
            }
            Some(_) => {}
        }
    }
    for rel in current.keys() {
        if !baseline.contains_key(rel) {
            problems.push(format!("`{rel}` appeared only after the swap"));
        }
    }
    assert!(
        problems.is_empty(),
        "the build under test did not preserve the baseline's segment bytes \
         ({} issue(s); node 0 = baseline, node 1 = post-swap):\n{}",
        problems.len(),
        problems.join("\n")
    );
}

/// Poll `probe` until it succeeds, panicking with its last message on timeout.
async fn wait_until(what: &str, mut probe: impl AsyncFnMut() -> Result<(), String>) {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    loop {
        match probe().await {
            Ok(()) => return,
            Err(last) => {
                assert!(
                    Instant::now() < deadline,
                    "timed out after {SETTLE_TIMEOUT:?} waiting for {what}: {last}"
                );
                sleep(POLL_INTERVAL).await;
            }
        }
    }
}

#[test]
fn baseline_configuration_translation_preserves_supported_values_and_removes_retired_keys() {
    let baseline: toml::Value = toml::from_str(
        r#"
[system]
path = "baseline-data"
[system.partition]
path = "custom-partitions"
validate_checksum = false
[system.segment]
archive_expired = false
[partition]
consumer_offset_enforce_fsync = true
prepare_queue_depth = 8
"#,
    )
    .unwrap();
    let current: toml::Value = toml::from_str(include_str!("../../../server/config.toml")).unwrap();
    let translated = replacement_configuration(&baseline, current);
    assert!(translated.get("system").is_none());
    assert_eq!(translated["path"].as_str(), Some("baseline-data"));
    assert!(translated["partition"].get("path").is_none());
    assert_eq!(
        translated["partition"]["prepare_queue_depth"].as_integer(),
        Some(8)
    );
    assert_eq!(
        translated["partition"]["validate_checksum"].as_bool(),
        Some(false)
    );
    assert!(
        translated["partition"]
            .get("consumer_offset_enforce_fsync")
            .is_none()
    );
    assert!(translated.get("segment").is_none());
}
