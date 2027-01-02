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
use crate::segment_cleaner::CleanerMemory;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_common::{GeoMode, TopicCreateOptions, TopicType};
use partitions::LinkHoldCap;
use shard::link_holds::LinkHoldSettings;

/// A committed truncate reaches its partition through the change feed. The
/// partition stays in the work set, with its trim requested on every pass,
/// while its log starts below the watermark.
#[compio::test]
async fn given_committed_truncate_when_reconciling_should_request_the_trim_until_the_log_is_trimmed()
 {
    const WATERMARK: u64 = 10;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "trim-stream");
    seed_topic(&mux, 2, 0, "trim-topic", vec![assignment(0, 1)]);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let trims = || {
        let mut trims = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::TruncatePartition {
                namespace,
                created_revision,
                up_to_offset,
                ..
            }) = frame
            {
                trims.push((namespace, created_revision, up_to_offset));
            }
        }
        trims
    };
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(trims().is_empty(), "an untruncated partition needs no trim");

    let namespace = IggyNamespace::new(0, 0, 0);
    let stm = &shard.plane.metadata().mux_stm;
    let created_revision = stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    stm.update(build_prepare(
        3,
        Operation::TruncatePartition,
        &TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: WATERMARK,
            delete_first_offset: false,
            expected_history: Some(created_revision),
        },
    ))
    .expect("TruncatePartition apply succeeds");

    for _ in 0..2 {
        reconcile_pass(&ctx).await;
        assert_eq!(trims(), [(namespace, created_revision, WATERMARK)]);
        assert!(ctx.pending.borrow().contains(&namespace));
    }
}

/// The watermark names the last deleted offset, so a sealed segment whose
/// only message sits on it starts at the watermark and is still owed.
#[compio::test]
async fn given_a_sealed_one_message_segment_at_the_watermark_when_reconciling_should_request_the_trim_until_it_is_gone()
 {
    // Zero also starts as the watermark of a log that nothing trimmed.
    for watermark in [0, 10] {
        assert_trims_a_one_message_segment(watermark).await;
    }
}

async fn assert_trims_a_one_message_segment(watermark: u64) {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "trim-stream");
    seed_topic(&mux, 2, 0, "trim-topic", vec![assignment(0, 1)]);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let trims = || {
        let mut trims = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::TruncatePartition {
                namespace,
                created_revision,
                up_to_offset,
                ..
            }) = frame
            {
                trims.push((namespace, created_revision, up_to_offset));
            }
        }
        trims
    };
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    {
        let partitions = shard.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        let first = &mut partition.log.segments_mut()[0];
        first.start_offset = watermark;
        first.end_offset = watermark;
        first.sealed = true;
        let max_size = first.max_size;
        partition.log.add_persisted_segment(
            Segment::new(watermark + 1, max_size),
            SegmentStorage::default(),
            None,
            None,
        );
    }
    let stm = &shard.plane.metadata().mux_stm;
    let created_revision = stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    stm.update(build_prepare(
        3,
        Operation::TruncatePartition,
        &TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: watermark,
            delete_first_offset: false,
            expected_history: Some(created_revision),
        },
    ))
    .expect("TruncatePartition apply succeeds");

    for _ in 0..2 {
        reconcile_pass(&ctx).await;
        assert_eq!(trims(), [(namespace, created_revision, watermark)]);
        assert!(ctx.pending.borrow().contains(&namespace));
    }

    // What the trim leaves: the log starts right after the watermark.
    shard
        .plane
        .partitions()
        .get_mut_by_ns(&namespace)
        .unwrap()
        .log
        .retire_front()
        .expect("the sealed segment is retired");
    reconcile_pass(&ctx).await;
    assert_eq!(
        trims(),
        Vec::new(),
        "a log that starts above the watermark is trimmed"
    );
    assert!(!ctx.pending.borrow().contains(&namespace));
}

/// A primary that removed the front of a `geo_link` partition before link
/// trims existed holds nothing at or below the watermark, yet its backups
/// remove what they hold of that front only once its log commits a trim. So
/// the partition stays in the work set, with its trim requested on every
/// pass, while the committed trim trails the removed front.
#[compio::test]
async fn given_a_geo_link_partition_without_its_front_when_no_link_trim_committed_should_request_the_trim()
 {
    const WATERMARK: u64 = 10;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "linked-stream");
    let options = TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        ..TopicCreateOptions::default()
    };
    mux.update(build_prepare(
        2,
        Operation::CreateTopicWithAssignments,
        &CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("linked-topic").unwrap(),
                options: options.to_wire().unwrap(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![assignment(0, 1)],
            initial_segments_count: 1,
        },
    ))
    .expect("CreateTopicWithAssignments apply succeeds");
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    shard.set_link_hold_settings(LinkHoldSettings {
        peers: vec!["dc-b".to_owned()],
        cap: LinkHoldCap::default(),
    });
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let trims = || {
        let mut trims = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::TruncatePartition {
                up_to_offset,
                ..
            }) = frame
            {
                trims.push(up_to_offset);
            }
        }
        trims
    };
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    {
        let partitions = shard.plane.partitions();
        let first = &mut partitions
            .get_mut_by_ns(&namespace)
            .unwrap()
            .log
            .segments_mut()[0];
        first.start_offset = WATERMARK + 1;
        first.end_offset = WATERMARK + 1;
    }
    let stm = &shard.plane.metadata().mux_stm;
    let created_revision = stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    stm.update(build_prepare(
        3,
        Operation::TruncatePartition,
        &TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: WATERMARK,
            delete_first_offset: false,
            expected_history: Some(created_revision),
        },
    ))
    .expect("TruncatePartition apply succeeds");

    for _ in 0..2 {
        reconcile_pass(&ctx).await;
        assert_eq!(
            trims(),
            [WATERMARK],
            "the primary commits the trim that lets its backups remove the front"
        );
        assert!(ctx.pending.borrow().contains(&namespace));
    }
}

/// A tiered topic gets no per-replica expiry. Its retention is a pass on
/// the partition primary, which needs the watermark already committed to
/// tell a new decision from the one it made on the last tick.
#[compio::test]
async fn given_a_tiered_topic_when_the_cleaner_passes_should_stage_retention_with_the_committed_watermark()
 {
    const WATERMARK: u64 = 10;
    const EXPIRY_MICROS: u64 = 60_000_000;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retained-stream");
    seed_topic(&mux, 2, 0, "retained-topic", vec![assignment(0, 1)]);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    assert!(shard.plane.partitions().contains(&namespace));
    let stm = &shard.plane.metadata().mux_stm;
    let update_options = |op, options: &[(OptionKey, HeaderValue)]| {
        let explicit: ResourceOptions = options
            .iter()
            .map(|(key, value)| (HeaderKey::from(*key), OptionValue::explicit(value.clone())))
            .collect();
        let update = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
                .expect("options fit the wire"),
            derived_options: WireOptions::empty(),
        };
        stm.update(build_prepare(op, Operation::UpdateTopicResolved, &update))
            .expect("UpdateTopic apply succeeds");
    };
    // The retention passes the cleaner staged, and how many per-replica
    // expiry passes went with them.
    let staged = || {
        crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());
        let mut retention = Vec::new();
        let mut expiry_passes = 0;
        while let Ok(frame) = lanes.main.try_recv() {
            match frame {
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::RetainPartition {
                    namespace,
                    created_revision,
                    message_expiry,
                    max_bytes,
                    committed_up_to,
                    ..
                }) => {
                    assert_eq!(
                        Some(created_revision),
                        shard
                            .plane
                            .metadata()
                            .mux_stm
                            .streams()
                            .created_revision_for_namespace(namespace),
                        "the pass names the incarnation its policy was read for"
                    );
                    retention.push((namespace, message_expiry, max_bytes, committed_up_to));
                }
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::CleanPartition { .. }) => {
                    expiry_passes += 1;
                }
                shard::ShardFrame::Consensus { .. }
                | shard::ShardFrame::Replica { .. }
                | shard::ShardFrame::Lifecycle(_)
                | _ => {}
            }
        }
        (retention, expiry_passes)
    };
    let tiered = (OptionKey::TieredStorage, HeaderValue::from(true));

    update_options(3, std::slice::from_ref(&tiered));
    assert_eq!(
        staged(),
        (Vec::new(), 0),
        "a tiered topic without a retention policy stages no retention"
    );
    // Uploads do not depend on a retention policy.
    crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());
    let mut upload_passes = Vec::new();
    while let Ok(frame) = lanes.main.try_recv() {
        if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::UploadSegments {
            namespace,
            created_revision,
            timed: true,
            committed_up_to: None,
        }) = frame
        {
            assert_eq!(
                Some(created_revision),
                shard
                    .plane
                    .metadata()
                    .mux_stm
                    .streams()
                    .created_revision_for_namespace(namespace),
                "the pass names the incarnation its watermark was read for"
            );
            upload_passes.push(namespace);
        }
    }
    assert_eq!(upload_passes, [namespace]);

    update_options(
        4,
        &[
            tiered,
            (OptionKey::MessageExpiry, HeaderValue::from(EXPIRY_MICROS)),
        ],
    );
    let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(EXPIRY_MICROS));
    assert_eq!(staged(), (vec![(namespace, expiry, None, None)], 0));

    let created_revision = stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    stm.update(build_prepare(
        5,
        Operation::TruncatePartition,
        &TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: WATERMARK,
            delete_first_offset: false,
            expected_history: Some(created_revision),
        },
    ))
    .expect("TruncatePartition apply succeeds");
    assert_eq!(
        staged(),
        (vec![(namespace, expiry, None, Some(WATERMARK))], 0)
    );
    // The upload pass carries the watermark too: a primary holds back
    // its uploads until it covers the trim point.
    crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());
    let mut upload_watermarks = Vec::new();
    while let Ok(frame) = lanes.main.try_recv() {
        if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::UploadSegments {
            committed_up_to,
            ..
        }) = frame
        {
            upload_watermarks.push(committed_up_to);
        }
    }
    assert_eq!(upload_watermarks, [Some(WATERMARK)]);

    // A size cap alone is a retention policy too.
    update_options(
        6,
        &[
            (OptionKey::TieredStorage, HeaderValue::from(true)),
            (OptionKey::MessageExpiry, HeaderValue::from(0u64)),
            (OptionKey::MaxTopicSize, HeaderValue::from(u64::MAX / 2)),
        ],
    );
    let (retention, expiry_passes) = staged();
    assert_eq!(expiry_passes, 0);
    assert!(matches!(
        retention[..],
        [(staged_namespace, IggyExpiry::NeverExpire, Some(_), Some(WATERMARK))]
            if staged_namespace == namespace
    ));
}

/// Nothing else asks a partition that places its batches to delete the
/// objects its long-term log stopped listing. The pass carries no
/// truncation watermark, which does not bound those deletes.
#[compio::test]
async fn given_a_topic_that_places_its_batches_when_the_cleaner_passes_should_stage_a_delete_pass()
{
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "placing-stream");
    seed_topic(&mux, 2, 0, "placing-topic", vec![assignment(0, 1)]);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    let deletes = || {
        crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());
        let mut deletes = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::DeleteObjects {
                namespace,
                created_revision,
                committed_up_to,
                ..
            }) = frame
            {
                deletes.push((namespace, created_revision, committed_up_to));
            }
        }
        deletes
    };
    assert_eq!(deletes(), []);
    let partition = shard
        .plane
        .partitions()
        .get_mut_by_ns(&namespace)
        .expect("the reconciler materialized the partition");
    let created_revision = partition.created_revision();
    partition.set_runtime_options(iggy_common::TopicRuntimeOptions {
        places_batches: true,
        ..Default::default()
    });

    assert_eq!(deletes(), [(namespace, created_revision, None)]);
}

/// A topic without retention removes nothing, so its partitions take no
/// frame on the bounded shard inbox. Only a voter whose start an earlier
/// policy moved past the floor reports it.
#[compio::test]
async fn given_a_topic_without_retention_when_the_cleaner_passes_should_stage_nothing_for_an_untrimmed_partition()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "unretained-stream");
    seed_topic(&mux, 2, 0, "unretained-topic", vec![assignment(0, 1)]);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(
        shard
            .plane
            .partitions()
            .get_by_ns(&IggyNamespace::new(0, 0, 0))
            .is_some()
    );
    while lanes.main.try_recv().is_ok() {}

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());

    let mut frames = 0;
    while lanes.main.try_recv().is_ok() {
        frames += 1;
    }
    assert_eq!(frames, 0);
}

/// The retention starts of a pass share shard 0's bounded inbox. A pass
/// starts at the partition whose report the inbox refused first in the last
/// pass, so the partitions early in the slot order cannot starve the rest.
#[compio::test]
async fn given_a_full_shard_inbox_when_the_cleaner_passes_again_should_report_first_the_partition_it_refused()
 {
    const INBOX: usize = 2;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "unretained-stream");
    seed_topic(&mux, 2, 0, "unretained-topic", assignments(0..=INBOX, 1));
    let mut shard = reconciled_shard(&config, mux).await;
    let inbox = shrink_inbox(&mut shard, INBOX);
    let namespaces: Vec<IggyNamespace> = (0..=INBOX)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    for (&namespace, op) in namespaces.iter().zip(3..) {
        seed_retracted_start(&shard, namespace, op);
    }
    let mut memory = CleanerMemory::default();

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut memory);
    let first = drain(&inbox);
    assert_eq!(first.len(), INBOX);
    let refused = *namespaces
        .iter()
        .find(|namespace| !first.contains(&Staged::Report(**namespace)))
        .unwrap();

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut memory);
    let second = drain(&inbox);

    assert_eq!(second.first(), Some(&Staged::Report(refused)));
    assert_eq!(second.len(), INBOX);
}

/// On shard 0 the retention passes share the inbox with the retention
/// starts. A pass that the inbox refused goes first on the next cleaner pass,
/// so the reports of the partitions before it cannot keep its retention from
/// ever running.
#[compio::test]
async fn given_reports_that_fill_the_shard_inbox_when_the_cleaner_passes_again_should_stage_the_refused_retention_first()
 {
    const INBOX: usize = 2;
    const EXPIRY_MICROS: u64 = 60_000_000;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "cleaner-stream");
    seed_topic(&mux, 2, 0, "unretained-topic", assignments(0..INBOX, 1));
    seed_topic(&mux, 3, 0, "retained-topic", assignments(0..1, INBOX + 1));
    let explicit = ResourceOptions::from([(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(HeaderValue::from(EXPIRY_MICROS)),
    )]);
    let expiry = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(1),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
            .expect("options fit the wire"),
        derived_options: WireOptions::empty(),
    };
    mux.update(build_prepare(4, Operation::UpdateTopicResolved, &expiry))
        .expect("UpdateTopic apply succeeds");
    let mut shard = reconciled_shard(&config, mux).await;
    let inbox = shrink_inbox(&mut shard, INBOX);
    for (partition_id, op) in (0..INBOX).zip(5..) {
        seed_retracted_start(&shard, IggyNamespace::new(0, 0, partition_id), op);
    }
    let retained = IggyNamespace::new(0, 1, 0);
    let mut memory = CleanerMemory::default();

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut memory);
    let first = drain(&inbox);
    assert_eq!(first.len(), INBOX);
    assert!(
        !first.contains(&Staged::Clean(retained)),
        "the reports filled the inbox before the retention pass: {first:?}"
    );

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut memory);
    let second = drain(&inbox);

    assert_eq!(second.first(), Some(&Staged::Clean(retained)));
}

/// The long-term retention of a partition that places its batches is the
/// expiry of its topic, as the retention of a shadow partition of a retired
/// origin is. A long-term pass that the inbox refused goes first on the next
/// cleaner pass, so the reports of the partitions before it cannot keep the
/// topic from ever expiring.
#[compio::test]
async fn given_reports_that_fill_the_shard_inbox_when_the_cleaner_passes_again_should_stage_the_refused_long_term_retention_first()
 {
    const INBOX: usize = 2;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "cleaner-stream");
    seed_topic(&mux, 2, 0, "unretained-topic", assignments(0..INBOX, 1));
    seed_topic(&mux, 3, 0, "placing-topic", assignments(0..1, INBOX + 1));
    let mut shard = reconciled_shard(&config, mux).await;
    let inbox = shrink_inbox(&mut shard, INBOX);
    for (partition_id, op) in (0..INBOX).zip(4..) {
        seed_retracted_start(&shard, IggyNamespace::new(0, 0, partition_id), op);
    }
    let placing = IggyNamespace::new(0, 1, 0);
    shard
        .plane
        .partitions()
        .get_mut_by_ns(&placing)
        .expect("the reconciler materialized the partition")
        .set_runtime_options(iggy_common::TopicRuntimeOptions {
            places_batches: true,
            ..Default::default()
        });
    let mut memory = CleanerMemory::default();

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut memory);
    let first = drain(&inbox);
    assert_eq!(first.len(), INBOX);
    assert!(
        !first.contains(&Staged::RetainLongTerm(placing)),
        "the reports filled the inbox before the long-term pass: {first:?}"
    );

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut memory);
    let second = drain(&inbox);

    assert!(
        second.contains(&Staged::RetainLongTerm(placing)),
        "the refused long-term pass goes before the reports: {second:?}"
    );
    assert!(
        !second
            .iter()
            .any(|staged| matches!(staged, Staged::Report(_))),
        "{second:?}"
    );
}

/// The timed upload pass is what retries an upload the store refused, and
/// it goes after the reports of a pass. A pass after the inbox refused an
/// upload pass stages its upload passes before its reports, so the reports
/// cannot take the last slot before every retry of a quiet tiered topic.
#[compio::test]
async fn given_reports_that_fill_the_shard_inbox_when_the_cleaner_passes_again_should_stage_the_refused_upload_before_the_reports()
 {
    const REPORTS: usize = 2;
    // The manifest and object delete passes of the tiered partition and the
    // reports fill the inbox before its upload pass.
    const INBOX: usize = REPORTS + 2;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "cleaner-stream");
    seed_topic(&mux, 2, 0, "tiered-topic", assignments(0..1, 1));
    seed_topic(&mux, 3, 0, "unretained-topic", assignments(0..REPORTS, 2));
    let tiered = ResourceOptions::from([(
        HeaderKey::from(OptionKey::TieredStorage),
        OptionValue::explicit(HeaderValue::from(true)),
    )]);
    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&tiered, OptionsProvenance::All)
            .expect("options fit the wire"),
        derived_options: WireOptions::empty(),
    };
    mux.update(build_prepare(4, Operation::UpdateTopicResolved, &update))
        .expect("UpdateTopic apply succeeds");
    let mut shard = reconciled_shard(&config, mux).await;
    let inbox = shrink_inbox(&mut shard, INBOX);
    for (partition_id, op) in (0..REPORTS).zip(5..) {
        seed_retracted_start(&shard, IggyNamespace::new(0, 1, partition_id), op);
    }
    let uploaded = IggyNamespace::new(0, 0, 0);
    let mut memory = CleanerMemory::default();

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut memory);
    let first = drain(&inbox);
    assert_eq!(first.len(), REPORTS);
    assert!(
        !first.contains(&Staged::Upload(uploaded)),
        "the reports filled the inbox before the upload pass: {first:?}"
    );

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut memory);
    let second = drain(&inbox);

    let upload = second
        .iter()
        .position(|staged| *staged == Staged::Upload(uploaded))
        .unwrap_or_else(|| panic!("the upload pass is staged again: {second:?}"));
    assert!(
        second[..upload]
            .iter()
            .all(|staged| !matches!(staged, Staged::Report(_))),
        "{second:?}"
    );
}

/// After shard 0's inbox refused a retention start, the rest of the pass
/// reports nothing: the inbox would refuse each of those starts as well. The
/// next pass starts at the refused one.
#[compio::test]
async fn given_a_refused_report_when_the_cleaner_passes_should_report_no_other_partition_in_that_pass()
 {
    const PARTITIONS: usize = 4;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "unretained-stream");
    seed_topic(
        &mux,
        2,
        0,
        "unretained-topic",
        assignments(0..PARTITIONS, 1),
    );
    let mut shard = reconciled_shard(&config, mux).await;
    let inbox = shrink_inbox(&mut shard, 1);
    for (partition_id, op) in (0..PARTITIONS).zip(3..) {
        seed_retracted_start(&shard, IggyNamespace::new(0, 0, partition_id), op);
    }
    let dropped = || {
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::CONSENSUS,
            shard::metrics::frame_drop_reason::FULL,
        )
    };
    let before = dropped();

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());

    assert_eq!(drain(&inbox).len(), 1);
    assert_eq!(dropped() - before, 1);
}

/// What a cleaner pass put in a shard inbox, in order.
#[derive(Debug, PartialEq, Eq)]
enum Staged {
    Report(IggyNamespace),
    Clean(IggyNamespace),
    RetainLongTerm(IggyNamespace),
    Upload(IggyNamespace),
}

/// The assignments of partitions `partition_ids` of a topic, whose consensus
/// groups are numbered from `first_group` on.
fn assignments(
    partition_ids: impl IntoIterator<Item = usize>,
    first_group: usize,
) -> Vec<CreatedPartitionAssignment> {
    partition_ids
        .into_iter()
        .zip(first_group..)
        .map(|(partition_id, group)| {
            assignment(
                u32::try_from(partition_id).unwrap(),
                u64::try_from(group).unwrap(),
            )
        })
        .collect()
}

/// Shard 0 with the partitions of `mux` built.
async fn reconciled_shard(config: &ServerConfig, mux: TestMux) -> Rc<TestShard> {
    let (shard, _lanes) = build_test_shard_with_inbox(0, config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config.clone()));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    drop(ctx);
    shard
}

/// Give `shard` an inbox of `slots` frames, which the returned receiver drains.
fn shrink_inbox(shard: &mut Rc<TestShard>, slots: usize) -> shard::Receiver<shard::ShardFrame> {
    let (inbox_tx, inbox, _reply_inbox) = shard::shard_channel(0, slots, slots);
    Rc::get_mut(shard)
        .expect("the test holds the only handle to the shard")
        .attach_senders(vec![inbox_tx]);
    inbox
}

/// Commit, at metadata op `op`, a retention start of the voter of
/// `namespace` on `shard` that it no longer holds, so that it retracts the
/// start on each pass.
fn seed_retracted_start(shard: &TestShard, namespace: IggyNamespace, op: u64) {
    let (incarnation, configuration_epoch, node) = shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            let consensus = partition.consensus();
            (
                partition.created_revision(),
                consensus.configuration_epoch(),
                consensus.node_id(),
            )
        })
        .expect("the reconcile pass built the partition");
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .seed_cluster_report(
            ReportClusterTransitionRequest::RetentionStart {
                namespace: namespace.inner(),
                incarnation,
                configuration_epoch,
                node,
                start_offset: 20,
                metadata_op: 0,
            },
            op,
        );
}

/// What a cleaner pass put in `inbox`, in order.
fn drain(inbox: &shard::Receiver<shard::ShardFrame>) -> Vec<Staged> {
    let mut staged = Vec::new();
    while let Ok(frame) = inbox.try_recv() {
        match frame {
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::MetadataSubmit(
                shard::MetadataSubmit::ReportClusterTransition(
                    ReportClusterTransitionRequest::RetentionStart { namespace, .. },
                ),
            )) => staged.push(Staged::Report(IggyNamespace::from_raw(namespace))),
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::CleanPartition {
                namespace,
                ..
            }) => staged.push(Staged::Clean(namespace)),
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::RetainLongTerm {
                namespace,
                ..
            }) => staged.push(Staged::RetainLongTerm(namespace)),
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::UploadSegments {
                namespace,
                ..
            }) => staged.push(Staged::Upload(namespace)),
            shard::ShardFrame::Consensus { .. }
            | shard::ShardFrame::Replica { .. }
            | shard::ShardFrame::Lifecycle(_)
            | _ => {}
        }
    }
    staged
}

/// The segments of a partition that places its batches hold where the
/// messages are, so the per-replica expiry of those is not its retention:
/// the cleaner stages the pass over its long-term segments in its place,
/// with a byte budget of at least one such segment. Any other partition
/// keeps the per-replica pass and the budget of its own segments.
#[compio::test]
async fn given_a_retention_policy_when_the_cleaner_passes_should_stage_long_term_retention_only_for_a_topic_that_places_its_batches()
 {
    const EXPIRY_MICROS: u64 = 60_000_000;
    // The smallest cap a topic takes is one of its segments. Shared
    // between this many partitions it is below a long-term segment.
    const TOPIC_BYTES: u64 = iggy_common::DEFAULT_SEGMENT_SIZE;
    const PARTITIONS: u32 = 32;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "placing-stream");
    let assignments = (0..PARTITIONS)
        .map(|partition| assignment(partition, u64::from(partition) + 1))
        .collect();
    seed_topic(&mux, 2, 0, "placing-topic", assignments);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 1024);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    let explicit: ResourceOptions = [
        (OptionKey::MessageExpiry, HeaderValue::from(EXPIRY_MICROS)),
        (OptionKey::MaxTopicSize, HeaderValue::from(TOPIC_BYTES)),
    ]
    .into_iter()
    .map(|(key, value)| (HeaderKey::from(key), OptionValue::explicit(value)))
    .collect();
    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
            .expect("options fit the wire"),
        derived_options: WireOptions::empty(),
    };
    shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(3, Operation::UpdateTopicResolved, &update))
        .expect("UpdateTopic apply succeeds");
    // The long-term retention passes the cleaner staged, and the byte
    // budgets of the per-replica expiry passes that went with them.
    let staged = || {
        crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());
        let mut long_term = Vec::new();
        let mut expiry_budgets = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            match frame {
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::RetainLongTerm {
                    namespace,
                    created_revision,
                    message_expiry,
                    max_bytes,
                    ..
                }) => long_term.push((namespace, created_revision, message_expiry, max_bytes)),
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::CleanPartition {
                    max_bytes,
                    ..
                }) => expiry_budgets.push(max_bytes),
                shard::ShardFrame::Consensus { .. }
                | shard::ShardFrame::Replica { .. }
                | shard::ShardFrame::Lifecycle(_)
                | _ => {}
            }
        }
        (long_term, expiry_budgets)
    };
    let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(EXPIRY_MICROS));
    let long_term_segment = partitions::LONG_TERM_SEGMENT_BYTES as u64;

    let (long_term, expiry_budgets) = staged();
    assert_eq!(long_term, []);
    assert_eq!(expiry_budgets.len(), PARTITIONS as usize);
    assert!(
        expiry_budgets
            .iter()
            .all(|budget| budget.is_some_and(|budget| budget >= TOPIC_BYTES)),
        "a partition of whole batches keeps at least one of its own segments: \
         {expiry_budgets:?}"
    );

    let partition = shard
        .plane
        .partitions()
        .get_mut_by_ns(&namespace)
        .expect("the reconciler materialized the partition");
    let created_revision = partition.created_revision();
    partition.set_runtime_options(iggy_common::TopicRuntimeOptions {
        places_batches: true,
        ..Default::default()
    });

    let (long_term, expiry_budgets) = staged();
    assert_eq!(
        long_term,
        [(namespace, created_revision, expiry, Some(long_term_segment))]
    );
    assert_eq!(expiry_budgets.len(), PARTITIONS as usize - 1);
}

/// An evicted segment is read back from the store, so the cleaner stages
/// an eviction only while the node reads remote segments and passes the
/// store identity check.
#[compio::test]
async fn given_a_tiered_topic_when_the_node_cannot_tier_topics_should_stage_no_eviction() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "evicted-stream");
    seed_topic(&mux, 2, 0, "evicted-topic", vec![assignment(0, 1)]);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    assert!(shard.plane.partitions().contains(&namespace));
    let explicit: ResourceOptions = std::iter::once((
        HeaderKey::from(OptionKey::TieredStorage),
        OptionValue::explicit(HeaderValue::from(true)),
    ))
    .collect();
    let enable = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
            .expect("options fit the wire"),
        derived_options: WireOptions::empty(),
    };
    shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(3, Operation::UpdateTopicResolved, &enable))
        .expect("UpdateTopic apply succeeds");
    let evictions = || {
        crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());
        let mut evicted = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::EvictPartition {
                namespace,
                ..
            }) = frame
            {
                evicted.push(namespace);
            }
        }
        evicted
    };
    let frontier = shard.plane.metadata().applied_frontier();

    assert_eq!(evictions(), Vec::<IggyNamespace>::new());
    frontier.set_store_identity_verified(true);
    assert_eq!(evictions(), Vec::<IggyNamespace>::new());
    frontier.set_tiered_storage_ready(true);
    assert_eq!(evictions(), [namespace]);
    frontier.set_store_identity_verified(false);
    assert_eq!(evictions(), Vec::<IggyNamespace>::new());
}

/// The delete pass of a tiered partition waits for a manifest that no
/// longer lists what it removes, so the cleaner stages the manifest pass
/// first. A shard without a publisher drops the pass, so it is staged
/// whether or not the node can tier topics.
#[compio::test]
async fn given_a_tiered_topic_when_the_cleaner_stages_its_passes_should_stage_the_manifest_ahead_of_the_object_deletes()
 {
    #[derive(Debug, PartialEq, Eq)]
    enum Pass {
        Manifest(IggyNamespace, u64),
        Deletes(IggyNamespace, u64),
    }
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "manifest-stream");
    seed_topic(&mux, 2, 0, "manifest-topic", vec![assignment(0, 1)]);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    assert!(shard.plane.partitions().contains(&namespace));
    let passes = || {
        crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());
        let mut passes = Vec::new();
        while let Ok(frame) = lanes.main.try_recv() {
            match frame {
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::PublishManifest {
                    namespace,
                    created_revision,
                    ..
                }) => passes.push(Pass::Manifest(namespace, created_revision)),
                shard::ShardFrame::Lifecycle(shard::LifecycleFrame::DeleteObjects {
                    namespace,
                    created_revision,
                    ..
                }) => passes.push(Pass::Deletes(namespace, created_revision)),
                shard::ShardFrame::Consensus { .. }
                | shard::ShardFrame::Replica { .. }
                | shard::ShardFrame::Lifecycle(_)
                | _ => {}
            }
        }
        passes
    };
    assert_eq!(passes(), [], "a topic that is not tiered has no manifest");

    let explicit: ResourceOptions = std::iter::once((
        HeaderKey::from(OptionKey::TieredStorage),
        OptionValue::explicit(HeaderValue::from(true)),
    ))
    .collect();
    let enable = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
            .expect("options fit the wire"),
        derived_options: WireOptions::empty(),
    };
    shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(3, Operation::UpdateTopicResolved, &enable))
        .expect("UpdateTopic apply succeeds");
    let created_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .expect("the partition has an incarnation");

    let expected = [
        Pass::Manifest(namespace, created_revision),
        Pass::Deletes(namespace, created_revision),
    ];
    assert!(
        !shard
            .plane
            .metadata()
            .applied_frontier()
            .tiered_storage_ready()
    );
    assert_eq!(passes(), expected);
    let frontier = shard.plane.metadata().applied_frontier();
    frontier.set_store_identity_verified(true);
    frontier.set_tiered_storage_ready(true);
    assert_eq!(passes(), expected);
}

/// The mixed-version upgrade hole from IGGY-250, at the router seam this
/// time: a wire-valid consensus frame carrying an operation only a newer
/// release defines must leave an accounted, operator-visible trace instead
/// of a bare warn log, because the frame's group stops making progress
/// until this node is upgraded.
#[compio::test]
async fn given_an_unknown_operation_when_dispatched_should_account_an_upgrade_fence_drop() {
    // Far past every discriminant this build defines.
    const OPERATION_FROM_A_NEWER_RELEASE: u8 = 0xEE;

    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let shard = build_test_shard(0, &config, TestMux::default());

    let mut owned = server_common::iobuf::Owned::<{ server_common::MESSAGE_ALIGN }>::zeroed(
        iggy_binary_protocol::HEADER_SIZE,
    );
    {
        let frame = owned.as_mut_slice();
        let size_offset = std::mem::offset_of!(PrepareHeader, size);
        let frame_size =
            u32::try_from(iggy_binary_protocol::HEADER_SIZE).expect("header size fits in u32");
        frame[size_offset..size_offset + 4].copy_from_slice(&frame_size.to_le_bytes());
        frame[std::mem::offset_of!(PrepareHeader, command)] = Command::Prepare as u8;
        frame[std::mem::offset_of!(PrepareHeader, operation)] = OPERATION_FROM_A_NEWER_RELEASE;
        // A prepare's `checksum` carries the identity checksum, computed
        // over the operation byte among others; stamping it the way a real
        // sender does is what lets the classifier trust that byte.
        let header: &[u8; iggy_binary_protocol::HEADER_SIZE] = frame
            [..iggy_binary_protocol::HEADER_SIZE]
            .try_into()
            .expect("frame spans a full header");
        let identity = iggy_binary_protocol::prepare_identity_checksum_bytes(header);
        frame[..size_of::<u128>()].copy_from_slice(&identity.to_le_bytes());
    }
    let message = Message::<iggy_binary_protocol::GenericHeader>::try_from(owned)
        .expect("an identity-stamped Prepare frame is wire-valid in the generic view");

    let before = shard.metrics().frame_drop_count(
        shard::metrics::frame_drop_variant::CONSENSUS,
        shard::metrics::frame_drop_reason::UNSUPPORTED_OPERATION,
    );
    shard.dispatch(message);
    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::CONSENSUS,
            shard::metrics::frame_drop_reason::UNSUPPORTED_OPERATION,
        ),
        before + 1,
        "an operation from a newer release must be accounted under its own reason, not \
         folded into the generic unparsable drop"
    );
    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::CONSENSUS,
            shard::metrics::frame_drop_reason::UNPARSABLE,
        ),
        0,
        "version skew must not read as header corruption"
    );
}

/// The complement of the upgrade-fence accounting: an operation byte that
/// landed in undefined space by CORRUPTION (the prepare identity no longer
/// matches) must count as `unparsable`, never as version skew -- the two
/// counters send an operator to opposite remedies.
#[compio::test]
async fn given_a_corrupt_operation_byte_when_dispatched_should_account_an_unparsable_drop() {
    const OPERATION_FROM_A_NEWER_RELEASE: u8 = 0xEE;

    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let shard = build_test_shard(0, &config, TestMux::default());

    let mut owned = server_common::iobuf::Owned::<{ server_common::MESSAGE_ALIGN }>::zeroed(
        iggy_binary_protocol::HEADER_SIZE,
    );
    {
        let frame = owned.as_mut_slice();
        let size_offset = std::mem::offset_of!(PrepareHeader, size);
        let frame_size =
            u32::try_from(iggy_binary_protocol::HEADER_SIZE).expect("header size fits in u32");
        frame[size_offset..size_offset + 4].copy_from_slice(&frame_size.to_le_bytes());
        frame[std::mem::offset_of!(PrepareHeader, command)] = Command::Prepare as u8;
        // Identity stamped over operation 0, then the byte flipped in
        // flight: the checksum mismatch is what proves corruption.
        let header: &[u8; iggy_binary_protocol::HEADER_SIZE] = frame
            [..iggy_binary_protocol::HEADER_SIZE]
            .try_into()
            .expect("frame spans a full header");
        let identity = iggy_binary_protocol::prepare_identity_checksum_bytes(header);
        frame[..size_of::<u128>()].copy_from_slice(&identity.to_le_bytes());
        frame[std::mem::offset_of!(PrepareHeader, operation)] = OPERATION_FROM_A_NEWER_RELEASE;
    }
    let message = Message::<iggy_binary_protocol::GenericHeader>::try_from(owned)
        .expect("the frame is wire-valid in the generic view");

    let unparsable_before = shard.metrics().frame_drop_count(
        shard::metrics::frame_drop_variant::CONSENSUS,
        shard::metrics::frame_drop_reason::UNPARSABLE,
    );
    let skew_before = shard.metrics().frame_drop_count(
        shard::metrics::frame_drop_variant::CONSENSUS,
        shard::metrics::frame_drop_reason::UNSUPPORTED_OPERATION,
    );
    shard.dispatch(message);
    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::CONSENSUS,
            shard::metrics::frame_drop_reason::UNPARSABLE,
        ),
        unparsable_before + 1,
        "a corrupt operation byte is header damage and must be accounted as such"
    );
    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::CONSENSUS,
            shard::metrics::frame_drop_reason::UNSUPPORTED_OPERATION,
        ),
        skew_before,
        "corruption must not tell an operator to upgrade the node"
    );
}

#[compio::test]
async fn given_primary_installing_with_empty_log_when_cleaner_runs_should_not_panic() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "clean-stream");
    seed_topic(&mux, 2, 0, "clean-topic", vec![assignment(0, 1)]);
    let explicit: ResourceOptions = std::iter::once((
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(HeaderValue::from(1_000_000u64)),
    ))
    .collect();
    let update = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(&explicit, OptionsProvenance::All)
            .expect("options fit the wire"),
        derived_options: WireOptions::empty(),
    };
    mux.update(build_prepare(3, Operation::UpdateTopicResolved, &update))
        .expect("UpdateTopic apply succeeds");

    let (shard, _lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    let namespace = IggyNamespace::new(0, 0, 0);
    {
        let partitions = shard.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&namespace)
            .expect("partition is mounted");
        partition
            .consensus()
            .set_state_transfer_stage(consensus::StateTransferStage::AwaitingTarget);
        partition
            .consensus()
            .set_state_transfer_stage(consensus::StateTransferStage::Fetching);
        partition
            .consensus()
            .set_state_transfer_stage(consensus::StateTransferStage::Installing);
        while partition.log.retire_front().is_some() {}
        assert!(partition.log.segments().is_empty());
    }

    crate::segment_cleaner::stage_owned_partitions(&shard, &mut CleanerMemory::default());
}
