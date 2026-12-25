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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each \
              step"
)]

use super::*;
use crate::dispatch::test_support::{
    FIRST_BOOT, SpyBus, create_one_partition, create_reader_request, prepare_message, test_shard,
};
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::primitives::page::WirePageOrder;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
use iggy_binary_protocol::requests::streams::{CreateStreamRequest, DeleteStreamRequest};
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::requests::users::{CreateUserRequest, DeleteUserRequest};
use iggy_common::{
    GlobalPermissions, HeaderKey, Identifier, OptionValue, PartitionStats, StreamPermissions,
    TopicPermissions,
};
use metadata::permissioner::Permissioner;
use metadata::stm::consumer_group::CreateConsumerGroupRequest as ReplicatedCreateConsumerGroupRequest;
use metadata::stm::snapshot::{FillSnapshot, MetadataSnapshot, RestoreSnapshotInPlace};
use metadata::stm::stamped_slab::WITHOUT_OP;
use metadata::stm::stream::Partition;
use metadata::stm::{StateHandler, StateMachine as _};
use std::str::FromStr;

#[compio::test]
async fn given_partially_installed_checkpoint_when_listing_should_refuse_both_pages_as_retryable() {
    let shard = Rc::new(test_shard(&SpyBus::default(), 0, 1, FIRST_BOOT));
    let metadata = shard.plane.metadata();
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    let mut snapshot = MetadataSnapshot::new(10);
    metadata.mux_stm.fill_snapshot(&mut snapshot).unwrap();
    let streams = GetStreamsRequest {
        page: WirePageQuery::default(),
    }
    .to_bytes();
    let topics = GetTopicsRequest {
        stream_id: WireIdentifier::numeric(0),
        page: WirePageQuery::default(),
    }
    .to_bytes();

    metadata
        .mux_stm
        .users()
        .restore_snapshot_in_place(&snapshot)
        .unwrap();
    assert!(matches!(
        build_get_streams_response(&shard, &streams, Some(0)),
        Err(IggyError::TransientNotAccepted)
    ));
    assert!(matches!(
        build_get_topics_response(&shard, &topics, Some(0)),
        Err(IggyError::TransientNotAccepted)
    ));

    metadata
        .mux_stm
        .streams()
        .restore_snapshot_in_place(&snapshot)
        .unwrap();
    assert!(build_get_streams_response(&shard, &streams, Some(0)).is_ok());
    assert!(build_get_topics_response(&shard, &topics, Some(0)).is_ok());
}

#[test]
fn given_a_reader_without_a_grant_when_getting_a_stream_or_topic_should_refuse_in_the_read() {
    const READER: u32 = 1;
    let shard = Rc::new(test_shard(&SpyBus::default(), 0, 1, FIRST_BOOT));
    let mux_stm = &shard.plane.metadata().mux_stm;
    create_one_partition(&shard);
    mux_stm
        .update(prepare_message(
            Operation::CreateUser,
            1,
            3,
            &create_reader_request().to_bytes(),
        ))
        .unwrap();
    let stream = WireIdentifier::numeric(0);
    let topic = WireIdentifier::numeric(0);

    for user_id in [Some(READER), None] {
        assert!(build_get_stream_response(&shard, &stream, user_id).is_err());
        assert!(build_get_topic_response(&shard, &stream, &topic, user_id).is_err());
    }
    assert!(matches!(
        build_get_stream_response(&shard, &stream, Some(READER)),
        Err(IggyError::Unauthorized)
    ));
    assert!(matches!(
        build_get_topic_response(&shard, &stream, &topic, Some(READER)),
        Err(IggyError::Unauthorized)
    ));
    assert!(matches!(
        build_get_stream_response(&shard, &stream, Some(0)),
        Ok(Some(_))
    ));
    assert!(matches!(
        build_get_topic_response(&shard, &stream, &topic, Some(0)),
        Ok(Some(_))
    ));
    assert!(matches!(
        build_get_stream_response(&shard, &WireIdentifier::numeric(9), Some(READER)),
        Ok(None)
    ));
}

#[test]
fn given_one_unreadable_stream_and_topic_when_listing_should_serve_the_rest() {
    let unreadable = || {
        ResourceOptions::from([
            (
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::explicit(HeaderValue::try_from("future_key").unwrap()),
            ),
            (
                HeaderKey::from_str("future_key").unwrap(),
                OptionValue::explicit(HeaderValue::from(true)),
            ),
        ])
    };
    let created_at = IggyTimestamp::from(1u64);
    let mut streams = StreamsInner::new();
    let mut readable = Stream::new(Arc::from("readable"), created_at);
    for (name, options) in [("kept", ResourceOptions::new()), ("hidden", unreadable())] {
        let mut topic = Topic::new(Arc::from(name), created_at, readable.stats.clone());
        topic.set_options(options);
        readable.topics.insert(topic);
    }
    let mut hidden = Stream::new(Arc::from("hidden"), created_at);
    hidden.options = unreadable();
    let readable_slot = streams.items.insert(Arc::new(readable), WITHOUT_OP);
    let hidden_slot = streams.items.insert(Arc::new(hidden), WITHOUT_OP);

    let names = |names: Vec<&WireName>| -> Vec<String> {
        names.iter().map(|name| name.as_str().to_owned()).collect()
    };
    let skipped_keys = |skipped: Vec<SkippedEntry>| -> Vec<(OptionsScope, String)> {
        skipped
            .into_iter()
            .map(|entry| (entry.scope, entry.key))
            .collect()
    };
    let (page, skipped) = streams_page(
        &streams,
        WirePageQuery::default(),
        PAGE_BUDGET,
        Some(&Permissions::root()),
    )
    .expect("a stream page");
    assert_eq!(
        names(page.items.iter().map(|stream| &stream.name).collect()),
        ["readable"]
    );
    assert_eq!(page.next, None);
    assert_eq!(
        skipped_keys(skipped),
        [(OptionsScope::Stream, "future_key".to_owned())]
    );
    let topics_request = GetTopicsRequest {
        stream_id: WireIdentifier::numeric(u32::try_from(readable_slot).unwrap()),
        page: WirePageQuery::default(),
    };
    let (page, skipped) = topics_page(
        &streams,
        topics_request,
        PAGE_BUDGET,
        Some(&Permissions::root()),
    )
    .expect("a topic page");
    assert_eq!(
        names(page.items.iter().map(|topic| &topic.name).collect()),
        ["kept"]
    );
    assert_eq!(
        skipped_keys(skipped),
        [(OptionsScope::Topic, "future_key".to_owned())]
    );
    let readable = streams.items.get(readable_slot).expect("stream stored");
    let topics =
        listed_topics(readable.id, &stored_topics(readable)).expect("the topic list builds");
    assert_eq!(
        names(topics.iter().map(|topic| &topic.name).collect()),
        ["kept"]
    );
    let hidden = streams.items.get(hidden_slot).expect("stream stored");
    assert!(matches!(
        stream_response(&StoredEntry::from(hidden.as_ref())),
        Err(IggyError::UnsupportedCriticalOption(_))
    ));
}

#[test]
fn personal_access_tokens_response_preserves_order_and_encodes_never_as_zero() {
    let expiry = IggyTimestamp::from(123_456u64);
    let tokens: Vec<(Arc<str>, Option<IggyTimestamp>)> = vec![
        (Arc::from("alpha"), Some(expiry)),
        (Arc::from("zeta"), None),
    ];

    let response = personal_access_tokens_response(tokens).expect("mapping succeeds");

    assert_eq!(response.tokens.len(), 2);
    assert_eq!(response.tokens[0].name.as_str(), "alpha");
    assert_eq!(response.tokens[0].expiry_at, expiry.as_micros());
    assert_eq!(response.tokens[1].name.as_str(), "zeta");
    assert_eq!(response.tokens[1].expiry_at, 0);
}

#[test]
fn personal_access_tokens_response_encodes_empty_list_as_empty_body() {
    let response = personal_access_tokens_response(Vec::new()).expect("mapping succeeds");
    // An empty body is the wire shape the SDK decodes as "no tokens"; it
    // must stay `Bytes` (not the not-found `Empty` variant) end to end.
    assert!(response.to_bytes().is_empty());
}

#[test]
fn partition_response_reports_the_initial_shape_until_a_segment_exists() {
    use iggy_common::{StreamStats, TopicStats};
    use metadata::stm::stream::{Partition, StreamsInner};

    let streams = StreamsInner::new();
    let partition = Partition::new(0, 1, IggyTimestamp::from(1u64), 0, 0);

    // Registry miss: the owning shard has not started building.
    let predicted = partition_response(&streams, 0, 0, &partition, 0, 1).expect("response builds");
    assert_eq!(predicted.segments_count, 1);
    assert_eq!(predicted.messages_count, 0);

    // Registered but not yet segmented: the reconciler mints the entry
    // before `ensure_initial_segment` runs, so this is the SAME state to a
    // caller and must not read as "no storage".
    let topic_stats = Arc::new(TopicStats::new(Arc::new(StreamStats::default())));
    let stats = streams
        .stats_registry
        .partition(0, 0, &partition, topic_stats);
    let mid_build = partition_response(&streams, 0, 0, &partition, 0, 1).expect("response builds");
    assert_eq!(mid_build.segments_count, 1);

    // Materialized: the real counters answer from here on.
    stats.increment_segments_count(1);
    stats.increment_messages_count(7);
    stats.increment_size_bytes(64);
    let live = partition_response(&streams, 0, 0, &partition, 0, 1).expect("response builds");
    assert_eq!(live.segments_count, 1);
    assert_eq!(live.messages_count, 7);
    assert_eq!(live.size_bytes, 64);
}

#[test]
fn partition_response_lists_members_and_the_reported_ones_in_sync() {
    use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
    use metadata::stm::stream::{Partition, StreamsInner};

    let streams = StreamsInner::new();
    let legacy = Partition::new(0, 1, IggyTimestamp::from(1u64), 0, 0);
    let unreported = partition_response(&streams, 0, 0, &legacy, 0, 3).unwrap();
    assert_eq!(
        unreported.members,
        [0, 1, 2],
        "no member list is every node"
    );
    assert_eq!(unreported.in_sync_members, Vec::<u8>::new());

    let report = |in_sync_nodes| PartitionStatusEntry {
        namespace: IggyNamespace::new(0, 0, 0).inner(),
        created_revision: 0,
        configuration_epoch: 0,
        view: 0,
        commit: 0,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes,
    };
    streams
        .stats_registry
        .directory()
        .record([report(0b101)], std::time::Instant::now());
    let reported = partition_response(&streams, 0, 0, &legacy, 0, 3).unwrap();
    assert_eq!(reported.in_sync_members, [0, 2]);

    streams.stats_registry.directory().set_ready_nodes(0b011);
    let narrowed = partition_response(&streams, 0, 0, &legacy, 0, 3).unwrap();
    assert_eq!(
        narrowed.in_sync_members,
        [0],
        "a member the metadata primary cannot hear is not in sync"
    );
}

#[test]
fn describe_options_reports_this_nodes_default_replication_factor() {
    let body = DescribeOptionsRequest {
        scope: OPTIONS_SCOPE_TOPIC,
    }
    .to_bytes();
    let response = build_describe_options_response(&body, 2).unwrap();
    let entry = response
        .entries
        .iter()
        .find(|entry| entry.key.as_str() == "replication_factor")
        .unwrap();
    assert_eq!(entry.default_value.as_ref(), 2_u32.to_le_bytes());
}

/// Applies `request` as a committed prepare would.
fn commit(
    streams: &mut StreamsInner,
    request: &(impl StateHandler<State = StreamsInner> + std::fmt::Debug),
) {
    let reply = request.apply(streams, IggyTimestamp::default());
    assert_eq!(reply.code, 0, "{request:?} must commit");
}

/// One stream, one topic of `partitions` partitions and one consumer group.
fn committed_tree(partitions: u32) -> StreamsInner {
    let mut streams = StreamsInner::new();
    commit(
        &mut streams,
        &CreateStreamRequest {
            name: WireName::new("stream").unwrap(),
            options: WireOptions::empty(),
        },
    );
    commit(
        &mut streams,
        &CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: partitions,
                name: WireName::new("topic").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: (0..partitions)
                .map(|partition_id| CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id,
                    consensus_group_id: u64::from(partition_id) + 1,
                    members: Vec::new(),
                })
                .collect(),
            initial_segments_count: 1,
        },
    );
    commit(
        &mut streams,
        &ReplicatedCreateConsumerGroupRequest {
            request: CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new("group").unwrap(),
            },
            created_revision: None,
        },
    );
    streams
}

/// The registry entry a shard takes when it builds the partition.
fn materialise(streams: &StreamsInner, partition_id: usize) -> Arc<PartitionStats> {
    let topic = &streams.items[0].topics[0];
    let partition = topic
        .partitions
        .iter()
        .find(|partition| partition.id == partition_id)
        .unwrap();
    streams
        .stats_registry
        .partition(0, 0, partition, topic.stats.clone())
}

#[test]
fn stats_totals_count_every_committed_partition_before_it_materialises() {
    let streams = committed_tree(2);

    // Only partition 0 has materialised. Counting the stream's rolled-up
    // counter reported 1 here, so a caller polling `[stats]` twice saw the
    // total climb to 2 with no write in between (and `get_topic` already
    // reported 2 for the same partitions).
    let first = materialise(&streams, 0);
    first.increment_segments_count(1);
    first.increment_size_bytes(100);
    first.increment_messages_count(10);
    let totals = stats_totals(&streams);
    assert_eq!(
        totals.counts,
        ResourceCounts {
            streams: 1,
            topics: 1,
            partitions: 2,
            consumer_groups: 1,
        }
    );
    assert_eq!(
        totals.segments_count, 2,
        "an unmaterialised partition must contribute the same floor the detail response reports"
    );
    assert_eq!(totals.messages_size_bytes, 100);
    assert_eq!(totals.messages_count, 10);

    // Materialising the second partition changes nothing: the total was
    // already the steady-state answer.
    materialise(&streams, 1).increment_segments_count(1);
    assert_eq!(stats_totals(&streams).segments_count, 2);

    first.increment_segments_count(2);
    assert_eq!(stats_totals(&streams).segments_count, 4);

    // An emptied partition falls back to the floor.
    first.zero_out_all();
    let totals = stats_totals(&streams);
    assert_eq!(totals.segments_count, 2);
    assert_eq!(totals.messages_size_bytes, 0);
    assert_eq!(totals.messages_count, 0);
}

#[test]
fn given_topic_options_when_projecting_header_should_split_blocks_by_provenance() {
    use iggy_common::wire_conversions::resource_options_from_wire;
    use iggy_common::{HeaderKey, HeaderValue, OptionKey, OptionValue, StreamStats};

    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::MessageExpiry),
        OptionValue::explicit(HeaderValue::from(5_000_000u64)),
    );
    options.insert(
        HeaderKey::from(OptionKey::MaxTopicSize),
        OptionValue::derived(HeaderValue::from(u64::MAX)),
    );
    let mut topic = metadata::stm::stream::Topic::new(
        Arc::from("topic"),
        IggyTimestamp::from(1u64),
        Arc::new(StreamStats::default()),
    );
    topic.set_options(options.clone());

    let header = topic_response(&StoredEntry::from(&topic)).expect("topic header builds");

    let mut explicit = resource_options_from_wire(&header.options, true).unwrap();
    explicit.extend(resource_options_from_wire(&header.derived_options, false).unwrap());
    assert_eq!(explicit, options);
    assert_eq!((&header.options).into_iter().count(), 1);
    assert_eq!((&header.derived_options).into_iter().count(), 1);
}

const ENTRIES: u64 = 10;
/// The encoded size of each test item, `e0` to `e9` behind a length byte.
const ITEM_BYTES: usize = 3;

/// One page of the entries 0 to 9 after `after`, keeping the entries that
/// `keep` accepts.
fn entries_page(
    after: Option<u64>,
    limit: usize,
    budget: PageBudget,
    keep: impl Fn(u64) -> bool,
) -> PageResponse<WireName> {
    let walk = (0..ENTRIES)
        .filter(|id| after.is_none_or(|after| *id > after))
        .map(|id| (WirePageCursor::Id(id), id));
    collect_page(walk, limit, budget, |id| {
        Ok(keep(id).then(|| WireName::new(format!("e{id}")).unwrap()))
    })
    .unwrap()
}

/// Every page from the start, as (items, pages read). `read_page` reads the
/// page after a cursor, as a client does with the `next` of each page.
fn walk_pages<T>(
    mut read_page: impl FnMut(Option<WirePageCursor>) -> PageResponse<T>,
) -> (Vec<T>, usize) {
    let mut items = Vec::new();
    let mut cursor = None;
    let mut pages = 0;
    loop {
        pages += 1;
        let page = read_page(cursor);
        items.extend(page.items);
        let Some(next) = page.next else {
            return (items, pages);
        };
        cursor = Some(next);
    }
}

/// Every page of the entries from the start, as (item names, pages read).
fn walk_entries(
    limit: usize,
    budget: PageBudget,
    keep: impl Fn(u64) -> bool + Copy,
) -> (Vec<String>, usize) {
    let (items, pages) = walk_pages(|cursor| {
        let after = cursor.map(|cursor| match cursor {
            WirePageCursor::Id(id) => id,
            cursor @ WirePageCursor::Created { .. } => {
                panic!("an id walk returned {cursor:?}")
            }
        });
        entries_page(after, limit, budget, keep)
    });
    let names = items.iter().map(|name| name.as_str().to_owned()).collect();
    (names, pages)
}

fn names(ids: impl IntoIterator<Item = u64>) -> Vec<String> {
    ids.into_iter().map(|id| format!("e{id}")).collect()
}

#[test]
fn given_any_limit_when_walking_every_page_should_return_each_entry_once() {
    for limit in [1, 2, 3, 5, 9, 10, 11, 1000] {
        let (walked, pages) = walk_entries(limit, PAGE_BUDGET, |_| true);
        assert_eq!(walked, names(0..ENTRIES), "limit {limit}");
        assert_eq!(
            pages,
            10_usize.div_ceil(limit),
            "limit {limit}: only the page that reaches the end has no next"
        );
        let (even, _) = walk_entries(limit, PAGE_BUDGET, |id| id % 2 == 0);
        assert_eq!(even, names((0..ENTRIES).step_by(2)), "limit {limit}");
    }
}

#[test]
fn given_a_byte_budget_when_paging_should_stop_before_the_item_that_passes_it() {
    let budget = |items| PageBudget {
        page_bytes: items * ITEM_BYTES,
        ..PAGE_BUDGET
    };
    let page = entries_page(None, 1000, budget(3), |_| true);
    assert_eq!(page.items.len(), 3);
    assert_eq!(page.next, Some(WirePageCursor::Id(2)));

    let tight = PageBudget {
        page_bytes: 1,
        ..PAGE_BUDGET
    };
    let page = entries_page(None, 1000, tight, |_| true);
    assert_eq!(page.items.len(), 1, "the first item fits any budget");
    assert_eq!(page.next, Some(WirePageCursor::Id(0)));
    assert_eq!(walk_entries(1000, tight, |_| true).0, names(0..ENTRIES));
}

#[test]
fn given_skipped_entries_before_the_byte_stop_when_paging_should_continue_after_them() {
    let keep = |id| id != 1 && id != 2;
    let one_item = PageBudget {
        page_bytes: ITEM_BYTES,
        ..PAGE_BUDGET
    };
    let page = entries_page(None, 1000, one_item, keep);
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.next, Some(WirePageCursor::Id(2)));
    let page = entries_page(Some(2), 1000, one_item, keep);
    assert_eq!(page.items[0].as_str(), "e3");
}

#[test]
fn given_a_filter_without_a_match_when_paging_should_end_after_the_scan_budget_pages() {
    let scan = |entries| PageBudget {
        scanned_entries: entries,
        ..PAGE_BUDGET
    };
    let page = entries_page(None, 1000, scan(4), |_| false);
    assert_eq!(page.items, Vec::<WireName>::new());
    assert_eq!(page.next, Some(WirePageCursor::Id(3)));
    assert_eq!(walk_entries(1000, scan(4), |_| false), (Vec::new(), 3));
    assert_eq!(walk_entries(1000, scan(5), |_| false), (Vec::new(), 2));
}

fn topic_with_partitions(count: usize) -> StreamsInner {
    let created_at = IggyTimestamp::from(1u64);
    let mut streams = StreamsInner::new();
    let mut stream = Stream::new(Arc::from("orders"), created_at);
    let mut topic = Topic::new(Arc::from("events"), created_at, stream.stats.clone());
    topic.partitions = (0..count)
        .map(|id| Partition::new(id, id as u64, created_at, 0, 0))
        .collect();
    stream.topics.insert(topic);
    streams.items.insert(Arc::new(stream), WITHOUT_OP);
    streams
}

fn partition_ids(
    streams: &StreamsInner,
    stream_id: u32,
    page: WirePageQuery,
) -> Result<(Vec<u32>, Option<WirePageCursor>), IggyError> {
    let request = GetPartitionsRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        topic_id: WireIdentifier::numeric(0),
        page,
    };
    partitions_page(streams, request, 0, 1).map(|page| {
        let ids = page.items.iter().map(|partition| partition.id).collect();
        (ids, page.next)
    })
}

#[test]
fn given_a_topic_when_paging_its_partitions_should_walk_ids_in_both_directions() {
    let streams = topic_with_partitions(5);
    let page = |descending, limit, cursor: Option<u64>| {
        let query = WirePageQuery {
            descending,
            limit,
            cursor: cursor.map(WirePageCursor::Id),
            ..WirePageQuery::default()
        };
        partition_ids(&streams, 0, query).unwrap()
    };
    let id = |id| Some(WirePageCursor::Id(id));
    assert_eq!(page(false, 2, None), (vec![0, 1], id(1)));
    assert_eq!(page(false, 2, Some(1)), (vec![2, 3], id(3)));
    assert_eq!(page(false, 2, Some(3)), (vec![4], None));
    assert_eq!(page(true, 2, None), (vec![4, 3], id(3)));
    assert_eq!(page(true, 2, Some(3)), (vec![2, 1], id(1)));
    assert_eq!(page(true, 2, Some(1)), (vec![0], None));
    assert_eq!(page(false, 5, None), (vec![0, 1, 2, 3, 4], None));
    assert_eq!(page(false, 10, Some(u64::MAX)), (Vec::new(), None));
    assert_eq!(page(true, 10, Some(u64::MAX)), (vec![4, 3, 2, 1, 0], None));

    let created = WirePageQuery {
        order: WirePageOrder::Created,
        limit: 2,
        ..WirePageQuery::default()
    };
    assert_eq!(
        partition_ids(&streams, 0, created).unwrap(),
        (vec![0, 1], id(1)),
        "partition ids follow creation"
    );
}

#[test]
fn given_a_page_block_partitions_cannot_serve_when_paging_should_refuse_it() {
    let streams = topic_with_partitions(3);
    let refused = [
        WirePageQuery {
            cursor: Some(WirePageCursor::Created {
                created_at: 1,
                id: 0,
            }),
            ..WirePageQuery::default()
        },
        WirePageQuery {
            name: Some(WireName::new("p").unwrap()),
            ..WirePageQuery::default()
        },
        WirePageQuery {
            limit: 0,
            ..WirePageQuery::default()
        },
        WirePageQuery {
            limit: 1001,
            ..WirePageQuery::default()
        },
    ];
    for query in refused {
        assert_eq!(
            partition_ids(&streams, 0, query.clone()),
            Err(IggyError::InvalidCommand),
            "{query:?}"
        );
    }
    assert_eq!(
        partition_ids(&streams, 7, WirePageQuery::default()),
        Err(IggyError::StreamIdNotFound(Identifier::default()))
    );
    let missing_topic = GetPartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(7),
        page: WirePageQuery::default(),
    };
    assert_eq!(
        partitions_page(&streams, missing_topic, 0, 1).map(|page| page.items.len()),
        Err(IggyError::TopicIdNotFound(
            Identifier::default(),
            Identifier::default()
        ))
    );
}

#[test]
fn given_a_partition_newer_than_the_applied_op_when_paging_should_refuse_the_page() {
    let mut streams = topic_with_partitions(2);
    let stream = streams.items.make_mut(0, 0).unwrap();
    stream.topics[0].partitions[1].created_op = 9;
    let request = || GetPartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        page: WirePageQuery::default(),
    };

    assert_eq!(
        partitions_page(&streams, request(), 8, 1).map(|page| page.items.len()),
        Err(IggyError::TransientNotAccepted)
    );
    assert_eq!(
        partitions_page(&streams, request(), 9, 1).map(|page| page.items.len()),
        Ok(2)
    );
}

/// Applies one fixture request at `micros`, as a commit does.
fn apply_at<R: StateHandler>(request: &R, state: &mut R::State, micros: u64) {
    let reply = request.apply(state, IggyTimestamp::from(micros));
    assert_eq!(reply.code, 0, "the fixture request applies");
}

fn create_stream(name: &str) -> CreateStreamRequest {
    CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options: WireOptions::empty(),
    }
}

/// A topic of stream 0 without partitions, so that a delete of it ends in
/// its own apply.
fn create_topic(name: &str) -> CreateTopicWithAssignmentsRequest {
    CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 0,
            name: WireName::new(name).unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: Vec::new(),
        initial_segments_count: 1,
    }
}

fn create_user(username: &str) -> CreateUserRequest {
    CreateUserRequest {
        username: WireName::new(username).unwrap(),
        password: "hash".to_owned(),
        status: 1,
        permissions: None,
        options: WireOptions::empty(),
    }
}

/// Streams `a` to `e`, then `b` deleted and `f` created in its id: the id
/// order is `a f c d e`, the creation order `a c d e f`. Stream `a` holds
/// the topics `ta` to `tc`, then `ta` deleted and `td` created in its id:
/// the id order is `td tb tc`, the creation order `tb tc td`. Topic `tb`
/// holds the groups `g0` to `g4`.
const GRANTED_STREAM: u32 = 0;
const GRANTED_TOPIC: usize = 1;

fn streams_page(
    streams: &StreamsInner,
    page: WirePageQuery,
    budget: PageBudget,
    permissions: Option<&Permissions>,
) -> Result<(PageResponse<StreamResponse>, Vec<SkippedEntry>), IggyError> {
    let ordered =
        permissions.map(|permissions| GrantsByCreation::from_catalog(permissions, streams));
    super::streams_page(streams, page, budget, permissions, ordered.as_ref())
}

fn topics_page(
    streams: &StreamsInner,
    request: GetTopicsRequest,
    budget: PageBudget,
    permissions: Option<&Permissions>,
) -> Result<(PageResponse<TopicResponse>, Vec<SkippedEntry>), IggyError> {
    let ordered =
        permissions.map(|permissions| GrantsByCreation::from_catalog(permissions, streams));
    super::topics_page(streams, request, budget, permissions, ordered.as_ref())
}

/// No grant, then each global, stream and topic grant alone, on [`GRANTED_STREAM`] and [`GRANTED_TOPIC`].
fn single_grants() -> Vec<Permissions> {
    let global = |grant: fn(&mut GlobalPermissions)| {
        let mut permissions = Permissions::default();
        grant(&mut permissions.global);
        permissions
    };
    let on_stream = |stream: StreamPermissions| Permissions {
        streams: Some([(GRANTED_STREAM as usize, stream)].into()),
        ..Default::default()
    };
    let stream = |grant: fn(&mut StreamPermissions)| {
        let mut stream = StreamPermissions::default();
        grant(&mut stream);
        on_stream(stream)
    };
    let topic = |grant: fn(&mut TopicPermissions)| {
        let mut topic = TopicPermissions::default();
        grant(&mut topic);
        on_stream(StreamPermissions {
            topics: Some([(GRANTED_TOPIC, topic)].into()),
            ..Default::default()
        })
    };
    vec![
        Permissions::default(),
        global(|global| global.read_streams = true),
        global(|global| global.manage_streams = true),
        global(|global| global.read_topics = true),
        global(|global| global.manage_topics = true),
        global(|global| global.poll_messages = true),
        global(|global| global.send_messages = true),
        stream(|stream| stream.read_stream = true),
        stream(|stream| stream.manage_stream = true),
        stream(|stream| stream.read_topics = true),
        stream(|stream| stream.manage_topics = true),
        stream(|stream| stream.poll_messages = true),
        stream(|stream| stream.send_messages = true),
        topic(|topic| topic.read_topic = true),
        topic(|topic| topic.manage_topic = true),
        topic(|topic| topic.poll_messages = true),
        topic(|topic| topic.send_messages = true),
    ]
}

fn paged_streams() -> StreamsInner {
    let mut streams = StreamsInner::new();
    for (micros, name) in [(10, "a"), (20, "b"), (30, "c"), (40, "d"), (50, "e")] {
        apply_at(&create_stream(name), &mut streams, micros);
    }
    let delete_stream = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(1),
    };
    apply_at(&delete_stream, &mut streams, 60);
    apply_at(&create_stream("f"), &mut streams, 70);
    for (micros, name) in [(80, "ta"), (90, "tb"), (100, "tc")] {
        apply_at(&create_topic(name), &mut streams, micros);
    }
    let delete_topic = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    apply_at(&delete_topic, &mut streams, 110);
    apply_at(&create_topic("td"), &mut streams, 120);
    for (micros, name) in [
        (130, "g0"),
        (140, "g1"),
        (150, "g2"),
        (160, "g3"),
        (170, "g4"),
    ] {
        let create_group = ReplicatedCreateConsumerGroupRequest {
            request: CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(1),
                name: WireName::new(name).unwrap(),
            },
            created_revision: None,
        };
        apply_at(&create_group, &mut streams, micros);
    }
    streams
}

/// Walks every page of `order` in both directions at each limit up to one
/// past the entry count, and checks the names against `ascending` and the
/// number of pages read.
fn assert_walks<T>(
    order: WirePageOrder,
    ascending: &[&str],
    read_page: impl Fn(WirePageQuery) -> PageResponse<T>,
    name: impl Fn(&T) -> &str,
) {
    for descending in [false, true] {
        let mut expected = ascending.to_vec();
        if descending {
            expected.reverse();
        }
        for limit in 1..=expected.len() + 1 {
            let (items, pages) = walk_pages(|cursor| {
                read_page(WirePageQuery {
                    order,
                    descending,
                    limit: u32::try_from(limit).unwrap(),
                    cursor,
                    ..WirePageQuery::default()
                })
            });
            let names: Vec<&str> = items.iter().map(&name).collect();
            let case = format!("{order:?} descending={descending} limit={limit}");
            assert_eq!(names, expected, "{case}");
            assert_eq!(pages, expected.len().div_ceil(limit), "{case}");
        }
    }
}

#[test]
fn given_a_reused_stream_id_when_paging_streams_should_walk_each_order_both_ways() {
    let streams = paged_streams();
    let read_page = |page| {
        streams_page(&streams, page, PAGE_BUDGET, Some(&Permissions::root()))
            .unwrap()
            .0
    };
    assert_walks(
        WirePageOrder::Id,
        &["a", "f", "c", "d", "e"],
        read_page,
        |stream| stream.name.as_str(),
    );
    assert_walks(
        WirePageOrder::Created,
        &["a", "c", "d", "e", "f"],
        read_page,
        |stream| stream.name.as_str(),
    );
}

#[test]
fn given_creates_and_deletes_between_pages_when_walking_should_list_each_lasting_stream_once() {
    let cases = [
        // `g` takes id 0 behind the cursor, `h` takes id 3 ahead of it.
        (WirePageOrder::Id, ["a", "f", "c", "h", "e"].as_slice()),
        (
            WirePageOrder::Created,
            ["a", "c", "e", "f", "g", "h"].as_slice(),
        ),
    ];
    for (order, expected) in cases {
        let mut streams = paged_streams();
        let page = |streams: &StreamsInner, cursor| {
            let query = WirePageQuery {
                order,
                limit: 2,
                cursor,
                ..WirePageQuery::default()
            };
            streams_page(streams, query, PAGE_BUDGET, Some(&Permissions::root()))
                .unwrap()
                .0
        };
        let first = page(&streams, None);
        for (stream_id, micros) in [(0, 180), (3, 190)] {
            let delete = DeleteStreamRequest {
                stream_id: WireIdentifier::numeric(stream_id),
            };
            apply_at(&delete, &mut streams, micros);
        }
        apply_at(&create_stream("g"), &mut streams, 200);
        apply_at(&create_stream("h"), &mut streams, 210);
        let resume = first.next.expect("a second page");
        let (rest, _) = walk_pages(|cursor| page(&streams, Some(cursor.unwrap_or(resume))));
        let names: Vec<&str> = first
            .items
            .iter()
            .chain(&rest)
            .map(|stream| stream.name.as_str())
            .collect();
        assert_eq!(names, expected, "{order:?} order");
    }
}

#[test]
fn given_a_reused_topic_id_when_paging_topics_should_walk_each_order_both_ways() {
    let streams = paged_streams();
    let read_page = |page| {
        let request = GetTopicsRequest {
            stream_id: WireIdentifier::numeric(0),
            page,
        };
        topics_page(&streams, request, PAGE_BUDGET, Some(&Permissions::root()))
            .unwrap()
            .0
    };
    assert_walks(WirePageOrder::Id, &["td", "tb", "tc"], read_page, |topic| {
        topic.name.as_str()
    });
    assert_walks(
        WirePageOrder::Created,
        &["tb", "tc", "td"],
        read_page,
        |topic| topic.name.as_str(),
    );

    let missing_stream = GetTopicsRequest {
        stream_id: WireIdentifier::numeric(9),
        page: WirePageQuery::default(),
    };
    let (page, skipped) = topics_page(
        &streams,
        missing_stream,
        PAGE_BUDGET,
        Some(&Permissions::root()),
    )
    .unwrap();
    assert_eq!(
        (page.items.len(), page.next, skipped.len()),
        (0, None, 0),
        "a missing stream lists as an empty last page"
    );
    let stream_deleted_during_the_walk = GetTopicsRequest {
        stream_id: WireIdentifier::numeric(9),
        page: WirePageQuery {
            cursor: Some(WirePageCursor::Id(0)),
            ..WirePageQuery::default()
        },
    };
    assert!(
        matches!(
            topics_page(
                &streams,
                stream_deleted_during_the_walk,
                PAGE_BUDGET,
                Some(&Permissions::root())
            ),
            Err(IggyError::StreamIdNotFound(_))
        ),
        "a page after the first one needs its stream"
    );
}

#[test]
fn given_a_reused_user_id_when_paging_users_should_start_the_creation_order_at_root() {
    let mut users = UsersInner::new();
    for (micros, username) in [(10, "root"), (20, "bravo"), (30, "charlie"), (40, "delta")] {
        apply_at(&create_user(username), &mut users, micros);
    }
    let delete_user = DeleteUserRequest {
        user_id: WireIdentifier::numeric(1),
    };
    apply_at(&delete_user, &mut users, 50);
    apply_at(&create_user("echo"), &mut users, 60);
    let read_page = |page| users_page(&users, page, PAGE_BUDGET).unwrap().0;
    assert_walks(
        WirePageOrder::Id,
        &["root", "echo", "charlie", "delta"],
        read_page,
        |user| user.username.as_str(),
    );
    assert_walks(
        WirePageOrder::Created,
        &["root", "charlie", "delta", "echo"],
        read_page,
        |user| user.username.as_str(),
    );
}

#[test]
fn given_consumer_groups_when_paging_should_walk_ids_for_each_order() {
    let streams = paged_streams();
    let request = |topic_id, page| GetConsumerGroupsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(topic_id),
        page,
    };
    let read_page = |page| consumer_groups_page(&streams, request(1, page), PAGE_BUDGET).unwrap();
    let groups = ["g0", "g1", "g2", "g3", "g4"];
    for order in [WirePageOrder::Id, WirePageOrder::Created] {
        assert_walks(order, &groups, read_page, |group| group.name.as_str());
    }
    let created = WirePageQuery {
        order: WirePageOrder::Created,
        limit: 2,
        ..WirePageQuery::default()
    };
    assert!(
        matches!(read_page(created).next, Some(WirePageCursor::Id(_))),
        "a creation walk of groups goes on with an id cursor"
    );

    let created_cursor = WirePageQuery {
        order: WirePageOrder::Created,
        cursor: Some(WirePageCursor::Created {
            created_at: 130,
            id: 0,
        }),
        ..WirePageQuery::default()
    };
    assert_eq!(
        consumer_groups_page(&streams, request(1, created_cursor), PAGE_BUDGET)
            .map(|page| page.items.len()),
        Err(IggyError::InvalidCommand)
    );
    assert_eq!(
        consumer_groups_page(&streams, request(9, WirePageQuery::default()), PAGE_BUDGET)
            .map(|page| page.items.len()),
        Err(IggyError::TopicIdNotFound(
            Identifier::default(),
            Identifier::default()
        ))
    );
    let missing_stream = GetConsumerGroupsRequest {
        stream_id: WireIdentifier::numeric(9),
        ..request(1, WirePageQuery::default())
    };
    assert_eq!(
        consumer_groups_page(&streams, missing_stream, PAGE_BUDGET).map(|page| page.items.len()),
        Err(IggyError::StreamIdNotFound(Identifier::default()))
    );
}

#[test]
fn given_a_name_filter_when_paging_streams_should_bound_the_scan_of_each_page() {
    let streams = paged_streams();
    let two_scanned = PageBudget {
        scanned_entries: 2,
        ..PAGE_BUDGET
    };
    let filtered = |name: &str, cursor| WirePageQuery {
        name: Some(WireName::new(name).unwrap()),
        cursor,
        ..WirePageQuery::default()
    };
    let read_page = |name, cursor| {
        streams_page(
            &streams,
            filtered(name, cursor),
            two_scanned,
            Some(&Permissions::root()),
        )
        .unwrap()
        .0
    };

    let first = read_page("z", None);
    assert_eq!(
        (first.items.len(), first.next),
        (0, Some(WirePageCursor::Id(1))),
        "streams a and f scanned"
    );
    let (found, pages) = walk_pages(|cursor| read_page("z", cursor));
    assert_eq!(
        (found.len(), pages),
        (0, 3),
        "five streams, two scanned per page"
    );
    let (found, _) = walk_pages(|cursor| read_page("d", cursor));
    let names: Vec<&str> = found.iter().map(|stream| stream.name.as_str()).collect();
    assert_eq!(names, ["d"]);
}

#[test]
fn given_scoped_reader_when_paging_streams_should_list_only_readable_streams() {
    let streams = paged_streams();
    // Ids 0 to 4 hold streams a, f, c, d and e.
    let readable = Permissions {
        streams: Some(
            [1, 4]
                .into_iter()
                .map(|id| {
                    (
                        id,
                        StreamPermissions {
                            read_stream: true,
                            ..Default::default()
                        },
                    )
                })
                .collect(),
        ),
        ..Default::default()
    };
    let two_scanned = PageBudget {
        scanned_entries: 2,
        ..PAGE_BUDGET
    };
    for budget in [PAGE_BUDGET, two_scanned] {
        let (found, _) = walk_pages(|cursor| {
            let query = WirePageQuery {
                limit: 1,
                cursor,
                ..WirePageQuery::default()
            };
            streams_page(&streams, query, budget, Some(&readable))
                .unwrap()
                .0
        });
        let names: Vec<&str> = found.iter().map(|stream| stream.name.as_str()).collect();
        assert_eq!(names, ["f", "e"], "{budget:?}");
    }

    let filtered = |name: &str| WirePageQuery {
        name: Some(WireName::new(name).unwrap()),
        ..WirePageQuery::default()
    };
    let (hidden, _) = streams_page(&streams, filtered("d"), PAGE_BUDGET, Some(&readable)).unwrap();
    let (shown, _) = streams_page(&streams, filtered("e"), PAGE_BUDGET, Some(&readable)).unwrap();
    assert_eq!((hidden.items.len(), hidden.next), (0, None));
    assert_eq!(shown.items.len(), 1);
}

#[test]
fn given_each_single_grant_when_listing_should_serve_what_the_direct_reads_serve() {
    const USER: u32 = 7;
    let streams = paged_streams();
    for permissions in single_grants() {
        let mut direct = Permissioner::new();
        direct.init_permissions_for_user(USER, Some(permissions.clone()));
        let (listed_streams, _) = walk_pages(|cursor| {
            let query = WirePageQuery {
                cursor,
                ..WirePageQuery::default()
            };
            streams_page(&streams, query, PAGE_BUDGET, Some(&permissions))
                .expect("a stream page")
                .0
        });
        let (listed_topics, _) = walk_pages(|cursor| {
            let request = GetTopicsRequest {
                stream_id: WireIdentifier::numeric(GRANTED_STREAM),
                page: WirePageQuery {
                    cursor,
                    ..WirePageQuery::default()
                },
            };
            topics_page(&streams, request, PAGE_BUDGET, Some(&permissions))
                .expect("a topic page")
                .0
        });

        let readable_streams: Vec<usize> = streams
            .items
            .iter()
            .map(|(stream_id, _)| stream_id)
            .filter(|stream_id| direct.get_stream(USER, *stream_id).is_ok())
            .collect();
        let granted_stream = GRANTED_STREAM as usize;
        let readable_topics: Vec<usize> = streams
            .items
            .get(granted_stream)
            .expect("the stream of the topics")
            .topics
            .iter()
            .map(|(topic_id, _)| topic_id)
            .filter(|topic_id| direct.get_topic(USER, granted_stream, *topic_id).is_ok())
            .collect();
        assert_eq!(
            listed_streams
                .iter()
                .map(|stream| stream.id as usize)
                .collect::<Vec<_>>(),
            readable_streams,
            "streams with {permissions:?}"
        );
        assert_eq!(
            listed_topics
                .iter()
                .map(|topic| topic.id as usize)
                .collect::<Vec<_>>(),
            readable_topics,
            "topics with {permissions:?}"
        );
    }
}

#[test]
fn given_a_caller_reading_no_stream_or_topic_when_the_scan_budget_is_small_should_end_without_a_walk()
 {
    let streams = paged_streams();
    let one_scanned = PageBudget {
        scanned_entries: 1,
        ..PAGE_BUDGET
    };
    // A grant that reads one topic of stream 0 reads no stream.
    let topic_only = Permissions {
        streams: Some(
            [(
                0,
                StreamPermissions {
                    topics: Some(
                        [(
                            1,
                            TopicPermissions {
                                read_topic: true,
                                ..Default::default()
                            },
                        )]
                        .into(),
                    ),
                    ..Default::default()
                },
            )]
            .into(),
        ),
        ..Default::default()
    };

    let (listed, _) = streams_page(
        &streams,
        WirePageQuery::default(),
        one_scanned,
        Some(&topic_only),
    )
    .expect("a stream page");
    assert_eq!((listed.items.len(), listed.next), (0, None));

    // A grant on stream 2 reads no topic of stream 0, which holds three, nor of a missing stream.
    let other_stream = Permissions {
        streams: Some(
            [(
                2,
                StreamPermissions {
                    read_stream: true,
                    ..Default::default()
                },
            )]
            .into(),
        ),
        ..Default::default()
    };
    for (stream_id, cursor) in [
        (0, None),
        (0, Some(WirePageCursor::Id(0))),
        (9, Some(WirePageCursor::Id(0))),
    ] {
        let request = GetTopicsRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            page: WirePageQuery {
                cursor,
                ..WirePageQuery::default()
            },
        };
        let (listed, _) =
            topics_page(&streams, request, one_scanned, Some(&other_stream)).expect("a topic page");
        assert_eq!(
            (listed.items.len(), listed.next),
            (0, None),
            "stream {stream_id} with cursor {cursor:?}"
        );
    }
}

#[test]
fn given_a_global_topic_reader_when_its_stream_goes_missing_mid_walk_should_report_it() {
    let streams = paged_streams();
    let topic_reader = Permissions {
        global: GlobalPermissions {
            read_topics: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let request = GetTopicsRequest {
        stream_id: WireIdentifier::numeric(9),
        page: WirePageQuery {
            cursor: Some(WirePageCursor::Id(0)),
            ..WirePageQuery::default()
        },
    };

    assert!(matches!(
        topics_page(&streams, request, PAGE_BUDGET, Some(&topic_reader)),
        Err(IggyError::StreamIdNotFound(_))
    ));
}

#[test]
fn given_reader_without_grants_when_paging_streams_should_end_empty() {
    let streams = paged_streams();
    let (first, _) = streams_page(&streams, WirePageQuery::default(), PAGE_BUDGET, None).unwrap();
    assert_eq!((first.items.len(), first.next), (0, None));

    let two_scanned = PageBudget {
        scanned_entries: 2,
        ..PAGE_BUDGET
    };
    let (page, _) = streams_page(&streams, WirePageQuery::default(), two_scanned, None).unwrap();
    assert_eq!((page.items.len(), page.next), (0, None));
}

#[test]
fn given_topic_grant_when_paging_topics_should_list_only_that_topic() {
    let streams = paged_streams();
    // Topic ids 0 to 2 of stream 0 hold td, tb and tc.
    let only_tb = Permissions {
        streams: Some(
            [(
                0,
                StreamPermissions {
                    topics: Some(
                        [(
                            1,
                            TopicPermissions {
                                read_topic: true,
                                ..Default::default()
                            },
                        )]
                        .into(),
                    ),
                    ..Default::default()
                },
            )]
            .into(),
        ),
        ..Default::default()
    };
    let request = |page| GetTopicsRequest {
        stream_id: WireIdentifier::numeric(0),
        page,
    };
    let (found, _) = walk_pages(|cursor| {
        let page = WirePageQuery {
            limit: 1,
            cursor,
            ..WirePageQuery::default()
        };
        topics_page(&streams, request(page), PAGE_BUDGET, Some(&only_tb))
            .unwrap()
            .0
    });
    let names: Vec<&str> = found.iter().map(|topic| topic.name.as_str()).collect();
    assert_eq!(names, ["tb"]);
}

#[test]
fn given_sparse_creation_grants_when_a_page_misses_its_filter_should_bound_catalog_lookups() {
    let keys = [(10, 17), (20, 500_000), (30, 900_000)];
    let budget = PageBudget {
        scanned_entries: 1,
        ..PAGE_BUDGET
    };
    for descending in [false, true] {
        let mut looked_up = Vec::new();
        let walk = created_grant_walk(&keys, None, descending, |id| {
            looked_up.push(id);
            Some(id)
        });
        let page: PageResponse<WireName> = collect_page(walk, 10, budget, |_| Ok(None)).unwrap();
        let first = if descending { keys[2] } else { keys[0] };
        assert_eq!(looked_up, [first.1, keys[1].1]);
        assert_eq!(page.next, Some(created_cursor(first.0, first.1)));
        assert_eq!(page.items, Vec::<WireName>::new());
    }
}

#[test]
fn given_scoped_reader_when_paging_should_walk_only_what_its_grants_read() {
    let streams = paged_streams();
    // Stream ids 1 and 4 hold f and e. Topic ids 1 and 2 of stream 0 hold tb and tc.
    let read_stream = StreamPermissions {
        read_stream: true,
        ..Default::default()
    };
    let read_topic = TopicPermissions {
        read_topic: true,
        ..Default::default()
    };
    let scoped = Permissions {
        streams: Some(
            [
                (
                    0,
                    StreamPermissions {
                        topics: Some([(1, read_topic.clone()), (2, read_topic)].into()),
                        ..Default::default()
                    },
                ),
                (1, read_stream.clone()),
                (4, read_stream),
            ]
            .into(),
        ),
        ..Default::default()
    };
    let read_streams = |budget, page| {
        streams_page(&streams, page, budget, Some(&scoped))
            .unwrap()
            .0
    };
    let read_topics = |budget, page| {
        let request = GetTopicsRequest {
            stream_id: WireIdentifier::numeric(0),
            page,
        };
        topics_page(&streams, request, budget, Some(&scoped))
            .unwrap()
            .0
    };
    let stream_name = |stream: &StreamResponse| stream.name.as_str().to_owned();
    let topic_name = |topic: &TopicResponse| topic.name.as_str().to_owned();
    for (order, streams_ascending, topics_ascending) in [
        (WirePageOrder::Id, ["f", "e"], ["tb", "tc"]),
        (WirePageOrder::Created, ["e", "f"], ["tb", "tc"]),
    ] {
        assert_walks(
            order,
            &streams_ascending,
            |page| read_streams(PAGE_BUDGET, page),
            |stream| stream.name.as_str(),
        );
        assert_walks(
            order,
            &topics_ascending,
            |page| read_topics(PAGE_BUDGET, page),
            |topic| topic.name.as_str(),
        );
    }

    let one_scanned = PageBudget {
        scanned_entries: 1,
        ..PAGE_BUDGET
    };
    let (streams_found, stream_pages) = walk_pages(|cursor| {
        read_streams(
            one_scanned,
            WirePageQuery {
                cursor,
                ..WirePageQuery::default()
            },
        )
    });
    let (topics_found, topic_pages) = walk_pages(|cursor| {
        read_topics(
            one_scanned,
            WirePageQuery {
                cursor,
                ..WirePageQuery::default()
            },
        )
    });
    assert_eq!(
        streams_found.iter().map(stream_name).collect::<Vec<_>>(),
        ["f", "e"]
    );
    assert_eq!(
        topics_found.iter().map(topic_name).collect::<Vec<_>>(),
        ["tb", "tc"]
    );
    assert_eq!(
        (stream_pages, topic_pages),
        (2, 2),
        "every scanned entry is one the caller reads"
    );
}

#[test]
fn given_hidden_or_missing_stream_when_scoped_reader_pages_topics_should_answer_alike() {
    let streams = paged_streams();
    let page = |stream_id, cursor| GetTopicsRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        page: WirePageQuery {
            cursor,
            ..WirePageQuery::default()
        },
    };
    for cursor in [None, Some(WirePageCursor::Id(0))] {
        for stream_id in [0, 9] {
            let (listed, skipped) =
                topics_page(&streams, page(stream_id, cursor), PAGE_BUDGET, None).unwrap();
            assert_eq!(
                (listed.items.len(), listed.next, skipped.len()),
                (0, None, 0),
                "stream {stream_id} with cursor {cursor:?}"
            );
        }
    }
    assert!(matches!(
        topics_page(
            &streams,
            page(9, Some(WirePageCursor::Id(0))),
            PAGE_BUDGET,
            Some(&Permissions::root())
        ),
        Err(IggyError::StreamIdNotFound(_))
    ));
}

#[test]
fn given_a_cursor_of_the_other_order_when_paging_should_refuse_it() {
    let streams = paged_streams();
    let users = UsersInner::new();
    let created_cursor = WirePageCursor::Created {
        created_at: 10,
        id: 0,
    };
    for (order, cursor) in [
        (WirePageOrder::Id, created_cursor),
        (WirePageOrder::Created, WirePageCursor::Id(0)),
    ] {
        let page = WirePageQuery {
            order,
            cursor: Some(cursor),
            ..WirePageQuery::default()
        };
        assert_eq!(
            streams_page(
                &streams,
                page.clone(),
                PAGE_BUDGET,
                Some(&Permissions::root())
            )
            .map(|(page, _)| page.items.len()),
            Err(IggyError::InvalidCommand),
            "streams in {order:?} order"
        );
        let missing_stream = GetTopicsRequest {
            stream_id: WireIdentifier::numeric(9),
            page: page.clone(),
        };
        assert_eq!(
            topics_page(
                &streams,
                missing_stream,
                PAGE_BUDGET,
                Some(&Permissions::root())
            )
            .map(|(page, _)| page.items.len()),
            Err(IggyError::InvalidCommand),
            "the query is checked before the stream, in {order:?} order"
        );
        assert_eq!(
            users_page(&users, page, PAGE_BUDGET).map(|(page, _)| page.items.len()),
            Err(IggyError::InvalidCommand),
            "users in {order:?} order"
        );
    }
}
