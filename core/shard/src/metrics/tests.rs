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
use iggy_binary_protocol::codes::FETCH_MESSAGES_CODE;
use message_bus::ReplicaLinkMetrics;

#[test]
fn frame_drop_counter_increments_per_label_set() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_frame_drop(frame_drop_variant::CONSENSUS, frame_drop_reason::FULL);
    metrics.record_frame_drop(frame_drop_variant::CONSENSUS, frame_drop_reason::FULL);
    metrics.record_frame_drop(
        frame_drop_variant::CONSENSUS,
        frame_drop_reason::DISCONNECTED,
    );

    let count = |variant, reason| {
        metrics
            .frame_drops
            .total
            .get_or_create(&FrameDropLabel { variant, reason })
            .get()
    };

    assert_eq!(
        count(frame_drop_variant::CONSENSUS, frame_drop_reason::FULL),
        2,
        "two FULL drops land on one label set",
    );
    assert_eq!(
        count(
            frame_drop_variant::CONSENSUS,
            frame_drop_reason::DISCONNECTED,
        ),
        1,
        "a distinct reason gets its own counter",
    );
}

#[test]
fn frame_drop_count_for_reason_sums_one_reason_across_variants() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_frame_drop(frame_drop_variant::CONSENSUS, frame_drop_reason::UNROUTABLE);
    metrics.record_frame_drop(frame_drop_variant::PARTITION, frame_drop_reason::UNROUTABLE);
    metrics.record_frame_drop(frame_drop_variant::CONSENSUS, frame_drop_reason::FULL);

    assert_eq!(
        metrics.frame_drop_count_for_reason(frame_drop_reason::UNROUTABLE),
        2,
        "one reason sums across every variant that recorded it",
    );
    assert_eq!(
        metrics.frame_drop_count_for_reason(frame_drop_reason::MISROUTED),
        0,
        "an unproduced reason reads as zero, not as the total",
    );
    assert_eq!(
        metrics.frame_drops_value(),
        3,
        "the per-reason view must not disturb the total",
    );
}

#[test]
fn given_deadlocked_merges_when_scraping_should_report_the_latest_partition_count() {
    let metrics = ShardMetrics::for_shard();
    let mut registry = Registry::default();
    metrics.register(&mut registry);
    for count in [2, 0] {
        metrics.set_partitions_merge_deadlocked(count);
        let mut buffer = String::new();
        prometheus_client::encoding::text::encode(&mut buffer, &registry).unwrap();
        let expected = format!("partitions_merge_deadlocked {count}");
        assert!(buffer.lines().any(|line| line == expected));
    }
}

#[test]
fn removing_a_poll_window_retracts_its_gauges_and_keeps_shard_totals() {
    let metrics = ShardMetrics::for_shard();
    let mut registry = Registry::default();
    metrics.register(&mut registry);
    let scrape = || {
        let mut buffer = String::new();
        prometheus_client::encoding::text::encode(&mut buffer, &registry).unwrap();
        buffer
    };
    metrics.set_partition_levels(&partitions::GaugeShare {
        poll_window_offsets: 5,
        poll_window_bytes: 640,
        ..Default::default()
    });
    metrics.record_poll_window(&partitions::PollWindowMetrics {
        below_floor: 2,
        served_bytes: 128,
    });
    let mounted = scrape();
    for (name, value) in [("offsets", 5), ("bytes", 640)] {
        let expected = format!("partition_poll_window_{name} {value}");
        assert!(mounted.lines().any(|line| line == expected), "{expected}");
    }
    metrics.set_partition_levels(&partitions::GaugeShare::default());
    let removed = scrape();
    assert!(removed.contains("partition_poll_window_offsets 0"));
    assert!(removed.contains("partition_poll_window_bytes 0"));
    assert!(removed.contains("polls_below_window_total 2"));
    assert!(removed.contains("poll_window_read_bytes_total 128"));
}

#[test]
fn given_receiver_pressure_when_scraping_should_distinguish_deferrals_from_transfer_refusals() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_transfer_slot_deferral();
    metrics.record_retention_removal();
    metrics.record_pump_tick_duration(consensus::TICK_INTERVAL);
    let buffer = metrics.scrape();
    for expected in [
        "partition_transfer_slot_deferrals_total 1",
        "partition_transfer_refusals_total 0",
        "partition_retention_removals_total 1",
        "pump_tick_duration_seconds_count 1",
        "pump_tick_lateness_seconds_count 0",
    ] {
        assert!(
            buffer.lines().any(|line| line == expected),
            "missing {expected}"
        );
    }
}

#[test]
fn persistence_scrape_distinguishes_retained_budget_from_wal_file_bytes() {
    let metrics = ShardMetrics::for_shard();
    metrics.set_partition_levels(&partitions::GaugeShare {
        wal_disk_bytes: 4096,
        wal_retained_bytes: 65536,
        wal_reload_bytes: 8192,
        ..Default::default()
    });
    let mut registry = Registry::default();
    metrics.register(&mut registry);
    let mut buffer = String::new();
    prometheus_client::encoding::text::encode(&mut buffer, &registry).unwrap();
    assert!(
        buffer
            .lines()
            .any(|line| line == "partition_wal_disk_bytes 4096")
    );
    assert!(
        buffer
            .lines()
            .any(|line| line == "partition_wal_retained_bytes 65536")
    );
    assert!(
        buffer
            .lines()
            .any(|line| line == "partition_wal_reload_bytes 8192")
    );
}

#[test]
fn replica_link_stats_add_up_and_bundles_up_follows_the_last_sweep() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_replica_link_stats(&ReplicaLinkMetrics {
        bundle_teardowns: 2,
        preamble_refusals: 1,
        handshake_failures: 3,
        outbound_drops: 2,
        bundles_up: 1,
    });
    metrics.record_replica_link_stats(&ReplicaLinkMetrics {
        bundle_teardowns: 1,
        outbound_drops: 1,
        bundles_up: 2,
        ..ReplicaLinkMetrics::default()
    });
    let mut registry = Registry::default();
    metrics.register(&mut registry);
    let mut buffer = String::new();
    prometheus_client::encoding::text::encode(&mut buffer, &registry)
        .expect("scrape encoding succeeds");
    for line in [
        "replica_bundle_teardowns_total 3",
        "replica_preamble_refusals_total 1",
        "replica_handshake_failures_total 3",
        "replica_outbound_drops_total 3",
        "replica_bundles_up 2",
    ] {
        assert!(buffer.lines().any(|scraped| scraped == line), "{line}");
    }
}

#[test]
fn unproduced_pairs_never_enter_the_scrape() {
    // The lazy fast-path cache must not mint the full variant x reason
    // cross product: a pair no drop site produced would otherwise sit in
    // every scrape as a permanent zero-valued series.
    let metrics = ShardMetrics::for_shard();
    metrics.record_frame_drop(frame_drop_variant::CONSENSUS, frame_drop_reason::FULL);
    let mut registry = Registry::default();
    metrics.register(&mut registry);
    let mut buffer = String::new();
    prometheus_client::encoding::text::encode(&mut buffer, &registry)
        .expect("scrape encoding succeeds");
    assert!(
        buffer.contains(frame_drop_variant::CONSENSUS),
        "the produced pair must appear in the scrape",
    );
    assert!(
        !buffer.contains(frame_drop_reason::PARK_OVERFLOW),
        "a pair no drop site produced must not appear in the scrape",
    );
}

#[test]
fn cached_counter_aliases_family_entry() {
    // Cached fast-path counters must point at the same underlying
    // atomic as the `Family`'s get_or_create entry, otherwise a future
    // scrape exporter would observe zero while the fast path
    // incremented the cache and the slow path queried the family.
    let metrics = ShardMetrics::for_shard();
    for _ in 0..5 {
        metrics.record_frame_drop(frame_drop_variant::PARTITION, frame_drop_reason::UNROUTABLE);
    }
    let from_family = metrics
        .frame_drops
        .total
        .get_or_create(&FrameDropLabel {
            variant: frame_drop_variant::PARTITION,
            reason: frame_drop_reason::UNROUTABLE,
        })
        .get();
    assert_eq!(from_family, 5);
}

#[test]
fn consumer_offset_denials_use_one_cached_series_per_kind() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_consumer_offset_denied(ConsumerKind::Consumer);
    metrics.record_consumer_offset_denied(ConsumerKind::Consumer);
    metrics.record_consumer_offset_denied(ConsumerKind::ConsumerGroup);
    metrics.record_consumer_offset_denied(ConsumerKind::ExternalGroup);

    assert_eq!(
        metrics.consumer_offset_denied_value(ConsumerKind::Consumer),
        2
    );
    assert_eq!(
        metrics.consumer_offset_denied_value(ConsumerKind::ConsumerGroup),
        1
    );
    assert_eq!(
        metrics.consumer_offset_denied_value(ConsumerKind::ExternalGroup),
        1
    );
    let mut registry = Registry::default();
    metrics.register(&mut registry);
    let mut buffer = String::new();
    prometheus_client::encoding::text::encode(&mut buffer, &registry)
        .expect("scrape encoding succeeds");
    assert_eq!(
        buffer
            .lines()
            .filter(|line| line.starts_with("partition_consumer_offsets_denied_total"))
            .count(),
        3
    );
}

#[test]
fn client_requests_count_by_command_name_and_unknown_codes_together() {
    let metrics = ShardMetrics::for_shard();
    let unknown_code = u32::MAX;
    metrics.record_client_request(FETCH_MESSAGES_CODE);
    metrics.record_client_request(FETCH_MESSAGES_CODE);
    metrics.record_client_request(unknown_code);
    let scrape = metrics.scrape();
    let mut series: Vec<_> = scrape
        .lines()
        .filter(|line| line.starts_with("client_requests_total"))
        .collect();
    // A family encodes its series in hash order.
    series.sort_unstable();
    assert_eq!(
        series,
        [
            "client_requests_total{command=\"message.fetch\"} 2",
            "client_requests_total{command=\"unknown\"} 1",
        ],
        "a command without requests stays out of the scrape",
    );
}

#[test]
fn object_store_gauges_follow_their_last_setting() {
    let metrics = ShardMetrics::for_shard();
    let series = |name: &str| {
        metrics
            .scrape()
            .lines()
            .find(|line| line.starts_with(&format!("{name} ")))
            .map(str::to_owned)
    };

    assert_eq!(
        series("object_store_identity_verified").as_deref(),
        Some("object_store_identity_verified 0")
    );
    assert_eq!(
        series("object_store_unreachable").as_deref(),
        Some("object_store_unreachable 0")
    );
    metrics.set_object_store_identity_verified(true);
    metrics.set_object_store_unreachable(true);
    assert_eq!(
        series("object_store_identity_verified").as_deref(),
        Some("object_store_identity_verified 1")
    );
    assert_eq!(
        series("object_store_unreachable").as_deref(),
        Some("object_store_unreachable 1")
    );
    metrics.set_object_store_unreachable(false);
    assert_eq!(
        series("object_store_unreachable").as_deref(),
        Some("object_store_unreachable 0")
    );
}

#[test]
fn shared_object_store_gauges_show_the_settings_of_shard_0_on_every_shard() {
    let shard_0 = ShardMetrics::for_shard();
    let mut shard_1 = ShardMetrics::for_shard();
    shard_1.share_object_store_gauges(&shard_0);

    shard_0.set_object_store_identity_verified(true);
    shard_0.set_object_store_unreachable(true);

    assert!(shard_1.object_store_identity_verified_value());
    assert!(shard_1.object_store_unreachable_value());
    let scrape = shard_1.scrape();
    assert!(
        scrape
            .lines()
            .any(|line| line == "object_store_identity_verified 1")
    );
    assert!(
        scrape
            .lines()
            .any(|line| line == "object_store_unreachable 1")
    );
    shard_0.set_object_store_identity_verified(false);
    shard_0.set_object_store_unreachable(false);
    assert!(!shard_1.object_store_identity_verified_value());
    assert!(!shard_1.object_store_unreachable_value());
}

#[test]
fn fetch_records_add_up_and_count_empty_replies() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_fetch(&FetchRecord {
        sections: 2,
        bytes: 300,
        budget_waits: 1,
        quota_refusals: 1,
        fire_to_reply: Duration::from_micros(50),
    });
    metrics.record_fetch(&FetchRecord::default());
    let scrape = metrics.scrape();
    for series in [
        "fetches_total 2",
        "fetch_sections_total 2",
        "fetch_bytes_total 300",
        "fetch_empty_total 1",
        "fetch_budget_waits_total 1",
        "fetch_quota_refusals_total 1",
        "fetch_fire_to_reply_seconds_count 2",
    ] {
        assert!(
            scrape.lines().any(|line| line == series),
            "{series} is not in the scrape:\n{scrape}"
        );
    }
}

#[test]
fn given_fresh_uploads_when_they_settle_should_record_the_size_of_each_stored_object() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_fresh_upload(1_000, Duration::from_millis(5), true);
    metrics.record_fresh_upload(3_000_000, Duration::from_millis(5), true);
    metrics.record_fresh_upload(500, Duration::from_millis(5), false);
    let scrape = metrics.scrape();
    for series in [
        "fresh_object_size_bytes_count 2",
        "fresh_object_size_bytes_sum 3001000.0",
        "fresh_object_size_bytes_bucket{le=\"1024.0\"} 1",
        "fresh_object_size_bytes_bucket{le=\"2097152.0\"} 1",
        "fresh_object_size_bytes_bucket{le=\"4194304.0\"} 2",
        "fresh_object_size_bytes_bucket{le=\"33554432.0\"} 2",
    ] {
        assert!(
            scrape.lines().any(|line| line == series),
            "{series} is not in the scrape:\n{scrape}"
        );
    }
}

#[test]
fn given_poll_copies_on_one_shard_when_scraping_should_drain_each_delta_once() {
    let metrics = ShardMetrics::for_shard();
    poll_metrics::CACHE_BORROW_BYTES.set(65_536);
    poll_metrics::TCP_BORROW_BYTES.set(49_152);
    poll_metrics::SPARSE_COPY_BYTES.set(16_384);
    metrics.record_poll_buffers(262_144);
    poll_metrics::SPARSE_COPY_BYTES.set(4096);
    metrics.record_poll_buffers(8192);
    let scrape = metrics.scrape();
    for series in [
        "poll_cache_borrow_bytes_total 65536",
        "poll_tcp_borrow_bytes_total 49152",
        "poll_sparse_copy_bytes_total 20480",
        "poll_reply_bytes_in_flight 8192",
    ] {
        assert!(scrape.lines().any(|line| line == series), "{series}");
    }
}

#[test]
fn given_remote_reads_of_two_sweeps_when_scraping_should_add_the_counts_and_show_the_last_level() {
    let metrics = ShardMetrics::for_shard();
    let reads = partitions::RemoteReadMetrics {
        local_block_hits: 1,
        local_block_misses: 2,
        local_block_evictions: 3,
        remote_block_evictions: 4,
        local_read_ahead_hits: 5,
        unread_ahead_evictions: 6,
        cache_hit_bytes: 7,
        ahead_hit_bytes: 8,
        local_device_bytes: 9,
        local_bypass_bytes: 10,
        local_demand_bytes_in_flight: 11,
        local_ahead_bytes_in_flight: 12,
        block_bytes_in_flight: 13,
        local_leased_bytes: 4096,
        local_idle_bytes: 8192,
        block_hits: 3,
        block_misses: 2,
        read_ahead_hits: 1,
        blocks_fetched_ahead: 4,
        demand_bytes: 512,
        ahead_bytes: 1024,
        cached_bytes: 2048,
        held_bytes: 256,
        fresh_releases: 5,
        carried_bytes: 4096,
        limit_evictions: 7,
    };
    metrics.record_remote_reads(&reads);
    metrics.record_remote_reads(&partitions::RemoteReadMetrics {
        cached_bytes: 1536,
        ..reads
    });

    let mut registry = Registry::default();
    metrics.register(&mut registry);
    let mut buffer = String::new();
    prometheus_client::encoding::text::encode(&mut buffer, &registry).unwrap();
    for line in [
        "remote_read_block_hits_total 6",
        "local_read_block_hits_total 2",
        "local_read_block_misses_total 4",
        "local_read_block_evictions_total 6",
        "remote_read_block_evictions_total 8",
        "local_read_ahead_hits_total 10",
        "read_ahead_unread_evictions_total 12",
        "poll_cache_hit_bytes_total 14",
        "poll_ahead_hit_bytes_total 16",
        "poll_device_read_bytes_total 18",
        "poll_bypass_read_bytes_total 20",
        "local_read_demand_bytes_in_flight 11",
        "local_read_ahead_bytes_in_flight 12",
        "read_cache_block_bytes_in_flight 13",
        "local_read_leased_bytes 4096",
        "local_read_idle_bytes 8192",
        "remote_read_block_misses_total 4",
        "remote_read_ahead_hits_total 2",
        "remote_read_blocks_fetched_ahead_total 8",
        "remote_read_demand_bytes_total 1024",
        "remote_read_ahead_bytes_total 2048",
        "remote_read_cache_bytes 1536",
        "remote_read_held_bytes 256",
        "remote_read_fresh_releases_total 10",
        "remote_read_carried_bytes_total 8192",
        "remote_read_limit_evictions_total 14",
    ] {
        assert!(buffer.lines().any(|scraped| scraped == line), "{line}");
    }
}

#[test]
fn unknown_label_set_falls_back_to_family() {
    // A label outside the const tables must still record via the slow
    // path so we never silently drop accounting. A scrape that filters
    // on the unknown pair must show the bump.
    let metrics = ShardMetrics::for_shard();
    metrics.record_frame_drop("unexpected_variant", "unexpected_reason");
    let from_family = metrics
        .frame_drops
        .total
        .get_or_create(&FrameDropLabel {
            variant: "unexpected_variant",
            reason: "unexpected_reason",
        })
        .get();
    assert_eq!(from_family, 1);
}

#[test]
fn given_prepares_a_backup_held_already_when_scraping_should_count_them_apart_by_delivery() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_partition_prepare_received(PrepareDelivery::Live, 100, false);
    metrics.record_partition_prepare_received(PrepareDelivery::Repair, 40, true);
    metrics.record_partition_prepare_received(PrepareDelivery::Repair, 60, false);
    metrics.record_partition_state_chunk_received(4096);
    let mut registry = Registry::default();
    metrics.register(&mut registry);
    let mut buffer = String::new();
    prometheus_client::encoding::text::encode(&mut buffer, &registry).unwrap();

    for expected in [
        r#"partition_prepares_received_total{delivery="live"} 1"#,
        r#"partition_prepares_received_total{delivery="repair"} 2"#,
        r#"partition_prepare_bytes_received_total{delivery="repair"} 100"#,
        r#"partition_duplicate_prepares_received_total{delivery="live"} 0"#,
        r#"partition_duplicate_prepare_bytes_received_total{delivery="repair"} 40"#,
        "partition_state_transfer_bytes_received_total 4096",
    ] {
        assert!(
            buffer.lines().any(|line| line == expected),
            "{expected} in {buffer}"
        );
    }
}

#[test]
fn given_composed_and_fallen_back_merges_when_scraping_should_count_them_apart_per_peer() {
    let metrics = ShardMetrics::for_shard();
    metrics.record_peer_composed("east", 2, 3_000);
    metrics.record_peer_composed("east", 0, 0);
    metrics.record_peer_compose_fallback("east", "unsupported");
    metrics.record_peer_compose_fallback("east", "unsupported");
    metrics.record_peer_compose_fallback("east", "check");
    let scrape = metrics.scrape();
    for series in [
        "geo_peer_composed_segments_total{origin=\"east\"} 2",
        "geo_peer_composed_bytes_total{origin=\"east\"} 3000",
        "geo_peer_compose_fallbacks_total{origin=\"east\",reason=\"unsupported\"} 2",
        "geo_peer_compose_fallbacks_total{origin=\"east\",reason=\"check\"} 1",
    ] {
        assert!(
            scrape.lines().any(|line| line == series),
            "{series} is not in the scrape:\n{scrape}"
        );
    }
}
