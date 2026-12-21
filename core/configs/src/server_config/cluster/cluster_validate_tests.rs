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
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]

use super::*;

fn node(name: &str, id: u8) -> ClusterNodeConfig {
    ClusterNodeConfig {
        rack: None,
        name: name.to_string(),
        ip: Some("127.0.0.1".to_string()),
        hostname: None,
        advertised_address: None,
        advertised_addresses: Vec::new(),
        replica_id: id,
        ports: TransportPorts::default(),
    }
}

fn selector(client_cidr: &str, address: &str) -> AdvertisedAddressSelector {
    AdvertisedAddressSelector {
        client_cidr: client_cidr.to_owned(),
        address: address.to_owned(),
    }
}

fn cfg(nodes: Vec<ClusterNodeConfig>) -> ClusterConfig {
    ClusterConfig {
        enabled: true,
        name: "iggy-cluster".to_string(),
        commit_heartbeat_grid: default_commit_heartbeat_grid(),
        commit_busy_heartbeat_interval: default_commit_busy_heartbeat_interval(),
        commit_busy_heartbeat_timeout: default_commit_busy_heartbeat_timeout(),
        commit_idle_heartbeat_interval: default_commit_idle_heartbeat_interval(),
        commit_idle_heartbeat_timeout: default_commit_idle_heartbeat_timeout(),
        prepare_retransmit_interval: default_prepare_retransmit_interval(),
        view_change_retransmit_interval: default_view_change_retransmit_interval(),
        view_change_status_timeout: default_view_change_status_timeout(),
        request_start_view_retransmit_interval: default_request_start_view_retransmit_interval(),
        view_probe_attempts_max: default_view_probe_attempts_max(),
        default_replication_factor: default_replication_factor(),
        repair_retry_interval: default_repair_retry_interval(),
        repair_gap_debounce_interval: default_repair_gap_debounce_interval(),
        repair_chunk_max: default_repair_chunk_max(),
        superblock_wedged_fatal_timeout: default_superblock_wedged_fatal_timeout(),
        nodes,
        auth: ClusterAuthConfig::default(),
        tls: ClusterTlsConfig::default(),
        coordinator: ClusterCoordinatorConfig::default(),
        overload: ClusterOverloadConfig::default(),
        join: ClusterJoinConfig::default(),
        migration: ClusterMigrationConfig::default(),
    }
}

const JOIN_SECRET: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

fn replica_node(name: &str, id: u8, replica_port: u16) -> ClusterNodeConfig {
    ClusterNodeConfig {
        ports: TransportPorts {
            tcp_replica: Some(replica_port),
            ..TransportPorts::default()
        },
        ..node(name, id)
    }
}

fn join_cluster() -> ClusterConfig {
    let mut cluster = cfg(vec![
        replica_node("n0", 0, 18070),
        replica_node("n1", 1, 18071),
    ]);
    cluster.auth = ClusterAuthConfig {
        enabled: true,
        shared_secret: "cluster-psk-MUST-NOT-be-printed-0".to_owned(),
        previous_shared_secret: String::new(),
    };
    cluster.join = ClusterJoinConfig {
        enabled: true,
        seeds: vec!["127.0.0.1:18070".to_owned(), "127.0.0.1:18071".to_owned()],
        operation_id: 7,
        endpoint: "127.0.0.1:18072".to_owned(),
        secret: JOIN_SECRET.to_owned(),
    };
    cluster
}

#[test]
fn given_dns_roster_when_validating_should_keep_names_and_reject_active_conflicts() {
    let mut cluster = join_cluster();
    cluster.nodes[0].ip = None;
    cluster.nodes[0].hostname = Some("Node-0.example.invalid".into());
    cluster.join.seeds[0] = "seed.example.invalid:18070".into();
    cluster.join.endpoint = "new.example.invalid:18072".into();
    cluster.validate().expect("mixed roster requires no DNS");
    let peers = cluster.roster_replica_endpoints().collect::<Vec<_>>();
    assert_eq!(peers.len(), 2);
    assert_eq!(peers[0].1.to_string(), "node-0.example.invalid:18070");
    let node = ResolvedClusterNode::try_from(cluster.nodes[0].clone()).unwrap();
    assert_eq!(
        node.advertised_for(None).to_string(),
        "node-0.example.invalid"
    );
    cluster.join.endpoint = "NODE-0.example.invalid:18070".into();
    assert!(cluster.validate().is_err());
    cluster.validate_formation(1).expect("retired owner");
    cluster.join.seeds[1] = "SEED.example.invalid:18070".into();
    assert!(cluster.validate_formation(1).is_err());
}

#[test]
fn given_invalid_roster_address_fields_when_validating_should_fail() {
    for (ip, hostname) in [
        (None, None),
        (Some("127.0.0.1"), Some("node")),
        (Some(""), Some("node")),
        (Some("node.example"), None),
        (Some("[::1]"), None),
        (None, Some("127.0.0.1")),
        (None, Some("node:9090")),
        (None, Some("node.123")),
        (None, Some("node.0xabc")),
        (None, Some("xn--0.pt")),
        (None, Some("a..b")),
    ] {
        let mut cluster = join_cluster();
        cluster.nodes[0].ip = ip.map(str::to_owned);
        cluster.nodes[0].hostname = hostname.map(str::to_owned);
        assert!(cluster.nodes[0].replica_target().is_none());
        assert!(
            cluster.validate().is_err(),
            "ip={ip:?}, hostname={hostname:?}"
        );
    }
}

#[test]
fn given_valid_join_when_validating_should_pass_with_or_without_the_secret() {
    assert!(join_cluster().validate().is_ok());
    let mut restarted = join_cluster();
    restarted.join.secret.clear();
    assert!(
        restarted.validate().is_ok(),
        "an admitted node restarts without its secret"
    );
}

#[test]
fn given_join_with_one_malformed_field_when_validating_should_refuse() {
    type BreakField = fn(&mut ClusterJoinConfig);
    let cases: [(&str, BreakField); 13] = [
        ("malformed hostname seed", |join| {
            join.seeds[0] = "node_0:18070".to_owned();
        }),
        ("seed without port", |join| {
            join.seeds[0] = "127.0.0.1".to_owned();
        }),
        ("seed port 0", |join| {
            join.seeds[0] = "127.0.0.1:0".to_owned();
        }),
        ("unspecified seed", |join| {
            join.seeds[0] = "0.0.0.0:18070".to_owned();
        }),
        ("no seed", |join| join.seeds.clear()),
        ("duplicate seed", |join| {
            join.seeds[1] = "127.0.0.1:18070".to_owned();
        }),
        ("ambiguous hostname endpoint", |join| {
            join.endpoint = "node.123:18072".to_owned();
        }),
        ("unspecified endpoint", |join| {
            join.endpoint = "[::]:18072".to_owned();
        }),
        ("endpoint of a roster node", |join| {
            join.endpoint = "127.0.0.1:18071".to_owned();
        }),
        ("endpoint of a mapped roster node", |join| {
            join.endpoint = "[::ffff:127.0.0.1]:18070".to_owned();
        }),
        ("no operation", |join| join.operation_id = 0),
        ("short secret", |join| join.secret.truncate(63)),
        ("secret not hex", |join| join.secret.replace_range(..1, "g")),
    ];
    for (case, break_field) in cases {
        let mut cluster = join_cluster();
        break_field(&mut cluster.join);
        assert!(cluster.validate().is_err(), "{case} passed validation");
    }
}

#[test]
fn given_replica_auth_off_when_validating_should_refuse_join_and_ignore_the_fields_of_a_disabled_one()
 {
    let mut cluster = join_cluster();
    cluster.auth.enabled = false;
    assert!(matches!(
        cluster.validate(),
        Err(ConfigurationError::InvalidConfigurationValue)
    ));
    cluster.join = ClusterJoinConfig {
        enabled: false,
        seeds: vec!["not an address".to_owned()],
        operation_id: 0,
        endpoint: String::new(),
        secret: "short".to_owned(),
    };
    assert!(cluster.validate().is_ok());
}

#[test]
fn given_cluster_secrets_when_debug_formatting_should_print_none_of_them() {
    let mut cluster = join_cluster();
    cluster.auth.previous_shared_secret = "retiring-psk-MUST-NOT-be-printed".to_owned();
    let printed = format!("{cluster:?}");
    for secret in [
        cluster.auth.shared_secret.as_str(),
        cluster.auth.previous_shared_secret.as_str(),
        JOIN_SECRET,
    ] {
        assert!(!printed.contains(secret), "{printed}");
    }
    assert!(printed.contains("shared_secret_set: true"), "{printed}");
    assert!(printed.contains("secret_set: true"), "{printed}");
    assert!(printed.contains("127.0.0.1:18072"), "{printed}");
}

#[test]
fn given_join_secret_when_serializing_should_leave_it_out_and_list_its_env_name_as_secret() {
    let serialized = serde_json::to_string(&join_cluster()).expect("serialize cluster config");
    assert!(!serialized.contains(JOIN_SECRET), "{serialized}");
    assert!(serialized.contains("\"operation_id\":7"), "{serialized}");
    let secrets = <ClusterConfig as configs::ConfigEnvMappings>::secret_env_names();
    assert!(secrets.contains(&"JOIN_SECRET"), "{secrets:?}");
    assert!(!secrets.contains(&"JOIN_OPERATION_ID"), "{secrets:?}");
}

/// Every node must pick the same material, or nodes refuse each other's
/// relay proofs: the secret the JWT manager signs with, else the PSK.
#[test]
fn given_jwt_secrets_and_a_psk_when_choosing_key_material_should_follow_the_jwt_signing_secret() {
    let jwt = |encoding: &str, decoding: &str| HttpJwtConfig {
        encoding_secret: encoding.to_owned(),
        decoding_secret: decoding.to_owned(),
        ..HttpJwtConfig::default()
    };
    let mut cluster = cfg(Vec::new());
    cluster.auth = ClusterAuthConfig {
        enabled: true,
        shared_secret: "psk".to_owned(),
        previous_shared_secret: String::new(),
    };
    let material = |jwt: &HttpJwtConfig, cluster: &ClusterConfig| {
        http_forwarding_key_material(jwt, cluster).map(str::to_owned)
    };
    assert_eq!(
        material(&jwt("enc", "dec"), &cluster).as_deref(),
        Some("enc")
    );
    assert_eq!(material(&jwt("", "dec"), &cluster).as_deref(), Some("dec"));
    assert_eq!(material(&jwt("", ""), &cluster).as_deref(), Some("psk"));

    cluster.auth.enabled = false;
    assert_eq!(material(&jwt("", ""), &cluster), None);
    assert_eq!(material(&jwt("enc", ""), &cluster).as_deref(), Some("enc"));

    cluster.enabled = false;
    assert_eq!(material(&jwt("enc", "dec"), &cluster), None);
}

fn schedule(
    grid_ms: u64,
    busy_interval_ms: u64,
    busy_timeout_ms: u64,
    idle_interval_ms: u64,
    idle_timeout_ms: u64,
) -> ClusterConfig {
    let ms = |value| IggyDuration::new(Duration::from_millis(value));
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.commit_heartbeat_grid = ms(grid_ms);
    c.commit_busy_heartbeat_interval = ms(busy_interval_ms);
    c.commit_busy_heartbeat_timeout = ms(busy_timeout_ms);
    c.commit_idle_heartbeat_interval = ms(idle_interval_ms);
    c.commit_idle_heartbeat_timeout = ms(idle_timeout_ms);
    c
}

#[test]
fn given_default_heartbeat_schedule_when_validating_should_pass_every_rule() {
    let c = cfg(vec![node("n1", 0), node("n2", 1)]);
    assert_eq!(c.heartbeat_schedule_violation(), None);
    assert!(c.validate().is_ok());
}

#[test]
fn given_nearest_heartbeat_values_when_validating_should_accept_passing_and_name_failing_rule() {
    use HeartbeatRule::{
        BusyIntervalIsGridMultiple, BusyTimeoutSpansBusyHeartbeats, GridIsTickMultiple,
        IdleIntervalIsBusyMultiple, IdleWaitSpansIdleHeartbeats, QuorumWindowSpansIdleHeartbeats,
        TimeoutsFitHandshake,
    };
    // (passing values, failing values, rule the failing values break)
    let cases = [
        (
            schedule(10, 500, 5000, 1000, 12000),
            schedule(15, 500, 5000, 1000, 12000),
            GridIsTickMultiple,
        ),
        (
            schedule(10, 500, 5000, 1000, 12000),
            schedule(0, 500, 5000, 1000, 12000),
            GridIsTickMultiple,
        ),
        // m = 1 passes, m = 0 and m = 1.5 fail.
        (
            schedule(100, 100, 2000, 500, 12000),
            schedule(100, 0, 2000, 500, 12000),
            BusyIntervalIsGridMultiple,
        ),
        (
            schedule(100, 100, 2000, 500, 12000),
            schedule(100, 150, 2000, 450, 12000),
            BusyIntervalIsGridMultiple,
        ),
        // T_B = max(2s, 4 H_B) passes, one tick less fails.
        (
            schedule(100, 500, 2000, 500, 2000),
            schedule(100, 500, 1990, 500, 2000),
            BusyTimeoutSpansBusyHeartbeats,
        ),
        (
            schedule(100, 1000, 4000, 1000, 4000),
            schedule(100, 1000, 3990, 1000, 4000),
            BusyTimeoutSpansBusyHeartbeats,
        ),
        // k = 1 passes, k = 0 and k = 1.5 fail.
        (
            schedule(100, 500, 5000, 500, 12000),
            schedule(100, 500, 5000, 0, 12000),
            IdleIntervalIsBusyMultiple,
        ),
        (
            schedule(100, 500, 5000, 1000, 12000),
            schedule(100, 500, 5000, 750, 12000),
            IdleIntervalIsBusyMultiple,
        ),
        // max(T_I, T_B) = 4 H_I passes, one tick less fails.
        (
            schedule(100, 500, 2000, 500, 2000),
            schedule(100, 500, 2000, 1000, 3990),
            IdleWaitSpansIdleHeartbeats,
        ),
        // T_B = 4 H_I passes, one tick less fails, with T_I large enough.
        (
            schedule(100, 500, 4000, 1000, 12000),
            schedule(100, 500, 3990, 1000, 12000),
            QuorumWindowSpansIdleHeartbeats,
        ),
        // u32::MAX ms passes, one millisecond more fails, for T_B and T_I.
        (
            schedule(100, 500, 4_294_967_295, 1000, 12000),
            schedule(100, 500, 4_294_967_296, 1000, 12000),
            TimeoutsFitHandshake,
        ),
        (
            schedule(100, 500, 5000, 1000, 4_294_967_295),
            schedule(100, 500, 5000, 1000, 4_294_967_296),
            TimeoutsFitHandshake,
        ),
    ];
    for (passing, failing, rule) in cases {
        assert_eq!(passing.heartbeat_schedule_violation(), None, "{rule:?}");
        assert!(passing.validate().is_ok(), "{rule:?}");
        assert_eq!(failing.heartbeat_schedule_violation(), Some(rule));
        assert!(failing.validate().is_err(), "{rule:?}");
        let message = rule.to_string();
        assert!(message.starts_with("rule "), "{message}");
    }
}

#[test]
fn validate_rejects_zero_prepare_retransmit_interval() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.prepare_retransmit_interval = IggyDuration::new(Duration::ZERO);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_zero_view_change_retransmit_interval() {
    // `0` / `disabled` / `unlimited` all collapse to zero and stall the
    // view-change retransmit timers.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.view_change_retransmit_interval = IggyDuration::new(Duration::ZERO);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_zero_view_change_status_timeout() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.view_change_status_timeout = IggyDuration::new(Duration::ZERO);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_zero_request_start_view_retransmit_interval() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.request_start_view_retransmit_interval = IggyDuration::new(Duration::ZERO);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_view_change_status_below_retransmit_ratio() {
    // 3s is nonzero but still < 4x the 1s retransmit, so the ratio rule is
    // what rejects here, not the zero check.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.view_change_retransmit_interval = IggyDuration::new(Duration::from_secs(1));
    c.view_change_status_timeout = IggyDuration::new(Duration::from_secs(3));
    assert!(c.validate().is_err());
}

#[test]
fn validate_accepts_view_change_status_at_retransmit_ratio() {
    // Exactly 4x the retransmit interval must pass.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.view_change_retransmit_interval = IggyDuration::new(Duration::from_secs(1));
    c.view_change_status_timeout = IggyDuration::new(Duration::from_secs(4));
    assert!(c.validate().is_ok());
}

#[test]
fn given_default_replication_factor_text_when_parsing_should_accept_all_or_one_to_thirty_two() {
    assert_eq!("all".parse(), Ok(ReplicationFactorDefault::AllNodes));
    assert_eq!("ALL".parse(), Ok(ReplicationFactorDefault::AllNodes));
    assert_eq!("3".parse(), Ok(ReplicationFactorDefault::Nodes(3)));
    assert_eq!("32".parse(), Ok(ReplicationFactorDefault::Nodes(32)));
    for invalid in ["0", "33", "-1", "three", ""] {
        assert!(
            invalid.parse::<ReplicationFactorDefault>().is_err(),
            "{invalid:?}"
        );
    }
    for value in [
        ReplicationFactorDefault::AllNodes,
        ReplicationFactorDefault::Nodes(7),
    ] {
        assert_eq!(value.to_string().parse(), Ok(value));
    }
    assert_eq!(
        ClusterConfig::default().default_replication_factor,
        ReplicationFactorDefault::AllNodes,
        "the shipped default keeps every partition on every node"
    );
}

#[test]
fn given_default_replication_factor_as_integer_or_string_when_deserializing_should_accept_both() {
    let parse = |text: &str| serde_json::from_str::<ReplicationFactorDefault>(text);
    assert_eq!(parse("2").unwrap(), ReplicationFactorDefault::Nodes(2));
    assert_eq!(parse("\"2\"").unwrap(), ReplicationFactorDefault::Nodes(2));
    assert_eq!(
        parse("\"all\"").unwrap(),
        ReplicationFactorDefault::AllNodes
    );
    for invalid in ["0", "-1", "33", "\"none\""] {
        assert!(parse(invalid).is_err(), "{invalid}");
    }
    assert_eq!(
        serde_json::to_string(&ReplicationFactorDefault::Nodes(2)).unwrap(),
        "\"2\""
    );
}

#[test]
fn validate_rejects_zero_view_probe_attempts_max() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.view_probe_attempts_max = 0;
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_view_probe_attempts_above_ceiling() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.view_probe_attempts_max = MAX_VIEW_PROBE_ATTEMPTS + 1;
    assert!(c.validate().is_err());
}

#[test]
fn validate_accepts_view_probe_attempts_at_ceiling() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.view_probe_attempts_max = MAX_VIEW_PROBE_ATTEMPTS;
    assert!(c.validate().is_ok());
}

#[test]
fn validate_rejects_zero_repair_retry_interval() {
    // `0` / `disabled` / `unlimited` all collapse to zero and would wedge
    // stalled repair streams.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.repair_retry_interval = IggyDuration::new(Duration::ZERO);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_zero_repair_gap_debounce_interval() {
    // Same sentinel family as the retry interval above: `0`, `disabled` and
    // `unlimited` all parse to zero, and a zero debounce would arm repair
    // against a single reordered prepare on every partition.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.repair_gap_debounce_interval = IggyDuration::new(Duration::ZERO);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_zero_repair_chunk_max() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.repair_chunk_max = 0;
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_repair_chunk_max_above_ceiling() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.repair_chunk_max = MAX_REPAIR_CHUNK_MAX + 1;
    assert!(c.validate().is_err());
}

#[test]
fn validate_accepts_repair_chunk_max_at_ceiling() {
    // Section-level validate only; the cross-section rule against
    // message_bus.peer_queue_capacity lives in the top-level validate.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.repair_chunk_max = MAX_REPAIR_CHUNK_MAX;
    assert!(c.validate().is_ok());
}

#[test]
fn validate_rejects_empty_nodes() {
    let c = cfg(vec![]);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_duplicate_replica_ids() {
    let c = cfg(vec![node("n1", 0), node("n2", 0)]);
    assert!(c.validate().is_err());
}

#[test]
fn validate_requires_a_rack_on_every_node_or_on_none() {
    let racked = |name: &str, id: u8, rack: Option<&str>| ClusterNodeConfig {
        rack: rack.map(str::to_owned),
        ..node(name, id)
    };
    assert!(
        cfg(vec![racked("n1", 0, Some("a")), racked("n2", 1, None)])
            .validate()
            .is_err()
    );
    assert!(
        cfg(vec![racked("n1", 0, Some("a")), racked("n2", 1, Some(" "))])
            .validate()
            .is_err()
    );
    assert!(
        cfg(vec![racked("n1", 0, Some("a")), racked("n2", 1, Some("b"))])
            .validate()
            .is_ok()
    );
    assert!(cfg(vec![node("n1", 0), node("n2", 1)]).validate().is_ok());
}

#[test]
fn validate_rejects_duplicate_names() {
    let c = cfg(vec![node("n1", 0), node("n1", 1)]);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_an_unspecified_node_ip() {
    for wildcard in ["0.0.0.0", "::", "::ffff:0.0.0.0"] {
        let mut nodes = vec![node("n1", 0), node("n2", 1)];
        nodes[0].ip = Some(wildcard.to_owned());
        assert!(cfg(nodes).validate().is_err(), "{wildcard} is not dialable");
    }
}

#[test]
fn validate_rejects_a_hostname_node_ip() {
    for hostname in ["iggy_leader", "node-1.example.com"] {
        let mut nodes = vec![node("n1", 0), node("n2", 1)];
        nodes[0].ip = Some(hostname.to_owned());
        assert!(
            cfg(nodes).validate().is_err(),
            "'{hostname}' must not pass as a roster ip"
        );
    }
}

#[test]
fn validate_rejects_an_unspecified_advertised_address() {
    for wildcard in ["0.0.0.0", "::", "::ffff:0.0.0.0"] {
        let mut nodes = vec![node("n1", 0), node("n2", 1)];
        nodes[0].advertised_address = Some(wildcard.to_owned());
        assert!(cfg(nodes).validate().is_err(), "{wildcard} is not dialable");
    }
}

#[test]
fn validate_rejects_an_unspecified_selector_address() {
    for wildcard in ["0.0.0.0", "::", "::ffff:0.0.0.0"] {
        let mut nodes = vec![node("n1", 0), node("n2", 1)];
        nodes[0].advertised_addresses = vec![selector("10.0.0.0/16", wildcard)];
        assert!(cfg(nodes).validate().is_err(), "{wildcard} is not dialable");
    }
}

#[test]
fn validate_rejects_out_of_range_replica_id() {
    // 2 nodes total, so id 2 is out of range.
    let c = cfg(vec![node("n1", 0), node("n2", 2)]);
    assert!(c.validate().is_err());
}

#[test]
fn validate_accepts_unique_contiguous_replica_ids() {
    let c = cfg(vec![node("n1", 0), node("n2", 1), node("n3", 2)]);
    assert!(c.validate().is_ok());
}

#[test]
fn validate_accepts_the_vsr_replica_limit() {
    let nodes = (0..32).map(|id| node(&format!("n{id}"), id)).collect();
    assert!(cfg(nodes).validate().is_ok());
}

#[test]
fn validate_rejects_rosters_above_the_vsr_replica_limit() {
    let nodes = (0..33).map(|id| node(&format!("n{id}"), id)).collect();
    assert!(cfg(nodes).validate().is_err());
}

#[test]
fn validate_skips_checks_when_disabled() {
    let mut c = cfg(vec![]);
    c.enabled = false;
    assert!(c.validate().is_ok());
}

// repair_chunk_max is also read by the unconditional top-level check
// against message_bus.peer_queue_capacity, so its own bounds apply with
// the cluster off too.
#[test]
fn validate_rejects_zero_repair_chunk_max_when_disabled() {
    let mut c = cfg(vec![]);
    c.enabled = false;
    c.repair_chunk_max = 0;
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_repair_chunk_max_above_ceiling_when_disabled() {
    let mut c = cfg(vec![]);
    c.enabled = false;
    c.repair_chunk_max = MAX_REPAIR_CHUNK_MAX + 1;
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_duplicate_tcp_replica_port() {
    let ports = TransportPorts {
        tcp: None,
        quic: None,
        http: None,
        websocket: None,
        tcp_replica: Some(9090),
    };
    let mut n1 = node("n1", 0);
    n1.ports = ports.clone();
    let mut n2 = node("n2", 1);
    n2.ports = ports;
    let c = cfg(vec![n1, n2]);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_cross_transport_port_reuse() {
    let mut n1 = node("n1", 0);
    n1.ports = TransportPorts {
        tcp: Some(8090),
        quic: None,
        http: Some(8090),
        websocket: None,
        tcp_replica: None,
    };
    let c = cfg(vec![n1]);
    assert!(
        c.validate().is_err(),
        "same port on TCP and HTTP of the same node must be rejected"
    );
}

#[test]
fn validate_accepts_same_port_on_different_ips() {
    let mut n1 = node("n1", 0);
    n1.ip = Some("127.0.0.1".to_string());
    n1.ports = TransportPorts {
        tcp: Some(8090),
        quic: None,
        http: None,
        websocket: None,
        tcp_replica: None,
    };
    let mut n2 = node("n2", 1);
    n2.ip = Some("127.0.0.2".to_string());
    n2.ports = TransportPorts {
        tcp: Some(8090),
        quic: None,
        http: None,
        websocket: None,
        tcp_replica: None,
    };
    let c = cfg(vec![n1, n2]);
    assert!(c.validate().is_ok());
}

#[test]
fn validate_rejects_duplicate_advertised_client_endpoint() {
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("203.0.113.1".to_owned());
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_address = n1.advertised_address.clone();
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_rejects_equivalent_ipv6_advertised_client_endpoints() {
    for equivalent_address in ["2001:DB8::1", "2001:db8:0:0:0:0:0:1", "[2001:db8::1]"] {
        let mut n1 = node("n1", 0);
        n1.ip = Some("10.0.0.1".to_owned());
        n1.advertised_address = Some("2001:db8::1".to_owned());
        n1.ports.tcp = Some(8090);
        let mut n2 = node("n2", 1);
        n2.ip = Some("10.0.0.2".to_owned());
        n2.advertised_address = Some(equivalent_address.to_owned());
        n2.ports.tcp = Some(8090);

        assert!(
            cfg(vec![n1, n2]).validate().is_err(),
            "{equivalent_address} must conflict with 2001:db8::1"
        );
    }
}

#[test]
fn validate_rejects_equivalent_ipv6_client_endpoints_from_node_ip() {
    let mut n1 = node("n1", 0);
    n1.ip = Some("2001:db8::1".to_owned());
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("2001:db8:0:0:0:0:0:1".to_owned());
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_accepts_distinct_advertised_client_endpoints() {
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("203.0.113.1".to_owned());
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_address = Some("203.0.113.2".to_owned());
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_ok());
}

#[test]
fn validate_accepts_hostname_advertised_address() {
    let mut n1 = node("n1", 0);
    n1.advertised_address = Some("iggy-node-1.example.com".to_owned());
    n1.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, node("n2", 1)]).validate().is_ok());
}

#[test]
fn validate_rejects_malformed_advertised_addresses() {
    let oversized_label = format!("{}.example.com", "a".repeat(64));
    let oversized_hostname = format!("{}example.com", "a.".repeat(130));
    for advertised_address in [
        "",
        " 203.0.113.1",
        "10.0.0.256",
        "192.168.1",
        "example.com:8090",
        "[2001:db8::1]:8090",
        "2001:db8:::1",
        "iggy_node.example.com",
        "-node.example.com",
        "node-.example.com",
        ".example.com",
        "example..com",
        "example.com.",
        "ex\u{e4}mple.com",
        oversized_label.as_str(),
        oversized_hostname.as_str(),
    ] {
        let mut n1 = node("n1", 0);
        n1.advertised_address = Some(advertised_address.to_owned());

        assert!(
            cfg(vec![n1, node("n2", 1)]).validate().is_err(),
            "'{advertised_address}' must be rejected"
        );
    }
}

#[test]
fn validate_rejects_case_variant_hostname_advertised_endpoints() {
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("broker.example.com".to_owned());
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_address = Some("Broker.Example.COM".to_owned());
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_accepts_distinct_hostname_advertised_endpoints() {
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("broker-1.example.com".to_owned());
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_address = Some("broker-2.example.com".to_owned());
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_ok());
}

#[test]
fn validate_accepts_selectors_with_distinct_cidrs() {
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("203.0.113.1".to_owned());
    n1.advertised_addresses = vec![
        selector("10.0.0.0/16", "10.0.0.1"),
        selector("10.0.0.0/8", "broker-1.internal.example"),
    ];
    n1.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, node("n2", 1)]).validate().is_ok());
}

#[test]
fn validate_rejects_malformed_selector_cidr() {
    for client_cidr in ["10.0.0.0", "10.0.0.0/33", "not-a-cidr", ""] {
        let mut n1 = node("n1", 0);
        n1.advertised_addresses = vec![selector(client_cidr, "10.0.0.1")];

        assert!(
            cfg(vec![n1, node("n2", 1)]).validate().is_err(),
            "client_cidr '{client_cidr}' must be rejected"
        );
    }
}

#[test]
fn validate_rejects_malformed_selector_address() {
    for address in ["", "10.0.0.1:8090", "10.0.0.256", "iggy_node"] {
        let mut n1 = node("n1", 0);
        n1.advertised_addresses = vec![selector("10.0.0.0/16", address)];

        assert!(
            cfg(vec![n1, node("n2", 1)]).validate().is_err(),
            "selector address '{address}' must be rejected"
        );
    }
}

#[test]
fn validate_rejects_duplicate_selector_cidr_within_a_node() {
    // `10.0.1.0/16` truncates to `10.0.0.0/16`: the two selectors match
    // the identical client set, so the second could never win LPM.
    let mut n1 = node("n1", 0);
    n1.advertised_addresses = vec![
        selector("10.0.0.0/16", "10.0.0.1"),
        selector("10.0.1.0/16", "10.0.0.2"),
    ];

    assert!(cfg(vec![n1, node("n2", 1)]).validate().is_err());
}

#[test]
fn validate_accepts_selector_count_at_the_cap() {
    let mut n1 = node("n1", 0);
    n1.advertised_addresses = (0..MAX_ADVERTISED_SELECTORS)
        .map(|index| selector(&format!("10.{index}.0.0/16"), &format!("192.0.2.{index}")))
        .collect();

    assert!(cfg(vec![n1, node("n2", 1)]).validate().is_ok());
}

#[test]
fn validate_rejects_selector_count_above_the_cap() {
    // The env-override path stops expanding selector indices at the same
    // ceiling, so a TOML roster exceeding it could never be replicated
    // byte-identically through env vars.
    let mut n1 = node("n1", 0);
    n1.advertised_addresses = (0..=MAX_ADVERTISED_SELECTORS)
        .map(|index| selector(&format!("10.{index}.0.0/16"), &format!("192.0.2.{index}")))
        .collect();

    assert!(cfg(vec![n1, node("n2", 1)]).validate().is_err());
}

#[test]
fn validate_rejects_selector_endpoint_conflict_within_one_cidr() {
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_addresses = vec![selector("10.0.0.0/16", "10.0.7.7")];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_addresses = vec![selector("10.0.0.0/16", "10.0.7.7")];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_accepts_identical_selector_endpoint_across_different_cidrs() {
    // Reusing one host:port across DIFFERENT client networks is the
    // feature (e.g. each network NATs the address to its local node).
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_addresses = vec![selector("10.1.0.0/16", "192.0.2.10")];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_addresses = vec![selector("10.2.0.0/16", "192.0.2.10")];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_ok());
}

#[test]
fn validate_rejects_v4_mapped_v6_selector_cidr_duplicating_its_v4_form() {
    // `::ffff:10.0.0.0/104` canonicalizes to `10.0.0.0/8` (matching how
    // client IPs canonicalize before LPM), so these two selectors match
    // the identical client set.
    let mut n1 = node("n1", 0);
    n1.advertised_addresses = vec![
        selector("10.0.0.0/8", "10.0.0.1"),
        selector("::ffff:10.0.0.0/104", "10.0.0.2"),
    ];

    assert!(cfg(vec![n1, node("n2", 1)]).validate().is_err());
}

#[test]
fn validate_rejects_selector_endpoint_clashing_with_another_nodes_catch_all() {
    // The catch-all matches every client, so a 10.0.0.0/16 client would
    // resolve both nodes to 192.0.2.10:8090.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_addresses = vec![selector("10.0.0.0/16", "192.0.2.10")];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_address = Some("192.0.2.10".to_owned());
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_rejects_selector_endpoint_clashing_with_another_nodes_roster_ip() {
    // Without an advertised_address the roster ip backs the catch-all,
    // so the same cross-set conflict applies to it.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_addresses = vec![selector("10.0.0.0/16", "10.0.0.2")];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_rejects_identical_selector_endpoint_across_nested_cidrs() {
    // LPM runs per node, not cluster-wide: n1 has no longer prefix of
    // its own shadowing the /16 overlap, so a 10.0.0.0/16 client wins
    // n1's /8 and n2's /16, resolving both to 192.0.2.10:8090.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_addresses = vec![selector("10.0.0.0/8", "192.0.2.10")];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_addresses = vec![selector("10.0.0.0/16", "192.0.2.10")];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_accepts_nested_cidr_reuse_shadowed_by_same_node_longer_prefix() {
    // n1's /16 selector shadows its /8 within 10.0.0.0/16, so n1's /8
    // entry wins only 10.0.0.0/8 minus 10.0.0.0/16 - disjoint from n2's
    // /16. No client resolves both nodes to 192.0.2.10:8090.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_addresses = vec![
        selector("10.0.0.0/8", "192.0.2.10"),
        selector("10.0.0.0/16", "192.0.2.20"),
    ];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_addresses = vec![selector("10.0.0.0/16", "192.0.2.10")];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_ok());
}

#[test]
fn validate_rejects_partially_shadowed_nested_cidr_reuse() {
    // n1's /24 shadow carves only part of the /16 overlap: a client in
    // 10.0.0.0/16 outside 10.0.0.0/24 still wins n1's /8 entry and n2's
    // /16 entry, resolving both nodes to 192.0.2.10:8090.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_addresses = vec![
        selector("10.0.0.0/8", "192.0.2.10"),
        selector("10.0.0.0/24", "192.0.2.20"),
    ];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_addresses = vec![selector("10.0.0.0/16", "192.0.2.10")];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_accepts_catch_all_reuse_shadowed_by_same_node_selector() {
    // n1's /16 selector shadows its catch-all within 10.0.0.0/16, so
    // the catch-all never wins a client inside n2's /24. Without the
    // shadow the same pair conflicts (see
    // validate_rejects_selector_endpoint_clashing_with_another_nodes_catch_all).
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("192.0.2.10".to_owned());
    n1.advertised_addresses = vec![selector("10.0.0.0/16", "192.0.2.20")];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_addresses = vec![selector("10.0.0.0/24", "192.0.2.10")];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_ok());
}

#[test]
fn validate_accepts_selector_reusing_a_fully_shadowed_catch_all_address() {
    // n1's selectors cover both address families, so its catch-all wins
    // known peers nowhere; only unknown-peer clients reach it, and they
    // never match n2's selector.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("192.0.2.10".to_owned());
    n1.advertised_addresses = vec![
        selector("0.0.0.0/0", "192.0.2.20"),
        selector("::/0", "192.0.2.30"),
    ];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_addresses = vec![selector("10.0.0.0/16", "192.0.2.10")];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_ok());
}

#[test]
fn validate_accepts_catch_all_spelling_another_nodes_selector_address_when_self_shadowed() {
    // Split-network NAT roster: n2's catch-all spells n1's 10/8 selector
    // address, but n2's own 10/8 selector shadows its catch-all inside
    // 10/8 (outside it n1 serves its own catch-all), so no client
    // resolves both nodes to 192.0.2.10:8090.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_addresses = vec![selector("10.0.0.0/8", "192.0.2.10")];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_address = Some("192.0.2.10".to_owned());
    n2.advertised_addresses = vec![selector("10.0.0.0/8", "192.0.2.20")];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_ok());
}

#[test]
fn validate_rejects_duplicate_catch_all_even_when_fully_shadowed() {
    // A client whose peer address the transport cannot produce always
    // falls to the catch-all, so duplicate catch-all conflict even when
    // selectors cover every known network.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("192.0.2.10".to_owned());
    n1.advertised_addresses = vec![
        selector("0.0.0.0/0", "192.0.2.20"),
        selector("::/0", "192.0.2.30"),
    ];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.advertised_address = Some("192.0.2.10".to_owned());
    n2.advertised_addresses = vec![
        selector("0.0.0.0/0", "192.0.2.40"),
        selector("::/0", "192.0.2.50"),
    ];
    n2.ports.tcp = Some(8090);

    assert!(cfg(vec![n1, n2]).validate().is_err());
}

#[test]
fn validate_accepts_selector_reusing_its_own_nodes_catch_all_address() {
    // Redundant but harmless: within one node the selector and the
    // catch-all cannot resolve a client to two different nodes.
    let mut n1 = node("n1", 0);
    n1.ip = Some("10.0.0.1".to_owned());
    n1.advertised_address = Some("192.0.2.10".to_owned());
    n1.advertised_addresses = vec![selector("10.0.0.0/16", "192.0.2.10")];
    n1.ports.tcp = Some(8090);
    let mut n2 = node("n2", 1);
    n2.ip = Some("10.0.0.2".to_owned());
    n2.ports.tcp = Some(8091);

    assert!(cfg(vec![n1, n2]).validate().is_ok());
}

#[test]
fn validate_rejects_zero_tcp_replica_port() {
    let ports = TransportPorts {
        tcp: None,
        quic: None,
        http: None,
        websocket: None,
        tcp_replica: Some(0),
    };
    let mut n1 = node("n1", 0);
    n1.ports = ports;
    let c = cfg(vec![n1]);
    assert!(c.validate().is_err());
}

#[test]
fn validate_accepts_empty_secret_when_auth_disabled() {
    // Default: no secret, auth off -> legacy mode, must pass.
    let c = cfg(vec![node("n1", 0), node("n2", 1)]);
    assert!(c.validate().is_ok());
}

#[test]
fn validate_rejects_missing_secret_when_auth_enabled() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.enabled = true;
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_short_secret_when_auth_enabled() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.enabled = true;
    c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN - 1);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_short_secret_even_when_auth_disabled() {
    // Typo guard: a configured-but-short key fails even with auth off.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN - 1);
    assert!(c.validate().is_err());
}

#[test]
fn validate_accepts_valid_secret_when_auth_enabled() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.enabled = true;
    c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
    assert!(c.validate().is_ok());
}

#[test]
fn validate_accepts_valid_rotation_window() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.enabled = true;
    c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
    c.auth.previous_shared_secret = "b".repeat(MIN_SHARED_SECRET_LEN);
    assert!(c.validate().is_ok());
}

#[test]
fn validate_rejects_short_previous_secret() {
    // Same typo guard as the primary key.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.enabled = true;
    c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
    c.auth.previous_shared_secret = "b".repeat(MIN_SHARED_SECRET_LEN - 1);
    assert!(c.validate().is_err());
}

#[test]
fn validate_rejects_rotation_window_equal_to_primary() {
    // An identical window is a no-op rotation: the operator rolled the
    // config without changing the key.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.enabled = true;
    c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
    c.auth.previous_shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
    assert!(c.validate().is_err());
}

fn tls_files() -> ClusterTlsConfig {
    ClusterTlsConfig {
        voter_certificate_sha256: vec![],
        enabled: true,
        self_signed: false,
        cert_file: "cert.pem".to_string(),
        key_file: "key.pem".to_string(),
        ca_file: "ca.pem".to_string(),
    }
}

#[test]
fn validate_requires_distinct_certificate_fingerprints_for_every_voter() {
    let mut cluster = cfg(vec![node("n1", 0), node("n2", 1)]);
    cluster.auth.enabled = true;
    cluster.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
    cluster.tls = tls_files();
    for invalid in [
        vec!["11".repeat(32)],
        vec!["aa".repeat(32), "AA".repeat(32)],
        vec!["zz".repeat(32), "bb".repeat(32)],
    ] {
        cluster.tls.voter_certificate_sha256 = invalid;
        assert!(cluster.validate().is_err());
    }
    cluster.tls.voter_certificate_sha256 = vec!["11".repeat(32), "22".repeat(32)];
    assert!(cluster.validate().is_ok());
    cluster.tls.self_signed = true;
    assert!(cluster.validate().is_err());
}

#[test]
fn validate_rejects_tls_ca_mode_with_missing_files() {
    // Auth on so the failure exercises the file check, not the auth gate.
    for missing in ["cert_file", "key_file", "ca_file"] {
        let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
        c.auth.enabled = true;
        c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
        c.tls = tls_files();
        match missing {
            "cert_file" => c.tls.cert_file.clear(),
            "key_file" => c.tls.key_file.clear(),
            _ => c.tls.ca_file.clear(),
        }
        assert!(c.validate().is_err(), "missing {missing} must be rejected");
    }
}

#[test]
fn validate_rejects_tls_self_signed_without_auth() {
    // Accept-any certificate without the PSK handshake = MITM-able.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.tls = ClusterTlsConfig {
        enabled: true,
        self_signed: true,
        ..ClusterTlsConfig::default()
    };
    assert!(c.validate().is_err());
}

#[test]
fn validate_accepts_tls_self_signed_with_auth() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.enabled = true;
    c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
    c.tls = ClusterTlsConfig {
        enabled: true,
        self_signed: true,
        ..ClusterTlsConfig::default()
    };
    assert!(c.validate().is_ok());
}

#[test]
fn validate_rejects_tls_ca_mode_without_auth() {
    // TLS never authenticates the dialer (no client certificates);
    // only the PSK handshake does, so it is mandatory with TLS on.
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.tls = tls_files();
    assert!(c.validate().is_err());
}

#[test]
fn validate_accepts_tls_ca_mode_with_auth() {
    let mut c = cfg(vec![node("n1", 0), node("n2", 1)]);
    c.auth.enabled = true;
    c.auth.shared_secret = "a".repeat(MIN_SHARED_SECRET_LEN);
    c.tls = tls_files();
    assert!(c.validate().is_ok());
}
