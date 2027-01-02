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

use configs::server::ServerConfig;
use configs::{ConfigEnvMappings, ConfigProvider, ConfigurationError, TypedEnvProvider};
use configs_derive::ConfigEnv;
use figment::providers::{Format, Toml};
use figment::value::Dict;
use figment::{Figment, Provider};
use serde::{Deserialize, Serialize};
use serial_test::serial;
use std::env;
use std::path::PathBuf;

#[serial]
#[tokio::test]
async fn given_a_removed_memory_pool_when_loading_should_reject_even_a_disabled_pool() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("config.toml");
    std::fs::write(&path, "[memory_pool]\nenabled = false\n").unwrap();

    let provider = ServerConfig::config_provider(&path.to_string_lossy());
    assert!(matches!(
        provider.load_config::<ServerConfig>().await,
        Err(ConfigurationError::InvalidConfigurationValue)
    ));
    assert!(
        ServerConfig::all_env_var_names()
            .iter()
            .all(|name| !name.starts_with("IGGY_MEMORY_POOL_"))
    );
}

#[serial]
#[tokio::test]
#[expect(
    unsafe_code,
    reason = "the tests that write the environment are `#[serial]`, so no `#[serial]` or \
              `#[parallel]` test of this binary runs beside them, and nextest runs every test in \
              its own process"
)]
async fn validate_config_env_override() {
    let expected_http = true;
    let expected_tcp = true;
    let expected_validate_checksum = false;

    unsafe {
        env::set_var("IGGY_HTTP_ENABLED", expected_http.to_string());
        env::set_var("IGGY_TCP_ENABLED", expected_tcp.to_string());
        env::set_var(
            "IGGY_PARTITION_VALIDATE_CHECKSUM",
            expected_validate_checksum.to_string(),
        );
    }

    let config_path = get_root_path().join("../server/config.toml");
    let file_config_provider =
        ServerConfig::config_provider(&config_path.as_path().display().to_string());
    let config: ServerConfig = file_config_provider
        .load_config()
        .await
        .expect("Failed to load config.toml config");

    assert_eq!(config.http.enabled, expected_http);
    assert_eq!(config.tcp.enabled, expected_tcp);
    assert_eq!(
        config.partition.validate_checksum,
        expected_validate_checksum
    );

    unsafe {
        env::remove_var("IGGY_HTTP_ENABLED");
        env::remove_var("IGGY_TCP_ENABLED");
        env::remove_var("IGGY_PARTITION_VALIDATE_CHECKSUM");
    }
}

#[serial]
#[tokio::test]
#[expect(
    unsafe_code,
    reason = "the tests that write the environment are `#[serial]`, so no `#[serial]` or \
              `#[parallel]` test of this binary runs beside them, and nextest runs every test in \
              its own process"
)]
async fn validate_byte_size_leaf_override() {
    // A non-primitive `#[config_env(leaf)]` field reads one env var rather than
    // expanding into member variables. Dropping the attribute would not compile
    // for `IggyByteSize`, so what needs pinning is the value format: the
    // environment carries a raw byte count, not a formatted size string.
    let stream_receive_window_bytes = 8_388_608_u64;
    unsafe {
        env::set_var(
            "IGGY_QUIC_STREAM_RECEIVE_WINDOW",
            stream_receive_window_bytes.to_string(),
        );
    }

    let config_path = get_root_path().join("../server/config.toml");
    let file_config_provider =
        ServerConfig::config_provider(&config_path.as_path().display().to_string());
    let config: ServerConfig = file_config_provider
        .load_config()
        .await
        .expect("Failed to load config.toml config with byte size leaf override");

    assert_eq!(
        config.quic.stream_receive_window.as_bytes_u64(),
        stream_receive_window_bytes
    );

    unsafe {
        env::remove_var("IGGY_QUIC_STREAM_RECEIVE_WINDOW");
    }
}

#[serial]
#[tokio::test]
#[expect(
    unsafe_code,
    reason = "the tests that write the environment are `#[serial]`, so no `#[serial]` or \
              `#[parallel]` test of this binary runs beside them, and nextest runs every test in \
              its own process"
)]
async fn validate_cluster_config_env_override() {
    // Test data for cluster configuration
    let expected_cluster_enabled = true;
    let expected_cluster_name = "test-cluster";

    let expected_node_0_name = "test-node-1";
    let expected_node_0_ip = "192.168.1.100";
    let expected_node_0_replica_id = 0_u8;
    let expected_node_0_tcp = 9090_u16;

    let expected_node_1_name = "test-node-2";
    let expected_node_1_ip = "192.168.1.101";
    let expected_node_1_replica_id = 1_u8;
    let expected_node_1_tcp = 9091_u16;
    let expected_node_1_quic = 9081_u16;
    let expected_node_1_http = 4001_u16;
    let expected_node_1_websocket = 9093_u16;

    let expected_node_2_name = "test-node-3";
    let expected_node_2_ip = "192.168.1.102";
    let expected_node_2_replica_id = 2_u8;
    let expected_node_2_tcp = 9092_u16;
    let expected_node_2_quic = 9082_u16;
    let expected_node_2_http = 4002_u16;
    let expected_node_2_websocket = 9094_u16;

    unsafe {
        env::set_var("IGGY_CLUSTER_ENABLED", expected_cluster_enabled.to_string());
        env::set_var("IGGY_CLUSTER_NAME", expected_cluster_name);

        env::set_var("IGGY_CLUSTER_NODES_0_NAME", expected_node_0_name);
        env::set_var("IGGY_CLUSTER_NODES_0_IP", expected_node_0_ip);
        env::set_var(
            "IGGY_CLUSTER_NODES_0_REPLICA_ID",
            expected_node_0_replica_id.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_0_PORTS_TCP",
            expected_node_0_tcp.to_string(),
        );

        env::set_var("IGGY_CLUSTER_NODES_1_NAME", expected_node_1_name);
        env::set_var("IGGY_CLUSTER_NODES_1_IP", expected_node_1_ip);
        env::set_var(
            "IGGY_CLUSTER_NODES_1_REPLICA_ID",
            expected_node_1_replica_id.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_1_PORTS_TCP",
            expected_node_1_tcp.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_1_PORTS_QUIC",
            expected_node_1_quic.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_1_PORTS_HTTP",
            expected_node_1_http.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_1_PORTS_WEBSOCKET",
            expected_node_1_websocket.to_string(),
        );

        env::set_var("IGGY_CLUSTER_NODES_2_NAME", expected_node_2_name);
        env::set_var("IGGY_CLUSTER_NODES_2_IP", expected_node_2_ip);
        env::set_var(
            "IGGY_CLUSTER_NODES_2_REPLICA_ID",
            expected_node_2_replica_id.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_2_PORTS_TCP",
            expected_node_2_tcp.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_2_PORTS_QUIC",
            expected_node_2_quic.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_2_PORTS_HTTP",
            expected_node_2_http.to_string(),
        );
        env::set_var(
            "IGGY_CLUSTER_NODES_2_PORTS_WEBSOCKET",
            expected_node_2_websocket.to_string(),
        );
    }

    let config_path = get_root_path().join("../server/config.toml");
    let file_config_provider =
        ServerConfig::config_provider(&config_path.as_path().display().to_string());
    let config: ServerConfig = file_config_provider
        .load_config()
        .await
        .expect("Failed to load config.toml config with cluster env overrides");

    assert_eq!(config.cluster.enabled, expected_cluster_enabled);
    assert_eq!(config.cluster.name, expected_cluster_name);
    assert_eq!(
        config.cluster.nodes.len(),
        3,
        "Should have 3 cluster nodes from environment variables"
    );

    assert_eq!(config.cluster.nodes[0].name, expected_node_0_name);
    assert_eq!(
        config.cluster.nodes[0].ip.as_deref(),
        Some(expected_node_0_ip)
    );
    assert_eq!(
        config.cluster.nodes[0].replica_id,
        expected_node_0_replica_id
    );
    assert_eq!(config.cluster.nodes[0].ports.tcp, Some(expected_node_0_tcp));

    assert_eq!(config.cluster.nodes[1].name, expected_node_1_name);
    assert_eq!(
        config.cluster.nodes[1].ip.as_deref(),
        Some(expected_node_1_ip)
    );
    assert_eq!(
        config.cluster.nodes[1].replica_id,
        expected_node_1_replica_id
    );
    assert_eq!(config.cluster.nodes[1].ports.tcp, Some(expected_node_1_tcp));
    assert_eq!(
        config.cluster.nodes[1].ports.quic,
        Some(expected_node_1_quic)
    );
    assert_eq!(
        config.cluster.nodes[1].ports.http,
        Some(expected_node_1_http)
    );
    assert_eq!(
        config.cluster.nodes[1].ports.websocket,
        Some(expected_node_1_websocket)
    );

    assert_eq!(config.cluster.nodes[2].name, expected_node_2_name);
    assert_eq!(
        config.cluster.nodes[2].ip.as_deref(),
        Some(expected_node_2_ip)
    );
    assert_eq!(
        config.cluster.nodes[2].replica_id,
        expected_node_2_replica_id
    );
    assert_eq!(config.cluster.nodes[2].ports.tcp, Some(expected_node_2_tcp));
    assert_eq!(
        config.cluster.nodes[2].ports.quic,
        Some(expected_node_2_quic)
    );
    assert_eq!(
        config.cluster.nodes[2].ports.http,
        Some(expected_node_2_http)
    );
    assert_eq!(
        config.cluster.nodes[2].ports.websocket,
        Some(expected_node_2_websocket)
    );

    unsafe {
        env::remove_var("IGGY_CLUSTER_ENABLED");
        env::remove_var("IGGY_CLUSTER_NAME");
        for idx in 0..=2 {
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_NAME"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_IP"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_REPLICA_ID"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_PORTS_TCP"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_PORTS_QUIC"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_PORTS_HTTP"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_PORTS_WEBSOCKET"));
        }
    }
}

#[serial]
#[tokio::test]
#[expect(
    unsafe_code,
    reason = "the tests that write the environment are `#[serial]`, so no `#[serial]` or \
              `#[parallel]` test of this binary runs beside them, and nextest runs every test in \
              its own process"
)]
async fn validate_four_node_cluster_config_env_override() {
    let expected_cluster_enabled = true;
    let expected_cluster_name = "test-4node-cluster";

    let nodes = [
        (
            "node-1", "10.0.0.1", 0_u8, 8090_u16, 8080_u16, 3000_u16, 8091_u16,
        ),
        (
            "node-2", "10.0.0.2", 1_u8, 8092_u16, 8082_u16, 3002_u16, 8093_u16,
        ),
        (
            "node-3", "10.0.0.3", 2_u8, 8094_u16, 8084_u16, 3004_u16, 8095_u16,
        ),
    ];
    let sparse_name = "node-4";
    let sparse_hostname = "TRUE";
    let sparse_replica_id = 3_u8;
    let sparse_tcp = 8096_u16;
    let sparse_http = 3006_u16;

    unsafe {
        env::set_var("IGGY_CLUSTER_ENABLED", expected_cluster_enabled.to_string());
        env::set_var("IGGY_CLUSTER_NAME", expected_cluster_name);

        for (idx, (name, ip, replica_id, tcp, quic, http, websocket)) in nodes.iter().enumerate() {
            env::set_var(format!("IGGY_CLUSTER_NODES_{idx}_NAME"), name);
            env::set_var(format!("IGGY_CLUSTER_NODES_{idx}_IP"), ip);
            env::set_var(
                format!("IGGY_CLUSTER_NODES_{idx}_REPLICA_ID"),
                replica_id.to_string(),
            );
            env::set_var(
                format!("IGGY_CLUSTER_NODES_{idx}_PORTS_TCP"),
                tcp.to_string(),
            );
            env::set_var(
                format!("IGGY_CLUSTER_NODES_{idx}_PORTS_QUIC"),
                quic.to_string(),
            );
            env::set_var(
                format!("IGGY_CLUSTER_NODES_{idx}_PORTS_HTTP"),
                http.to_string(),
            );
            env::set_var(
                format!("IGGY_CLUSTER_NODES_{idx}_PORTS_WEBSOCKET"),
                websocket.to_string(),
            );
        }

        // 4th node intentionally omits QUIC and WebSocket to exercise the
        // defaults-applied-at-runtime path.
        env::set_var("IGGY_CLUSTER_NODES_3_NAME", sparse_name);
        env::set_var("IGGY_CLUSTER_NODES_3_HOSTNAME", sparse_hostname);
        env::set_var(
            "IGGY_CLUSTER_NODES_3_REPLICA_ID",
            sparse_replica_id.to_string(),
        );
        env::set_var("IGGY_CLUSTER_NODES_3_PORTS_TCP", sparse_tcp.to_string());
        env::set_var("IGGY_CLUSTER_NODES_3_PORTS_HTTP", sparse_http.to_string());
    }

    let config_path = get_root_path().join("../server/config.toml");
    let file_config_provider =
        ServerConfig::config_provider(&config_path.as_path().display().to_string());
    let config: ServerConfig = file_config_provider
        .load_config()
        .await
        .expect("Failed to load config.toml config with 4-node cluster env overrides");

    assert_eq!(config.cluster.enabled, expected_cluster_enabled);
    assert_eq!(config.cluster.name, expected_cluster_name);
    assert_eq!(
        config.cluster.nodes.len(),
        4,
        "Should have 4 cluster nodes from environment variables"
    );

    for (idx, (name, ip, replica_id, tcp, quic, http, websocket)) in nodes.iter().enumerate() {
        assert_eq!(config.cluster.nodes[idx].name, *name);
        assert_eq!(config.cluster.nodes[idx].ip.as_deref(), Some(*ip));
        assert_eq!(config.cluster.nodes[idx].replica_id, *replica_id);
        assert_eq!(config.cluster.nodes[idx].ports.tcp, Some(*tcp));
        assert_eq!(config.cluster.nodes[idx].ports.quic, Some(*quic));
        assert_eq!(config.cluster.nodes[idx].ports.http, Some(*http));
        assert_eq!(config.cluster.nodes[idx].ports.websocket, Some(*websocket));
    }

    // Sparse node: TCP and HTTP set, QUIC and WebSocket unset.
    assert_eq!(config.cluster.nodes[3].name, sparse_name);
    assert_eq!(config.cluster.nodes[3].ip, None);
    assert_eq!(
        config.cluster.nodes[3].hostname.as_deref(),
        Some(sparse_hostname)
    );
    assert_eq!(config.cluster.nodes[3].replica_id, sparse_replica_id);
    assert_eq!(config.cluster.nodes[3].ports.tcp, Some(sparse_tcp));
    assert_eq!(
        config.cluster.nodes[3].ports.quic, None,
        "QUIC port should be None (default applied at runtime)"
    );
    assert_eq!(config.cluster.nodes[3].ports.http, Some(sparse_http));
    assert_eq!(
        config.cluster.nodes[3].ports.websocket, None,
        "WebSocket port should be None (default applied at runtime)"
    );

    unsafe {
        env::remove_var("IGGY_CLUSTER_ENABLED");
        env::remove_var("IGGY_CLUSTER_NAME");
        env::remove_var("IGGY_CLUSTER_NODES_3_HOSTNAME");
        for idx in 0..=3 {
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_NAME"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_IP"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_REPLICA_ID"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_PORTS_TCP"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_PORTS_QUIC"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_PORTS_HTTP"));
            env::remove_var(format!("IGGY_CLUSTER_NODES_{idx}_PORTS_WEBSOCKET"));
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, ConfigEnv)]
#[config_env(tag = "config_type")]
#[serde(tag = "config_type", rename_all = "lowercase")]
enum TestTaggedEnum {
    Local(TestLocalConfig),
    Http(TestHttpConfig),
}

#[derive(Debug, Default, Clone, Deserialize, Serialize, ConfigEnv)]
#[serde(default)]
struct TestLocalConfig {
    pub config_dir: String,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize, ConfigEnv)]
#[serde(default)]
struct TestHttpConfig {
    pub base_url: String,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize, ConfigEnv)]
#[config_env(prefix = "TEST_")]
#[serde(default)]
struct TestRootConfig {
    pub name: String,
    pub nested: TestTaggedEnum,
}

impl Default for TestTaggedEnum {
    fn default() -> Self {
        Self::Local(TestLocalConfig::default())
    }
}

#[test]
fn validate_tagged_enum_generates_tag_mapping() {
    let mappings = TestTaggedEnum::env_mappings();

    let has_config_type_mapping = mappings
        .iter()
        .any(|m| m.config_path == "config_type" && m.env_name == "CONFIG_TYPE");

    assert!(
        has_config_type_mapping,
        "Expected env mapping for 'config_type' tag field, but found: {:?}",
        mappings
            .iter()
            .map(|m| format!("{}={}", m.env_name, m.config_path))
            .collect::<Vec<_>>()
    );
}

#[test]
fn validate_nested_tagged_enum_has_prefixed_tag_mapping() {
    let mappings = TestRootConfig::env_mappings();

    println!("All mappings for TestRootConfig:");
    for m in mappings {
        println!("  {} -> {}", m.env_name, m.config_path);
    }

    let has_nested_config_type = mappings
        .iter()
        .any(|m| m.config_path == "nested.config_type" && m.env_name == "TEST_NESTED_CONFIG_TYPE");

    assert!(
        has_nested_config_type,
        "Expected nested tag mapping 'TEST_NESTED_CONFIG_TYPE' -> 'nested.config_type', but found: {:?}",
        mappings
            .iter()
            .map(|m| format!("{}={}", m.env_name, m.config_path))
            .collect::<Vec<_>>()
    );
}

#[serial]
#[tokio::test]
#[expect(
    unsafe_code,
    reason = "the tests that write the environment are `#[serial]`, so no `#[serial]` or \
              `#[parallel]` test of this binary runs beside them, and nextest runs every test in \
              its own process"
)]
async fn validate_tagged_enum_deserialization_with_figment() {
    struct TestEnvProvider;
    impl Provider for TestEnvProvider {
        fn metadata(&self) -> figment::Metadata {
            figment::Metadata::named("test-env")
        }
        fn data(&self) -> Result<figment::value::Map<figment::Profile, Dict>, figment::Error> {
            let provider: TypedEnvProvider<TestRootConfig> = TypedEnvProvider::from_config("TEST_");
            provider.data()
        }
    }

    // TOML with "local" variant (mirrors runtime/config.toml in apache/iggy-connectors)
    let toml_content = r#"
        [nested]
        config_type = "local"
        config_dir = "/some/path"
    "#;

    unsafe {
        env::set_var("TEST_NESTED_CONFIG_TYPE", "http");
        env::set_var("TEST_NESTED_BASE_URL", "http://example.com");
    }

    let config_result: Result<TestRootConfig, figment::Error> = Figment::new()
        .merge(Toml::string(toml_content))
        .merge(TestEnvProvider)
        .extract();

    unsafe {
        env::remove_var("TEST_NESTED_CONFIG_TYPE");
        env::remove_var("TEST_NESTED_BASE_URL");
    }

    match config_result {
        Ok(config) => {
            println!("Config loaded successfully: {config:?}");
            match config.nested {
                TestTaggedEnum::Http(http) => {
                    assert_eq!(http.base_url, "http://example.com");
                }
                TestTaggedEnum::Local(_) => {
                    panic!("Expected Http variant but got Local");
                }
            }
        }
        Err(e) => {
            panic!("Failed to load config: {e}");
        }
    }
}

#[test]
fn debug_print_test_root_config_mappings() {
    println!("\n=== TestRootConfig env_mappings() ===");
    for m in TestRootConfig::env_mappings() {
        println!("  {} -> {}", m.env_name, m.config_path);
    }

    println!("\n=== TestTaggedEnum env_mappings() ===");
    for m in TestTaggedEnum::env_mappings() {
        println!("  {} -> {}", m.env_name, m.config_path);
    }

    let has_tag = TestRootConfig::env_mappings()
        .iter()
        .any(|m| m.env_name == "TEST_NESTED_CONFIG_TYPE" && m.config_path == "nested.config_type");
    assert!(
        has_tag,
        "Missing TEST_NESTED_CONFIG_TYPE -> nested.config_type mapping"
    );
}

fn get_root_path() -> PathBuf {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR not set!");
    PathBuf::from(manifest_dir)
}
