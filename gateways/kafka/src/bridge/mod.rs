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

//! Iggy SDK integration layer.
//!
//! Maps Kafka topics to Iggy streams/topics, exposes create-if-missing provisioning and
//! high-watermark lookups, group and translates Iggy errors to Kafka wire error codes. `ListOffsets`,
//! Produce, Fetch, Metadata, `CreateTopics`, `DeleteTopics`, `CreatePartitions`, `OffsetCommit`,
//! `OffsetFetch`, `DescribeConfigs` and `AlterConfigs` call it.

pub mod config;
pub mod error;
pub mod iggy_bridge;
pub mod nodes;
pub mod sign_ins;
pub mod topic_map;
pub mod topic_settings;

pub use config::{
    DEFAULT_FETCH_SLOTS, DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_RECORD_WAITS, IggyBridgeConfig, IggyTls,
    MAX_FETCH_SLOTS, MAX_RECORD_WAITS, ProduceSessionLimits,
};
pub use error::BridgeError;
pub(crate) use iggy_bridge::CommitTopic;
pub use iggy_bridge::{
    CLUSTER_ID_TOPIC, COORDINATOR_LEASE_GROUP, COORDINATOR_LOG_TOPIC, COORDINATOR_OWNER_TOPIC,
    ClusterIdCall, CoordinatorLink, DEFAULT_TOPIC_PARTITIONS, DeletedTopic, IggyBridge,
    KafkaTopicMetadata, LoggedRecord, MAX_TOPIC_PARTITIONS, OFFSET_GROUP_PREFIX, OffsetCalls,
    OffsetGroupListing, OffsetGroupSource, OffsetGroups, OffsetWrite, PartitionBatch,
    PermissionBoard, ProduceTurn, Producer, Reach, ScannedGroups, StreamTopicCache,
    TopicCreationOutcome, TopicLoad, TopicShape, TopicShapes, TopicTarget, UserAccess,
    cluster_id_stream, iggy_producer_id, kafka_producer_id,
};
pub use nodes::KnownNodes;
pub use sign_ins::SignIns;
pub use topic_map::{
    CONSUMER_OFFSETS_IGGY_TOPIC, CONSUMER_OFFSETS_TOPIC, MAX_GEO_KAFKA_TOPIC_NAME_LEN,
    TopicMapping, TopicOverride,
};
pub use topic_settings::{
    CleanupPolicy, KafkaTopicSettings, RetentionBytes, SettingChange, TopicConfigSnapshot,
    TopicConfigUpdate, TopicDefaults,
};
