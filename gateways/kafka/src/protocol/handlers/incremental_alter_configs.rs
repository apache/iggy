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

//! `IncrementalAlterConfigs` (API key 44).
//!
//! `kafka-configs --alter` on a topic has sent this key since Kafka 2.5. `AlterConfigs` (33)
//! comes from Java `Admin.alterConfigs` before 4.0, which removed it, and from other clients'
//! non-incremental alter calls such as librdkafka's `rd_kafka_AlterConfigs`. Each entry carries
//! one operation on one key, where 33 carries a whole new set. Both end in the same write of the
//! topic's `message_expiry` and `max_topic_size`, behind the same checks. See `docs/CONFIGS.md`.

use std::collections::HashSet;

use bytes::Bytes;
use kafka_protocol::messages::IncrementalAlterConfigsRequest;
use kafka_protocol::messages::incremental_alter_configs_request::AlterConfigsResource;
use kafka_protocol::messages::incremental_alter_configs_response::{
    AlterConfigsResourceResponse, IncrementalAlterConfigsResponse,
};
use kafka_protocol::protocol::StrBytes;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::auth::AuthenticatedPrincipal;
use crate::bridge::topic_map::validate_kafka_topic_name;
use crate::bridge::{IggyBridge, StreamTopicCache, TopicLoad};
use crate::protocol::api::{
    API_KEY_INCREMENTAL_ALTER_CONFIGS, ApiVersionRange, ERROR_INVALID_CONFIG,
    ERROR_INVALID_REQUEST, ERROR_INVALID_TOPIC_EXCEPTION, ERROR_NONE, ERROR_NOT_CONTROLLER,
    ERROR_POLICY_VIOLATION, ERROR_REQUEST_TIMED_OUT, ERROR_UNKNOWN_TOPIC_OR_PARTITION,
    GatewayState, HandleOutcome, REQUEST_DEADLINE,
};
use crate::protocol::bounds_guard::validate_incremental_alter_configs_shape;
use crate::protocol::handlers::topic_config::keys::ConfigContext;
use crate::protocol::handlers::topic_config::{
    ONLY_TOPIC_RESOURCES, RESOURCE_TYPE_TOPIC, alter_denial, bridge_failure, incremental_ops,
    is_alter_denied, is_duplicate, name_reason, plan_incremental, topic_cap_and_duplicates,
    topic_cap_message, write_alter,
};
use crate::protocol::handlers::{
    decode_guarded, encode_message, is_supported_version, log_undecoded_admin_request,
    respond_or_close, unsupported_version_response,
};

pub(crate) const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_INCREMENTAL_ALTER_CONFIGS,
    min_version: 0,
    max_version: 1,
};

const API_NAME: &str = "IncrementalAlterConfigs";

/// Kafka's own text for a topic that more than one resource of the request names.
const DUPLICATE_RESOURCE: &str = "Each resource must appear at most once.";

/// Answers one `IncrementalAlterConfigs` request: applies each operation to the stored settings of
/// the named topic.
///
/// A `principal` without Iggy's `manage_topics` is refused every resource. `None`, on a listener
/// that authenticates no one, is not checked.
pub async fn handle(
    state: &GatewayState,
    principal: Option<&AuthenticatedPrincipal>,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    if !is_supported_version(API_KEY_INCREMENTAL_ALTER_CONFIGS, api_version) {
        return unsupported_version_response(
            API_KEY_INCREMENTAL_ALTER_CONFIGS,
            api_version,
            |version| encode_error_response(version, ERROR_INVALID_REQUEST),
        );
    }

    let req = match decode_guarded::<IncrementalAlterConfigsRequest>(
        api_version,
        body,
        |version, body| {
            validate_incremental_alter_configs_shape(version, body, state.max_frame_size)
        },
    ) {
        Ok(req) => req,
        Err(error) => {
            log_undecoded_admin_request(
                "IncrementalAlterConfigs",
                "one INVALID_REQUEST result for a resource with an empty name",
                &error,
            );
            return respond_or_close(
                encode_error_response(api_version, ERROR_INVALID_REQUEST),
                API_NAME,
            );
        }
    };

    // Authorization and the cap come before the bridge-availability stub: neither depends on
    // the controller being reachable.
    //
    // Kafka's `ControllerApis.handleIncrementalAlterConfigs` order: a repeated topic is answered
    // before the authorization looks at the rest.
    let cap = state.max_topics_per_admin_request;
    let (exceeds_cap, duplicate_names) = topic_cap_and_duplicates(&req.resources, cap);
    if let Some(responses) = authorize(principal, &req.resources, &duplicate_names) {
        return respond_or_close(
            encode_message(&response(responses), api_version, 256),
            API_NAME,
        );
    }
    if exceeds_cap {
        let message = StrBytes::from(topic_cap_message(API_NAME, cap));
        tracing::warn!(
            max = cap,
            "IncrementalAlterConfigs request addresses too many distinct topics; rejecting. \
             IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST raises the cap"
        );
        let responses = req
            .resources
            .iter()
            .map(|resource| resource_error(resource, ERROR_POLICY_VIOLATION, Some(message.clone())))
            .collect();
        return respond_or_close(
            encode_message(&response(responses), api_version, 256),
            API_NAME,
        );
    }

    let Some(bridge) = &state.bridge else {
        let responses = req
            .resources
            .iter()
            .map(|resource| resource_error(resource, ERROR_NOT_CONTROLLER, None))
            .collect();
        return respond_or_close(
            encode_message(&response(responses), api_version, 256),
            API_NAME,
        );
    };

    let deadline = Instant::now() + REQUEST_DEADLINE;
    let alter = Alter {
        bridge,
        partition_growth: &state.partition_growth,
        context: ConfigContext::of(bridge, state.max_frame_size),
        deadline,
    };
    let responses = alter_all(&alter, &req, &duplicate_names).await;
    respond_or_close(
        encode_message(&response(responses), api_version, 256),
        API_NAME,
    )
}

/// Denies every resource when [`is_alter_denied`] says `principal` may not alter topic
/// configuration. A topic in `duplicate_names` gets `INVALID_REQUEST`, as for a principal that may.
fn authorize(
    principal: Option<&AuthenticatedPrincipal>,
    resources: &[AlterConfigsResource],
    duplicate_names: &HashSet<&str>,
) -> Option<Vec<AlterConfigsResourceResponse>> {
    if !is_alter_denied(principal, API_NAME) {
        return None;
    }
    Some(
        resources
            .iter()
            .map(|resource| {
                if is_duplicate(resource, duplicate_names) {
                    return duplicate_error(resource);
                }
                let (error_code, message) = alter_denial(resource.resource_type);
                resource_error(
                    resource,
                    error_code,
                    Some(StrBytes::from_static_str(message)),
                )
            })
            .collect(),
    )
}

/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_error_response(version: i16, error_code: i16) -> crate::error::Result<Bytes> {
    let responses = vec![
        AlterConfigsResourceResponse::default()
            .with_error_code(error_code)
            .with_error_message(None)
            .with_resource_type(RESOURCE_TYPE_TOPIC)
            .with_resource_name(StrBytes::from_static_str("")),
    ];
    encode_message(&response(responses), version, 128)
}

fn response(responses: Vec<AlterConfigsResourceResponse>) -> IncrementalAlterConfigsResponse {
    IncrementalAlterConfigsResponse::default()
        .with_throttle_time_ms(0)
        .with_responses(responses)
}

/// What every resource of one request alters through.
struct Alter<'a> {
    bridge: &'a IggyBridge,
    partition_growth: &'a Mutex<()>,
    context: ConfigContext<'a>,
    deadline: Instant,
}

async fn alter_all(
    alter: &Alter<'_>,
    req: &IncrementalAlterConfigsRequest,
    duplicate_names: &HashSet<&str>,
) -> Vec<AlterConfigsResourceResponse> {
    let deadline = alter.deadline;
    let mut cache = StreamTopicCache::default();
    let mut responses = Vec::with_capacity(req.resources.len());
    let mut deadline_exceeded = false;
    for resource in &req.resources {
        if is_duplicate(resource, duplicate_names) {
            responses.push(duplicate_error(resource));
            continue;
        }
        if deadline_exceeded || Instant::now() >= deadline {
            if !deadline_exceeded {
                deadline_exceeded = true;
                tracing::warn!(
                    "IncrementalAlterConfigs deadline passed; answering remaining resources \
                     retriable instead of starting new Iggy calls"
                );
            }
            responses.push(resource_error(resource, ERROR_REQUEST_TIMED_OUT, None));
            continue;
        }

        let result = alter_one(alter, &mut cache, resource, req.validate_only).await;
        if Instant::now() >= deadline {
            deadline_exceeded = true;
        }
        responses.push(result);
    }
    responses
}

async fn alter_one(
    alter: &Alter<'_>,
    cache: &mut StreamTopicCache,
    resource: &AlterConfigsResource,
    validate_only: bool,
) -> AlterConfigsResourceResponse {
    let (bridge, deadline) = (alter.bridge, alter.deadline);
    if resource.resource_type != RESOURCE_TYPE_TOPIC {
        return resource_error(
            resource,
            ERROR_INVALID_REQUEST,
            Some(StrBytes::from_static_str(ONLY_TOPIC_RESOURCES)),
        );
    }
    let name = resource.resource_name.as_str();
    if let Err(error) = validate_kafka_topic_name("kafka_topic", name) {
        return resource_error(
            resource,
            ERROR_INVALID_TOPIC_EXCEPTION,
            Some(StrBytes::from(name_reason(&error))),
        );
    }

    // Request faults need no Iggy call, so they are answered before the topic lookup. Config
    // faults come after it, as in `AlterConfigs`: a missing topic is never `INVALID_CONFIG`.
    let ops = match incremental_ops(resource.configs.iter().map(|config| {
        (
            config.name.as_str(),
            config.config_operation,
            config.value.as_ref().map(StrBytes::as_str),
        )
    })) {
        Ok(ops) => ops,
        Err(fault) => {
            return resource_error(
                resource,
                ERROR_INVALID_REQUEST,
                Some(StrBytes::from(fault.message())),
            );
        }
    };

    // Before the lookup, so `validate_only` answers as the alter itself does.
    if let Err(error) = bridge.refuse_internal(name) {
        let (code, message) = bridge_failure(&error, API_NAME, "altering");
        return resource_error(resource, code, message);
    }

    let snapshot = match cache.lookup(bridge, name, deadline, API_NAME).await {
        TopicLoad::Found(topic) => *topic,
        TopicLoad::Missing => {
            return resource_error(resource, ERROR_UNKNOWN_TOPIC_OR_PARTITION, None);
        }
        TopicLoad::Failed(error) => {
            let (code, message) = bridge_failure(error, API_NAME, "altering");
            return resource_error(resource, code, message);
        }
        TopicLoad::NotStarted | TopicLoad::TimedOut => {
            return resource_error(resource, ERROR_REQUEST_TIMED_OUT, None);
        }
    };

    let update = match plan_incremental(&ops, &snapshot, &alter.context) {
        Ok(update) => update,
        Err(fault) => {
            return resource_error(
                resource,
                ERROR_INVALID_CONFIG,
                Some(StrBytes::from(fault.message())),
            );
        }
    };
    if validate_only {
        return resource_error(resource, ERROR_NONE, None);
    }
    let (code, message) = write_alter(
        bridge,
        alter.partition_growth,
        name,
        update,
        |topic| plan_incremental(&ops, topic, &alter.context),
        deadline,
        API_NAME,
    )
    .await;
    resource_error(resource, code, message)
}

/// The answer to each occurrence of a topic that the request repeats.
fn duplicate_error(resource: &AlterConfigsResource) -> AlterConfigsResourceResponse {
    resource_error(
        resource,
        ERROR_INVALID_REQUEST,
        Some(StrBytes::from_static_str(DUPLICATE_RESOURCE)),
    )
}

fn resource_error(
    resource: &AlterConfigsResource,
    error_code: i16,
    error_message: Option<StrBytes>,
) -> AlterConfigsResourceResponse {
    AlterConfigsResourceResponse::default()
        .with_error_code(error_code)
        .with_error_message(error_message)
        .with_resource_type(resource.resource_type)
        .with_resource_name(resource.resource_name.clone())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::protocol::acl::PrincipalPermissions;
    use crate::protocol::api::{
        ERROR_CLUSTER_AUTHORIZATION_FAILED, ERROR_GROUP_AUTHORIZATION_FAILED,
        ERROR_TOPIC_AUTHORIZATION_FAILED,
    };

    fn principal(manage_topics: bool, permissions_known: bool) -> AuthenticatedPrincipal {
        AuthenticatedPrincipal {
            username: "alice".to_string(),
            user: None,
            permissions: PrincipalPermissions {
                manage_topics,
                ..PrincipalPermissions::default()
            },
            topic_reads: Arc::default(),
            permissions_known,
            cached_login: None,
        }
    }

    fn resource(name: &str) -> AlterConfigsResource {
        AlterConfigsResource::default()
            .with_resource_type(RESOURCE_TYPE_TOPIC)
            .with_resource_name(StrBytes::from(name.to_string()))
    }

    #[test]
    fn no_principal_is_not_gated() {
        assert!(authorize(None, &[resource("orders")], &HashSet::new()).is_none());
    }

    #[test]
    fn a_principal_with_manage_topics_is_allowed() {
        let principal = principal(true, true);
        assert!(authorize(Some(&principal), &[resource("orders")], &HashSet::new()).is_none());
    }

    #[test]
    fn a_principal_without_manage_topics_is_denied_every_resource() {
        let principal = principal(false, true);
        let responses = authorize(
            Some(&principal),
            &[resource("orders"), resource("payments")],
            &HashSet::new(),
        )
        .expect("denied");
        assert_eq!(responses.len(), 2);
        assert!(
            responses
                .iter()
                .all(|r| r.error_code == ERROR_TOPIC_AUTHORIZATION_FAILED)
        );
    }

    /// The code names the kind of resource, as in Kafka (`ControllerApis.authorizeAlterResource`).
    #[test]
    fn given_a_denied_principal_should_answer_the_code_of_each_resource_type() {
        const BROKER: i8 = 4;
        const BROKER_LOGGER: i8 = 8;
        const CLIENT_METRICS: i8 = 16;
        const GROUP: i8 = 32;
        const UNKNOWN: i8 = 99;
        let principal = principal(false, true);
        let resources: Vec<_> = [
            RESOURCE_TYPE_TOPIC,
            BROKER,
            BROKER_LOGGER,
            CLIENT_METRICS,
            GROUP,
            UNKNOWN,
        ]
        .into_iter()
        .map(|resource_type| resource("1").with_resource_type(resource_type))
        .collect();

        let responses = authorize(Some(&principal), &resources, &HashSet::new()).expect("denied");
        assert_eq!(
            responses.iter().map(|r| r.error_code).collect::<Vec<_>>(),
            [
                ERROR_TOPIC_AUTHORIZATION_FAILED,
                ERROR_CLUSTER_AUTHORIZATION_FAILED,
                ERROR_CLUSTER_AUTHORIZATION_FAILED,
                ERROR_CLUSTER_AUTHORIZATION_FAILED,
                ERROR_GROUP_AUTHORIZATION_FAILED,
                ERROR_INVALID_REQUEST
            ]
        );
    }

    #[test]
    fn given_a_denied_principal_when_a_topic_repeats_should_answer_42_for_it() {
        let principal = principal(false, true);
        let resources = [resource("orders"), resource("payments"), resource("orders")];
        let (_, duplicate_names) = topic_cap_and_duplicates(&resources, 100);

        let responses = authorize(Some(&principal), &resources, &duplicate_names).expect("denied");
        assert_eq!(
            responses.iter().map(|r| r.error_code).collect::<Vec<_>>(),
            [
                ERROR_INVALID_REQUEST,
                ERROR_TOPIC_AUTHORIZATION_FAILED,
                ERROR_INVALID_REQUEST
            ]
        );
        assert_eq!(
            responses[0].error_message.as_deref(),
            Some(DUPLICATE_RESOURCE)
        );
    }

    #[test]
    fn unread_permissions_fail_closed() {
        let principal = principal(true, false);
        let responses =
            authorize(Some(&principal), &[resource("orders")], &HashSet::new()).expect("denied");
        assert_eq!(responses[0].error_code, ERROR_TOPIC_AUTHORIZATION_FAILED);
    }
}
