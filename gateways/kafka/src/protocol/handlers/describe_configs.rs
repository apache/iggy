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

//! `DescribeConfigs` (API key 32).
//!
//! A topic reports every key of Kafka 4.4 except `cleanup.policy`: the three keys Iggy stores,
//! what the gateway applies for some others, and Kafka's default for the rest. It also reports
//! `iggy.topic.type`, which Kafka does not have. A broker reports a fixed set for this gateway. See
//! `topic_config::keys` and `docs/CONFIGS.md`.

use std::collections::HashSet;

use bytes::Bytes;
use kafka_protocol::messages::DescribeConfigsRequest;
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResponse, DescribeConfigsResult,
    DescribeConfigsSynonym,
};
use kafka_protocol::protocol::{Encodable, StrBytes};
use tokio::time::Instant;

use crate::bridge::topic_map::validate_kafka_topic_name;
use crate::bridge::{IggyBridge, StreamTopicCache, TopicLoad};
use crate::protocol::api::{
    API_KEY_DESCRIBE_CONFIGS, ApiVersionRange, ERROR_INVALID_CONFIG, ERROR_INVALID_REQUEST,
    ERROR_INVALID_TOPIC_EXCEPTION, ERROR_NONE, ERROR_NOT_CONTROLLER, ERROR_POLICY_VIOLATION,
    ERROR_REQUEST_TIMED_OUT, ERROR_UNKNOWN_TOPIC_OR_PARTITION, GatewayState, HandleOutcome,
    REQUEST_DEADLINE,
};
use crate::protocol::bounds_guard::validate_describe_configs_shape;
use crate::protocol::handlers::topic_config::keys::{
    BrokerContext, ConfigContext, ConfigEntry, broker_entries, topic_entries,
};
use crate::protocol::handlers::topic_config::{
    DescribedResources, RESOURCE_TYPE_BROKER, RESOURCE_TYPE_TOPIC, bridge_failure,
    describe_cap_message, name_reason,
};
use crate::protocol::handlers::{
    decode_guarded, encode_message, is_supported_version, log_undecoded_admin_request,
    respond_or_close, unsupported_version_response,
};
use crate::protocol::header::response_header_version;
use crate::protocol::wire_len::kafka_compact_prefix;

pub(crate) const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_DESCRIBE_CONFIGS,
    min_version: 1,
    max_version: 4,
};

const ONLY_TOPIC_AND_BROKER_RESOURCES: &str = "only topic and broker resources are supported";

/// Answers one `DescribeConfigs` request: the settings of each named topic, or the fixed set of
/// this broker.
pub async fn handle(state: &GatewayState, api_version: i16, body: Bytes) -> HandleOutcome {
    if !is_supported_version(API_KEY_DESCRIBE_CONFIGS, api_version) {
        return unsupported_version_response(API_KEY_DESCRIBE_CONFIGS, api_version, |version| {
            encode_error_response(version, ERROR_INVALID_REQUEST)
        });
    }

    let req = match decode_guarded::<DescribeConfigsRequest>(api_version, body, |version, body| {
        validate_describe_configs_shape(version, body, state.max_frame_size)
    }) {
        Ok(req) => req,
        Err(error) => {
            log_undecoded_admin_request(
                "DescribeConfigs",
                "one INVALID_REQUEST result for a resource with an empty name",
                &error,
            );
            return respond_or_close(
                encode_error_response(api_version, ERROR_INVALID_REQUEST),
                "DescribeConfigs",
            );
        }
    };

    // Checked before the bridge-availability stub, not inside `describe_all`: the cap is a
    // request-shape policy, not a controller-availability one, and a check that only runs once
    // the bridge is up is never exercised by a serverless/stub test.
    let cap = state.max_topics_per_admin_request;
    let described = DescribedResources::from(req.resources.as_slice());
    if described.answers() > cap {
        tracing::warn!(
            answers = described.answers(),
            max = cap,
            "DescribeConfigs request asks for too many resources; rejecting. \
             IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST raises the cap"
        );
        let mut budget = ResponseBudget::new(
            api_version,
            state.max_frame_size,
            &req.resources,
            describe_cap_message(cap),
        );
        let results = req
            .resources
            .iter()
            .map(|resource| budget.refuse(resource))
            .collect();
        return respond_or_close(
            encode_message(&response(results), api_version, 256),
            "DescribeConfigs",
        );
    }

    let Some(bridge) = &state.bridge else {
        let results = req
            .resources
            .iter()
            .map(|resource| resource_error(resource, ERROR_NOT_CONTROLLER, None, Vec::new()))
            .collect();
        return respond_or_close(
            encode_message(&response(results), api_version, 256),
            "DescribeConfigs",
        );
    };

    let broker = BrokerContext {
        node_id: state.node_id,
        auto_create_topics: state.auto_topic_creation.is_some(),
        config: ConfigContext::of(bridge, state.max_frame_size),
    };
    let deadline = Instant::now() + REQUEST_DEADLINE;
    let budget = ResponseBudget::new(
        api_version,
        state.max_frame_size,
        &req.resources,
        frame_cap_message(state.max_frame_size),
    );
    let results = describe_all(
        bridge,
        &broker,
        &req,
        &described.duplicate_names,
        budget,
        deadline,
    )
    .await;
    respond_or_close(
        encode_message(&response(results), api_version, 256),
        "DescribeConfigs",
    )
}

/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_error_response(version: i16, error_code: i16) -> crate::error::Result<Bytes> {
    let results = vec![
        DescribeConfigsResult::default()
            .with_error_code(error_code)
            .with_error_message(None)
            .with_resource_type(RESOURCE_TYPE_TOPIC)
            .with_resource_name(StrBytes::from_static_str(""))
            .with_configs(Vec::new()),
    ];
    encode_message(&response(results), version, 128)
}

fn response(results: Vec<DescribeConfigsResult>) -> DescribeConfigsResponse {
    DescribeConfigsResponse::default()
        .with_throttle_time_ms(0)
        .with_results(results)
}

async fn describe_all(
    bridge: &IggyBridge,
    broker: &BrokerContext<'_>,
    req: &DescribeConfigsRequest,
    duplicate_names: &HashSet<&str>,
    mut budget: ResponseBudget,
    deadline: Instant,
) -> Vec<DescribeConfigsResult> {
    let mut cache = StreamTopicCache::default();
    let mut results = Vec::with_capacity(req.resources.len());
    let mut deadline_exceeded = false;
    let shown = Shown {
        documentation: req.include_documentation,
        synonyms: req.include_synonyms,
    };
    for resource in &req.resources {
        // Built for nothing once a result did not fit: no broker answer and no Iggy call.
        if budget.is_spent() {
            results.push(budget.refuse(resource));
            continue;
        }
        let result = match resource.resource_type {
            // Answered from this gateway alone, so the deadline does not apply.
            RESOURCE_TYPE_BROKER => describe_broker(broker, resource, shown),
            RESOURCE_TYPE_TOPIC if duplicate_names.contains(resource.resource_name.as_str()) => {
                resource_error(resource, ERROR_INVALID_REQUEST, None, Vec::new())
            }
            RESOURCE_TYPE_TOPIC if deadline_exceeded || Instant::now() >= deadline => {
                if !deadline_exceeded {
                    deadline_exceeded = true;
                    tracing::warn!(
                        "DescribeConfigs deadline passed; answering remaining resources retriable \
                         instead of starting new Iggy calls"
                    );
                }
                resource_error(resource, ERROR_REQUEST_TIMED_OUT, None, Vec::new())
            }
            RESOURCE_TYPE_TOPIC => {
                let result = describe_topic(
                    bridge,
                    &broker.config,
                    &mut cache,
                    resource,
                    shown,
                    deadline,
                )
                .await;
                if Instant::now() >= deadline {
                    deadline_exceeded = true;
                }
                result
            }
            _ => resource_error(
                resource,
                ERROR_INVALID_REQUEST,
                Some(StrBytes::from_static_str(ONLY_TOPIC_AND_BROKER_RESOURCES)),
                Vec::new(),
            ),
        };
        results.push(budget.fit(resource, result));
    }
    budget.report();
    results
}

/// Keeps a `DescribeConfigs` response within `max_frame_size`, as the gateway keeps its other
/// responses. The bounds guard prices a resource at 64 bytes, but the entries of one topic or
/// broker take kilobytes with documentation and synonyms. Each resource holds back the size of a
/// refusal without a message. The guard admits a request only when 64 bytes for each resource,
/// plus its name, fit the frame, so these refusals always fit, and the response still fits once
/// the budget refuses the rest. Results are kept in request order while they fit. The first one
/// that does not fit is refused, and every later one with it. A refusal carries `message` while
/// the message fits.
struct ResponseBudget {
    version: i16,
    max_frame_size: usize,
    /// What the response may still add beyond the results kept so far and the refusals held back
    /// for the rest.
    left: usize,
    refused: usize,
    message: StrBytes,
}

impl ResponseBudget {
    fn new(
        version: i16,
        max_frame_size: usize,
        resources: &[DescribeConfigsResource],
        message: String,
    ) -> Self {
        let held_back = resources
            .iter()
            .map(|resource| encoded_size(&compact_refusal(resource), version))
            .fold(0_usize, usize::saturating_add);
        let left = max_frame_size
            .saturating_sub(frame_overhead(version, resources.len()))
            .saturating_sub(held_back);
        Self {
            version,
            max_frame_size,
            left,
            refused: 0,
            message: StrBytes::from(message),
        }
    }

    const fn is_spent(&self) -> bool {
        self.refused > 0
    }

    /// `result` when it fits in the room of the refusal held back for `resource` and what is left,
    /// else a refusal, which spends the budget.
    fn fit(
        &mut self,
        resource: &DescribeConfigsResource,
        result: DescribeConfigsResult,
    ) -> DescribeConfigsResult {
        let room = self.left.saturating_add(self.compact_size(resource));
        let size = encoded_size(&result, self.version);
        if size <= room {
            self.left = room - size;
            return result;
        }
        self.refuse(resource)
    }

    /// `POLICY_VIOLATION` for `resource`. The refusal held back for it stays, and the message
    /// goes in when what is left holds it too.
    fn refuse(&mut self, resource: &DescribeConfigsResource) -> DescribeConfigsResult {
        self.refused += 1;
        let refusal = resource_error(
            resource,
            ERROR_POLICY_VIOLATION,
            Some(self.message.clone()),
            Vec::new(),
        );
        let message_size =
            encoded_size(&refusal, self.version).saturating_sub(self.compact_size(resource));
        if message_size <= self.left {
            self.left -= message_size;
            return refusal;
        }
        compact_refusal(resource)
    }

    fn compact_size(&self, resource: &DescribeConfigsResource) -> usize {
        encoded_size(&compact_refusal(resource), self.version)
    }

    fn report(&self) {
        if self.refused > 0 {
            tracing::warn!(
                refused_resources = self.refused,
                max_frame_size = self.max_frame_size,
                "DescribeConfigs response would exceed max_frame_size; refusing the remaining \
                 resources. IGGY_KAFKA_MAX_FRAME_SIZE raises the limit"
            );
        }
    }
}

/// Client-facing text for a result that the response had no room for.
fn frame_cap_message(max_frame_size: usize) -> String {
    format!(
        "this gateway answers at most {max_frame_size} bytes per DescribeConfigs response; ask \
         for fewer resources"
    )
}

/// `POLICY_VIOLATION` for `resource` without a message, the smallest result it can have.
fn compact_refusal(resource: &DescribeConfigsResource) -> DescribeConfigsResult {
    resource_error(resource, ERROR_POLICY_VIOLATION, None, Vec::new())
}

/// The frame of a response with `results` results, less the results themselves: the header, the
/// throttle time and the length prefix of the results array. `send_response` writes the header
/// and the body as one frame, and `read_frame` compares that length to `max_frame_size`.
fn frame_overhead(version: i16, results: usize) -> usize {
    let (header, prefix_growth) = if response_header_version(API_KEY_DESCRIBE_CONFIGS, version) >= 1
    {
        (5, kafka_compact_prefix(results) - kafka_compact_prefix(0))
    } else {
        (4, 0)
    };
    encoded_size(&response(Vec::new()), version)
        .saturating_add(header)
        .saturating_add(prefix_growth)
}

/// The encoded size of `value` at `version`. `usize::MAX` when it does not encode, so it never
/// fits a budget. Encoding the response fails the same way.
fn encoded_size(value: &impl Encodable, version: i16) -> usize {
    value.compute_size(version).unwrap_or(usize::MAX)
}

/// What each entry carries beside its value, as the request asks.
#[derive(Debug, Clone, Copy)]
struct Shown {
    documentation: bool,
    synonyms: bool,
}

async fn describe_topic(
    bridge: &IggyBridge,
    context: &ConfigContext<'_>,
    cache: &mut StreamTopicCache,
    resource: &DescribeConfigsResource,
    shown: Shown,
    deadline: Instant,
) -> DescribeConfigsResult {
    let name = resource.resource_name.as_str();
    if let Err(error) = validate_kafka_topic_name("kafka_topic", name) {
        return resource_error(
            resource,
            ERROR_INVALID_TOPIC_EXCEPTION,
            Some(StrBytes::from(name_reason(&error))),
            Vec::new(),
        );
    }

    let snapshot = match cache
        .lookup(bridge, name, deadline, "DescribeConfigs")
        .await
    {
        TopicLoad::Found(snapshot) => snapshot,
        TopicLoad::Missing => {
            return resource_error(resource, ERROR_UNKNOWN_TOPIC_OR_PARTITION, None, Vec::new());
        }
        TopicLoad::Failed(error) => {
            let (code, message) = bridge_failure(error, "DescribeConfigs", "reading");
            return resource_error(resource, code, message, Vec::new());
        }
        TopicLoad::NotStarted | TopicLoad::TimedOut => {
            return resource_error(resource, ERROR_REQUEST_TIMED_OUT, None, Vec::new());
        }
    };

    let entries = topic_entries(snapshot, context, resource.configuration_keys.as_deref());
    // Only a stored expiry that is not a whole number of milliseconds has no Kafka form. It is
    // still the expiry of the topic, so it is not reported as the never-expire default.
    let unrepresentable = entries.iter().any(|entry| entry.value.is_none());
    let configs = described(entries, shown);
    if unrepresentable {
        return resource_error(
            resource,
            ERROR_INVALID_CONFIG,
            Some(StrBytes::from_static_str(
                "stored message expiry is not a whole number of milliseconds",
            )),
            configs,
        );
    }
    resource_error(resource, ERROR_NONE, None, configs)
}

/// A BROKER resource, as Kafka answers it: the empty name holds the cluster-wide dynamic
/// defaults, of which this gateway has none, and a broker id must be this gateway's own. An
/// admin client sends the describe of a broker to that broker.
fn describe_broker(
    broker: &BrokerContext<'_>,
    resource: &DescribeConfigsResource,
    shown: Shown,
) -> DescribeConfigsResult {
    let name = resource.resource_name.as_str();
    if name.is_empty() {
        return resource_error(resource, ERROR_NONE, None, Vec::new());
    }
    match name.parse::<i32>() {
        Ok(node_id) if node_id == broker.node_id => {
            let entries = broker_entries(broker, resource.configuration_keys.as_deref());
            resource_error(resource, ERROR_NONE, None, described(entries, shown))
        }
        Ok(_) => resource_error(
            resource,
            ERROR_INVALID_REQUEST,
            Some(StrBytes::from(format!(
                "Unexpected broker id, expected {} or empty string, but received {name}",
                broker.node_id
            ))),
            Vec::new(),
        ),
        Err(_) => resource_error(
            resource,
            ERROR_INVALID_REQUEST,
            Some(StrBytes::from(format!(
                "Broker id must be an integer, but it is: {name}"
            ))),
            Vec::new(),
        ),
    }
}

/// The wire form of `entries`. With `include_synonyms`, each entry lists itself as its one
/// synonym, with its value and source, as Kafka lists at least the entry itself. Kafka also lists
/// the broker keys the value falls back to, which the gateway does not.
fn described(entries: Vec<ConfigEntry>, shown: Shown) -> Vec<DescribeConfigsResourceResult> {
    entries
        .into_iter()
        .map(|entry| {
            let name = StrBytes::from_static_str(entry.name);
            let value = entry.value.map(StrBytes::from);
            let synonyms = if shown.synonyms {
                vec![
                    DescribeConfigsSynonym::default()
                        .with_name(name.clone())
                        .with_value(value.clone())
                        .with_source(entry.source),
                ]
            } else {
                Vec::new()
            };
            DescribeConfigsResourceResult::default()
                .with_name(name)
                .with_value(value)
                .with_read_only(entry.read_only)
                .with_config_source(entry.source)
                .with_is_sensitive(false)
                .with_synonyms(synonyms)
                .with_config_type(entry.config_type.code())
                .with_documentation(
                    shown
                        .documentation
                        .then(|| StrBytes::from_static_str(entry.documentation)),
                )
        })
        .collect()
}

fn resource_error(
    resource: &DescribeConfigsResource,
    error_code: i16,
    error_message: Option<StrBytes>,
    configs: Vec<DescribeConfigsResourceResult>,
) -> DescribeConfigsResult {
    DescribeConfigsResult::default()
        .with_error_code(error_code)
        .with_error_message(error_message)
        .with_resource_type(resource.resource_type)
        .with_resource_name(resource.resource_name.clone())
        .with_configs(configs)
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names from one step to the next"
)]
mod tests {
    use super::*;
    use crate::bridge::TopicDefaults;

    fn broker_resource(name: &str, keys: Option<Vec<&'static str>>) -> DescribeConfigsResource {
        DescribeConfigsResource::default()
            .with_resource_type(RESOURCE_TYPE_BROKER)
            .with_resource_name(StrBytes::from(name.to_string()))
            .with_configuration_keys(keys.map(|keys| {
                keys.into_iter()
                    .map(StrBytes::from_static_str)
                    .collect::<Vec<_>>()
            }))
    }

    fn context(defaults: &TopicDefaults) -> BrokerContext<'_> {
        BrokerContext {
            node_id: 2,
            auto_create_topics: true,
            config: ConfigContext {
                defaults,
                max_message_bytes: 8 * 1024 * 1024,
                default_replication_factor: None,
            },
        }
    }

    const BARE: Shown = Shown {
        documentation: false,
        synonyms: false,
    };

    #[test]
    fn given_this_gateway_id_should_describe_the_broker() {
        let defaults = TopicDefaults::default();
        let result = describe_broker(&context(&defaults), &broker_resource("2", None), BARE);
        assert_eq!(result.error_code, ERROR_NONE);
        let auto_create = result
            .configs
            .iter()
            .find(|config| config.name.as_str() == "auto.create.topics.enable")
            .expect("reported");
        assert_eq!(
            auto_create.value.as_ref().map(StrBytes::as_str),
            Some("true")
        );
        assert!(
            result
                .configs
                .iter()
                .all(|config| config.documentation.is_none())
        );
        assert!(result.configs.iter().all(|config| config.read_only));

        assert!(
            result
                .configs
                .iter()
                .all(|config| config.synonyms.is_empty())
        );

        let asked = broker_resource("2", Some(vec!["min.insync.replicas"]));
        let documented = Shown {
            documentation: true,
            ..BARE
        };
        let result = describe_broker(&context(&defaults), &asked, documented);
        assert_eq!(result.configs.len(), 1);
        assert!(result.configs[0].documentation.is_some());
    }

    #[test]
    fn given_include_synonyms_should_list_each_entry_as_its_own_synonym() {
        let defaults = TopicDefaults::default();
        let asked = broker_resource("2", Some(vec!["auto.create.topics.enable"]));
        let with_synonyms = Shown {
            synonyms: true,
            ..BARE
        };
        let result = describe_broker(&context(&defaults), &asked, with_synonyms);
        let entry = &result.configs[0];
        assert_eq!(
            entry.synonyms,
            [DescribeConfigsSynonym::default()
                .with_name(entry.name.clone())
                .with_value(entry.value.clone())
                .with_source(entry.config_source)]
        );
    }

    #[test]
    fn given_the_empty_broker_name_should_report_no_cluster_defaults() {
        let defaults = TopicDefaults::default();
        let result = describe_broker(&context(&defaults), &broker_resource("", None), BARE);
        assert_eq!(result.error_code, ERROR_NONE);
        assert_eq!(result.configs, [] as [DescribeConfigsResourceResult; 0]);
    }

    /// What `describe_all` makes of broker resources under `budget`.
    fn budgeted(
        mut budget: ResponseBudget,
        resources: &[DescribeConfigsResource],
        broker: &BrokerContext<'_>,
        shown: Shown,
    ) -> Vec<DescribeConfigsResult> {
        resources
            .iter()
            .map(|resource| {
                if budget.is_spent() {
                    return budget.refuse(resource);
                }
                budget.fit(resource, describe_broker(broker, resource, shown))
            })
            .collect()
    }

    /// The frame that `send_response` writes for `results`: a header of 4 bytes before v4 and 5
    /// from v4, then the body.
    fn frame_len(version: i16, results: Vec<DescribeConfigsResult>) -> usize {
        let header = if version >= 4 { 5 } else { 4 };
        header + encoded_size(&response(results), version)
    }

    fn frame_budget(
        version: i16,
        max_frame_size: usize,
        resources: &[DescribeConfigsResource],
    ) -> ResponseBudget {
        ResponseBudget::new(
            version,
            max_frame_size,
            resources,
            frame_cap_message(max_frame_size),
        )
    }

    const DOCUMENTED: Shown = Shown {
        documentation: true,
        synonyms: true,
    };

    /// The bounds guard prices a resource at 64 bytes, but a broker result with documentation and
    /// synonyms takes kilobytes. The results that fit stay, in request order, the rest get
    /// `POLICY_VIOLATION`, and the response fits the frame.
    #[test]
    fn given_results_past_the_frame_size_should_refuse_the_rest_and_fit_the_frame() {
        let defaults = TopicDefaults::default();
        let broker = context(&defaults);
        let resources = vec![broker_resource("2", None); 64];
        let max_frame_size = 16 * 1024;
        for version in [1, 4] {
            let results = budgeted(
                frame_budget(version, max_frame_size, &resources),
                &resources,
                &broker,
                DOCUMENTED,
            );
            let answered = results
                .iter()
                .take_while(|result| result.error_code == ERROR_NONE)
                .count();
            assert!(
                answered > 0 && answered < resources.len(),
                "v{version}: {answered} answered"
            );
            assert!(results[answered..].iter().all(|result| {
                result.error_code == ERROR_POLICY_VIOLATION && result.configs.is_empty()
            }));
            let frame = frame_len(version, results);
            assert!(frame <= max_frame_size, "v{version}: {frame} bytes");

            let roomy = frame_budget(version, 8 * 1024 * 1024, &resources);
            let results = budgeted(roomy, &resources, &broker, DOCUMENTED);
            assert!(results.iter().all(|result| result.error_code == ERROR_NONE));
        }
    }

    /// A response that fills the frame to the byte is sent. One byte less refuses the result, and
    /// the refusal fits.
    #[test]
    fn given_a_result_that_fills_the_frame_exactly_should_keep_it() {
        let defaults = TopicDefaults::default();
        let broker = context(&defaults);
        let resources = [broker_resource("2", None)];
        for version in [1, 4] {
            let exact = frame_len(version, vec![describe_broker(&broker, &resources[0], BARE)]);
            let results = budgeted(
                frame_budget(version, exact, &resources),
                &resources,
                &broker,
                BARE,
            );
            assert_eq!(results[0].error_code, ERROR_NONE, "v{version}");

            let short = exact - 1;
            let results = budgeted(
                frame_budget(version, short, &resources),
                &resources,
                &broker,
                BARE,
            );
            assert_eq!(results[0].error_code, ERROR_POLICY_VIOLATION, "v{version}");
            let frame = frame_len(version, results);
            assert!(frame <= short, "v{version}: {frame} bytes");
        }
    }

    /// A small result gives back the room held for its refusal, so a large result after it can
    /// still fill the frame to the byte.
    #[test]
    fn given_a_small_result_before_a_large_one_should_keep_both_when_they_fill_the_frame() {
        let defaults = TopicDefaults::default();
        let broker = context(&defaults);
        let resources = [broker_resource("", None), broker_resource("2", None)];
        for version in [1, 4] {
            let answers = resources
                .iter()
                .map(|resource| describe_broker(&broker, resource, DOCUMENTED))
                .collect();
            let exact = frame_len(version, answers);
            let results = budgeted(
                frame_budget(version, exact, &resources),
                &resources,
                &broker,
                DOCUMENTED,
            );
            assert!(
                results.iter().all(|result| result.error_code == ERROR_NONE),
                "v{version}"
            );
        }
    }

    /// With an 8 KiB frame, the message of 100 refusals is more text than the frame holds. The
    /// budget holds back refusals without a message, so results still fit, and the refusals carry
    /// the message only while it fits.
    #[test]
    fn given_more_refusal_text_than_the_frame_holds_should_fit_the_frame() {
        let defaults = TopicDefaults::default();
        let broker = context(&defaults);
        let resources = vec![broker_resource("2", None); 100];
        let max_frame_size = 8 * 1024;
        for version in [1, 4] {
            let results = budgeted(
                frame_budget(version, max_frame_size, &resources),
                &resources,
                &broker,
                DOCUMENTED,
            );
            let answered = results
                .iter()
                .take_while(|result| result.error_code == ERROR_NONE)
                .count();
            assert!(answered > 0, "v{version}");
            let refusals = &results[answered..];
            assert!(
                refusals
                    .iter()
                    .all(|result| result.error_code == ERROR_POLICY_VIOLATION)
            );
            let with_message = refusals
                .iter()
                .take_while(|result| result.error_message.is_some())
                .count();
            assert!(with_message > 0, "v{version}");
            assert!(with_message < refusals.len(), "v{version}");
            assert!(
                refusals[with_message..]
                    .iter()
                    .all(|result| result.error_message.is_none())
            );
            let frame = frame_len(version, results);
            assert!(frame <= max_frame_size, "v{version}: {frame} bytes");
        }
    }

    #[test]
    fn given_another_broker_id_should_answer_kafkas_invalid_request() {
        let defaults = TopicDefaults::default();
        let other = describe_broker(&context(&defaults), &broker_resource("7", None), BARE);
        assert_eq!(other.error_code, ERROR_INVALID_REQUEST);
        assert_eq!(
            other.error_message.as_ref().map(StrBytes::as_str),
            Some("Unexpected broker id, expected 2 or empty string, but received 7")
        );
        let named = describe_broker(&context(&defaults), &broker_resource("b1", None), BARE);
        assert_eq!(named.error_code, ERROR_INVALID_REQUEST);
        assert_eq!(
            named.error_message.as_ref().map(StrBytes::as_str),
            Some("Broker id must be an integer, but it is: b1")
        );
    }
}
