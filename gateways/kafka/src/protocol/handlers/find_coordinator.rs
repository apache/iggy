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

//! `FindCoordinator` (API key 10).
//!
//! With the coordinator log, the answer is the gateway that owns the log partition of the group,
//! or `COORDINATOR_NOT_AVAILABLE` while no gateway is known to own it, which clients retry.
//! Without it, the answer is the gateway with the lowest node id among the brokers Metadata
//! lists, so every gateway names the same one and the members of a group never split over two
//! coordinators.

use bytes::Bytes;
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::{BrokerId, FindCoordinatorRequest, FindCoordinatorResponse};
use kafka_protocol::protocol::StrBytes;

use crate::error::Result;
use crate::protocol::api::{
    API_KEY_FIND_COORDINATOR, ApiVersionRange, BrokerAdvertise, ConnectionState,
    ERROR_COORDINATOR_NOT_AVAILABLE, ERROR_INVALID_REQUEST, ERROR_NONE,
    ERROR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED, ERROR_UNSUPPORTED_VERSION, GatewayState,
    HandleOutcome, is_supported_version,
};
use crate::protocol::bounds_guard::validate_find_coordinator_shape;
use crate::protocol::handlers::{
    decode_guarded, encode_message, respond_or_close, unsupported_version_response,
};

pub(crate) const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_FIND_COORDINATOR,
    min_version: 0,
    max_version: 4,
};

/// `key_type` 0. Types 1 (transaction) and 2 (share) have no coordinator here.
const COORDINATOR_TYPE_GROUP: i8 = 0;

const COORDINATOR_TYPE_TRANSACTION: i8 = 1;

const UNSUPPORTED_KEY_TYPE_MESSAGE: &str = "only group coordination is supported";

#[expect(
    clippy::unused_async,
    reason = "the shared handler signature, kept until a handler awaits the bridge"
)]
pub(crate) async fn handle(
    state: &GatewayState,
    connection: &ConnectionState,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    if !is_supported_version(API_KEY_FIND_COORDINATOR, api_version) {
        return unsupported_version_response(API_KEY_FIND_COORDINATOR, api_version, |version| {
            encode_error_response(version, ERROR_UNSUPPORTED_VERSION)
        });
    }
    match decode_guarded::<FindCoordinatorRequest>(api_version, body, |version, body| {
        validate_find_coordinator_shape(version, body, state.max_frame_size)
    }) {
        Ok(request) => {
            let brokers = &connection.brokers;
            let own = &connection.broker;
            let found = |key: &str| {
                state.coordination.as_ref().map_or_else(
                    || Ok(brokers.coordinator(own)),
                    |coordination| {
                        coordination
                            .coordinator_of(key)
                            .and_then(|node_id| {
                                let endpoint = brokers.endpoint(own, node_id);
                                if endpoint.is_none() {
                                    coordination.warn_unlisted(node_id);
                                }
                                endpoint.map(|endpoint| (i32::from(node_id), endpoint))
                            })
                            .ok_or(ERROR_COORDINATOR_NOT_AVAILABLE)
                    },
                )
            };
            respond_or_close(
                encode_response(api_version, &request, found),
                "FindCoordinator",
            )
        }
        Err(error) => {
            // debug!, not warn!: attacker-controlled, not operator-actionable.
            tracing::debug!(%error, api_version, "Failed to decode FindCoordinator request");
            if api_version >= 4 {
                // v4 carries its error per requested key and the keys are exactly what failed to
                // decode, so there is no honest body to send.
                return HandleOutcome::Close;
            }
            respond_or_close(
                encode_error_response(api_version, ERROR_INVALID_REQUEST),
                "FindCoordinator",
            )
        }
    }
}

/// Names the coordinator that `found` gives each group key, a node id and its endpoint, or the
/// error `found` gives instead.
///
/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_response<'a>(
    version: i16,
    request: &FindCoordinatorRequest,
    found: impl Fn(&str) -> std::result::Result<(i32, &'a BrokerAdvertise), i16>,
) -> Result<Bytes> {
    let keys = if version >= 4 {
        request.coordinator_keys.clone()
    } else {
        vec![request.key.clone()]
    };
    let refusal = match request.key_type {
        COORDINATOR_TYPE_GROUP => None,
        // Transactions are out of scope for good, so the producer must fail rather than retry.
        COORDINATOR_TYPE_TRANSACTION => Some(ERROR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
        _ => Some(ERROR_INVALID_REQUEST),
    };
    let answers: Vec<Answer> = keys
        .iter()
        .map(|key| {
            if let Some(error_code) = refusal {
                return Answer {
                    error_code,
                    error_message: Some(StrBytes::from_static_str(UNSUPPORTED_KEY_TYPE_MESSAGE)),
                    coordinator: None,
                };
            }
            found(key.as_str()).map_or_else(
                |error_code| Answer {
                    error_code,
                    error_message: None,
                    coordinator: None,
                },
                |coordinator| Answer {
                    error_code: ERROR_NONE,
                    error_message: None,
                    coordinator: Some(coordinator),
                },
            )
        })
        .collect();
    encode_answers(version, &keys, &answers)
}

/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_error_response(version: i16, error_code: i16) -> Result<Bytes> {
    let answer = Answer {
        error_code,
        error_message: None,
        coordinator: None,
    };
    encode_answers(version, &[StrBytes::new()], &[answer])
}

/// The answer for one key.
struct Answer<'a> {
    error_code: i16,
    error_message: Option<StrBytes>,
    coordinator: Option<(i32, &'a BrokerAdvertise)>,
}

/// v4 moved every field into `coordinators[]` and the encoder refuses a response that sets both
/// shapes, so each one is built on its own. Below v4 there is one key and one answer.
fn encode_answers(version: i16, keys: &[StrBytes], answers: &[Answer<'_>]) -> Result<Bytes> {
    let fields = |answer: &Answer<'_>| {
        answer.coordinator.map_or_else(
            || (-1, StrBytes::new(), -1),
            |(node_id, endpoint)| {
                (
                    node_id,
                    StrBytes::from_string(endpoint.host.clone()),
                    endpoint.port,
                )
            },
        )
    };
    let response = if version >= 4 {
        let coordinators = keys
            .iter()
            .zip(answers)
            .map(|(key, answer)| {
                let (node_id, host, port) = fields(answer);
                Coordinator::default()
                    .with_key(key.clone())
                    .with_node_id(BrokerId(node_id))
                    .with_host(host)
                    .with_port(port)
                    .with_error_code(answer.error_code)
                    .with_error_message(answer.error_message.clone())
            })
            .collect();
        FindCoordinatorResponse::default().with_coordinators(coordinators)
    } else {
        let Some(answer) = answers.first() else {
            return encode_message(&FindCoordinatorResponse::default(), version, 128);
        };
        let (node_id, host, port) = fields(answer);
        FindCoordinatorResponse::default()
            .with_error_code(answer.error_code)
            .with_error_message(answer.error_message.clone())
            .with_node_id(BrokerId(node_id))
            .with_host(host)
            .with_port(port)
    };
    encode_message(
        &response,
        version,
        128 + keys.iter().map(|key| key.len() + 64).sum::<usize>(),
    )
}

#[cfg(test)]
mod tests {
    use kafka_protocol::protocol::Decodable;

    use super::*;
    use crate::protocol::api::Brokers;

    fn endpoint(node: i32) -> BrokerAdvertise {
        BrokerAdvertise {
            host: format!("gateway-{node}.example"),
            port: 9090 + node,
        }
    }

    #[test]
    fn given_a_gateway_with_a_lower_node_id_when_finding_a_group_coordinator_should_name_it() {
        let brokers = Brokers {
            node_id: 2,
            peers: vec![(1, endpoint(1)), (3, endpoint(3))],
        };
        let own = endpoint(2);
        let key = StrBytes::from_static_str("payments");
        let request = FindCoordinatorRequest::default()
            .with_key(key.clone())
            .with_coordinator_keys(vec![key]);
        for version in RANGE.min_version..=RANGE.max_version {
            let mut body = encode_response(version, &request, |_| Ok(brokers.coordinator(&own)))
                .expect("encode");
            let response = FindCoordinatorResponse::decode(&mut body, version)
                .expect("a FindCoordinator response");
            let named = if version >= 4 {
                let coordinator = &response.coordinators[0];
                (
                    coordinator.node_id,
                    coordinator.host.to_string(),
                    coordinator.port,
                )
            } else {
                (response.node_id, response.host.to_string(), response.port)
            };
            assert_eq!(
                named,
                (BrokerId(1), "gateway-1.example".to_string(), 9091),
                "v{version}"
            );
        }
    }

    #[test]
    fn given_the_lowest_node_id_when_finding_a_group_coordinator_should_name_itself() {
        let brokers = Brokers {
            node_id: 1,
            peers: vec![(2, endpoint(2))],
        };
        let own = endpoint(1);
        let (node_id, named) = brokers.coordinator(&own);
        assert_eq!((node_id, named.host.as_str()), (1, "gateway-1.example"));
        assert!(brokers.coordinates_groups());
        let follower = Brokers {
            node_id: 2,
            peers: vec![(1, endpoint(1))],
        };
        assert!(!follower.coordinates_groups());
    }
}
