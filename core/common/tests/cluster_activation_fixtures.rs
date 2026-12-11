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

//! Checks the binary and HTTP representations against the shared release activation fixtures.

use iggy_binary_protocol::codes::{
    GET_CLUSTER_OPERATION_CODE, GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE,
    MANAGE_CLUSTER_CODE,
};
use iggy_binary_protocol::requests::cluster::ManageClusterRequest;
use iggy_binary_protocol::responses::cluster::{ClusterOperationResponse, ManageClusterResponse};
use iggy_binary_protocol::version::{PLACEMENT_STATUS_PROTOCOL, RELEASE_ACTIVATION_PROTOCOL};
use iggy_binary_protocol::{WireDecode, WireEncode};
use iggy_common::{ActivateRelease, ClusterMutation, ClusterOperation, IggyError};
use serde_json::Value;

#[test]
fn given_activation_fixtures_when_decoding_should_keep_the_same_binary_and_http_contract() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/cluster_activation.json")).unwrap();
    let binary = &fixture["binary"];
    let http = &fixture["http"];
    assert_eq!(binary["client_protocol"], RELEASE_ACTIVATION_PROTOCOL);
    assert_eq!(binary["activate_release_command"], MANAGE_CLUSTER_CODE);
    assert_eq!(
        binary["operation_status_command"],
        GET_CLUSTER_OPERATION_CODE
    );
    assert_eq!(
        binary["unrepresentable_status_error"],
        IggyError::ReplyNeedsNewerProtocol.as_code(),
    );
    assert_eq!(
        binary["incapable_data_error"],
        IggyError::EpochRoutesRequired.as_code()
    );
    assert_eq!(
        binary["epoch_route_command"],
        GET_PARTITION_EPOCH_ROUTE_CODE
    );
    assert_eq!(binary["legacy_route_command"], GET_PARTITION_ROUTE_CODE);

    let activation: ActivateRelease =
        serde_json::from_value(http["activate"]["request"].clone()).unwrap();
    let request = ManageClusterRequest::from(&activation);
    assert_eq!(
        hex::encode(request.to_bytes()),
        binary["activate_release_request"].as_str().unwrap()
    );
    let response = hex::decode(binary["activate_release_response"].as_str().unwrap()).unwrap();
    let response =
        ClusterMutation::try_from(ManageClusterResponse::decode_from(&response).unwrap()).unwrap();
    assert_eq!(
        serde_json::to_value(response).unwrap(),
        http["activate"]["response"]
    );

    let status = hex::decode(binary["operation_status_response"].as_str().unwrap()).unwrap();
    let operation =
        ClusterOperationResponse::decode_for_protocol(&status, RELEASE_ACTIVATION_PROTOCOL)
            .unwrap();
    assert_eq!(
        operation
            .to_bytes_for_protocol(RELEASE_ACTIVATION_PROTOCOL)
            .unwrap(),
        status
    );
    assert!(
        operation
            .to_bytes_for_protocol(PLACEMENT_STATUS_PROTOCOL)
            .is_none()
    );
    let operation = ClusterOperation::try_from(operation).unwrap();
    assert_eq!(
        serde_json::to_value(operation).unwrap(),
        http["status"]["response"]
    );
}
