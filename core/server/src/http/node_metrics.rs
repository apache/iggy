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

//! The metrics of a cluster node that the request names. Apart from both
//! `handlers` and `forward`, because it needs the local scrape of the one and
//! the relay of the other, and `handlers` already depends on `forward`.

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use send_wrapper::SendWrapper;

use crate::http::extractor::Identity;
use crate::http::forward::{is_local_replica, relay_node_metrics};
use crate::http::handlers::get_metrics;
use crate::http::state::HttpState;

/// `GET /cluster/nodes/{replica_id}/metrics`: [`get_metrics`] of the node that
/// the path names, whichever node a load balancer picked. This node answers
/// for itself and relays the scrape to any other node, which applies the same
/// permission rule. Mounted with the scrape route, at a fixed path, because
/// nodes can configure different `http.metrics.endpoint` values.
pub(in crate::http) async fn get_node_metrics(
    State(state): State<HttpState>,
    Path(replica_id): Path<u8>,
    identity: Identity,
    headers: HeaderMap,
) -> Response {
    if is_local_replica(&state, replica_id) {
        return get_metrics(State(state), identity).await.into_response();
    }
    SendWrapper::new(relay_node_metrics(&state, &headers, replica_id)).await
}
