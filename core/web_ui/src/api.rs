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

use std::cell::Cell;
use std::rc::Rc;
use std::sync::OnceLock;

use gloo_net::http::{Request, RequestBuilder, Response};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use web_sys::{AbortController, AbortSignal, RequestRedirect};

use crate::auth::Session;
use crate::changes::MetadataChanges;
use crate::models::{
    ClusterMetadata, CreatePartitions, CreateStream, CreateTopic, CreateUser, DeletePartitions,
    IdentityInfo, LoginUser, Page, PolledMessages, Stats, Stream, StreamDetails, StreamUpdate,
    Topic, TopicDetails, TopicUpdate, UserInfo, UserInfoDetails, UserUpdate,
};

/// Set once at start-up from `config.json`. Unset or empty means the server
/// that served the UI, which is how the embedded UI reaches its API.
static API_BASE_URL: OnceLock<String> = OnceLock::new();

pub fn set_api_base_url(url: &str) {
    // Only the first call wins, and start-up makes exactly one.
    let _: Option<()> = API_BASE_URL.set(url.trim_end_matches('/').to_owned()).ok();
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    /// The session is not valid any more.
    #[error("session expired or not authorized")]
    Unauthorized,
    /// The account lacks a permission. The session stays valid.
    #[error("you do not have permission to do this")]
    Forbidden,
    #[error("not found")]
    NotFound,
    /// The server rejected the request and said why.
    #[error("{reason}")]
    Rejected { status: u16, reason: String },
    #[error("server responded with {status}: {body}")]
    Status { status: u16, body: String },
    #[error("request failed: {0}")]
    Network(String),
    #[error("unexpected response: {0}")]
    Decode(String),
}

impl ApiError {
    /// Whether a failed write can still have applied. Only a 4xx proves that
    /// the server refused it. A 504 can even commit after the reply.
    pub fn may_have_applied(&self) -> bool {
        match self {
            Self::Unauthorized | Self::Forbidden | Self::NotFound => false,
            Self::Rejected { status, .. } | Self::Status { status, .. } => {
                !(400..500).contains(status)
            }
            Self::Network(_) | Self::Decode(_) => true,
        }
    }
}

thread_local! {
    static REQUESTS_IN_FLIGHT: Cell<u32> = const { Cell::new(0) };
}

/// Counts the clients from `ApiClient::tracked` that are still alive. The
/// refresh timer waits for zero, so a tick never cancels a slow reload.
pub fn requests_in_flight() -> u32 {
    REQUESTS_IN_FLIGHT.get()
}

/// Thin client for the server's HTTP API, scoped to one session.
#[derive(Debug, Clone, Default)]
pub struct ApiClient {
    access_token: Option<String>,
    _in_flight: Option<Rc<InFlight>>,
}

impl ApiClient {
    pub fn new(session: Option<&Session>) -> Self {
        Self {
            access_token: session.map(|session| session.access_token.clone()),
            _in_flight: None,
        }
    }

    /// A client that counts as in flight until it is dropped, which also
    /// covers a request whose resource was cancelled.
    pub fn tracked(session: Option<&Session>) -> Self {
        Self {
            _in_flight: Some(Rc::new(InFlight::start())),
            ..Self::new(session)
        }
    }

    pub async fn login(&self, credentials: &LoginUser) -> Result<IdentityInfo, ApiError> {
        let response = self
            .send_json(Request::post(&url("/users/login")), credentials)
            .await?;
        decode(response).await
    }

    /// Takes the session of the single sign-on that the server calls `attempt`.
    /// It is in a cookie that scripts cannot read, and is given out once.
    pub async fn take_sso_session(&self, attempt: &str) -> Result<IdentityInfo, ApiError> {
        let request = Request::post(&url("/auth/session")).query([("attempt", attempt)]);
        decode(self.send(request).await?).await
    }

    pub async fn logout(&self) -> Result<(), ApiError> {
        let response = self.send(Request::delete(&url("/users/logout"))).await?;
        check_status(response).await.map(drop)
    }

    /// One page of users in ID order. `cursor` is the `next` of the page
    /// before, `None` for the first page.
    pub async fn users_page(
        &self,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Page<UserInfo>, ApiError> {
        let mut query = vec![("limit", limit.to_string())];
        if let Some(cursor) = cursor {
            query.push(("cursor", cursor.to_owned()));
        }
        self.get("/users", &query).await
    }

    pub async fn create_user(&self, user: &CreateUser) -> Result<(), ApiError> {
        let response = self.send_json(Request::post(&url("/users")), user).await?;
        check_status(response).await.map(drop)
    }

    pub async fn update_user(&self, user_id: u32, update: &UserUpdate) -> Result<(), ApiError> {
        let path = format!("/users/{user_id}");
        let response = self.send_json(Request::put(&url(&path)), update).await?;
        check_status(response).await.map(drop)
    }

    pub async fn user(&self, user_id: u32) -> Result<UserInfoDetails, ApiError> {
        self.get(&format!("/users/{user_id}"), &[]).await
    }

    pub async fn metadata_changes(
        &self,
        query: &[(&str, String)],
    ) -> Result<MetadataChanges, ApiError> {
        self.get("/metadata/changes", query).await
    }

    pub async fn stats(&self) -> Result<Stats, ApiError> {
        self.get("/stats", &[]).await
    }

    pub async fn cluster_metadata(&self) -> Result<ClusterMetadata, ApiError> {
        self.get("/cluster/metadata", &[]).await
    }

    /// The metrics of the node that answers, whichever that is.
    pub async fn metrics(&self, path: &str) -> Result<String, ApiError> {
        self.get_text(path).await
    }

    /// The metrics of node `replica_id`, relayed by the node that answers.
    pub async fn node_metrics(&self, replica_id: u8) -> Result<String, ApiError> {
        self.get_text(&format!("/cluster/nodes/{replica_id}/metrics"))
            .await
    }

    pub async fn streams(&self) -> Result<Vec<Stream>, ApiError> {
        self.get("/streams", &[]).await
    }

    pub async fn stream(&self, stream_id: u32) -> Result<StreamDetails, ApiError> {
        self.get(&format!("/streams/{stream_id}"), &[]).await
    }

    pub async fn topics(&self, stream_id: u32) -> Result<Vec<Topic>, ApiError> {
        self.get(&format!("/streams/{stream_id}/topics"), &[]).await
    }

    pub async fn topic(&self, stream_id: u32, topic_id: u32) -> Result<TopicDetails, ApiError> {
        self.get(&format!("/streams/{stream_id}/topics/{topic_id}"), &[])
            .await
    }

    /// Reads the topic as the primary node committed it. A node that is not
    /// the primary relays the read, or redirects it when it cannot. The
    /// redirect is not followed, because the browser would send it to another
    /// origin without the access token, and the 401 would sign the user out.
    pub async fn topic_from_primary(
        &self,
        stream_id: u32,
        topic_id: u32,
    ) -> Result<TopicDetails, ApiError> {
        let path = format!("/streams/{stream_id}/topics/{topic_id}");
        let builder = Request::get(&url(&path))
            .query([("consistency", "linearizable")])
            .redirect(RequestRedirect::Manual);
        let response = self.send(builder).await?;
        // A redirect that is not followed reaches the page with status 0.
        if response.status() == 0 {
            return Err(ApiError::Status {
                status: 307,
                body: "only the primary node can serve this read".to_owned(),
            });
        }
        decode(response).await
    }

    /// The reply describes the new stream, but nothing reads it, so it is not
    /// decoded and cannot turn a create the server made into an error.
    pub async fn create_stream(&self, stream: &CreateStream) -> Result<(), ApiError> {
        let response = self
            .send_json(Request::post(&url("/streams")), stream)
            .await?;
        check_status(response).await.map(drop)
    }

    pub async fn rename_stream(&self, stream_id: u32, name: &str) -> Result<(), ApiError> {
        let path = format!("/streams/{stream_id}");
        let response = self
            .send_json(Request::put(&url(&path)), &StreamUpdate { name })
            .await?;
        check_status(response).await.map(drop)
    }

    pub async fn delete_stream(&self, stream_id: u32) -> Result<(), ApiError> {
        self.delete(&format!("/streams/{stream_id}"), &[]).await
    }

    /// Like [`Self::create_stream`], the reply is not decoded.
    pub async fn create_topic(&self, stream_id: u32, topic: &CreateTopic) -> Result<(), ApiError> {
        let path = format!("/streams/{stream_id}/topics");
        let response = self.send_json(Request::post(&url(&path)), topic).await?;
        check_status(response).await.map(drop)
    }

    pub async fn update_topic(
        &self,
        stream_id: u32,
        topic_id: u32,
        update: &TopicUpdate,
    ) -> Result<(), ApiError> {
        let path = format!("/streams/{stream_id}/topics/{topic_id}");
        let response = self.send_json(Request::put(&url(&path)), update).await?;
        check_status(response).await.map(drop)
    }

    pub async fn delete_topic(&self, stream_id: u32, topic_id: u32) -> Result<(), ApiError> {
        self.delete(&format!("/streams/{stream_id}/topics/{topic_id}"), &[])
            .await
    }

    pub async fn create_partitions(
        &self,
        stream_id: u32,
        topic_id: u32,
        partitions_count: u32,
    ) -> Result<(), ApiError> {
        let path = format!("/streams/{stream_id}/topics/{topic_id}/partitions");
        let response = self
            .send_json(
                Request::post(&url(&path)),
                &CreatePartitions { partitions_count },
            )
            .await?;
        check_status(response).await.map(drop)
    }

    /// The server removes the newest partitions, so only a count is sent.
    pub async fn delete_partitions(
        &self,
        stream_id: u32,
        topic_id: u32,
        partitions_count: u32,
    ) -> Result<(), ApiError> {
        self.delete(
            &format!("/streams/{stream_id}/topics/{topic_id}/partitions"),
            &DeletePartitions { partitions_count }.query(),
        )
        .await
    }

    /// Reads without committing, so browsing never moves a consumer offset.
    pub async fn poll_messages(
        &self,
        stream_id: u32,
        topic_id: u32,
        partition_id: u32,
        offset: u64,
        count: u32,
    ) -> Result<PolledMessages, ApiError> {
        let query = [
            ("kind", "offset".to_owned()),
            ("value", offset.to_string()),
            ("count", count.to_string()),
            ("auto_commit", "false".to_owned()),
            ("partition_id", partition_id.to_string()),
        ];
        self.get(
            &format!("/streams/{stream_id}/topics/{topic_id}/messages"),
            &query,
        )
        .await
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, ApiError> {
        // Lives until the body is read, so dropping this future, as a
        // cancelled task or resource does, also stops the browser's request.
        let abort = AbortOnDrop::new();
        let builder = Request::get(&url(path))
            .query(query.iter().map(|(key, value)| (*key, value.as_str())))
            .abort_signal(abort.signal().as_ref());
        decode(self.send(builder).await?).await
    }

    async fn get_text(&self, path: &str) -> Result<String, ApiError> {
        let abort = AbortOnDrop::new();
        let builder = Request::get(&url(path)).abort_signal(abort.signal().as_ref());
        let body = body(self.send(builder).await?).await?;
        String::from_utf8(body).map_err(|error| ApiError::Decode(error.to_string()))
    }

    async fn delete(&self, path: &str, query: &[(&str, String)]) -> Result<(), ApiError> {
        let builder = Request::delete(&url(path))
            .query(query.iter().map(|(key, value)| (*key, value.as_str())));
        check_status(self.send(builder).await?).await.map(drop)
    }

    async fn send(&self, builder: RequestBuilder) -> Result<Response, ApiError> {
        self.authorize(builder)
            .send()
            .await
            .map_err(|error| ApiError::Network(error.to_string()))
    }

    async fn send_json<B: Serialize>(
        &self,
        builder: RequestBuilder,
        body: &B,
    ) -> Result<Response, ApiError> {
        self.authorize(builder)
            .json(body)
            .map_err(|error| ApiError::Network(error.to_string()))?
            .send()
            .await
            .map_err(|error| ApiError::Network(error.to_string()))
    }

    fn authorize(&self, builder: RequestBuilder) -> RequestBuilder {
        match &self.access_token {
            Some(token) => builder.header("Authorization", &format!("Bearer {token}")),
            None => builder,
        }
    }
}

/// Aborts its request when dropped. Aborting a request that already
/// finished does nothing.
struct AbortOnDrop(Option<AbortController>);

impl AbortOnDrop {
    /// Without `AbortController` the request still runs, it just cannot be
    /// stopped early.
    fn new() -> Self {
        Self(AbortController::new().ok())
    }

    fn signal(&self) -> Option<AbortSignal> {
        self.0.as_ref().map(AbortController::signal)
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(controller) = &self.0 {
            controller.abort();
        }
    }
}

#[derive(Debug)]
struct InFlight;

impl InFlight {
    fn start() -> Self {
        REQUESTS_IN_FLIGHT.set(REQUESTS_IN_FLIGHT.get() + 1);
        Self
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        REQUESTS_IN_FLIGHT.set(REQUESTS_IN_FLIGHT.get() - 1);
    }
}

fn url(path: &str) -> String {
    let base = API_BASE_URL.get().map_or("", String::as_str);
    format!("{base}{path}")
}

async fn decode<T: DeserializeOwned>(response: Response) -> Result<T, ApiError> {
    serde_json::from_slice(&body(response).await?)
        .map_err(|error| ApiError::Decode(error.to_string()))
}

/// Reads the body as bytes, because `Response::json` and `Response::text` go
/// through one JS string, which browsers cap well below a page of large
/// messages.
async fn body(response: Response) -> Result<Vec<u8>, ApiError> {
    check_status(response)
        .await?
        .binary()
        .await
        .map_err(|error| ApiError::Network(error.to_string()))
}

async fn check_status(response: Response) -> Result<Response, ApiError> {
    match response.status() {
        200..=299 => Ok(response),
        401 => Err(ApiError::Unauthorized),
        403 => Err(ApiError::Forbidden),
        404 => Err(ApiError::NotFound),
        status => {
            let body = response.text().await.unwrap_or_default();
            Err(match serde_json::from_str::<ErrorBody>(&body) {
                Ok(error) => ApiError::Rejected {
                    status,
                    reason: error.reason,
                },
                Err(_) => ApiError::Status { status, body },
            })
        }
    }
}

/// The JSON body the server attaches to rejected requests.
#[derive(Deserialize)]
struct ErrorBody {
    reason: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_refusal_should_know_the_write_did_not_apply() {
        let invalid = ApiError::Rejected {
            status: 400,
            reason: "invalid".to_owned(),
        };
        for refused in [ApiError::Unauthorized, ApiError::NotFound, invalid] {
            assert!(!refused.may_have_applied(), "{refused:?}");
        }
    }

    #[test]
    fn given_timeout_or_lost_reply_should_treat_the_write_as_unknown() {
        let not_committed = ApiError::Rejected {
            status: 504,
            reason: "not committed".to_owned(),
        };
        let unavailable = ApiError::Status {
            status: 503,
            body: String::new(),
        };
        let lost = ApiError::Network("connection reset".to_owned());
        for unknown in [not_committed, unavailable, lost] {
            assert!(unknown.may_have_applied(), "{unknown:?}");
        }
    }
}
