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

use crate::diagnostic_events::diagnostic_event_channel;
use crate::driver::{
    DeferredLease, MAX_DEFERRED_REQUESTS, OperationDriver, fetch_error_is_uncertain,
};
use crate::http::http_transport::HttpTransport;
use crate::links::{committing_cancel_requested, committing_cancelled, mark_committing_cancelled};
use crate::prelude::{Client, HttpClientConfig, IggyError, NonZeroIggyDuration};
use crate::vsr::REFUSAL_RETRY_MAX_INTERVAL;
use async_broadcast::{Receiver, Sender};
use async_trait::async_trait;
use bytes::Bytes;
use iggy_binary_protocol::{MAX_MESSAGE_PAYLOAD_SIZE, MAX_RECORD_SIZE};
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::poll_messages::DEFAULT_PARTITION_ID;
use iggy_common::{
    ConnectionString, ConnectionStringUtils, ConsumerGroupClientState, DecodeError,
    DeferredPollOptions, DiagnosticEvent, HttpConnectionStringOptions, HttpMethod, Identifier,
    IdentityInfo, MIN_DEFERRED_POLL_REPLY_MARGIN_US, PartitionContext, PollMessages,
    PolledMessages, PollingKind, SendMessagesResponse, TransportProtocol, UndecodedRecord,
    validate_api_url,
};
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderValue};
use reqwest::{Method, Response, StatusCode, Url};
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware, RequestBuilder};
use reqwest_retry::{
    DefaultRetryableStrategy, RetryDecision, RetryPolicy, RetryTransientMiddleware, Retryable,
    RetryableStrategy, policies::ExponentialBackoff,
};
use reqwest_tracing::{SpanBackendWithUrl, TracingMiddleware};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
#[cfg(all(test, target_os = "macos"))]
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::time::{Instant, sleep, timeout_at};

#[derive(Clone, Copy)]
enum DeadlineMode {
    /// Only stops refusal retries at the deadline; leaves the reqwest middleware intact.
    RefusalRetriesOnly,
    /// Enforces any active caller deadline across the HTTP request, retries, and response handling.
    BoundRequest,
}

#[derive(Clone, Copy, Default)]
enum WriteState {
    #[default]
    Unsent,
    InFlight,
    Committed,
    Cancelled,
}

tokio::task_local! {
    static HTTP_WRITE: Arc<Mutex<WriteState>>;
    static HTTP_ATTEMPT: Arc<()>;
}

/// Runs an HTTP message write under `deadline`, tracking whether the request body has left the
/// client. A 201 Created response confirms the write even if reading or decoding the
/// confirmations fails.
pub(crate) async fn track_http_write(
    send: impl Future<Output = Result<SendMessagesResponse, IggyError>>,
    deadline: impl Future<Output = ()>,
) -> Result<SendMessagesResponse, IggyError> {
    if iggy_common::binary_deadline_in_force().is_some_and(|limit| Instant::now() >= limit) {
        // The refusal waits for nothing, so a caller that retries at once would never yield.
        tokio::task::coop::consume_budget().await;
        return Err(IggyError::TransientNotAccepted);
    }
    let state = Arc::<Mutex<WriteState>>::default();
    tokio::select! {
        biased;
        result = HTTP_WRITE.scope(Arc::clone(&state), send) => match result {
            Err(_) if matches!(*state.lock().unwrap_or_else(PoisonError::into_inner), WriteState::Committed) => {
                Ok(crate::clients::producer::no_confirmations())
            }
            result => result,
        },
        () = deadline => {
            let previous = std::mem::replace(&mut *state.lock().unwrap_or_else(PoisonError::into_inner), WriteState::Cancelled);
            match previous {
                WriteState::Committed => Ok(crate::clients::producer::no_confirmations()),
                WriteState::InFlight => Err(IggyError::TransientNotCommitted),
                WriteState::Unsent | WriteState::Cancelled => Err(IggyError::TransientNotAccepted),
            }
        }
    }
}

fn with_json_body(request: RequestBuilder, body: Bytes) -> RequestBuilder {
    let request = request.header(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let Ok(state) = HTTP_WRITE.try_with(Arc::clone) else {
        return request.body(body);
    };
    let attempt = HTTP_ATTEMPT.with(Arc::downgrade);
    let length = body.len();
    let stream = futures::stream::once(async move {
        let mut current = state.lock().unwrap_or_else(PoisonError::into_inner);
        if attempt.strong_count() == 0 || !matches!(*current, WriteState::Unsent) {
            return Err(std::io::Error::from(std::io::ErrorKind::Interrupted));
        }
        *current = WriteState::InFlight;
        drop(current);
        Ok(body)
    });
    request
        .header(CONTENT_LENGTH, length)
        .body(reqwest::Body::wrap_stream(stream))
}

/// The first pause before a request refused with [`IggyError::LifecycleBusy`] or
/// [`IggyError::FreeSpaceReserveReached`] is sent again.
const REFUSAL_RETRY_INTERVAL: Duration = Duration::from_millis(50);
/// No retry of a [`IggyError::LifecycleBusy`] or [`IggyError::FreeSpaceReserveReached`]
/// refusal starts past this budget, which matches the time the binary transports wait for one
/// reply.
const REFUSAL_RETRY_BUDGET: Duration = Duration::from_secs(30);

/// The query key of [`iggy_common::PollMessages::auto_commit`].
const AUTO_COMMIT_QUERY_KEY: &str = "auto_commit";

/// Bounds the JSON of a poll reply per byte of records, and of its error body.
const MAX_JSON_EXPANSION: usize = 16;
/// The JSON of the largest record: a base64 payload, and its headers at the full expansion.
const MAX_RECORD_JSON_SIZE: usize = MAX_MESSAGE_PAYLOAD_SIZE.div_ceil(3) * 4
    + (MAX_RECORD_SIZE - MAX_MESSAGE_PAYLOAD_SIZE) * MAX_JSON_EXPANSION;

/// The largest body of a 507 that a write reads. The server's refusal is a short object.
const MAX_REFUSAL_BODY_SIZE: usize = 4096;

/// The first local operation id. Binary request ids also start at 1, because request 0
/// registers the session, so no transport reports operation 0.
const FIRST_OPERATION_ID: u64 = 1;

const PUBLIC_PATHS: &[&str] = &[
    "/",
    "/ping",
    "/users/login",
    "/users/refresh-token",
    "/personal-access-tokens/login",
];

/// Heap-allocated internal state of [`HttpClient`], kept out of line so `ClientWrapper::Http`
/// stays compact across platforms where `std::sync::Mutex` is large.
#[derive(Debug)]
struct HttpClientState {
    retry_policy: ExponentialBackoff,
    deferred_leases: tokio::sync::Semaphore,
    access_token: IggyRwLock<String>,
    /// The partitions blocked by a poll with `auto_commit` whose outcome is unknown, by the
    /// local operation id that `abandon_operation` takes.
    progress_blocks: Mutex<BTreeMap<u64, ProgressKey>>,
    /// One progress poll of a partition at a time, so a poll checks the block that the poll
    /// before it left. Each lane is keyed without its incarnation.
    progress_lanes: Mutex<HashMap<ProgressKey, Arc<tokio::sync::Mutex<()>>>>,
    next_operation_id: AtomicU64,
    /// HTTP keeps no connection, so no event is ever published here. The
    /// channel exists only because the `Client` trait requires
    /// `subscribe_events`.
    events: (Sender<DiagnosticEvent>, Receiver<DiagnosticEvent>),
}

/// HTTP client for interacting with the Iggy API.
/// It requires a valid API URL.
#[derive(Debug)]
pub struct HttpClient {
    /// The URL of the Iggy API.
    pub api_url: Url,
    pub(crate) heartbeat_interval: NonZeroIggyDuration,
    client: reqwest::Client,
    /// The contexts that fence sends to an explicit partition, read from the topic details.
    pub(super) send_contexts: ConsumerGroupClientState,
    state: Box<HttpClientState>,
}

#[async_trait]
impl Client for HttpClient {
    async fn connect(&self) -> Result<(), IggyError> {
        Ok(())
    }

    async fn disconnect(&self) -> Result<(), IggyError> {
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), IggyError> {
        Ok(())
    }

    async fn subscribe_events(&self) -> Receiver<DiagnosticEvent> {
        self.state.events.1.clone()
    }

    async fn abandon_operation(&self, op: u64) -> Result<(), IggyError> {
        let abandoned = self
            .progress_blocks()
            .remove(&op)
            .map(drop)
            .ok_or(IggyError::OperationNotRetained(op));
        if abandoned.is_err() {
            // The refusal waits for nothing, so a caller that retries at once would never yield.
            tokio::task::coop::consume_budget().await;
        }
        abandoned
    }
}

impl Default for HttpClient {
    #[expect(
        clippy::unwrap_used,
        reason = "the default config names a valid API URL, the only input that create checks"
    )]
    fn default() -> Self {
        Self::create(Arc::new(HttpClientConfig::default())).unwrap()
    }
}

#[async_trait]
impl HttpTransport for HttpClient {
    /// Get full URL for the provided path.
    fn get_url(&self, path: &str) -> Result<Url, IggyError> {
        self.api_url
            .join(path)
            .map_err(|_| IggyError::CannotParseUrl)
    }

    /// Invoke HTTP GET request to the Iggy API.
    async fn get(&self, path: &str) -> Result<Response, IggyError> {
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute(Method::GET, url, false, |request| request)
            .await
    }

    /// Invoke HTTP GET request to the Iggy API with query parameters.
    async fn get_with_query<T: Serialize + Sync + ?Sized>(
        &self,
        path: &str,
        query: &T,
    ) -> Result<Response, IggyError> {
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute(Method::GET, url, false, |request| request.query(query))
            .await
    }

    /// Invoke HTTP POST request to the Iggy API.
    async fn post<T: Serialize + Sync + ?Sized>(
        &self,
        path: &str,
        payload: &T,
    ) -> Result<Response, IggyError> {
        let body = json_body(payload)?;
        self.execute_with_json_body(Method::POST, path, body, refusal_retry_deadline())
            .await
    }

    /// Invoke HTTP PUT request to the Iggy API.
    async fn put<T: Serialize + Sync + ?Sized>(
        &self,
        path: &str,
        payload: &T,
    ) -> Result<Response, IggyError> {
        let body = json_body(payload)?;
        self.execute_with_json_body(Method::PUT, path, body, refusal_retry_deadline())
            .await
    }

    /// Invoke HTTP DELETE request to the Iggy API.
    async fn delete(&self, path: &str) -> Result<Response, IggyError> {
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute(Method::DELETE, url, true, |request| request)
            .await
    }

    /// Invoke HTTP DELETE request to the Iggy API with query parameters.
    async fn delete_with_query<T: Serialize + Sync + ?Sized>(
        &self,
        path: &str,
        query: &T,
    ) -> Result<Response, IggyError> {
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute(Method::DELETE, url, true, |request| request.query(query))
            .await
    }

    async fn send_http_request(
        &self,
        method: HttpMethod,
        path: &str,
        body: Option<Bytes>,
    ) -> Result<Bytes, IggyError> {
        let method = Method::from_bytes(<&str>::from(method).as_bytes())
            .map_err(|_| IggyError::InvalidHttpRequest)?;
        let url = self.get_url(path)?;
        // A raw poll asks for `auto_commit` in its query, so the query tells whether a GET writes.
        let may_commit = method != Method::GET
            || url.query_pairs().any(|(key, value)| {
                key == AUTO_COMMIT_QUERY_KEY && value.parse::<bool>() == Ok(true)
            });
        let response = self
            .execute(method, url, may_commit, |request| match &body {
                Some(body) => request.body(body.clone()),
                None => request,
            })
            .await?;
        response
            .bytes()
            .await
            .map_err(|_| IggyError::InvalidHttpRequest)
    }

    /// Returns true if the client is authenticated.
    async fn is_authenticated(&self) -> bool {
        let token = self.state.access_token.read().await;
        !token.is_empty()
    }

    /// Set the access token.
    async fn set_access_token(&self, token: Option<String>) {
        let mut current_token = self.state.access_token.write().await;
        if let Some(token) = token {
            *current_token = token;
        } else {
            *current_token = String::new();
        }
    }

    /// Set the access token from the provided identity.
    async fn set_token_from_identity(&self, identity: &IdentityInfo) -> Result<(), IggyError> {
        let Some(access_token) = identity.access_token.as_ref() else {
            return Err(IggyError::JwtMissing);
        };
        self.set_access_token(Some(access_token.token.clone()))
            .await;
        Ok(())
    }
}

impl HttpClient {
    /// Sends a deferred poll. Only a refusal that admitted nothing is sent again, within the
    /// request timeout. A progress poll, one with `auto_commit` or from
    /// [`PollingKind::Next`], fails with [`IggyError::PartitionLaneBlocked`] while its partition
    /// is blocked, and the progress polls of one partition run one at a time.
    ///
    /// The server stores the offset of a poll with `auto_commit` before it answers, and it can
    /// still store it after the client gives up. So such a poll that may have reached the
    /// server fails with [`IggyError::FetchProgressUncertain`] unless its answer proves the
    /// outcome, and a caller that drops it after the send gets the same block: the partition
    /// stays blocked until `abandon_operation`. A failure after the connect proves the outcome
    /// only as a 503 or a 404, or as another 4xx whose error id [`fetch_error_is_uncertain`]
    /// takes as proof, as on binary.
    #[expect(
        clippy::too_many_lines,
        reason = "deferred HTTP poll loop keeps lane, lease, cancellation, and retry checks together"
    )]
    pub(super) async fn get_deferred_poll(
        &self,
        path: &str,
        poll: &PollMessages,
        options: DeferredPollOptions,
    ) -> Result<PolledMessages, DecodeError> {
        options
            .validate(poll.count)
            .map_err(DecodeError::without_record)?;
        let key = ProgressKey::new(
            &poll.stream_id,
            &poll.topic_id,
            poll.partition_id.unwrap_or(DEFAULT_PARTITION_ID),
            poll.strategy.context(),
        );
        let progress = poll.auto_commit || poll.strategy.kind == PollingKind::Next;
        // Before the lease wait, so a client full of waiting polls cannot hide the block
        // behind `TransientNotAccepted`.
        if progress {
            self.fail_if_progress_blocked(&key)
                .await
                .map_err(DecodeError::without_record)?;
        }
        let limit = deferred_reply_limit(options.max_bytes);
        let started = Instant::now();
        let mut deadline = started + options.request_timeout.get_duration();
        if let Some(caller_limit) = caller_deadline() {
            deadline = deadline.min(caller_limit);
        }
        if poll.auto_commit && committing_cancel_requested() {
            mark_committing_cancelled();
            // Nothing before this refusal has to wait, so a caller that retries at once would
            // never yield to another task.
            tokio::task::coop::consume_budget().await;
            return Err(DecodeError::without_record(IggyError::TransientNotAccepted));
        }
        let _lane = if progress {
            Some(tokio::select! {
                biased;
                () = committing_cancelled(), if poll.auto_commit => {
                    mark_committing_cancelled();
                    return Err(DecodeError::without_record(IggyError::TransientNotAccepted));
                }
                lane = self.progress_lane(&key, deadline) => {
                    lane.map_err(DecodeError::without_record)?
                }
            })
        } else {
            None
        };
        let _permit =
            DeferredLease::acquire(&self.state.deferred_leases, deadline, poll.auto_commit)
                .await
                .map_err(DecodeError::without_record)?;
        let url = self.get_url(path).map_err(DecodeError::without_record)?;
        self.fail_if_not_authenticated(path)
            .await
            .map_err(DecodeError::without_record)?;
        let mut retry_interval = REFUSAL_RETRY_INTERVAL;
        loop {
            if poll.auto_commit && committing_cancel_requested() {
                mark_committing_cancelled();
                return Err(DecodeError::without_record(IggyError::TransientNotAccepted));
            }
            // Another call can block the partition during the lane wait or a retry pause.
            if progress {
                self.fail_if_progress_blocked(&key)
                    .await
                    .map_err(DecodeError::without_record)?;
            }
            let Some(budget_left) = deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| *remaining >= Duration::from_micros(1))
            else {
                return Err(DecodeError::without_record(IggyError::TransientNotAccepted));
            };
            let request = {
                let token = self.state.access_token.read().await;
                let mut remaining = options
                    .remaining(started.elapsed())
                    .map_err(DecodeError::without_record)?;
                let clamped_timeout = remaining.request_timeout.get_duration().min(budget_left);
                let max_wait_cap = clamped_timeout
                    .saturating_sub(Duration::from_micros(MIN_DEFERRED_POLL_REPLY_MARGIN_US));
                remaining.request_timeout = clamped_timeout.into();
                remaining.max_wait = remaining.max_wait.get_duration().min(max_wait_cap).into();
                // Deferred auto-commits cannot replay an ambiguous transport failure. A proxy may
                // send a GET again, so a poll that stores its offset is a POST.
                let request = if poll.auto_commit {
                    self.client.post(url.clone())
                } else {
                    self.client.get(url.clone())
                };
                request
                    .bearer_auth(token.as_str())
                    .query(poll)
                    .query(&[
                        ("wait_us", remaining.max_wait.as_micros()),
                        ("min_count", u64::from(remaining.min_count)),
                        ("max_bytes", u64::from(remaining.max_bytes)),
                        ("request_timeout_us", remaining.request_timeout.as_micros()),
                    ])
                    .timeout(remaining.request_timeout.get_duration())
            };
            if poll.auto_commit && committing_cancel_requested() {
                mark_committing_cancelled();
                return Err(DecodeError::without_record(IggyError::TransientNotAccepted));
            }
            // Armed before the send, because HTTP cannot tell when the request leaves.
            let attempt = self.poll_attempt(&key, poll.auto_commit);
            let error = match Self::deferred_reply(request, poll, limit, deadline).await {
                Ok(messages) => {
                    attempt.settle();
                    return Ok(messages);
                }
                Err(PollFailure::Refused(error)) => {
                    attempt.settle();
                    error
                }
                Err(PollFailure::Unknown(error)) => {
                    return Err(DecodeError::without_record(attempt.unknown(error)));
                }
                // The body is not a batch, so it goes out as it came for a diagnosis.
                Err(PollFailure::Undecoded(body)) => {
                    return Err(DecodeError {
                        error: attempt.unknown(IggyError::InvalidJsonResponse),
                        record: Some(Box::new(UndecodedRecord {
                            offset: None,
                            bytes: body,
                        })),
                    });
                }
            };
            if !matches!(
                error,
                IggyError::TransientNotAccepted | IggyError::DeferredPollCapacityExceeded
            ) {
                return Err(DecodeError::without_record(error));
            }
            if Instant::now() + retry_interval >= deadline {
                return Err(DecodeError::without_record(error));
            }
            tokio::select! {
                biased;
                () = committing_cancelled(), if poll.auto_commit => {
                    mark_committing_cancelled();
                    return Err(DecodeError::without_record(IggyError::TransientNotAccepted));
                }
                () = sleep(retry_interval) => {}
            }
            retry_interval = (retry_interval * 2).min(REFUSAL_RETRY_MAX_INTERVAL);
        }
    }

    /// Sends one attempt of a deferred poll and decodes its answer, whose body may take up to
    /// `limit` bytes. A decoded batch records `poll.strategy` as its request start.
    async fn deferred_reply(
        request: reqwest::RequestBuilder,
        poll: &PollMessages,
        limit: usize,
        deadline: Instant,
    ) -> Result<PolledMessages, PollFailure> {
        let sent = match timeout_at(deadline, request.send()).await {
            Ok(result) => result.map_err(reqwest_middleware::Error::Reqwest),
            Err(_) => {
                return Err(if poll.auto_commit {
                    PollFailure::Unknown(IggyError::TransientNotCommitted)
                } else {
                    PollFailure::Refused(IggyError::TransientNotAccepted)
                });
            }
        };
        let uncertain = may_have_committed(&sent);
        let mut response = sent.map_err(|error| {
            if uncertain {
                if !poll.auto_commit
                    && matches!(error, reqwest_middleware::Error::Reqwest(ref req) if req.is_timeout())
                {
                    PollFailure::Refused(IggyError::TransientNotAccepted)
                } else {
                    PollFailure::Unknown(IggyError::TransientNotCommitted)
                }
            } else {
                PollFailure::Refused(IggyError::InvalidHttpRequest)
            }
        })?;
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|length| length > limit as u64)
        {
            return Err(PollFailure::Unknown(IggyError::InvalidSizeBytes));
        }
        let mut body = Vec::new();
        while let Some(chunk) = timeout_at(deadline, response.chunk())
            .await
            .map_err(|_| PollFailure::Unknown(IggyError::TransientNotCommitted))?
            .map_err(|_| PollFailure::Unknown(IggyError::TransientNotCommitted))?
        {
            if chunk.len() > limit.saturating_sub(body.len()) {
                return Err(PollFailure::Unknown(IggyError::InvalidSizeBytes));
            }
            body.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            let reason = String::from_utf8_lossy(&body).into_owned();
            // A 503 refuses a poll before the server takes it, and the server sends a 404 only
            // before the read or for a partition that its owner does not have. The server
            // checks a poll again after the read, so another 4xx proves the outcome only with
            // an error that binary also takes as proof.
            let proved = matches!(
                status,
                StatusCode::SERVICE_UNAVAILABLE | StatusCode::NOT_FOUND
            ) || (status.is_client_error()
                && error_id(&reason)
                    .is_some_and(|id| !fetch_error_is_uncertain(&IggyError::from_code(id))));
            let error = Self::response_error(status, reason);
            return Err(if proved {
                PollFailure::Refused(error)
            } else {
                PollFailure::Unknown(error)
            });
        }
        let mut messages: PolledMessages = match serde_json::from_slice(&body) {
            Ok(messages) => messages,
            Err(_) => return Err(PollFailure::Undecoded(Bytes::from(body))),
        };
        if messages.count > poll.count || messages.messages.len() != messages.count as usize {
            return Err(PollFailure::Unknown(IggyError::InvalidMessagesCount));
        }
        messages.set_request_start(&poll.strategy);
        Ok(messages)
    }

    /// Fails with [`IggyError::PartitionLaneBlocked`] while a poll with `auto_commit` of the
    /// partition of `key` has an unknown outcome. Polls that store the offset or start at it,
    /// and offset stores and deletes, check it.
    pub(super) async fn fail_if_progress_blocked(
        &self,
        key: &ProgressKey,
    ) -> Result<(), IggyError> {
        let blocking = self
            .progress_blocks()
            .iter()
            .find_map(|(&operation_id, blocked)| blocked.covers(key).then_some(operation_id));
        let Some(operation_id) = blocking else {
            return Ok(());
        };
        // Nothing before this refusal has to wait, so a caller that retries at once would never
        // yield to the task that abandons the operation.
        tokio::task::coop::consume_budget().await;
        Err(IggyError::PartitionLaneBlocked(
            key.partition_id,
            operation_id,
        ))
    }

    /// Waits until `deadline` for the progress lane of the partition of `key`, which the poll
    /// holds until it ends, also while its drop arms a block.
    async fn progress_lane(
        &self,
        key: &ProgressKey,
        deadline: Instant,
    ) -> Result<ProgressLane<'_>, IggyError> {
        let key = key.lane();
        let lane = Arc::clone(self.progress_lanes().entry(key.clone()).or_default());
        let guard = timeout_at(deadline, lane.lock_owned())
            .await
            .map_err(|_| IggyError::TransientNotAccepted)?;
        Ok(ProgressLane {
            client: self,
            key,
            guard: Some(guard),
        })
    }

    /// Whether the poll `op` still blocks its partition.
    pub(crate) fn retains_operation(&self, op: u64) -> bool {
        self.progress_blocks().contains_key(&op)
    }

    fn poll_attempt(&self, key: &ProgressKey, auto_commit: bool) -> PollAttempt<'_> {
        PollAttempt {
            client: self,
            key: key.clone(),
            commit: auto_commit
                .then(|| self.state.next_operation_id.fetch_add(1, Ordering::Relaxed)),
        }
    }

    fn progress_blocks(&self) -> MutexGuard<'_, BTreeMap<u64, ProgressKey>> {
        self.state
            .progress_blocks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn progress_lanes(&self) -> MutexGuard<'_, HashMap<ProgressKey, Arc<tokio::sync::Mutex<()>>>> {
        self.state
            .progress_lanes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Create a new HTTP client for interacting with the Iggy API using the provided API URL.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::create`].
    pub fn new(api_url: &str) -> Result<Self, IggyError> {
        Self::create(Arc::new(HttpClientConfig {
            api_url: api_url.to_string(),
            ..Default::default()
        }))
    }

    /// Create a new HTTP client for interacting with the Iggy API using the provided configuration.
    ///
    /// # Errors
    ///
    /// [`IggyError::CannotParseUrl`] or [`IggyError::InvalidApiUrl`] when `config.api_url` is not
    /// an HTTP or HTTPS URL that the client can call.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "a public signature of a published crate"
    )]
    pub fn create(config: Arc<HttpClientConfig>) -> Result<Self, IggyError> {
        validate_api_url(&config.api_url)?;
        let api_url = Url::parse(&config.api_url).map_err(|_| IggyError::CannotParseUrl)?;
        let retry_policy = ExponentialBackoff::builder().build_with_max_retries(config.retries);

        let access_token = config.jwt.clone().unwrap_or_default();

        Ok(Self {
            api_url,
            client: reqwest::Client::new(),
            heartbeat_interval: config.heartbeat_interval,
            send_contexts: ConsumerGroupClientState::new(),
            state: Box::new(HttpClientState {
                retry_policy,
                deferred_leases: tokio::sync::Semaphore::new(MAX_DEFERRED_REQUESTS),
                access_token: IggyRwLock::new(access_token),
                progress_blocks: Mutex::default(),
                progress_lanes: Mutex::default(),
                next_operation_id: AtomicU64::new(FIRST_OPERATION_ID),
                events: diagnostic_event_channel(),
            }),
        })
    }

    #[cfg(all(test, target_os = "macos"))]
    pub(super) fn with_unix_socket(mut self, socket: PathBuf) -> Result<Self, reqwest::Error> {
        self.client = reqwest::Client::builder().unix_socket(socket).build()?;
        Ok(self)
    }

    /// Create a new `HttpClient` from a connection string.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConnectionString`] when the string names another transport, the error
    /// of parsing a malformed connection string, else an error of [`Self::create`].
    pub fn from_connection_string(connection_string: &str) -> Result<Self, IggyError> {
        if ConnectionStringUtils::parse_protocol(connection_string)? != TransportProtocol::Http {
            return Err(IggyError::InvalidConnectionString);
        }

        Self::create(Arc::new(
            ConnectionString::<HttpConnectionStringOptions>::from_str(connection_string)?.into(),
        ))
    }

    /// Present the stored access token to `POST /users/refresh-token`, then
    /// swap it for the reissued one. Returns the new identity so the caller can
    /// schedule the next refresh from `IdentityInfo.access_token.expiry`
    /// (unix seconds). Scheduling is the caller's job: no auto-refresh or
    /// retry-on-401 happens anywhere in the request path.
    ///
    /// Server semantics differ and the caller must account for it:
    /// - Legacy server: one-shot. The presented token is revoked as it is
    ///   consumed, so a concurrent in-flight request still carrying the old
    ///   token may fail with 401.
    /// - the server: stateless. The old token stays valid until its natural
    ///   expiry; refreshing never revokes it.
    ///
    /// # Errors
    ///
    /// [`IggyError::AccessTokenMissing`] when the client holds no token, the error of the
    /// request, [`IggyError::InvalidJsonResponse`] when the reply does not parse, and
    /// [`IggyError::JwtMissing`] when the reply carries no token.
    pub async fn refresh_access_token(&self) -> Result<IdentityInfo, IggyError> {
        // Release the read guard before `set_token_from_identity` takes the
        // write guard on the same lock, otherwise the reissue self-deadlocks.
        let current_token = {
            let token = self.state.access_token.read().await;
            if token.is_empty() {
                return Err(IggyError::AccessTokenMissing);
            }
            token.to_owned()
        };

        let response = self
            .post(
                "/users/refresh-token",
                &RefreshToken {
                    token: current_token,
                },
            )
            .await?;
        let identity_info: IdentityInfo = response
            .json()
            .await
            .map_err(|_| IggyError::InvalidJsonResponse)?;

        self.set_token_from_identity(&identity_info).await?;
        Ok(identity_info)
    }

    /// Sends one request. Each [`IggyError::LifecycleBusy`] refusal, and each 507 that carries
    /// [`IggyError::FreeSpaceReserveReached`], proves that nothing was applied, so the request is
    /// sent again as a new one after a pause that doubles up to [`REFUSAL_RETRY_MAX_INTERVAL`],
    /// until a retry would start past [`REFUSAL_RETRY_BUDGET`]. A write whose outcome is
    /// unknown is never sent again and fails with [`IggyError::TransientNotCommitted`], and so
    /// does a write answered with a 507 that is not the server's, as a proxy can send, or whose
    /// body does not arrive whole within the deadline and [`MAX_REFUSAL_BODY_SIZE`]. The
    /// caller marks a write with `may_commit`, because a poll with `auto_commit` is a GET that
    /// writes.
    async fn execute<F>(
        &self,
        method: Method,
        url: Url,
        may_commit: bool,
        decorate: F,
    ) -> Result<Response, IggyError>
    where
        F: Fn(RequestBuilder) -> RequestBuilder + Send + Sync,
    {
        self.execute_with(
            method,
            url,
            may_commit,
            decorate,
            Self::handle_response,
            refusal_retry_deadline(),
            DeadlineMode::RefusalRetriesOnly,
        )
        .await
    }

    /// HTTP PUT for consumer-offset writes bounded by any active caller deadline.
    pub(super) async fn put_bounded<T: Serialize + Sync + ?Sized>(
        &self,
        path: &str,
        payload: &T,
    ) -> Result<Response, IggyError> {
        let body = json_body(payload)?;
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute_with(
            Method::PUT,
            url,
            true,
            |request| with_json_body(request, body.clone()),
            Self::handle_response,
            refusal_retry_deadline(),
            DeadlineMode::BoundRequest,
        )
        .await
    }

    /// HTTP GET with query for consumer-offset reads bounded by any active caller deadline.
    pub(super) async fn get_with_query_bounded<T: Serialize + Sync + ?Sized>(
        &self,
        path: &str,
        query: &T,
    ) -> Result<Response, IggyError> {
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute_with(
            Method::GET,
            url,
            false,
            |request| request.query(query),
            Self::handle_response,
            refusal_retry_deadline(),
            DeadlineMode::BoundRequest,
        )
        .await
    }

    /// HTTP DELETE with query for consumer-offset deletes bounded by any active caller deadline.
    pub(super) async fn delete_with_query_bounded<T: Serialize + Sync + ?Sized>(
        &self,
        path: &str,
        query: &T,
    ) -> Result<Response, IggyError> {
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute_with(
            Method::DELETE,
            url,
            true,
            |request| request.query(query),
            Self::handle_response,
            refusal_retry_deadline(),
            DeadlineMode::BoundRequest,
        )
        .await
    }

    /// [`Self::execute`] for a write with the JSON `body` from [`json_body`], which all attempts
    /// share. No retry of a refusal starts past `deadline`, so requests of one call can share a
    /// budget.
    pub(super) async fn execute_with_json_body(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
        deadline: Instant,
    ) -> Result<Response, IggyError> {
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute_with(
            method,
            url,
            true,
            |request| with_json_body(request, body.clone()),
            Self::handle_response,
            deadline,
            DeadlineMode::RefusalRetriesOnly,
        )
        .await
    }

    /// DELETE the session at `path`. Only the server's own unauthenticated refusal is
    /// [`IggyError::Unauthenticated`], so a proxy 401 never reads as an ended session.
    pub(crate) async fn delete_session(&self, path: &str) -> Result<Response, IggyError> {
        let url = self.get_url(path)?;
        self.fail_if_not_authenticated(path).await?;
        self.execute_with(
            Method::DELETE,
            url,
            true,
            |request| request,
            Self::handle_session_response,
            refusal_retry_deadline(),
            DeadlineMode::RefusalRetriesOnly,
        )
        .await
    }

    /// [`Self::execute`] with `handle` mapping each response, and no retry of a refusal past
    /// `deadline`. The resends of the middleware follow the retry count instead unless
    /// `deadline_mode` is [`DeadlineMode::BoundRequest`].
    #[expect(
        clippy::too_many_arguments,
        reason = "internal helper consolidating request decoration, handling, deadline and bound mode"
    )]
    async fn execute_with<F, H, R>(
        &self,
        method: Method,
        url: Url,
        may_commit: bool,
        decorate: F,
        handle: H,
        deadline: Instant,
        deadline_mode: DeadlineMode,
    ) -> Result<Response, IggyError>
    where
        F: Fn(RequestBuilder) -> RequestBuilder + Send + Sync,
        H: Fn(Response) -> R + Send + Sync,
        R: Future<Output = Result<Response, IggyError>> + Send,
    {
        let caller_limit = caller_deadline();
        let deadline = caller_limit.map_or(deadline, |limit| deadline.min(limit));
        let outcome_unknown = Arc::new(AtomicBool::new(false));
        let in_flight = may_commit
            .then(|| HTTP_WRITE.try_with(Arc::clone).ok())
            .flatten();
        // Tracked producer writes (`HTTP_WRITE`) manage their own outer deadline and
        // `WriteState` (`Unsent` vs `InFlight`); only explicitly bounded operations (consumer
        // offset reads/writes) enforce the caller deadline across the HTTP request itself.
        let request_deadline =
            if in_flight.is_none() && matches!(deadline_mode, DeadlineMode::BoundRequest) {
                caller_limit.map(|_| deadline)
            } else {
                None
            };
        let client = if in_flight.is_some() || request_deadline.is_some() {
            ClientBuilder::new(self.client.clone())
                .with(TracingMiddleware::<SpanBackendWithUrl>::new())
                .build()
        } else {
            self.retrying_client(may_commit, &outcome_unknown)
        };
        let mut pause = REFUSAL_RETRY_INTERVAL;
        loop {
            let response = if in_flight.is_some() || request_deadline.is_some() {
                self.send_bounded_request(
                    &client,
                    &method,
                    &url,
                    &decorate,
                    may_commit,
                    &outcome_unknown,
                    in_flight.as_deref(),
                    request_deadline,
                )
                .await?
            } else {
                // The token is copied into the request, so no pause or slow reply holds its lock.
                let request = {
                    let token = self.state.access_token.read().await;
                    decorate(
                        client
                            .request(method.clone(), url.clone())
                            .bearer_auth(token.as_str()),
                    )
                };
                request.send().await
            };
            // The middleware stops at such an attempt, so it was the last one.
            if outcome_unknown.load(Ordering::Relaxed) {
                return Err(IggyError::TransientNotCommitted);
            }
            let response = response.map_err(|_| IggyError::InvalidHttpRequest)?;
            let status = response.status();
            // Only the server's refusal proves that a write answered with 507 committed nothing.
            let error = if may_commit && status == StatusCode::INSUFFICIENT_STORAGE {
                let body = refusal_body(response, deadline).await;
                if !body.as_deref().is_some_and(is_free_space_refusal) {
                    return Err(IggyError::TransientNotCommitted);
                }
                if let Some(flag) = &in_flight {
                    *flag.lock().unwrap_or_else(PoisonError::into_inner) = WriteState::Unsent;
                }
                IggyError::FreeSpaceReserveReached
            } else {
                let handled = if let Some(limit) = request_deadline {
                    timeout_at(limit, handle(response)).await.map_err(|_| {
                        if may_commit {
                            IggyError::TransientNotCommitted
                        } else {
                            IggyError::TransientNotAccepted
                        }
                    })?
                } else {
                    handle(response).await
                };
                match handled {
                    Ok(ok_response) => return Ok(ok_response),
                    Err(error) => error,
                }
            };
            let retryable = matches!(
                (status, &error),
                (
                    StatusCode::INSUFFICIENT_STORAGE,
                    IggyError::FreeSpaceReserveReached
                ) | (_, IggyError::LifecycleBusy)
            );
            if !retryable || Instant::now() + pause >= deadline {
                return Err(error);
            }
            sleep(pause).await;
            // The sleep can end late, and no retry starts past the deadline.
            if Instant::now() >= deadline {
                return Err(error);
            }
            pause = (pause * 2).min(REFUSAL_RETRY_MAX_INTERVAL);
        }
    }

    /// Executes an HTTP request with the same retry policy and safety strategy as
    /// [`Self::retrying_client`], optionally updating `state` and bounding every attempt and
    /// retry wait by `request_deadline`.
    #[expect(
        clippy::too_many_arguments,
        reason = "internal helper threading the request, retry strategy, tracking state, and deadline"
    )]
    async fn send_bounded_request<F>(
        &self,
        client: &ClientWithMiddleware,
        method: &Method,
        url: &Url,
        decorate: &F,
        may_commit: bool,
        outcome_unknown: &Arc<AtomicBool>,
        state: Option<&Mutex<WriteState>>,
        request_deadline: Option<Instant>,
    ) -> Result<Result<Response, reqwest_middleware::Error>, IggyError>
    where
        F: Fn(RequestBuilder) -> RequestBuilder + Send + Sync,
    {
        let strategy = SafeResends {
            may_commit,
            outcome_unknown: Arc::clone(outcome_unknown),
        };
        let mut past_retries = 0_u32;
        loop {
            if let Some(limit) = request_deadline
                && Instant::now() >= limit
            {
                return Err(IggyError::TransientNotAccepted);
            }
            let attempt = state.map(|_| Arc::new(()));
            let request = {
                let token = self.state.access_token.read().await;
                let build = || {
                    decorate(
                        client
                            .request(method.clone(), url.clone())
                            .bearer_auth(token.as_str()),
                    )
                };
                attempt.as_ref().map_or_else(build, |attempt| {
                    HTTP_ATTEMPT.sync_scope(Arc::clone(attempt), build)
                })
            };
            let result = if let Some(limit) = request_deadline {
                if let Ok(result) = timeout_at(limit, request.send()).await {
                    result
                } else {
                    drop(attempt);
                    if may_commit {
                        outcome_unknown.store(true, Ordering::Relaxed);
                        return Err(IggyError::TransientNotCommitted);
                    }
                    return Err(IggyError::TransientNotAccepted);
                }
            } else {
                request.send().await
            };
            drop(attempt);
            if let Some(state) = state {
                let status = result.as_ref().ok().map(Response::status);
                let is_507 = status == Some(StatusCode::INSUFFICIENT_STORAGE);
                let is_other_2xx =
                    status.is_some_and(|s| s.is_success() && s != StatusCode::CREATED);
                if status == Some(StatusCode::CREATED) {
                    *state.lock().unwrap_or_else(PoisonError::into_inner) = WriteState::Committed;
                } else if !is_507 && !is_other_2xx && !may_have_committed(&result) {
                    *state.lock().unwrap_or_else(PoisonError::into_inner) = WriteState::Unsent;
                }
            }
            if !matches!(strategy.handle(&result), Some(Retryable::Transient)) {
                return Ok(result);
            }
            let now = SystemTime::now();
            match self.state.retry_policy.should_retry(now, past_retries) {
                RetryDecision::Retry { execute_after } => {
                    let wait = execute_after.duration_since(now).unwrap_or_default();
                    if request_deadline.is_some_and(|limit| Instant::now() + wait >= limit) {
                        if let Ok(response) = &result
                            && response.status() == StatusCode::SERVICE_UNAVAILABLE
                        {
                            return Ok(result);
                        }
                        return Err(IggyError::TransientNotAccepted);
                    }
                    sleep(wait).await;
                    past_retries = past_retries.saturating_add(1);
                }
                RetryDecision::DoNotRetry => return Ok(result),
            }
        }
    }

    /// The retry middleware resends transient failures. It stops at an attempt of a write whose
    /// outcome is unknown and reports it to `outcome_unknown`, and at a 507 of a write, which
    /// [`Self::execute_with`] tells apart by its body.
    fn retrying_client(
        &self,
        may_commit: bool,
        outcome_unknown: &Arc<AtomicBool>,
    ) -> ClientWithMiddleware {
        ClientBuilder::new(self.client.clone())
            .with(TracingMiddleware::<SpanBackendWithUrl>::new())
            .with(RetryTransientMiddleware::new_with_policy_and_strategy(
                self.state.retry_policy,
                SafeResends {
                    may_commit,
                    outcome_unknown: Arc::clone(outcome_unknown),
                },
            ))
            .build()
    }

    async fn handle_response(response: Response) -> Result<Response, IggyError> {
        let status = response.status();
        if status.is_success() {
            Ok(response)
        } else {
            let reason = response
                .text()
                .await
                .unwrap_or_else(|_| "error".to_string());
            Err(Self::response_error(status, reason))
        }
    }

    /// [`Self::handle_response`], except that a 401 is [`IggyError::Unauthenticated`] only
    /// with the server's unauthenticated body.
    async fn handle_session_response(response: Response) -> Result<Response, IggyError> {
        if response.status() != StatusCode::UNAUTHORIZED {
            return Self::handle_response(response).await;
        }
        let reason = response
            .text()
            .await
            .unwrap_or_else(|_| "error".to_string());
        if error_id(&reason) == Some(IggyError::Unauthenticated.as_code()) {
            return Err(IggyError::Unauthenticated);
        }
        Err(IggyError::HttpResponseError(
            StatusCode::UNAUTHORIZED.as_u16(),
            reason,
        ))
    }

    async fn fail_if_not_authenticated(&self, path: &str) -> Result<(), IggyError> {
        if PUBLIC_PATHS.contains(&path) {
            return Ok(());
        }
        if !self.is_authenticated().await {
            return Err(IggyError::Unauthenticated);
        }
        Ok(())
    }

    fn response_error(status: StatusCode, reason: String) -> IggyError {
        if let Some(error) = typed_refusal(&reason) {
            return error;
        }
        match status {
            StatusCode::UNAUTHORIZED => IggyError::Unauthenticated,
            StatusCode::FORBIDDEN => IggyError::Unauthorized,
            StatusCode::NOT_FOUND => IggyError::ResourceNotFound(reason),
            _ => IggyError::HttpResponseError(status.as_u16(), reason),
        }
    }
}

#[derive(Debug, Serialize)]
struct RefreshToken {
    token: String,
}

/// The fields of the server's error body that name its error.
#[derive(Debug, Deserialize)]
struct ErrorBody {
    id: u32,
    code: Option<String>,
}

/// Why an attempt of a deferred poll returned no messages.
enum PollFailure {
    /// Nothing was sent, or the answer proves the outcome.
    Refused(IggyError),
    /// The attempt may have reached the server, and no answer proves what it did.
    Unknown(IggyError),
    /// The answer is not a batch. Its body goes out with the error.
    Undecoded(Bytes),
}

/// The partition of a progress call. HTTP has no partition id independent of the spelling of
/// the stream and the topic, so a key names them as the call spells them, and adds the
/// incarnation of the partition when the call carries its context. An incarnation names one
/// partition in every spelling.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ProgressKey {
    stream: String,
    topic: String,
    partition_id: u32,
    incarnation: Option<u64>,
}

/// The progress lane of one partition, held by one progress poll.
struct ProgressLane<'a> {
    client: &'a HttpClient,
    key: ProgressKey,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

/// One attempt of a deferred poll. An attempt with `auto_commit` that its caller drops before
/// it settles blocks its partition, because the server can still store the offset.
struct PollAttempt<'a> {
    client: &'a HttpClient,
    key: ProgressKey,
    /// The local operation id of an attempt with `auto_commit`.
    commit: Option<u64>,
}

impl ProgressKey {
    pub(super) fn new(
        stream: &Identifier,
        topic: &Identifier,
        partition_id: u32,
        context: Option<PartitionContext>,
    ) -> Self {
        Self {
            stream: stream.as_cow_str().into_owned(),
            topic: topic.as_cow_str().into_owned(),
            partition_id,
            // Metadata revisions start at 1, so incarnation 0 is a context that was never read.
            incarnation: context
                .map(|context| context.incarnation)
                .filter(|incarnation| *incarnation != 0),
        }
    }

    /// Whether a block of `self` covers a call of `other`.
    fn covers(&self, other: &Self) -> bool {
        self.partition_id == other.partition_id
            && ((self.stream == other.stream && self.topic == other.topic)
                || (self.incarnation.is_some() && self.incarnation == other.incarnation))
    }

    fn lane(&self) -> Self {
        Self {
            incarnation: None,
            ..self.clone()
        }
    }
}

impl Drop for ProgressLane<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        let mut lanes = self.client.progress_lanes();
        if lanes
            .get(&self.key)
            .is_some_and(|lane| Arc::strong_count(lane) == 1)
        {
            let _: Option<Arc<tokio::sync::Mutex<()>>> = lanes.remove(&self.key);
        }
    }
}

impl PollAttempt<'_> {
    /// The answer proved the outcome, so the partition stays open.
    fn settle(mut self) {
        self.commit = None;
    }

    /// The error of an attempt with an unknown outcome. With `auto_commit`, it is
    /// [`IggyError::FetchProgressUncertain`], and the partition stays blocked.
    fn unknown(self, error: IggyError) -> IggyError {
        self.commit.map_or(error, IggyError::FetchProgressUncertain)
    }
}

impl Drop for PollAttempt<'_> {
    fn drop(&mut self) {
        if let Some(operation_id) = self.commit {
            let _: Option<ProgressKey> = self
                .client
                .progress_blocks()
                .insert(operation_id, self.key.clone());
        }
    }
}

/// Resends what the default strategy calls transient, but never a write that may have committed.
struct SafeResends {
    may_commit: bool,
    outcome_unknown: Arc<AtomicBool>,
}

impl RetryableStrategy for SafeResends {
    fn handle(&self, result: &Result<Response, reqwest_middleware::Error>) -> Option<Retryable> {
        if !self.may_commit {
            return DefaultRetryableStrategy.handle(result);
        }
        // The strategy sees no body, and only the body tells the server's refusal of a send
        // from a proxy's 507, which can come after the server stored the write.
        if result
            .as_ref()
            .is_ok_and(|response| response.status() == StatusCode::INSUFFICIENT_STORAGE)
        {
            return Some(Retryable::Fatal);
        }
        if may_have_committed(result) {
            self.outcome_unknown.store(true, Ordering::Relaxed);
            return Some(Retryable::Fatal);
        }
        DefaultRetryableStrategy.handle(result)
    }
}

/// HTTP has no request dedup, so a resend is a new request that can apply a write twice. A 503
/// refuses a request before the server takes it, and a request that was never built or never
/// connected was never sent.
fn may_have_committed(result: &Result<Response, reqwest_middleware::Error>) -> bool {
    match result {
        Ok(response) => {
            response.status().is_server_error()
                && response.status() != StatusCode::SERVICE_UNAVAILABLE
        }
        Err(reqwest_middleware::Error::Reqwest(error)) => {
            !error.is_builder() && !error.is_connect()
        }
        Err(reqwest_middleware::Error::Middleware(_)) => false,
    }
}

/// The largest body of a poll reply, which holds up to `max_bytes` of records or one larger
/// first record.
fn deferred_reply_limit(max_bytes: u32) -> usize {
    (max_bytes as usize)
        .saturating_mul(MAX_JSON_EXPANSION)
        .max(MAX_RECORD_JSON_SIZE)
}

/// Earlier of the caller's binary/blocking deadline and any active store drain deadline.
fn caller_deadline() -> Option<Instant> {
    let binary = iggy_common::binary_deadline_in_force();
    let store = OperationDriver::current_store_deadline();
    match (binary, store) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// When the [`REFUSAL_RETRY_BUDGET`] of a request that starts now ends, capped by any caller
/// deadline in force.
pub(super) fn refusal_retry_deadline() -> Instant {
    let default_deadline = Instant::now() + REFUSAL_RETRY_BUDGET;
    caller_deadline().map_or(default_deadline, |limit| default_deadline.min(limit))
}

/// The JSON body of a write.
pub(super) fn json_body<T: Serialize + ?Sized>(payload: &T) -> Result<Bytes, IggyError> {
    serde_json::to_vec(payload)
        .map(Bytes::from)
        .map_err(|_| IggyError::InvalidHttpRequest)
}

/// Decodes the refusals the client acts on: a producer never repeats `RequestTooOld`, a send
/// refreshes its context once on `HistoryUnavailable`, `LifecycleBusy` is retried,
/// non-admission and capacity refusals permit a retry without risking duplicate progress, a
/// poll refused for its byte limit returns `InvalidSizeBytes`, and a topic refused for a factor
/// above the node count returns `InvalidReplicationFactor`, and a read of tiered data that the
/// object store refused for good returns `TieredReadFailed`, as over the binary transports. The
/// cluster membership refusals also preserve their binary error IDs. A recognized ID takes
/// precedence over HTTP status 401, 403 or 404. `FreeSpaceReserveReached` is not one of them,
/// because only the server's 507 proves that the partition committed nothing of a write.
fn typed_refusal(body: &str) -> Option<IggyError> {
    let id = error_id(body)?;
    [
        IggyError::FeatureUnavailable,
        IggyError::RequestTooOld,
        IggyError::HistoryUnavailable,
        IggyError::LifecycleBusy,
        IggyError::TransientNotAccepted,
        IggyError::DeferredPollCapacityExceeded,
        IggyError::InvalidSizeBytes,
        IggyError::InvalidReplicationFactor,
        IggyError::TieredReadFailed,
        IggyError::ClusterRevisionChanged,
        IggyError::ClusterRequestMismatch,
        IggyError::ClusterOperationActive,
        IggyError::ClusterMigrated,
        IggyError::ClusterImportClosed,
        IggyError::ClusterMigrationProducerState,
        IggyError::ClusterMigrationUnsupportedProfile,
        IggyError::ClusterImportNotEmpty,
        IggyError::ClusterMigrationReceiptMismatch,
        IggyError::ClusterImportSignatureInvalid,
        IggyError::ClusterOriginRecoveryPending,
        IggyError::ClusterOperationNotFound,
        IggyError::ClusterNodeConflict,
        IggyError::ClusterHistoryFull,
        IggyError::ClusterJoinRequiresAuth,
        IggyError::ClusterAdmissionRefused,
        IggyError::ClusterInvalidAdmissionExpiry,
        IggyError::ClusterMoveTargetUnchanged,
        IggyError::ClusterMovePrimaryNotInTarget,
        IggyError::ClusterNodeStorageUnknown,
        IggyError::ClusterConfigurationEpochExhausted,
        IggyError::ClusterStaticDiskConflict,
        IggyError::ClusterTransitionMismatch,
        IggyError::ClusterTransitionOutOfOrder,
        IggyError::ClusterPlacementStale,
        IggyError::ClusterNodeUnknown,
        IggyError::ClusterPlacementRefused,
        IggyError::ClusterSpareInUse,
        IggyError::ClusterOperationFinished,
        IggyError::ClusterNotMetadataVoter,
        IggyError::ClusterNotBoundLearner,
        IggyError::ClusterMetadataGroupTooSmall,
        IggyError::ClusterMetadataPrimaryNotInTarget,
        IggyError::ClusterMoveTargetNotMetadataVoter,
        IggyError::ClusterNodeHoldsCopies,
        IggyError::ClusterVoterCertificateUnpinned,
        IggyError::ClusterMetadataQuorumUnavailable,
        IggyError::ClusterCutCommitted,
        IggyError::ClusterMetadataVoterRemoved,
        IggyError::ClusterStoreClaimHeld,
        IggyError::ClusterStoreObjectsHeld,
        IggyError::ClusterActivationRequiresAuth,
        IggyError::ClusterActivationLevelMismatch,
        IggyError::ClusterActivationCancellationClosed,
        IggyError::ClusterStoreAuthorityUnknown,
    ]
    .into_iter()
    .find(|error| error.as_code() == id)
}

/// The id of the error that the server rendered into an error body.
fn error_id(body: &str) -> Option<u32> {
    error_body(body).map(|error| error.id)
}

/// Whether `body` is the server's refusal below the free-space reserve: its `id` and its `code`
/// both name [`IggyError::FreeSpaceReserveReached`].
fn is_free_space_refusal(body: &str) -> bool {
    let refusal = IggyError::FreeSpaceReserveReached;
    error_body(body).is_some_and(|error| {
        error.id == refusal.as_code() && error.code.as_deref() == Some(refusal.as_string())
    })
}

/// The fields of an error body that name the error. Only an object is one, because a derived
/// struct also takes its fields from the elements of an array. A field that appears twice makes
/// the body no error body, so a client never acts on one of two ids.
fn error_body(body: &str) -> Option<ErrorBody> {
    if !body.trim_start().starts_with('{') {
        return None;
    }
    serde_json::from_str(body).ok()
}

/// The body of a 507 to a write, or `None` when it fails, ends past `deadline` or grows over
/// [`MAX_REFUSAL_BODY_SIZE`].
async fn refusal_body(mut response: Response, deadline: Instant) -> Option<String> {
    let mut body = Vec::new();
    while let Some(chunk) = timeout_at(deadline, response.chunk()).await.ok()?.ok()? {
        if chunk.len() > MAX_REFUSAL_BODY_SIZE.saturating_sub(body.len()) {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).ok()
}

/// Unit tests for `HttpClient`.
/// TODO: Add complete unit tests for `HttpClient`.
#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::http::scripted_server::{Recorded, Reply, ScriptedServer};
    use crate::prelude::{
        ClientWrapper, Identifier, IggyClient, StreamClient, TopicClient, TopicCreateOptions,
    };
    use std::iter;

    /// The number of `LifecycleBusy` refusals scripted for a request retried until the deadline,
    /// more than the retries that fit before it.
    const REFUSALS_PAST_THE_DEADLINE: usize = 40;

    #[tokio::test(start_paused = true)]
    async fn given_an_expired_write_deadline_when_sending_should_never_poll_the_http_request() {
        let send = async { panic!("expired HTTP write started") };
        let result = iggy_common::with_binary_deadline(
            Instant::now(),
            track_http_write(send, std::future::pending()),
        )
        .await;
        assert_eq!(result.unwrap_err(), IggyError::TransientNotAccepted);
    }

    #[tokio::test]
    async fn given_an_unanswered_http_heartbeat_when_the_interval_passes_should_ping_again() {
        let server = ScriptedServer::start(vec![Reply::stall(), Reply::empty(200)]).await;
        let mut http = server.client();
        http.heartbeat_interval = "100 ms".parse().unwrap();
        let client = IggyClient::new(ClientWrapper::Http(http));
        client.connect().await.unwrap();

        tokio::time::timeout(Duration::from_secs(3), async {
            server.request_arrived().await;
            server.request_arrived().await;
        })
        .await
        .expect("one unanswered ping must not stop subsequent heartbeats");
        let requests = server.requests();
        assert!(
            requests
                .iter()
                .all(|request| request.line == "GET /ping HTTP/1.1")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_non_offset_http_call_under_binary_deadline_should_not_abort_in_flight_request()
    {
        let server = ScriptedServer::start(vec![Reply::stall()]).await;
        let client = IggyClient::new(ClientWrapper::Http(server.client()));
        let deadline = Instant::now() + Duration::from_millis(50);
        let stream = stream_id();
        let call = iggy_common::with_binary_deadline(deadline, client.delete_stream(&stream));
        let timed_out = tokio::time::timeout(Duration::from_millis(200), call).await;
        assert!(
            timed_out.is_err(),
            "non-offset HTTP calls must not be aborted by the binary operation deadline"
        );
        assert_eq!(server.requests().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_short_caller_deadline_when_sending_deferred_http_poll_should_preserve_reply_margin()
     {
        let body = serde_json::to_string(&PolledMessages::empty()).unwrap();
        let server = ScriptedServer::start(vec![Reply::text(200, &body)]).await;
        let http = server.client();
        let poll = PollMessages {
            stream_id: Identifier::numeric(1).unwrap(),
            topic_id: Identifier::numeric(1).unwrap(),
            partition_id: Some(0),
            consumer: iggy_common::Consumer::default(),
            strategy: iggy_common::PollingStrategy::offset(0),
            count: 10,
            auto_commit: false,
        };
        let options = DeferredPollOptions {
            max_wait: Duration::from_secs(5).into(),
            request_timeout: Duration::from_secs(10).into(),
            ..DeferredPollOptions::default()
        };
        let deadline = Instant::now() + Duration::from_millis(1500);
        let _polled = iggy_common::with_binary_deadline(
            deadline,
            http.get_deferred_poll("streams/1/topics/1/messages/deferred", &poll, options),
        )
        .await
        .unwrap();

        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        let line = &requests[0].line;
        let query = line
            .split_whitespace()
            .nth(1)
            .and_then(|path| path.split_once('?'))
            .map(|(_, q)| q)
            .unwrap();
        let mut wait_us = None;
        let mut request_timeout_us = None;
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k == "wait_us" {
                    wait_us = Some(v.parse::<u64>().unwrap());
                } else if k == "request_timeout_us" {
                    request_timeout_us = Some(v.parse::<u64>().unwrap());
                }
            }
        }
        let wait_us = wait_us.unwrap();
        let request_timeout_us = request_timeout_us.unwrap();
        assert!(
            wait_us == 0
                || request_timeout_us >= wait_us.saturating_add(MIN_DEFERRED_POLL_REPLY_MARGIN_US),
            "HTTP deferred poll must preserve reply margin: wait_us={wait_us}, request_timeout_us={request_timeout_us}"
        );
    }

    fn pauses(requests: &[Recorded]) -> Vec<Duration> {
        requests
            .windows(2)
            .map(|pair| pair[1].at.checked_sub(pair[0].at).unwrap())
            .collect()
    }

    fn stream_id() -> Identifier {
        Identifier::numeric(1).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn given_lifecycle_busy_when_deleting_should_retry_as_new_requests_until_it_clears() {
        let server = ScriptedServer::start(vec![
            Reply::error(400, &IggyError::LifecycleBusy),
            Reply::error(400, &IggyError::LifecycleBusy),
            Reply::empty(200),
        ])
        .await;

        server.client().delete_stream(&stream_id()).await.unwrap();

        let requests = server.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            pauses(&requests),
            [REFUSAL_RETRY_INTERVAL, REFUSAL_RETRY_INTERVAL * 2]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_lifecycle_busy_until_the_deadline_when_deleting_should_return_it() {
        let server = ScriptedServer::start(
            iter::repeat_with(|| Reply::error(400, &IggyError::LifecycleBusy))
                .take(REFUSALS_PAST_THE_DEADLINE)
                .collect(),
        )
        .await;

        let busy = server.client().delete_stream(&stream_id()).await;

        assert!(matches!(busy, Err(IggyError::LifecycleBusy)), "{busy:?}");
        let requests = server.requests();
        let pauses = pauses(&requests);
        let doubling = iter::successors(Some(REFUSAL_RETRY_INTERVAL), |pause| {
            Some((*pause * 2).min(REFUSAL_RETRY_MAX_INTERVAL))
        });
        assert_eq!(
            pauses,
            doubling.take(pauses.len()).collect::<Vec<_>>(),
            "every pause doubles up to the cap"
        );
        let last = requests.last().unwrap().at;
        assert!(last < REFUSAL_RETRY_BUDGET, "{last:?}");
        assert!(
            last + REFUSAL_RETRY_MAX_INTERVAL >= REFUSAL_RETRY_BUDGET,
            "another retry fit before the deadline: {last:?}"
        );
    }

    /// A resend is a new request, so a write that may have committed is never sent again.
    #[tokio::test(start_paused = true)]
    async fn given_write_when_it_may_have_committed_should_report_not_committed_without_resend() {
        for unknown in [
            Reply::empty(500),
            Reply::empty(502),
            Reply::error(504, &IggyError::TransientNotCommitted),
            Reply::hang_up(),
        ] {
            let server = ScriptedServer::start(vec![unknown, Reply::empty(200)]).await;

            let deleted = server.client().delete_stream(&stream_id()).await;

            assert!(
                matches!(deleted, Err(IggyError::TransientNotCommitted)),
                "{deleted:?}"
            );
            assert_eq!(server.requests().len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_write_when_resent_should_serialize_its_payload_once() {
        struct CountingPayload(AtomicU64);

        impl Serialize for CountingPayload {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                self.0.fetch_add(1, Ordering::Relaxed);
                serializer.serialize_str("payload")
            }
        }

        let server = ScriptedServer::start(vec![
            Reply::error(507, &IggyError::FreeSpaceReserveReached),
            Reply::error(507, &IggyError::FreeSpaceReserveReached),
            Reply::empty(201),
        ])
        .await;
        let payload = CountingPayload(AtomicU64::new(0));

        server.client().post("/streams", &payload).await.unwrap();

        let requests = server.requests();
        assert_eq!(requests.len(), 3);
        assert!(
            requests
                .iter()
                .all(|request| request.body == br#""payload""#)
        );
        assert_eq!(payload.0.into_inner(), 1);
    }

    /// A 503 refuses a write before the server takes it, so the refusal of its resend is
    /// definitive.
    #[tokio::test(start_paused = true)]
    async fn given_write_refused_before_taken_when_resend_is_refused_should_report_the_refusal() {
        let server = ScriptedServer::start(vec![
            Reply::error(503, &IggyError::TransientNotAccepted),
            Reply::error(403, &IggyError::Unauthorized),
        ])
        .await;

        let refused = server.client().delete_stream(&stream_id()).await;

        assert!(
            matches!(refused, Err(IggyError::Unauthorized)),
            "{refused:?}"
        );
        assert_eq!(server.requests().len(), 2);
    }

    /// A read commits nothing, so a timed out read is sent again.
    #[tokio::test(start_paused = true)]
    async fn given_read_when_it_times_out_should_resend_it() {
        let server = ScriptedServer::start(vec![Reply::empty(504), Reply::stream()]).await;

        server.client().get_stream(&stream_id()).await.unwrap();

        assert_eq!(server.requests().len(), 2);
    }

    /// The object store failed for good, so the read is not sent again.
    #[tokio::test(start_paused = true)]
    async fn given_read_when_tiered_read_fails_should_report_it_without_a_resend() {
        let server = ScriptedServer::start(vec![
            Reply::error(424, &IggyError::TieredReadFailed),
            Reply::stream(),
        ])
        .await;

        let refused = server.client().get_stream(&stream_id()).await;

        assert!(
            matches!(refused, Err(IggyError::TieredReadFailed)),
            "{refused:?}"
        );
        assert_eq!(server.requests().len(), 1);
    }

    /// A read commits nothing, so the refusal of its resend is definitive.
    #[tokio::test(start_paused = true)]
    async fn given_resend_of_a_read_when_refused_should_report_the_refusal() {
        let server = ScriptedServer::start(vec![
            Reply::empty(503),
            Reply::error(403, &IggyError::Unauthorized),
        ])
        .await;

        let refused = server.client().get_stream(&stream_id()).await;

        assert!(
            matches!(refused, Err(IggyError::Unauthorized)),
            "{refused:?}"
        );
    }

    /// A raw poll that asks for `auto_commit` is a write, so only a raw poll without it is sent
    /// again after a timeout.
    #[tokio::test(start_paused = true)]
    async fn given_raw_poll_when_it_times_out_should_resend_it_only_without_auto_commit() {
        for auto_commit in [true, false] {
            let server = ScriptedServer::start(vec![Reply::empty(504), Reply::empty(200)]).await;

            let polled = server
                .client()
                .send_http_request(
                    HttpMethod::Get,
                    &format!("/streams/1/topics/1/messages?auto_commit={auto_commit}"),
                    None,
                )
                .await;

            let requests = server.requests().len();
            if auto_commit {
                assert!(
                    matches!(polled, Err(IggyError::TransientNotCommitted)),
                    "{polled:?}"
                );
                assert_eq!(requests, 1);
            } else {
                polled.unwrap();
                assert_eq!(requests, 2);
            }
        }
    }

    #[test]
    fn typed_refusals_survive_http_decoding() {
        for error in [
            IggyError::FeatureUnavailable,
            IggyError::RequestTooOld,
            IggyError::HistoryUnavailable,
            IggyError::LifecycleBusy,
            IggyError::TransientNotAccepted,
            IggyError::DeferredPollCapacityExceeded,
            IggyError::InvalidSizeBytes,
            IggyError::InvalidReplicationFactor,
            IggyError::TieredReadFailed,
            IggyError::ClusterRevisionChanged,
            IggyError::ClusterRequestMismatch,
            IggyError::ClusterOperationActive,
            IggyError::ClusterMigrated,
            IggyError::ClusterImportClosed,
            IggyError::ClusterMigrationProducerState,
            IggyError::ClusterMigrationUnsupportedProfile,
            IggyError::ClusterImportNotEmpty,
            IggyError::ClusterMigrationReceiptMismatch,
            IggyError::ClusterImportSignatureInvalid,
            IggyError::ClusterOriginRecoveryPending,
            IggyError::ClusterOperationNotFound,
            IggyError::ClusterNodeConflict,
            IggyError::ClusterHistoryFull,
            IggyError::ClusterJoinRequiresAuth,
            IggyError::ClusterAdmissionRefused,
            IggyError::ClusterInvalidAdmissionExpiry,
            IggyError::ClusterMoveTargetUnchanged,
            IggyError::ClusterMovePrimaryNotInTarget,
            IggyError::ClusterNodeStorageUnknown,
            IggyError::ClusterConfigurationEpochExhausted,
            IggyError::ClusterStaticDiskConflict,
            IggyError::ClusterTransitionMismatch,
            IggyError::ClusterTransitionOutOfOrder,
            IggyError::ClusterPlacementStale,
            IggyError::ClusterNodeUnknown,
            IggyError::ClusterPlacementRefused,
            IggyError::ClusterSpareInUse,
            IggyError::ClusterOperationFinished,
            IggyError::ClusterNotMetadataVoter,
            IggyError::ClusterNotBoundLearner,
            IggyError::ClusterMetadataGroupTooSmall,
            IggyError::ClusterMetadataPrimaryNotInTarget,
            IggyError::ClusterMoveTargetNotMetadataVoter,
            IggyError::ClusterNodeHoldsCopies,
            IggyError::ClusterVoterCertificateUnpinned,
            IggyError::ClusterMetadataQuorumUnavailable,
            IggyError::ClusterCutCommitted,
            IggyError::ClusterMetadataVoterRemoved,
            IggyError::ClusterStoreClaimHeld,
            IggyError::ClusterStoreObjectsHeld,
            IggyError::ClusterActivationRequiresAuth,
            IggyError::ClusterActivationLevelMismatch,
            IggyError::ClusterActivationCancellationClosed,
            IggyError::ClusterStoreAuthorityUnknown,
        ] {
            let body = format!(r#"{{"id":{},"reason":"unavailable"}}"#, error.as_code());
            let status = if matches!(
                error,
                IggyError::ClusterOperationNotFound | IggyError::ClusterNodeUnknown
            ) {
                StatusCode::NOT_FOUND
            } else if matches!(
                error,
                IggyError::ClusterActivationRequiresAuth
                    | IggyError::ClusterActivationLevelMismatch
                    | IggyError::ClusterActivationCancellationClosed
                    | IggyError::ClusterStoreAuthorityUnknown
                    | IggyError::ClusterMigrated
                    | IggyError::ClusterImportClosed
                    | IggyError::ClusterMigrationProducerState
                    | IggyError::ClusterMigrationUnsupportedProfile
                    | IggyError::ClusterImportNotEmpty
                    | IggyError::ClusterMigrationReceiptMismatch
                    | IggyError::ClusterImportSignatureInvalid
                    | IggyError::ClusterOriginRecoveryPending
            ) {
                StatusCode::CONFLICT
            } else {
                StatusCode::BAD_REQUEST
            };
            assert_eq!(HttpClient::response_error(status, body.clone()), error);
            assert_eq!(typed_refusal(&body), Some(error));
        }
        for body in ["", "unavailable", r#"{"id":500}"#, r#"{"id":"87"}"#] {
            assert_eq!(typed_refusal(body), None);
        }
    }

    #[tokio::test]
    async fn given_factor_above_node_count_when_creating_topic_should_return_typed_error() {
        let server = ScriptedServer::start(vec![Reply::error(
            400,
            &IggyError::InvalidReplicationFactor,
        )])
        .await;
        let options = TopicCreateOptions {
            replication_factor: Some(2),
            ..Default::default()
        };

        let created = server
            .client()
            .create_topic(&stream_id(), "topic", &options)
            .await;

        assert!(
            matches!(created, Err(IggyError::InvalidReplicationFactor)),
            "{created:?}"
        );
        assert_eq!(server.requests().len(), 1);
    }

    use iggy_common::{Consumer, PollMessages, PollingStrategy};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    #[tokio::test]
    async fn deferred_poll_retries_only_nonadmission_with_remaining_wait() {
        let (client, requests) = deferred_response_server(
            [
                IggyError::TransientNotAccepted.as_code(),
                IggyError::DeferredPollCapacityExceeded.as_code(),
                IggyError::TransientNotCommitted.as_code(),
            ]
            .into_iter()
            .map(|id| (503, format!(r#"{{"id":{id}}}"#)))
            .collect(),
        )
        .await;
        let result = client
            .get_deferred_poll(
                "messages/deferred",
                &deferred_request(),
                iggy_common::DeferredPollOptions::default(),
            )
            .await;
        assert!(
            matches!(result, Err(DecodeError { error: IggyError::HttpResponseError(503, body), .. })
            if serde_json::from_str::<serde_json::Value>(&body).unwrap()["id"].as_u64().unwrap()
                == u64::from(IggyError::TransientNotCommitted.as_code()))
        );
        let waits = requests.await.unwrap();
        assert_eq!(waits.len(), 3);
        assert!(waits[0] <= 1_000_000);
        assert!(
            waits
                .windows(2)
                .all(|pair| pair[1] > 0 && pair[1] < pair[0]),
            "waits: {waits:?}"
        );
    }

    #[tokio::test]
    async fn deferred_poll_exhausted_retry_budget_does_not_send_zero_wait() {
        let (client, requests) = deferred_response_server(vec![(
            503,
            format!(r#"{{"id":{}}}"#, IggyError::TransientNotAccepted.as_code()),
        )])
        .await;
        let result = client
            .get_deferred_poll(
                "messages/deferred",
                &deferred_request(),
                iggy_common::DeferredPollOptions {
                    max_wait: 0.into(),
                    request_timeout: 50_000.into(),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(
            result,
            Err(DecodeError {
                error: IggyError::TransientNotAccepted,
                ..
            })
        ));
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(5), requests)
                .await
                .unwrap()
                .unwrap()
                .len(),
            1
        );
    }

    /// A poll that stores nothing reports the bound itself. With `auto_commit`, a body it cannot
    /// read leaves the outcome unknown.
    #[tokio::test]
    async fn deferred_poll_bounds_success_and_error_bodies() {
        let max_bytes = u32::try_from(iggy_common::MIN_DEFERRED_POLL_MAX_BYTES).unwrap();
        for status in [200, 503] {
            let (client, requests) = deferred_server(vec![(
                status,
                String::new(),
                deferred_reply_limit(max_bytes) + 1,
            )])
            .await;
            let result = client
                .get_deferred_poll(
                    "messages/deferred",
                    &PollMessages {
                        auto_commit: false,
                        ..deferred_request()
                    },
                    iggy_common::DeferredPollOptions {
                        max_bytes,
                        ..Default::default()
                    },
                )
                .await;
            assert!(
                matches!(
                    result,
                    Err(DecodeError {
                        error: IggyError::InvalidSizeBytes,
                        ..
                    })
                ),
                "status {status}: {result:?}"
            );
            assert_eq!(requests.await.unwrap().len(), 1);
        }
    }

    fn deferred_request() -> PollMessages {
        PollMessages {
            consumer: Consumer::default(),
            stream_id: Identifier::default(),
            topic_id: Identifier::default(),
            partition_id: Some(0),
            strategy: PollingStrategy::default(),
            count: 1,
            auto_commit: true,
        }
    }

    async fn deferred_response_server(
        responses: Vec<(u16, String)>,
    ) -> (HttpClient, JoinHandle<Vec<u64>>) {
        deferred_server(
            responses
                .into_iter()
                .map(|(status, body)| {
                    let length = body.len();
                    (status, body, length)
                })
                .collect(),
        )
        .await
    }

    /// Answers each request with its status and body under a head that declares its length.
    async fn deferred_server(
        responses: Vec<(u16, String, usize)>,
    ) -> (HttpClient, JoinHandle<Vec<u64>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = HttpClient::create(Arc::new(HttpClientConfig {
            api_url: format!("http://{}", listener.local_addr().unwrap()),
            jwt: Some("test-token".to_owned()),
            ..HttpClientConfig::default()
        }))
        .unwrap();
        let requests = tokio::spawn(async move {
            let mut waits = Vec::new();
            for (status, body, length) in responses {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                let path = line.split_whitespace().nth(1).unwrap();
                let url = Url::parse(&format!("http://localhost{path}")).unwrap();
                let wait = url
                    .query_pairs()
                    .find(|(name, _)| name == "wait_us")
                    .unwrap()
                    .1
                    .parse::<u64>()
                    .unwrap();
                waits.push(wait);
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                }
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
                );
                stream
                    .get_mut()
                    .write_all(response.as_bytes())
                    .await
                    .unwrap();
            }
            waits
        });
        (client, requests)
    }

    #[test]
    fn should_fail_with_empty_connection_string() {
        let value = "";
        let http_client = HttpClient::from_connection_string(value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_fail_without_username() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_fail_without_password() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_fail_without_server_address() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_fail_without_port() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_fail_with_invalid_prefix() {
        let connection_string_prefix = "invalid+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_fail_with_unmatch_protocol() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Quic;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_fail_with_default_prefix() {
        let default_connection_string_prefix = "iggy://";
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{default_connection_string_prefix}{username}:{password}@{server_address}:{port}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_fail_with_invalid_options() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}?invalid_option=invalid"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_err());
    }

    #[test]
    fn should_succeed_without_options() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_ok());

        assert_eq!(
            http_client.as_ref().unwrap().api_url.to_string(),
            format!("{protocol}://{server_address}:{port}/")
        );
        assert_eq!(
            http_client.as_ref().unwrap().heartbeat_interval,
            NonZeroIggyDuration::from_str("5s").unwrap()
        );
    }

    #[test]
    fn should_succeed_with_options() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let retries = "10";
        let heartbeat_interval = "10s";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}?retries={retries}&heartbeat_interval={heartbeat_interval}"
        );
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_ok());

        assert_eq!(
            http_client.as_ref().unwrap().api_url.to_string(),
            format!("{protocol}://{server_address}:{port}/")
        );
        assert_eq!(
            http_client.as_ref().unwrap().heartbeat_interval,
            NonZeroIggyDuration::from_str(heartbeat_interval).unwrap()
        );
    }

    #[test]
    fn should_succeed_with_pat() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let pat = "iggypat-1234567890abcdef";
        let value = format!("{connection_string_prefix}{protocol}://{pat}@{server_address}:{port}");
        let http_client = HttpClient::from_connection_string(&value);
        assert!(http_client.is_ok());

        assert_eq!(
            http_client.as_ref().unwrap().api_url.to_string(),
            format!("{protocol}://{server_address}:{port}/")
        );
        assert_eq!(
            http_client.as_ref().unwrap().heartbeat_interval,
            NonZeroIggyDuration::from_str("5s").unwrap()
        );
    }

    #[test]
    fn should_fail_create_with_invalid_api_url_even_without_builder() {
        let config = Arc::new(HttpClientConfig {
            api_url: "http://127.0.0.1:0".to_string(),
            ..Default::default()
        });

        let http_client = HttpClient::create(config);
        assert!(http_client.is_err());
    }
}
