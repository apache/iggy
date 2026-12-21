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

use crate::{
    RUNTIME,
    consumer::Consumer as ConsumerHandle,
    ffi,
    geo_consumer::GeoConsumer,
    messages::{Checkpoint, Continuation},
    pending_poll::PendingPoll,
    reader::PartitionReader,
    type_conversion::{ffi_options_to_raw, parse_message_expiry},
};
use bytes::Bytes;
use iggy::prelude::{
    AutoLogin as RustAutoLogin, Client as IggyConnectionClient, ClusterClient, Consumer,
    ConsumerGroupClient, ConsumerOffsetClient, GeoSources, Identifier as RustIdentifier,
    IggyClient as RustIggyClient, IggyClientBuilder as RustIggyClientBuilder, IggyConsumerBuilder,
    IggyDuration as RustIggyDuration, IggyMessage, MessageClient,
    NonZeroIggyDuration as RustNonZeroIggyDuration, OptionsScope as RustOptionsScope,
    PartitionClient, Partitioning, Permissions as RustPermissions, PersonalAccessTokenClient,
    PollOptions, PollingStrategy, SegmentClient, SnapshotCompression as RustSnapshotCompression,
    StreamClient, StreamCreateOptions as RustStreamCreateOptions, StreamEncryptionKey,
    StreamUpdateOptions as RustStreamUpdateOptions, SystemClient as RustSystemClient,
    SystemSnapshotType as RustSystemSnapshotType, TopicClient,
    TopicCreateOptions as RustTopicCreateOptions, TopicUpdateOptions as RustTopicUpdateOptions,
    UserClient, UserCreateOptions as RustUserCreateOptions, UserStatus as RustUserStatus,
    UserUpdateOptions as RustUserUpdateOptions,
};
use iggy_binary_protocol::requests::system::GetMetadataChangesRequest;
use iggy_binary_protocol::responses::system::{
    GetMetadataChangesResponse, WireMetadataChangeRecord, WireMetadataItem,
};
use iggy_binary_protocol::{WireDecode, WireEncode};
use iggy_common::{
    Credentials as RustCredentials, IggyError, MetadataChangeCursor, MetadataChangeRecord,
    MetadataChanges, MetadataChangesQuery, MetadataCurrentItem, MetadataCurrentPageToken, Page,
    PendingOperationsConfig, stream_key_fingerprint,
};
use serde::Deserialize;
use std::collections::HashSet;
use std::convert::TryFrom;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Sentinel value passed from C++ to the consumer offset calls to mean "no partition specified".
/// Cxx FFI does not support `Option<u32>`, so we reserve `u32::MAX` as the sentinel for
/// `partition_id`.
const ANY_PARTITION_ID: u32 = u32::MAX;

fn resolve_consumer(consumer_kind: &str, consumer_id: RustIdentifier) -> Result<Consumer, String> {
    match consumer_kind {
        "consumer" => Ok(Consumer::new(consumer_id)),
        "consumer_group" => Ok(Consumer::group(consumer_id)),
        _ => Err(format!("invalid consumer kind: {consumer_kind}")),
    }
}

/// The resolved parts of a poll request.
struct PollRequest {
    stream_id: RustIdentifier,
    topic_id: RustIdentifier,
    consumer: Consumer,
    options: PollOptions,
}

impl PollRequest {
    fn new(
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        consumer_kind: &str,
        consumer_id: ffi::Identifier,
        options: ffi::PollOptions,
    ) -> Result<Self, String> {
        let fail = |error: String| format!("Could not poll messages: {error}");
        let consumer_id = RustIdentifier::try_from(consumer_id).map_err(fail)?;
        Ok(Self {
            stream_id: RustIdentifier::try_from(stream_id).map_err(fail)?,
            topic_id: RustIdentifier::try_from(topic_id).map_err(fail)?,
            consumer: resolve_consumer(consumer_kind, consumer_id).map_err(fail)?,
            options: PollOptions::try_from(options).map_err(fail)?,
        })
    }
}

const fn opt_partition(partition_id: u32) -> Option<u32> {
    if partition_id == ANY_PARTITION_ID {
        None
    } else {
        Some(partition_id)
    }
}

/// The `id` of the JSON error body an HTTP refusal carries.
#[derive(Deserialize)]
struct HttpErrorBody {
    id: u32,
}

impl ffi::ErrorInfo {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only these SDK errors carry the data exposed by this binding"
    )]
    pub(crate) fn record(&mut self, error: &IggyError) {
        self.code = error.as_code();
        error.as_string().clone_into(&mut self.kind);
        // HTTP reports an option refusal only in its body, binary transports by the error itself.
        if let IggyError::HttpResponseError(_, body) = error
            && let Ok(body) = serde_json::from_str::<HttpErrorBody>(body)
            && is_option_error(&IggyError::from_code(body.id))
        {
            self.code = body.id;
            IggyError::from_code_as_string(body.id).clone_into(&mut self.kind);
        }
        let operation = error.operation_id();
        self.has_operation_id = operation.is_some();
        self.operation_id = operation.unwrap_or_default();
        let blocked_partition = match error {
            IggyError::PartitionLaneBlocked(partition_id, _) => Some(*partition_id),
            _ => None,
        };
        self.has_blocked_partition_id = blocked_partition.is_some();
        self.blocked_partition_id = blocked_partition.unwrap_or_default();
    }
}

pub struct Client {
    pub inner: Arc<RustIggyClient>,
}

/// Creates a new client connection and returns a raw pointer to the underlying [`Client`].
///
/// # Ownership
///
/// The returned `*mut Client` is owned by the caller (the C++ side). The caller is responsible
/// for calling [`delete_connection`] exactly once to release the resources. Failing to do so
/// leaks the underlying tokio runtime resources and the open network connection.
///
/// # Safety
///
/// - Passing the pointer to [`delete_connection`] more than once is undefined behaviour
///   (double-free).
/// - Using the pointer after [`delete_connection`] has been called is undefined behaviour
///   (use-after-free).
/// - The pointer must remain valid until every concurrent call has returned.
pub fn new_connection(config: ffi::IggyClientConfig) -> Result<*mut Client, String> {
    let mut builder = RustIggyClientBuilder::new().with_tcp();
    if !config.server_address.is_empty() {
        builder = builder.with_server_address(config.server_address);
    }
    match config.auto_login_kind {
        ffi::AutoLoginKind::Disabled => {}
        ffi::AutoLoginKind::UsernamePassword => {
            builder = builder.with_auto_sign_in(RustAutoLogin::Enabled(
                RustCredentials::UsernamePassword(config.username, config.password.into()),
            ));
        }
        ffi::AutoLoginKind::PersonalAccessToken => {
            builder = builder.with_auto_sign_in(RustAutoLogin::Enabled(
                RustCredentials::PersonalAccessToken(config.personal_access_token.into()),
            ));
        }
        _ => return Err("Unsupported automatic login kind".to_owned()),
    }
    builder = builder.with_reconnection_max_retries(
        config
            .has_reconnection_max_retries
            .then_some(config.reconnection_max_retries),
    );
    if config.has_reconnection_interval {
        let reconnection_interval =
            RustNonZeroIggyDuration::try_from(config.reconnection_interval_micros)
                .map_err(|error| format!("Invalid reconnection interval: {error}"))?;
        builder = builder.with_reconnection_interval(reconnection_interval);
    }
    if config.has_reestablish_after {
        builder =
            builder.with_reestablish_after(RustIggyDuration::from(config.reestablish_after_micros));
    }
    if !config.tls_enabled
        && (!config.tls_domain.is_empty()
            || !config.tls_ca_file.is_empty()
            || config.has_tls_validate_certificate)
    {
        return Err("TLS settings require TLS to be enabled".to_owned());
    }
    builder = builder.with_tls_enabled(config.tls_enabled);
    if !config.tls_domain.is_empty() {
        builder = builder.with_tls_domain(config.tls_domain);
    }
    if !config.tls_ca_file.is_empty() {
        builder = builder.with_tls_ca_file(config.tls_ca_file);
    }
    if config.has_tls_validate_certificate {
        builder = builder.with_tls_validate_certificate(config.tls_validate_certificate);
    }
    if config.no_delay {
        builder = builder.with_no_delay();
    }
    if !config.client_rack.is_empty() {
        builder = builder.with_client_rack(config.client_rack);
    }
    if config.has_pending_operations {
        let max_operations = usize::try_from(config.pending_max_operations)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or("Pending operation count must be positive and fit usize")?;
        let max_bytes = usize::try_from(config.pending_max_bytes)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or("Pending operation bytes must be positive and fit usize")?;
        builder = builder.with_pending_operations(PendingOperationsConfig {
            max_operations,
            max_bytes,
        });
    }
    let client = builder
        .build()
        .map_err(|error| format!("Could not build configured connection: {error}"))?;

    Ok(Box::into_raw(Box::new(Client {
        inner: Arc::new(client),
    })))
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "the C++ bridge transfers ownership of these arguments"
)]
pub fn from_connection_string(connection_string: String) -> Result<*mut Client, String> {
    // QUIC creates its endpoint before a blocking API call enters the runtime.
    let _guard = RUNTIME.enter();
    let client = RustIggyClient::from_connection_string(&connection_string)
        .map_err(|error| format!("Could not parse connection string: {error}"))?;

    Ok(Box::into_raw(Box::new(Client {
        inner: Arc::new(client),
    })))
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "the C++ bridge transfers ownership of these arguments"
)]
impl Client {
    pub fn resolve_operation(
        &self,
        op: u64,
        timeout_micros: u64,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let deadline = Instant::now()
            .checked_add(Duration::from_micros(timeout_micros))
            .ok_or("Resolution timeout is too large")?;
        RUNTIME
            .block_on(self.inner.resolve_operation(op, deadline))
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| error.to_string())
    }

    pub fn abandon_operation(
        &self,
        op: u64,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME
            .block_on(self.inner.abandon_operation(op))
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| error.to_string())
    }

    pub fn login_user(
        &self,
        username: String,
        password: String,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::LoginInfo, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let identity = self
                .inner
                .login_user(&username, &password)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not login user '{username}': {error}"))?;
            Ok(ffi::LoginInfo::from(identity))
        })
    }

    pub fn logout_user(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            self.inner
                .logout_user()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not logout user: {error}"))?;
            Ok(())
        })
    }

    pub fn connect(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            self.inner
                .connect()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not connect: {error}"))?;
            Ok(())
        })
    }

    pub fn disconnect(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            self.inner
                .disconnect()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not disconnect: {error}"))?;
            Ok(())
        })
    }

    pub fn shutdown(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            self.inner
                .shutdown()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not shutdown client: {error}"))?;
            Ok(())
        })
    }

    pub fn get_streams(&self, error_info: &mut ffi::ErrorInfo) -> Result<Vec<ffi::Stream>, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let streams = self
                .inner
                .get_streams()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get streams: {error}"))?;
            Ok(streams.into_iter().map(ffi::Stream::from).collect())
        })
    }

    pub fn get_streams_page(
        &self,
        query: ffi::NamedPageQuery,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::StreamsPage, String> {
        *error_info = ffi::ErrorInfo::default();
        read_page(query, |query| async move {
            self.inner.get_streams_page(&query).await
        })
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not get streams page: {error}"))
    }

    pub fn create_stream(
        &self,
        stream_name: String,
        options: ffi::StreamCreateOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::StreamDetails, String> {
        *error_info = ffi::ErrorInfo::default();
        let encryption_key = options
            .encryption_key()
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| format!("Could not create stream '{stream_name}': {error}"))?;
        let create_options = RustStreamCreateOptions {
            encryption_key,
            raw: ffi_options_to_raw(options.raw_options)
                .map_err(|error| format!("Could not create stream '{stream_name}': {error}"))?,
        };

        RUNTIME.block_on(async {
            let stream_details = self
                .inner
                .create_stream(&stream_name, &create_options)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not create stream '{stream_name}': {error}"))?;
            Ok(ffi::StreamDetails::from(stream_details))
        })
    }

    pub fn update_stream(
        &self,
        stream_id: ffi::Identifier,
        options: ffi::StreamUpdateOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not update stream: {error}"))?;
        let update_options = RustStreamUpdateOptions::try_from(options)
            .map_err(|error| format!("Could not update stream '{rust_stream_id}': {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .update_stream(&rust_stream_id, &update_options)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not update stream '{rust_stream_id}': {error}"))?;
            Ok(())
        })
    }

    pub fn get_stream(
        &self,
        stream_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::StreamDetails>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not get stream: {error}"))?;

        RUNTIME.block_on(async {
            let stream_details = self
                .inner
                .get_stream(&rust_stream_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get stream '{rust_stream_id}': {error}"))?;
            Ok(stream_details
                .map(ffi::StreamDetails::from)
                .into_iter()
                .collect())
        })
    }

    pub fn delete_stream(
        &self,
        stream_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not delete stream: {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .delete_stream(&rust_stream_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not delete stream '{rust_stream_id}': {error}"))?;
            Ok(())
        })
    }

    pub fn send_messages(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partitioning_kind: String,
        partitioning_value: Vec<u8>,
        messages: Vec<ffi::IggyMessageToSend>,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::SendMessagesResponse, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not send messages: {error}"))?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)
            .map_err(|error| format!("Could not send messages: {error}"))?;

        let partitioning = match partitioning_kind.as_str() {
            "balanced" => Partitioning::balanced(),
            "partition_id" => {
                if partitioning_value.len() != 4 {
                    return Err(format!(
                        "Could not send messages: partition_id requires exactly 4 bytes, got {}",
                        partitioning_value.len()
                    ));
                }
                let id =
                    u32::from_le_bytes(partitioning_value.as_slice().try_into().map_err(|_| {
                        "Could not send messages: invalid partition_id value".to_string()
                    })?);
                Partitioning::partition_id(id)
            }
            "messages_key" => {
                if partitioning_value.is_empty() {
                    return Err(
                        "Could not send messages: messages_key requires a non-empty value"
                            .to_string(),
                    );
                }
                Partitioning::messages_key(&partitioning_value).map_err(|error| {
                    format!("Could not send messages: invalid messages key: {error}")
                })?
            }
            _ => {
                return Err(format!(
                    "Could not send messages: invalid partitioning kind: {partitioning_kind}"
                ));
            }
        };

        let mut iggy_messages: Vec<IggyMessage> = messages
            .into_iter()
            .map(IggyMessage::try_from)
            .collect::<Result<Vec<_>, _>>()?;

        RUNTIME.block_on(async {
            let response = self
                .inner
                .send_messages(
                    &rust_stream_id,
                    &rust_topic_id,
                    &partitioning,
                    &mut iggy_messages,
                )
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not send messages: {error}"))?;
            Ok(ffi::SendMessagesResponse::from(response))
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the C++ bridge exposes these arguments separately"
    )]
    pub fn poll_messages(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partition_id: u32,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        strategy: ffi::PollingStrategy,
        options: ffi::PollOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::PolledMessages, String> {
        *error_info = ffi::ErrorInfo::default();
        let strategy = PollingStrategy::try_from(strategy)
            .map_err(|error| format!("Could not poll messages: {error}"))?;
        self.poll(
            stream_id,
            topic_id,
            partition_id,
            &consumer_kind,
            consumer_id,
            &strategy,
            options,
            error_info,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the C++ bridge exposes these arguments separately"
    )]
    pub fn poll_messages_from(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partition_id: u32,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        continuation: &Continuation,
        options: ffi::PollOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::PolledMessages, String> {
        *error_info = ffi::ErrorInfo::default();
        self.poll(
            stream_id,
            topic_id,
            partition_id,
            &consumer_kind,
            consumer_id,
            &continuation.0,
            options,
            error_info,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the C++ bridge exposes these arguments separately"
    )]
    fn poll(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partition_id: u32,
        consumer_kind: &str,
        consumer_id: ffi::Identifier,
        strategy: &PollingStrategy,
        options: ffi::PollOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::PolledMessages, String> {
        let request = PollRequest::new(stream_id, topic_id, consumer_kind, consumer_id, options)?;
        RUNTIME.block_on(async {
            let polled = self
                .inner
                .poll_messages(
                    &request.stream_id,
                    &request.topic_id,
                    partition_id,
                    &request.consumer,
                    strategy,
                    request.options,
                )
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not poll messages: {error}"))?;
            Ok(ffi::PolledMessages::from(polled))
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the C++ bridge exposes these arguments separately"
    )]
    pub fn start_poll_messages(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partition_id: u32,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        strategy: ffi::PollingStrategy,
        options: ffi::PollOptions,
    ) -> Result<Box<PendingPoll>, String> {
        let strategy = PollingStrategy::try_from(strategy)
            .map_err(|error| format!("Could not poll messages: {error}"))?;
        let request = PollRequest::new(stream_id, topic_id, &consumer_kind, consumer_id, options)?;
        let client = Arc::clone(&self.inner);
        let task = RUNTIME.spawn(async move {
            client
                .poll_messages(
                    &request.stream_id,
                    &request.topic_id,
                    partition_id,
                    &request.consumer,
                    &strategy,
                    request.options,
                )
                .await
        });
        Ok(Box::new(PendingPoll::new(task)))
    }

    pub fn consumer(
        &self,
        name: String,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        group: bool,
        options: ffi::ConsumerOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Box<ConsumerHandle>, String> {
        *error_info = ffi::ErrorInfo::default();
        let fail = |error: String| format!("Could not build consumer '{name}': {error}");
        let mut consumer = self
            .consumer_builder(&name, stream_id, topic_id, group, options)
            .map_err(fail)?
            .build();
        RUNTIME
            .block_on(consumer.init())
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| fail(error.to_string()))?;
        Ok(Box::new(ConsumerHandle::new(consumer)))
    }

    pub fn geo_consumer(
        &self,
        name: String,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        geo_options: ffi::GeoConsumerOptions,
        options: ffi::ConsumerOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Box<GeoConsumer>, String> {
        *error_info = ffi::ErrorInfo::default();
        let fail = |error: String| format!("Could not build geo consumer '{name}': {error}");
        let mut builder = self
            .consumer_builder(&name, stream_id, topic_id, true, options)
            .map_err(fail)?
            .with_shadows()
            .sources(GeoSources::try_from(geo_options.sources).map_err(fail)?);
        if geo_options.has_discovery_interval {
            let interval = Duration::from_micros(geo_options.discovery_interval_micros);
            let interval =
                RustNonZeroIggyDuration::new(interval).map_err(|error| fail(error.to_string()))?;
            builder = builder.discovery_interval(interval);
        }
        let mut consumer = builder.build();
        RUNTIME
            .block_on(consumer.init())
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| fail(error.to_string()))?;
        Ok(Box::new(GeoConsumer::new(consumer)))
    }

    fn consumer_builder(
        &self,
        name: &str,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        group: bool,
        options: ffi::ConsumerOptions,
    ) -> Result<IggyConsumerBuilder, String> {
        let rust_stream_id = RustIdentifier::try_from(stream_id)?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)?;
        // The builders take names, so the stream and topic identifiers replace them.
        let builder = if group {
            self.inner.consumer_group(name, name, name)
        } else {
            self.inner.consumer(name, name, name)
        };
        let mut builder = builder
            .map_err(|error| error.to_string())?
            .stream(rust_stream_id)
            .topic(rust_topic_id);
        if !group {
            builder = builder.partitions(options.partitions);
        }
        if options.do_not_create_group {
            builder = builder.do_not_create_consumer_group_if_not_exists();
        }
        if options.has_start {
            builder = builder.polling_strategy(PollingStrategy::try_from(options.start)?);
        }
        if options.has_poll_options {
            builder = builder.poll_options(PollOptions::try_from(options.poll_options)?);
        }
        if options.has_prefetch_bytes {
            builder = builder.prefetch_bytes(options.prefetch_bytes);
        }
        if options.has_prefetch_messages {
            builder = builder.prefetch_messages(options.prefetch_messages);
        }
        if options.allow_replay {
            builder = builder.allow_replay();
        }
        Ok(builder)
    }

    pub fn reader(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        options: ffi::ReaderOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Box<PartitionReader>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not build reader: {error}"))?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)
            .map_err(|error| format!("Could not build reader: {error}"))?;
        let rust_consumer_id = RustIdentifier::try_from(consumer_id)
            .map_err(|error| format!("Could not build reader: {error}"))?;
        let consumer = resolve_consumer(&consumer_kind, rust_consumer_id)
            .map_err(|error| format!("Could not build reader: {error}"))?;

        let mut builder = self
            .inner
            .reader(&rust_stream_id, &rust_topic_id, &consumer);
        if !options.partitions.is_empty() {
            builder = builder.partitions(options.partitions);
        }
        if options.has_start {
            let start = PollingStrategy::try_from(options.start)
                .map_err(|error| format!("Could not build reader: {error}"))?;
            builder = builder.start(start);
        }
        if options.has_poll_options {
            let poll_options = PollOptions::try_from(options.poll_options)
                .map_err(|error| format!("Could not build reader: {error}"))?;
            builder = builder.options(poll_options);
        }
        if options.has_prefetch_bytes {
            builder = builder.prefetch_bytes(options.prefetch_bytes);
        }
        if options.has_prefetch_messages {
            builder = builder.prefetch_messages(options.prefetch_messages);
        }

        RUNTIME
            .block_on(builder.build())
            .map(|reader| Box::new(PartitionReader::new(reader)))
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| {
                format!(
                    "Could not build reader for stream '{rust_stream_id}', topic '{rust_topic_id}': {error}"
                )
            })
    }

    pub fn create_topic(
        &self,
        stream_id: ffi::Identifier,
        topic_name: String,
        options: ffi::TopicCreateOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::TopicDetails, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not create topic '{topic_name}': {error}"))?;
        let options = RustTopicCreateOptions::try_from(options)
            .map_err(|error| format!("Could not create topic '{topic_name}': {error}"))?;

        RUNTIME.block_on(async {
            let topic_details = self
                .inner
                .create_topic(&rust_stream_id, &topic_name, &options)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not create topic '{topic_name}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(ffi::TopicDetails::from(topic_details))
        })
    }

    pub fn get_topic(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::TopicDetails>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not get topic: invalid stream identifier: {error}"))?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)
            .map_err(|error| format!("Could not get topic: invalid topic identifier: {error}"))?;

        RUNTIME.block_on(async {
            let topic_details = self
                .inner
                .get_topic(&rust_stream_id, &rust_topic_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not get topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(topic_details
                .map(ffi::TopicDetails::from)
                .into_iter()
                .collect())
        })
    }

    pub fn get_topics(
        &self,
        stream_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::Topic>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not get topics: invalid stream identifier: {error}"))?;

        RUNTIME.block_on(async {
            let topics = self
                .inner
                .get_topics(&rust_stream_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!("Could not get topics on stream '{rust_stream_id}': {error}")
                })?;
            Ok(topics.into_iter().map(ffi::Topic::from).collect())
        })
    }

    pub fn get_topics_page(
        &self,
        stream_id: ffi::Identifier,
        query: ffi::NamedPageQuery,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::TopicsPage, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not get topics page: invalid stream identifier: {error}")
        })?;
        let stream = &rust_stream_id;
        read_page(query, |query| async move {
            self.inner.get_topics_page(stream, &query).await
        })
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not get topics page on stream '{rust_stream_id}': {error}"))
    }

    pub fn update_topic(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        options: ffi::TopicUpdateOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not update topic: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not update topic: invalid topic identifier: {error}")
        })?;
        let update_options = RustTopicUpdateOptions::try_from(options).map_err(|error| {
            format!(
                "Could not update topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
            )
        })?;

        RUNTIME.block_on(async {
            self.inner
                .update_topic(&rust_stream_id, &rust_topic_id, &update_options)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not update topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn delete_topic(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not delete topic: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not delete topic: invalid topic identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            self.inner
                .delete_topic(&rust_stream_id, &rust_topic_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not delete topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn create_partitions(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partitions_count: u32,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not create partitions: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not create partitions: invalid topic identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            self.inner
                .create_partitions(&rust_stream_id, &rust_topic_id, partitions_count)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not create {partitions_count} partitions for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn delete_partitions(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partitions_count: u32,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not delete partitions: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not delete partitions: invalid topic identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            self.inner
                .delete_partitions(&rust_stream_id, &rust_topic_id, partitions_count)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not delete {partitions_count} partitions for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn get_partitions_page(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        query: ffi::PageQuery,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::PartitionsPage, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not get partitions page: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not get partitions page: invalid topic identifier: {error}")
        })?;
        let (stream, topic) = (&rust_stream_id, &rust_topic_id);
        read_page(query, |query| async move {
            self.inner
                .get_partitions_page(stream, topic, &query)
                .await
        })
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| {
            format!(
                "Could not get partitions page for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
            )
        })
    }

    pub fn delete_segments(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partition_id: u32,
        segments_count: u32,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not delete segments: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not delete segments: invalid topic identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            self.inner
                .delete_segments(&rust_stream_id, &rust_topic_id, partition_id, segments_count)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not delete {segments_count} segments for topic '{rust_topic_id}' on stream '{rust_stream_id}', partition '{partition_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn create_consumer_group(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        name: String,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ConsumerGroupDetails, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not create consumer group '{name}': invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not create consumer group '{name}': invalid topic identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            let group = self
                .inner
                .create_consumer_group(&rust_stream_id, &rust_topic_id, &name)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not create consumer group '{name}' for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(ffi::ConsumerGroupDetails::from(group))
        })
    }

    pub fn get_consumer_group(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        group_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::ConsumerGroupDetails>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not get consumer group: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not get consumer group: invalid topic identifier: {error}")
        })?;
        let rust_group_id = RustIdentifier::try_from(group_id).map_err(|error| {
            format!("Could not get consumer group: invalid group identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            let group = self
                .inner
                .get_consumer_group(&rust_stream_id, &rust_topic_id, &rust_group_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not get consumer group '{rust_group_id}' for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(group
                .map(ffi::ConsumerGroupDetails::from)
                .into_iter()
                .collect())
        })
    }

    pub fn get_consumer_groups(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::ConsumerGroup>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not get consumer groups: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not get consumer groups: invalid topic identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            let groups = self
                .inner
                .get_consumer_groups(&rust_stream_id, &rust_topic_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not get consumer groups for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(groups.into_iter().map(ffi::ConsumerGroup::from).collect())
        })
    }

    pub fn get_consumer_groups_page(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        query: ffi::NamedPageQuery,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ConsumerGroupsPage, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not get consumer groups page: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not get consumer groups page: invalid topic identifier: {error}")
        })?;
        let (stream, topic) = (&rust_stream_id, &rust_topic_id);
        read_page(query, |query| async move {
            self.inner
                .get_consumer_groups_page(stream, topic, &query)
                .await
        })
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| {
            format!(
                "Could not get consumer groups page for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
            )
        })
    }

    pub fn delete_consumer_group(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        group_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not delete consumer group: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not delete consumer group: invalid topic identifier: {error}")
        })?;
        let rust_group_id = RustIdentifier::try_from(group_id).map_err(|error| {
            format!("Could not delete consumer group: invalid group identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            self.inner
                .delete_consumer_group(&rust_stream_id, &rust_topic_id, &rust_group_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not delete consumer group '{rust_group_id}' for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn join_consumer_group(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        group_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not join consumer group: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not join consumer group: invalid topic identifier: {error}")
        })?;
        let rust_group_id = RustIdentifier::try_from(group_id).map_err(|error| {
            format!("Could not join consumer group: invalid group identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            self.inner
                .join_consumer_group(&rust_stream_id, &rust_topic_id, &rust_group_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not join consumer group '{rust_group_id}' for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the C++ bridge exposes these arguments separately"
    )]
    pub fn store_consumer_offset(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partition_id: u32,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        offset: u64,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not store consumer offset: {error}"))?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)
            .map_err(|error| format!("Could not store consumer offset: {error}"))?;
        let rust_consumer_id = RustIdentifier::try_from(consumer_id)
            .map_err(|error| format!("Could not store consumer offset: {error}"))?;
        let consumer = resolve_consumer(&consumer_kind, rust_consumer_id)
            .map_err(|error| format!("Could not store consumer offset: {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .store_consumer_offset(
                    &consumer,
                    &rust_stream_id,
                    &rust_topic_id,
                    opt_partition(partition_id),
                    offset,
                )
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not store consumer offset for stream '{rust_stream_id}', topic '{rust_topic_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn store_consumer_position(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        checkpoint: &Checkpoint,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not store consumer position: {error}"))?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)
            .map_err(|error| format!("Could not store consumer position: {error}"))?;
        let rust_consumer_id = RustIdentifier::try_from(consumer_id)
            .map_err(|error| format!("Could not store consumer position: {error}"))?;
        let consumer = resolve_consumer(&consumer_kind, rust_consumer_id)
            .map_err(|error| format!("Could not store consumer position: {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .store_consumer_position(&consumer, &rust_stream_id, &rust_topic_id, &checkpoint.0)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not store consumer position for stream '{rust_stream_id}', topic '{rust_topic_id}': {error}"
                    )
                })
        })
    }

    pub fn delete_consumer_position(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        checkpoint: &Checkpoint,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not delete consumer position: {error}"))?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)
            .map_err(|error| format!("Could not delete consumer position: {error}"))?;
        let rust_consumer_id = RustIdentifier::try_from(consumer_id)
            .map_err(|error| format!("Could not delete consumer position: {error}"))?;
        let consumer = resolve_consumer(&consumer_kind, rust_consumer_id)
            .map_err(|error| format!("Could not delete consumer position: {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .delete_consumer_position(&consumer, &rust_stream_id, &rust_topic_id, &checkpoint.0)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not delete consumer position for stream '{rust_stream_id}', topic '{rust_topic_id}': {error}"
                    )
                })
        })
    }

    pub fn get_consumer_offset(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partition_id: u32,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::ConsumerOffsetInfo>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not get consumer offset: {error}"))?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)
            .map_err(|error| format!("Could not get consumer offset: {error}"))?;
        let rust_consumer_id = RustIdentifier::try_from(consumer_id)
            .map_err(|error| format!("Could not get consumer offset: {error}"))?;
        let consumer = resolve_consumer(&consumer_kind, rust_consumer_id)
            .map_err(|error| format!("Could not get consumer offset: {error}"))?;

        RUNTIME.block_on(async {
            let offset = self
                .inner
                .get_consumer_offset(
                    &consumer,
                    &rust_stream_id,
                    &rust_topic_id,
                    opt_partition(partition_id),
                )
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not get consumer offset for stream '{rust_stream_id}', topic '{rust_topic_id}': {error}"
                    )
                })?;
            Ok(offset
                .map(ffi::ConsumerOffsetInfo::from)
                .into_iter()
                .collect())
        })
    }

    pub fn delete_consumer_offset(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        partition_id: u32,
        consumer_kind: String,
        consumer_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id)
            .map_err(|error| format!("Could not delete consumer offset: {error}"))?;
        let rust_topic_id = RustIdentifier::try_from(topic_id)
            .map_err(|error| format!("Could not delete consumer offset: {error}"))?;
        let rust_consumer_id = RustIdentifier::try_from(consumer_id)
            .map_err(|error| format!("Could not delete consumer offset: {error}"))?;
        let consumer = resolve_consumer(&consumer_kind, rust_consumer_id)
            .map_err(|error| format!("Could not delete consumer offset: {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .delete_consumer_offset(
                    &consumer,
                    &rust_stream_id,
                    &rust_topic_id,
                    opt_partition(partition_id),
                )
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not delete consumer offset for stream '{rust_stream_id}', topic '{rust_topic_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn get_stats(&self, error_info: &mut ffi::ErrorInfo) -> Result<ffi::Stats, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let stats = self
                .inner
                .get_stats()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get stats: {error}"))?;
            Ok(ffi::Stats::from(stats))
        })
    }

    pub fn get_me(
        &self,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClientInfoDetails, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let client = self
                .inner
                .get_me()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get current client info: {error}"))?;
            Ok(ffi::ClientInfoDetails::from(client))
        })
    }

    pub fn get_client(
        &self,
        client_id: u32,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::ClientInfoDetails>, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let client = self
                .inner
                .get_client(client_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get client '{client_id}': {error}"))?;
            Ok(client
                .map(ffi::ClientInfoDetails::from)
                .into_iter()
                .collect())
        })
    }

    pub fn get_clients(
        &self,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::ClientInfo>, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let clients = self
                .inner
                .get_clients()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get clients: {error}"))?;
            Ok(clients.into_iter().map(ffi::ClientInfo::from).collect())
        })
    }

    /// Serves the option catalog of one scope: "topic", "stream" or "user".
    ///
    /// A caller learns the keys `create_topic` accepts from here and nowhere
    /// else. A key outside the catalog is refused at create, and the binary
    /// transports answer that refusal with an error code alone, so the
    /// rejection never names the keys that would have worked.
    ///
    /// A scope whose catalog is still empty answers with an empty vector, so an
    /// empty result means the scope takes no keys yet, not that the call failed.
    pub fn describe_options(
        &self,
        scope: String,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::OptionSpec>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_scope = RustOptionsScope::from_str(&scope).map_err(|_| {
            format!(
                "Could not describe options: invalid scope '{scope}'. Expected 'topic', 'stream' or 'user'."
            )
        })?;

        RUNTIME.block_on(async {
            let specs = self
                .inner
                .describe_options(rust_scope)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!("Could not describe options for scope '{rust_scope}': {error}")
                })?;
            Ok(specs.into_iter().map(ffi::OptionSpec::from).collect())
        })
    }

    /// Reads one page of the metadata change log or of the current state.
    ///
    /// The Rust SDK validates the query before anything is sent, so a refused
    /// query and a refusal by the server both carry their error code.
    pub fn get_metadata_changes(
        &self,
        query: ffi::MetadataChangesQuery,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::MetadataChanges, String> {
        *error_info = ffi::ErrorInfo::default();
        let query = MetadataChangesQuery::try_from(query)
            .inspect_err(|error| error_info.record(error))
            .map_err(|error| format!("Could not get metadata changes: {error}"))?;

        RUNTIME.block_on(async {
            let changes = self
                .inner
                .get_metadata_changes(&query)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get metadata changes: {error}"))?;
            Ok(ffi::MetadataChanges::from(changes))
        })
    }

    pub fn ping(&self, error_info: &mut ffi::ErrorInfo) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            self.inner
                .ping()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not ping server: {error}"))?;
            Ok(())
        })
    }

    pub fn leave_consumer_group(
        &self,
        stream_id: ffi::Identifier,
        topic_id: ffi::Identifier,
        group_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_stream_id = RustIdentifier::try_from(stream_id).map_err(|error| {
            format!("Could not leave consumer group: invalid stream identifier: {error}")
        })?;
        let rust_topic_id = RustIdentifier::try_from(topic_id).map_err(|error| {
            format!("Could not leave consumer group: invalid topic identifier: {error}")
        })?;
        let rust_group_id = RustIdentifier::try_from(group_id).map_err(|error| {
            format!("Could not leave consumer group: invalid group identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            self.inner
                .leave_consumer_group(&rust_stream_id, &rust_topic_id, &rust_group_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!(
                        "Could not leave consumer group '{rust_group_id}' for topic '{rust_topic_id}' on stream '{rust_stream_id}': {error}"
                    )
                })?;
            Ok(())
        })
    }

    pub fn get_connection_info(&self) -> ffi::ConnectionInfo {
        ffi::ConnectionInfo::from(RUNTIME.block_on(self.inner.get_connection_info()))
    }

    pub fn heartbeat_interval(&self) -> u64 {
        // The upstream client exposes this config-derived value via an async API,
        // so the synchronous C++ wrapper reads it by blocking on the runtime.
        RUNTIME.block_on(async { self.inner.heartbeat_interval().await.as_micros() })
    }

    pub fn snapshot(
        &self,
        snapshot_compression: String,
        snapshot_types: Vec<String>,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<u8>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_compression = match snapshot_compression.trim() {
            "" => {
                return Err(
                    "Could not capture snapshot: snapshot_compression must not be empty"
                        .to_string(),
                );
            }
            value => RustSnapshotCompression::from_str(value).map_err(|error| {
                format!("Could not capture snapshot: invalid compression '{value}': {error}")
            })?,
        };
        if snapshot_types.is_empty() {
            return Err("Could not capture snapshot: snapshot_types must not be empty".to_string());
        }

        let mut seen_snapshot_types = HashSet::new();
        let rust_snapshot_types = snapshot_types
            .into_iter()
            .filter(|snapshot_type| seen_snapshot_types.insert(snapshot_type.clone()))
            .map(|snapshot_type| {
                RustSystemSnapshotType::from_str(&snapshot_type).map_err(|error| {
                    format!(
                        "Could not capture snapshot: invalid snapshot type '{snapshot_type}': {error}"
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        RUNTIME.block_on(async {
            let snapshot = self
                .inner
                .snapshot(rust_compression, rust_snapshot_types)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not capture snapshot: {error}"))?;
            let iggy_common::Snapshot(bytes) = snapshot;
            Ok(bytes)
        })
    }

    pub fn get_cluster_metadata(
        &self,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterMetadata, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let metadata = self
                .inner
                .get_cluster_metadata()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get cluster metadata: {error}"))?;
            Ok(ffi::ClusterMetadata::from(metadata))
        })
    }

    pub fn get_cluster_identity(
        &self,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::ClusterIdentity, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let identity = self
                .inner
                .get_cluster_identity()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get cluster identity: {error}"))?;
            Ok(ffi::ClusterIdentity::from(identity))
        })
    }

    pub fn retire_geo_origin(
        &self,
        origin: &str,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            self.inner
                .retire_geo_origin(origin)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not retire geo origin '{origin}': {error}"))
        })
    }

    pub fn create_personal_access_token(
        &self,
        name: String,
        expiry_kind: String,
        expiry_value: u64,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<String, String> {
        *error_info = ffi::ErrorInfo::default();
        let expiry = parse_message_expiry(&expiry_kind, expiry_value)?;
        RUNTIME.block_on(async {
            let token = self
                .inner
                .create_personal_access_token(&name, expiry)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not create personal access token: {error}"))?;
            Ok(token.token)
        })
    }

    pub fn get_personal_access_tokens(
        &self,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::PersonalAccessTokenInfo>, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let tokens = self
                .inner
                .get_personal_access_tokens()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get personal access tokens: {error}"))?;
            Ok(tokens
                .into_iter()
                .map(ffi::PersonalAccessTokenInfo::from)
                .collect())
        })
    }

    pub fn delete_personal_access_token(
        &self,
        name: &str,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            self.inner
                .delete_personal_access_token(name)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!("Could not delete personal access token '{name}': {error}")
                })
        })
    }

    pub fn login_with_personal_access_token(
        &self,
        token: &str,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::LoginInfo, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let identity = self
                .inner
                .login_with_personal_access_token(token)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not login with personal access token: {error}"))?;
            Ok(ffi::LoginInfo::from(identity))
        })
    }

    pub fn get_user(
        &self,
        user_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<ffi::UserInfoDetails>, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_user_id = RustIdentifier::try_from(user_id)
            .map_err(|error| format!("Could not get user: invalid user identifier: {error}"))?;

        RUNTIME.block_on(async {
            let user = self
                .inner
                .get_user(&rust_user_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get user '{rust_user_id}': {error}"))?;
            Ok(user.map(ffi::UserInfoDetails::from).into_iter().collect())
        })
    }

    pub fn get_users(&self, error_info: &mut ffi::ErrorInfo) -> Result<Vec<ffi::UserInfo>, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let users = self
                .inner
                .get_users()
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not get users: {error}"))?;
            Ok(users.into_iter().map(ffi::UserInfo::from).collect())
        })
    }

    pub fn get_users_page(
        &self,
        query: ffi::NamedPageQuery,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::UsersPage, String> {
        *error_info = ffi::ErrorInfo::default();
        read_page(query, |query| async move {
            self.inner.get_users_page(&query).await
        })
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not get users page: {error}"))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the C++ bridge exposes these arguments separately"
    )]
    pub fn create_user(
        &self,
        username: String,
        password: String,
        status: ffi::UserStatus,
        has_permissions: bool,
        permissions: ffi::Permissions,
        options: ffi::UserCreateOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<ffi::UserInfoDetails, String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_status = RustUserStatus::try_from(status)
            .map_err(|error| format!("Could not create user '{username}': {error}"))?;
        let rust_permissions = has_permissions
            .then(|| RustPermissions::try_from(permissions))
            .transpose()
            .map_err(|error| format!("Could not create user '{username}': {error}"))?;
        let create_options = RustUserCreateOptions::try_from(options)
            .map_err(|error| format!("Could not create user '{username}': {error}"))?;

        RUNTIME.block_on(async {
            let user = self
                .inner
                .create_user(
                    &username,
                    &password,
                    rust_status,
                    rust_permissions,
                    &create_options,
                )
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not create user '{username}': {error}"))?;
            Ok(ffi::UserInfoDetails::from(user))
        })
    }

    pub fn delete_user(
        &self,
        user_id: ffi::Identifier,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_user_id = RustIdentifier::try_from(user_id)
            .map_err(|error| format!("Could not delete user: invalid user identifier: {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .delete_user(&rust_user_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not delete user '{rust_user_id}': {error}"))?;
            Ok(())
        })
    }

    pub fn update_user(
        &self,
        user_id: ffi::Identifier,
        options: ffi::UserUpdateOptions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_user_id = RustIdentifier::try_from(user_id)
            .map_err(|error| format!("Could not update user: invalid user identifier: {error}"))?;
        let rust_options = RustUserUpdateOptions::try_from(options)
            .map_err(|error| format!("Could not update user '{rust_user_id}': {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .update_user(&rust_user_id, &rust_options)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not update user '{rust_user_id}': {error}"))?;
            Ok(())
        })
    }

    pub fn update_permissions(
        &self,
        user_id: ffi::Identifier,
        has_permissions: bool,
        permissions: ffi::Permissions,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_user_id = RustIdentifier::try_from(user_id).map_err(|error| {
            format!("Could not update permissions: invalid user identifier: {error}")
        })?;
        let rust_permissions = has_permissions
            .then(|| RustPermissions::try_from(permissions))
            .transpose()
            .map_err(|error| format!("Could not update permissions: {error}"))?;

        RUNTIME.block_on(async {
            self.inner
                .update_permissions(&rust_user_id, rust_permissions)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!("Could not update permissions for user '{rust_user_id}': {error}")
                })?;
            Ok(())
        })
    }

    pub fn change_password(
        &self,
        user_id: ffi::Identifier,
        current_password: String,
        new_password: String,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<(), String> {
        *error_info = ffi::ErrorInfo::default();
        let rust_user_id = RustIdentifier::try_from(user_id).map_err(|error| {
            format!("Could not change password: invalid user identifier: {error}")
        })?;

        RUNTIME.block_on(async {
            self.inner
                .change_password(&rust_user_id, &current_password, &new_password)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!("Could not change password for user '{rust_user_id}': {error}")
                })?;
            Ok(())
        })
    }

    /// Sends a command code and payload and returns the raw response bytes.
    /// Session-control codes return an invalid-command error.
    pub fn send_binary_request(
        &self,
        code: u32,
        payload: Vec<u8>,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<u8>, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let response = self
                .inner
                .send_binary_request(code, Bytes::from(payload))
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| format!("Could not send raw command '{code}': {error}"))?;
            Ok(Vec::from(response))
        })
    }

    /// Sends a command code and payload to the replica with `replica_id`, as
    /// cluster metadata names it, and returns its raw response bytes.
    /// Replicated commands, polls, consumer-offset reads and session-control
    /// codes return an invalid-command error, and a replica that cluster
    /// metadata does not name returns an invalid-identifier error.
    pub fn send_binary_request_to_replica(
        &self,
        code: u32,
        payload: Vec<u8>,
        replica_id: u8,
        error_info: &mut ffi::ErrorInfo,
    ) -> Result<Vec<u8>, String> {
        *error_info = ffi::ErrorInfo::default();
        RUNTIME.block_on(async {
            let response = self
                .inner
                .send_binary_request_to_replica(code, Bytes::from(payload), replica_id)
                .await
                .inspect_err(|error| error_info.record(error))
                .map_err(|error| {
                    format!("Could not send raw command '{code}' to replica {replica_id}: {error}")
                })?;
            Ok(Vec::from(response))
        })
    }
}

/// Fingerprint of a 32-byte stream key. Any other length is refused with
/// `InvalidEncryptionKey`.
pub fn encryption_key_fingerprint(
    key: &[u8],
    error_info: &mut ffi::ErrorInfo,
) -> Result<String, String> {
    *error_info = ffi::ErrorInfo::default();
    stream_key_fingerprint(key)
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not compute the stream key fingerprint: {error}"))
}

pub fn encryption_key_fingerprint_base64(
    key: &str,
    error_info: &mut ffi::ErrorInfo,
) -> Result<String, String> {
    *error_info = ffi::ErrorInfo::default();
    StreamEncryptionKey::from_str(key)
        .map(|key| key.fingerprint())
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not compute the stream key fingerprint: {error}"))
}

/// Parses the `mc1_` text form. The error never echoes the text.
pub fn parse_metadata_change_cursor(
    text: &[u8],
    error_info: &mut ffi::ErrorInfo,
) -> Result<ffi::MetadataChangeCursor, String> {
    *error_info = ffi::ErrorInfo::default();
    str::from_utf8(text)
        .map_err(|_| IggyError::InvalidCommand)
        .and_then(MetadataChangeCursor::from_str)
        .map(ffi::MetadataChangeCursor::from)
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not parse the metadata change cursor: {error}"))
}

/// Parses the `cs1_` text form. The error never echoes the text.
pub fn parse_metadata_current_page_token(
    text: &[u8],
    error_info: &mut ffi::ErrorInfo,
) -> Result<ffi::MetadataCurrentPageToken, String> {
    *error_info = ffi::ErrorInfo::default();
    str::from_utf8(text)
        .map_err(|_| IggyError::InvalidCommand)
        .and_then(MetadataCurrentPageToken::from_str)
        .map(ffi::MetadataCurrentPageToken::from)
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not parse the metadata current page token: {error}"))
}

pub fn validate_metadata_changes_query(
    query: ffi::MetadataChangesQuery,
    error_info: &mut ffi::ErrorInfo,
) -> Result<(), String> {
    *error_info = ffi::ErrorInfo::default();
    MetadataChangesQuery::try_from(query)
        .and_then(|query| query.validate().map(|_| ()))
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Invalid metadata changes query: {error}"))
}

pub fn encode_metadata_changes_query(
    query: ffi::MetadataChangesQuery,
    error_info: &mut ffi::ErrorInfo,
) -> Result<Vec<u8>, String> {
    *error_info = ffi::ErrorInfo::default();
    MetadataChangesQuery::try_from(query)
        .map(|query| GetMetadataChangesRequest::from(&query).to_bytes().to_vec())
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not encode the metadata changes query: {error}"))
}

pub fn decode_metadata_changes(
    payload: &[u8],
    error_info: &mut ffi::ErrorInfo,
) -> Result<ffi::MetadataChanges, String> {
    *error_info = ffi::ErrorInfo::default();
    GetMetadataChangesResponse::decode_from(payload)
        .map_err(|_| IggyError::InvalidFormat)
        .and_then(MetadataChanges::try_from)
        .map(ffi::MetadataChanges::from)
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not decode the metadata changes: {error}"))
}

pub fn decode_metadata_change_record(
    bytes: &[u8],
    error_info: &mut ffi::ErrorInfo,
) -> Result<ffi::MetadataChangeRecord, String> {
    *error_info = ffi::ErrorInfo::default();
    WireMetadataChangeRecord::decode_from(bytes)
        .map_err(|_| IggyError::InvalidFormat)
        .and_then(MetadataChangeRecord::try_from)
        .map(ffi::MetadataChangeRecord::from)
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not decode the metadata change record: {error}"))
}

pub fn decode_metadata_current_item(
    bytes: &[u8],
    error_info: &mut ffi::ErrorInfo,
) -> Result<ffi::MetadataCurrentItem, String> {
    *error_info = ffi::ErrorInfo::default();
    WireMetadataItem::decode_from(bytes)
        .map_err(|_| IggyError::InvalidFormat)
        .and_then(MetadataCurrentItem::try_from)
        .map(ffi::MetadataCurrentItem::from)
        .inspect_err(|error| error_info.record(error))
        .map_err(|error| format!("Could not decode the metadata current item: {error}"))
}

/// Parses and validates the query before anything is sent, then reads one page.
fn read_page<FfiQuery, Query, T, P, Read, Reply>(
    query: FfiQuery,
    read: Read,
) -> Result<P, IggyError>
where
    Query: TryFrom<FfiQuery, Error = IggyError>,
    Read: FnOnce(Query) -> Reply,
    Reply: Future<Output = Result<Page<T>, IggyError>>,
    P: From<Page<T>>,
{
    let query = Query::try_from(query)?;
    RUNTIME.block_on(read(query)).map(P::from)
}

const fn is_option_error(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::UnsupportedOptionKey(_)
            | IggyError::InvalidOptionValue(_)
            | IggyError::OptionsBlockTooLarge(_)
            | IggyError::OptionNotUpdatable(_)
            | IggyError::OptionNotResettable(_)
            | IggyError::ReadOnlyOption(_)
            | IggyError::StreamEncryptionUnavailable
            | IggyError::UnsupportedCriticalOption(_)
            | IggyError::CannotModifyRootUser
            | IggyError::InvalidReplicationFactor
    )
}

#[expect(
    unsafe_code,
    reason = "the caller transfers the pointer returned by Box::into_raw exactly once"
)]
pub unsafe fn delete_connection(client: *mut Client) {
    if !client.is_null() {
        unsafe {
            drop(Box::from_raw(client));
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::significant_drop_tightening,
    reason = "tests inspect the final state and stop at the first broken assumption"
)]
mod tests {
    use super::*;
    use crate::messages::default_poll_options;
    use iggy::prelude::{PartitionContext, PollingKind};
    use std::thread;

    const CONTEXT: PartitionContext = PartitionContext {
        incarnation: 3,
        owner_generation: 5,
        metadata_op: 7,
    };
    const PARTITION: u32 = 1;

    #[test]
    fn should_preserve_each_calls_exact_operation_identity_under_concurrent_recovery() {
        let client = Arc::new(Client {
            inner: Arc::new(RustIggyClient::default()),
        });
        let handles: Vec<_> = [(1u64 << 53) + 7, u64::MAX]
            .into_iter()
            .map(|op| {
                let client = Arc::clone(&client);
                thread::spawn(move || {
                    let mut info = ffi::ErrorInfo::default();
                    assert!(client.resolve_operation(op, 1000, &mut info).is_err());
                    assert_eq!(info.code, IggyError::OperationNotRetained(op).as_code());
                    assert_eq!(info.kind, "operation_not_retained");
                    assert!(info.has_operation_id);
                    assert_eq!(info.operation_id, op);
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
    }

    #[test]
    fn should_distinguish_uncertain_blocked_and_missing_operations_in_recovery_details() {
        let mut info = ffi::ErrorInfo::default();
        for error in [
            IggyError::OperationUncertain(u64::MAX),
            IggyError::LaneBlocked(u64::MAX),
            IggyError::OperationNotRetained(u64::MAX),
        ] {
            info.record(&error);
            assert_eq!(info.code, error.as_code());
            assert_eq!(info.kind, error.as_string());
            assert!(info.has_operation_id);
            assert_eq!(info.operation_id, u64::MAX);
        }
        info.record(&IggyError::InvalidCommand);
        assert!(!info.has_operation_id);
        assert_eq!(info.operation_id, 0);
    }

    #[test]
    fn given_a_lost_committing_poll_when_recording_should_keep_its_operation_and_blocked_partition()
    {
        let mut info = ffi::ErrorInfo::default();
        info.record(&IggyError::PartitionLaneBlocked(u32::MAX, u64::MAX));
        assert_eq!(info.code, IggyError::PartitionLaneBlocked(0, 0).as_code());
        assert_eq!(info.kind, "partition_lane_blocked");
        assert!(info.has_operation_id);
        assert_eq!(info.operation_id, u64::MAX);
        assert!(info.has_blocked_partition_id);
        assert_eq!(info.blocked_partition_id, u32::MAX);

        info.record(&IggyError::FetchProgressUncertain(u64::MAX));
        assert_eq!(info.code, IggyError::FetchProgressUncertain(0).as_code());
        assert_eq!(info.kind, "fetch_progress_uncertain");
        assert!(info.has_operation_id);
        assert_eq!(info.operation_id, u64::MAX);
        assert!(!info.has_blocked_partition_id);
        assert_eq!(info.blocked_partition_id, 0);
    }

    #[test]
    fn given_http_option_refusal_when_recording_should_report_the_server_error_code() {
        let mut error_info = ffi::ErrorInfo::default();
        error_info.record(&IggyError::HttpResponseError(
            400,
            r#"{"id":4105,"code":"read_only_option","reason":"Option is read-only: critical_keys","field":null}"#
                .to_owned(),
        ));
        assert_eq!(
            error_info.code,
            IggyError::ReadOnlyOption(String::new()).as_code()
        );
        assert_eq!(error_info.kind, "read_only_option");

        let mut root = ffi::ErrorInfo::default();
        root.record(&IggyError::HttpResponseError(
            400,
            r#"{"id":4108,"code":"cannot_modify_root_user","reason":"Cannot modify root user","field":null}"#
                .to_owned(),
        ));
        assert_eq!(root.code, IggyError::CannotModifyRootUser.as_code());
        assert_eq!(root.kind, "cannot_modify_root_user");

        let mut factor = ffi::ErrorInfo::default();
        factor.record(&IggyError::HttpResponseError(
            400,
            r#"{"id":2018,"code":"invalid_replication_factor","reason":"Invalid replication factor","field":null}"#
                .to_owned(),
        ));
        assert_eq!(factor.code, IggyError::InvalidReplicationFactor.as_code());
        assert_eq!(factor.kind, "invalid_replication_factor");

        let mut other = ffi::ErrorInfo::default();
        other.record(&IggyError::HttpResponseError(
            400,
            r#"{"id":1013,"reason":"invalid"}"#.to_owned(),
        ));
        assert_eq!(other.kind, "http_response_error");
    }

    // The Rust SDK returns 1021 without a retry, so the bridge only has to keep its code and kind.
    #[test]
    fn given_shadow_stream_refusal_when_recording_should_keep_its_code_and_kind() {
        let mut info = ffi::ErrorInfo::default();

        info.record(&IggyError::ShadowStreamReadOnly);

        assert_eq!(info.code, 1021);
        assert_eq!(info.kind, "shadow_stream_read_only");
        assert!(!info.has_operation_id);
        assert!(!info.has_blocked_partition_id);
    }

    #[test]
    fn given_reply_too_large_when_recording_should_keep_its_code_and_kind() {
        let mut info = ffi::ErrorInfo::default();

        info.record(&IggyError::ReplyTooLarge);

        assert_eq!(info.code, 97);
        assert_eq!(info.kind, "reply_too_large");
        assert!(!info.has_operation_id);
        assert!(!info.has_blocked_partition_id);
    }

    #[test]
    fn should_clear_the_previous_error_info_when_a_poll_rejects_its_arguments() {
        let client = Client {
            inner: Arc::new(RustIggyClient::default()),
        };
        let continuation = Continuation(PollingStrategy::continuation(
            PARTITION,
            PollingKind::Offset,
            0,
            CONTEXT,
        ));
        for from_continuation in [false, true] {
            let mut info = ffi::ErrorInfo::default();
            info.record(&IggyError::OperationUncertain(u64::MAX));
            let polled = if from_continuation {
                client.poll_messages_from(
                    invalid_identifier(),
                    invalid_identifier(),
                    PARTITION,
                    "consumer".to_owned(),
                    invalid_identifier(),
                    &continuation,
                    default_poll_options(),
                    &mut info,
                )
            } else {
                client.poll_messages(
                    invalid_identifier(),
                    invalid_identifier(),
                    PARTITION,
                    "consumer".to_owned(),
                    invalid_identifier(),
                    ffi::PollingStrategy {
                        kind: "next".to_owned(),
                        value: 0,
                    },
                    default_poll_options(),
                    &mut info,
                )
            };
            assert!(polled.is_err(), "{from_continuation}");
            assert_eq!(info.code, 0, "{from_continuation}");
            assert!(info.kind.is_empty(), "{from_continuation}");
            assert!(!info.has_operation_id, "{from_continuation}");
            assert_eq!(info.operation_id, 0, "{from_continuation}");
        }
    }

    #[test]
    fn should_refuse_invalid_reader_settings_before_any_request() {
        let client = Client {
            inner: Arc::new(RustIggyClient::default()),
        };
        let cases = [
            (
                "consumer_group",
                vec![PARTITION],
                None,
                IggyError::InvalidCommand,
            ),
            ("consumer", Vec::new(), None, IggyError::InvalidCommand),
            (
                "consumer",
                vec![PARTITION],
                Some(PollOptions {
                    count: 0,
                    ..PollOptions::default()
                }),
                IggyError::InvalidMessagesCount,
            ),
        ];
        for (consumer_kind, partitions, poll_options, expected) in cases {
            let options = ffi::ReaderOptions {
                partitions,
                has_start: false,
                start: ffi::PollingStrategy {
                    kind: "next".to_owned(),
                    value: 0,
                },
                has_poll_options: poll_options.is_some(),
                poll_options: poll_options.unwrap_or_default().into(),
                has_prefetch_bytes: false,
                prefetch_bytes: 0,
                has_prefetch_messages: false,
                prefetch_messages: 0,
            };
            let mut info = ffi::ErrorInfo::default();
            let reader = client.reader(
                ffi::Identifier::from(RustIdentifier::numeric(1).unwrap()),
                ffi::Identifier::from(RustIdentifier::numeric(1).unwrap()),
                consumer_kind.to_owned(),
                ffi::Identifier::from(RustIdentifier::numeric(1).unwrap()),
                options,
                &mut info,
            );
            assert!(reader.is_err(), "{expected}");
            assert_eq!(info.code, expected.as_code(), "{expected}");
            assert_eq!(info.kind, expected.as_string(), "{expected}");
        }
    }

    fn invalid_identifier() -> ffi::Identifier {
        ffi::Identifier {
            kind: String::new(),
            length: 0,
            value: Vec::new(),
        }
    }
}
