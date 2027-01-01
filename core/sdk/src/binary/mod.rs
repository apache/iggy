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

pub use iggy_common::{BinaryClient, BinaryTransport};

macro_rules! impl_binary_client {
    ($client:ty) => {
        impl $client {
            pub(crate) fn retains_operation(&self, op: u64) -> bool {
                self.driver.session().retains_operation(op)
            }

            pub(crate) async fn keepalive(&self) -> Result<bool, iggy_common::IggyError> {
                self.driver.links().keepalive().await
            }

            pub(crate) fn can_recover(&self) -> bool {
                self.driver.links().can_recover()
            }

            pub(crate) fn connection_address(&self) -> String {
                self.driver.links().connection_address()
            }
        }

        #[async_trait::async_trait]
        impl iggy_common::Client for $client {
            async fn connect(&self) -> Result<(), iggy_common::IggyError> {
                // A shut-down client refuses this without waiting, so a caller that retries at once
                // would never yield.
                tokio::task::coop::consume_budget().await;
                self.driver.links().connect().await
            }

            async fn disconnect(&self) -> Result<(), iggy_common::IggyError> {
                let result = self.driver.session().forget_and_reset();
                self.driver.links().disconnect();
                result
            }

            async fn shutdown(&self) -> Result<(), iggy_common::IggyError> {
                self.driver.links().shutdown().await;
                self.driver.session().forget_and_reset()
            }

            async fn subscribe_events(
                &self,
            ) -> async_broadcast::Receiver<iggy_common::DiagnosticEvent> {
                self.driver.links().subscribe()
            }

            async fn resolve_operation(
                &self,
                op: u64,
                deadline: std::time::Instant,
            ) -> Result<(), iggy_common::IggyError> {
                self.driver.resolve(op, deadline.into()).await
            }

            async fn abandon_operation(&self, op: u64) -> Result<(), iggy_common::IggyError> {
                let abandoned = self.driver.abandon(op);
                if abandoned.is_err() {
                    // The refusal waits for nothing, so a caller that retries at once would never
                    // yield.
                    tokio::task::coop::consume_budget().await;
                }
                abandoned
            }
        }

        #[async_trait::async_trait]
        impl iggy_common::BinaryTransport for $client {
            fn operation_lineage(&self) -> Option<iggy_common::BinaryOperationLineage> {
                Some(self.driver.session().operation_lineage())
            }

            async fn get_state(&self) -> iggy_common::ClientState {
                // `fail_if_not_authenticated` refuses a request in any state but `Authenticated`
                // without waiting, so a caller that retries at once would never yield. The state
                // is read before the yield, because a login during it must not admit that request.
                let state = self.driver.links().state();
                if state != iggy_common::ClientState::Authenticated {
                    tokio::task::coop::consume_budget().await;
                }
                state
            }

            async fn set_state(&self, state: iggy_common::ClientState) {
                self.driver
                    .session()
                    .in_operation_lineage(|| self.driver.links().set_state(state));
            }

            async fn publish_event(&self, event: iggy_common::DiagnosticEvent) {
                self.driver
                    .session()
                    .in_operation_lineage(|| self.driver.links().publish(event));
            }

            async fn send_raw_with_context(
                &self,
                code: u32,
                payload: bytes::Bytes,
                context: iggy_common::PartitionContext,
            ) -> Result<bytes::Bytes, iggy_common::IggyError> {
                self.driver
                    .send_raw(code, payload, context.non_zero())
                    .await
            }

            async fn send_raw_to_replica(
                &self,
                code: u32,
                payload: bytes::Bytes,
                replica_id: u8,
            ) -> Result<bytes::Bytes, iggy_common::IggyError> {
                self.driver.send_to_replica(code, payload, replica_id).await
            }

            async fn send_messages_with_response(
                &self,
                payload: bytes::Bytes,
                partitioning: iggy_common::PartitioningKind,
            ) -> Result<bytes::Bytes, iggy_common::IggyError> {
                self.driver.send_messages(payload, partitioning, None).await
            }

            async fn send_offset_write_with_response(
                &self,
                code: u32,
                payload: bytes::Bytes,
                context: Option<iggy_common::PartitionContext>,
            ) -> Result<bytes::Bytes, iggy_common::IggyError> {
                self.driver.send_raw(code, payload, context).await
            }

            async fn send_poll_with_response(
                &self,
                request: &iggy_binary_protocol::requests::messages::PollMessagesRequest,
                context: Option<iggy_common::PartitionContext>,
            ) -> Result<bytes::Bytes, iggy_common::IggyError> {
                self.driver.poll(request, context).await
            }

            async fn send_fetch_with_response(
                &self,
                request: &iggy_binary_protocol::requests::messages::FetchMessagesRequest,
            ) -> Result<bytes::Bytes, iggy_common::IggyError> {
                self.driver.fetch_messages(request).await
            }

            async fn send_fetch_sections(
                &self,
                request: &iggy_binary_protocol::requests::messages::FetchMessagesRequest,
            ) -> Result<Vec<iggy_common::FetchedSection>, iggy_common::IggyError> {
                self.driver.fetch_sections(request).await
            }

            async fn send_group_sync_with_commit(
                &self,
                payload: bytes::Bytes,
            ) -> Result<(bytes::Bytes, u64), iggy_common::IggyError> {
                self.driver.sync_group(payload).await
            }

            fn observe_metadata_commit(&self, commit: u64) {
                self.driver.observe_metadata_commit(commit);
            }

            async fn send_poll_with_response_and_options(
                &self,
                request: &iggy_binary_protocol::requests::messages::PollMessagesRequest,
                context: Option<iggy_common::PartitionContext>,
                options: Option<iggy_common::DeferredPollOptions>,
            ) -> Result<bytes::Bytes, iggy_common::IggyError> {
                self.driver
                    .poll_with_options(request, context, options)
                    .await
            }

            fn routed_partition_count(
                &self,
                stream_id: &iggy_common::Identifier,
                topic_id: &iggy_common::Identifier,
                partitioning: &iggy_common::Partitioning,
            ) -> iggy_common::RoutedCount {
                self.driver.routed_count(stream_id, topic_id, partitioning)
            }

            fn prefers_rack(&self) -> bool {
                self.driver.has_client_rack()
            }

            async fn balanced_partitions(
                &self,
                stream_id: &iggy_common::Identifier,
                topic_id: &iggy_common::Identifier,
                partitions_count: u32,
            ) -> std::sync::Arc<[u32]> {
                self.driver
                    .balanced_partitions(stream_id, topic_id, partitions_count)
                    .await
            }

            async fn partition_count_by_route(
                &self,
                stream_id: &iggy_common::Identifier,
                topic_id: &iggy_common::Identifier,
                partition_id: u32,
            ) -> Result<u32, iggy_common::IggyError> {
                let deadline = iggy_common::binary_operation_deadline();
                self.driver
                    .count_by_route(stream_id, topic_id, partition_id, deadline)
                    .await
            }

            fn observe_topic_partition_count(
                &self,
                stream_id: &iggy_common::Identifier,
                topic_id: &iggy_common::Identifier,
                details: &iggy_common::TopicDetails,
            ) {
                self.driver
                    .observe_partition_count(stream_id, topic_id, details);
            }

            fn get_heartbeat_interval(&self) -> iggy_common::NonZeroIggyDuration {
                self.config.heartbeat_interval
            }

            fn consumer_group_state(
                &self,
            ) -> std::sync::Arc<iggy_common::ConsumerGroupClientState> {
                self.driver.session().consumer_group_state()
            }
        }

        impl iggy_common::VsrSessionSealed for $client {}

        #[async_trait::async_trait]
        impl iggy_common::VsrSessionControl for $client {
            async fn sign_in_with_credentials(
                &self,
                credentials: iggy_common::Credentials,
            ) -> Result<iggy_common::IdentityInfo, iggy_common::IggyError> {
                // A shut-down client refuses this without waiting, so a caller that retries at once
                // would never yield. The attempt begins after the yield, so a call dropped during it
                // replaces no other sign-in.
                tokio::task::coop::consume_budget().await;
                let attempt = self.driver.begin_sign_in()?;
                let result = iggy_common::with_binary_lineage(Some(attempt.lineage()), async {
                    tokio::time::timeout_at(
                        iggy_common::binary_operation_deadline(),
                        self.driver.links().sign_in_on_each_endpoint(|| {
                            iggy_common::binary_sign_in(self, credentials.clone())
                        }),
                    )
                    .await
                    .map_err(|_| iggy_common::IggyError::TransientNotAccepted)?
                })
                .await;
                if result.is_ok() {
                    attempt.complete();
                }
                result
            }

            async fn finish_sign_in(
                &self,
                credentials: iggy_common::Credentials,
                user_id: u32,
            ) -> Result<(), iggy_common::IggyError> {
                self.driver.finish_sign_in(credentials, user_id).await
            }

            async fn finish_sign_out(
                &self,
                signing_in: bool,
            ) -> Result<(), iggy_common::IggyError> {
                self.driver.session().finish_sign_out(
                    self.driver.session().operation_lineage().lineage(),
                    signing_in,
                    || {
                        self.driver
                            .links()
                            .set_state(iggy_common::ClientState::Connected);
                        self.driver
                            .links()
                            .publish(iggy_common::DiagnosticEvent::SignedOut);
                    },
                )
            }

            fn has_owed_sign_in(&self) -> bool {
                if self.driver.links().state() == iggy_common::ClientState::Shutdown {
                    return false;
                }
                let epoch = self.driver.session().epoch();
                !epoch.bound && epoch.sign_in_owed
            }

            async fn prepare_sign_in(&self) -> Result<(), iggy_common::IggyError> {
                self.driver.links().prepare_sign_in().await
            }

            async fn session_identity(
                &self,
            ) -> Result<
                iggy_binary_protocol::requests::system::SessionIdentity,
                iggy_common::IggyError,
            > {
                self.driver.session().identity()
            }

            async fn session_bind_secret(
                &self,
            ) -> Result<
                iggy_binary_protocol::requests::users::login_register::BindSecret,
                iggy_common::IggyError,
            > {
                self.driver.session().bind_secret()
            }

            async fn bind_vsr_session(&self, session: u64) -> Result<(), iggy_common::IggyError> {
                self.driver
                    .session()
                    .bind_at(self.driver.session().fence(), session)
                    .map(|_| ())
            }

            fn session_fence(&self) -> u64 {
                self.driver.session().fence()
            }

            async fn bind_vsr_session_at(
                &self,
                fence: u64,
                session: u64,
            ) -> Result<(), iggy_common::IggyError> {
                self.driver.session().bind_at(fence, session).map(|_| ())
            }

            async fn reset_vsr_session(&self) -> Result<(), iggy_common::IggyError> {
                self.driver.session().reset().map(|_| ())
            }

            async fn forget_session_credentials(&self) {
                self.driver.session().forget_in_operation();
            }

            fn sdk_version_info(
                &self,
            ) -> Result<iggy_binary_protocol::ClientVersionInfo, iggy_common::IggyError> {
                self.driver.session().sdk_version_info(self.sdk_version())
            }

            fn sdk_version(&self) -> &'static str {
                crate::SDK_VERSION
            }

            fn next_producer_id(&self) -> Result<u64, iggy_common::IggyError> {
                self.driver.session().next_producer_id()
            }
        }

        impl iggy_common::BinaryClient for $client {}
    };
}

pub(crate) use impl_binary_client;
