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

use crate::binary::impl_binary_client;
use crate::driver::OperationDriver;
use crate::links::{Dialer, ReconnectPolicy, ReplicaLinks};
use crate::session_owner::SessionOwner;
use iggy_common::{
    AutoLogin, ConnectionString, ConnectionStringUtils, IggyError, NonZeroIggyDuration,
    TcpClientConfig, TcpConnectionStringOptions, TransportProtocol, validate_client_rack,
};
use std::str::FromStr;
use std::sync::Arc;
use tracing::warn;

/// TCP client whose replica links share one session and operation driver.
#[derive(Debug)]
pub struct TcpClient {
    pub(crate) config: Arc<TcpClientConfig>,
    pub(crate) driver: OperationDriver,
}

impl Default for TcpClient {
    #[expect(clippy::unwrap_used, reason = "create accepts every TCP config")]
    fn default() -> Self {
        Self::create(Arc::new(TcpClientConfig::default())).unwrap()
    }
}

impl_binary_client!(TcpClient);

impl TcpClient {
    /// Creates a TCP client for the endpoint, credentials and heartbeat interval.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::create`].
    pub fn new(
        server_address: &str,
        auto_sign_in: AutoLogin,
        heartbeat_interval: NonZeroIggyDuration,
    ) -> Result<Self, IggyError> {
        Self::create(Arc::new(TcpClientConfig {
            heartbeat_interval,
            server_address: server_address.to_string(),
            auto_login: auto_sign_in,
            ..Default::default()
        }))
    }

    /// Creates a TLS client that validates the endpoint against the supplied domain.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::create`].
    pub fn new_tls(
        server_address: &str,
        domain: &str,
        auto_sign_in: AutoLogin,
        heartbeat_interval: NonZeroIggyDuration,
    ) -> Result<Self, IggyError> {
        Self::create(Arc::new(TcpClientConfig {
            heartbeat_interval,
            server_address: server_address.to_string(),
            tls_enabled: true,
            tls_domain: domain.to_string(),
            auto_login: auto_sign_in,
            ..Default::default()
        }))
    }

    /// Creates a TCP client from an Iggy connection string.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConnectionString`] when the string names another transport, the error
    /// of parsing a malformed connection string, else an error of [`Self::create`].
    pub fn from_connection_string(connection_string: &str) -> Result<Self, IggyError> {
        if ConnectionStringUtils::parse_protocol(connection_string)? != TransportProtocol::Tcp {
            return Err(IggyError::InvalidConnectionString);
        }

        Self::create(Arc::new(
            ConnectionString::<TcpConnectionStringOptions>::from_str(connection_string)?.into(),
        ))
    }

    /// Creates the client without spawning tasks or opening sockets.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] when the client rack is empty.
    pub fn create(config: Arc<TcpClientConfig>) -> Result<Self, IggyError> {
        validate_client_rack(config.client_rack.as_deref())?;
        // Warn once per client, before any reconnect or replica dials. This is
        // TCP-only because disabling validation overrides TCP's secure default;
        // WebSocket and QUIC already default to validation disabled.
        if config.tls_enabled && !config.tls_validate_certificate {
            warn!(
                "TCP TLS certificate validation is disabled. \
                 The server identity will not be verified."
            );
        }
        #[cfg(not(all(feature = "ipc", target_os = "linux")))]
        if config.ipc_enabled {
            warn!(
                "This build has no shared memory link, so the client uses TCP. \
                 The link needs the ipc feature on Linux."
            );
        }
        let session = Arc::new(SessionOwner::with_pending_operations(
            config.auto_login.clone(),
            config.pending_operations,
        ));
        let links = ReplicaLinks::new(
            Dialer::Tcp(Arc::clone(&config)),
            config.server_address.clone(),
            ReconnectPolicy::from(&config.reconnection),
            session,
        );
        let driver = OperationDriver::new(links).with_client_rack(config.client_rack.clone());
        Ok(Self { config, driver })
    }

    /// Whether the connection to the server on the host of this client uses
    /// the shared memory link. A client moves at most one connection, the
    /// first one whose server accepts the move, because it shares a host with
    /// at most one server of the cluster. The connections to the other
    /// servers stay on TCP. False before the move, while that connection is
    /// down or back on TCP, and always on a system that is not Linux.
    #[cfg(feature = "ipc")]
    #[must_use]
    pub fn uses_ipc(&self) -> bool {
        self.driver.links().uses_ipc()
    }

    /// Counts TCP starts on the connection that moved to shared memory,
    /// bootstrap TCP links and roster changes that remove or replace the
    /// owner of the link. A change means traffic may have used TCP even
    /// when [`Self::uses_ipc`] returns true at both observations.
    #[cfg(feature = "ipc")]
    #[must_use]
    pub fn tcp_link_starts(&self) -> u64 {
        self.driver.links().tcp_link_starts()
    }

    #[cfg(test)]
    pub(crate) fn from_links(links: ReplicaLinks) -> Self {
        Self {
            config: Arc::new(TcpClientConfig::default()),
            driver: OperationDriver::new(links),
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests {
    use super::*;
    use crate::links::OPERATION_TIMEOUT;
    use crate::links::fake_cluster::{
        Answer, FakeCluster, TEST_BUDGET, endpoint, eventually, links, policy, topic_body,
    };
    use bytes::Bytes;
    use iggy_binary_protocol::codes::{
        BIND_SESSION_CODE, CHANGE_PASSWORD_CODE, GET_CLUSTER_METADATA_CODE, GET_STREAMS_CODE,
        GET_TOPIC_CODE, LOGIN_REGISTER_CODE, LOGIN_REGISTER_WITH_PAT_CODE, LOGOUT_USER_CODE,
        PING_CODE, POLL_MESSAGES_DEFERRED_CODE, SEND_MESSAGES_CODE, UPDATE_RESOURCE_CODE,
    };
    use iggy_binary_protocol::consensus::EvictionReason;
    use iggy_binary_protocol::requests::users::{
        ChangePasswordRequest, LoginRegisterRequest, LoginRegisterWithPatRequest,
    };
    use iggy_binary_protocol::responses::messages::{
        PartitionEpochRouteResponse, PollMessagesResponseHeader,
    };
    use iggy_binary_protocol::{WireDecode, WireEncode, WireIdentifier};
    use iggy_common::{
        BinaryTransport, Client, ClientState, CommitPolicy, Consumer, Credentials, DiagnosticEvent,
        Identifier, IggyDuration, IggyMessage, MessageClient, PartitionContext, Partitioning,
        PersonalAccessTokenClient, PollOptions, PollingStrategy, SystemClient,
        TcpClientReconnectionConfig, TopicClient, TopicUpdateOptions, UserClient,
        UserUpdateOptions, with_binary_deadline,
    };
    use secrecy::{ExposeSecret, SecretString};
    use std::time::Duration;
    use tokio::time::{Instant, sleep, timeout};

    const USERNAME: &str = "iggy";
    const PASSWORD: &str = "iggy";
    const WRONG_PASSWORD: &str = "wrong";
    const NEW_USERNAME: &str = "renamed";
    const NEW_PASSWORD: &str = "rotated";
    const COMMIT: u64 = 20;
    const SIGN_IN_DEADLINE: Duration = Duration::from_secs(1);

    fn manual_client(cluster: &Arc<FakeCluster>) -> TcpClient {
        let session = Arc::new(SessionOwner::new(AutoLogin::Disabled));
        TcpClient::from_links(ReplicaLinks::new(
            cluster.dialer(),
            endpoint(0),
            policy(),
            session,
        ))
    }

    async fn signed_in_client(cluster: &Arc<FakeCluster>) -> TcpClient {
        let client = manual_client(cluster);
        client.login_user(USERNAME, PASSWORD).await.unwrap();
        client
    }

    /// Ends the next call of `code` with an unknown outcome, and answers its
    /// replay with `replay`.
    fn end_uncertain(cluster: &FakeCluster, code: u32, replay: Answer) {
        cluster.script(
            &endpoint(0),
            code,
            [
                Answer::Refuse(IggyError::TransientNotCommitted),
                Answer::Refuse(IggyError::RequestTooOld),
                replay,
            ],
        );
    }

    /// The outcome of `call`, after a resolve proved it if the call ended
    /// uncertain.
    async fn proved(client: &TcpClient, call: Result<(), IggyError>) -> Result<(), IggyError> {
        match call {
            Err(IggyError::OperationUncertain(op)) => {
                client
                    .resolve_operation(op, (Instant::now() + OPERATION_TIMEOUT).into_std())
                    .await
            }
            outcome => outcome,
        }
    }

    /// Ends the session on the server, so the client signs in again, and
    /// returns that sign-in.
    async fn sign_in_again(cluster: &FakeCluster) -> LoginRegisterRequest {
        let sign_ins = cluster.count(LOGIN_REGISTER_CODE);
        *cluster.session.lock().unwrap() = None;
        cluster.drop_connections(&endpoint(0));
        eventually("the client signs in again", || {
            cluster.count(LOGIN_REGISTER_CODE) > sign_ins
        })
        .await;
        let sign_ins = cluster.received(LOGIN_REGISTER_CODE);
        LoginRegisterRequest::decode_from(&sign_ins.last().unwrap().body).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_held_automatic_register_when_explicit_policy_supersedes_should_use_caller_credentials()
     {
        let cluster = FakeCluster::new(1);
        cluster
            .held_registers
            .lock()
            .unwrap()
            .insert(USERNAME.to_owned());
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        let (automatic, explicit) = tokio::join!(timeout(TEST_BUDGET, client.connect()), async {
            eventually("automatic Register is held", || {
                cluster.count(LOGIN_REGISTER_CODE) == 1
            })
            .await;
            timeout(TEST_BUDGET, client.login_user("other", "password")).await
        });
        assert_eq!(
            automatic.expect("the automatic sweep must yield to the explicit attempt"),
            Err(IggyError::Unauthenticated)
        );
        assert!(
            explicit
                .expect("explicit login must supersede the held automatic attempt")
                .is_ok()
        );
        let registers = cluster.received(LOGIN_REGISTER_CODE);
        assert_eq!(registers.len(), 2);
        assert_eq!(
            LoginRegisterRequest::decode_from(&registers[1].body)
                .unwrap()
                .username
                .as_str(),
            "other"
        );
        assert!(
            matches!(client.driver.session().sign_in_credentials(), Some(Credentials::UsernamePassword(username, _)) if username == "other")
        );
    }

    async fn given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in(
        token: bool,
        silent: bool,
    ) {
        let cluster = FakeCluster::new(1);
        let code = LOGIN_REGISTER_CODE;
        let refusal = if token {
            IggyError::InvalidPersonalAccessToken
        } else {
            IggyError::InvalidCredentials
        };
        cluster.script(
            &endpoint(0),
            code,
            [if silent {
                Answer::Silence
            } else {
                Answer::Refuse(refusal.clone())
            }],
        );
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        let result = with_binary_deadline(Instant::now() + TEST_BUDGET, async {
            if token {
                client
                    .login_with_personal_access_token("refused-token")
                    .await
            } else {
                client.login_user("other", "password").await
            }
        })
        .await;
        assert!(
            result.is_err(),
            "token={token}, silent={silent}: {result:?}"
        );
        assert!(
            client.driver.session().sign_in_credentials().is_none(),
            "failed explicit attempt restored configured credentials"
        );
        assert!(!client.driver.session().epoch().bound);
        let registers =
            cluster.count(LOGIN_REGISTER_CODE) + cluster.count(LOGIN_REGISTER_WITH_PAT_CODE);
        client.disconnect().await.unwrap();
        client.connect().await.unwrap();
        assert_eq!(
            cluster.count(LOGIN_REGISTER_CODE) + cluster.count(LOGIN_REGISTER_WITH_PAT_CODE),
            registers
        );
        assert_eq!(
            client
                .send_raw_with_response(GET_STREAMS_CODE, Bytes::new())
                .await,
            Err(IggyError::Unauthenticated)
        );
        assert_eq!(cluster.count(GET_STREAMS_CODE), 0);
        assert!(client.login_user("recovered", "password").await.is_ok());
        assert!(client.driver.session().epoch().bound);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in_password_refused()
     {
        given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in(false, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in_password_timeout()
     {
        given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in(false, true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in_token_refused()
     {
        given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in(true, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in_token_timeout()
     {
        given_a_failed_explicit_policy_attempt_when_connecting_should_require_another_explicit_sign_in(true, true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_register_success_when_external_deadline_cancels_explicit_policy_should_discard_the_session()
     {
        let cluster = FakeCluster::new(1);
        cluster.hold(GET_CLUSTER_METADATA_CODE);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        let result = timeout(SIGN_IN_DEADLINE, client.login_user("other", "password")).await;
        assert!(
            result.is_err(),
            "the external deadline must cancel the pending public login"
        );
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert!(!client.driver.session().epoch().bound);
        assert!(client.driver.session().sign_in_credentials().is_none());
        let binds = cluster.count(BIND_SESSION_CODE);
        cluster.release(GET_CLUSTER_METADATA_CODE);
        client.connect().await.unwrap();
        assert_eq!(cluster.count(BIND_SESSION_CODE), binds);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert_eq!(client.get_state().await, ClientState::Connected);
        assert!(client.login_user("recovered", "password").await.is_ok());
    }

    async fn given_register_success_when_explicit_policy_is_cancelled_should_discard_only_its_session(
        superseded: bool,
    ) {
        let cluster = FakeCluster::new(1);
        cluster.hold(GET_CLUSTER_METADATA_CODE);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        let mut first = Box::pin(client.login_user("first", "password"));
        tokio::select! {
            result = &mut first => panic!("login completed before held roster: {result:?}"),
            () = eventually("Register bound before roster", || cluster.count(GET_CLUSTER_METADATA_CODE) == 1) => {},
        }
        assert!(client.driver.session().epoch().bound);
        let binds = cluster.count(BIND_SESSION_CODE);
        cluster.release(GET_CLUSTER_METADATA_CODE);
        if superseded {
            client.login_user("second", "password").await.unwrap();
        }
        drop(first);
        assert_eq!(client.driver.session().epoch().bound, superseded);
        if superseded {
            assert_eq!(client.get_state().await, ClientState::Authenticated);
            assert!(
                matches!(client.driver.session().sign_in_credentials(), Some(Credentials::UsernamePassword(username, _)) if username == "second")
            );
        } else {
            assert!(client.driver.session().sign_in_credentials().is_none());
            client.connect().await.unwrap();
            assert_eq!(cluster.count(BIND_SESSION_CODE), binds);
            assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_register_success_when_explicit_policy_is_cancelled_should_discard_only_its_session_own()
     {
        given_register_success_when_explicit_policy_is_cancelled_should_discard_only_its_session(
            false,
        )
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_register_success_when_explicit_policy_is_cancelled_should_discard_only_its_session_superseded()
     {
        given_register_success_when_explicit_policy_is_cancelled_should_discard_only_its_session(
            true,
        )
        .await;
    }

    async fn automatic_register_after_password_update(refused: bool) {
        let cluster = FakeCluster::new(2);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        eventually("both replicas are connected", || {
            client.driver.links().ready_replicas().len() == 2
        })
        .await;
        cluster.hold(CHANGE_PASSWORD_CODE);
        cluster.hold(LOGIN_REGISTER_CODE);
        if refused {
            cluster.script(
                &endpoint(1),
                LOGIN_REGISTER_CODE,
                [Answer::Refuse(IggyError::InvalidCredentials)],
            );
        }
        let user = Identifier::named(USERNAME).unwrap();
        let (changed, ()) = tokio::join!(
            client.change_password(&user, PASSWORD, NEW_PASSWORD),
            async {
                eventually("password change reached the server", || {
                    cluster.count(CHANGE_PASSWORD_CODE) == 1
                })
                .await;
                *cluster.session.lock().unwrap() = None;
                cluster.drop_connections(&endpoint(1));
                eventually("recovery Register used the old password", || {
                    cluster.count(LOGIN_REGISTER_CODE) == 2
                })
                .await;
                cluster.release(CHANGE_PASSWORD_CODE);
            }
        );
        changed.unwrap();
        let lineage = client.driver.session().epoch().lineage;
        cluster.release(LOGIN_REGISTER_CODE);
        eventually("updated credentials recover the same owner", || {
            client.driver.session().epoch().bound
        })
        .await;
        assert_eq!(client.driver.session().epoch().lineage, lineage);
        let registers = cluster.received(LOGIN_REGISTER_CODE);
        assert_eq!(registers.len(), if refused { 3 } else { 2 });
        let old = LoginRegisterRequest::decode_from(&registers[1].body).unwrap();
        assert_eq!(old.password.expose_secret(), PASSWORD);
        if refused {
            let retried = LoginRegisterRequest::decode_from(&registers[2].body).unwrap();
            assert_eq!(retried.password.expose_secret(), NEW_PASSWORD);
            assert_eq!(old.username, retried.username);
            assert_eq!(registers[1].header.client, registers[2].header.client);
        } else {
            *cluster.session.lock().unwrap() = None;
            cluster.drop_connections(&endpoint(1));
            eventually("the next recovery registers", || {
                cluster.count(LOGIN_REGISTER_CODE) == 3 && client.driver.session().epoch().bound
            })
            .await;
            let registers = cluster.received(LOGIN_REGISTER_CODE);
            let next = LoginRegisterRequest::decode_from(&registers[2].body).unwrap();
            assert_eq!(next.password.expose_secret(), NEW_PASSWORD);
            assert_eq!(next.username, old.username);
            assert_eq!(client.driver.session().epoch().lineage, lineage);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_committed_password_update_when_automatic_old_credentials_are_refused_should_retry_the_same_owner()
     {
        automatic_register_after_password_update(true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_committed_password_update_when_automatic_old_credentials_succeed_should_preserve_the_new_password()
     {
        automatic_register_after_password_update(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_late_public_logout_when_another_sign_in_succeeds_should_keep_its_session() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        cluster.hold(LOGOUT_USER_CODE);
        let (logged_out, ()) = tokio::join!(client.logout_user(), async {
            eventually("the first Logout reaches the server", || {
                cluster.count(LOGOUT_USER_CODE) == 1
            })
            .await;
            let (signed_in, ()) =
                tokio::join!(client.login_user(NEW_USERNAME, NEW_PASSWORD), async {
                    eventually("the preparatory Logout reaches the server", || {
                        cluster.count(LOGOUT_USER_CODE) == 2
                    })
                    .await;
                    cluster.release_latest(LOGOUT_USER_CODE);
                });
            signed_in.unwrap();
            cluster.release(LOGOUT_USER_CODE);
        });
        assert_eq!(logged_out, Ok(()));
        assert!(client.driver.session().epoch().bound);
        assert_eq!(client.get_state().await, ClientState::Authenticated);
        let Credentials::UsernamePassword(username, password) =
            client.driver.session().sign_in_credentials().unwrap()
        else {
            panic!("expected the caller's password credentials");
        };
        assert_eq!(username, NEW_USERNAME);
        assert_eq!(password.expose_secret(), NEW_PASSWORD);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_automatic_login_when_connecting_again_after_logout_should_stay_signed_out() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        client.logout_user().await.unwrap();
        client.connect().await.unwrap();
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert_eq!(client.get_state().await, ClientState::Connected);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_sent_logout_when_cancelled_should_publish_signed_out_and_stop_recovery() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        let mut events = client.driver.links().subscribe();
        while events.try_recv().is_ok() {}
        cluster.hold(LOGOUT_USER_CODE);
        let mut logout = Box::pin(client.logout_user());
        tokio::select! {
            result = &mut logout => panic!("logout finished early: {result:?}"),
            () = eventually("logout sent", || cluster.count(LOGOUT_USER_CODE) == 1) => {}
        }
        cluster
            .reject_rebind_on_connection
            .store(true, std::sync::atomic::Ordering::Release);
        drop(logout);
        assert!(!client.driver.session().epoch().bound);
        assert_eq!(events.try_recv().unwrap(), DiagnosticEvent::SignedOut);
        assert_eq!(client.get_state().await, ClientState::Disconnected);
        client.keepalive().await.unwrap();
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        cluster.release(LOGOUT_USER_CODE);
        client.login_user("other", "password").await.unwrap();
        assert_eq!(client.get_state().await, ClientState::Authenticated);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_unauthenticated_logout_when_reconnecting_should_stay_signed_out() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        cluster.script(
            &endpoint(0),
            LOGOUT_USER_CODE,
            [Answer::Refuse(IggyError::Unauthenticated)],
        );
        assert_eq!(client.logout_user().await, Err(IggyError::Unauthenticated));
        assert_eq!(client.get_state().await, ClientState::Disconnected);
        client.connect().await.unwrap();
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert_eq!(client.get_state().await, ClientState::Connected);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_committed_logout_when_its_reply_is_lost_should_not_sign_in_again() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        cluster.hold(LOGOUT_USER_CODE);

        let (logged_out, ()) = tokio::join!(client.logout_user(), async {
            eventually("logout reaches the server", || {
                cluster.count(LOGOUT_USER_CODE) == 1
            })
            .await;
            // The server committed the logout and ended the session before the link dropped.
            *cluster.session.lock().unwrap() = None;
            cluster.drop_connections(&endpoint(0));
        });

        assert_eq!(logged_out, Err(IggyError::TransientNotCommitted));
        sleep(TEST_BUDGET).await;
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert_ne!(client.get_state().await, ClientState::Authenticated);
        assert!(!client.driver.session().epoch().bound);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_owed_sign_in_when_logging_out_while_register_is_held_should_sign_out_locally()
    {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        // Force session loss so automatic recovery owes a sign-in and sends Register.
        let fence = client.driver.session().fence();
        cluster.hold(LOGIN_REGISTER_CODE);
        let _: Option<u64> = client.driver.session().reset_if_fence(fence, true).unwrap();
        cluster.drop_connections(&endpoint(0));
        let (keepalive_result, ()) = tokio::join!(client.keepalive(), async {
            eventually("recovery Register in flight", || {
                cluster.count(LOGIN_REGISTER_CODE) == 2
            })
            .await;
            client.logout_user().await.unwrap();
            assert!(!client.driver.session().epoch().sign_in_owed);
            assert!(!client.driver.session().epoch().bound);
            cluster.release(LOGIN_REGISTER_CODE);
        });
        let _: Option<_> = keepalive_result.ok();
        sleep(TEST_BUDGET).await;
        assert!(!client.driver.session().epoch().bound);
        assert_ne!(client.get_state().await, ClientState::Authenticated);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_slot_register_when_logged_out_before_reply_should_logout_mismatched_session() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        // Expire the server session so the slot task's bind fails as session-lost and re-registers.
        *cluster.session.lock().unwrap() = None;
        cluster.hold(LOGIN_REGISTER_CODE);
        cluster.drop_connections(&endpoint(0));
        eventually("slot recovery Register in flight", || {
            cluster.count(LOGIN_REGISTER_CODE) == 2
        })
        .await;

        client.logout_user().await.unwrap();
        assert!(!client.driver.session().epoch().sign_in_owed);
        assert!(!client.driver.session().epoch().bound);

        cluster.release(LOGIN_REGISTER_CODE);
        eventually("mismatched Register session logged out", || {
            cluster.count(LOGOUT_USER_CODE) >= 1
        })
        .await;
        assert!(!client.driver.session().epoch().bound);
        assert_ne!(client.get_state().await, ClientState::Authenticated);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_owed_sign_in_after_temporary_failure_when_logging_out_should_stop_keepalive_recovery()
     {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        let fence = client.driver.session().fence();
        let _: Option<u64> = client.driver.session().reset_if_fence(fence, true).unwrap();
        client.driver.links().set_state(ClientState::Connected);
        assert!(client.driver.session().epoch().sign_in_owed);

        client.logout_user().await.unwrap();

        assert!(!client.driver.session().epoch().sign_in_owed);
        assert!(!client.driver.session().epoch().bound);
        client.keepalive().await.unwrap();
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_two_overlapping_logins_on_an_unbound_client_when_both_run_should_keep_the_second_signed_in()
     {
        let cluster = FakeCluster::new(1);
        cluster
            .reject_rebind_on_connection
            .store(true, std::sync::atomic::Ordering::Release);
        let client = manual_client(&cluster);
        client.connect().await.unwrap();
        cluster
            .held_registers
            .lock()
            .unwrap()
            .insert("alice".to_owned());

        let (first, second) = tokio::join!(client.login_user("alice", "password"), async {
            eventually("first Register reaches the server", || {
                cluster.count(LOGIN_REGISTER_CODE) == 1
            })
            .await;
            let (second, ()) = tokio::join!(client.login_user("bob", "password"), async {
                // Yield so bob starts its explicit sign-in while alice's Register is held.
                tokio::task::yield_now().await;
                tokio::task::yield_now().await;
                cluster.held_registers.lock().unwrap().clear();
            });
            second
        });

        assert!(first.is_err());
        assert!(second.is_ok(), "second login failed: {second:?}");
        assert_eq!(client.get_state().await, ClientState::Authenticated);
        assert!(
            matches!(client.driver.session().sign_in_credentials(), Some(Credentials::UsernamePassword(username, _)) if username == "bob")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_roster_deadline_when_explicit_policy_finishes_should_preserve_best_effort_success()
     {
        let cluster = FakeCluster::new(1);
        cluster.hold(GET_CLUSTER_METADATA_CODE);
        let client = manual_client(&cluster);
        with_binary_deadline(
            Instant::now() + SIGN_IN_DEADLINE,
            client.login_user("other", "password"),
        )
        .await
        .unwrap();
        assert!(client.driver.session().epoch().bound);
        assert_eq!(client.get_state().await, ClientState::Authenticated);
        assert!(
            matches!(client.driver.session().sign_in_credentials(), Some(Credentials::UsernamePassword(username, _)) if username == "other")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_roster_error_when_explicit_policy_finishes_should_preserve_best_effort_success()
     {
        let cluster = FakeCluster::new(1);
        cluster.script(
            &endpoint(0),
            GET_CLUSTER_METADATA_CODE,
            [Answer::Refuse(IggyError::Unauthorized)],
        );
        let client = manual_client(&cluster);
        client.login_user("other", "password").await.unwrap();
        assert!(client.driver.session().epoch().bound);
        assert_eq!(client.get_state().await, ClientState::Authenticated);
        assert!(
            matches!(client.driver.session().sign_in_credentials(), Some(Credentials::UsernamePassword(username, _)) if username == "other")
        );
    }

    async fn given_logout_or_refusal_when_explicit_policy_has_no_sign_in_owed_should_fail_raw_calls_at_once(
        refused: bool,
    ) {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        if refused {
            *cluster.reject_credentials.lock().unwrap() = true;
            assert_eq!(client.connect().await, Err(IggyError::InvalidCredentials));
        } else {
            client.connect().await.unwrap();
            client.logout_user().await.unwrap();
        }
        let started = Instant::now();
        assert_eq!(
            client
                .send_raw_with_response(GET_STREAMS_CODE, Bytes::new())
                .await,
            Err(IggyError::Unauthenticated)
        );
        assert_eq!(Instant::now(), started);
        assert_eq!(cluster.count(GET_STREAMS_CODE), 0);
        *cluster.reject_credentials.lock().unwrap() = false;
        client.disconnect().await.unwrap();
        client.connect().await.unwrap();
        assert_eq!(
            cluster.count(LOGIN_REGISTER_CODE),
            if refused { 1 } else { 2 }
        );
        assert_eq!(client.driver.session().epoch().bound, !refused);
        if refused {
            assert_eq!(client.get_state().await, ClientState::Connected);
            client.login_user(NEW_USERNAME, NEW_PASSWORD).await.unwrap();
            assert!(client.driver.session().epoch().bound);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_logout_or_refusal_when_explicit_policy_has_no_sign_in_owed_should_fail_raw_calls_at_once_logout()
     {
        given_logout_or_refusal_when_explicit_policy_has_no_sign_in_owed_should_fail_raw_calls_at_once(false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_logout_or_refusal_when_explicit_policy_has_no_sign_in_owed_should_fail_raw_calls_at_once_refusal()
     {
        given_logout_or_refusal_when_explicit_policy_has_no_sign_in_owed_should_fail_raw_calls_at_once(true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_sent_progress_poll_when_signing_in_should_keep_its_lineage_uncertain() {
        for (commit, strategy) in [
            (CommitPolicy::OnRead, PollingStrategy::offset(0)),
            (CommitPolicy::Manual, PollingStrategy::next()),
        ] {
            for answer in [
                Answer::Body(
                    PollMessagesResponseHeader {
                        partition_id: 0,
                        current_offset: 0,
                        messages_count: 0,
                        context: PartitionContext::default(),
                    }
                    .to_bytes()
                    .to_vec(),
                ),
                Answer::Refuse(IggyError::TransientNotCommitted),
            ] {
                let cluster = FakeCluster::new(1);
                let client = Arc::new(signed_in_client(&cluster).await);
                *cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
                    incarnation: 7,
                    configuration_epoch: 0,
                    metadata_op: 11,
                    view: 0,
                    partitions_count: 1,
                    primary_replica: 0,
                });
                cluster.script(&endpoint(0), POLL_MESSAGES_DEFERRED_CODE, [answer]);
                cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
                let pending = tokio::spawn({
                    let client = Arc::clone(&client);
                    async move {
                        let id = Identifier::numeric(1).unwrap();
                        let options = PollOptions {
                            count: 1,
                            commit,
                            ..PollOptions::default()
                        };
                        client
                            .poll_messages(
                                &id,
                                &id,
                                0,
                                &Consumer::new(id.clone()),
                                &strategy,
                                options,
                            )
                            .await
                    }
                });
                eventually("the progress poll arrives", || {
                    cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1
                })
                .await;
                client.login_user(USERNAME, PASSWORD).await.unwrap();
                cluster.release(POLL_MESSAGES_DEFERRED_CODE);

                let error = pending.await.unwrap().unwrap_err();
                if commit == CommitPolicy::OnRead {
                    let operation = cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0]
                        .header
                        .request;
                    assert_eq!(error, IggyError::FetchProgressUncertain(operation));
                } else {
                    assert_eq!(error, IggyError::TransientNotCommitted);
                }
                assert_eq!(cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_partition_lookup_when_signing_in_should_end_the_send_lineage() {
        for partitioning in [
            Partitioning::balanced(),
            Partitioning::messages_key_str("key").unwrap(),
        ] {
            let cluster = FakeCluster::new(1);
            let client = Arc::new(signed_in_client(&cluster).await);
            *cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
                incarnation: 7,
                configuration_epoch: 0,
                metadata_op: 11,
                view: 0,
                partitions_count: 1,
                primary_replica: 0,
            });
            cluster.script(&endpoint(0), GET_TOPIC_CODE, [Answer::Body(topic_body(1))]);
            cluster.hold(GET_TOPIC_CODE);
            let pending = tokio::spawn({
                let client = Arc::clone(&client);
                async move {
                    let id = Identifier::numeric(1).unwrap();
                    let mut messages = vec![
                        IggyMessage::builder()
                            .payload("old".into())
                            .build()
                            .unwrap(),
                    ];
                    client
                        .send_messages(&id, &id, &partitioning, &mut messages)
                        .await
                }
            });
            eventually("the partition lookup arrives", || {
                cluster.count(GET_TOPIC_CODE) == 1
            })
            .await;
            client.login_user(USERNAME, PASSWORD).await.unwrap();
            cluster.release(GET_TOPIC_CODE);

            assert_eq!(
                pending.await.unwrap().unwrap_err(),
                IggyError::Unauthenticated
            );
            assert_eq!(cluster.count(SEND_MESSAGES_CODE), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_no_connection_when_explicitly_signing_in_should_bootstrap_before_register() {
        for token in [false, true] {
            let cluster = FakeCluster::new(1);
            let client = manual_client(&cluster);
            let identity = if token {
                client.login_with_personal_access_token("test-token").await
            } else {
                client.login_user("iggy", "iggy").await
            };
            assert!(identity.is_ok(), "token={token}: {identity:?}");
            assert_eq!(client.get_state().await, ClientState::Authenticated);
            assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
            client.disconnect().await.unwrap();
            assert_eq!(client.ping().await.unwrap_err(), IggyError::NotConnected);
            assert_eq!(cluster.count(PING_CODE), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_invalid_token_when_relogging_should_preserve_the_live_session() {
        let cluster = FakeCluster::new(1);
        let client = manual_client(&cluster);
        client.login_user("iggy", "iggy").await.unwrap();
        let identity = client.driver.session().identity();

        assert_eq!(
            client
                .login_with_personal_access_token("")
                .await
                .unwrap_err(),
            IggyError::InvalidFormat
        );
        assert_eq!(client.driver.session().identity(), identity);
        assert_eq!(client.get_state().await, ClientState::Authenticated);
        assert_eq!(cluster.count(LOGOUT_USER_CODE), 0);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_invalid_username_or_password_when_relogging_should_preserve_the_live_session()
    {
        for (username, password, invalid) in [
            ("", PASSWORD, IggyError::InvalidUsername),
            (USERNAME, "", IggyError::InvalidPassword),
        ] {
            let cluster = FakeCluster::new(1);
            let client = signed_in_client(&cluster).await;
            let identity = client.driver.session().identity();

            assert_eq!(
                client.login_user(username, password).await.unwrap_err(),
                invalid
            );
            assert_eq!(client.driver.session().identity(), identity);
            assert_eq!(client.get_state().await, ClientState::Authenticated);
            assert_eq!(cluster.count(LOGOUT_USER_CODE), 0);
            assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_seed_endpoints_when_the_first_leaves_an_explicit_sign_in_unanswered_should_sign_in_on_the_next()
     {
        for connect_first in [false, true] {
            let cluster = FakeCluster::new(2);
            cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
            let client = TcpClient::from_links(ReplicaLinks::new(
                cluster.dialer(),
                format!("{},{}", endpoint(0), endpoint(1)),
                policy(),
                Arc::new(SessionOwner::new(AutoLogin::Disabled)),
            ));
            if connect_first {
                client.connect().await.unwrap();
            }
            let started = Instant::now();

            client.login_user(USERNAME, PASSWORD).await.unwrap();

            assert!(
                started.elapsed() < OPERATION_TIMEOUT,
                "connect_first={connect_first}: {:?}",
                started.elapsed()
            );
            assert_eq!(client.get_state().await, ClientState::Authenticated);
            assert_eq!(
                cluster.codes(&endpoint(1)).first(),
                Some(&LOGIN_REGISTER_CODE),
                "connect_first={connect_first}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_automatic_sign_in_when_explicitly_signing_in_should_use_explicit_credentials() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        client.login_user("other", "password").await.unwrap();
        let requests = cluster.received(LOGIN_REGISTER_CODE);
        assert_eq!(requests.len(), 2);
        let automatic = LoginRegisterRequest::decode_from(&requests[0].body).unwrap();
        let explicit = LoginRegisterRequest::decode_from(&requests[1].body).unwrap();
        assert_eq!(automatic.username.as_str(), "iggy");
        assert_eq!(explicit.username.as_str(), "other");
        assert_eq!(cluster.count(LOGOUT_USER_CODE), 1);
        assert_eq!(client.get_state().await, ClientState::Authenticated);
    }

    #[tokio::test(start_paused = true)]
    async fn given_configured_credentials_when_explicitly_signing_in_should_skip_auto_login() {
        for configured_token in [false, true] {
            for explicit_token in [false, true] {
                let cluster = FakeCluster::new(1);
                let credentials = if configured_token {
                    Credentials::PersonalAccessToken(SecretString::from("wrong-token"))
                } else {
                    Credentials::UsernamePassword(
                        "configured".to_owned(),
                        SecretString::from("wrong"),
                    )
                };
                let session = Arc::new(SessionOwner::new(AutoLogin::Enabled(credentials)));
                let client = TcpClient::from_links(ReplicaLinks::new(
                    cluster.dialer(),
                    endpoint(0),
                    policy(),
                    session,
                ));
                let identity = if explicit_token {
                    client.login_with_personal_access_token("valid-token").await
                } else {
                    client.login_user("explicit", "password").await
                };
                assert!(
                    identity.is_ok(),
                    "configured_token={configured_token}, explicit_token={explicit_token}: {identity:?}"
                );
                let requests = cluster.received(LOGIN_REGISTER_CODE);
                assert_eq!(
                    requests.len(),
                    1,
                    "only explicit credentials reach the server"
                );
                if explicit_token {
                    let request =
                        LoginRegisterWithPatRequest::decode_from(&requests[0].body).unwrap();
                    assert_eq!(request.token.expose_secret(), "valid-token");
                } else {
                    let request = LoginRegisterRequest::decode_from(&requests[0].body).unwrap();
                    assert_eq!(request.username.as_str(), "explicit");
                }
                assert_eq!(cluster.count(LOGOUT_USER_CODE), 0);
                assert_eq!(client.get_state().await, ClientState::Authenticated);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_invalid_auto_login_when_explicitly_signing_in_should_ignore_its_failure() {
        for token in [false, true] {
            let cluster = FakeCluster::new(1);
            let credentials = if token {
                Credentials::PersonalAccessToken(SecretString::from(""))
            } else {
                Credentials::UsernamePassword("iggy".to_owned(), SecretString::from(""))
            };
            let client = || {
                TcpClient::from_links(ReplicaLinks::new(
                    cluster.dialer(),
                    endpoint(0),
                    policy(),
                    Arc::new(SessionOwner::new(AutoLogin::Enabled(credentials.clone()))),
                ))
            };
            let automatic = client();
            let error = automatic.connect().await.unwrap_err();
            assert_eq!(
                error,
                if token {
                    IggyError::InvalidFormat
                } else {
                    IggyError::InvalidPassword
                }
            );
            automatic.disconnect().await.unwrap();
            assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 0);

            let explicit = client();
            if token {
                explicit
                    .login_with_personal_access_token("valid-token")
                    .await
                    .unwrap();
            } else {
                explicit.login_user("iggy", "iggy").await.unwrap();
            }
            assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
            assert_eq!(explicit.get_state().await, ClientState::Authenticated);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_concurrent_connect_when_signing_in_should_use_explicit_credentials() {
        for rejection in [
            None,
            Some(EvictionReason::InvalidCredentials),
            Some(EvictionReason::InvalidToken),
        ] {
            let cluster = FakeCluster::new(1);
            if let Some(reason) = rejection {
                cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Evict(reason)]);
            }
            cluster.hold(LOGIN_REGISTER_CODE);
            let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
            let (automatic, explicit) = tokio::join!(client.connect(), async {
                eventually("automatic Register reaches the server", || {
                    cluster.count(LOGIN_REGISTER_CODE) == 1
                })
                .await;
                cluster.release(LOGIN_REGISTER_CODE);
                client.login_user("other", "password").await
            });
            assert!(automatic.is_err());
            assert!(explicit.is_ok(), "rejection={rejection:?}: {explicit:?}");
            let requests = cluster.received(LOGIN_REGISTER_CODE);
            assert_eq!(requests.len(), 2);
            let request = LoginRegisterRequest::decode_from(&requests[1].body).unwrap();
            assert_eq!(request.username.as_str(), "other");
            assert_eq!(cluster.count(LOGOUT_USER_CODE), 0);
            assert_eq!(client.get_state().await, ClientState::Authenticated);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_lost_link_with_a_bound_session_when_signing_in_should_release_old_identity() {
        for expired in [false, true] {
            let cluster = FakeCluster::new(1);
            let client = manual_client(&cluster);
            client.login_user("iggy", "iggy").await.unwrap();
            // A transport loss preserves the session; public Disconnect resets it.
            let binds = cluster.count(BIND_SESSION_CODE);
            client.driver.links().disconnect();
            if expired {
                *cluster.session.lock().unwrap() = None;
            }
            client.login_user("other", "password").await.unwrap();
            assert_eq!(client.get_state().await, ClientState::Authenticated);
            let requests = cluster.received(LOGIN_REGISTER_CODE);
            assert_eq!(requests.len(), 2);
            let request = LoginRegisterRequest::decode_from(&requests[1].body).unwrap();
            assert_eq!(request.username.as_str(), "other");
            assert_eq!(cluster.count(BIND_SESSION_CODE), binds + 1);
            assert_eq!(cluster.count(LOGOUT_USER_CODE), usize::from(!expired));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_stop_during_connect_when_explicit_login_waits_should_not_redial() {
        for shutdown in [false, true] {
            let cluster = FakeCluster::new(1);
            cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
            let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
            let (automatic, explicit, ()) = tokio::join!(
                client.connect(),
                async {
                    eventually("automatic Register reaches the server", || {
                        cluster.count(LOGIN_REGISTER_CODE) == 1
                    })
                    .await;
                    client.login_user("other", "password").await
                },
                async {
                    eventually("explicit attempt owns the caller lineage", || {
                        client.driver.session().epoch().lineage > 0
                    })
                    .await;
                    if shutdown {
                        client.shutdown().await.unwrap();
                    } else {
                        client.disconnect().await.unwrap();
                    }
                }
            );
            assert!(automatic.is_err());
            assert!(explicit.is_err());
            assert_eq!(
                client.get_state().await,
                if shutdown {
                    ClientState::Shutdown
                } else {
                    ClientState::Disconnected
                }
            );
            assert!(!client.driver.session().epoch().bound);
            assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
            assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_rejected_credentials_when_signing_in_again_should_reconnect_without_retaining() {
        for (replicas, previously_authenticated) in [(1, false), (2, true), (1, true)] {
            let cluster = FakeCluster::new(replicas);
            let client = manual_client(&cluster);
            client.connect().await.unwrap();
            if previously_authenticated {
                client.login_user("iggy", "iggy").await.unwrap();
                eventually("all replica links are ready", || {
                    client.driver.links().ready_replicas().len() == usize::from(replicas)
                })
                .await;
            }
            let previous_identity = client.driver.session().identity();
            cluster.script(
                &endpoint(0),
                LOGIN_REGISTER_CODE,
                [Answer::Evict(EvictionReason::InvalidCredentials)],
            );
            assert_eq!(
                client.login_user("iggy", "wrong").await.unwrap_err(),
                IggyError::InvalidCredentials
            );
            assert!(!client.driver.session().epoch().bound);
            assert!(client.driver.session().sign_in_credentials().is_none());
            client.login_user("other", "password").await.unwrap();
            assert_eq!(client.get_state().await, ClientState::Authenticated);
            assert_ne!(client.driver.session().identity(), previous_identity);
            let requests = cluster.received(LOGIN_REGISTER_CODE);
            assert_eq!(requests.len(), 2 + usize::from(previously_authenticated));
            let request =
                LoginRegisterRequest::decode_from(&requests.last().unwrap().body).unwrap();
            assert_eq!(request.username.as_str(), "other");
            assert_eq!(
                cluster.count(LOGOUT_USER_CODE),
                usize::from(previously_authenticated)
            );
            assert_eq!(cluster.dials_to(&endpoint(0)).len(), 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_silent_endpoint_when_login_deadline_passes_should_never_send_register() {
        let cluster = FakeCluster::new(1);
        cluster.silent.lock().unwrap().insert(endpoint(0));
        let client = manual_client(&cluster);
        let deadline = Instant::now() + Duration::from_millis(10);
        let result = with_binary_deadline(deadline, client.login_user("iggy", "iggy")).await;
        assert_eq!(result.unwrap_err(), IggyError::TransientNotAccepted);
        assert_eq!(Instant::now(), deadline);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 0);
        assert!(!client.driver.session().epoch().bound);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_unanswered_register_when_login_deadline_passes_should_return_58() {
        let cluster = FakeCluster::new(1);
        cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
        let client = manual_client(&cluster);
        let deadline = Instant::now() + Duration::from_millis(10);
        let result = with_binary_deadline(deadline, client.login_user("iggy", "iggy")).await;
        assert_eq!(result.unwrap_err(), IggyError::TransientNotAccepted);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert!(!client.driver.session().epoch().bound);
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_unanswered_register_when_connect_signs_in_should_return_58() {
        let cluster = FakeCluster::new(1);
        cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        let started = Instant::now();

        assert_eq!(client.connect().await, Err(IggyError::TransientNotAccepted));

        assert_eq!(Instant::now(), started + OPERATION_TIMEOUT);
        assert_eq!(client.get_state().await, ClientState::Disconnected);
    }

    #[tokio::test(start_paused = true)]
    async fn given_stop_during_explicit_login_when_reply_is_pending_should_not_restore_session() {
        for shutdown in [false, true] {
            let cluster = FakeCluster::new(1);
            cluster.script(&endpoint(0), LOGIN_REGISTER_CODE, [Answer::Silence]);
            let client = manual_client(&cluster);
            let (result, ()) = tokio::join!(client.login_user("iggy", "iggy"), async {
                eventually("register reaches the server", || {
                    cluster.count(LOGIN_REGISTER_CODE) == 1
                })
                .await;
                if shutdown {
                    client.shutdown().await.unwrap();
                } else {
                    client.disconnect().await.unwrap();
                }
            });
            assert!(result.is_err());
            assert_eq!(
                client.get_state().await,
                if shutdown {
                    ClientState::Shutdown
                } else {
                    ClientState::Disconnected
                }
            );
            assert!(!client.driver.session().epoch().bound);
            assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_committed_password_change_when_signing_in_again_should_send_the_new_password()
    {
        for (raw, resolved) in [(false, false), (true, false), (false, true), (true, true)] {
            let cluster = FakeCluster::new(1);
            let client = signed_in_client(&cluster).await;
            if resolved {
                end_uncertain(&cluster, CHANGE_PASSWORD_CODE, Answer::Commit(COMMIT));
            }

            let changed = if raw {
                let request = ChangePasswordRequest {
                    user_id: WireIdentifier::named(USERNAME).unwrap(),
                    current_password: PASSWORD.to_owned(),
                    new_password: NEW_PASSWORD.to_owned(),
                };
                client
                    .send_raw_with_response(CHANGE_PASSWORD_CODE, request.to_bytes())
                    .await
                    .map(drop)
            } else {
                let user = Identifier::named(USERNAME).unwrap();
                client.change_password(&user, PASSWORD, NEW_PASSWORD).await
            };
            proved(&client, changed).await.unwrap();
            let sign_in = sign_in_again(&cluster).await;

            let case = format!("raw={raw}, resolved={resolved}");
            let attempts = if resolved { 3 } else { 1 };
            assert_eq!(cluster.count(CHANGE_PASSWORD_CODE), attempts, "{case}");
            assert_eq!(sign_in.password.expose_secret(), NEW_PASSWORD, "{case}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_generic_user_rename_when_reconnecting_should_use_updated_username() {
        for resolved in [false, true] {
            let cluster = FakeCluster::new(1);
            let client = signed_in_client(&cluster).await;
            if resolved {
                end_uncertain(&cluster, UPDATE_RESOURCE_CODE, Answer::Commit(COMMIT));
            }

            let renamed = client
                .update_user(
                    &Identifier::named(USERNAME).unwrap(),
                    &UserUpdateOptions {
                        username: Some(NEW_USERNAME.to_owned()),
                        ..UserUpdateOptions::default()
                    },
                )
                .await;
            proved(&client, renamed).await.unwrap();
            let sign_in = sign_in_again(&cluster).await;

            let case = format!("resolved={resolved}");
            let attempts = if resolved { 3 } else { 1 };
            assert_eq!(cluster.count(UPDATE_RESOURCE_CODE), attempts, "{case}");
            assert_eq!(sign_in.username.as_str(), NEW_USERNAME, "{case}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_rejected_rename_or_topic_rename_when_reconnecting_should_keep_the_username() {
        let cluster = FakeCluster::new(1);
        let client = signed_in_client(&cluster).await;
        cluster.script(
            &endpoint(0),
            UPDATE_RESOURCE_CODE,
            [Answer::CommitRejected(COMMIT, IggyError::UserAlreadyExists)],
        );
        let rejected = client
            .update_user(
                &Identifier::named(USERNAME).unwrap(),
                &UserUpdateOptions {
                    username: Some(NEW_USERNAME.to_owned()),
                    ..UserUpdateOptions::default()
                },
            )
            .await;
        assert_eq!(
            proved(&client, rejected).await,
            Err(IggyError::UserAlreadyExists)
        );
        client
            .update_topic(
                &Identifier::numeric(1).unwrap(),
                &Identifier::numeric(1).unwrap(),
                &TopicUpdateOptions {
                    name: Some(NEW_USERNAME.to_owned()),
                    ..TopicUpdateOptions::default()
                },
            )
            .await
            .unwrap();

        let sign_in = sign_in_again(&cluster).await;

        assert_eq!(sign_in.username.as_str(), USERNAME);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_committed_rejection_of_a_password_change_when_signing_in_again_should_send_the_old_password()
     {
        for resolved in [false, true] {
            let cluster = FakeCluster::new(1);
            let client = signed_in_client(&cluster).await;
            let rejected = Answer::CommitRejected(COMMIT, IggyError::InvalidCredentials);
            if resolved {
                end_uncertain(&cluster, CHANGE_PASSWORD_CODE, rejected);
            } else {
                cluster.script(&endpoint(0), CHANGE_PASSWORD_CODE, [rejected]);
            }

            let changed = client
                .change_password(
                    &Identifier::named(USERNAME).unwrap(),
                    WRONG_PASSWORD,
                    NEW_PASSWORD,
                )
                .await;

            assert_eq!(
                proved(&client, changed).await,
                Err(IggyError::InvalidCredentials),
                "resolved={resolved}"
            );
            let sign_in = sign_in_again(&cluster).await;
            assert_eq!(
                sign_in.password.expose_secret(),
                PASSWORD,
                "resolved={resolved}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_explicit_disconnect_when_keepalive_ticks_should_not_reconnect() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();

        client.disconnect().await.unwrap();

        assert!(!client.keepalive().await.unwrap());
        assert_eq!(client.get_state().await, ClientState::Disconnected);
        assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_logout_when_keepalive_ticks_should_not_sign_in_again() {
        let cluster = FakeCluster::new(1);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        client.logout_user().await.unwrap();

        // Every link stops, as after an outage longer than the retry budget.
        client.driver.links().disconnect();

        assert!(!client.keepalive().await.unwrap());
        assert_eq!(client.get_state().await, ClientState::Disconnected);
        assert!(!client.driver.session().epoch().bound);
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_logout_in_flight_when_another_link_reconnects_should_leave_no_server_session()
    {
        let cluster = FakeCluster::new(3);
        let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
        client.connect().await.unwrap();
        eventually("all three replicas are ready", || {
            client.driver.links().ready_replicas().len() == 3
        })
        .await;
        cluster.hold(LOGOUT_USER_CODE);
        cluster
            .held_registers
            .lock()
            .unwrap()
            .insert(USERNAME.to_owned());

        let (logged_out, ()) = tokio::join!(client.logout_user(), async {
            eventually("logout reaches the server", || {
                cluster.count(LOGOUT_USER_CODE) == 1
            })
            .await;
            // Server committed the logout and ended the session while another link drops.
            *cluster.session.lock().unwrap() = None;
            cluster.drop_connections(&endpoint(1));
            // Give the dropped slot time to redial and hit Unauthenticated on BindSession.
            sleep(Duration::from_secs(5)).await;
            cluster.release(LOGOUT_USER_CODE);
        });

        assert_eq!(logged_out, Ok(()));
        cluster.held_registers.lock().unwrap().clear();
        sleep(Duration::from_secs(5)).await;
        let _: Option<bool> = client.keepalive().await.ok();
        assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
        assert!(cluster.session.lock().unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_rejected_explicit_sign_in_after_the_session_was_lost_when_keepalive_ticks_should_not_sign_in_again()
     {
        for owed in [true, false] {
            let cluster = FakeCluster::new(1);
            let limited = ReconnectPolicy::from(&TcpClientReconnectionConfig {
                max_retries: Some(1),
                ..TcpClientReconnectionConfig::default()
            });
            let client = TcpClient::from_links(links(&cluster, &endpoint(0), limited));
            client.connect().await.unwrap();
            *cluster.session.lock().unwrap() = None;
            if owed {
                // The slot finds the session gone and owes the sign-in, which
                // loses its link until the slot runs out of retries.
                cluster
                    .hang_up_on_register
                    .lock()
                    .unwrap()
                    .insert(endpoint(0));
                cluster.drop_connections(&endpoint(0));
                eventually("the slot stops", || {
                    client.driver.links().state() == ClientState::Disconnected
                })
                .await;
                cluster.hang_up_on_register.lock().unwrap().clear();
            } else {
                // The explicit sign-in is the first to find the session gone.
                client.driver.links().disconnect();
            }
            assert_eq!(client.driver.session().epoch().sign_in_owed, owed);
            *cluster.reject_credentials.lock().unwrap() = true;
            assert_eq!(
                client.login_user("other", "password").await.unwrap_err(),
                IggyError::InvalidCredentials
            );
            *cluster.reject_credentials.lock().unwrap() = false;
            let registers = cluster.count(LOGIN_REGISTER_CODE);
            cluster.drop_connections(&endpoint(0));
            eventually("the client is disconnected", || {
                client.driver.links().state() == ClientState::Disconnected
            })
            .await;

            let pinged = client.keepalive().await.unwrap();
            sleep(TEST_BUDGET).await;

            let signed_in_as: Vec<String> = cluster.received(LOGIN_REGISTER_CODE)[registers..]
                .iter()
                .map(|request| {
                    let request = LoginRegisterRequest::decode_from(&request.body).unwrap();
                    request.username.as_str().to_owned()
                })
                .collect();
            assert!(
                signed_in_as.is_empty(),
                "owed={owed}: signed in again as {signed_in_as:?}"
            );
            assert!(!pinged, "owed={owed}");
            assert_eq!(
                client.get_state().await,
                ClientState::Disconnected,
                "owed={owed}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_late_automatic_sign_in_when_signing_in_as_another_user_should_keep_that_user()
    {
        for replicas in [1, 2] {
            let cluster = FakeCluster::new(replicas);
            let client = TcpClient::from_links(links(&cluster, &endpoint(0), policy()));
            client.connect().await.unwrap();
            eventually("every slot is ready", || {
                client.driver.links().ready_replicas().len() == usize::from(replicas)
            })
            .await;
            // The last slot finds the session gone and signs in again as the
            // last user. The server registers it, but the reply waits. With
            // two replicas, that slot is not on the link of the explicit
            // Register, so the explicit reply can come first.
            cluster
                .held_registers
                .lock()
                .unwrap()
                .insert("iggy".to_owned());
            *cluster.session.lock().unwrap() = None;
            cluster.drop_connections(&endpoint(replicas - 1));
            eventually("the slot signs in again", || {
                cluster.count(LOGIN_REGISTER_CODE) == 2
            })
            .await;
            assert!(
                client.driver.session().epoch().sign_in_owed,
                "replicas={replicas}"
            );
            let registers = cluster.count(LOGIN_REGISTER_CODE);

            let signed_in = client.login_user("other", "password").await;
            assert!(signed_in.is_ok(), "replicas={replicas}: {signed_in:?}");
            cluster.held_registers.lock().unwrap().clear();
            sleep(TEST_BUDGET).await;

            let requests = cluster.received(LOGIN_REGISTER_CODE);
            let signed_in_as: Vec<String> = requests[registers..]
                .iter()
                .map(|request| {
                    let request = LoginRegisterRequest::decode_from(&request.body).unwrap();
                    request.username.as_str().to_owned()
                })
                .collect();
            assert_eq!(signed_in_as, ["other"], "replicas={replicas}");
            let (owed, explicit) = (&requests[registers - 1], &requests[registers]);
            assert_ne!(
                explicit.header.client, owed.header.client,
                "replicas={replicas}"
            );
            assert_eq!(
                client.get_state().await,
                ClientState::Authenticated,
                "replicas={replicas}"
            );
            let registered = cluster.session.lock().unwrap().unwrap();
            assert_eq!(
                client
                    .driver
                    .session()
                    .identity()
                    .map(|identity| identity.session),
                Ok(registered),
                "replicas={replicas}"
            );
        }
    }

    #[test]
    fn should_fail_with_a_zero_heartbeat_interval() {
        let value = "iggy+tcp://user:secret@127.0.0.1:1234?heartbeat_interval=none";

        let error = TcpClient::from_connection_string(value).err();

        assert!(matches!(error, Some(IggyError::InvalidConnectionString)));
    }

    #[test]
    fn should_succeed_with_a_zero_reestablish_after() {
        let value = "iggy+tcp://user:secret@127.0.0.1:1234?reestablish_after=0";

        let client = TcpClient::from_connection_string(value).unwrap();

        assert!(client.config.reconnection.reestablish_after.is_zero());
    }

    #[test]
    fn should_fail_with_a_zero_reconnection_interval() {
        let value = "iggy+tcp://user:secret@127.0.0.1:1234?reconnection_interval=0";

        let error = TcpClient::from_connection_string(value).err();

        assert!(matches!(error, Some(IggyError::InvalidConnectionString)));
    }

    #[test]
    fn should_fail_with_empty_connection_string() {
        let value = "";
        let tcp_client = TcpClient::from_connection_string(value);
        assert!(tcp_client.is_err());
    }

    #[test]
    fn should_fail_without_username() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_err());
    }

    #[test]
    fn should_fail_without_password() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_err());
    }

    #[test]
    fn should_fail_without_server_address() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_err());
    }

    #[test]
    fn should_fail_without_port() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_err());
    }

    #[test]
    fn should_fail_with_invalid_prefix() {
        let connection_string_prefix = "invalid+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_err());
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
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_err());
    }

    #[test]
    fn should_succeed_with_default_prefix() {
        let default_connection_string_prefix = "iggy://";
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{default_connection_string_prefix}{username}:{password}@{server_address}:{port}"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_ok());
    }

    #[test]
    fn should_fail_with_invalid_options() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}?invalid_option=invalid"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_err());
    }

    #[test]
    fn should_succeed_without_options() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_ok());

        let tcp_client_config = tcp_client.unwrap().config;
        assert_eq!(
            tcp_client_config.server_address,
            format!("{server_address}:{port}")
        );
        let AutoLogin::Enabled(Credentials::UsernamePassword(u, p)) = &tcp_client_config.auto_login
        else {
            panic!(
                "expected UsernamePassword auto_login, got {:?}",
                tcp_client_config.auto_login
            );
        };
        assert_eq!(u, &username.to_string());
        assert_eq!(p.expose_secret(), password);

        assert!(!tcp_client_config.tls_enabled);
        assert_eq!(tcp_client_config.tls_domain, String::new());
        assert!(tcp_client_config.tls_ca_file.is_none());
        assert_eq!(
            tcp_client_config.heartbeat_interval,
            NonZeroIggyDuration::from_str("5s").unwrap()
        );

        assert!(tcp_client_config.reconnection.enabled);
        assert!(tcp_client_config.reconnection.max_retries.is_none());
        assert_eq!(
            tcp_client_config.reconnection.interval,
            NonZeroIggyDuration::from_str("1s").unwrap()
        );
        assert_eq!(
            tcp_client_config.reconnection.reestablish_after,
            IggyDuration::from_str("5s").unwrap()
        );
    }

    #[test]
    fn should_succeed_with_options() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let heartbeat_interval = "10s";
        let reconnection_retries = "10";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}?heartbeat_interval={heartbeat_interval}&reconnection_max_retries={reconnection_retries}"
        );
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_ok());

        let tcp_client_config = tcp_client.unwrap().config;
        assert_eq!(
            tcp_client_config.server_address,
            format!("{server_address}:{port}")
        );
        let AutoLogin::Enabled(Credentials::UsernamePassword(u, p)) = &tcp_client_config.auto_login
        else {
            panic!(
                "expected UsernamePassword auto_login, got {:?}",
                tcp_client_config.auto_login
            );
        };
        assert_eq!(u, &username.to_string());
        assert_eq!(p.expose_secret(), password);

        assert!(!tcp_client_config.tls_enabled);
        assert_eq!(tcp_client_config.tls_domain, String::new());
        assert!(tcp_client_config.tls_ca_file.is_none());
        assert_eq!(
            tcp_client_config.heartbeat_interval,
            NonZeroIggyDuration::from_str(heartbeat_interval).unwrap()
        );

        assert!(tcp_client_config.reconnection.enabled);
        assert_eq!(
            tcp_client_config.reconnection.max_retries.unwrap(),
            reconnection_retries.parse::<u32>().unwrap()
        );
        assert_eq!(
            tcp_client_config.reconnection.interval,
            NonZeroIggyDuration::from_str("1s").unwrap()
        );
        assert_eq!(
            tcp_client_config.reconnection.reestablish_after,
            IggyDuration::from_str("5s").unwrap()
        );
    }

    #[test]
    fn should_succeed_with_pat() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let pat = "iggypat-1234567890abcdef";
        let value = format!("{connection_string_prefix}{protocol}://{pat}@{server_address}:{port}");
        let tcp_client = TcpClient::from_connection_string(&value);
        assert!(tcp_client.is_ok());

        let tcp_client_config = tcp_client.unwrap().config;
        assert_eq!(
            tcp_client_config.server_address,
            format!("{server_address}:{port}")
        );
        let AutoLogin::Enabled(Credentials::PersonalAccessToken(t)) = &tcp_client_config.auto_login
        else {
            panic!(
                "expected PersonalAccessToken auto_login, got {:?}",
                tcp_client_config.auto_login
            );
        };
        assert_eq!(t.expose_secret(), pat);

        assert!(!tcp_client_config.tls_enabled);
        assert_eq!(tcp_client_config.tls_domain, String::new());
        assert!(tcp_client_config.tls_ca_file.is_none());
        assert_eq!(
            tcp_client_config.heartbeat_interval,
            NonZeroIggyDuration::from_str("5s").unwrap()
        );

        assert!(tcp_client_config.reconnection.enabled);
        assert!(tcp_client_config.reconnection.max_retries.is_none());
        assert_eq!(
            tcp_client_config.reconnection.interval,
            NonZeroIggyDuration::from_str("1s").unwrap()
        );
        assert_eq!(
            tcp_client_config.reconnection.reestablish_after,
            IggyDuration::from_str("5s").unwrap()
        );
    }
}
