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

use crate::args::common::IggyBenchArgs;
use crate::args::transport::{BenchmarkTransportCommand, TcpArgs};
use crate::utils::ipc_link::{
    IPC_MOVE_TIMEOUT, ensure_client_uses_link, wait_until_client_uses_link,
};
use async_trait::async_trait;
use bench_report::actor_kind::ActorKind;
use iggy::http::http_client::HttpClient;
use iggy::prelude::{
    Client, ClientWrapper, HttpClientConfig, IdentityInfo, IggyClient, IggyError, QuicClientConfig,
    TcpClient, TcpClientConfig, TransportProtocol, UserClient, WebSocketClientConfig,
};
use iggy::quic::quic_client::QuicClient;
use iggy::websocket::websocket_client::WebSocketClient;
use std::sync::{Arc, OnceLock};
use tokio::time::Instant;
use tracing::error;

#[async_trait]
pub trait ClientFactory: Sync + Send {
    /// # Errors
    /// The transport client cannot be built or cannot connect.
    async fn create_client(&self) -> Result<ClientWrapper, IggyError>;
    fn transport(&self) -> TransportProtocol;
    fn server_addr(&self) -> String;
    fn username(&self) -> &str;
    fn password(&self) -> &str;

    /// Connects and logs in, the way an SDK user would.
    ///
    /// `IggyClient::connect` spawns the heartbeat task, which also refreshes
    /// consumer-group assignments. The returned client owns that task, so
    /// dropping it aborts both for the rest of the run.
    async fn create_authenticated_client(&self) -> Result<IggyClient, IggyError> {
        let client = IggyClient::create(self.create_client().await?, None, None);
        client.connect().await?;
        let _: IdentityInfo = client.login_user(self.username(), self.password()).await?;
        Ok(client)
    }

    /// The client that reads the server stats and logs after the run, while the run writes its
    /// files.
    async fn create_admin_client(&self) -> Result<IggyClient, IggyError> {
        self.create_authenticated_client().await
    }

    /// Returns once every connection of `client` uses the shared memory link, when the run
    /// asked for the link. Only TCP has it. `actor` and `actor_id` name the client in the log.
    async fn wait_until_uses_ipc(
        &self,
        _client: &IggyClient,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> Result<(), IggyError> {
        Ok(())
    }

    /// Fails when a connection of `client` left the shared memory link, when the run asked for
    /// the link. Only TCP has it. `actor` and `actor_id` name the client in the log.
    async fn ensure_uses_ipc(
        &self,
        _client: &IggyClient,
        _actor: ActorKind,
        _actor_id: u32,
    ) -> Result<(), IggyError> {
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct HttpClientFactory {
    pub server_addr: String,
    pub username: String,
    pub password: String,
}

#[async_trait]
impl ClientFactory for HttpClientFactory {
    async fn create_client(&self) -> Result<ClientWrapper, IggyError> {
        let config = HttpClientConfig {
            api_url: format!("http://{}", self.server_addr.clone()),
            ..HttpClientConfig::default()
        };
        let client = HttpClient::create(Arc::new(config))?;
        Ok(ClientWrapper::Http(client))
    }

    fn transport(&self) -> TransportProtocol {
        TransportProtocol::Http
    }

    fn server_addr(&self) -> String {
        self.server_addr.clone()
    }

    fn username(&self) -> &str {
        &self.username
    }

    fn password(&self) -> &str {
        &self.password
    }
}

#[derive(Debug, Clone, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool mirrors one switch of the TCP arguments"
)]
pub struct TcpClientFactory {
    pub server_addr: String,
    pub nodelay: bool,
    pub tls_enabled: bool,
    pub tls_domain: String,
    pub tls_ca_file: Option<String>,
    pub tls_validate_certificate: bool,
    pub ipc: bool,
    pub ipc_name: String,
    pub username: String,
    pub password: String,
    /// The end of the wait for the shared memory link, one for every client of the run. The
    /// first client that waits sets it, and the clients sign in at about the same time.
    ipc_deadline: OnceLock<Instant>,
}

impl TcpClientFactory {
    fn new(args: &IggyBenchArgs, tcp_args: &TcpArgs) -> Self {
        Self {
            server_addr: args.server_address().to_owned(),
            nodelay: tcp_args.nodelay,
            tls_enabled: tcp_args.tls,
            tls_domain: tcp_args.tls_domain.clone(),
            tls_ca_file: tcp_args.tls_ca_file.clone(),
            tls_validate_certificate: tcp_args.tls_validate_certificate,
            ipc: tcp_args.ipc,
            ipc_name: tcp_args.ipc_name.clone(),
            username: args.username().to_owned(),
            password: args.password().to_owned(),
            ipc_deadline: OnceLock::new(),
        }
    }

    fn config(&self) -> TcpClientConfig {
        TcpClientConfig {
            server_address: self.server_addr.clone(),
            nodelay: self.nodelay,
            tls_enabled: self.tls_enabled,
            tls_domain: self.tls_domain.clone(),
            tls_ca_file: self.tls_ca_file.clone(),
            tls_validate_certificate: self.tls_validate_certificate,
            ipc: self.ipc,
            ipc_name: self.ipc_name.clone(),
            ..TcpClientConfig::default()
        }
    }
}

#[async_trait]
impl ClientFactory for TcpClientFactory {
    async fn create_client(&self) -> Result<ClientWrapper, IggyError> {
        let client = TcpClient::create(Arc::new(self.config())).inspect_err(|e| {
            error!(
                "Failed to create TcpClient, iggy-server has address {}, error: {:?}",
                self.server_addr, e
            );
        })?;
        Client::connect(&client).await.inspect_err(|e| {
            if self.tls_enabled {
                error!(
                    "Failed to connect to iggy-server at {} with TLS enabled, error: {:?}\n\
                    Hint: Make sure the server is started with TLS enabled and self-signed certificate:\n\
                    IGGY_TCP_TLS_ENABLED=true IGGY_TCP_TLS_SELF_SIGNED=true\n
                    or start iggy-bench with relevant tcp tls arguments: --tls --tls-domain <domain> --tls-ca-file <ca_file>\n",
                    self.server_addr, e
                );
            } else {
                error!(
                    "Failed to connect to iggy-server at {}, error: {:?}",
                    self.server_addr, e
                );
            }
        })?;
        Ok(ClientWrapper::Tcp(client))
    }

    async fn wait_until_uses_ipc(
        &self,
        client: &IggyClient,
        actor: ActorKind,
        actor_id: u32,
    ) -> Result<(), IggyError> {
        if !self.ipc {
            return Ok(());
        }
        let deadline = *self
            .ipc_deadline
            .get_or_init(|| Instant::now() + IPC_MOVE_TIMEOUT);
        wait_until_client_uses_link(client, deadline, actor, actor_id).await
    }

    async fn ensure_uses_ipc(
        &self,
        client: &IggyClient,
        actor: ActorKind,
        actor_id: u32,
    ) -> Result<(), IggyError> {
        if !self.ipc {
            return Ok(());
        }
        ensure_client_uses_link(client, actor, actor_id).await
    }

    fn transport(&self) -> TransportProtocol {
        TransportProtocol::Tcp
    }

    fn server_addr(&self) -> String {
        self.server_addr.clone()
    }

    fn username(&self) -> &str {
        &self.username
    }

    fn password(&self) -> &str {
        &self.password
    }
}

#[derive(Debug, Clone)]
pub struct QuicClientFactory {
    pub server_addr: String,
    pub username: String,
    pub password: String,
}

#[async_trait]
impl ClientFactory for QuicClientFactory {
    async fn create_client(&self) -> Result<ClientWrapper, IggyError> {
        let config = QuicClientConfig {
            server_address: self.server_addr.clone(),
            max_idle_timeout: 2_000_000,
            ..QuicClientConfig::default()
        };
        let client = QuicClient::create(Arc::new(config))?;
        Client::connect(&client).await?;
        Ok(ClientWrapper::Quic(client))
    }

    fn transport(&self) -> TransportProtocol {
        TransportProtocol::Quic
    }

    fn server_addr(&self) -> String {
        self.server_addr.clone()
    }

    fn username(&self) -> &str {
        &self.username
    }

    fn password(&self) -> &str {
        &self.password
    }
}

#[derive(Debug, Clone)]
pub struct WebSocketClientFactory {
    pub server_addr: String,
    pub username: String,
    pub password: String,
}

#[async_trait]
impl ClientFactory for WebSocketClientFactory {
    async fn create_client(&self) -> Result<ClientWrapper, IggyError> {
        let config = WebSocketClientConfig {
            server_address: self.server_addr.clone(),
            ..WebSocketClientConfig::default()
        };
        let client = WebSocketClient::create(Arc::new(config))?;
        Client::connect(&client).await?;
        Ok(ClientWrapper::WebSocket(client))
    }

    fn transport(&self) -> TransportProtocol {
        TransportProtocol::WebSocket
    }

    fn server_addr(&self) -> String {
        self.server_addr.clone()
    }

    fn username(&self) -> &str {
        &self.username
    }

    fn password(&self) -> &str {
        &self.password
    }
}

pub fn create_client_factory(args: &IggyBenchArgs) -> Arc<dyn ClientFactory> {
    let username = args.username().to_owned();
    let password = args.password().to_owned();

    match &args.transport() {
        TransportProtocol::Http => Arc::new(HttpClientFactory {
            server_addr: args.server_address().to_owned(),
            username,
            password,
        }),
        TransportProtocol::Tcp => {
            let transport_command = args.transport_command();
            if let BenchmarkTransportCommand::Tcp(tcp_args) = transport_command {
                Arc::new(TcpClientFactory::new(args, tcp_args))
            } else {
                unreachable!("Transport is TCP but transport command is not TcpArgs")
            }
        }
        TransportProtocol::Quic => Arc::new(QuicClientFactory {
            server_addr: args.server_address().to_owned(),
            username,
            password,
        }),
        TransportProtocol::WebSocket => Arc::new(WebSocketClientFactory {
            server_addr: args.server_address().to_owned(),
            username,
            password,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::TcpClientFactory;
    use crate::args::common::IggyBenchArgs;
    use crate::args::transport::BenchmarkTransportCommand;
    use clap::Parser;
    use clap::error::ErrorKind;
    use iggy_common::MAX_IPC_NAME_LEN;

    const IPC_NAME: &str = "bench-1";

    fn parse(tcp_flags: &[&str]) -> Result<IggyBenchArgs, clap::Error> {
        let arguments = ["iggy-bench", "pinned-producer", "tcp"]
            .into_iter()
            .chain(tcp_flags.iter().copied());
        IggyBenchArgs::try_parse_from(arguments)
    }

    fn tcp_factory(tcp_flags: &[&str]) -> TcpClientFactory {
        let args = parse(tcp_flags).unwrap();
        let BenchmarkTransportCommand::Tcp(tcp_args) = args.transport_command() else {
            panic!("the arguments name the tcp transport");
        };
        TcpClientFactory::new(&args, tcp_args)
    }

    #[test]
    fn given_ipc_flags_when_configuring_clients_should_ask_for_the_link() {
        let config = tcp_factory(&["--ipc", "--ipc-name", IPC_NAME]).config();

        assert!(config.ipc);
        assert_eq!(config.ipc_name, IPC_NAME);
    }

    #[test]
    fn given_default_tcp_flags_when_configuring_clients_should_keep_every_client_on_tcp() {
        let config = tcp_factory(&[]).config();

        assert!(!config.ipc);
        assert_eq!(config.ipc_name, "");
    }

    #[test]
    fn given_ipc_name_without_ipc_when_parsing_should_refuse_the_arguments() {
        let error = parse(&["--ipc-name", IPC_NAME]).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
    }

    #[test]
    fn given_an_ipc_name_that_no_server_can_have_when_parsing_should_refuse_it() {
        let rule = format!("at most {MAX_IPC_NAME_LEN} ASCII letters, digits, '-' or '_'");
        let too_long = "a".repeat(MAX_IPC_NAME_LEN + 1);
        for name in ["replica/1", too_long.as_str()] {
            let error = parse(&["--ipc", "--ipc-name", name]).unwrap_err();

            assert_eq!(error.kind(), ErrorKind::ValueValidation, "{name}");
            assert!(error.to_string().contains(&rule), "{error}");
        }

        let longest = "a".repeat(MAX_IPC_NAME_LEN);
        let config = tcp_factory(&["--ipc", "--ipc-name", &longest]).config();
        assert_eq!(config.ipc_name, longest);
    }
}
