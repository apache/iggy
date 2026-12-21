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

//! Opens a link to one endpoint over the transport of the client, and moves
//! a TCP link to a link over shared memory.

use super::mux::MuxLink;
use super::quic::QuicLink;
use super::{Link, tls_crypto_provider};
use crate::tcp::tcp_tls_verifier::NoServerVerification;
use iggy_common::{
    IggyError, QuicClientConfig, TcpClientConfig, TransportProtocol, WebSocketClientConfig,
};
use quinn::{ConnectError, Endpoint};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpStream, lookup_host};
use tokio::sync::OnceCell;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::{Connector, client_async_tls_with_config};
use tracing::error;

/// A replica that drops the SYN or never finishes a handshake fails its dial
/// after this long, so it cannot hold up the dials of other replicas.
pub const DIAL_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub enum Dialer {
    Tcp(Arc<TcpClientConfig>),
    /// Every QUIC link of one client shares `endpoints`.
    Quic {
        config: Arc<QuicClientConfig>,
        endpoints: Box<QuicEndpoints>,
        client_config: quinn::ClientConfig,
    },
    WebSocket(Arc<WebSocketClientConfig>),
    #[cfg(test)]
    Scripted(test_support::ScriptedDialer),
}

/// The local sockets that a client dials QUIC from, each bound by the first
/// dial that needs it.
#[derive(Debug, Default)]
pub struct QuicEndpoints {
    /// Bound to the configured client address, or to any IPv4 one by default.
    configured: OnceCell<Endpoint>,
    /// An IPv4 address reaches no IPv6 server, so a client with the default
    /// client address dials those servers from here.
    ipv6: OnceCell<Endpoint>,
}

/// The server behind the TCP link of a slot, and the session of that link.
#[cfg_attr(
    not(any(test, all(feature = "ipc", target_os = "linux"))),
    expect(dead_code, reason = "only the ipc feature on Linux reads it")
)]
#[derive(Debug, Clone, Copy)]
pub struct UpgradeTarget<'a> {
    /// The key of the shared memory link, as the server sent it on the TCP
    /// link.
    pub(crate) key: &'a str,
    /// Transport id the server returned with the key.
    pub(crate) connection_id: u128,
    /// Address that the TCP link dialed.
    pub(crate) server_addr: SocketAddr,
    /// Consensus client id of the session. The server refuses an id that no
    /// TCP connection to it is bound to.
    pub(crate) client_id: u128,
}

/// What one attempt to move a TCP link to shared memory gave. A reason is
/// for the log line of the slot.
#[cfg_attr(
    not(any(test, all(feature = "ipc", target_os = "linux"))),
    expect(dead_code, reason = "only the ipc feature on Linux opens a link")
)]
#[derive(Debug)]
pub enum Upgrade {
    /// A link that carries no session yet.
    Link(Link),
    /// No later attempt on the same TCP link can pass.
    StayOnTcp(String),
    /// A later attempt can pass.
    Retry(String),
}

impl Dialer {
    pub(crate) const fn protocol(&self) -> TransportProtocol {
        match self {
            Self::Tcp(_) => TransportProtocol::Tcp,
            Self::Quic { .. } => TransportProtocol::Quic,
            Self::WebSocket(_) => TransportProtocol::WebSocket,
            #[cfg(test)]
            Self::Scripted(_) => TransportProtocol::Tcp,
        }
    }

    /// The largest reply body that a link reads, where the transport caps it.
    pub(crate) fn reply_body_limit(&self) -> Option<usize> {
        match self {
            Self::Quic { config, .. } => Some(
                usize::try_from(config.response_buffer_size)
                    .unwrap_or(usize::MAX)
                    .saturating_sub(iggy_binary_protocol::HEADER_SIZE),
            ),
            // The server sends each reply as one frame of one message, and a reply above
            // either cap fails the whole link.
            Self::WebSocket(config) => [
                config.ws_config.max_frame_size,
                config.ws_config.max_message_size,
            ]
            .into_iter()
            .flatten()
            .min()
            .map(|size| size.saturating_sub(iggy_binary_protocol::HEADER_SIZE)),
            Self::Tcp(_) => None,
            #[cfg(test)]
            Self::Scripted(_) => None,
        }
    }

    /// Opens a link to `endpoint` within `DIAL_TIMEOUT`.
    ///
    /// `CannotEstablishConnection` means that this endpoint failed, and
    /// another endpoint can still work. Any other error is a configuration
    /// fault that no endpoint can satisfy.
    pub(crate) async fn dial(&self, endpoint: &str) -> Result<Link, IggyError> {
        let dial = async {
            match self {
                Self::Tcp(config) => dial_tcp(config, endpoint).await,
                Self::Quic {
                    config,
                    endpoints,
                    client_config,
                } => dial_quic(config, endpoints, client_config, endpoint).await,
                Self::WebSocket(config) => dial_websocket(config, endpoint).await,
                #[cfg(test)]
                Self::Scripted(dialer) => dialer.dial(endpoint).await,
            }
        };
        timeout(DIAL_TIMEOUT, dial).await.unwrap_or_else(|_| {
            error!("Connecting to {endpoint} took longer than {DIAL_TIMEOUT:?}.");
            Err(IggyError::CannotEstablishConnection)
        })
    }

    /// Whether a TCP link of this dialer can move to shared memory: the
    /// configuration and the build have the link.
    #[cfg_attr(
        not(any(test, all(feature = "ipc", target_os = "linux"))),
        expect(
            clippy::missing_const_for_fn,
            reason = "a build with the shared memory link reads the configuration here"
        )
    )]
    pub(crate) fn offers_ipc(&self) -> bool {
        match self {
            #[cfg(all(feature = "ipc", target_os = "linux"))]
            Self::Tcp(config) => config.ipc_enabled,
            #[cfg(test)]
            Self::Scripted(dialer) => dialer.offers_upgrade(),
            _ => false,
        }
    }

    /// Asks the server behind a TCP link of this dialer for a link over
    /// shared memory, see [`Self::offers_ipc`].
    #[cfg_attr(
        not(any(test, all(feature = "ipc", target_os = "linux"))),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "a build with the shared memory link awaits the upgrade here"
        )
    )]
    pub(crate) async fn upgrade(&self, target: &UpgradeTarget<'_>) -> Upgrade {
        match self {
            #[cfg(all(feature = "ipc", target_os = "linux"))]
            Self::Tcp(_) => match super::ipc::upgrade(target).await {
                Ok(link) => Upgrade::Link(Link::Mux(link)),
                Err(reason) if reason.is_transient() => Upgrade::Retry(reason.to_string()),
                Err(reason) => Upgrade::StayOnTcp(reason.to_string()),
            },
            #[cfg(test)]
            Self::Scripted(dialer) => dialer.upgrade(target).await,
            _ => Upgrade::StayOnTcp(format!(
                "the dialer of {} has no shared memory link",
                target.server_addr
            )),
        }
    }

    /// Waits until every QUIC connection of the client is gone.
    pub(crate) async fn shutdown(&self) {
        if let Self::Quic { endpoints, .. } = self {
            for endpoint in [&endpoints.configured, &endpoints.ipv6] {
                if let Some(endpoint) = endpoint.get() {
                    endpoint.wait_idle().await;
                }
            }
        }
    }
}

async fn dial_tcp(config: &TcpClientConfig, endpoint: &str) -> Result<Link, IggyError> {
    let stream = TcpStream::connect(endpoint).await.map_err(|error| {
        error!("Failed to connect to {endpoint}: {error}");
        IggyError::CannotEstablishConnection
    })?;
    let peer = stream.peer_addr().map_err(|error| {
        error!("Failed to read the address of {endpoint}: {error}");
        IggyError::CannotEstablishConnection
    })?;
    if let Err(error) = stream.set_nodelay(config.nodelay) {
        error!("Failed to set the nodelay option for {endpoint}: {error}, continuing...");
    }
    if !config.tls_enabled {
        let (reader, writer) = stream.into_split();
        return Ok(Link::Mux(MuxLink::tcp(reader, writer, peer)));
    }

    let tls = tls_client_config(
        config.tls_validate_certificate,
        config.tls_ca_file.as_deref(),
    )?;
    let domain = if config.tls_domain.is_empty() {
        tls_server_name(endpoint)
    } else {
        config.tls_domain.clone()
    };
    let domain = ServerName::try_from(domain).map_err(|error| {
        error!("Failed to create a server name from the domain. {error}");
        IggyError::InvalidTlsDomain
    })?;
    let stream = TlsConnector::from(Arc::new(tls))
        .connect(domain, stream)
        .await
        .map_err(|error| {
            // The verdict describes the peer, not this client: a certificate
            // that names another host, or a peer that answers a ClientHello
            // with something else. Other endpoints can still be fine.
            error!("Failed to establish a TLS connection to {endpoint}: {error}");
            IggyError::CannotEstablishConnection
        })?;
    let (reader, writer) = tokio::io::split(stream);
    Ok(Link::Mux(MuxLink::tcp(reader, writer, peer)))
}

async fn dial_quic(
    config: &QuicClientConfig,
    endpoints: &QuicEndpoints,
    client_config: &quinn::ClientConfig,
    endpoint: &str,
) -> Result<Link, IggyError> {
    let address = resolve(endpoint).await?;
    let connecting = endpoints
        .reaching(address, config, client_config)
        .await?
        .connect(address, &config.server_name)
        .map_err(|error| {
            error!("Failed to start a QUIC connection to {endpoint}: {error}");
            match error {
                ConnectError::InvalidServerName(_) => IggyError::InvalidTlsDomain,
                ConnectError::EndpointStopping
                | ConnectError::CidsExhausted
                | ConnectError::InvalidRemoteAddress(_)
                | ConnectError::NoDefaultClientConfig
                | ConnectError::UnsupportedVersion => IggyError::CannotEstablishConnection,
            }
        })?;
    let connection = connecting.await.map_err(|error| {
        error!("Failed to establish a QUIC connection to {endpoint}: {error}");
        IggyError::CannotEstablishConnection
    })?;
    Ok(Link::Quic(QuicLink::new(
        connection,
        usize::try_from(config.response_buffer_size).unwrap_or(usize::MAX),
    )))
}

async fn dial_websocket(config: &WebSocketClientConfig, endpoint: &str) -> Result<Link, IggyError> {
    let address = resolve(endpoint).await?;
    let stream = TcpStream::connect(address).await.map_err(|error| {
        error!("Failed to connect to {endpoint}: {error}");
        IggyError::CannotEstablishConnection
    })?;
    let (url, connector) = if config.tls_enabled {
        let tls = tls_client_config(
            config.tls_validate_certificate,
            config.tls_ca_file.as_deref(),
        )?;
        let domain = if config.tls_domain.is_empty() {
            address.ip().to_string()
        } else {
            config.tls_domain.clone()
        };
        let server_name = domain
            .strip_prefix('[')
            .and_then(|name| name.strip_suffix(']'))
            .unwrap_or(&domain);
        let _: ServerName<'_> = ServerName::try_from(server_name).map_err(|error| {
            error!("Failed to create a server name from the domain. {error}");
            IggyError::InvalidTlsDomain
        })?;
        let host = if domain.contains(':') && !domain.starts_with('[') {
            format!("[{domain}]")
        } else {
            domain
        };
        (
            format!("wss://{host}:{}", address.port()),
            Connector::Rustls(Arc::new(tls)),
        )
    } else {
        (format!("ws://{address}"), Connector::Plain)
    };
    let (websocket, _) = client_async_tls_with_config(
        url,
        stream,
        Some(config.ws_config.to_tungstenite_config()),
        Some(connector),
    )
    .await
    .map_err(|error| {
        error!("The WebSocket handshake with {endpoint} failed: {error}");
        IggyError::CannotEstablishConnection
    })?;
    Ok(Link::Mux(MuxLink::websocket(websocket, address)))
}

impl QuicEndpoints {
    /// The endpoint that dials `server`.
    async fn reaching(
        &self,
        server: SocketAddr,
        config: &QuicClientConfig,
        client_config: &quinn::ClientConfig,
    ) -> Result<&Endpoint, IggyError> {
        let bind = |address: SocketAddr, failure: IggyError| async move {
            let mut endpoint = Endpoint::client(address).map_err(|error| {
                error!("Failed to bind a QUIC socket to {address}: {error}");
                failure
            })?;
            endpoint.set_default_client_config(client_config.clone());
            Ok(endpoint)
        };
        // A loopback socket reaches no server on another host.
        let any_address = config.client_address == QuicClientConfig::default().client_address;
        if any_address && server.is_ipv6() {
            let address = SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0));
            // A host without IPv6 can still reach the IPv4 servers.
            return self
                .ipv6
                .get_or_try_init(|| bind(address, IggyError::CannotEstablishConnection))
                .await;
        }
        let address = if any_address {
            SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
        } else {
            config
                .client_address
                .parse()
                .map_err(|_| IggyError::InvalidClientAddress)?
        };
        self.configured
            .get_or_try_init(|| bind(address, IggyError::CannotCreateEndpoint))
            .await
    }
}

/// The first address of `endpoint`. A name that does not resolve now can
/// resolve on the next attempt, so it fails only this dial.
async fn resolve(endpoint: &str) -> Result<SocketAddr, IggyError> {
    match lookup_host(endpoint).await {
        Ok(mut addresses) => addresses.next().ok_or_else(|| {
            error!("No address resolved for {endpoint}.");
            IggyError::CannotEstablishConnection
        }),
        Err(error) => {
            error!("Failed to resolve {endpoint}: {error}");
            Err(IggyError::CannotEstablishConnection)
        }
    }
}

fn tls_client_config(
    validate_certificate: bool,
    ca_file: Option<&str>,
) -> Result<rustls::ClientConfig, IggyError> {
    let builder = rustls::ClientConfig::builder_with_provider(tls_crypto_provider()?)
        .with_safe_default_protocol_versions()
        .map_err(|error| {
            error!("Failed to configure TLS protocol versions: {error}");
            IggyError::InvalidConfiguration
        })?;
    if !validate_certificate {
        return Ok(builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoServerVerification))
            .with_no_client_auth());
    }

    let mut roots = rustls::RootCertStore::empty();
    match ca_file {
        Some(path) => {
            let certificates = CertificateDer::pem_file_iter(path).map_err(|error| {
                error!("Failed to read the CA file: {path}. {error}");
                IggyError::InvalidTlsCertificatePath
            })?;
            for certificate in certificates {
                let certificate = certificate.map_err(|error| {
                    error!("Failed to read a certificate from the CA file: {path}. {error}");
                    IggyError::InvalidTlsCertificate
                })?;
                roots.add(certificate).map_err(|error| {
                    error!("Failed to add a certificate to the root certificate store. {error}");
                    IggyError::InvalidTlsCertificate
                })?;
            }
        }
        None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
    }
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

/// The host part of `endpoint`, for the SNI of a TLS handshake.
fn tls_server_name(endpoint: &str) -> String {
    if let Ok(address) = SocketAddr::from_str(endpoint) {
        return address.ip().to_string();
    }
    endpoint
        .rsplit_once(':')
        .map_or(endpoint, |(host, _port)| host)
        .to_owned()
}

#[cfg(test)]
pub mod test_support {
    use super::{Link, Upgrade, UpgradeTarget};
    use crate::links::Transport;
    use crate::links::mux::MuxLink;
    use futures::future::BoxFuture;
    use iggy_common::IggyError;
    use std::collections::{HashMap, VecDeque};
    use std::fmt;
    use std::future::pending;
    use std::net::SocketAddr;
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::io::DuplexStream;
    use tokio::time::{Instant, sleep};

    const SCRIPTED_REASON: &str = "scripted";

    /// One end of a dialed connection, and the address that it reached.
    pub type Accepted = (DuplexStream, SocketAddr);

    type Accept = dyn Fn(&str) -> BoxFuture<'static, Result<Accepted, IggyError>> + Send + Sync;

    /// How the scripted dialer answers one upgrade attempt.
    #[derive(Debug, Clone, Copy)]
    pub enum ScriptedUpgrade {
        /// A link to [`shared_memory_endpoint`] of the server.
        Link,
        /// [`Self::Link`] after this pause.
        LinkAfter(Duration),
        StayOnTcp,
        Retry,
        /// The attempt never ends.
        Hang,
    }

    /// One upgrade attempt, as the scripted dialer saw it.
    #[derive(Debug, Clone)]
    pub struct ScriptedAttempt {
        pub(crate) at: Instant,
        pub(crate) key: String,
        pub(crate) connection_id: u128,
        pub(crate) server_addr: SocketAddr,
        pub(crate) client_id: u128,
    }

    /// The endpoint where the test serves the shared memory link of the
    /// server at `endpoint`.
    pub fn shared_memory_endpoint(endpoint: &str) -> String {
        format!("shm/{endpoint}")
    }

    /// Dials in-memory connections. The test serves the other end of each
    /// one, or fails the dial.
    pub struct ScriptedDialer {
        accept: Box<Accept>,
        /// The answers to the next upgrade attempts, by the endpoint of the
        /// server. An attempt without one hangs. `None` until a test scripts
        /// an answer, and until then the dialer offers no upgrade.
        upgrades: Mutex<Option<HashMap<String, VecDeque<ScriptedUpgrade>>>>,
        attempts: Mutex<Vec<ScriptedAttempt>>,
    }

    impl ScriptedDialer {
        pub(crate) fn new(
            accept: impl Fn(&str) -> BoxFuture<'static, Result<Accepted, IggyError>>
            + Send
            + Sync
            + 'static,
        ) -> Self {
            Self {
                accept: Box::new(accept),
                upgrades: Mutex::new(None),
                attempts: Mutex::default(),
            }
        }

        pub(crate) async fn dial(&self, endpoint: &str) -> Result<Link, IggyError> {
            let (stream, peer) = (self.accept)(endpoint).await?;
            let (reader, writer) = tokio::io::split(stream);
            Ok(Link::Mux(MuxLink::tcp(reader, writer, peer)))
        }

        /// Queues `answers` for the next upgrade attempts on the TCP links to
        /// `endpoint`, and makes the dialer offer the upgrade. An attempt
        /// without an answer stays on TCP, as for a server on another host.
        pub(crate) fn script_upgrades(
            &self,
            endpoint: &str,
            answers: impl IntoIterator<Item = ScriptedUpgrade>,
        ) {
            self.upgrades
                .lock()
                .unwrap()
                .get_or_insert_default()
                .entry(endpoint.to_owned())
                .or_default()
                .extend(answers);
        }

        pub(crate) fn offers_upgrade(&self) -> bool {
            self.upgrades.lock().unwrap().is_some()
        }

        /// The upgrade attempts on the TCP links to `endpoint`, in order.
        pub(crate) fn upgrade_attempts(&self, endpoint: &str) -> Vec<ScriptedAttempt> {
            self.attempts
                .lock()
                .unwrap()
                .iter()
                .filter(|attempt| attempt.server_addr.to_string() == endpoint)
                .cloned()
                .collect()
        }

        pub(crate) async fn upgrade(&self, target: &UpgradeTarget<'_>) -> Upgrade {
            let endpoint = target.server_addr.to_string();
            self.attempts.lock().unwrap().push(ScriptedAttempt {
                at: Instant::now(),
                key: target.key.to_owned(),
                connection_id: target.connection_id,
                server_addr: target.server_addr,
                client_id: target.client_id,
            });
            let answer = self
                .upgrades
                .lock()
                .unwrap()
                .as_mut()
                .and_then(|upgrades| upgrades.get_mut(&endpoint))
                .and_then(VecDeque::pop_front)
                .unwrap_or(ScriptedUpgrade::StayOnTcp);
            match answer {
                ScriptedUpgrade::Link => self.shared_memory_link(target).await,
                ScriptedUpgrade::LinkAfter(pause) => {
                    sleep(pause).await;
                    self.shared_memory_link(target).await
                }
                ScriptedUpgrade::StayOnTcp => Upgrade::StayOnTcp(SCRIPTED_REASON.to_owned()),
                ScriptedUpgrade::Retry => Upgrade::Retry(SCRIPTED_REASON.to_owned()),
                ScriptedUpgrade::Hang => pending().await,
            }
        }

        async fn shared_memory_link(&self, target: &UpgradeTarget<'_>) -> Upgrade {
            let endpoint = shared_memory_endpoint(&target.server_addr.to_string());
            match (self.accept)(&endpoint).await {
                Ok((stream, _)) => {
                    let (reader, writer) = tokio::io::split(stream);
                    Upgrade::Link(Link::Mux(MuxLink::over_stream(
                        reader,
                        writer,
                        target.server_addr,
                        Transport::SharedMemory,
                    )))
                }
                Err(error) => Upgrade::Retry(error.to_string()),
            }
        }
    }

    impl fmt::Debug for ScriptedDialer {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("ScriptedDialer")
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::links::test_support::{LOCALHOST, SERVER_NAME, quic_server, quic_server_on};
    use crate::websocket::websocket_client::WebSocketClient;
    use iggy_binary_protocol::{HEADER_SIZE, MAX_RECORD_REPLY_SIZE};
    use iggy_common::WebSocketConfig;
    use rustls::RootCertStore;
    use rustls::pki_types::PrivatePkcs8KeyDer;
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;
    use tokio_tungstenite::accept_async;

    const INVALID_TLS_DOMAIN: &str = "invalid server name";
    const INVALID_CA_PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml/ca.pem");

    #[tokio::test]
    async fn given_invalid_endpoint_when_dialing_should_report_endpoint_failure() {
        let dialers = [
            Dialer::Tcp(Arc::new(TcpClientConfig::default())),
            quic_dialer(QuicClientConfig::default()),
            Dialer::WebSocket(Arc::new(WebSocketClientConfig::default())),
        ];
        for dialer in dialers {
            assert_eq!(
                dialer.dial(&LOCALHOST.to_string()).await.err(),
                Some(IggyError::CannotEstablishConnection),
                "{:?} must allow another endpoint after port zero fails",
                dialer.protocol()
            );
        }
    }

    #[tokio::test]
    async fn given_websocket_connection_strings_when_dialing_should_apply_certificate_validation() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let certified = rcgen::generate_simple_self_signed(vec![SERVER_NAME.to_string()]).unwrap();
        let key = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certified.cert.der().clone()], key.into())
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(tls));
        let listener = TcpListener::bind(LOCALHOST).await.unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();

        for (query, use_tls, should_connect) in [
            ("", false, true),
            ("?tls=true", true, true),
            ("?tls=true&tls_validate_certificate=false", true, true),
            ("?tls=true&tls_validate_certificate=true", true, false),
        ] {
            let connection_string = format!("iggy+ws://user:secret@{endpoint}{query}");
            let connection_string = if use_tls {
                format!("{connection_string}&tls_domain={SERVER_NAME}")
            } else {
                connection_string
            };
            let client = WebSocketClient::from_connection_string(&connection_string).unwrap();
            let dialer = Dialer::WebSocket(Arc::clone(&client.config));
            let server_handshake = async {
                let (stream, _) = listener.accept().await.unwrap();
                if use_tls {
                    match acceptor.accept(stream).await {
                        Ok(stream) => accept_async(stream).await.is_ok(),
                        Err(_) => false,
                    }
                } else {
                    accept_async(stream).await.is_ok()
                }
            };
            let (result, server_connected) = timeout(
                DIAL_TIMEOUT,
                Box::pin(async { tokio::join!(dialer.dial(&endpoint), server_handshake) }),
            )
            .await
            .unwrap();
            assert_eq!(server_connected, should_connect, "{query}");
            assert_eq!(
                result.err(),
                if should_connect {
                    None
                } else {
                    Some(IggyError::CannotEstablishConnection)
                },
                "{query}"
            );
        }
    }

    #[tokio::test]
    async fn given_invalid_tls_domain_when_dialing_should_report_configuration_failure() {
        let listener = TcpListener::bind(LOCALHOST).await.unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let dialers = [
            Dialer::Tcp(Arc::new(TcpClientConfig {
                tls_enabled: true,
                tls_domain: INVALID_TLS_DOMAIN.into(),
                ..Default::default()
            })),
            quic_dialer(QuicClientConfig {
                server_name: INVALID_TLS_DOMAIN.into(),
                ..Default::default()
            }),
            Dialer::WebSocket(Arc::new(WebSocketClientConfig {
                tls_enabled: true,
                tls_domain: INVALID_TLS_DOMAIN.into(),
                ..Default::default()
            })),
        ];
        for dialer in dialers {
            assert_eq!(
                dialer.dial(&endpoint).await.err(),
                Some(IggyError::InvalidTlsDomain),
                "{:?} must not retry an invalid client domain against another endpoint",
                dialer.protocol()
            );
        }
    }

    #[tokio::test]
    async fn given_invalid_ca_path_when_dialing_should_report_configuration_failure() {
        let listener = TcpListener::bind(LOCALHOST).await.unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let dialers = [
            Dialer::Tcp(Arc::new(TcpClientConfig {
                tls_enabled: true,
                tls_ca_file: Some(INVALID_CA_PATH.into()),
                ..Default::default()
            })),
            Dialer::WebSocket(Arc::new(WebSocketClientConfig {
                tls_enabled: true,
                tls_validate_certificate: true,
                tls_ca_file: Some(INVALID_CA_PATH.into()),
                ..Default::default()
            })),
        ];
        for dialer in dialers {
            assert_eq!(
                dialer.dial(&endpoint).await.err(),
                Some(IggyError::InvalidTlsCertificatePath),
                "{:?} must preserve the local CA configuration error",
                dialer.protocol()
            );
        }
    }

    #[tokio::test]
    async fn given_peer_closes_handshake_when_dialing_should_report_endpoint_failure() {
        let dialers = [
            Dialer::Tcp(Arc::new(TcpClientConfig {
                tls_enabled: true,
                ..Default::default()
            })),
            Dialer::WebSocket(Arc::new(WebSocketClientConfig::default())),
            Dialer::WebSocket(Arc::new(WebSocketClientConfig {
                tls_enabled: true,
                tls_domain: "[::1]".into(),
                ..Default::default()
            })),
        ];
        for dialer in dialers {
            let listener = TcpListener::bind(LOCALHOST).await.unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let (result, ()) = tokio::join!(dialer.dial(&endpoint), async {
                drop(listener.accept().await.unwrap());
            });
            assert_eq!(
                result.err(),
                Some(IggyError::CannotEstablishConnection),
                "{:?} must not classify a failed peer handshake as invalid client config",
                dialer.protocol()
            );
        }
    }

    #[tokio::test]
    async fn given_untrusted_quic_peer_when_dialing_should_report_endpoint_failure() {
        let (server, _certificate) = quic_server();
        let endpoint = server.local_addr().unwrap().to_string();
        let dialer = quic_dialer(QuicClientConfig {
            server_name: SERVER_NAME.into(),
            ..Default::default()
        });
        let (result, accepted) = tokio::join!(dialer.dial(&endpoint), async {
            server.accept().await.unwrap().await
        });
        assert!(accepted.is_err(), "the untrusted certificate must fail TLS");
        assert_eq!(result.err(), Some(IggyError::CannotEstablishConnection));
    }

    #[tokio::test]
    async fn given_a_failed_handshake_when_dialing_a_server_of_the_other_address_family_should_connect()
     {
        let ipv6 = SocketAddr::from((Ipv6Addr::LOCALHOST, 0));
        if std::net::UdpSocket::bind(ipv6).is_err() {
            eprintln!("skipped: this host has no IPv6 loopback");
            return;
        }
        for (untrusted, trusted) in [(LOCALHOST, ipv6), (ipv6, LOCALHOST)] {
            let (refusing, _certificate) = quic_server_on(untrusted);
            let (accepting, certificate) = quic_server_on(trusted);
            let mut roots = RootCertStore::empty();
            roots.add(certificate).unwrap();
            let dialer = quic_dialer_trusting(
                QuicClientConfig {
                    server_name: SERVER_NAME.into(),
                    ..Default::default()
                },
                roots,
            );
            let refused = refusing.local_addr().unwrap().to_string();
            let reachable = accepting.local_addr().unwrap().to_string();

            let (first, _) = tokio::join!(dialer.dial(&refused), async {
                refusing.accept().await.unwrap().await
            });
            let (second, accepted) = tokio::join!(dialer.dial(&reachable), async {
                accepting.accept().await.unwrap().await
            });

            assert_eq!(first.err(), Some(IggyError::CannotEstablishConnection));
            assert!(second.is_ok(), "{second:?}");
            assert!(accepted.is_ok(), "{accepted:?}");
        }
    }

    #[tokio::test]
    async fn given_a_client_address_when_binding_a_quic_socket_should_keep_all_but_the_default() {
        let ipv4_server = SocketAddr::from(([192, 0, 2, 1], 8080));
        let ipv6_server = "[2001:db8::1]:8080".parse().unwrap();
        let default = QuicClientConfig::default().client_address;
        let mut cases = vec![
            (default.as_str(), ipv4_server, "0.0.0.0"),
            ("127.0.0.1:00", ipv4_server, "127.0.0.1"),
        ];
        if std::net::UdpSocket::bind("[::1]:0").is_ok() {
            cases.extend([
                (default.as_str(), ipv6_server, "::"),
                ("[::1]:0", ipv6_server, "::1"),
            ]);
        }
        for (client_address, server, bound) in cases {
            let config = QuicClientConfig {
                client_address: client_address.to_owned(),
                ..Default::default()
            };
            let Dialer::Quic {
                config,
                endpoints,
                client_config,
            } = quic_dialer(config)
            else {
                unreachable!("the helper makes a QUIC dialer");
            };

            let endpoint = endpoints
                .reaching(server, &config, &client_config)
                .await
                .unwrap();

            assert_eq!(
                endpoint.local_addr().unwrap().ip().to_string(),
                bound,
                "{client_address} to {server}"
            );
        }
    }

    #[tokio::test]
    async fn given_a_quic_response_buffer_when_limiting_replies_should_leave_room_for_the_header() {
        let quic = quic_dialer(QuicClientConfig {
            response_buffer_size: 1 << 20,
            ..Default::default()
        });
        assert_eq!(
            quic.reply_body_limit(),
            Some((1 << 20) - iggy_binary_protocol::HEADER_SIZE)
        );
        assert_eq!(
            Dialer::Tcp(Arc::new(TcpClientConfig::default())).reply_body_limit(),
            None
        );
    }

    #[tokio::test]
    async fn given_default_configs_when_limiting_replies_should_hold_the_largest_record() {
        for dialer in [
            Dialer::WebSocket(Arc::new(WebSocketClientConfig::default())),
            quic_dialer(QuicClientConfig::default()),
        ] {
            assert_eq!(
                dialer.reply_body_limit(),
                Some(MAX_RECORD_REPLY_SIZE - HEADER_SIZE),
                "{:?}",
                dialer.protocol()
            );
        }
    }

    #[test]
    fn given_websocket_frame_and_message_caps_when_limiting_replies_should_take_the_smaller_less_the_header()
     {
        const FRAME: usize = 1 << 20;
        const MESSAGE: usize = 4 << 20;
        for (max_frame_size, max_message_size, limit) in [
            (Some(FRAME), Some(MESSAGE), Some(FRAME - HEADER_SIZE)),
            (Some(MESSAGE), Some(FRAME), Some(FRAME - HEADER_SIZE)),
            (None, Some(MESSAGE), Some(MESSAGE - HEADER_SIZE)),
            (None, None, None),
        ] {
            let dialer = Dialer::WebSocket(Arc::new(WebSocketClientConfig {
                ws_config: WebSocketConfig {
                    max_frame_size,
                    max_message_size,
                    ..WebSocketConfig::default()
                },
                ..WebSocketClientConfig::default()
            }));

            assert_eq!(
                dialer.reply_body_limit(),
                limit,
                "frame: {max_frame_size:?}, message: {max_message_size:?}"
            );
        }
    }

    #[test]
    fn given_dns_ipv4_and_ipv6_endpoints_when_naming_the_tls_server_should_drop_the_port() {
        assert_eq!(tls_server_name("iggy-1:8090"), "iggy-1");
        assert_eq!(tls_server_name("127.0.0.1:8090"), "127.0.0.1");
        assert_eq!(tls_server_name("[fd00::1]:8090"), "fd00::1");
    }

    fn quic_dialer(config: QuicClientConfig) -> Dialer {
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        quic_dialer_trusting(config, roots)
    }

    fn quic_dialer_trusting(config: QuicClientConfig, roots: RootCertStore) -> Dialer {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        Dialer::Quic {
            config: Arc::new(config),
            endpoints: Box::default(),
            client_config: quinn::ClientConfig::with_root_certificates(Arc::new(roots)).unwrap(),
        }
    }
}

#[cfg(test)]
mod tcp_tls_tests;
