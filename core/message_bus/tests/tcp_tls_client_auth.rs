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

//! The TCP-TLS client listener with client certificate checks: which
//! certificates let a client through, and that a refused client never
//! reaches the request handler.

#![expect(
    clippy::future_not_send,
    reason = "compio runs each test on one thread, and the buses it drives hold `Rc` and `RefCell` state"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code stops at the first broken assumption"
)]

mod common;

use async_channel::bounded;
use common::{header_only, install_tls_clients_locally, loopback, wait_for_client_count};
use compio::net::TcpStream;
use iggy_binary_protocol::{Command, GenericHeader};
use message_bus::client_listener::RequestHandler;
use message_bus::client_listener::tcp_tls::{bind, bind_with_client_auth, run};
use message_bus::transports::tcp_tls::TcpTlsTransportConn;
use message_bus::transports::tls::{
    ClientCertPolicy, client_cert_verifier, client_config_builder, default_crypto_provider,
    install_default_crypto_provider, self_signed_for_loopback,
};
use message_bus::transports::{ActorContext, TransportConn};
use message_bus::{AcceptedTlsClientFn, BusMessage};
use message_bus::{FusedShutdown, IggyMessageBus, Shutdown, framing};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P256_SHA256, date_time_ymd,
};
use rustls::RootCertStore;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use server_common::Message;
use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

const REPLY_TIMEOUT: Duration = Duration::from_secs(3);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// A certificate authority that signs the client certificates of a test.
struct TestCa {
    params: CertificateParams,
    key: KeyPair,
    certificate: CertificateDer<'static>,
}

/// A client certificate chain with the key that belongs to it.
struct ClientIdentity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

/// How the certificate of a [`ClientIdentity`] deviates from a valid one.
#[derive(Clone, Copy)]
enum ClientCertFlaw {
    None,
    Expired,
    ServerAuthOnly,
    /// Key Usage names `keyEncipherment` and not `digitalSignature`, which a
    /// TLS client needs to sign the handshake.
    KeyUsageWithoutSignature,
    /// Key Usage names `digitalSignature`.
    KeyUsageWithSignature,
}

fn test_ca(common_name: &str) -> TestCa {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    let certificate = params.self_signed(&key).unwrap().der().clone();
    TestCa {
        params,
        key,
        certificate,
    }
}

fn client_identity(ca: &TestCa, flaw: ClientCertFlaw) -> ClientIdentity {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = CertificateParams::new(vec!["client.test".to_owned()]).unwrap();
    params.extended_key_usages = vec![match flaw {
        ClientCertFlaw::ServerAuthOnly => ExtendedKeyUsagePurpose::ServerAuth,
        ClientCertFlaw::None
        | ClientCertFlaw::Expired
        | ClientCertFlaw::KeyUsageWithoutSignature
        | ClientCertFlaw::KeyUsageWithSignature => ExtendedKeyUsagePurpose::ClientAuth,
    }];
    match flaw {
        ClientCertFlaw::KeyUsageWithoutSignature => {
            params.key_usages = vec![KeyUsagePurpose::KeyEncipherment];
        }
        ClientCertFlaw::KeyUsageWithSignature => {
            params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        }
        ClientCertFlaw::None | ClientCertFlaw::Expired | ClientCertFlaw::ServerAuthOnly => {}
    }
    if matches!(flaw, ClientCertFlaw::Expired) {
        params.not_before = date_time_ymd(2000, 1, 1);
        params.not_after = date_time_ymd(2001, 1, 1);
    }
    let certificate = params
        .signed_by(&key, &Issuer::from_params(&ca.params, &ca.key))
        .unwrap();
    ClientIdentity {
        chain: vec![certificate.der().clone()],
        key: PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
    }
}

/// A valid chain of `ca` presented with the private key of another pair.
fn client_identity_with_foreign_key(ca: &TestCa) -> ClientIdentity {
    let identity = client_identity(ca, ClientCertFlaw::None);
    let foreign_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    ClientIdentity {
        chain: identity.chain,
        key: PrivateKeyDer::try_from(foreign_key.serialize_der()).unwrap(),
    }
}

/// A running listener and what the test needs to dial it.
struct TestListener {
    bus: Rc<IggyMessageBus>,
    address: SocketAddr,
    server_chain: Vec<CertificateDer<'static>>,
    requests_seen: Rc<Cell<u32>>,
    installs_seen: Rc<Cell<u32>>,
    clients_after_install: Rc<Cell<usize>>,
}

/// Start a listener that checks client certificates against the CA of
/// `client_auth` under its policy, or asks for none when it is `None`.
fn start_listener(client_auth: Option<(&TestCa, ClientCertPolicy)>) -> TestListener {
    install_default_crypto_provider();

    let bus = Rc::new(IggyMessageBus::new(0));
    let requests_seen = Rc::new(Cell::new(0));
    let bus_for_handler = Rc::clone(&bus);
    let seen_by_handler = Rc::clone(&requests_seen);
    let on_request: RequestHandler = Rc::new(move |client_id, _| {
        seen_by_handler.set(seen_by_handler.get() + 1);
        let instance = bus_for_handler.client_instance(client_id);
        let reply = header_only(Command::Reply, 42, 0).into_frozen();
        bus_for_handler
            .send_to_client_instance(client_id, instance, reply.into())
            .expect("server send_to_client_instance");
    });

    let credentials = self_signed_for_loopback();
    let server_chain = credentials.cert_chain.clone();
    let (listener, server_config, address) = match client_auth {
        Some((ca, policy)) => {
            let mut roots = RootCertStore::empty();
            roots.add(ca.certificate.clone()).unwrap();
            let verifier = client_cert_verifier(roots, policy).unwrap();
            bind_with_client_auth(loopback(), credentials, Some(verifier)).unwrap()
        }
        None => bind(loopback(), credentials).unwrap(),
    };
    let token = bus.token();
    let install_locally = install_tls_clients_locally(Rc::clone(&bus), on_request);
    let installs_seen = Rc::new(Cell::new(0));
    let clients_after_install = Rc::new(Cell::new(0));
    let installs_for_callback = Rc::clone(&installs_seen);
    let clients_for_callback = Rc::clone(&clients_after_install);
    let bus_for_callback = Rc::clone(&bus);
    let on_accepted: AcceptedTlsClientFn = Rc::new(move |stream, config| {
        install_locally(stream, config);
        installs_for_callback.set(installs_for_callback.get() + 1);
        clients_for_callback.set(bus_for_callback.clients().len());
    });
    let accept_handle = compio::runtime::spawn(async move {
        run(listener, server_config, token, on_accepted).await;
    });
    bus.track_background(accept_handle);

    TestListener {
        bus,
        address,
        server_chain,
        requests_seen,
        installs_seen,
        clients_after_install,
    }
}

/// What a client saw after it sent one request.
#[derive(Debug, PartialEq, Eq)]
enum ClientOutcome {
    Replied,
    /// The connection ended without a reply: the server turned the client away.
    Closed,
    /// Neither a reply nor the end of the connection came in time.
    TimedOut,
    UnexpectedFrame,
}

/// Connect, send one request and report what the client saw. The client is
/// shut down only after it has seen its outcome, so a connection that closed
/// was closed by the server.
async fn request_outcome(
    listener: &TestListener,
    identity: Option<ClientIdentity>,
) -> ClientOutcome {
    request_outcome_over(listener, identity, &[&rustls::version::TLS13]).await
}

async fn request_outcome_over(
    listener: &TestListener,
    identity: Option<ClientIdentity>,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> ClientOutcome {
    let mut roots = RootCertStore::empty();
    for certificate in &listener.server_chain {
        roots.add(certificate.clone()).unwrap();
    }
    let builder = rustls::ClientConfig::builder_with_provider(default_crypto_provider())
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(Arc::new(roots));
    let client_config = Arc::new(match identity {
        Some(identity) => builder
            .with_client_auth_cert(identity.chain, identity.key)
            .unwrap(),
        None => builder.with_no_client_auth(),
    });
    let server_name: ServerName<'static> = "localhost".try_into().unwrap();

    let stream = TcpStream::connect(listener.address).await.unwrap();
    let connection = TcpTlsTransportConn::new_client(stream, client_config, server_name);
    let (out_tx, out_rx) = bounded::<BusMessage>(8);
    let (in_tx, in_rx) = bounded::<Message<GenericHeader>>(8);
    let (client_shutdown, client_token) = Shutdown::new();
    let context = ActorContext {
        in_tx,
        rx: out_rx,
        shutdown: FusedShutdown::single(client_token),
        conn_shutdown: client_shutdown.clone(),
        max_batch: 16,
        max_message_size: framing::MAX_MESSAGE_SIZE,
        label: "test-client",
        peer: "test-client".to_owned(),
    };
    let client_handle = compio::runtime::spawn(async move { connection.run(context).await });

    // Under TLS 1.3 the client finishes its handshake before the server has
    // judged its certificate, so a refusal shows up only as a missing reply.
    let request = header_only(Command::Request, 42, 0).into_frozen();
    let _sent = out_tx.send(request.into()).await;
    let outcome = match compio::time::timeout(REPLY_TIMEOUT, in_rx.recv()).await {
        Ok(Ok(reply)) if reply.header().command == Command::Reply => ClientOutcome::Replied,
        Ok(Ok(_)) => ClientOutcome::UnexpectedFrame,
        Ok(Err(_)) => ClientOutcome::Closed,
        Err(_) => ClientOutcome::TimedOut,
    };

    client_shutdown.trigger();
    let _joined = compio::time::timeout(SHUTDOWN_TIMEOUT, client_handle).await;
    outcome
}

async fn assert_replied(listener: &TestListener, identity: Option<ClientIdentity>) {
    assert_eq!(
        request_outcome(listener, identity).await,
        ClientOutcome::Replied,
        "the client must get its reply"
    );
}

async fn assert_refused(listener: &TestListener, identity: Option<ClientIdentity>) {
    assert_eq!(
        request_outcome(listener, identity).await,
        ClientOutcome::Closed,
        "the server must end the connection, with no reply and no silence"
    );
    // The client gives up before the server has judged it, so wait for the
    // server to take the connection, see it registered, and then see it go.
    wait_for_installs(listener, 1).await;
    assert_eq!(
        listener.clients_after_install.get(),
        1,
        "the connection must be registered while its handshake runs"
    );
    wait_for_client_count(&listener.bus, 0).await;
    assert_eq!(
        listener.requests_seen.get(),
        0,
        "a refused client must never reach the request handler"
    );
}

async fn wait_for_installs(listener: &TestListener, installs: u32) {
    compio::time::timeout(SHUTDOWN_TIMEOUT, async {
        while listener.installs_seen.get() < installs {
            compio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the listener never installed the connection");
}

async fn shut_down(listener: TestListener) {
    let outcome = listener.bus.shutdown(SHUTDOWN_TIMEOUT).await;
    assert_eq!(
        outcome.force, 0,
        "graceful shutdown should not force-cancel"
    );
}

#[compio::test]
async fn given_required_client_auth_when_the_certificate_chains_to_the_ca_should_serve_the_client()
{
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Required)));

    let identity = client_identity(&ca, ClientCertFlaw::None);

    assert_replied(&listener, Some(identity)).await;
    assert_eq!(listener.requests_seen.get(), 1);
    shut_down(listener).await;
}

#[compio::test]
async fn given_required_client_auth_when_the_client_has_no_certificate_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Required)));

    assert_refused(&listener, None).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_required_client_auth_when_the_certificate_chains_to_another_ca_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let other_ca = test_ca("other ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Required)));

    let identity = client_identity(&other_ca, ClientCertFlaw::None);

    assert_refused(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_required_client_auth_when_the_certificate_has_expired_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Required)));

    let identity = client_identity(&ca, ClientCertFlaw::Expired);

    assert_refused(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_required_client_auth_when_the_certificate_is_not_for_clients_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Required)));

    let identity = client_identity(&ca, ClientCertFlaw::ServerAuthOnly);

    assert_refused(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_required_client_auth_when_the_client_speaks_tls_1_2_should_check_its_certificate() {
    let ca = test_ca("Client CA");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Required)));

    let served = request_outcome_over(
        &listener,
        Some(client_identity(&ca, ClientCertFlaw::None)),
        &[&rustls::version::TLS12],
    )
    .await;
    assert_eq!(served, ClientOutcome::Replied);

    let refused = request_outcome_over(&listener, None, &[&rustls::version::TLS12]).await;
    assert_eq!(refused, ClientOutcome::Closed);

    shut_down(listener).await;
}

#[compio::test]
async fn given_optional_client_auth_when_the_client_has_no_certificate_should_serve_the_client() {
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Optional)));

    assert_replied(&listener, None).await;
    assert_eq!(listener.requests_seen.get(), 1);
    shut_down(listener).await;
}

#[compio::test]
async fn given_optional_client_auth_when_the_certificate_chains_to_the_ca_should_serve_the_client()
{
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Optional)));

    let identity = client_identity(&ca, ClientCertFlaw::None);

    assert_replied(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_optional_client_auth_when_the_certificate_chains_to_another_ca_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let other_ca = test_ca("other ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Optional)));

    let identity = client_identity(&other_ca, ClientCertFlaw::None);

    assert_refused(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_optional_client_auth_when_the_certificate_has_expired_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Optional)));

    let identity = client_identity(&ca, ClientCertFlaw::Expired);

    assert_refused(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_optional_client_auth_when_the_certificate_is_not_for_clients_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Optional)));

    let identity = client_identity(&ca, ClientCertFlaw::ServerAuthOnly);

    assert_refused(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_required_client_auth_when_the_key_usage_lacks_a_signature_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Required)));

    let identity = client_identity(&ca, ClientCertFlaw::KeyUsageWithoutSignature);

    assert_refused(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_required_client_auth_when_the_key_usage_allows_a_signature_should_serve_the_client()
{
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Required)));

    let identity = client_identity(&ca, ClientCertFlaw::KeyUsageWithSignature);

    assert_replied(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[compio::test]
async fn given_optional_client_auth_when_the_key_usage_lacks_a_signature_should_refuse_it() {
    let ca = test_ca("trusted ca");
    let listener = start_listener(Some((&ca, ClientCertPolicy::Optional)));

    let identity = client_identity(&ca, ClientCertFlaw::KeyUsageWithoutSignature);

    assert_refused(&listener, Some(identity)).await;
    shut_down(listener).await;
}

#[test]
fn given_a_certificate_when_the_key_does_not_match_should_fail_to_build_the_client_config() {
    install_default_crypto_provider();
    let ca = test_ca("trusted ca");

    let identity = client_identity_with_foreign_key(&ca);

    let error = client_config_builder()
        .unwrap()
        .with_root_certificates(RootCertStore::empty())
        .with_client_auth_cert(identity.chain, identity.key)
        .expect_err("rustls must not sign with a key that is not the certificate's");
    assert!(matches!(
        error,
        rustls::Error::InconsistentKeys(rustls::InconsistentKeys::KeyMismatch)
    ));
}

#[compio::test]
async fn given_no_client_auth_when_the_client_offers_a_certificate_should_serve_the_client() {
    let ca = test_ca("some ca");
    let listener = start_listener(None);

    let identity = client_identity(&ca, ClientCertFlaw::None);

    assert_replied(&listener, Some(identity)).await;
    shut_down(listener).await;
}
