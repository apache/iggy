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

//! End-to-end proof that `[tcp.tls.client_auth]` reaches the live TCP-TLS
//! listener. The bus tests drive the listener directly; only a booted server
//! shows that the config key, the boot wiring and the listener agree. The
//! probe is a raw rustls client, because the Rust SDK cannot present a client
//! certificate yet. It sends one `PING`, which needs no login, so an admitted
//! client gets a reply and a refused one sees the connection end.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use iggy_binary_protocol::codes::PING_CODE;
use iggy_binary_protocol::{Command, HEADER_SIZE};
use integration::harness::{TestHarness, TestServerConfig, TlsConfig};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P256_SHA256, date_time_ymd,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use std::collections::HashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

use crate::server::raw_tcp::{frame_command, non_replicated_header};

const REPLY_WAIT: Duration = Duration::from_secs(5);
const CLIENT_ID: u128 = 0x7C5_A07;
const PING_REQUEST: u64 = 1;
const SERVER_NAME: &str = "localhost";

struct TestCa {
    params: CertificateParams,
    key: KeyPair,
    pem: String,
}

struct ClientIdentity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    /// The connection ended without a reply.
    Refused,
    /// The server answered the `PING`.
    Admitted,
    /// The server neither answered nor ended the connection in time, or sent
    /// something other than a reply. Matches no expectation.
    Stalled,
}

fn test_ca(common_name: &str) -> TestCa {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    let pem = params.self_signed(&key).unwrap().pem();
    TestCa { params, key, pem }
}

fn client_identity(ca: &TestCa, expired: bool) -> ClientIdentity {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = CertificateParams::new(vec!["client.test".to_owned()]).unwrap();
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    if expired {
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

/// A server with TCP TLS on and client certificates checked in `mode` against
/// `ca_file`. The harness makes the server certificate itself.
fn server_with_client_auth(mode: &str, ca_file: &Path) -> TestHarness {
    let extra_envs = HashMap::from([
        ("IGGY_TCP_TLS_CLIENT_AUTH_MODE".to_owned(), mode.to_owned()),
        (
            "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE".to_owned(),
            ca_file.display().to_string(),
        ),
    ]);
    TestHarness::builder()
        .server(
            TestServerConfig::builder()
                .tls(TlsConfig::generated())
                .extra_envs(extra_envs)
                .build(),
        )
        .cluster_nodes(1)
        .build()
        .expect("the harness")
}

/// Dials the live listener, sends a `PING` and reports what came back.
async fn probe(harness: &TestHarness, identity: Option<&ClientIdentity>) -> Outcome {
    let server = harness.server();
    let address = server.tcp_addr().expect("the TCP address");
    let server_ca = server.tls_ca_cert_path().expect("the generated server CA");

    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(server_ca).unwrap())
        .unwrap();
    let builder = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots);
    let config = match identity {
        Some(identity) => builder
            .with_client_auth_cert(identity.chain.clone(), identity.key.clone_key())
            .unwrap(),
        None => builder.with_no_client_auth(),
    };

    let tcp = TcpStream::connect(address).await.expect("connect");
    let Ok(mut tls) = TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from(SERVER_NAME).unwrap(), tcp)
        .await
    else {
        return Outcome::Refused;
    };

    // TLS 1.3 completes the client side of the handshake before the server
    // judges the client certificate, so a refusal can show up on the write or
    // on the read that follows it.
    let ping = non_replicated_header(CLIENT_ID, 0, PING_REQUEST, PING_CODE);
    if tls.write_all(bytemuck::bytes_of(&ping)).await.is_err() {
        return Outcome::Refused;
    }
    let mut header = [0_u8; HEADER_SIZE];
    match timeout(REPLY_WAIT, tls.read_exact(&mut header)).await {
        Ok(Ok(_)) if frame_command(&header) == Command::Reply as u8 => Outcome::Admitted,
        Ok(Ok(_)) | Err(_) => Outcome::Stalled,
        Ok(Err(_)) => Outcome::Refused,
    }
}

#[tokio::test]
async fn given_required_client_auth_when_connecting_should_admit_only_a_certificate_of_the_trusted_ca()
 {
    let trusted = test_ca("trusted");
    let other = test_ca("other");
    let directory = tempfile::tempdir().unwrap();
    let ca_file = directory.path().join("client_ca.pem");
    std::fs::write(&ca_file, &trusted.pem).unwrap();
    let mut harness = server_with_client_auth("required", &ca_file);
    harness.start().await.expect("start server");

    assert_eq!(probe(&harness, None).await, Outcome::Refused);
    assert_eq!(
        probe(&harness, Some(&client_identity(&other, false))).await,
        Outcome::Refused
    );
    assert_eq!(
        probe(&harness, Some(&client_identity(&trusted, true))).await,
        Outcome::Refused
    );
    assert_eq!(
        probe(&harness, Some(&client_identity(&trusted, false))).await,
        Outcome::Admitted
    );
}

#[tokio::test]
async fn given_optional_client_auth_when_connecting_should_admit_no_certificate_but_refuse_a_bad_one()
 {
    let trusted = test_ca("trusted");
    let other = test_ca("other");
    let directory = tempfile::tempdir().unwrap();
    let ca_file = directory.path().join("client_ca.pem");
    std::fs::write(&ca_file, &trusted.pem).unwrap();
    let mut harness = server_with_client_auth("optional", &ca_file);
    harness.start().await.expect("start server");

    assert_eq!(probe(&harness, None).await, Outcome::Admitted);
    assert_eq!(
        probe(&harness, Some(&client_identity(&trusted, false))).await,
        Outcome::Admitted
    );
    assert_eq!(
        probe(&harness, Some(&client_identity(&other, false))).await,
        Outcome::Refused
    );
}
