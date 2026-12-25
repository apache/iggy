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
//! probe stops at the TLS handshake: no SDK presents a client certificate yet,
//! and the check happens before any login frame.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use integration::harness::{TestHarness, TestServerConfig, TlsConfig};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P256_SHA256, date_time_ymd,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use std::collections::HashMap;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

/// A refused client sees the connection end right after the handshake. An
/// admitted one waits for the server to answer a request that never comes, so
/// the read below outlasts this window.
const ADMITTED_WINDOW: Duration = Duration::from_secs(2);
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
    Refused,
    Admitted,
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

/// Dials the live listener and reports whether the server kept the
/// connection.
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
    // judges the client certificate, so the verdict arrives on the first read.
    let mut byte = [0_u8; 1];
    match timeout(ADMITTED_WINDOW, tls.read(&mut byte)).await {
        Ok(Ok(0) | Err(_)) => Outcome::Refused,
        Ok(Ok(_)) | Err(_) => Outcome::Admitted,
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
