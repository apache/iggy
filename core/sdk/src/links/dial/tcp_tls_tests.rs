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

#![expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use super::*;
use crate::tcp::tcp_client::TcpClient;
use iggy_common::{ConnectionString, TcpConnectionStringOptions};
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

struct CaFile(PathBuf);

impl CaFile {
    fn new(pem: &str) -> Self {
        let path = std::env::temp_dir().join(format!("iggy-tcp-ca-{}.pem", rand::random::<u128>()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        file.write_all(pem.as_bytes()).unwrap();
        Self(path)
    }
}

impl Drop for CaFile {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

async fn handshake(options: &str, trusted: bool, expected: Result<(), IggyError>) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let certified =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let ca = CaFile::new(&certified.cert.pem());
    let server_config = rustls::ServerConfig::builder_with_provider(tls_crypto_provider().unwrap())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![certified.cert.der().clone()],
            PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der()).into(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server_config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let ca_option = if trusted {
        format!("&tls_ca_file={}", ca.0.display())
    } else {
        String::new()
    };
    let url = format!("iggy+tcp://user:secret@{address}?tls=true&{options}{ca_option}");
    let client = TcpClient::from_connection_string(&url).unwrap();
    let dialer = Dialer::Tcp(Arc::clone(&client.config));
    let (result, accepted) = timeout(Duration::from_secs(5), async {
        tokio::join!(dialer.dial(&address), async {
            let (stream, _) = listener.accept().await.unwrap();
            acceptor.accept(stream).await
        })
    })
    .await
    .expect("local TCP TLS handshake must finish within the test budget");
    assert_eq!(
        result.as_ref().map(|_| ()).map_err(Clone::clone),
        expected,
        "{url}"
    );
    assert_eq!(
        accepted.is_ok(),
        expected.is_ok(),
        "server handshake: {accepted:?}"
    );
}

#[tokio::test]
async fn connection_string_tls_trust_and_domain_reach_tcp_handshake() {
    handshake(
        "tls_validate_certificate=true&tls_domain=localhost",
        true,
        Ok(()),
    )
    .await;
    handshake("tls_validate_certificate=true", true, Ok(())).await;
    handshake(
        "tls_validate_certificate=true&tls_domain=localhost",
        false,
        Err(IggyError::CannotEstablishConnection),
    )
    .await;
    handshake(
        "tls_validate_certificate=true&tls_domain=other.example",
        true,
        Err(IggyError::CannotEstablishConnection),
    )
    .await;
    handshake(
        "tls_validate_certificate=false&tls_domain=other.example",
        false,
        Ok(()),
    )
    .await;
    handshake("tls_domain=localhost", true, Ok(())).await;
}

#[test]
fn malformed_tls_connection_strings_fail_before_client_creation() {
    for key in ["tls", "tls_validate_certificate"] {
        for value in [
            concat!("tu", "re"),
            "invalid",
            "yes",
            "1",
            "",
            "TRUE",
            "False",
        ] {
            assert!(matches!(
                TcpClient::from_connection_string(&format!(
                    "iggy+tcp://user:secret@127.0.0.1:8090?{key}={value}"
                )),
                Err(IggyError::InvalidConnectionString)
            ));
        }
    }
}

#[tokio::test]
async fn connection_string_invalid_ca_path_is_a_configuration_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let connection = ConnectionString::<TcpConnectionStringOptions>::new(&format!("iggy+tcp://user:secret@{address}?tls=true&tls_validate_certificate=true&tls_ca_file={}/Cargo.toml/ca.pem", env!("CARGO_MANIFEST_DIR"))).unwrap();
    let dialer = Dialer::Tcp(Arc::new(connection.into()));
    assert_eq!(
        dialer.dial(&address).await.err(),
        Some(IggyError::InvalidTlsCertificatePath)
    );
}

#[derive(Clone, Default)]
struct WarningCapture(Arc<std::sync::Mutex<Vec<String>>>);

#[derive(Default)]
struct WarningVisitor(String);

impl tracing::field::Visit for WarningVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.0 = value.to_owned();
        }
    }
}

impl tracing::Subscriber for WarningCapture {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::WARN
            && matches!(
                event.metadata().target(),
                "iggy::tcp::tcp_client" | "iggy::links::dial"
            )
        {
            assert_eq!(event.metadata().fields().len(), 1);
            let mut visitor = WarningVisitor::default();
            event.record(&mut visitor);
            self.0.lock().unwrap().push(visitor.0);
        }
    }

    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[test]
fn should_warn_only_when_tcp_tls_validation_is_disabled() {
    let capture = WarningCapture::default();
    let warnings = Arc::clone(&capture.0);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    crate::test_logs::keep_callsites_recordable();
    tracing::subscriber::with_default(capture, || {
        runtime.block_on(async {
            const EXPECTED_WARNING: &str = "TCP TLS certificate validation is disabled. \
                 The server identity will not be verified.";

            // Explicit certificate validation.
            handshake(
                "tls_validate_certificate=true&tls_domain=localhost",
                true,
                Ok(()),
            )
            .await;
            assert!(warnings.lock().unwrap().is_empty());

            // Default certificate validation.
            handshake("tls_domain=localhost", true, Ok(())).await;
            assert!(warnings.lock().unwrap().is_empty());

            // Explicitly disabled certificate validation.
            handshake(
                "tls_validate_certificate=false&tls_domain=localhost",
                false,
                Ok(()),
            )
            .await;
            assert_eq!(warnings.lock().unwrap().as_slice(), &[EXPECTED_WARNING]);

            // A separate client must emit its own warning.
            handshake(
                "tls_validate_certificate=false&tls_domain=localhost",
                false,
                Ok(()),
            )
            .await;
            assert_eq!(
                warnings.lock().unwrap().as_slice(),
                &[EXPECTED_WARNING, EXPECTED_WARNING]
            );

            // Plain TCP must not emit a TLS warning.
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let client = TcpClient::create(Arc::new(TcpClientConfig {
                tls_enabled: false,
                tls_validate_certificate: false,
                ..Default::default()
            }))
            .unwrap();
            let dialer = Dialer::Tcp(Arc::clone(&client.config));
            let (result, accepted) = tokio::join!(dialer.dial(&address), listener.accept());
            assert!(result.is_ok());
            assert!(accepted.is_ok());
            assert_eq!(warnings.lock().unwrap().len(), 2);
        });
    });
}

#[test]
fn given_shared_insecure_tls_config_when_creating_clients_should_warn_once_per_client() {
    let capture = WarningCapture::default();
    let warnings = Arc::clone(&capture.0);
    let config = Arc::new(TcpClientConfig {
        tls_enabled: true,
        tls_validate_certificate: false,
        ..Default::default()
    });

    crate::test_logs::keep_callsites_recordable();
    tracing::subscriber::with_default(capture, || {
        let first = TcpClient::create(Arc::clone(&config)).unwrap();
        assert_eq!(warnings.lock().unwrap().len(), 1);
        let second = TcpClient::create(Arc::clone(&config)).unwrap();
        assert_eq!(warnings.lock().unwrap().len(), 2);
        assert!(Arc::ptr_eq(&first.config, &second.config));
    });
}

#[test]
fn given_insecure_tls_client_when_redialing_replicas_should_not_repeat_warning() {
    let capture = WarningCapture::default();
    let warnings = Arc::clone(&capture.0);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    crate::test_logs::keep_callsites_recordable();
    tracing::subscriber::with_default(capture, || {
        runtime.block_on(async {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
            let server_config =
                rustls::ServerConfig::builder_with_provider(tls_crypto_provider().unwrap())
                    .with_safe_default_protocol_versions()
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(
                        vec![certified.cert.der().clone()],
                        PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der()).into(),
                    )
                    .unwrap();
            let acceptor = TlsAcceptor::from(Arc::new(server_config));
            let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let replica = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = primary.local_addr().unwrap().to_string();
            let client = TcpClient::from_connection_string(&format!(
                "iggy+tcp://user:secret@{address}?tls=true&tls_validate_certificate=false"
            ))
            .unwrap();
            let dialer = Dialer::Tcp(Arc::clone(&client.config));
            assert_eq!(warnings.lock().unwrap().len(), 1);

            for listener in [&primary, &replica, &primary, &replica] {
                let address = listener.local_addr().unwrap().to_string();
                let (result, accepted) = timeout(Duration::from_secs(5), async {
                    tokio::join!(dialer.dial(&address), async {
                        let (stream, _) = listener.accept().await.unwrap();
                        acceptor.accept(stream).await
                    })
                })
                .await
                .expect("local TCP TLS handshake must finish within the test budget");
                assert!(result.is_ok(), "client handshake: {result:?}");
                assert!(accepted.is_ok(), "server handshake: {accepted:?}");
                drop((result, accepted));
                assert_eq!(warnings.lock().unwrap().len(), 1);
            }
        });
    });
}
