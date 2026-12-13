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

//! Shared TLS plumbing for the in-process TCP-TLS and WSS transports.
//!
//! Hosts the credentials newtypes, PEM loaders, and the idempotent
//! rustls/aws-lc-rs crypto provider initializer. The hand-rolled
//! `UnbufferedConnection` driver was retired in favour of `compio-tls`;
//! the per-transport handshake + steady-state pump now lives directly
//! in `transports/tcp_tls.rs` and `transports/wss.rs`.
//!
//! The builders share the process provider with the server bootstrap.
//! Standalone transports install aws-lc-rs if the host has not selected one.

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    ClientConfig, ConfigBuilder, DigitallySignedStruct, ServerConfig, SupportedProtocolVersion,
    WantsVerifier,
};
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::Arc;

/// ALPN protocol id for the replica plane.
///
/// Both replica TLS roles pin it, so a client-plane TLS endpoint
/// mistakenly pointed at the replica port fails ALPN negotiation
/// instead of reaching the replica handshake.
pub const REPLICA_ALPN: &[u8] = b"iggy-replica";

/// Both sides of a replica link require TLS 1.3.
pub const REPLICA_TLS_VERSIONS: &[&SupportedProtocolVersion] = &[&rustls::version::TLS13];

/// Local-end role on a TLS connection. Selects which rustls state
/// machine the per-transport handshake helper drives and is shared by
/// the in-process TCP-TLS and WSS transports.
pub enum TlsRole {
    /// Server side: drives the rustls server state machine against the
    /// supplied [`rustls::ServerConfig`].
    Server(Arc<rustls::ServerConfig>),
    /// Client side: drives the rustls client state machine against the
    /// supplied [`rustls::ClientConfig`] + a pre-validated server name.
    Client {
        /// Client-role rustls configuration.
        config: Arc<rustls::ClientConfig>,
        /// Server name presented in SNI and validated against the leaf
        /// certificate's SANs / CN. Owned `'static` because the
        /// `compio_tls::TlsConnector::connect` path retains it for the
        /// lifetime of the underlying rustls `ClientConnection`.
        server_name: ServerName<'static>,
    },
}

/// Server-side TLS credentials: a certificate chain and the matching
/// private key, both in DER form.
///
/// Construct via [`load_pem`] for production deployments or
/// [`self_signed_for_loopback`] for tests / local development.
pub struct TlsServerCredentials {
    /// Leaf certificate first, intermediates in order, root LAST or
    /// omitted (matches the on-wire order rustls expects).
    pub cert_chain: Vec<CertificateDer<'static>>,
    /// PKCS#8, RSA, or SEC1-encoded private key matching the leaf
    /// certificate's public key.
    pub key_der: PrivateKeyDer<'static>,
}

impl TlsServerCredentials {
    /// Build a client-facing listener with server authentication only.
    ///
    /// # Errors
    ///
    /// Returns the rustls error if the provider or credentials are incompatible.
    pub fn into_server_config(self) -> Result<ServerConfig, rustls::Error> {
        let mut config = server_config_builder(rustls::DEFAULT_VERSIONS)?
            .with_no_client_auth()
            .with_single_cert(self.cert_chain, self.key_der)?;
        // Client requests have not been audited for 0-RTT replay.
        config.max_early_data_size = 0;
        Ok(config)
    }
}

impl std::fmt::Debug for TlsServerCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Don't print key bytes. cert_chain is public material so
        // length is fine to disclose.
        f.debug_struct("TlsServerCredentials")
            .field("cert_chain_len", &self.cert_chain.len())
            .field("key_der", &"<redacted>")
            .finish()
    }
}

/// Load a server certificate chain + private key from on-disk PEM
/// files.
///
/// `cert_path` must contain one or more `BEGIN CERTIFICATE` blocks in
/// chain order (leaf first). `key_path` must contain a single
/// `BEGIN ... PRIVATE KEY` block (PKCS#8, RSA, or SEC1).
///
/// # Errors
///
/// Returns [`io::Error`] when either file cannot be read, the
/// certificate file contains no certificates, or the key file
/// contains no recognized private key.
pub fn load_pem(cert_path: &Path, key_path: &Path) -> io::Result<TlsServerCredentials> {
    // Name the path in the message: callers wrap this in an error that only
    // says which listener failed, so a bare NotFound leaves an operator who
    // left the path empty with nothing to act on.
    let cert_file = std::fs::File::open(cert_path).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "cannot open certificate file '{}': {error}",
                cert_path.display()
            ),
        )
    })?;
    let mut cert_reader = BufReader::new(cert_file);
    let cert_chain: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut cert_reader).collect::<Result<_, _>>()?;
    if cert_chain.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("no certificates found in {}", cert_path.display()),
        ));
    }

    let key_file = std::fs::File::open(key_path).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "cannot open private key file '{}': {error}",
                key_path.display()
            ),
        )
    })?;
    let mut key_reader = BufReader::new(key_file);
    let key_der = rustls_pemfile::private_key(&mut key_reader)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("no private key found in {}", key_path.display()),
        )
    })?;

    Ok(TlsServerCredentials {
        cert_chain,
        key_der,
    })
}

/// Generate a fresh self-signed certificate valid for `localhost`.
///
/// Intended for tests and local-only development. Production
/// deployments must call [`load_pem`] with credentials provisioned by
/// the operator's PKI.
///
/// # Panics
///
/// Panics if `rcgen` fails to generate a key pair. This indicates a
/// platform-level RNG failure and would not be a recoverable error
/// in any caller this helper is intended for (tests, dev loops).
#[must_use]
#[expect(
    clippy::expect_used,
    reason = "rcgen fails only when the platform RNG fails; the callers are tests and the boot \
              of a `self_signed` listener, where the panic stops the node before any traffic"
)]
pub fn self_signed_for_loopback() -> TlsServerCredentials {
    let (cert_chain, key_der) = server_common::generate_self_signed_certificate("localhost")
        .expect("rcgen self-signed certificate generation must not fail in test/dev paths");
    TlsServerCredentials {
        cert_chain,
        key_der,
    }
}

/// Load one or more PEM trust anchors from `ca_path` into a
/// [`rustls::RootCertStore`] for the replica dialer's certificate
/// verification.
///
/// # Errors
///
/// Returns [`io::Error`] when the file cannot be read, contains no
/// certificate, or none of the certificates parse as a trust anchor.
pub fn load_ca_pem(ca_path: &Path) -> io::Result<rustls::RootCertStore> {
    let ca_file = std::fs::File::open(ca_path)?;
    let mut ca_reader = BufReader::new(ca_file);
    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut ca_reader).collect::<Result<_, _>>()?;
    let mut roots = rustls::RootCertStore::empty();
    let (added, _skipped) = roots.add_parsable_certificates(certs);
    if added == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("no usable CA certificates found in {}", ca_path.display()),
        ));
    }
    Ok(roots)
}

/// A [`ServerCertVerifier`] that accepts ANY server certificate.
///
/// Exists solely for the replica plane's `cluster.tls.self_signed`
/// mode, where every node mints its own throwaway certificate and peer
/// authentication comes from the PSK handshake bound to the TLS channel
/// (not from PKI). Config validation rejects this mode without
/// `cluster.auth.enabled`; never wire it anywhere a certificate is the
/// only authentication.
///
/// Verifies against the workspace's aws-lc-rs provider: handshake signatures
/// are still validated (so the peer must hold the private key for
/// whatever certificate it presents), only chain / name verification is
/// skipped.
#[derive(Debug)]
pub struct AcceptAnyServerCert;

impl ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Install aws-lc-rs unless the process already has a crypto provider.
pub fn install_default_crypto_provider() {
    if CryptoProvider::get_default().is_none() {
        // A concurrent installer may win. Both builders use the installed provider.
        let _: Option<()> = rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
    }
}

/// Start a server configuration with the process crypto provider.
///
/// # Errors
///
/// Returns an error if the provider cannot support the requested versions.
pub fn server_config_builder(
    versions: &[&'static SupportedProtocolVersion],
) -> Result<ConfigBuilder<ServerConfig, WantsVerifier>, rustls::Error> {
    ServerConfig::builder_with_provider(crypto_provider()?).with_protocol_versions(versions)
}

/// Start a client configuration with the process crypto provider.
///
/// # Errors
///
/// Returns an error if the provider cannot support the requested versions.
pub fn client_config_builder(
    versions: &[&'static SupportedProtocolVersion],
) -> Result<ConfigBuilder<ClientConfig, WantsVerifier>, rustls::Error> {
    ClientConfig::builder_with_provider(crypto_provider()?).with_protocol_versions(versions)
}

fn crypto_provider() -> Result<Arc<CryptoProvider>, rustls::Error> {
    install_default_crypto_provider();
    CryptoProvider::get_default()
        .cloned()
        .ok_or_else(|| rustls::Error::General("no rustls crypto provider installed".to_owned()))
}

#[cfg(test)]
pub(super) mod test_support {
    use super::*;
    use rustls::RootCertStore;

    pub fn server_cfg() -> (Arc<ServerConfig>, Vec<CertificateDer<'static>>) {
        let creds = self_signed_for_loopback();
        let cert_chain = creds.cert_chain.clone();
        let cfg = creds.into_server_config().expect("server config");
        (Arc::new(cfg), cert_chain)
    }

    pub fn client_cfg_trusting(server_cert_chain: &[CertificateDer<'static>]) -> Arc<ClientConfig> {
        let mut roots = RootCertStore::empty();
        for cert in server_cert_chain {
            roots.add(cert.clone()).expect("add cert");
        }
        Arc::new(
            client_config_builder(rustls::DEFAULT_VERSIONS)
                .expect("client TLS versions")
                .with_root_certificates(roots)
                .with_no_client_auth(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{client_cfg_trusting, server_cfg};
    use super::*;
    use std::io::Write;
    use std::sync::Arc;

    #[test]
    fn pem_roundtrip_load_yields_usable_server_config() {
        // Generate a real cert/key pair via rcgen and serialise to PEM,
        // then verify load_pem reconstitutes credentials that build a
        // valid rustls::ServerConfig.
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("rcgen");
        let cert_pem = cert.cert.pem();
        let key_pem = cert.signing_key.serialize_pem();

        let cert_file = tempfile::NamedTempFile::new().expect("tempfile cert");
        let key_file = tempfile::NamedTempFile::new().expect("tempfile key");
        std::fs::File::create(cert_file.path())
            .unwrap()
            .write_all(cert_pem.as_bytes())
            .unwrap();
        std::fs::File::create(key_file.path())
            .unwrap()
            .write_all(key_pem.as_bytes())
            .unwrap();

        let loaded = load_pem(cert_file.path(), key_file.path()).expect("load_pem");
        assert_eq!(loaded.cert_chain.len(), 1);

        let config = loaded.into_server_config().expect("server credentials");
        assert_eq!(config.max_early_data_size, 0);
    }

    #[test]
    fn self_signed_validates_via_rustls_server_config() {
        let (server, cert_chain) = server_cfg();
        let client = client_cfg_trusting(&cert_chain);
        assert!(Arc::ptr_eq(
            server.crypto_provider(),
            client.crypto_provider()
        ));
    }

    #[test]
    fn crypto_provider_install_is_idempotent() {
        install_default_crypto_provider();
        let first = CryptoProvider::get_default().expect("the installer sets the default provider");
        install_default_crypto_provider();
        let second = CryptoProvider::get_default().expect("the default provider stays installed");
        assert!(Arc::ptr_eq(first, second));
    }

    #[test]
    fn load_pem_rejects_empty_cert_file() {
        let cert_file = tempfile::NamedTempFile::new().expect("tempfile cert");
        let key_file = tempfile::NamedTempFile::new().expect("tempfile key");
        // Both files exist but are empty.
        let err = load_pem(cert_file.path(), key_file.path()).expect_err("must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn load_pem_names_an_empty_certificate_path() {
        let err = load_pem(Path::new(""), Path::new("")).expect_err("must fail");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(
            err.to_string().contains("certificate file ''"),
            "an unset path must be visible in the message, got: {err}"
        );
    }

    #[test]
    fn load_pem_rejects_missing_key() {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("rcgen");
        let cert_pem = cert.cert.pem();
        let cert_file = tempfile::NamedTempFile::new().expect("tempfile cert");
        let key_file = tempfile::NamedTempFile::new().expect("tempfile key");
        std::fs::File::create(cert_file.path())
            .unwrap()
            .write_all(cert_pem.as_bytes())
            .unwrap();
        // Key file is empty.
        let err = load_pem(cert_file.path(), key_file.path()).expect_err("must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn given_ca_file_when_loading_should_accept_only_a_file_with_a_certificate() {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("rcgen");
        let ca_file = tempfile::NamedTempFile::new().expect("tempfile ca");
        std::fs::write(ca_file.path(), cert.cert.pem()).expect("write ca");
        let roots = load_ca_pem(ca_file.path()).expect("one trust anchor");
        assert_eq!(roots.len(), 1);

        let empty = tempfile::NamedTempFile::new().expect("tempfile empty");
        let err = load_ca_pem(empty.path()).expect_err("a file without a certificate");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn given_server_credentials_when_debug_formatted_should_redact_the_key() {
        let credentials = self_signed_for_loopback();
        assert_eq!(
            format!("{credentials:?}"),
            format!(
                "TlsServerCredentials {{ cert_chain_len: {}, key_der: \"<redacted>\" }}",
                credentials.cert_chain.len()
            )
        );
    }
}
