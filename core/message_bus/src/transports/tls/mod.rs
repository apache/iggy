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
//! Hosts the credentials newtypes, PEM loaders, the idempotent
//! rustls/aws-lc-rs crypto provider initializer, the shared TLS
//! handshake helper (`handshake`), and the read and write buffers of
//! a TLS stream. The steady-state pumps live in `transports/tcp_tls.rs`
//! and `transports/ws.rs` (shared by WS and WSS).
//!
//! # Why an explicit `install_default_crypto_provider`
//!
//! The rustls configs of the workspace use the process-wide crypto
//! provider. The workspace uses `aws-lc-rs`, so the provider is
//! `rustls::crypto::aws_lc_rs::default_provider()`.
//! [`server_config_builder`] and [`client_config_builder`] give that
//! provider to rustls explicitly. Multiple call sites (transports,
//! tests, the server bootstrap) may attempt to install it; the wrapper
//! here is idempotent and safe under races between concurrent
//! first-use sites.

use compio::io::compat::AsyncStream;
use compio::net::TcpStream;
use compio::tls::{TlsAcceptor, TlsConnector, TlsStream};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{
    CertificateError, ConfigBuilder, DigitallySignedStruct, DistinguishedName, SignatureScheme,
    WantsVerifier,
};
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::{Arc, LazyLock};
use x509_parser::prelude::{FromDer, X509Certificate};

/// ALPN protocol id for the replica plane.
///
/// Both replica TLS roles pin it, so a client-plane TLS endpoint
/// mistakenly pointed at the replica port fails ALPN negotiation
/// instead of reaching the replica handshake.
pub const REPLICA_ALPN: &[u8] = b"iggy-replica";

/// Local-end role on a TLS connection. Selects which rustls state
/// machine `handshake` drives and is shared by the in-process TCP-TLS
/// and WSS transports.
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
/// [`rustls::RootCertStore`], for the replica dialer's certificate
/// verification and for [`client_cert_verifier`].
///
/// # Errors
///
/// Returns [`io::Error`] when the file cannot be read, contains no
/// certificate, or none of the certificates parse as a trust anchor.
pub fn load_ca_pem(ca_path: &Path) -> io::Result<rustls::RootCertStore> {
    // Names the path for the same reason as `load_pem`: the caller's error
    // says only which listener failed.
    let ca_file = std::fs::File::open(ca_path).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("cannot open CA file '{}': {error}", ca_path.display()),
        )
    })?;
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

/// Whether a TLS listener lets a client connect without a certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientCertPolicy {
    /// A client may present a certificate. One that fails verification ends
    /// the handshake, and a client with none connects.
    Optional,
    /// A client without a verifying certificate cannot connect.
    Required,
}

/// Build the verifier of a TLS listener that asks its clients for a
/// certificate.
///
/// A certificate is accepted when its chain ends in `roots`, it is inside
/// its validity period, it may be used for client authentication and, if it
/// declares Key Usage, that includes `digitalSignature`, and the client
/// proves that it holds the private key during the handshake. Revocation is
/// not checked.
///
/// # Errors
///
/// Returns [`io::Error`] when `roots` is empty or the provider cannot verify
/// any signature scheme.
pub fn client_cert_verifier(
    roots: rustls::RootCertStore,
    policy: ClientCertPolicy,
) -> io::Result<Arc<dyn ClientCertVerifier>> {
    let builder =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), default_crypto_provider());
    let builder = match policy {
        ClientCertPolicy::Required => builder,
        ClientCertPolicy::Optional => builder.allow_unauthenticated(),
    };
    let inner = builder.build().map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("client certificate verifier build failed: {error}"),
        )
    })?;
    Ok(Arc::new(SigningKeyUsageVerifier { inner }))
}

/// Adds the Key Usage check that [`WebPkiClientVerifier`] leaves out. A TLS
/// client signs the handshake with its key, so RFC 5280 section 4.2.1.12
/// requires `digitalSignature` of a certificate that declares Key Usage.
/// `clientAuth` in Extended Key Usage does not stand in for it.
#[derive(Debug)]
struct SigningKeyUsageVerifier {
    inner: Arc<dyn ClientCertVerifier>,
}

impl ClientCertVerifier for SigningKeyUsageVerifier {
    fn offer_client_auth(&self) -> bool {
        self.inner.offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        self.inner.client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.inner.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let verified = self
            .inner
            .verify_client_cert(end_entity, intermediates, now)?;
        let (_, certificate) = X509Certificate::from_der(end_entity.as_ref())
            .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
        let key_usage = certificate
            .key_usage()
            .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
        if key_usage.is_some_and(|extension| !extension.value.digital_signature()) {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::InvalidPurpose,
            ));
        }
        Ok(verified)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        self.inner.requires_raw_public_keys()
    }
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
        rustls::crypto::verify_tls12_signature(message, cert, dss, &SIGNATURE_ALGORITHMS)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &SIGNATURE_ALGORITHMS)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        SIGNATURE_ALGORITHMS.supported_schemes()
    }
}

/// Signature algorithms for [`AcceptAnyServerCert`]. They come from aws-lc-rs
/// and not from the process default, which another crate can set first. Cached,
/// because `default_provider()` builds a whole provider on each call.
static SIGNATURE_ALGORITHMS: LazyLock<WebPkiSupportedAlgorithms> = LazyLock::new(|| {
    rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms
});

/// Install the rustls/aws-lc-rs crypto provider as the process-wide
/// default. Idempotent and safe to call from multiple sites.
///
/// Dependencies that build their own rustls configs read the process
/// default. This helper centralises the install so transports, tests,
/// and the server bootstrap converge on the same provider without
/// per-call-site `let _ = ...install_default()`.
pub fn install_default_crypto_provider() {
    // Race-safe: rustls's `install_default` returns Err if a provider
    // is already installed (either by us on a prior call or by another
    // crate in the workspace). Either outcome is a successful no-op
    // for the caller.
    let _: Option<()> = rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .ok();
}

/// The process-wide crypto provider. Installs the rustls/aws-lc-rs
/// provider first when no provider is set.
#[must_use]
pub fn default_crypto_provider() -> Arc<CryptoProvider> {
    install_default_crypto_provider();
    // The install above always leaves a default, so the fallback only
    // spares callers a panic path.
    CryptoProvider::get_default().map_or_else(
        || Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        Arc::clone,
    )
}

/// Starts a [`rustls::ServerConfig`] with [`default_crypto_provider`] and
/// the safe default protocol versions of rustls.
///
/// # Errors
///
/// Returns [`rustls::Error`] when the provider supports none of the safe
/// default protocol versions.
pub fn server_config_builder()
-> Result<ConfigBuilder<rustls::ServerConfig, WantsVerifier>, rustls::Error> {
    rustls::ServerConfig::builder_with_provider(default_crypto_provider())
        .with_safe_default_protocol_versions()
}

/// Starts a [`rustls::ClientConfig`] with [`default_crypto_provider`] and
/// the safe default protocol versions of rustls.
///
/// # Errors
///
/// Returns [`rustls::Error`] when the provider supports none of the safe
/// default protocol versions.
pub fn client_config_builder()
-> Result<ConfigBuilder<rustls::ClientConfig, WantsVerifier>, rustls::Error> {
    rustls::ClientConfig::builder_with_provider(default_crypto_provider())
        .with_safe_default_protocol_versions()
}

/// Size of the read buffer and of the write buffer between a TLS stream and
/// its socket.
///
/// A full TLS record has 16 KiB. With the 8 KiB default of compio, every
/// record costs one socket write and two reads. Every TCP-TLS and WSS client
/// connection and every replica link with TLS allocates both buffers before
/// its handshake and keeps them until it closes, so it holds up to 128 KiB
/// after a burst.
const TLS_BUFFER_SIZE: usize = 64 * 1024;

/// Put the read and write buffers of a TLS stream around its socket.
pub(crate) fn with_tls_buffers(stream: TcpStream) -> AsyncStream<TcpStream> {
    AsyncStream::with_capacity(TLS_BUFFER_SIZE, stream)
}

/// Run the role-specific rustls handshake on `stream` with [`with_tls_buffers`]
/// and return the encrypted [`TlsStream`].
pub(in crate::transports) async fn handshake(
    role: TlsRole,
    stream: TcpStream,
) -> io::Result<TlsStream<TcpStream>> {
    match role {
        TlsRole::Server(cfg) => {
            TlsAcceptor::from(cfg)
                .accept_compat(with_tls_buffers(stream))
                .await
        }
        TlsRole::Client {
            config,
            server_name,
        } => {
            let domain = server_name.to_str();
            TlsConnector::from(config)
                .connect_compat(&domain, with_tls_buffers(stream))
                .await
        }
    }
}

/// Shared self-signed TLS configs for transport unit tests.
#[cfg(test)]
pub(in crate::transports) mod test_support {
    use super::{client_config_builder, self_signed_for_loopback, server_config_builder};
    use rustls::RootCertStore;
    use rustls::pki_types::CertificateDer;
    use std::sync::Arc;

    pub fn server_cfg() -> (Arc<rustls::ServerConfig>, Vec<CertificateDer<'static>>) {
        let creds = self_signed_for_loopback();
        let cert_chain = creds.cert_chain.clone();
        let mut cfg = server_config_builder()
            .expect("server config builder")
            .with_no_client_auth()
            .with_single_cert(cert_chain.clone(), creds.key_der)
            .expect("server config");
        cfg.max_early_data_size = 0;
        (Arc::new(cfg), cert_chain)
    }

    pub fn client_cfg_trusting(
        server_cert_chain: &[CertificateDer<'static>],
    ) -> Arc<rustls::ClientConfig> {
        let mut roots = RootCertStore::empty();
        for cert in server_cert_chain {
            roots.add(cert.clone()).expect("add cert");
        }
        Arc::new(
            client_config_builder()
                .expect("client config builder")
                .with_root_certificates(Arc::new(roots))
                .with_no_client_auth(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::RootCertStore;
    use rustls::crypto::CryptoProvider;
    use std::io::Write;
    use std::sync::Arc;

    #[test]
    fn pem_roundtrip_load_yields_usable_server_config() {
        install_default_crypto_provider();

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

        let _server_cfg = server_config_builder()
            .expect("server config builder")
            .with_no_client_auth()
            .with_single_cert(loaded.cert_chain, loaded.key_der)
            .expect("ServerConfig::with_single_cert");
    }

    #[test]
    fn self_signed_validates_via_rustls_server_config() {
        install_default_crypto_provider();

        let creds = self_signed_for_loopback();
        let _server_cfg = server_config_builder()
            .expect("server config builder")
            .with_no_client_auth()
            .with_single_cert(creds.cert_chain.clone(), creds.key_der)
            .expect("ServerConfig builds from self-signed cert");

        // Same cert must be installable into a client RootCertStore for
        // the test client side to dial in.
        let mut roots = RootCertStore::empty();
        roots
            .add(creds.cert_chain[0].clone())
            .expect("RootCertStore::add");
        let _client_cfg = client_config_builder()
            .expect("client config builder")
            .with_root_certificates(Arc::new(roots))
            .with_no_client_auth();
    }

    #[test]
    fn given_no_trust_anchors_when_building_a_client_cert_verifier_should_fail() {
        install_default_crypto_provider();

        for policy in [ClientCertPolicy::Optional, ClientCertPolicy::Required] {
            let error = client_cert_verifier(RootCertStore::empty(), policy)
                .expect_err("a verifier without trust anchors would refuse every client");
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn given_a_missing_ca_file_when_loading_trust_anchors_should_name_the_path() {
        let error = load_ca_pem(Path::new("/nonexistent/iggy-ca.pem"))
            .expect_err("a missing file cannot hold trust anchors");

        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert!(error.to_string().contains("/nonexistent/iggy-ca.pem"));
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
