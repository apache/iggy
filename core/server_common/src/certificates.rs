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

use rcgen::{CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// Generates a self-signed certificate for the given domain.
/// Returns a tuple of (certificate chain, private key).
///
/// # Errors
///
/// Returns an error if `rcgen` cannot generate the certificate or if the
/// generated key is not a valid private key.
pub fn generate_self_signed_certificate(
    domain: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), Box<dyn std::error::Error>> {
    // Older QUIC clients only advertise P-256. rcgen's default changed to P-384.
    let signing_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let cert = CertificateParams::new(vec![domain.to_string()])?.self_signed(&signing_key)?;
    let key = PrivateKeyDer::try_from(signing_key.serialize_der())?;

    Ok((vec![cert.into()], key))
}

#[cfg(test)]
mod tests {
    use super::generate_self_signed_certificate;
    use rustls::SignatureScheme;
    use rustls::crypto::aws_lc_rs::sign::any_supported_type;

    #[test]
    fn given_a_self_signed_server_when_a_client_offers_only_p256_should_find_a_signer() {
        let (_, key) = generate_self_signed_certificate("localhost").expect("server credentials");
        let signing_key = any_supported_type(&key).expect("rustls signing key");
        assert!(
            signing_key
                .choose_scheme(&[SignatureScheme::ECDSA_NISTP256_SHA256])
                .is_some(),
            "older QUIC clients only offer P-256"
        );
    }
}
