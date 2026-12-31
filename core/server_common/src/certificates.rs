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

/// Generates a self-signed certificate with an ECDSA P-256 key for the
/// given domain. Returns a tuple of (certificate chain, private key).
///
/// # Errors
///
/// Returns an error if `rcgen` cannot generate the certificate or if the
/// generated key is not a valid private key.
pub fn generate_self_signed_certificate(
    domain: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), Box<dyn std::error::Error>> {
    // Released SDKs that skip certificate verification on QUIC offer only
    // ECDSA P-256 signatures, so a key of another type fails their
    // handshake. rcgen 0.14.12 changed its default key to P-384.
    let signing_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let cert = CertificateParams::new(vec![domain.to_string()])?.self_signed(&signing_key)?;
    let key = PrivateKeyDer::try_from(signing_key.serialize_der())?;

    Ok((vec![cert.der().clone()], key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_domain_when_generating_a_self_signed_certificate_should_use_an_ecdsa_p256_key() {
        let (chain, key) = generate_self_signed_certificate("localhost").unwrap();

        let signing_key = KeyPair::try_from(key.secret_der()).unwrap();
        assert_eq!(signing_key.algorithm(), &PKCS_ECDSA_P256_SHA256);
        assert_eq!(chain.len(), 1);
    }
}
