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

use rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// Generates a self-signed certificate for the given domain.
/// Returns a tuple of (certificate chain, private key).
///
/// # Errors
///
/// Returns an error if `rcgen` cannot generate the key or certificate.
pub fn generate_self_signed_certificate(
    domain: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), Box<dyn std::error::Error>> {
    // Older Rust QUIC clients only advertise P-256 for self-signed servers.
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)?;
    let cert = rcgen::CertificateParams::new(vec![domain.to_owned()])?.self_signed(&key)?;
    Ok((vec![cert.into()], key.into()))
}
