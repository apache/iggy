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

use configs::cluster::ClusterTlsConfig;
use configs::server::ServerConfig;
use message_bus::replica::auth::ReplicaAuth;
use message_bus::transports::tls::{
    AcceptAnyServerCert, REPLICA_ALPN, default_crypto_provider, load_ca_pem, load_pem,
};
use std::path::Path;
use std::sync::Arc;

/// Build the replica auth context from cluster config. Returns `None` when the
/// cluster or replica auth is disabled, keeping the handshake in legacy mode.
/// Only the derived MAC keys are carried onward in [`ReplicaAuth`]; the raw
/// secrets (masked in config logs via `config_env(secret)`) are read here only
/// to derive them. A non-empty `previous_shared_secret` opens the verify-only
/// rotation acceptance window (see the [`ReplicaAuth`] rustdoc for the rolling
/// rotation procedure). `ClusterConfig::validate` guarantees a non-empty
/// secret whenever both `cluster.enabled` and `cluster.auth.enabled` are set
/// (validate early-returns `Ok` while `cluster.enabled` is false).
pub fn load_replica_auth(config: &ServerConfig) -> Option<ReplicaAuth> {
    if !config.cluster.enabled || !config.cluster.auth.enabled {
        return None;
    }
    let auth = ReplicaAuth::new(config.cluster.auth.shared_secret.as_bytes());
    let previous_shared_secret = &config.cluster.auth.previous_shared_secret;
    if previous_shared_secret.is_empty() {
        return Some(auth);
    }
    Some(auth.with_previous_secret(previous_shared_secret.as_bytes()))
}

pub fn replica_tls_client(
    tls: &ClusterTlsConfig,
) -> Result<Arc<rustls::ClientConfig>, std::io::Error> {
    let builder = rustls::ClientConfig::builder_with_provider(default_crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(std::io::Error::other)?;
    let mut client = if tls.self_signed {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert))
            .with_no_client_auth()
    } else {
        let roots = load_ca_pem(Path::new(&tls.ca_file))?;
        let builder = builder.with_root_certificates(Arc::new(roots));
        if tls.voter_certificate_sha256.is_empty() {
            builder.with_no_client_auth()
        } else {
            let credentials = load_pem(Path::new(&tls.cert_file), Path::new(&tls.key_file))?;
            builder
                .with_client_auth_cert(credentials.cert_chain, credentials.key_der)
                .map_err(std::io::Error::other)?
        }
    };
    client.alpn_protocols = vec![REPLICA_ALPN.to_vec()];
    Ok(Arc::new(client))
}
