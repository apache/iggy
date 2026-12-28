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

//! External auth callout of the HTTP login routes.

use crate::external_auth::{
    AccountRejection, CalloutGuard, CalloutRefusal, Credentials, ExternalAuthRequest,
    HTTP_TRANSPORT, ValidatedDecision, callout_external_auth, log_callout_refusal,
    resolve_username, validate_credential_size,
};
use crate::http::ClientAddr;
use crate::http::error::CustomError;
use crate::http::reply::login_error_to_iggy;
use crate::http::state::HttpInner;
use consensus::MetadataHandle;
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_common::IggyError;
use metadata::impls::metadata::StreamsFrontend;

/// Try external auth callout for an HTTP login whose credential has no local
/// match and, on success, resolve the returned username to a pre-provisioned
/// Iggy user. Only a primary that applied its inherited log calls out; any
/// other node answers retryable. The caller's local lookup and this check run
/// on shard 0 with no await between them, so they see the same user store.
pub(in crate::http) async fn external_auth_http_login(
    state: &HttpInner,
    credentials: Credentials<'_>,
    client_addr: &ClientAddr,
) -> Result<(u32, CredentialProof), CustomError> {
    let credential_type = credentials.credential_type();
    let rejection = login_error_to_iggy(&credentials.rejection());
    // The binary wire caps credentials below this limit, but an HTTP body
    // does not. Checked before the gate so that every node rejects an
    // oversized credential, and a backup does not answer it retryable.
    if let Err(error) = validate_credential_size(&credentials) {
        tracing::debug!(error = %error, "external auth callout refused");
        return Err(rejection.into());
    }

    if !state.shard.plane.metadata().is_applied_settled_primary() {
        log_callout_refusal(CalloutRefusal::NotPrimary, credential_type, None);
        return Err(CustomError::SilentTransientNotAccepted);
    }

    let ext_config = &state.server_config.external_auth;
    let slot = CalloutGuard::acquire(credential_type, ext_config.max_concurrent_callouts).map_err(
        |refusal| {
            log_callout_refusal(refusal, credential_type, None);
            CustomError::SilentTransientNotAccepted
        },
    )?;
    let client_address = client_addr.addr.to_string();
    let connection_id = uuid::Uuid::now_v7().to_string();
    let ext_request = ExternalAuthRequest {
        transport: HTTP_TRANSPORT,
        client_address: &client_address,
        connection_id: &connection_id,
        credentials,
    };

    let started_at_op = state.shard.plane.metadata().applied_frontier().get();
    let decision = callout_external_auth(ext_config, ext_request, slot)
        .await
        .map_err(|error| {
            tracing::warn!(error = %error, "external auth callout failed");
            if error.is_transient() {
                IggyError::TransientNotAccepted
            } else {
                rejection.clone()
            }
        })?;

    match decision {
        ValidatedDecision::Allow {
            username: ext_username,
        } => {
            let account = state
                .shard
                .plane
                .metadata()
                .mux_stm
                .users()
                .read(|users| resolve_username(users, &ext_username, started_at_op))
                .map_err(|reason| match reason {
                    AccountRejection::CredentialChanged => IggyError::TransientNotAccepted,
                    AccountRejection::NotFound
                    | AccountRejection::Root
                    | AccountRejection::Inactive
                    | AccountRejection::CriticalOptions => rejection,
                })?;
            Ok(account)
        }
        ValidatedDecision::Deny { reason } => {
            tracing::warn!(reason = %reason, "external auth denied login");
            Err(rejection.into())
        }
    }
}
