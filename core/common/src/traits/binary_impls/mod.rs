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

mod cluster;
mod consumer_groups;
mod consumer_offsets;
mod messages;
mod partitions;
mod personal_access_tokens;
mod segments;
mod streams;
mod system;
mod topics;
mod users;

pub use messages::{
    BinarySendPartitioning, SendTransforms, decode_send_confirmations, fetch_binary_messages,
    look_up_partition_count, preferred_send_partitions, select_counted_partition,
    select_send_partition, send_binary_messages,
};
pub use messages::{group_cache_key, sync_group_assignment};

use crate::IggyError;
use crate::OptionsPatch;
use crate::http::users::defaults::{
    MAX_PASSWORD_LENGTH, MAX_USERNAME_LENGTH, MIN_PASSWORD_LENGTH, MIN_USERNAME_LENGTH,
};
use crate::{
    BinaryClient, ClientState, Credentials, IdentityInfo, NamedPageQuery, Page, PageQuery,
    binary_operation_deadline, with_binary_deadline, with_binary_lineage,
};
use bytes::Bytes;
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::codes::{
    LOGIN_REGISTER_CODE, LOGIN_REGISTER_WITH_PAT_CODE, UPDATE_RESOURCE_CODE,
};
use iggy_binary_protocol::requests::system::{ResourceTarget, UpdateResourceRequest};
use iggy_binary_protocol::requests::users::login_register::BindSecret;
use iggy_binary_protocol::requests::users::{LoginRegisterRequest, LoginRegisterWithPatRequest};
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::{
    ClientVersionInfo, IGGY_PROTOCOL_VERSION, MAX_WIRE_NAME_LENGTH, ROUTES_BY_EPOCH, WireDecode,
    WireName,
};
use secrecy::ExposeSecret;
use tokio::time::timeout_at;

/// Reads a whole list as one call, as the one request before paging did. Every
/// page keeps the caller sign-in and the budget that the walk started with, so
/// a caller sign-in between two pages ends the walk.
async fn read_whole_list<B, T, F, Fut>(client: &B, read_page: F) -> Result<Vec<T>, IggyError>
where
    B: BinaryClient + ?Sized,
    F: FnMut(NamedPageQuery) -> Fut,
    Fut: Future<Output = Result<Page<T>, IggyError>>,
{
    with_binary_lineage(
        client.operation_lineage(),
        with_binary_deadline(
            binary_operation_deadline(),
            NamedPageQuery::from(PageQuery::whole_list()).read_to_end(read_page),
        ),
    )
    .await
}

/// Send one `UpdateResource` patch for `target`.
async fn update_resource<B: BinaryClient + ?Sized>(
    client: &B,
    target: ResourceTarget,
    patch: OptionsPatch,
) -> Result<(), IggyError> {
    let _: Bytes = client
        .send_raw_with_response(
            UPDATE_RESOURCE_CODE,
            UpdateResourceRequest {
                target,
                reset: patch.reset,
                options: patch.set,
            }
            .to_bytes(),
        )
        .await?;
    Ok(())
}

/// SDK identifier sent in the login-register version prefix. Foreign SDKs
/// send their own (e.g. `go-sdk`) once they adopt VSR framing.
pub const RUST_SDK_NAME: &str = "rust-sdk";

/// Version prefix for both login-register request shapes and `BindSession`.
///
/// `sdk_version` comes from [`crate::VsrSessionControl::sdk_version`] so it is
/// the SDK crate's version, not this crate's. The Rust SDK reads partition
/// routes with their epoch, so it declares `ROUTES_BY_EPOCH`.
///
/// # Errors
///
/// [`IggyError::InvalidFormat`] when `sdk_version` is empty or longer than
/// 255 bytes.
///
/// # Panics
///
/// If `RUST_SDK_NAME` is not 1 to 255 bytes long. It is a constant within
/// that range.
#[expect(
    clippy::expect_used,
    reason = "RUST_SDK_NAME is a constant of 1 to 255 bytes, the range WireName takes"
)]
pub fn rust_sdk_version_info(sdk_version: &str) -> Result<ClientVersionInfo, IggyError> {
    Ok(ClientVersionInfo {
        protocol_version: IGGY_PROTOCOL_VERSION | ROUTES_BY_EPOCH,
        sdk_name: WireName::new(RUST_SDK_NAME).expect("RUST_SDK_NAME is 1-255 bytes"),
        sdk_version: WireName::new(sdk_version).map_err(|_| IggyError::InvalidFormat)?,
    })
}

/// The code and the body of a sign-in with `credentials`. The credentials
/// pass the bounds that the server enforces, so a long password cannot break
/// a length prefix on the wire.
#[doc(hidden)]
pub fn sign_in_request(
    credentials: &Credentials,
    version_info: ClientVersionInfo,
    bind_secret: BindSecret,
) -> Result<(u32, Bytes), IggyError> {
    match credentials {
        Credentials::UsernamePassword(username, password) => {
            validate_username(username)?;
            validate_password(password.expose_secret())?;
            let request = LoginRegisterRequest {
                version_info,
                bind_secret,
                username: WireName::new(username).map_err(|_| IggyError::InvalidFormat)?,
                password: password.clone(),
                client_context: None,
            };
            Ok((LOGIN_REGISTER_CODE, request.to_bytes()))
        }
        Credentials::PersonalAccessToken(token) => {
            validate_token(token.expose_secret())?;
            let request = LoginRegisterWithPatRequest {
                version_info,
                bind_secret,
                token: token.clone(),
                client_context: None,
            };
            Ok((LOGIN_REGISTER_WITH_PAT_CODE, request.to_bytes()))
        }
    }
}

/// Signs in with `credentials` once any session of the connection is
/// released. The caller validates them first, so invalid credentials leave
/// the live session alone.
#[doc(hidden)]
pub async fn binary_sign_in<B: BinaryClient>(
    client: &B,
    credentials: Credentials,
) -> Result<IdentityInfo, IggyError> {
    logout_before_relogin(client).await?;
    let fence = client.session_fence();
    let (code, payload) = sign_in_request(
        &credentials,
        client.sdk_version_info()?,
        client.session_bind_secret().await?,
    )?;
    let response = client.send_raw_with_response(code, payload).await?;
    let wire_resp = decode_response::<LoginRegisterResponse>(&response)?;
    client.bind_vsr_session_at(fence, wire_resp.session).await?;
    tracing::debug!(
        server_version = %wire_resp.server_version,
        server_protocol_version = wire_resp.server_protocol_version,
        "authenticated against iggy server"
    );
    client
        .finish_sign_in(credentials, wire_resp.user_id)
        .await?;
    Ok(IdentityInfo {
        user_id: wire_resp.user_id,
        access_token: None,
    })
}

/// Prepare the connection before login, then release any existing session.
///
/// The server binds a connection to one `(client, session)` and resolves the
/// acting user from that binding, not the wire header. A re-login on a still-
/// bound connection is served as an idempotent replay that keeps the old
/// identity, so switching users on a live connection requires logging out
/// first: the committed Logout unbinds the connection cluster-wide, so the
/// following Register takes the full register path and rebinds the newly
/// authenticated user. Connection establishment shares the login deadline and
/// finishes before the caller captures the session fence.
///
/// If the logout returns [`IggyError::Unauthenticated`], or returns
/// [`IggyError::TransientNotCommitted`] after the local session has already
/// been reset, the old session is treated as gone and the connection is
/// prepared again so the new login proceeds with one `Register`.
pub async fn logout_before_relogin<B: BinaryClient>(client: &B) -> Result<(), IggyError> {
    prepare_sign_in_with_deadline(client).await?;
    if client.get_state().await == ClientState::Authenticated
        || client.session_identity().await.is_ok()
    {
        match users::logout(client, true).await {
            Ok(()) => {}
            Err(IggyError::Unauthenticated) => {
                if client.session_identity().await.is_ok() {
                    client.finish_sign_out(true).await?;
                }
                prepare_sign_in_with_deadline(client).await?;
            }
            Err(IggyError::TransientNotCommitted) if client.session_identity().await.is_err() => {
                prepare_sign_in_with_deadline(client).await?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

async fn prepare_sign_in_with_deadline<B: BinaryClient>(client: &B) -> Result<(), IggyError> {
    timeout_at(crate::binary_operation_deadline(), client.prepare_sign_in())
        .await
        .map_err(|_| IggyError::TransientNotAccepted)?
}

/// Same bounds and error every server (HTTP and binary) enforces, applied
/// before encoding so an oversized password can never desync the u8 length
/// prefix on the wire.
pub fn validate_password(password: &str) -> Result<(), IggyError> {
    if !(MIN_PASSWORD_LENGTH..=MAX_PASSWORD_LENGTH).contains(&password.len()) {
        return Err(IggyError::InvalidPassword);
    }
    Ok(())
}

/// Same bounds and error the servers enforce for usernames, applied before
/// encoding so an oversized username can never desync the wire name prefix.
pub fn validate_username(username: &str) -> Result<(), IggyError> {
    if !(MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&username.len()) {
        return Err(IggyError::InvalidUsername);
    }
    Ok(())
}

/// The request stores a `SecretString` rather than a `WireName`, so the
/// `WireName` bounds are enforced here to keep the u8 length prefix
/// consistent with the realized bytes.
pub const fn validate_token(token: &str) -> Result<(), IggyError> {
    if token.is_empty() || token.len() > MAX_WIRE_NAME_LENGTH {
        return Err(IggyError::InvalidFormat);
    }
    Ok(())
}

/// Decode a wire response, logging the error details before converting to `IggyError`.
pub fn decode_response<T: WireDecode>(response: &[u8]) -> Result<T, IggyError> {
    T::decode_from(response).map_err(|e| {
        tracing::warn!("failed to decode {}: {e}", std::any::type_name::<T>());
        IggyError::InvalidFormat
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_password_enforces_server_bounds() {
        assert!(validate_password(&"a".repeat(MIN_PASSWORD_LENGTH - 1)).is_err());
        assert!(validate_password(&"a".repeat(MIN_PASSWORD_LENGTH)).is_ok());
        assert!(validate_password(&"a".repeat(MAX_PASSWORD_LENGTH)).is_ok());
        assert!(validate_password(&"a".repeat(MAX_PASSWORD_LENGTH + 1)).is_err());
    }

    #[test]
    fn validate_username_enforces_server_bounds() {
        assert!(validate_username(&"a".repeat(MIN_USERNAME_LENGTH - 1)).is_err());
        assert!(validate_username(&"a".repeat(MIN_USERNAME_LENGTH)).is_ok());
        assert!(validate_username(&"a".repeat(MAX_USERNAME_LENGTH)).is_ok());
        assert!(validate_username(&"a".repeat(MAX_USERNAME_LENGTH + 1)).is_err());
    }
}
