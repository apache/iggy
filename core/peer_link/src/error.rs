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

use iggy_binary_protocol::WireError;
use iggy_common::IggyError;
use std::io;
use std::path::PathBuf;

/// Why a call to the peer cluster did not return its reply.
///
/// The variants are the reactions a caller can take, so a caller matches on
/// the variant and never on the server code inside.
#[derive(Debug, Clone, thiserror::Error)]
pub enum LinkError {
    /// The peer refused the request before it took effect. The same request
    /// can go again to the same node after a pause.
    #[error("the peer did not take the request yet: {0}")]
    Transient(IggyError),
    /// The peer took the write but had not committed it when the call ended.
    /// It can still commit. The link sent it again under its first request
    /// id until the timeout, and only that replay is safe: a new call may
    /// apply the write twice.
    #[error("the peer took the write but did not commit it in time")]
    NotCommitted,
    /// The node is not the primary of the target. The link already forgot
    /// the route, so the next call asks for it again.
    #[error("the peer node is not the primary")]
    NotPrimary,
    /// The connection ended before the reply. A read can go again. A write
    /// may or may not have taken effect.
    #[error("the connection to the peer was lost")]
    ConnectionLost,
    /// No reply within the timeout. As with [`Self::ConnectionLost`], a write
    /// may or may not have taken effect.
    #[error("no reply from the peer in time")]
    Timeout,
    /// No node of the peer cluster takes a connection now. The link dials
    /// again after its backoff.
    #[error("no node of the peer cluster is reachable")]
    Unreachable,
    /// The partition is not the one the request named: it was deleted and
    /// created again, so its offsets start over.
    #[error("the partition history is not the one the request named")]
    Fenced,
    /// The reply of a fetch carried no section for the partition, because
    /// the peer read nothing of it: the partition held no committed message
    /// at the start within the wait, the messages of another partition ended
    /// the wait first, the budgets of the fetch left it for a later one while
    /// another partition was read, its partition could not serve the
    /// stored-offset read of a `Next` start yet, or the read before it in its
    /// chain did not answer in time. A partition that cannot serve a read
    /// with a start answers with an error instead. So only for a read named
    /// by offset, alone in its request, does it tell that the partition holds
    /// nothing at the start.
    #[error("the peer read nothing of the partition")]
    NotRead,
    /// The link was bound to a session it no longer holds, so it sent
    /// nothing. The caller checks the peer again in the new session.
    #[error("the link no longer holds the session the call was bound to")]
    SessionChanged,
    /// The peer refused the credentials, or the user may not do this.
    #[error("the peer refused the credentials or the permission: {0}")]
    Permission(IggyError),
    /// The peer rejected the request for good.
    #[error("the peer rejected the request: {0}")]
    Rejected(IggyError),
    /// The peer sent bytes that are not a valid reply. The link closed the
    /// connection.
    #[error("the peer sent a malformed reply: {0}")]
    Protocol(WireError),
    /// The link did not send the request: the peer would refuse its limits.
    #[error("invalid request: {0}")]
    InvalidRequest(WireError),
    /// The link could not initialize with the supplied settings.
    #[error("invalid link settings: {0}")]
    Settings(#[from] SettingsError),
}

impl LinkError {
    /// Whether the same call can succeed later without a change by the caller.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Transient(_)
                | Self::NotCommitted
                | Self::NotPrimary
                | Self::ConnectionLost
                | Self::Timeout
                | Self::Unreachable
                | Self::NotRead
                | Self::SessionChanged
        )
    }

    /// Whether a write that failed this way may have taken effect on the peer.
    #[must_use]
    pub const fn outcome_unknown(&self) -> bool {
        matches!(
            self,
            Self::NotCommitted | Self::ConnectionLost | Self::Timeout
        )
    }

    pub(crate) fn malformed(reason: &'static str) -> Self {
        Self::Protocol(WireError::Validation(reason.into()))
    }
}

impl From<IggyError> for LinkError {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "peer errors without a specific link reaction are returned as rejections"
    )]
    fn from(error: IggyError) -> Self {
        match error {
            IggyError::TransientNotCommitted => Self::NotCommitted,
            IggyError::TransientNotAccepted
            | IggyError::DeferredPollCapacityExceeded
            | IggyError::LifecycleBusy => Self::Transient(error),
            IggyError::NotPrimary => Self::NotPrimary,
            IggyError::HistoryUnavailable => Self::Fenced,
            IggyError::Unauthenticated
            | IggyError::Unauthorized
            | IggyError::InvalidCredentials
            | IggyError::UserInactive
            | IggyError::InvalidPersonalAccessToken
            | IggyError::PersonalAccessTokenExpired(..) => Self::Permission(error),
            _ => Self::Rejected(error),
        }
    }
}

impl From<WireError> for LinkError {
    fn from(error: WireError) -> Self {
        Self::Protocol(error)
    }
}

/// Settings the link cannot start with.
#[derive(Debug, Clone, thiserror::Error)]
pub enum SettingsError {
    /// No TCP seed address was supplied.
    #[error("no peer address")]
    NoAddresses,
    /// The named timeout, backoff or request limit was zero.
    #[error("{0} must not be zero")]
    ZeroLimit(&'static str),
    /// The maximum reconnect delay is below the initial delay.
    #[error("reconnect_backoff_max is below reconnect_backoff")]
    BackoffRange,
    /// The link could not load its configured trust roots.
    #[error("cannot read the certificate authorities in {path}: {kind}")]
    CaFile {
        /// The configured certificate authority file.
        path: PathBuf,
        /// The file or certificate decoding error category.
        kind: io::ErrorKind,
    },
    /// The name used for certificate verification is invalid.
    #[error("{0} is not a valid TLS server name")]
    InvalidDomain(String),
    /// The crypto provider supports none of the default TLS versions.
    #[error("cannot configure TLS: {0}")]
    TlsConfig(rustls::Error),
    /// The credentials could not be encoded in a sign-in request.
    #[error("invalid credentials: {0}")]
    Credentials(IggyError),
    /// The operating system could not supply randomness for the session.
    #[error("the secure random source failed")]
    RandomSource,
}
