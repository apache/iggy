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

use iggy::prelude::{
    IdentityInfo as RustIdentityInfo, UserInfo as RustUserInfo,
    UserInfoDetails as RustUserInfoDetails, UserStatus as RustUserStatus,
};
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pyclass_enum, gen_stub_pymethods};

use crate::options::options_by_provenance;
use crate::permissions::Permissions;
use crate::user_headers::UserHeaders;

/// The status of a user account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[gen_stub_pyclass_enum]
#[pyclass(eq, from_py_object)]
pub enum UserStatus {
    /// The user account is active and can be used.
    Active,
    /// The user account is inactive and cannot be used.
    Inactive,
}

impl From<UserStatus> for RustUserStatus {
    fn from(status: UserStatus) -> Self {
        match status {
            UserStatus::Active => Self::Active,
            UserStatus::Inactive => Self::Inactive,
        }
    }
}

impl From<RustUserStatus> for UserStatus {
    fn from(status: RustUserStatus) -> Self {
        match status {
            RustUserStatus::Active => Self::Active,
            RustUserStatus::Inactive => Self::Inactive,
        }
    }
}

/// HTTP session token returned by login. Binary transports leave this unset.
#[gen_stub_pyclass]
#[pyclass]
pub struct TokenInfo {
    token: String,
    expiry: u64,
}

#[gen_stub_pymethods]
#[pymethods]
impl TokenInfo {
    /// The access token value. Present only after HTTP login.
    #[getter]
    pub fn token(&self) -> &str {
        &self.token
    }

    /// Unix-seconds expiry of the HTTP access token.
    #[getter]
    pub const fn expiry(&self) -> u64 {
        self.expiry
    }

    #[expect(
        clippy::unused_self,
        reason = "Python calls this redacted representation on a token instance"
    )]
    fn __repr__(&self) -> String {
        "TokenInfo(token=..., expiry=...)".to_owned()
    }
}

/// Identity returned by username/password login and PAT login.
#[gen_stub_pyclass]
#[pyclass]
pub struct IdentityInfo {
    inner: RustIdentityInfo,
}

impl From<RustIdentityInfo> for IdentityInfo {
    fn from(identity: RustIdentityInfo) -> Self {
        Self { inner: identity }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl IdentityInfo {
    /// The unique identifier (numeric) of the authenticated user.
    #[getter]
    pub const fn user_id(&self) -> u32 {
        self.inner.user_id
    }

    /// HTTP access token, or `None` on TCP/QUIC/WebSocket.
    #[getter]
    #[gen_stub(override_return_type(type_repr = "TokenInfo | None"))]
    pub fn access_token(&self) -> Option<TokenInfo> {
        self.inner.access_token.as_ref().map(|token| TokenInfo {
            token: token.token.clone(),
            expiry: token.expiry,
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "IdentityInfo(user_id={}, access_token=...)",
            self.inner.user_id
        )
    }
}

#[gen_stub_pyclass]
#[pyclass]
pub struct UserInfo {
    pub(crate) inner: RustUserInfo,
}

impl From<RustUserInfo> for UserInfo {
    fn from(user: RustUserInfo) -> Self {
        Self { inner: user }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl UserInfo {
    /// The unique identifier (numeric) of the user.
    #[getter]
    pub const fn id(&self) -> u32 {
        self.inner.id
    }

    /// The timestamp when the user was created, in microseconds since the Unix epoch.
    #[getter]
    pub fn created_at(&self) -> u64 {
        self.inner.created_at.as_micros()
    }

    /// The status of the user.
    #[getter]
    pub fn status(&self) -> UserStatus {
        self.inner.status.into()
    }

    /// The username of the user.
    #[getter]
    pub fn username(&self) -> String {
        self.inner.username.clone()
    }

    /// Options the creating client set explicitly. No user key exists yet,
    /// so this is empty unless a newer server added one.
    ///
    /// The same `dict[HeaderKey, HeaderValue]` that `ReceiveMessage.user_headers`
    /// returns, since options ride that codec.
    #[getter]
    pub fn options<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, UserHeaders>> {
        options_by_provenance(py, &self.inner.options, true)
    }

    /// Options the server resolved for the keys the client did not send.
    /// Same shape as `options`.
    #[getter]
    pub fn derived_options<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, UserHeaders>> {
        options_by_provenance(py, &self.inner.options, false)
    }
}

#[gen_stub_pyclass]
#[pyclass]
pub struct UserInfoDetails {
    pub(crate) inner: RustUserInfoDetails,
}

impl From<RustUserInfoDetails> for UserInfoDetails {
    fn from(user: RustUserInfoDetails) -> Self {
        Self { inner: user }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl UserInfoDetails {
    /// The unique identifier (numeric) of the user.
    #[getter]
    pub const fn id(&self) -> u32 {
        self.inner.id
    }

    /// The timestamp when the user was created, in microseconds since the Unix epoch.
    #[getter]
    pub fn created_at(&self) -> u64 {
        self.inner.created_at.as_micros()
    }

    /// The status of the user.
    #[getter]
    pub fn status(&self) -> UserStatus {
        self.inner.status.into()
    }

    /// The username of the user.
    #[getter]
    pub fn username(&self) -> String {
        self.inner.username.clone()
    }

    /// The permissions of the user, or `None` when the user has none assigned.
    #[getter]
    #[gen_stub(override_return_type(type_repr = "Permissions | None"))]
    pub fn permissions(&self) -> Option<Permissions> {
        self.inner.permissions.clone().map(Permissions::from)
    }

    /// Options the creating client set explicitly. No user key exists yet,
    /// so this is empty unless a newer server added one.
    ///
    /// The same `dict[HeaderKey, HeaderValue]` that `ReceiveMessage.user_headers`
    /// returns, since options ride that codec.
    #[getter]
    pub fn options<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, UserHeaders>> {
        options_by_provenance(py, &self.inner.options, true)
    }

    /// Options the server resolved for the keys the client did not send.
    /// Same shape as `options`.
    #[getter]
    pub fn derived_options<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, UserHeaders>> {
        options_by_provenance(py, &self.inner.options, false)
    }
}

/// A personal access token. The token value itself is returned only once,
/// when the token is created, so it is not part of this info.
#[derive(PartialEq, Eq)]
#[gen_stub_pyclass]
#[pyclass(eq, frozen)]
pub struct PersonalAccessTokenInfo {
    /// The unique name of the token.
    #[pyo3(get)]
    pub(crate) name: String,
    /// Expiry in microseconds since the Unix epoch, `None` for a token that never expires.
    #[pyo3(get)]
    pub(crate) expiry: Option<u64>,
}
