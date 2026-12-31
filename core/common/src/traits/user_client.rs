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

use crate::{
    Identifier, IdentityInfo, IggyError, NamedPageQuery, Page, Permissions, UserCreateOptions,
    UserInfo, UserInfoDetails, UserStatus, UserUpdateOptions,
};
use async_trait::async_trait;

/// This trait defines the methods to interact with the user module.
#[async_trait]
#[whichever::dispatchable]
pub trait UserClient {
    /// Get the info about a specific user by unique ID or username.
    ///
    /// Authentication is required, and the permission to read the users, unless the provided user ID is the same as the authenticated user.
    async fn get_user(&self, user_id: &Identifier) -> Result<Option<UserInfoDetails>, IggyError>;
    /// Get the info about all the users, in id order.
    ///
    /// The list is read page by page, so it is not one consistent read. A user
    /// that someone creates or deletes during the read can appear or not
    /// appear.
    /// A server that answers a page with the cursor it was sent fails the read
    /// with `IggyError::InvalidFormat`.
    ///
    /// Authentication is required, and the permission to read the users.
    async fn get_users(&self) -> Result<Vec<UserInfo>, IggyError>;
    /// One page of the users. Read the next page with
    /// [`NamedPageQuery::next`] until the page has no `next`.
    ///
    /// Authentication is required, and the permission to read the users.
    async fn get_users_page(&self, query: &NamedPageQuery) -> Result<Page<UserInfo>, IggyError>;
    /// Create a new user.
    ///
    /// Authentication is required, and the permission to manage the users.
    ///
    /// Every stream and topic that `permissions` grants on must exist. If one
    /// does not, a binary transport returns `IggyError::StreamIdNotFound` or
    /// `IggyError::TopicIdNotFound`, and `HttpClient` returns
    /// `IggyError::ResourceNotFound`. Binary refusals carry only the error code,
    /// so their decoded identifier is a placeholder (zero), not the missing
    /// resource ID. A delete of a stream or topic removes every grant on it.
    async fn create_user(
        &self,
        username: &str,
        password: &str,
        status: UserStatus,
        permissions: Option<Permissions>,
        options: &UserCreateOptions,
    ) -> Result<UserInfoDetails, IggyError>;
    /// Delete a user by unique ID or username.
    ///
    /// Authentication is required, and the permission to manage the users.
    async fn delete_user(&self, user_id: &Identifier) -> Result<(), IggyError>;
    /// Patch a user by unique ID or username: rename it, change its status or
    /// its options. Keys `options` leaves out keep their values.
    ///
    /// Authentication is required, and the permission to manage the users.
    async fn update_user(
        &self,
        user_id: &Identifier,
        options: &UserUpdateOptions,
    ) -> Result<(), IggyError>;
    /// Update the permissions of a user by unique ID or username.
    ///
    /// Authentication is required, and the permission to manage the users.
    ///
    /// Every stream and topic that `permissions` grants on must exist, with the
    /// same errors as `create_user`.
    async fn update_permissions(
        &self,
        user_id: &Identifier,
        permissions: Option<Permissions>,
    ) -> Result<(), IggyError>;
    /// Change the password of a user by unique ID or username.
    ///
    /// Authentication is required, and the permission to manage the users, unless the provided user ID is the same as the authenticated user.
    async fn change_password(
        &self,
        user_id: &Identifier,
        current_password: &str,
        new_password: &str,
    ) -> Result<(), IggyError>;
    /// Login a user by username and password.
    async fn login_user(&self, username: &str, password: &str) -> Result<IdentityInfo, IggyError>;
    /// Log out the currently authenticated user.
    ///
    /// If the reply is lost, `TransientNotCommitted` leaves the server outcome unknown. TCP,
    /// WebSocket and QUIC sign out locally and disable automatic sign-in. HTTP keeps the access
    /// token, which the server may already have revoked.
    async fn logout_user(&self) -> Result<(), IggyError>;
}
