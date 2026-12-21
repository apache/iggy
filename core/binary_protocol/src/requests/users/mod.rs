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

/// `ChangePassword`, code 37.
pub mod change_password;
/// `CreateUser`, code 33.
pub mod create_user;
/// `DeleteUser`, code 34.
pub mod delete_user;
/// `GetUser`, code 31.
pub mod get_user;
/// `GetUsers`, code 32: one page of the users.
pub mod get_users;
/// `LoginRegister`, code 40: a password login that registers a session, and the `Register`
/// operation body.
pub mod login_register;
/// `LoginRegisterWithPat`, code 45: a personal access token login that registers a session.
pub mod login_register_with_pat;
/// `LoginUser`, code 38, the legacy password login.
pub mod login_user;
/// `LogoutUser`, code 39 and operation 3.
pub mod logout_user;
/// `UpdatePermissions`, code 36.
pub mod update_permissions;
/// `UpdateUserResolved`, operation 74: an `UpdateResource` on a user after prepare. No client
/// sends it.
pub mod update_user_resolved;

pub use change_password::ChangePasswordRequest;
pub use create_user::CreateUserRequest;
pub use delete_user::DeleteUserRequest;
pub use get_user::GetUserRequest;
pub use get_users::GetUsersRequest;
pub use login_register::LoginRegisterRequest;
pub use login_register_with_pat::LoginRegisterWithPatRequest;
pub use login_user::LoginUserRequest;
pub use logout_user::LogoutUserRequest;
pub use update_permissions::UpdatePermissionsRequest;
pub use update_user_resolved::UpdateUserResolvedRequest;
