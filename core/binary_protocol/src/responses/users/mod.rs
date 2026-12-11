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

mod change_password;
mod create_user;
mod delete_user;
/// `GetUser`, code 31: one user with its permissions.
pub mod get_user;
/// `LoginRegister`, code 40, and `LoginRegisterWithPat`, code 45: the user, the session and the
/// server version.
pub mod login_register;
/// [`IdentityResponse`], the reply of the legacy logins.
pub mod login_user;
mod logout_user;
mod update_permissions;
/// [`UserResponse`], the user entry of `GetUser` and `GetUsers`.
pub mod user_response;

pub use super::EmptyResponse;
pub use change_password::ChangePasswordResponse;
pub use create_user::CreateUserResponse;
pub use delete_user::DeleteUserResponse;
pub use get_user::UserDetailsResponse;
pub use login_register::LoginRegisterResponse;
pub use login_user::IdentityResponse;
pub use logout_user::LogoutUserResponse;
pub use update_permissions::UpdatePermissionsResponse;
pub use user_response::UserResponse;
