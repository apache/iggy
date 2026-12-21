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

/// `CreatePersonalAccessToken`, code 42: the new token in plain text.
pub mod create_personal_access_token;
mod delete_personal_access_token;
/// `GetPersonalAccessTokens`, code 41: the names and expiry times of the tokens.
pub mod get_personal_access_tokens;
/// `LoginWithPersonalAccessToken`, code 44, the legacy token login.
pub mod login_with_personal_access_token;

pub use super::EmptyResponse;
pub use create_personal_access_token::RawPersonalAccessTokenResponse;
pub use delete_personal_access_token::DeletePersonalAccessTokenResponse;
pub use get_personal_access_tokens::{
    GetPersonalAccessTokensResponse, PersonalAccessTokenResponse,
};
pub use login_with_personal_access_token::LoginWithPersonalAccessTokenResponse;
