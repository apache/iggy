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

/// The longest username, in bytes.
pub const MAX_USERNAME_LENGTH: usize = 50;
/// The shortest username, in bytes.
pub const MIN_USERNAME_LENGTH: usize = 3;
/// The longest password, in bytes.
pub const MAX_PASSWORD_LENGTH: usize = 100;
/// The shortest password, in bytes.
pub const MIN_PASSWORD_LENGTH: usize = 3;
/// The longest personal access token, in bytes.
pub const MAX_PAT_LENGTH: usize = 100;
/// The longest personal access token name, in bytes.
pub const MAX_PERSONAL_ACCESS_TOKEN_NAME_LENGTH: usize = 30;
/// The shortest personal access token name, in bytes.
pub const MIN_PERSONAL_ACCESS_TOKEN_NAME_LENGTH: usize = 3;
/// The id of the root user.
pub const DEFAULT_ROOT_USER_ID: u32 = 0;
/// The root username that `--with-default-root-credentials` sets when none
/// is configured.
pub const DEFAULT_ROOT_USERNAME: &str = "iggy";
/// The root password that `--with-default-root-credentials` sets when none
/// is configured.
pub const DEFAULT_ROOT_PASSWORD: &str = "iggy";
