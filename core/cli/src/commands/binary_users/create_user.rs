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

use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use iggy_common::create_user::CreateUser;
use iggy_common::{
    Client, OptionInputMap, Permissions, UserCreateOptions, UserInfoDetails, UserStatus,
};
use secrecy::{ExposeSecret, SecretString};
use tracing::{Level, event};

/// Creates a user.
pub struct CreateUserCmd {
    create_user: CreateUser,
}

impl CreateUserCmd {
    /// Creates the command for the user `username` with `password`, `status`
    /// and `permissions`.
    #[must_use]
    pub fn new(
        username: String,
        password: String,
        status: UserStatus,
        permissions: Option<Permissions>,
    ) -> Self {
        Self {
            create_user: CreateUser {
                username,
                password: SecretString::from(password),
                status,
                permissions,
                options: OptionInputMap::default(),
            },
        }
    }
}

#[async_trait]
impl CliCommand for CreateUserCmd {
    fn explain(&self) -> String {
        format!("create user with username: {}", self.create_user.username)
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let _: UserInfoDetails = client
            .create_user(
                &self.create_user.username,
                self.create_user.password.expose_secret(),
                self.create_user.status,
                self.create_user.permissions.clone(),
                &UserCreateOptions::default(),
            )
            .await
            .with_context(|| {
                format!(
                    "Problem creating user (username: {})",
                    self.create_user.username
                )
            })?;

        event!(target: PRINT_TARGET, Level::INFO,
            "User with username: {} created",
            self.create_user.username
        );

        Ok(())
    }
}
