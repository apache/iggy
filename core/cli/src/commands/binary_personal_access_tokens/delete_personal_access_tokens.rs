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
use iggy_common::Client;
use iggy_common::delete_personal_access_token::DeletePersonalAccessToken;
use keyring_core::Entry;
use tracing::{Level, event};

/// Deletes a personal access token on the server and its copy in the OS
/// keyring, if one exists.
pub struct DeletePersonalAccessTokenCmd {
    delete_token: DeletePersonalAccessToken,
    server_address: String,
}

impl DeletePersonalAccessTokenCmd {
    /// Creates the command for the token `name`. `server_address` names the
    /// keyring service `iggy:<server_address>` of the stored copy.
    #[must_use]
    pub const fn new(name: String, server_address: String) -> Self {
        Self {
            delete_token: DeletePersonalAccessToken { name },
            server_address,
        }
    }
}

#[async_trait]
impl CliCommand for DeletePersonalAccessTokenCmd {
    fn explain(&self) -> String {
        format!(
            "delete personal access tokens with name: {}",
            self.delete_token.name
        )
    }

    fn deleted_token(&self) -> Option<String> {
        Some(self.delete_token.name.clone())
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        client
            .delete_personal_access_token(&self.delete_token.name)
            .await
            .with_context(|| {
                format!(
                    "Problem deleting personal access tokens with name: {}",
                    self.delete_token.name
                )
            })?;

        let server_address = format!("iggy:{}", self.server_address);
        let entry = Entry::new(&server_address, &self.delete_token.name)?;
        event!(target: PRINT_TARGET, Level::DEBUG,"Checking token presence under service: {} and name: {}",
                server_address, self.delete_token.name);
        if let Err(e) = entry.delete_credential() {
            event!(target: PRINT_TARGET, Level::DEBUG, "{}", e);
        }

        event!(target: PRINT_TARGET, Level::INFO,
            "Personal access token with name: {} deleted", self.delete_token.name
        );

        Ok(())
    }
}
