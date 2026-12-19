/* Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
use crate::prelude::{IdentityInfo, IggyClient, IggyError};
use iggy_common::{
    AutoLogin, Client, ConnectionString, ConnectionStringUtils, Credentials,
    HttpConnectionStringOptions, PersonalAccessTokenClient, TransportProtocol, UserClient,
};
use secrecy::ExposeSecret;
use std::str::FromStr;

/// Creates an [`IggyClient`] from `connection_string`, connects it and, over HTTP, signs in.
///
/// The client comes back connected and signed in, so the caller can build a producer or a
/// consumer on it. The binary transports sign in during [`connect()`](Client::connect) with the
/// credentials of the URL. HTTP keeps no connection and signs nobody in there, so this function
/// signs in with those credentials itself.
///
/// # Errors
///
/// - [`IggyError::InvalidConnectionString`] when `connection_string` cannot be parsed.
/// - Any error raised while connecting to the server, or while signing in over HTTP.
///
/// [`IggyClient`]: crate::prelude::IggyClient
pub async fn build_iggy_client(connection_string: &str) -> Result<IggyClient, IggyError> {
    let client = IggyClient::from_connection_string(connection_string)?;
    client.connect().await?;
    if ConnectionStringUtils::parse_protocol(connection_string)? == TransportProtocol::Http {
        login_over_http(&client, connection_string).await?;
    }
    Ok(client)
}

async fn login_over_http(client: &IggyClient, connection_string: &str) -> Result<(), IggyError> {
    let connection_string =
        ConnectionString::<HttpConnectionStringOptions>::from_str(connection_string)?;
    match connection_string.auto_login() {
        AutoLogin::Enabled(Credentials::UsernamePassword(username, password)) => {
            let _: IdentityInfo = client
                .login_user(username, password.expose_secret())
                .await?;
        }
        AutoLogin::Enabled(Credentials::PersonalAccessToken(token)) => {
            let _: IdentityInfo = client
                .login_with_personal_access_token(token.expose_secret())
                .await?;
        }
        AutoLogin::Disabled => {}
    }
    Ok(())
}
