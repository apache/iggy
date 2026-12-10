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

//! Builds an [`IggyClient`] from the example arguments.

use crate::shared::args::Args;
use iggy::client_provider;
use iggy::client_provider::ClientProviderConfig;
use iggy::clients::client::IggyClient;
use std::error::Error;
use std::sync::Arc;

/// Builds an Iggy client with the default [`Args`] for the given stream and
/// topic, and connects it to the server when `connect` is `true`.
///
/// # Errors
///
/// Returns an error when the arguments do not make a valid client
/// configuration, or when the client cannot be built or cannot connect.
pub async fn build_client(
    stream_id: &str,
    topic_id: &str,
    connect: bool,
) -> Result<IggyClient, Box<dyn Error>> {
    let args = Args::new(stream_id.to_string(), topic_id.to_string());
    build_client_from_args(args.to_sdk_args(), connect).await
}

async fn build_client_from_args(
    args: iggy::prelude::Args,
    connect: bool,
) -> Result<IggyClient, Box<dyn Error>> {
    let client_provider_config = Arc::new(
        ClientProviderConfig::from_args(args)
            .map_err(|error| format!("Failed to create client provider config: {error}"))?,
    );
    let client = client_provider::get_raw_client(client_provider_config, connect)
        .await
        .map_err(|error| format!("Failed to build client provider: {error}"))?;
    Ok(IggyClient::builder().with_client(client).build()?)
}
