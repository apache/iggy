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

use bon::Builder;

/// The iggy user every token from the mock issuer acts as. A test that starts
/// the JWKS server seeds a user with this name.
pub const JWKS_ISSUER_USERNAME: &str = "a2a-test-user";

/// A mock JWKS server that the harness starts before the servers, and the
/// trusted JWT issuer that it adds to every server's HTTP config.
#[derive(Debug, Clone, Builder, Default)]
pub struct JwksConfig {
    /// Whether the harness starts the mock. Default `false`.
    pub enabled: bool,
    /// The issuer that the servers trust, `https://test-issuer.com` when
    /// `None`.
    pub issuer_url: Option<String>,
    /// The JSON file that the mock serves at `/.well-known/jwks.json`. The
    /// mock serves no key set when `None`.
    #[builder(into)]
    pub store_path: Option<String>,
}
