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

//! The answers of STS to `AssumeRoleWithWebIdentity` and `AssumeRole`,
//! which differ only in the name of the result element.

use serde::Deserialize;

use super::{
    CredentialError, CredentialResponse, Credentials, FetchedCredentials, parse_expiration,
};

/// The STS error codes that a retry can get past. `ExpiredToken` is the
/// session token of the credentials that signed an `AssumeRole`, which
/// their own refresher replaces.
const TRANSIENT_CODES: [&str; 5] = [
    "ExpiredToken",
    "IDPCommunicationError",
    "InternalFailure",
    "ServiceUnavailable",
    "Throttling",
];

#[derive(Deserialize)]
struct StsResponse {
    #[serde(rename = "AssumeRoleWithWebIdentityResult", alias = "AssumeRoleResult")]
    result: StsResult,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct StsResult {
    credentials: StsCredentials,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct StsCredentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
    expiration: String,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ErrorResponse {
    #[serde(default)]
    error: StsError,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct StsError {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

/// The temporary credentials in an answer of STS.
pub(super) fn parse_answer(
    answer: &CredentialResponse,
) -> Result<FetchedCredentials, CredentialError> {
    let text = std::str::from_utf8(&answer.body)
        .map_err(|_| CredentialError::Malformed("an answer of STS is not UTF-8".to_owned()))?;
    if !(200..=299).contains(&answer.status) {
        let error = quick_xml::de::from_str::<ErrorResponse>(text)
            .unwrap_or_default()
            .error;
        let detail = format!(
            "STS answered {} {}: {}",
            answer.status, error.code, error.message
        );
        return Err(
            if answer.status >= 500 || TRANSIENT_CODES.contains(&error.code.as_str()) {
                CredentialError::Unavailable(detail)
            } else {
                CredentialError::Refused(detail)
            },
        );
    }
    // The error of a parser can quote the document, which holds keys.
    let response: StsResponse = quick_xml::de::from_str(text).map_err(|_| {
        CredentialError::Malformed("the credentials that STS handed out".to_owned())
    })?;
    let credentials = response.result.credentials;
    Ok(FetchedCredentials {
        expires_at: Some(parse_expiration(&credentials.expiration)?),
        credentials: Credentials {
            access_key_id: credentials.access_key_id,
            secret_access_key: credentials.secret_access_key,
            session_token: Some(credentials.session_token),
        },
    })
}
