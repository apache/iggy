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

use percent_encoding::percent_decode_str;
use serde::Deserialize;
use url::Url;

use super::{
    CredentialError, CredentialResponse, Credentials, FetchedCredentials, parse_expiration,
};
use crate::s3::sigv4;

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

/// Where a request to STS goes, and what of it the signature covers.
pub(super) struct StsTarget {
    /// The URL that the request is sent to, its query in canonical form.
    pub url: String,
    /// The `host` header.
    pub host: String,
    /// The path as Signature Version 4 takes it for a service other than
    /// S3: each segment encoded twice.
    pub canonical_path: String,
    pub canonical_query: String,
}

/// The target of a request to STS at the base URL `endpoint`. The URL goes
/// out with the query that the signature covers, so STS computes the same
/// canonical request from it.
///
/// # Errors
/// [`CredentialError::Refused`] for no endpoint, and for one that is not an
/// `http` or `https` URL with a host and without user information.
pub(super) fn target(endpoint: &str) -> Result<StsTarget, CredentialError> {
    let endpoint = endpoint.trim();
    if endpoint.is_empty() {
        return Err(CredentialError::Refused(
            "the node knows no STS for its region, which is in no AWS partition that it knows. \
             Set AWS_ENDPOINT_URL_STS"
                .to_owned(),
        ));
    }
    let refuse = |reason: &str| CredentialError::Refused(format!("STS at {endpoint:?} {reason}"));
    let mut url = Url::parse(endpoint).map_err(|_| refuse("is not a URL"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(refuse("is neither an http nor an https URL"));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(refuse("holds user information"));
    }
    let host = match (url.host_str(), url.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_owned(),
        (None, _) => return Err(refuse("names no host")),
    };
    if !url.path().ends_with('/') {
        let path = format!("{}/", url.path());
        url.set_path(&path);
    }
    let decoded_path = percent_decode_str(url.path())
        .decode_utf8()
        .map_err(|_| refuse("has a path that is not UTF-8"))?;
    let canonical_path = sigv4::encode_path(&sigv4::encode_path(&decoded_path));
    let pairs: Vec<(String, String)> = url.query_pairs().into_owned().collect();
    let pairs: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let canonical_query = sigv4::canonical_query(&pairs);
    url.set_query((!canonical_query.is_empty()).then_some(canonical_query.as_str()));
    url.set_fragment(None);
    Ok(StsTarget {
        url: url.into(),
        host,
        canonical_path,
        canonical_query,
    })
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
    // An empty field would replace working credentials with ones that sign
    // nothing, so the refresh fails and the credentials it has stay.
    for (field, value) in [
        ("AccessKeyId", &credentials.access_key_id),
        ("SecretAccessKey", &credentials.secret_access_key),
        ("SessionToken", &credentials.session_token),
    ] {
        if value.trim().is_empty() {
            return Err(CredentialError::Malformed(format!(
                "STS handed out credentials with an empty {field}"
            )));
        }
    }
    Ok(FetchedCredentials {
        expires_at: Some(parse_expiration(&credentials.expiration)?),
        credentials: Credentials {
            access_key_id: credentials.access_key_id,
            secret_access_key: credentials.secret_access_key,
            session_token: Some(credentials.session_token),
        },
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    const ANSWER: &str = "<AssumeRoleResponse><AssumeRoleResult><Credentials>\
        <AccessKeyId>ASIAEXAMPLE</AccessKeyId>\
        <SecretAccessKey>secret</SecretAccessKey>\
        <SessionToken>token</SessionToken>\
        <Expiration>2026-12-01T11:00:00Z</Expiration>\
        </Credentials></AssumeRoleResult></AssumeRoleResponse>";

    fn answer(body: String) -> CredentialResponse {
        CredentialResponse {
            status: 200,
            body: Bytes::from(body),
        }
    }

    #[test]
    fn given_an_answer_with_an_empty_credential_field_when_parsing_should_refuse_it() {
        assert!(parse_answer(&answer(ANSWER.to_owned())).is_ok());
        for (field, value) in [
            ("AccessKeyId", "ASIAEXAMPLE"),
            ("SecretAccessKey", "secret"),
            ("SessionToken", "token"),
        ] {
            for empty in ["", " "] {
                let body = ANSWER.replace(
                    &format!("<{field}>{value}</{field}>"),
                    &format!("<{field}>{empty}</{field}>"),
                );

                let parsed = parse_answer(&answer(body));

                assert!(
                    matches!(&parsed, Err(CredentialError::Malformed(detail)) if detail.contains(field)),
                    "{field} {empty:?}: {parsed:?}"
                );
            }
        }
    }

    #[test]
    fn given_custom_endpoints_when_targeting_should_send_the_path_and_query_that_the_signature_covers()
     {
        let proxied = target("https://proxy.example/sts gw:1?b=2&a=x+y#part").unwrap();
        let plain = target("http://127.0.0.1:4566").unwrap();

        assert_eq!(proxied.url, "https://proxy.example/sts%20gw:1/?a=x%20y&b=2");
        assert_eq!(proxied.host, "proxy.example");
        assert_eq!(proxied.canonical_path, "/sts%2520gw%253A1/");
        assert_eq!(proxied.canonical_query, "a=x%20y&b=2");
        assert_eq!(plain.url, "http://127.0.0.1:4566/");
        assert_eq!(plain.host, "127.0.0.1:4566");
        assert_eq!(plain.canonical_path, "/");
        assert_eq!(plain.canonical_query, "");
    }

    #[test]
    fn given_endpoints_that_sts_cannot_be_at_when_targeting_should_refuse_them() {
        let missing = target(" ").err();
        assert!(
            matches!(&missing, Some(CredentialError::Refused(detail)) if detail.contains("AWS_ENDPOINT_URL_STS")),
            "{missing:?}"
        );
        for endpoint in ["sts", "ftp://sts.example", "https://user:pass@sts.example"] {
            assert!(
                matches!(target(endpoint), Err(CredentialError::Refused(_))),
                "{endpoint}"
            );
        }
    }
}
