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

//! `AssumeRole` at STS: credentials of a role, often of another AWS
//! account, in exchange for a request signed with the credentials that the
//! node already has.

use std::fmt;

use chrono::{DateTime, Utc};
use http::Method;

use super::sts::{parse_answer, target};
use super::{
    CredentialError, CredentialRequest, CredentialTransport, Credentials, FetchedCredentials,
};
use crate::s3::sigv4::{self, SigningRequest};

const SERVICE: &str = "sts";
const CONTENT_TYPE: &str = "application/x-www-form-urlencoded";

/// A role that STS hands out credentials of to the holder of other
/// credentials. `Debug` does not show the external ID.
#[derive(Clone, PartialEq, Eq)]
pub struct AssumeRole {
    /// The ARN of the role whose credentials STS hands out.
    pub role_arn: String,
    /// The `ExternalId` that the role's trust policy asks for.
    pub external_id: Option<String>,
    /// The name of the session, which the role's logs show.
    pub session_name: String,
    /// The base URL of STS.
    pub endpoint: String,
    /// The region that the request is signed for.
    pub region: String,
}

impl AssumeRole {
    /// Exchanges `base` for credentials of the role.
    ///
    /// # Errors
    /// The [`CredentialError`] that tells whether a retry can succeed, see
    /// [`CredentialError::is_transient`].
    pub async fn fetch(
        &self,
        base: &Credentials,
        transport: &impl CredentialTransport,
    ) -> Result<FetchedCredentials, CredentialError> {
        let request = self.request(base, Utc::now())?;
        let answer = transport.send(request).await?;
        parse_answer(&answer)
    }

    fn request(
        &self,
        base: &Credentials,
        now: DateTime<Utc>,
    ) -> Result<CredentialRequest, CredentialError> {
        let target = target(&self.endpoint)?;
        let mut form = url::form_urlencoded::Serializer::new(String::new());
        let _: &mut url::form_urlencoded::Serializer<'_, String> = form
            .append_pair("Action", "AssumeRole")
            .append_pair("Version", "2011-06-15")
            .append_pair("RoleArn", &self.role_arn)
            .append_pair("RoleSessionName", &self.session_name);
        if let Some(external_id) = &self.external_id {
            let _: &mut url::form_urlencoded::Serializer<'_, String> =
                form.append_pair("ExternalId", external_id);
        }
        let body = form.finish();
        let amz_date = sigv4::amz_date(now);
        let mut signed = vec![
            ("content-type".to_owned(), CONTENT_TYPE.to_owned()),
            ("host".to_owned(), target.host),
            ("x-amz-date".to_owned(), amz_date.clone()),
        ];
        if let Some(token) = &base.session_token {
            signed.push(("x-amz-security-token".to_owned(), token.clone()));
        }
        let authorization = sigv4::authorization(
            &SigningRequest {
                method: Method::POST.as_str(),
                path: &target.canonical_path,
                query: &target.canonical_query,
                headers: &signed,
                payload_sha256: &sigv4::sha256_hex(body.as_bytes()),
            },
            base,
            SERVICE,
            &self.region,
            now,
        );
        let mut headers = vec![
            ("content-type", CONTENT_TYPE.to_owned()),
            ("x-amz-date", amz_date),
            ("authorization", authorization),
        ];
        if let Some(token) = &base.session_token {
            headers.push(("x-amz-security-token", token.clone()));
        }
        Ok(CredentialRequest {
            method: Method::POST,
            url: target.url,
            headers,
            body,
        })
    }
}

impl fmt::Debug for AssumeRole {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AssumeRole")
            .field("role_arn", &self.role_arn)
            .field("external_id", &self.external_id.as_ref().map(|_| ".."))
            .field("session_name", &self.session_name)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use chrono::TimeZone;

    use super::*;
    use crate::credentials::testing::RecordedTransport;

    /// An answer of STS as AWS documents it, with example values.
    const ANSWER: &str = r#"<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <SourceIdentity>DevUser123</SourceIdentity>
    <AssumedRoleUser>
      <Arn>arn:aws:sts::210987654321:assumed-role/iggy-geo-reader/iggy-geo-dc-a</Arn>
      <AssumedRoleId>ARO123EXAMPLE123:iggy-geo-dc-a</AssumedRoleId>
    </AssumedRoleUser>
    <Credentials>
      <AccessKeyId>ASIAIOSFODNN7EXAMPLE</AccessKeyId>
      <SecretAccessKey>wJalrXUtnFEMI/K7MDENG/bPxRfiCYzEXAMPLEKEY</SecretAccessKey>
      <SessionToken>AQoDYXdzEPT//////////wEXAMPLEtc764bNrC9SAPBSM22wDOk4x4HIZ8j4FZTwdQW</SessionToken>
      <Expiration>2026-12-01T11:00:00Z</Expiration>
    </Credentials>
    <PackedPolicySize>6</PackedPolicySize>
  </AssumeRoleResult>
  <ResponseMetadata><RequestId>c6104cbe-af31-11e0-8154-cbc7ccf896c7</RequestId></ResponseMetadata>
</AssumeRoleResponse>"#;

    fn role() -> AssumeRole {
        AssumeRole {
            role_arn: "arn:aws:iam::210987654321:role/iggy-geo-reader".to_owned(),
            external_id: Some("dc-a-reads-dc-b".to_owned()),
            session_name: "iggy-geo-dc-a".to_owned(),
            endpoint: "https://sts.us-east-1.amazonaws.com".to_owned(),
            region: "us-east-1".to_owned(),
        }
    }

    fn base(session_token: Option<&str>) -> Credentials {
        Credentials {
            access_key_id: "AKIDEXAMPLE".to_owned(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_owned(),
            session_token: session_token.map(str::to_owned),
        }
    }

    fn header<'a>(request: &'a CredentialRequest, name: &str) -> Option<&'a str> {
        request
            .headers
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
    }

    /// The signatures were computed apart from this crate, with Python's
    /// `hmac` and `hashlib`, from the canonical request of Signature
    /// Version 4 for the service `sts`.
    #[test]
    fn given_base_credentials_when_building_the_request_should_sign_it_for_sts() {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 10, 0, 0).unwrap();

        let request = role()
            .request(&base(Some("FwoGZXIvYXdzEXAMPLETOKEN")), now)
            .unwrap();

        assert_eq!(request.method, Method::POST);
        assert_eq!(request.url, "https://sts.us-east-1.amazonaws.com/");
        assert_eq!(
            request.body,
            "Action=AssumeRole&Version=2011-06-15\
             &RoleArn=arn%3Aaws%3Aiam%3A%3A210987654321%3Arole%2Figgy-geo-reader\
             &RoleSessionName=iggy-geo-dc-a&ExternalId=dc-a-reads-dc-b"
        );
        assert_eq!(header(&request, "content-type"), Some(CONTENT_TYPE));
        assert_eq!(header(&request, "x-amz-date"), Some("20261201T100000Z"));
        assert_eq!(
            header(&request, "x-amz-security-token"),
            Some("FwoGZXIvYXdzEXAMPLETOKEN")
        );
        assert_eq!(
            header(&request, "authorization"),
            Some(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261201/us-east-1/sts/aws4_request, \
                 SignedHeaders=content-type;host;x-amz-date;x-amz-security-token, \
                 Signature=4d5d5ecc484ce69d86abee2cda0bb3c13378fc03a57a857533c53f5ae63f9322"
            )
        );
    }

    #[test]
    fn given_static_base_keys_and_a_custom_sts_when_building_the_request_should_sign_its_host() {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 10, 0, 0).unwrap();
        let role = AssumeRole {
            external_id: None,
            endpoint: "http://127.0.0.1:4566/".to_owned(),
            ..role()
        };

        let request = role.request(&base(None), now).unwrap();

        assert_eq!(request.url, "http://127.0.0.1:4566/");
        assert!(!request.body.contains("ExternalId"), "{}", request.body);
        assert_eq!(header(&request, "x-amz-security-token"), None);
        assert_eq!(
            header(&request, "authorization"),
            Some(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261201/us-east-1/sts/aws4_request, \
                 SignedHeaders=content-type;host;x-amz-date, \
                 Signature=ec80487d18ef4d1c3975f34481209802a94d3a492e0f64dcb4e39e467cab6e77"
            )
        );
    }

    /// STS rebuilds the canonical request from what arrives: each path
    /// segment encoded twice, and the query sorted. The signature was
    /// computed apart from this crate, as above.
    #[test]
    fn given_a_custom_sts_with_a_path_and_a_query_when_building_the_request_should_sign_what_it_sends()
     {
        let now = Utc.with_ymd_and_hms(2026, 12, 1, 10, 0, 0).unwrap();
        let role = AssumeRole {
            external_id: None,
            endpoint: "https://proxy.example/sts gw:1?b=2&a=x+y#part".to_owned(),
            ..role()
        };

        let request = role.request(&base(None), now).unwrap();

        assert_eq!(request.url, "https://proxy.example/sts%20gw:1/?a=x%20y&b=2");
        assert_eq!(
            header(&request, "authorization"),
            Some(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261201/us-east-1/sts/aws4_request, \
                 SignedHeaders=content-type;host;x-amz-date, \
                 Signature=5883d5c672d732253a2154b71ffc65b5bce884fffd24a33b6bb5754d7a72d5a9"
            )
        );
    }

    #[test]
    fn given_an_answer_when_fetching_should_hand_out_the_role_credentials() {
        let transport = RecordedTransport::answering([(200, ANSWER)]);

        let fetched = crate::contract::shard_runtime()
            .block_on(role().fetch(&base(None), &transport))
            .unwrap();

        assert_eq!(fetched.credentials.access_key_id, "ASIAIOSFODNN7EXAMPLE");
        assert_eq!(
            fetched.credentials.secret_access_key,
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYzEXAMPLEKEY"
        );
        assert!(
            fetched
                .credentials
                .session_token
                .as_deref()
                .is_some_and(|token| token.starts_with("AQoDYXdzEPT"))
        );
        assert_eq!(
            fetched.expires_at,
            Some(SystemTime::UNIX_EPOCH + Duration::from_hours(498_923))
        );
        assert_eq!(transport.requests.borrow().len(), 1);
    }

    #[test]
    fn given_sts_errors_when_fetching_should_tell_a_refusal_from_an_outage() {
        let error = |status, code: &str| {
            let body: &'static str = Box::leak(
                format!(
                    "<ErrorResponse><Error><Type>Sender</Type><Code>{code}</Code>\
                     <Message>m</Message></Error></ErrorResponse>"
                )
                .into_boxed_str(),
            );
            crate::contract::shard_runtime().block_on(
                role().fetch(&base(None), &RecordedTransport::answering([(status, body)])),
            )
        };

        let denied = error(403, "AccessDenied");
        assert!(
            matches!(&denied, Err(CredentialError::Refused(detail)) if detail.contains("AccessDenied")),
            "{denied:?}"
        );
        for transient in [
            error(400, "ExpiredToken"),
            error(400, "Throttling"),
            error(500, ""),
        ] {
            assert!(
                transient.as_ref().is_err_and(CredentialError::is_transient),
                "{transient:?}"
            );
        }
    }

    #[test]
    fn given_a_malformed_answer_when_fetching_should_refuse_it_without_quoting_it() {
        let truncated: &'static str = &ANSWER[..ANSWER.find("<Expiration>").unwrap()];
        for body in ["not xml", "<AssumeRoleResponse/>", truncated] {
            let result = crate::contract::shard_runtime()
                .block_on(role().fetch(&base(None), &RecordedTransport::answering([(200, body)])));

            let Err(CredentialError::Malformed(detail)) = result else {
                panic!("{body:?}: {result:?}");
            };
            assert!(!detail.contains("wJalrXUtnFEMI"), "{detail}");
        }
        let bad_expiry = crate::contract::shard_runtime().block_on(
            role().fetch(
                &base(None),
                &RecordedTransport::answering([(
                    200,
                    Box::leak(
                        ANSWER
                            .replace("2026-12-01T11:00:00Z", "tomorrow")
                            .into_boxed_str(),
                    ) as &'static str,
                )]),
            ),
        );
        assert!(
            matches!(bad_expiry, Err(CredentialError::Malformed(_))),
            "{bad_expiry:?}"
        );
    }

    #[test]
    fn given_an_endpoint_that_is_no_url_when_fetching_should_refuse_without_a_request() {
        let transport = RecordedTransport::answering([(200, ANSWER)]);
        let role = AssumeRole {
            endpoint: "sts".to_owned(),
            ..role()
        };

        let result = crate::contract::shard_runtime().block_on(role.fetch(&base(None), &transport));

        assert!(
            matches!(result, Err(CredentialError::Refused(_))),
            "{result:?}"
        );
        assert!(transport.requests.borrow().is_empty());
    }

    #[test]
    fn given_a_role_when_debug_printing_should_not_show_the_external_id() {
        let printed = format!("{:?}", role());

        assert!(!printed.contains("dc-a-reads-dc-b"), "{printed}");
        assert!(printed.contains("iggy-geo-reader"), "{printed}");
    }
}
