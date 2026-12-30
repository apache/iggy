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

//! What the claims of a verified ID token must hold, and the Iggy username
//! they name.

use std::collections::BTreeMap;

use configs::http::HttpOidcConfig;
use iggy_common::defaults::{MAX_USERNAME_LENGTH, MIN_USERNAME_LENGTH};
use serde_json::{Map, Value};
use tracing::warn;

use super::attempt::SignInError;

const EMAIL: &str = "email";
const EMAIL_VERIFIED: &str = "email_verified";

/// The members of an ID token or a `UserInfo` response.
pub(super) type Claims = Map<String, Value>;

/// The claim rules of `[http.oidc]`.
pub(super) struct ClaimPolicy {
    username_claim: String,
    required: BTreeMap<String, String>,
}

impl ClaimPolicy {
    pub fn new(config: &HttpOidcConfig) -> Self {
        Self {
            username_claim: config.username_claim.clone(),
            required: config.required_claims.clone(),
        }
    }

    /// Whether `claims` names every claim the policy reads. When it does not,
    /// the provider may still give the rest at its `UserInfo` endpoint.
    pub fn is_covered_by(&self, claims: &Claims) -> bool {
        claims.contains_key(&self.username_claim)
            && (self.username_claim != EMAIL || claims.contains_key(EMAIL_VERIFIED))
            && self.required.keys().all(|claim| claims.contains_key(claim))
    }

    /// The Iggy username that `claims` name.
    ///
    /// # Errors
    ///
    /// Returns the first rule that the claims break. The log names the claim,
    /// never its value.
    pub fn username<'a>(&self, claims: &'a Claims) -> Result<&'a str, SignInError> {
        for (claim, expected) in &self.required {
            if !claims
                .get(claim)
                .is_some_and(|value| holds_value(value, expected))
            {
                warn!(
                    claim,
                    "single sign-on refused: required claim does not match"
                );
                return Err(SignInError::ClaimNotAllowed);
            }
        }

        let username = claims
            .get(&self.username_claim)
            .and_then(Value::as_str)
            .filter(|username| !username.is_empty())
            .ok_or_else(|| {
                warn!(
                    claim = self.username_claim,
                    "single sign-on refused: username claim is missing or not text"
                );
                SignInError::UsernameMissing
            })?;

        // Anyone can type an address at some providers, so only one that the
        // provider checked can stand for an account.
        if self.username_claim == EMAIL && !claims.get(EMAIL_VERIFIED).is_some_and(is_true) {
            warn!("single sign-on refused: the provider did not send email_verified = true");
            return Err(SignInError::EmailNotVerified);
        }

        // No account can have such a name, so the answer must not be that an
        // administrator should add one.
        if !(MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&username.len()) {
            warn!(
                claim = self.username_claim,
                length = username.len(),
                min = MIN_USERNAME_LENGTH,
                max = MAX_USERNAME_LENGTH,
                "single sign-on refused: no iggy username can have the length of the username claim"
            );
            return Err(SignInError::UsernameLength);
        }
        Ok(username)
    }
}

/// Add the claims that only `userinfo` holds. A claim of the ID token wins,
/// except that `email` and `email_verified` always come from the same source,
/// so one address cannot borrow the verification of another.
pub(super) fn add_userinfo(claims: &mut Claims, mut userinfo: Claims) {
    let has_checked_email = claims.contains_key(EMAIL) && claims.contains_key(EMAIL_VERIFIED);
    let replaced = if !has_checked_email && userinfo.contains_key(EMAIL) {
        &mut *claims
    } else {
        &mut userinfo
    };
    for claim in [EMAIL, EMAIL_VERIFIED] {
        let _: Option<Value> = replaced.remove(claim);
    }
    for (claim, value) in userinfo {
        let _: &mut Value = claims.entry(claim).or_insert(value);
    }
}

/// Whether a claim is `expected`, or is a list that contains it.
fn holds_value(value: &Value, expected: &str) -> bool {
    match value {
        Value::String(text) => text == expected,
        Value::Bool(_) | Value::Number(_) => {
            let text = value.to_string();
            text == expected
        }
        Value::Array(items) => items
            .iter()
            .any(|item| !item.is_array() && holds_value(item, expected)),
        Value::Null | Value::Object(_) => false,
    }
}

/// Some providers send `email_verified` as text.
fn is_true(value: &Value) -> bool {
    match value {
        Value::Bool(flag) => *flag,
        Value::String(text) => text == "true",
        Value::Null | Value::Number(_) | Value::Array(_) | Value::Object(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn policy(username_claim: &str, required: &[(&str, &str)]) -> ClaimPolicy {
        ClaimPolicy {
            username_claim: username_claim.to_owned(),
            required: required
                .iter()
                .map(|&(claim, value)| (claim.to_owned(), value.to_owned()))
                .collect(),
        }
    }

    fn claims(value: Value) -> Claims {
        serde_json::from_value(value).expect("claims are an object")
    }

    #[test]
    fn given_email_claim_when_reading_username_should_require_verification() {
        let policy = policy(EMAIL, &[]);
        for verified in [json!(true), json!("true")] {
            let claims = claims(json!({"email": "ana@acme.com", "email_verified": verified}));
            assert_eq!(policy.username(&claims), Ok("ana@acme.com"));
        }
        for unverified in [json!(false), json!("false"), json!(1), json!(null)] {
            let claims = claims(json!({"email": "ana@acme.com", "email_verified": unverified}));
            assert_eq!(policy.username(&claims), Err(SignInError::EmailNotVerified));
        }
        assert_eq!(
            policy.username(&claims(json!({"email": "ana@acme.com"}))),
            Err(SignInError::EmailNotVerified)
        );
    }

    #[test]
    fn given_other_claim_when_reading_username_should_not_ask_for_a_verified_email() {
        let claims = claims(json!({"preferred_username": "ana", "email_verified": false}));
        assert_eq!(
            policy("preferred_username", &[]).username(&claims),
            Ok("ana")
        );
    }

    #[test]
    fn given_unusable_username_claim_when_reading_username_should_refuse() {
        let policy = policy("sub", &[]);
        for value in [
            json!({}),
            json!({"sub": ""}),
            json!({"sub": 7}),
            json!({"sub": ["a"]}),
        ] {
            assert_eq!(
                policy.username(&claims(value)),
                Err(SignInError::UsernameMissing)
            );
        }
    }

    #[test]
    fn given_username_at_and_past_the_limits_when_reading_it_should_refuse_only_past_them() {
        let policy = policy("sub", &[]);
        for length in [MIN_USERNAME_LENGTH, MAX_USERNAME_LENGTH] {
            let username = "a".repeat(length);
            assert_eq!(
                policy.username(&claims(json!({"sub": username}))),
                Ok(username.as_str())
            );
        }
        for length in [MIN_USERNAME_LENGTH - 1, MAX_USERNAME_LENGTH + 1] {
            assert_eq!(
                policy.username(&claims(json!({"sub": "a".repeat(length)}))),
                Err(SignInError::UsernameLength)
            );
        }
    }

    #[test]
    fn given_required_claims_when_reading_username_should_match_each_of_them() {
        let policy = policy("sub", &[("hd", "acme.com"), ("groups", "iggy")]);
        let allowed = claims(json!({"sub": "ana", "hd": "acme.com", "groups": ["dev", "iggy"]}));
        assert_eq!(policy.username(&allowed), Ok("ana"));
        for refused in [
            json!({"sub": "ana", "groups": ["iggy"]}),
            json!({"sub": "ana", "hd": "evil.com", "groups": ["iggy"]}),
            json!({"sub": "ana", "hd": "acme.com", "groups": ["dev"]}),
            json!({"sub": "ana", "hd": "acme.com", "groups": []}),
            json!({"sub": "ana", "hd": "acme.com", "groups": [["iggy"]]}),
            json!({"sub": "ana", "hd": "acme.com", "groups": {"iggy": true}}),
            json!({"sub": "ana", "hd": null, "groups": "iggy"}),
        ] {
            assert_eq!(
                policy.username(&claims(refused)),
                Err(SignInError::ClaimNotAllowed)
            );
        }
    }

    #[test]
    fn given_scalar_claim_when_matching_should_compare_its_text() {
        assert!(holds_value(&json!(true), "true"));
        assert!(holds_value(&json!(42), "42"));
        assert!(!holds_value(&json!("acme.com.evil.com"), "acme.com"));
        assert!(!holds_value(&json!("Acme.com"), "acme.com"));
    }

    #[test]
    fn given_missing_claims_when_checking_coverage_should_ask_for_userinfo() {
        let policy = policy(EMAIL, &[("hd", "acme.com")]);
        assert!(!policy.is_covered_by(&claims(json!({"hd": "acme.com"}))));
        assert!(!policy.is_covered_by(&claims(json!({"hd": "acme.com", "email": "a@b.c"}))));
        assert!(!policy.is_covered_by(&claims(json!({"email": "a@b.c", "email_verified": true}))));
        assert!(policy.is_covered_by(&claims(
            json!({"hd": "acme.com", "email": "a@b.c", "email_verified": false})
        )));
    }

    #[test]
    fn given_userinfo_when_adding_it_should_keep_the_claims_of_the_id_token() {
        let mut merged = claims(json!({"sub": "1", "hd": "acme.com"}));
        add_userinfo(
            &mut merged,
            claims(json!({"sub": "1", "hd": "evil.com", "groups": ["iggy"]})),
        );
        assert_eq!(
            merged,
            claims(json!({"sub": "1", "hd": "acme.com", "groups": ["iggy"]}))
        );
    }

    #[test]
    fn given_email_in_both_sources_when_adding_userinfo_should_not_mix_the_verification() {
        let userinfo = || claims(json!({"email": "new@acme.com", "email_verified": true}));

        let mut unchecked = claims(json!({"email": "old@acme.com"}));
        add_userinfo(&mut unchecked, userinfo());
        assert_eq!(unchecked, userinfo());

        let mut refuted = claims(json!({"email": "old@acme.com", "email_verified": false}));
        add_userinfo(&mut refuted, userinfo());
        assert_eq!(
            refuted,
            claims(json!({"email": "old@acme.com", "email_verified": false}))
        );

        let mut without_address = claims(json!({"email": "old@acme.com"}));
        add_userinfo(
            &mut without_address,
            claims(json!({"email_verified": true})),
        );
        assert_eq!(without_address, claims(json!({"email": "old@acme.com"})));
    }
}
