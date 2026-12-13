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

use crate::IggyError;
use crate::utils::hex;
use iggy_binary_protocol::primitives::cluster::JOIN_GRANT_VERIFIER_SIZE;
use secrecy::zeroize::{Zeroize, Zeroizing};
use secrecy::{ExposeSecret, ExposeSecretMut, SecretBox};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::{Debug, Formatter};
use std::str::FromStr;

const GRANT_VERIFIER_CONTEXT: &str = "apache.iggy join grant v1";

/// The secret an operator's client mints for one admission. The joining
/// node presents it once, the cluster stores only its [`JoinGrantVerifier`].
pub struct JoinGrantSecret(SecretBox<[u8; JOIN_GRANT_VERIFIER_SIZE]>);

/// What the cluster stores of a [`JoinGrantSecret`]:
/// `blake3::derive_key("apache.iggy join grant v1", cluster_id_le || secret)`.
/// Compared in constant time and never printed by `Debug`.
#[derive(Clone, Copy)]
pub struct JoinGrantVerifier([u8; JOIN_GRANT_VERIFIER_SIZE]);

impl JoinGrantSecret {
    /// # Errors
    /// `InvalidConfiguration` when the system random source fails.
    pub fn generate() -> Result<Self, IggyError> {
        let mut secret = Self(SecretBox::default());
        getrandom::fill(secret.0.expose_secret_mut())
            .map_err(|_| IggyError::InvalidConfiguration)?;
        Ok(secret)
    }

    /// The verifier of this secret in the cluster `cluster_id`.
    #[must_use]
    pub fn verifier(&self, cluster_id: u128) -> JoinGrantVerifier {
        let mut material = Zeroizing::new([0u8; 16 + JOIN_GRANT_VERIFIER_SIZE]);
        material[..16].copy_from_slice(&cluster_id.to_le_bytes());
        material[16..].copy_from_slice(self.0.expose_secret());
        JoinGrantVerifier(blake3::derive_key(
            GRANT_VERIFIER_CONTEXT,
            material.as_slice(),
        ))
    }

    /// The raw bytes, only for the join link that carries them to a seed.
    #[must_use]
    pub fn expose_bytes(&self) -> &[u8; JOIN_GRANT_VERIFIER_SIZE] {
        self.0.expose_secret()
    }

    /// The 64 hex characters a joining node reads from its join secret
    /// setting. Show them to the operator once.
    #[must_use]
    pub fn expose_hex(&self) -> String {
        hex(self.0.expose_secret())
    }
}

impl From<&[u8; JOIN_GRANT_VERIFIER_SIZE]> for JoinGrantSecret {
    fn from(bytes: &[u8; JOIN_GRANT_VERIFIER_SIZE]) -> Self {
        Self(SecretBox::init_with_mut(
            |secret: &mut [u8; JOIN_GRANT_VERIFIER_SIZE]| secret.copy_from_slice(bytes),
        ))
    }
}

impl Clone for JoinGrantSecret {
    fn clone(&self) -> Self {
        Self::from(self.expose_bytes())
    }
}

impl Debug for JoinGrantSecret {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JoinGrantSecret(<redacted>)")
    }
}

impl FromStr for JoinGrantSecret {
    type Err = IggyError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut secret = Self(SecretBox::default());
        parse_hex(text, secret.0.expose_secret_mut())?;
        Ok(secret)
    }
}

/// The secret a join link carries to a seed.
impl From<[u8; JOIN_GRANT_VERIFIER_SIZE]> for JoinGrantSecret {
    fn from(mut bytes: [u8; JOIN_GRANT_VERIFIER_SIZE]) -> Self {
        let mut secret = Self(SecretBox::default());
        secret.0.expose_secret_mut().copy_from_slice(&bytes);
        bytes.zeroize();
        secret
    }
}

impl JoinGrantVerifier {
    /// The verifier bytes, as the wire carries them.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; JOIN_GRANT_VERIFIER_SIZE] {
        &self.0
    }

    /// The lowercase hexadecimal verifier used in admission requests.
    #[must_use]
    pub fn expose_hex(&self) -> String {
        hex(&self.0)
    }
}

impl FromStr for JoinGrantVerifier {
    type Err = IggyError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let mut bytes = [0; JOIN_GRANT_VERIFIER_SIZE];
        parse_hex(text, &mut bytes)?;
        Ok(Self(bytes))
    }
}

impl From<[u8; JOIN_GRANT_VERIFIER_SIZE]> for JoinGrantVerifier {
    fn from(bytes: [u8; JOIN_GRANT_VERIFIER_SIZE]) -> Self {
        Self(bytes)
    }
}

impl PartialEq for JoinGrantVerifier {
    fn eq(&self, other: &Self) -> bool {
        blake3::Hash::from_bytes(self.0) == blake3::Hash::from_bytes(other.0)
    }
}

impl Eq for JoinGrantVerifier {}

impl Debug for JoinGrantVerifier {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JoinGrantVerifier(<redacted>)")
    }
}

impl Serialize for JoinGrantVerifier {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.expose_hex())
    }
}

impl<'de> Deserialize<'de> for JoinGrantVerifier {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse()
            .map_err(|_| D::Error::custom("a join grant verifier is 64 hex characters"))
    }
}

pub fn parse_hex(text: &str, bytes: &mut [u8; JOIN_GRANT_VERIFIER_SIZE]) -> Result<(), IggyError> {
    if text.len() != 2 * JOIN_GRANT_VERIFIER_SIZE {
        return Err(IggyError::InvalidFormat);
    }
    let digit = |character: u8| -> Result<u8, IggyError> {
        match character {
            b'0'..=b'9' => Ok(character - b'0'),
            b'a'..=b'f' => Ok(character - b'a' + 10),
            b'A'..=b'F' => Ok(character - b'A' + 10),
            _ => Err(IggyError::InvalidFormat),
        }
    };
    let (pairs, _) = text.as_bytes().as_chunks::<2>();
    for (byte, [high, low]) in bytes.iter_mut().zip(pairs) {
        *byte = (digit(*high)? << 4) | digit(*low)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

    #[test]
    fn given_a_secret_when_deriving_the_verifier_should_bind_the_cluster() {
        let secret = JoinGrantSecret::from_str(SECRET).unwrap();
        let mut material = 7u128.to_le_bytes().to_vec();
        material.extend(0u8..32);
        let expected = blake3::derive_key("apache.iggy join grant v1", &material);
        assert_eq!(secret.verifier(7).as_bytes(), &expected);
        assert_ne!(secret.verifier(7), secret.verifier(8));
        assert_eq!(secret.expose_hex(), SECRET);
    }

    #[test]
    fn given_a_secret_or_verifier_when_debug_printing_should_redact_it() {
        let secret = JoinGrantSecret::from_str(SECRET).unwrap();
        let verifier = secret.verifier(7);
        let printed = format!("{secret:?} {verifier:?}");
        assert!(!printed.contains("0001"), "{printed}");
        assert!(
            !printed.contains(&hex(verifier.as_bytes())[..8]),
            "{printed}"
        );
    }

    #[test]
    fn given_a_verifier_when_parsing_should_require_exactly_64_hex_digits() {
        let verifier: JoinGrantVerifier = SECRET.to_uppercase().parse().unwrap();
        assert_eq!(verifier.expose_hex(), SECRET);
        for invalid in [
            &SECRET[..62],
            &SECRET.replace('f', "z"),
            &format!("{SECRET}00"),
        ] {
            assert!(matches!(
                invalid.parse::<JoinGrantVerifier>(),
                Err(IggyError::InvalidFormat)
            ));
        }
    }

    #[test]
    fn given_a_verifier_when_round_tripping_through_json_should_keep_it() {
        let verifier = JoinGrantSecret::generate().unwrap().verifier(1);
        let json = serde_json::to_string(&verifier).unwrap();
        assert_eq!(json, format!("\"{}\"", verifier.expose_hex()));
        assert_eq!(json.len(), 2 + 64);
        assert_eq!(
            serde_json::from_str::<JoinGrantVerifier>(&json).unwrap(),
            verifier
        );
        assert!(serde_json::from_str::<JoinGrantVerifier>("\"00\"").is_err());
        assert!(JoinGrantSecret::from_str(&SECRET.replace('0', "x")).is_err());
    }
}
