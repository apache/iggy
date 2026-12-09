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

//! Password hashing with Argon2, and random secrets.

use argon2::{Argon2, PasswordHasher, PasswordVerifier, password_hash};
use rand::{RngExt, distr::Alphanumeric};
use std::ops::Range;

/// Argon2-hash a password with a fresh OS-random salt.
///
/// Deliberately one body for every build: the random salt is a security
/// invariant that a cargo feature must not switch off. `server_common` is
/// compiled once per `--workspace`/`--bin` build (feature unification), so a
/// feature-gated alternate body would link into a co-built `iggy-server`. The
/// simulator's deterministic hashing is the additive [`hash_with_fixed_salt`].
#[must_use]
pub fn hash_password(password: &str) -> String {
    hash_with_salt(password, &password_hash::generate_salt())
}

/// SIMULATOR / TEST ONLY. Argon2-hash with a fixed salt.
///
/// The hash is a pure function of the password, letting a replayed simulation
/// seed reproduce identical replicated user metadata. Additive: production [`hash_password`]
/// keeps its OS-random salt regardless of this feature, and no production path
/// calls this. Output is a valid Argon2 PHC string, so [`verify_password`]
/// accepts it exactly as it does a random-salted hash.
#[cfg(any(test, feature = "simulator"))]
#[must_use]
pub fn hash_with_fixed_salt(password: &str) -> String {
    // Fixed 16-byte salt; the value is irrelevant beyond being constant.
    const SIMULATOR_SALT: [u8; 16] = *b"iggy-sim-salt-16";
    hash_with_salt(password, &SIMULATOR_SALT)
}

#[expect(
    clippy::expect_used,
    reason = "the default Argon2 parameters and a 16-byte salt are valid, so only a \
              password longer than 4 GiB fails, and no request carries one"
)]
fn hash_with_salt(password: &str, salt: &[u8]) -> String {
    Argon2::default()
        .hash_password_with_salt(password.as_bytes(), salt)
        .expect("Password hashing failed")
        .to_string()
}

/// Verify a password against a stored Argon2 PHC hash.
///
/// Fails closed: an unparsable stored hash denies the login (`false`) instead of panicking the
/// caller. The hash is persisted/replicated state, so a single corrupt one must
/// not take down the pump on every login. Not a timing oracle: the password
/// input cannot influence whether the stored hash parses.
#[must_use]
pub fn verify_password(password: &str, hash: &str) -> bool {
    Argon2::default()
        .verify_password(password.as_bytes(), hash)
        .is_ok()
}

/// A random alphanumeric string, with a length drawn uniformly from `range`.
#[must_use]
pub fn generate_secret(range: Range<usize>) -> String {
    let length = rand::rng().random_range(range);
    let mut rng = rand::rng();
    (0..length)
        .map(|_| rng.sample(Alphanumeric) as char)
        .collect()
}
