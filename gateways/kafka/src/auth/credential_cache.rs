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

//! Answers a repeated SASL login from a login that succeeded, without a new Iggy login.
//!
//! An Iggy login costs a password hash on an Iggy shard and a replicated `Register` on the
//! metadata primary, and its logout costs a replicated `Logout`. A Kafka client opens several
//! connections to each broker, and new ones after a timeout. With an Iggy login for each
//! connection, an ordinary client load fills the metadata prepare queue of Iggy, and Iggy refuses
//! the logins.
//!
//! The first connection of a user logs in to Iggy. A later connection that presents the same
//! password gets the principal of that login while all of these hold:
//!
//! - The [`PermissionBoard`] follows Iggy's metadata change log. Without it, a password change
//!   does not show here, so each connection logs in to Iggy.
//! - The board shows no change of the user since the login: no password change, no revoke, no
//!   rename and no permission change.
//! - The login is younger than the lifetime that `IGGY_KAFKA_CREDENTIAL_CACHE_SECS` sets.
//!
//! The cache keeps an Argon2id hash of the password with a random salt, as Iggy does, and never
//! the password. Concurrent first logins of one user wait for one Iggy login.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use argon2::{Argon2, PasswordHasher, PasswordVerifier, password_hash};
use async_trait::async_trait;
use secrecy::{ExposeSecret, SecretString};
use tokio::sync::{Mutex as Turn, SemaphorePermit};
use tokio::task::spawn_blocking;
use tokio::time::Instant;
use tracing::debug;

use super::{AuthError, AuthenticatedPrincipal, SaslAuthenticator};
use crate::bridge::PermissionBoard;
use crate::protocol::sasl::PlainCredentials;

/// How long a login answers its repeats when `IGGY_KAFKA_CREDENTIAL_CACHE_SECS` is unset.
pub const DEFAULT_CREDENTIAL_CACHE_LIFETIME: Duration = Duration::from_mins(5);

/// Users that the cache holds at most. Each Iggy user takes one entry, so a full cache means that
/// peers present names of no Iggy user. Past it, a login goes to Iggy and stays unknown here.
const MAX_USERS: usize = 4096;

/// A [`SaslAuthenticator`] that asks `inner` once for each user, and answers a repeat of a login
/// that succeeded from that answer. The module documentation says when.
pub struct CachedAuthenticator {
    inner: Arc<dyn SaslAuthenticator>,
    board: Arc<PermissionBoard>,
    lifetime: Duration,
    users: Mutex<HashMap<String, Arc<UserLogins>>>,
}

/// The last login of one user that succeeded, and the turn that lets one connection at a time ask
/// Iggy.
#[derive(Default)]
struct UserLogins {
    /// Held while a connection asks Iggy. The other connections of the user wait for its answer
    /// instead of asking too.
    turn: Turn<()>,
    verified: Mutex<Option<Arc<Verified>>>,
}

/// A login that succeeded.
struct Verified {
    /// The Argon2id hash of the password, in the PHC string format.
    hash: String,
    principal: AuthenticatedPrincipal,
    /// The board's revision from before the login. A change of the user after it shows on the
    /// board.
    revision: u64,
    /// When the login started.
    at: Instant,
}

impl CachedAuthenticator {
    /// Asks `inner`, and lets each login that succeeded answer its repeats for `lifetime` while
    /// `board` follows the change log.
    #[must_use]
    pub fn new(
        inner: Arc<dyn SaslAuthenticator>,
        board: Arc<PermissionBoard>,
        lifetime: Duration,
    ) -> Self {
        Self {
            inner,
            board,
            lifetime,
            users: Mutex::default(),
        }
    }

    /// The entry of `username`. `None` when the cache is full of users that hold a login or that
    /// a connection holds now.
    fn user(&self, username: &str) -> Option<Arc<UserLogins>> {
        let mut users = lock(&self.users);
        if let Some(user) = users.get(username) {
            return Some(Arc::clone(user));
        }
        if users.len() >= MAX_USERS {
            users.retain(|_, user| Arc::strong_count(user) > 1 || user.verified().is_some());
            if users.len() >= MAX_USERS {
                return None;
            }
        }
        let user = Arc::new(UserLogins::default());
        users.insert(username.to_owned(), Arc::clone(&user));
        drop(users);
        Some(user)
    }

    /// The principal of `verified` if it may answer `credentials` now and they hold its password.
    async fn reuse(
        &self,
        verified: Option<&Arc<Verified>>,
        credentials: &PlainCredentials,
    ) -> Option<AuthenticatedPrincipal> {
        let verified = verified.filter(|verified| self.answers(verified, &credentials.username))?;
        let password = SecretString::from(credentials.password.expose_secret().to_owned());
        let held = Arc::clone(verified);
        // The hash takes tens of milliseconds, too long for a task of the runtime.
        let same = spawn_blocking(move || matches_hash(&password, &held.hash))
            .await
            .unwrap_or(false);
        same.then(|| verified.principal.clone())
    }

    /// Whether `verified` may answer a login of `username`: it is young enough, and the board
    /// follows the change log and shows no change of the user since.
    fn answers(&self, verified: &Verified, username: &str) -> bool {
        let unchanged = |user| {
            let mut seen = verified.revision;
            self.board
                .changed_since(user, username, &mut seen)
                .is_none()
        };
        verified.at.elapsed() < self.lifetime
            && self.board.follows()
            // By name too: a rename or a revoke of a user that the board did not hold yet.
            && unchanged(verified.principal.user)
            && unchanged(None)
    }

    /// Keeps the login that `principal` answers for `credentials` as the last one of `user`.
    ///
    /// A login whose user could not be read is not kept, so the next one reads its permissions.
    async fn remember(
        &self,
        user: &UserLogins,
        credentials: &PlainCredentials,
        principal: &AuthenticatedPrincipal,
        (revision, at): (u64, Instant),
    ) {
        if principal.user.is_none() || !principal.permissions_known {
            return;
        }
        let password = SecretString::from(credentials.password.expose_secret().to_owned());
        let Ok(Some(hash)) = spawn_blocking(move || hash_password(&password)).await else {
            return;
        };
        *lock(&user.verified) = Some(Arc::new(Verified {
            hash,
            principal: principal.clone(),
            revision,
            at,
        }));
    }
}

impl UserLogins {
    fn verified(&self) -> Option<Arc<Verified>> {
        lock(&self.verified).clone()
    }
}

#[async_trait]
impl SaslAuthenticator for CachedAuthenticator {
    async fn authenticate(
        &self,
        credentials: &PlainCredentials,
        slot: SemaphorePermit<'_>,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        let Some(user) = self.user(&credentials.username) else {
            return self.inner.authenticate(credentials, slot).await;
        };
        let seen = user.verified();
        if let Some(principal) = self.reuse(seen.as_ref(), credentials).await {
            debug!("SASL login answered by an earlier login of the same credentials");
            return Ok(principal);
        }
        let _turn = user.turn.lock().await;
        // A connection that held the turn meanwhile may have logged in with these credentials.
        let latest = user.verified();
        if !same_login(latest.as_ref(), seen.as_ref())
            && let Some(principal) = self.reuse(latest.as_ref(), credentials).await
        {
            debug!("SASL login answered by a login that ran while it waited");
            return Ok(principal);
        }
        let started = (self.board.revision(), Instant::now());
        let principal = self.inner.authenticate(credentials, slot).await?;
        self.remember(&user, credentials, &principal, started).await;
        Ok(principal)
    }
}

impl fmt::Debug for CachedAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // No usernames: a username is as sensitive as the credentials it came with.
        let users = lock(&self.users).len();
        f.debug_struct("CachedAuthenticator")
            .field("inner", &self.inner)
            .field("lifetime", &self.lifetime)
            .field("users", &users)
            .finish_non_exhaustive()
    }
}

/// Whether `a` and `b` are the same login, or both none.
fn same_login(a: Option<&Arc<Verified>>, b: Option<&Arc<Verified>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

/// The Argon2id hash of `password` with a random salt, as Iggy keeps it. `None` if hashing failed.
fn hash_password(password: &SecretString) -> Option<String> {
    Argon2::default()
        .hash_password_with_salt(
            password.expose_secret().as_bytes(),
            &password_hash::generate_salt(),
        )
        .ok()
        .as_ref()
        .map(ToString::to_string)
}

/// Whether `password` has the Argon2 hash `hash`. False for a hash that does not parse.
fn matches_hash(password: &SecretString, hash: &str) -> bool {
    Argon2::default()
        .verify_password(password.expose_secret().as_bytes(), hash)
        .is_ok()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::join_all;
    use tokio::sync::Semaphore;
    use tokio::time::sleep;

    use super::*;
    use crate::auth::{Grants, UserKey};
    use crate::bridge::UserAccess;
    use crate::protocol::acl::PrincipalPermissions;

    const ALICE: UserKey = UserKey {
        user_id: 7,
        created_at: 1_000,
    };

    /// Iggy with one user, `alice`, whose password the test sets.
    #[derive(Debug)]
    struct FakeIggy {
        password: Mutex<String>,
        /// The permissions of `alice` are unknown after a login, as when the read of the user
        /// fails.
        unread: bool,
        delay: Duration,
        logins: AtomicUsize,
    }

    impl FakeIggy {
        fn new(password: &str) -> Arc<Self> {
            Arc::new(Self {
                password: Mutex::new(password.to_owned()),
                unread: false,
                delay: Duration::ZERO,
                logins: AtomicUsize::new(0),
            })
        }

        fn logins(&self) -> usize {
            self.logins.load(Ordering::SeqCst)
        }

        fn change_password(&self, password: &str) {
            password.clone_into(&mut lock(&self.password));
        }
    }

    #[async_trait]
    impl SaslAuthenticator for FakeIggy {
        async fn authenticate(
            &self,
            credentials: &PlainCredentials,
            slot: SemaphorePermit<'_>,
        ) -> Result<AuthenticatedPrincipal, AuthError> {
            drop(slot);
            self.logins.fetch_add(1, Ordering::SeqCst);
            sleep(self.delay).await;
            if credentials.username != "alice"
                || credentials.password.expose_secret() != lock(&self.password).as_str()
            {
                return Err(AuthError::Rejected);
            }
            Ok(AuthenticatedPrincipal {
                username: "alice".to_owned(),
                user: (!self.unread).then_some(ALICE),
                permissions: PrincipalPermissions::default(),
                topic_reads: Arc::default(),
                permissions_known: !self.unread,
            })
        }
    }

    /// A board that follows the change log and holds `alice`.
    fn board() -> Arc<PermissionBoard> {
        let board = Arc::new(PermissionBoard::default());
        board.set(ALICE, "alice", UserAccess::Active(Grants::default()));
        board.set_following(true);
        board
    }

    fn cache(iggy: &Arc<FakeIggy>, board: &Arc<PermissionBoard>) -> CachedAuthenticator {
        CachedAuthenticator::new(
            Arc::clone(iggy) as Arc<dyn SaslAuthenticator>,
            Arc::clone(board),
            DEFAULT_CREDENTIAL_CACHE_LIFETIME,
        )
    }

    async fn login(
        cache: &CachedAuthenticator,
        password: &str,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        let slots = Semaphore::new(1);
        let credentials = PlainCredentials {
            username: "alice".to_owned(),
            password: SecretString::from(password.to_owned()),
        };
        let slot = slots.acquire().await.expect("an open semaphore");
        cache.authenticate(&credentials, slot).await
    }

    #[tokio::test]
    async fn given_a_login_that_succeeded_when_the_same_credentials_come_again_should_not_ask_iggy()
    {
        let iggy = FakeIggy::new("secret");
        let cache = cache(&iggy, &board());

        login(&cache, "secret").await.expect("the first login");
        let again = login(&cache, "secret").await.expect("the repeat");

        assert_eq!(iggy.logins(), 1);
        assert_eq!(again.user, Some(ALICE));
    }

    #[tokio::test]
    async fn given_a_login_that_succeeded_when_a_wrong_password_comes_should_ask_iggy_and_keep_the_login()
     {
        let iggy = FakeIggy::new("secret");
        let cache = cache(&iggy, &board());

        login(&cache, "secret").await.expect("the first login");
        let wrong = login(&cache, "guess").await;
        login(&cache, "secret")
            .await
            .expect("the right password again");

        assert!(matches!(wrong, Err(AuthError::Rejected)), "{wrong:?}");
        assert_eq!(iggy.logins(), 2);
    }

    #[tokio::test]
    async fn given_concurrent_first_logins_of_one_user_should_ask_iggy_once() {
        let iggy = Arc::new(FakeIggy {
            delay: Duration::from_millis(100),
            ..Arc::into_inner(FakeIggy::new("secret")).expect("one owner")
        });
        let cache = cache(&iggy, &board());

        let logins = join_all((0..8).map(|_| login(&cache, "secret"))).await;

        assert!(logins.iter().all(Result::is_ok), "{logins:?}");
        assert_eq!(iggy.logins(), 1);
    }

    #[tokio::test]
    async fn given_a_password_change_on_the_change_log_should_ask_iggy_again() {
        let iggy = FakeIggy::new("old");
        let board = board();
        let cache = cache(&iggy, &board);
        login(&cache, "old").await.expect("the first login");

        iggy.change_password("new");
        board.end_sessions(ALICE, "alice");
        let old = login(&cache, "old").await;
        login(&cache, "new").await.expect("the new password");
        login(&cache, "new").await.expect("its repeat");

        assert!(matches!(old, Err(AuthError::Rejected)), "{old:?}");
        assert_eq!(iggy.logins(), 3);
    }

    #[tokio::test]
    async fn given_a_permission_change_on_the_change_log_should_ask_iggy_again() {
        let iggy = FakeIggy::new("secret");
        let board = board();
        let cache = cache(&iggy, &board);
        login(&cache, "secret").await.expect("the first login");

        let grants = Grants {
            permissions: PrincipalPermissions {
                read_servers: true,
                ..PrincipalPermissions::default()
            },
            topic_reads: Arc::default(),
        };
        board.set_permissions(ALICE, "alice", grants);
        login(&cache, "secret")
            .await
            .expect("a login after the change");

        assert_eq!(iggy.logins(), 2);
    }

    #[tokio::test]
    async fn given_a_revoked_user_should_ask_iggy_again() {
        let iggy = FakeIggy::new("secret");
        let board = board();
        let cache = cache(&iggy, &board);
        login(&cache, "secret").await.expect("the first login");

        board.set(ALICE, "alice", UserAccess::Revoked);
        // The fake Iggy still knows alice: what matters is that it was asked.
        login(&cache, "secret")
            .await
            .expect("a login after the revoke");

        assert_eq!(iggy.logins(), 2);
    }

    #[tokio::test]
    async fn given_a_board_that_does_not_follow_the_change_log_should_ask_iggy_each_time() {
        let iggy = FakeIggy::new("secret");
        let board = board();
        board.set_following(false);
        let cache = cache(&iggy, &board);

        login(&cache, "secret").await.expect("the first login");
        login(&cache, "secret").await.expect("the repeat");

        assert_eq!(iggy.logins(), 2);
    }

    #[tokio::test]
    async fn given_a_login_older_than_the_lifetime_should_ask_iggy_again() {
        let iggy = FakeIggy::new("secret");
        let cache = CachedAuthenticator::new(
            Arc::clone(&iggy) as Arc<dyn SaslAuthenticator>,
            board(),
            Duration::from_millis(20),
        );

        login(&cache, "secret").await.expect("the first login");
        sleep(Duration::from_millis(50)).await;
        login(&cache, "secret")
            .await
            .expect("a login after the lifetime");

        assert_eq!(iggy.logins(), 2);
    }

    #[tokio::test]
    async fn given_a_login_whose_permissions_were_not_read_should_not_keep_it() {
        let iggy = Arc::new(FakeIggy {
            unread: true,
            ..Arc::into_inner(FakeIggy::new("secret")).expect("one owner")
        });
        let cache = cache(&iggy, &board());

        login(&cache, "secret").await.expect("the first login");
        login(&cache, "secret").await.expect("the repeat");

        assert_eq!(iggy.logins(), 2);
    }

    #[test]
    fn given_a_cache_should_debug_without_usernames() {
        let iggy = FakeIggy::new("secret");
        let cache = cache(&iggy, &board());
        assert!(cache.user("alice").is_some());

        let shown = format!("{cache:?}");

        assert!(!shown.contains("alice"), "{shown}");
        assert!(shown.contains("users: 1"), "{shown}");
    }
}
