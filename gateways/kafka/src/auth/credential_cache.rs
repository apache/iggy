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
//!   does not show here, so each connection logs in to Iggy, as without the cache.
//! - The board missed no part of the log since the login: it found no gap in the log and did
//!   not stop reading it. A gap can hide a password change.
//! - The board shows no change of the user since the login: no password change, no revoke, no
//!   rename and no permission change.
//! - The login is younger than the lifetime that `IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS` sets.
//!
//! A connection that the cache admitted closes at its next request while the board does not
//! follow the log, and once it misses part of the log, so that its client signs in again
//! ([`AuthenticatedPrincipal::cached_login`]).
//!
//! The cache keeps an Argon2id hash of the password with a random salt, as Iggy does, and never
//! the password. Concurrent first logins of one user wait for one Iggy login. At most as many
//! Argon2 jobs run at once as the gateway runs credential checks. While the board follows the
//! log, a login that fails costs one Argon2 verify whether or not the cache holds its user, so
//! that its time does not tell which.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arc_swap::{ArcSwapOption, Guard};
use argon2::{Argon2, PasswordHasher, PasswordVerifier, password_hash};
use async_trait::async_trait;
use secrecy::{ExposeSecret, SecretString};
use tokio::sync::{
    Mutex as Turn, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore, SemaphorePermit,
};
use tokio::task::spawn_blocking;
use tokio::time::Instant;
use tracing::debug;

use super::{AuthError, AuthenticatedPrincipal, SaslAuthenticator};
use crate::bridge::PermissionBoard;
use crate::protocol::sasl::PlainCredentials;

/// How long a login answers its repeats when `IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS` is unset.
pub const DEFAULT_CREDENTIAL_CACHE_LIFETIME: Duration = Duration::from_mins(5);

/// Users that the cache holds at most. Past it, the users whose last login outlived the lifetime
/// make room. A login that still finds no room goes to Iggy and stays unknown here.
const MAX_USERS: usize = 4096;

/// The least time between two sweeps of a full cache, so that a burst of new names does not scan
/// it once each.
const FULL_SWEEP_SPACING: Duration = Duration::from_secs(1);

/// The hash that a login that failed verifies its password against, when the cache kept no login
/// of its user to verify it against. The result is discarded. Iggy runs the same kind of verify
/// for a username that it does not know.
static DECOY_HASH: LazyLock<String> = LazyLock::new(|| {
    hash_password(&SecretString::from("kafka-gateway-timing-guard")).unwrap_or_default()
});

/// A [`SaslAuthenticator`] that asks `inner` once for each user, and answers a repeat of a login
/// that succeeded from that answer. The module documentation says when.
pub struct CachedAuthenticator {
    inner: Arc<dyn SaslAuthenticator>,
    board: Arc<PermissionBoard>,
    lifetime: Duration,
    users: Mutex<Users>,
    /// One for each Argon2 job that may run at once. A job holds its permit until it ends, also
    /// after its caller stopped waiting.
    hashes: Arc<Semaphore>,
}

/// The users that the cache holds, by username.
struct Users {
    by_name: HashMap<String, Arc<UserLogins>>,
    /// When the cache last dropped the logins that outlived the lifetime.
    swept: Instant,
}

/// The last login of one user that succeeded, and the turn that lets one connection at a time ask
/// Iggy.
#[derive(Default)]
struct UserLogins {
    /// Held while a connection asks Iggy, and then until the cache keeps its login. The other
    /// connections of the user wait for that login instead of asking too.
    turn: Arc<Turn<()>>,
    verified: ArcSwapOption<Verified>,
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
    /// `board` follows the change log. At most `hashes` Argon2 jobs run at once: the verifies of
    /// the repeats and of the logins that fail, and the hashes of the logins that the cache keeps.
    /// `main` passes `IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS`.
    #[must_use]
    pub fn new(
        inner: Arc<dyn SaslAuthenticator>,
        board: Arc<PermissionBoard>,
        lifetime: Duration,
        hashes: usize,
    ) -> Self {
        // Here rather than in the first login that fails, which would take one hash longer.
        let _: &String = LazyLock::force(&DECOY_HASH);
        Self {
            inner,
            board,
            lifetime,
            users: Mutex::new(Users {
                by_name: HashMap::new(),
                swept: Instant::now(),
            }),
            hashes: Arc::new(Semaphore::new(hashes.max(1))),
        }
    }

    /// Drops the logins that outlived the lifetime, once a lifetime.
    fn sweep(&self) {
        lock(&self.users).sweep_if_due(self.lifetime);
    }

    /// The entry of `username`. `None` when the cache is full of users that a young login or a
    /// connection holds.
    fn user(&self, username: &str) -> Option<Arc<UserLogins>> {
        let mut users = lock(&self.users);
        users.sweep_if_due(self.lifetime);
        if let Some(user) = users.by_name.get(username) {
            return Some(Arc::clone(user));
        }
        if users.by_name.len() >= MAX_USERS {
            return None;
        }
        let user = Arc::new(UserLogins::default());
        let _: Option<Arc<UserLogins>> =
            users.by_name.insert(username.to_owned(), Arc::clone(&user));
        drop(users);
        Some(user)
    }

    /// The principal of `login` if `credentials` hold its password and it may still answer them
    /// after the verify. The principal names the login, so that its connection signs in again
    /// when the board does not follow the log or misses part of it.
    async fn reuse(
        &self,
        login: &Arc<Verified>,
        credentials: &PlainCredentials,
    ) -> Option<AuthenticatedPrincipal> {
        let password = credentials.password.clone();
        let held = Arc::clone(login);
        let same = self
            .hash_job(move || matches_hash(&password, &held.hash))
            .await
            .unwrap_or(false);
        // The board can miss part of the log, or show a change of the user, while the verify runs.
        (same && self.answers(login, &credentials.username)).then(|| AuthenticatedPrincipal {
            cached_login: Some(login.revision),
            ..login.principal.clone()
        })
    }

    /// Asks Iggy. `verified_here` says whether the connection verified its password against a
    /// login that the cache keeps. See [`Self::even_out`].
    async fn ask_iggy(
        &self,
        credentials: &PlainCredentials,
        slot: SemaphorePermit<'_>,
        verified_here: bool,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        let answer = self.inner.authenticate(credentials, slot).await;
        if answer.is_err() {
            self.even_out(credentials, verified_here).await;
        }
        answer
    }

    /// Verifies the password of a login that failed against [`DECOY_HASH`], unless the connection
    /// verified it against a login that the cache keeps. So each login that fails costs one
    /// Argon2 verify, and its time does not tell whether the cache holds its user.
    async fn even_out(&self, credentials: &PlainCredentials, verified_here: bool) {
        if verified_here {
            return;
        }
        let password = credentials.password.clone();
        let _: Option<bool> = self
            .hash_job(move || matches_hash(&password, &DECOY_HASH))
            .await;
    }

    /// Runs `job` once one of [`Self::hashes`] is free. See [`run_hash`].
    async fn hash_job<T: Send + 'static>(
        &self,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        // Never closed, so the wait does not fail.
        let permit = Arc::clone(&self.hashes).acquire_owned().await.ok()?;
        run_hash(permit, job).await
    }

    /// Whether `login` may answer a login of `username`: [`can_answer`] holds, and the board
    /// follows the change log and shows no change of the user since.
    fn answers(&self, login: &Verified, username: &str) -> bool {
        let unchanged = |user| {
            let mut seen = login.revision;
            self.board
                .changed_since(user, username, &mut seen)
                .is_none()
        };
        can_answer(&self.board, self.lifetime, login.revision, login.at)
            && self.board.follows()
            // By name too: a rename or a revoke of a user that the board did not hold yet.
            && unchanged(login.principal.user)
            && unchanged(None)
    }

    /// Keeps the login that `principal` answers for `credentials` as the last one of `user`, in a
    /// task of its own: Iggy accepted the credentials, so the client does not wait for a hash
    /// permit. The task holds `turn` until it keeps the login, so that the other connections of
    /// the user reuse the login instead of asking Iggy each. So one task at most runs for each
    /// user that the cache holds.
    ///
    /// A login whose user could not be read is not kept, so that the next one reads its
    /// permissions. Nor is a login that [`can_answer`] refuses, before or after the wait for a
    /// permit: its hash would answer nothing.
    fn remember(
        &self,
        user: Arc<UserLogins>,
        turn: OwnedMutexGuard<()>,
        credentials: &PlainCredentials,
        principal: &AuthenticatedPrincipal,
        (revision, at): (u64, Instant),
    ) {
        if principal.user.is_none()
            || !principal.permissions_known
            || !can_answer(&self.board, self.lifetime, revision, at)
        {
            return;
        }
        let (board, lifetime) = (Arc::clone(&self.board), self.lifetime);
        let hashes = Arc::clone(&self.hashes);
        let password = credentials.password.clone();
        let principal = principal.clone();
        drop(tokio::spawn(async move {
            // Never closed, so the wait does not fail.
            let Ok(permit) = hashes.acquire_owned().await else {
                return;
            };
            if !can_answer(&board, lifetime, revision, at) {
                return;
            }
            if let Some(Some(hash)) = run_hash(permit, move || hash_password(&password)).await {
                user.verified.store(Some(Arc::new(Verified {
                    hash,
                    principal,
                    revision,
                    at,
                })));
            }
            drop(turn);
        }));
    }
}

impl Users {
    /// Drops each login that outlived `lifetime`, also of a user that a connection holds, and
    /// each user that holds no login and that no connection holds. Once a lifetime, so that the
    /// hash of a deleted user goes too, and at most once a [`FULL_SWEEP_SPACING`] while the
    /// cache is full.
    fn sweep_if_due(&mut self, lifetime: Duration) {
        let since = self.swept.elapsed();
        let full = self.by_name.len() >= MAX_USERS;
        if since < lifetime && !(full && since >= FULL_SWEEP_SPACING) {
            return;
        }
        self.by_name.retain(|_, user| {
            user.forget_older_than(lifetime);
            Arc::strong_count(user) > 1 || user.verified.load().is_some()
        });
        self.swept = Instant::now();
    }
}

impl UserLogins {
    /// Drops the last login if it outlived `lifetime`, unless a newer one took its place.
    fn forget_older_than(&self, lifetime: Duration) {
        let last = self.verified.load();
        if last
            .as_ref()
            .is_some_and(|login| login.at.elapsed() >= lifetime)
        {
            let _: Guard<Option<Arc<Verified>>> = self.verified.compare_and_swap(&last, None);
        }
    }
}

#[async_trait]
impl SaslAuthenticator for CachedAuthenticator {
    async fn authenticate(
        &self,
        credentials: &PlainCredentials,
        slot: SemaphorePermit<'_>,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        // Without the log, no login answers another. Each connection then asks Iggy at once, as
        // without the cache, and waits for no other connection of its user. The old logins still
        // go once their lifetime ends. No login verifies a password here, so none needs a decoy.
        if !self.board.follows() {
            self.sweep();
            return self.inner.authenticate(credentials, slot).await;
        }
        let Some(user) = self.user(&credentials.username) else {
            return self.ask_iggy(credentials, slot, false).await;
        };
        let mut seen = user.verified.load_full();
        let mut verified_here = false;
        loop {
            if let Some(login) = seen
                .as_ref()
                .filter(|login| self.answers(login, &credentials.username))
            {
                verified_here = true;
                if let Some(principal) = self.reuse(login, credentials).await {
                    debug!("SASL login answered by an earlier login of the same credentials");
                    return Ok(principal);
                }
            }
            let turn = Arc::clone(&user.turn).lock_owned().await;
            // A connection that held the turn meanwhile may have logged in with these
            // credentials. This one verifies that login without the turn, so that the other
            // connections of the user do not wait for the verify.
            let latest = user.verified.load_full();
            if latest.as_ref().map(Arc::as_ptr) != seen.as_ref().map(Arc::as_ptr) {
                drop(turn);
                seen = latest;
                continue;
            }
            if !self.board.follows() {
                // The log stopped while this connection waited. Its login could answer no other
                // connection, so they do not wait for it.
                drop(turn);
                return self.ask_iggy(credentials, slot, verified_here).await;
            }
            let started = (self.board.revision(), Instant::now());
            let answer = self.inner.authenticate(credentials, slot).await;
            if let Ok(principal) = &answer {
                self.remember(user, turn, credentials, principal, started);
            } else {
                drop(turn);
                self.even_out(credentials, verified_here).await;
            }
            return answer;
        }
    }
}

impl fmt::Debug for CachedAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // No usernames: a username is as sensitive as the credentials it came with.
        let users = lock(&self.users).by_name.len();
        f.debug_struct("CachedAuthenticator")
            .field("inner", &self.inner)
            .field("lifetime", &self.lifetime)
            .field("users", &users)
            .finish_non_exhaustive()
    }
}

/// Whether a login from the board's revision `revision` that started at `at` can still answer
/// another: it is younger than `lifetime`, and `board` missed no change after it.
fn can_answer(board: &PermissionBoard, lifetime: Duration, revision: u64, at: Instant) -> bool {
    at.elapsed() < lifetime && !board.missed_changes_since(revision)
}

/// Runs `job` in Tokio's blocking pool, since a hash takes tens of milliseconds. The job holds
/// `permit` until it ends, also when its caller stops waiting, so that the Argon2 memory stays
/// bounded. `None` if the job did not run to its end.
async fn run_hash<T: Send + 'static>(
    permit: OwnedSemaphorePermit,
    job: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    spawn_blocking(move || {
        let done = job();
        drop(permit);
        done
    })
    .await
    .ok()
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
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::join_all;
    use tokio::time::{advance, sleep, timeout};

    use super::*;
    use crate::auth::{Grants, UserKey};
    use crate::bridge::UserAccess;
    use crate::protocol::acl::PrincipalPermissions;

    const ALICE: UserKey = UserKey {
        user_id: 7,
        created_at: 1_000,
    };

    /// Longer than any test runs.
    const TEST_RUN: Duration = Duration::from_hours(1);

    /// The Argon2 jobs that run at once, as with the default of
    /// `IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS`.
    const HASHES: usize = 4;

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

        /// A fake Iggy whose logins each take `delay`.
        fn slow(password: &str, delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                delay,
                ..Arc::into_inner(Self::new(password)).expect("one owner")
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
                cached_login: None,
            })
        }
    }

    /// A board that follows the change log for the whole test and holds `alice`.
    fn board() -> Arc<PermissionBoard> {
        let board = Arc::new(PermissionBoard::default());
        board.show_user(ALICE, "alice", UserAccess::Active(Grants::default()));
        board.show_following_for(TEST_RUN);
        board
    }

    fn cache(iggy: &Arc<FakeIggy>, board: &Arc<PermissionBoard>) -> CachedAuthenticator {
        CachedAuthenticator::new(
            Arc::clone(iggy) as Arc<dyn SaslAuthenticator>,
            Arc::clone(board),
            DEFAULT_CREDENTIAL_CACHE_LIFETIME,
            HASHES,
        )
    }

    /// The current state that a read after a gap in the log shows: `alice`, unchanged.
    fn alice_unchanged() -> HashMap<UserKey, (String, UserAccess)> {
        HashMap::from([(
            ALICE,
            ("alice".to_owned(), UserAccess::Active(Grants::default())),
        )])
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

    /// A login of `username` with a wrong password.
    async fn login_as(
        cache: &CachedAuthenticator,
        username: &str,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        let slots = Semaphore::new(1);
        let credentials = PlainCredentials {
            username: username.to_owned(),
            password: SecretString::from("guess"),
        };
        let slot = slots.acquire().await.expect("an open semaphore");
        cache.authenticate(&credentials, slot).await
    }

    /// Fills `cache` with users that each hold a login from now.
    fn fill(cache: &CachedAuthenticator) {
        let held = (0..MAX_USERS).map(|index| {
            let user = UserLogins::default();
            user.verified.store(Some(Arc::new(Verified {
                hash: String::new(),
                principal: AuthenticatedPrincipal::anonymous(),
                revision: 0,
                at: Instant::now(),
            })));
            (format!("user-{index}"), Arc::new(user))
        });
        lock(&cache.users).by_name.extend(held);
    }

    fn held_users(cache: &CachedAuthenticator) -> usize {
        lock(&cache.users).by_name.len()
    }

    /// Waits until the cache kept the last login of `alice` or gave it up: its task holds the
    /// turn until then.
    async fn kept(cache: &CachedAuthenticator) {
        let alice = lock(&cache.users).by_name.get("alice").cloned();
        if let Some(alice) = alice {
            drop(alice.turn.lock().await);
        }
    }

    /// Holds the Argon2 permit of a cache that has one, until the returned sender sends or is
    /// dropped.
    async fn hold_the_permit(cache: &CachedAuthenticator) -> std::sync::mpsc::Sender<()> {
        let (end, ended) = std::sync::mpsc::channel::<()>();
        let started = timeout(
            Duration::from_millis(10),
            cache.hash_job(move || ended.recv().ok()),
        )
        .await;
        assert!(started.is_err(), "the job waits for the sender");
        end
    }

    /// A cache whose Argon2 jobs run one at a time.
    fn one_hash_at_a_time(iggy: &Arc<FakeIggy>) -> CachedAuthenticator {
        CachedAuthenticator::new(
            Arc::clone(iggy) as Arc<dyn SaslAuthenticator>,
            board(),
            DEFAULT_CREDENTIAL_CACHE_LIFETIME,
            1,
        )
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
    async fn given_a_repeat_that_the_cache_answers_should_name_the_login_it_matched() {
        let iggy = FakeIggy::new("secret");
        let board = board();
        let cache = cache(&iggy, &board);
        let before = board.revision();

        let first = login(&cache, "secret").await.expect("the first login");
        let again = login(&cache, "secret").await.expect("the repeat");

        assert_eq!(first.cached_login, None, "Iggy checked the first login");
        assert_eq!(again.cached_login, Some(before));
    }

    /// The repeat finds the login good, then verifies the password. The gap comes meanwhile.
    #[tokio::test]
    async fn given_a_gap_in_the_log_while_a_repeat_is_verified_should_ask_iggy() {
        let iggy = FakeIggy::new("secret");
        let board = board();
        let cache = cache(&iggy, &board);
        login(&cache, "secret").await.expect("the first login");

        let (repeat, ()) = tokio::join!(login(&cache, "secret"), async {
            board.show_current_state(alice_unchanged());
        });

        let repeat = repeat.expect("a login that Iggy checked");
        assert_eq!(iggy.logins(), 2);
        assert_eq!(repeat.cached_login, None);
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
        let iggy = FakeIggy::slow("secret", Duration::from_millis(100));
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
        board.show_password_change(ALICE, "alice");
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
        board.show_permissions(ALICE, "alice", grants);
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

        board.show_user(ALICE, "alice", UserAccess::Revoked);
        // The fake Iggy still knows alice: what matters is that it was asked.
        login(&cache, "secret")
            .await
            .expect("a login after the revoke");

        assert_eq!(iggy.logins(), 2);
    }

    /// A read of the current state follows a gap in the log, and the gap can hide a password
    /// change, even of a user that the read shows unchanged.
    #[tokio::test]
    async fn given_a_current_state_read_after_the_login_should_ask_iggy_again() {
        let iggy = FakeIggy::new("secret");
        let board = board();
        let cache = cache(&iggy, &board);
        login(&cache, "secret").await.expect("the first login");

        board.show_current_state(alice_unchanged());
        login(&cache, "secret")
            .await
            .expect("a login after the read");
        login(&cache, "secret").await.expect("its repeat");

        assert_eq!(iggy.logins(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_board_whose_last_read_to_the_end_is_old_should_ask_iggy_again() {
        let iggy = FakeIggy::new("secret");
        let board = board();
        board.show_following_for(Duration::from_secs(2));
        let cache = cache(&iggy, &board);
        login(&cache, "secret").await.expect("the first login");
        login(&cache, "secret").await.expect("its repeat");
        let while_following = iggy.logins();

        advance(Duration::from_secs(3)).await;
        login(&cache, "secret")
            .await
            .expect("a login once the read is old");

        assert_eq!(while_following, 1);
        assert_eq!(iggy.logins(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_board_that_does_not_follow_when_logins_of_one_user_come_together_should_ask_iggy_for_each_at_once()
     {
        let iggy = FakeIggy::slow("secret", Duration::from_millis(100));
        let board = board();
        board.show_lost_log();
        let cache = cache(&iggy, &board);
        let start = Instant::now();

        let logins = join_all((0..4).map(|_| login(&cache, "secret"))).await;

        assert!(logins.iter().all(Result::is_ok), "{logins:?}");
        assert_eq!(iggy.logins(), 4);
        assert_eq!(
            start.elapsed(),
            Duration::from_millis(100),
            "no login waits for another"
        );
        assert_eq!(held_users(&cache), 0, "nothing to keep without the log");
    }

    #[tokio::test(start_paused = true)]
    async fn given_logins_that_wait_for_one_user_when_the_log_stops_should_ask_iggy_at_once() {
        let iggy = FakeIggy::slow("secret", Duration::from_secs(1));
        let board = board();
        let cache = cache(&iggy, &board);
        let start = Instant::now();
        let stop = async {
            sleep(Duration::from_millis(10)).await;
            board.show_lost_log();
        };

        let (logins, ()) = tokio::join!(join_all((0..4).map(|_| login(&cache, "secret"))), stop);

        assert!(logins.iter().all(Result::is_ok), "{logins:?}");
        assert_eq!(iggy.logins(), 4);
        assert_eq!(
            start.elapsed(),
            Duration::from_secs(2),
            "after the first login, the others ask Iggy together"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_board_that_stopped_following_should_still_drop_the_old_logins() {
        let iggy = FakeIggy::new("secret");
        let board = board();
        let cache = cache(&iggy, &board);
        login(&cache, "secret").await.expect("the first login");
        kept(&cache).await;
        board.show_lost_log();

        advance(DEFAULT_CREDENTIAL_CACHE_LIFETIME).await;
        login(&cache, "secret")
            .await
            .expect("a login without the log");

        assert_eq!(held_users(&cache), 0, "the hash of the old login went");
    }

    #[tokio::test]
    async fn given_a_hash_whose_caller_stopped_waiting_should_hold_its_permit_until_it_ends() {
        let cache = CachedAuthenticator::new(
            FakeIggy::new("secret") as Arc<dyn SaslAuthenticator>,
            board(),
            DEFAULT_CREDENTIAL_CACHE_LIFETIME,
            1,
        );
        let (end, ended) = std::sync::mpsc::channel::<()>();

        let first = timeout(
            Duration::from_millis(10),
            cache.hash_job(move || ended.recv().ok()),
        )
        .await;
        let second = timeout(Duration::from_millis(50), cache.hash_job(|| ())).await;
        end.send(()).expect("the first job waits");
        let third = cache.hash_job(|| ()).await;

        assert!(first.is_err(), "its caller stopped waiting");
        assert!(second.is_err(), "the first job still held the permit");
        assert_eq!(third, Some(()));
    }

    #[tokio::test]
    async fn given_a_login_older_than_the_lifetime_should_ask_iggy_again() {
        let iggy = FakeIggy::new("secret");
        let cache = CachedAuthenticator::new(
            Arc::clone(&iggy) as Arc<dyn SaslAuthenticator>,
            board(),
            Duration::from_millis(20),
            HASHES,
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

    #[tokio::test(start_paused = true)]
    async fn given_a_full_cache_of_old_logins_when_a_new_user_comes_should_make_room() {
        let cache = cache(&FakeIggy::new("secret"), &board());
        fill(&cache);

        advance(DEFAULT_CREDENTIAL_CACHE_LIFETIME).await;

        assert!(cache.user("newcomer").is_some());
        assert_eq!(held_users(&cache), 1, "the old logins went");
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_full_cache_of_young_logins_when_a_new_user_comes_should_keep_them() {
        let cache = cache(&FakeIggy::new("secret"), &board());
        fill(&cache);

        advance(FULL_SWEEP_SPACING).await;

        assert!(
            cache.user("newcomer").is_none(),
            "its login goes to Iggy, uncached"
        );
        assert_eq!(held_users(&cache), MAX_USERS);
    }

    /// Iggy already accepted the credentials, so the client does not wait for a hash permit. The
    /// user's next login still waits for the hash and reuses it.
    #[tokio::test]
    async fn given_busy_argon2_jobs_when_iggy_accepts_a_login_should_answer_before_its_hash() {
        let iggy = FakeIggy::new("secret");
        let cache = one_hash_at_a_time(&iggy);
        let busy = hold_the_permit(&cache).await;

        let accepted = timeout(Duration::from_millis(200), login(&cache, "secret")).await;
        drop(busy);
        let repeat = login(&cache, "secret").await;

        assert!(matches!(accepted, Ok(Ok(_))), "{accepted:?}");
        assert!(repeat.is_ok(), "{repeat:?}");
        assert_eq!(iggy.logins(), 1, "the repeat reused the login");
    }

    /// The refusal of a user that the cache does not hold verifies against the decoy. It waits
    /// for a permit, as the refusal of a user that the cache holds does for its verify.
    #[tokio::test]
    async fn given_logins_that_fail_should_each_run_an_argon2_job_whether_or_not_the_cache_holds_the_user()
     {
        let iggy = FakeIggy::new("secret");
        let cache = one_hash_at_a_time(&iggy);
        login(&cache, "secret")
            .await
            .expect("a login that the cache keeps");
        kept(&cache).await;

        let mut refusals = Vec::new();
        for username in ["alice", "mallory"] {
            let busy = hold_the_permit(&cache).await;
            let while_busy = timeout(Duration::from_millis(50), login_as(&cache, username)).await;
            drop(busy);
            refusals.push((while_busy.is_err(), login_as(&cache, username).await));
        }

        for (waited, refusal) in refusals {
            assert!(waited, "the refusal waits for an Argon2 permit");
            assert!(matches!(refusal, Err(AuthError::Rejected)), "{refusal:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn given_an_iggy_login_slower_than_the_lifetime_should_not_hash_it() {
        let cache = CachedAuthenticator::new(
            FakeIggy::slow("secret", Duration::from_secs(2)) as Arc<dyn SaslAuthenticator>,
            board(),
            Duration::from_secs(1),
            HASHES,
        );

        login(&cache, "secret").await.expect("a slow login");

        let alice = lock(&cache.users).by_name.get("alice").cloned();
        let alice = alice.expect("the entry of alice");
        assert!(alice.turn.try_lock().is_ok(), "no task waits to hash it");
        assert!(alice.verified.load().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_user_that_a_connection_holds_should_still_drop_its_login_once_it_is_old() {
        let cache = cache(&FakeIggy::new("secret"), &board());
        login(&cache, "secret").await.expect("the first login");
        kept(&cache).await;
        let held = cache.user("alice").expect("the entry of alice");

        advance(DEFAULT_CREDENTIAL_CACHE_LIFETIME).await;
        cache.sweep();

        assert!(held.verified.load().is_none(), "the hash went");
        assert_eq!(held_users(&cache), 1, "a connection still holds the entry");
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
