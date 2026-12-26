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

//! What Iggy's metadata change log said of the user of one connection since it signed in.

use tokio::time::Instant;

use crate::auth::{AuthenticatedPrincipal, UserKey};
use crate::bridge::{IggyBridge, PermissionBoard, UserAccess};
use crate::observability::{CloseCause, Disconnect};

/// One connection's place on the bridge's [`PermissionBoard`], which the change log keeps.
pub struct PermissionFollow<'a> {
    board: Option<&'a PermissionBoard>,
    /// The board's revision that the principal's permissions are as new as.
    seen: u64,
    /// When the principal signed in. `None` before that, and for `ANONYMOUS`: it names no Iggy
    /// user, so no change applies to it.
    signed_in_at: Option<Instant>,
    /// Whether a lookup read the principal, and no read of the log since showed its user. A node
    /// that is behind the board can have answered it. A login is an entry of the log itself, so
    /// what was read after one is never behind.
    unconfirmed: bool,
}

impl<'a> PermissionFollow<'a> {
    pub fn new(bridge: Option<&'a IggyBridge>) -> Self {
        let board: Option<&PermissionBoard> =
            bridge.map(|bridge| bridge.permission_board().as_ref());
        Self {
            board,
            seen: board.map_or(0, PermissionBoard::revision),
            signed_in_at: None,
            unconfirmed: false,
        }
    }

    /// Applies to `principal` what the change log said of its Iggy user since the last call. The
    /// board's revision from before that. `Err` when the user was deleted or is no longer
    /// active: the connection then closes, as Iggy ends the sessions of such a user. `Err` too
    /// when the credential cache admitted the connection, and the board does not follow the log
    /// or can have missed a change since that login.
    pub fn apply(
        &mut self,
        principal: Option<&mut AuthenticatedPrincipal>,
    ) -> Result<u64, Disconnect> {
        let Some(board) = self.board else {
            return Ok(0);
        };
        let revision = board.revision();
        let (Some(principal), Some(signed_in_at)) = (principal, self.signed_in_at) else {
            return Ok(revision);
        };
        // The cache matched the password against an earlier login. A password change since then
        // can wait unread in the log while the board does not follow it, or hide in a gap, so the
        // client signs in again. Asked at each request and apart from `seen`, so that no read of
        // the board can move past a gap unseen.
        if principal
            .cached_login
            .is_some_and(|login| !board.follows() || board.missed_changes_since(login))
        {
            return Err(Disconnect::with_detail(
                CloseCause::ReauthenticationRequired,
                format!("user {}", principal.username),
            ));
        }
        // Asked first, so the board holds each user of that read.
        let read_since_lookup = !self.unconfirmed || board.read_since(signed_in_at);
        let change = board
            .changed_since(principal.user, &principal.username, &mut self.seen)
            .or_else(|| self.confirm(board, principal.user, read_since_lookup));
        match change {
            // The board can hold older permissions than the lookup read. They wait for the next
            // read of the log, and a call after it takes what the board holds then.
            Some(UserAccess::Active(_)) if !read_since_lookup => {}
            Some(UserAccess::Active(grants)) => {
                principal.permissions = grants.permissions;
                principal.topic_reads = grants.topic_reads;
                principal.permissions_known = true;
                self.unconfirmed = false;
            }
            Some(UserAccess::Revoked) => {
                return Err(Disconnect::with_detail(
                    CloseCause::UserRevoked,
                    format!("user {}", principal.username),
                ));
            }
            None => {}
        }
        // The read at login failed. The newest active user of that name is the one that signed in
        // once the board read the log past the login and shows no revoke of the name since. A
        // board from before the login can still hold an older user of the name.
        if principal.user.is_none()
            && !principal.permissions_known
            && board.read_since(signed_in_at)
            && let Some((user, grants)) = board.active_user(&principal.username, self.seen)
        {
            principal.user = Some(user);
            principal.permissions = grants.permissions;
            principal.topic_reads = grants.topic_reads;
            principal.permissions_known = true;
        }
        Ok(revision)
    }

    /// What `board` says of `user`, which a lookup read, until a read of the log since the lookup
    /// showed it once. A user that the board does not hold after such a read is deleted. While
    /// the board does not follow the log, the lookup can be the newer one, so it stands.
    fn confirm(
        &self,
        board: &PermissionBoard,
        user: Option<UserKey>,
        read_since_lookup: bool,
    ) -> Option<UserAccess> {
        if !self.unconfirmed || !board.follows() {
            return None;
        }
        board
            .access_of(user?)
            .or_else(|| read_since_lookup.then_some(UserAccess::Revoked))
    }

    /// The principal just signed in. Changes after `revision`, from before the sign-in, apply to
    /// it, so a change while the sign-in ran does too.
    pub fn signed_in(&mut self, revision: u64) {
        self.signed_in_at = Some(Instant::now());
        self.seen = revision;
    }

    /// A lookup just read the principal. Changes since [`Self::new`], from before the lookup,
    /// apply to it.
    pub fn looked_up(&mut self) {
        self.signed_in(self.seen);
        self.unconfirmed = true;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::advance;

    use super::*;
    use crate::auth::Grants;
    use crate::protocol::acl::PrincipalPermissions;

    const ALICE: UserKey = UserKey {
        user_id: 7,
        created_at: 1_000,
    };

    /// A new user of the same name, after Iggy deleted the first.
    const ALICE_AGAIN: UserKey = UserKey {
        user_id: 7,
        created_at: 2_000,
    };

    /// Longer than any test runs.
    const TEST_RUN: Duration = Duration::from_hours(1);

    fn alice(cached_login: Option<u64>) -> AuthenticatedPrincipal {
        AuthenticatedPrincipal {
            username: "alice".to_owned(),
            user: Some(ALICE),
            permissions: PrincipalPermissions::default(),
            topic_reads: Arc::default(),
            permissions_known: true,
            cached_login,
        }
    }

    /// Alice, whose user the read right after the login did not give.
    fn alice_by_name() -> AuthenticatedPrincipal {
        AuthenticatedPrincipal {
            user: None,
            permissions_known: false,
            ..alice(None)
        }
    }

    /// The place on `board` of a connection whose principal signed in just now, as of revision
    /// `seen`.
    fn follow(board: &PermissionBoard, seen: u64) -> PermissionFollow<'_> {
        PermissionFollow {
            board: Some(board),
            seen,
            signed_in_at: Some(Instant::now()),
            unconfirmed: false,
        }
    }

    /// [`follow`] for a connection whose certificate's user a lookup read just now.
    fn follow_lookup(board: &PermissionBoard) -> PermissionFollow<'_> {
        PermissionFollow {
            unconfirmed: true,
            ..follow(board, board.revision())
        }
    }

    /// Alice as an Iggy node shows her that is behind the change log: with a permission that she
    /// lost since.
    fn alice_from_a_node_behind() -> AuthenticatedPrincipal {
        AuthenticatedPrincipal {
            permissions: PrincipalPermissions {
                manage_topics: true,
                ..PrincipalPermissions::default()
            },
            ..alice(None)
        }
    }

    /// A board that holds `alice` and follows the change log for `period` from now.
    fn board_following_for(period: Duration) -> PermissionBoard {
        let board = PermissionBoard::default();
        board.show_user(ALICE, "alice", UserAccess::Active(Grants::default()));
        board.show_following_for(period);
        board
    }

    /// A gap in the change log can hide a password change. A connection that the credential cache
    /// admitted signs in again. One whose password Iggy checked stays, as before.
    #[test]
    fn given_a_gap_in_the_log_should_close_only_the_connections_that_the_cache_admitted() {
        let board = board_following_for(TEST_RUN);
        let login = board.revision();
        let (mut cached, mut checked) = (alice(Some(login)), alice(None));
        let (mut cached_follow, mut checked_follow) =
            (follow(&board, login), follow(&board, login));
        let before_the_gap = cached_follow.apply(Some(&mut cached));

        board.show_current_state(HashMap::from([(
            ALICE,
            ("alice".to_owned(), UserAccess::Active(Grants::default())),
        )]));
        let after_the_gap = cached_follow.apply(Some(&mut cached));

        assert!(before_the_gap.is_ok());
        assert_eq!(
            after_the_gap.map_err(|disconnect| disconnect.cause()).err(),
            Some(CloseCause::ReauthenticationRequired)
        );
        assert!(
            checked_follow.apply(Some(&mut checked)).is_ok(),
            "Iggy checked its password"
        );
    }

    /// The board can find a gap between two reads of one request. The place of the connection on
    /// the board then moves past the gap, and the connection still signs in again at its next
    /// request.
    #[test]
    fn given_a_connection_that_looked_past_a_gap_should_still_close_it() {
        let board = board_following_for(TEST_RUN);
        let login = board.revision();
        let mut cached = alice(Some(login));
        board.show_current_state(HashMap::from([(
            ALICE,
            ("alice".to_owned(), UserAccess::Active(Grants::default())),
        )]));
        let mut past_the_gap = follow(&board, board.revision());

        let next_request = past_the_gap.apply(Some(&mut cached));

        assert_eq!(
            next_request.map_err(|disconnect| disconnect.cause()).err(),
            Some(CloseCause::ReauthenticationRequired)
        );
    }

    /// A read of the current state that fails, or a bridge that stops reading the log, leaves
    /// the board without the changes from then on. The connections that the cache admitted do
    /// not wait for a read that may never come.
    #[test]
    fn given_a_board_that_lost_the_log_should_close_the_connections_that_the_cache_admitted() {
        let board = board_following_for(TEST_RUN);
        let login = board.revision();
        let (mut cached, mut checked) = (alice(Some(login)), alice(None));
        let (mut cached_follow, mut checked_follow) =
            (follow(&board, login), follow(&board, login));

        board.show_lost_log();

        assert_eq!(
            cached_follow
                .apply(Some(&mut cached))
                .map_err(|disconnect| disconnect.cause())
                .err(),
            Some(CloseCause::ReauthenticationRequired)
        );
        assert!(
            checked_follow.apply(Some(&mut checked)).is_ok(),
            "Iggy checked its password"
        );
    }

    /// The follower's node answers behind its position, or its reads time out. No read reaches
    /// the end of the log, and the board stops following without a gap. A password change can
    /// wait unread in the log meanwhile, so a connection that the cache admitted signs in again
    /// at its next request. One whose password Iggy checked stays, as before.
    #[tokio::test(start_paused = true)]
    async fn given_a_board_whose_last_read_to_the_end_is_old_should_close_the_connections_that_the_cache_admitted()
     {
        let board = board_following_for(Duration::from_secs(2));
        let login = board.revision();
        let (mut cached, mut checked) = (alice(Some(login)), alice(None));
        let (mut cached_follow, mut checked_follow) =
            (follow(&board, login), follow(&board, login));
        let while_following = cached_follow.apply(Some(&mut cached));

        advance(Duration::from_secs(3)).await;
        let once_old = cached_follow.apply(Some(&mut cached));

        assert!(while_following.is_ok());
        assert!(
            !board.missed_changes_since(login),
            "no gap, only no read to the end"
        );
        assert_eq!(
            once_old.map_err(|disconnect| disconnect.cause()).err(),
            Some(CloseCause::ReauthenticationRequired)
        );
        assert!(
            checked_follow.apply(Some(&mut checked)).is_ok(),
            "Iggy checked its password"
        );
    }

    /// A user that signed in and was deleted before the board ever held it is missing in the next
    /// read of the current state. A new user can have its name by then, and the connection takes
    /// nothing of it.
    #[test]
    fn given_a_current_state_without_its_user_should_close_the_connection() {
        for mut principal in [alice(None), alice_by_name()] {
            let board = PermissionBoard::default();
            let mut follow = follow(&board, board.revision());

            board.show_current_state(HashMap::from([(
                ALICE_AGAIN,
                ("alice".to_owned(), UserAccess::Active(Grants::default())),
            )]));
            board.show_following_for(TEST_RUN);
            let user = principal.user;
            let next_request = follow.apply(Some(&mut principal));

            assert_eq!(
                next_request.map_err(|disconnect| disconnect.cause()).err(),
                Some(CloseCause::UserRevoked)
            );
            assert_eq!(principal.user, user);
        }
    }

    /// The board can still hold an older user of the name that was deleted before the login. Only
    /// a read of the log that started after the login shows which user the name is.
    #[test]
    fn given_a_login_whose_user_was_not_read_should_take_it_from_a_read_after_the_login() {
        // Its last read started a second ago.
        let board = board_following_for(Duration::from_secs(1));
        let mut principal = alice_by_name();
        let mut follow = follow(&board, board.revision());

        let before_the_read = follow.apply(Some(&mut principal));
        let user_before_the_read = principal.user;
        board.show_following_for(TEST_RUN);
        let after_the_read = follow.apply(Some(&mut principal));

        assert!(before_the_read.is_ok() && after_the_read.is_ok());
        assert_eq!(user_before_the_read, None);
        assert_eq!(principal.user, Some(ALICE));
        assert!(principal.permissions_known);
    }

    /// The permission changed before the lookup, so no later change shows it. While the board does
    /// not follow the log, the lookup can be the newer one.
    #[test]
    fn given_a_lookup_from_a_node_behind_the_log_should_take_what_a_following_board_shows() {
        let board = board_following_for(Duration::ZERO);
        let mut principal = alice_from_a_node_behind();
        let mut follow = follow_lookup(&board);

        let not_following = follow.apply(Some(&mut principal));
        let from_the_lookup = principal.permissions;
        board.show_following_for(TEST_RUN);
        let following = follow.apply(Some(&mut principal));

        assert!(not_following.is_ok() && following.is_ok());
        assert!(from_the_lookup.manage_topics);
        assert_eq!(principal.permissions, PrincipalPermissions::default());
    }

    /// The user lost the permission right before the lookup, and the last read of the log started
    /// before that. What the board holds is then the older one, also when it took it only after
    /// the connection opened. The next read has the change.
    #[test]
    fn given_a_lookup_newer_than_the_board_should_keep_it_until_the_next_read_of_the_log() {
        let managed_topics = UserAccess::Active(Grants {
            permissions: alice_from_a_node_behind().permissions,
            ..Grants::default()
        });
        for taken_after_the_connection_opened in [false, true] {
            let board = PermissionBoard::default();
            let opened_at = board.revision();
            board.show_user(ALICE, "alice", managed_topics.clone());
            // Its last read started a second ago.
            board.show_following_for(Duration::from_secs(1));
            let mut principal = alice(None);
            let mut follow = follow_lookup(&board);
            if taken_after_the_connection_opened {
                follow.seen = opened_at;
            }

            let before_the_read = follow.apply(Some(&mut principal));
            let from_the_lookup = principal.permissions;
            board.show_following_for(TEST_RUN);
            let after_the_read = follow.apply(Some(&mut principal));

            assert!(before_the_read.is_ok() && after_the_read.is_ok());
            assert!(!from_the_lookup.manage_topics, "as the lookup read it");
            assert!(principal.permissions.manage_topics, "as the log shows it");
        }
    }

    /// A user that the board shows deleted never comes back, so its connection does not wait for a
    /// read since the lookup.
    #[test]
    fn given_a_looked_up_user_that_the_board_shows_revoked_should_close_at_once() {
        let board = PermissionBoard::default();
        board.show_user(ALICE, "alice", UserAccess::Revoked);
        // Its last read started a second ago.
        board.show_following_for(Duration::from_secs(1));
        let mut principal = alice_from_a_node_behind();

        let next_request = follow_lookup(&board).apply(Some(&mut principal));

        assert_eq!(
            next_request.map_err(|disconnect| disconnect.cause()).err(),
            Some(CloseCause::UserRevoked)
        );
    }

    /// The board can get a new user later than the lookup. One that it still does not hold after a
    /// read since the lookup is deleted.
    #[test]
    fn given_a_looked_up_user_that_the_board_does_not_hold_should_close_after_a_read_since() {
        let board = PermissionBoard::default();
        // Its last read started a second ago.
        board.show_following_for(Duration::from_secs(1));
        let mut principal = alice_from_a_node_behind();
        let mut follow = follow_lookup(&board);

        let before_the_read = follow.apply(Some(&mut principal));
        board.show_following_for(TEST_RUN);
        let after_the_read = follow.apply(Some(&mut principal));

        assert!(before_the_read.is_ok());
        assert!(principal.permissions.manage_topics, "as the lookup read it");
        assert_eq!(
            after_the_read
                .map_err(|disconnect| disconnect.cause())
                .err(),
            Some(CloseCause::UserRevoked)
        );
    }
}
