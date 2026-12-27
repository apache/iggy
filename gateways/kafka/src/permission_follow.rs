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

use crate::auth::AuthenticatedPrincipal;
use crate::bridge::{IggyBridge, PermissionBoard, UserAccess};
use crate::observability::{CloseCause, Disconnect};

/// One connection's place on the bridge's [`PermissionBoard`], which the change log keeps.
pub struct PermissionFollow<'a> {
    board: Option<&'a PermissionBoard>,
    /// The board's revision that the principal's permissions are as new as.
    seen: u64,
    /// Whether the principal is an Iggy user. `ANONYMOUS` names none, so no change applies to it.
    follows: bool,
}

impl<'a> PermissionFollow<'a> {
    pub fn new(bridge: Option<&'a IggyBridge>, follows: bool) -> Self {
        let board: Option<&PermissionBoard> =
            bridge.map(|bridge| bridge.permission_board().as_ref());
        Self {
            board,
            seen: board.map_or(0, PermissionBoard::revision),
            follows,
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
        let Some(principal) = principal.filter(|_| self.follows) else {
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
        match board.changed_since(principal.user, &principal.username, &mut self.seen) {
            Some(UserAccess::Active(grants)) => {
                principal.permissions = grants.permissions;
                principal.topic_reads = grants.topic_reads;
                principal.permissions_known = true;
            }
            Some(UserAccess::Revoked) => {
                return Err(Disconnect::with_detail(
                    CloseCause::UserRevoked,
                    format!("user {}", principal.username),
                ));
            }
            None => {}
        }
        // The read at login failed. No revoke of a user of that name came since, so the newest
        // active one is the user that signed in.
        if principal.user.is_none()
            && !principal.permissions_known
            && let Some((user, grants)) = board.active_user(&principal.username)
        {
            principal.user = Some(user);
            principal.permissions = grants.permissions;
            principal.topic_reads = grants.topic_reads;
            principal.permissions_known = true;
        }
        Ok(revision)
    }

    /// A login set the principal. Changes after `revision`, from before the login, apply to it,
    /// so a change while the login ran does too.
    pub const fn signed_in(&mut self, revision: u64) {
        self.follows = true;
        self.seen = revision;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::advance;

    use super::*;
    use crate::auth::{Grants, UserKey};
    use crate::protocol::acl::PrincipalPermissions;

    const ALICE: UserKey = UserKey {
        user_id: 7,
        created_at: 1_000,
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

    /// The place on `board` of a connection whose principal signed in, as of revision `seen`.
    fn follow(board: &PermissionBoard, seen: u64) -> PermissionFollow<'_> {
        PermissionFollow {
            board: Some(board),
            seen,
            follows: true,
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
}
