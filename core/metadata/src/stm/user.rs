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

use crate::change_log::{AppliedChange, change_actor, user_body};
use crate::permissioner::{GrantsByCreation, Permissioner};
use crate::stm::id_slab::IdSlab;
use crate::stm::result::{
    ApplyReply, ChangePasswordResult, CreatePersonalAccessTokenResult, CreateUserResult,
    DeletePersonalAccessTokenResult, DeleteUserResult, DeletedResource, RevokedToken,
    UpdatePermissionsResult, UpdateUserResult,
};
use crate::stm::snapshot::{
    ArraySteps, FillSnapshot, MetadataCapture, MetadataSnapshot, SnapshotError, Snapshotable,
    encode_array_len, encode_value,
};
use crate::stm::stream::{PatchError, patched_options, public_reply_options};
use crate::stm::walk::{Directed, range_after};
use crate::stm::{ApplyContext, StateHandler};
use crate::{collect_handlers, define_state, impl_fill_restore};
use ahash::AHashMap;
use bytes::Bytes;
use bytes::{BufMut, BytesMut};
#[cfg(any(test, feature = "simulator"))]
use iggy_binary_protocol::WireOptions;
use iggy_binary_protocol::codec::{
    WireDecode, WireEncode, read_str, read_u8, read_u32_le, read_u64_le,
};
use iggy_binary_protocol::primitives::metadata_changes::{
    WireMetadataChange, WirePermissionsUpdatedReason, WireTokenBody, WireTokenDeletedBody,
    WireTokenDeletedReason, WireUserIdentityBody, WireUserKey, WireUserPermissionsBody,
};
#[cfg(any(test, feature = "simulator"))]
use iggy_binary_protocol::primitives::permissions::{WireGlobalPermissions, WirePermissions};
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_binary_protocol::requests::users::{
    CreateUserRequest, DeleteUserRequest, UpdatePermissionsRequest, UpdateUserResolvedRequest,
};
use iggy_binary_protocol::responses::users::get_user::UserDetailsResponse;
use iggy_binary_protocol::responses::users::user_response::UserResponse;
use iggy_binary_protocol::{WireIdentifier, WireName};
use iggy_common::defaults::{DEFAULT_ROOT_USER_ID, MAX_USERNAME_LENGTH, MIN_USERNAME_LENGTH};
use iggy_common::wire_conversions::{permissions_to_wire, resource_options_from_wire};
use iggy_common::{
    GlobalPermissions, IggyError, IggyExpiry, IggyTimestamp, OptionsScope, Permissions,
    PersonalAccessToken, ResourceOptions, StreamPermissions, UserId, UserStatus,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Fixed timestamp for root fixtures in tests and the simulator.
#[cfg(any(test, feature = "simulator"))]
pub const ROOT_USER_CREATED_AT_MICROS: u64 = 1;

/// Access revision of root fixtures in tests and the simulator: the op that
/// creates root in a real cluster.
#[cfg(any(test, feature = "simulator"))]
pub const ROOT_USER_ACCESS_REVISION: u64 = 1;

// ============================================================================
// User Entity
// ============================================================================

#[derive(Debug, Clone)]
pub struct User {
    pub id: UserId,
    pub username: Arc<str>,
    pub password_hash: Arc<str>,
    pub status: UserStatus,
    pub created_at: IggyTimestamp,
    /// Op of account creation, the last password change or the last activation change.
    /// Account proofs must match this revision. A raw personal access token proves
    /// its own creation op and survives a password change.
    pub access_revision: u64,
    pub permissions: Option<Arc<Permissions>>,
    pub options: ResourceOptions,
}

impl Default for User {
    fn default() -> Self {
        Self {
            id: 0,
            username: Arc::from(""),
            password_hash: Arc::from(""),
            status: UserStatus::default(),
            created_at: IggyTimestamp::default(),
            access_revision: 0,
            permissions: None,
            options: ResourceOptions::new(),
        }
    }
}

impl User {
    #[must_use]
    pub const fn new(
        username: Arc<str>,
        password_hash: Arc<str>,
        status: UserStatus,
        created_at: IggyTimestamp,
        permissions: Option<Arc<Permissions>>,
    ) -> Self {
        Self {
            id: 0,
            username,
            password_hash,
            status,
            created_at,
            access_revision: 0,
            permissions,
            options: ResourceOptions::new(),
        }
    }
}

define_state! {
    Users {
        pub(crate) index: AHashMap<Arc<str>, UserId>,
        pub items: IdSlab<User>,
        pub personal_access_tokens: AHashMap<UserId, AHashMap<Arc<str>, PersonalAccessToken>>,
        // SAFETY: deterministic-apply invariant. `AHashMap` iteration order
        // differs across replicas (random seed), so this map MUST only be
        // touched via single-key `.get` / `.insert` / `.remove`. Never
        // iterate. Reach for `BTreeMap` the first time iteration is needed.
        // Maps a token hash to its owner, its name and the op that created it.
        pub personal_access_token_index: AHashMap<Arc<str>, (UserId, Arc<str>, u64)>,
        // Expiry-ordered index of expiring PATs: `(expiry_micros, user_id,
        // name)`. Never-expiring tokens are absent. Unlike the sibling
        // `AHashMap` index above, a `BTreeSet` is safe to iterate (its order
        // is deterministic across replicas), which lets the PAT cleaner find
        // expired tokens in O(log n) per tick instead of scanning every token.
        pub(crate) personal_access_token_expiry_index: BTreeSet<(u64, UserId, Arc<str>)>,
        // `(user_id, name)` of every token, ordered, so current state pages
        // seek by key instead of sorting the per-user maps, to the op that
        // created the token. Rebuilt on restore.
        pub(crate) personal_access_token_name_index: BTreeMap<(UserId, Arc<str>), u64>,
        // The op that created each live token, to its owner and name. A name is
        // reusable, so only this op tells a replacement from the token it replaced.
        pub(crate) personal_access_token_id_index: BTreeMap<u64, (UserId, Arc<str>)>,
        pub(crate) permissioner: Permissioner,
        pub(crate) grants_by_creation: AHashMap<UserId, Arc<GrantsByCreation>>,
        // `(created_at micros, user id)` of every user, so a page in creation
        // order seeks by key. Never persisted, rebuilt on restore.
        pub(crate) created_index: BTreeSet<(u64, usize)>,
    }
}

impl UsersInner {
    /// The users after `after` in creation order, newest first when
    /// `descending`. The key of a user is `(created_at micros, user id)`.
    pub fn users_by_created(
        &self,
        after: Option<(u64, usize)>,
        descending: bool,
    ) -> impl Iterator<Item = ((u64, usize), &User)> {
        Directed::new(
            self.created_index
                .range(range_after(after.as_ref(), descending)),
            descending,
        )
        .filter_map(|&key| {
            let user = self.items.get(key.1)?;
            (user.created_at.as_micros() == key.0).then_some((key, user))
        })
    }
}

collect_handlers! {
    Users {
        CreateUser,
        UpdateUserResolved,
        DeleteUser,
        ChangePassword,
        UpdatePermissions,
        CreatePersonalAccessToken,
        DeletePersonalAccessToken,
    }
    internal { RemoveGrants, IndexReadGrants }
}

impl UsersInner {
    #[must_use]
    pub fn accepts_credential_at(
        &self,
        user_id: u32,
        credential: &CredentialProof,
        now: IggyTimestamp,
    ) -> bool {
        self.credential_deadline_at(user_id, credential, now)
            .is_some()
    }

    /// The source token deadline in microseconds, or the maximum for a proof without a deadline.
    /// A stale, expired or unbound proof has no valid deadline.
    #[must_use]
    pub fn credential_deadline_at(
        &self,
        user_id: u32,
        credential: &CredentialProof,
        now: IggyTimestamp,
    ) -> Option<u64> {
        let user = self.items.get(user_id as usize)?;
        if !credential.is_bound()
            || user.status != UserStatus::Active
            || user.created_at.as_micros() != credential.user_created_at
            || (credential.access_revision != 0
                && credential.access_revision != user.access_revision)
        {
            return None;
        }
        self.token_deadline_at(user_id, credential.token_id, now)
    }

    #[must_use]
    pub fn token_deadline_at(
        &self,
        user_id: u32,
        token_id: u64,
        now: IggyTimestamp,
    ) -> Option<u64> {
        if token_id == 0 {
            return Some(u64::MAX);
        }
        let token = self.token_of(user_id, token_id)?;
        (!token.is_expired(now)).then(|| {
            token
                .expiry_at
                .map_or(u64::MAX, |expiry| expiry.as_micros())
        })
    }

    /// The live token created at op `token_id`, when `user_id` owns it.
    #[must_use]
    pub fn token_of(&self, user_id: u32, token_id: u64) -> Option<&PersonalAccessToken> {
        let (owner, name) = self.personal_access_token_id_index.get(&token_id)?;
        if *owner != user_id {
            return None;
        }
        self.personal_access_tokens.get(owner)?.get(name)
    }

    /// Whether the token `user_id` created at op `token_id` is live and unexpired at `now`.
    #[must_use]
    pub fn holds_live_token(&self, user_id: u32, token_id: u64, now: IggyTimestamp) -> bool {
        self.token_of(user_id, token_id)
            .is_some_and(|token| !token.is_expired(now))
    }

    /// The op that created the live token `name` of `user_id`.
    #[must_use]
    #[cfg(test)]
    pub fn token_id_of(&self, user_id: u32, name: &str) -> Option<u64> {
        self.personal_access_token_name_index
            .get(&(user_id, Arc::from(name)))
            .copied()
    }

    /// Run a grant check in the same snapshot as other user checks.
    ///
    /// # Errors
    /// Propagates the rule's `IggyError` on denial.
    pub fn authorize(
        &self,
        rule: impl FnOnce(&Permissioner) -> Result<(), IggyError>,
    ) -> Result<(), IggyError> {
        rule(&self.permissioner)
    }

    /// Resolve a wire user identifier to its committed slab id, `None` when
    /// the user does not exist.
    #[must_use]
    pub fn resolve_user_id(&self, identifier: &WireIdentifier) -> Option<usize> {
        match identifier {
            WireIdentifier::Numeric(id) => {
                let id = *id as usize;
                if self.items.contains(id) {
                    Some(id)
                } else {
                    None
                }
            }
            WireIdentifier::String(name) => self.index.get(name.as_str()).map(|&id| id as usize),
        }
    }

    /// Committed user record named `username`, `None` when no such user
    /// exists.
    #[must_use]
    pub fn user_by_name(&self, username: &str) -> Option<&User> {
        self.index
            .get(username)
            .and_then(|&id| self.items.get(id as usize))
    }

    /// Id, stored password hash and access revision of the user named by
    /// `identifier`, `None` when the user does not resolve.
    #[must_use]
    pub fn resolve_password_hash(
        &self,
        identifier: &WireIdentifier,
    ) -> Option<(UserId, Arc<str>, u64)> {
        self.resolve_user_id(identifier)
            .and_then(|user_id| self.items.get(user_id))
            .map(|user| {
                (
                    user.id,
                    Arc::clone(&user.password_hash),
                    user.access_revision,
                )
            })
    }

    /// Clone the committed permissions of the user at slab `id`, if any.
    ///
    /// The permissioner is a denormalized index of `User.permissions`; both
    /// apply paths feed it from here, reading the just-stored user so the two
    /// never drift.
    #[must_use]
    fn permissions_of(&self, id: usize) -> Option<Permissions> {
        self.items
            .get(id)
            .and_then(|user| user.permissions.as_deref().cloned())
    }

    /// Collect `(user_id, name)` for every expired personal access token.
    ///
    /// Walks the expiry-ordered `personal_access_token_expiry_index`,
    /// stopping at the first not-yet-expired entry, so a tick with nothing
    /// due costs O(log n), not a full O(users x tokens) scan. The `BTreeSet`
    /// is sorted, so iteration is deterministic across replicas (the sibling
    /// `personal_access_token_index` `AHashMap` is not); the leader-only
    /// caller replicates each delete regardless.
    #[must_use]
    pub fn expired_personal_access_tokens(&self, now: IggyTimestamp) -> Vec<(UserId, Arc<str>)> {
        let now_micros = now.as_micros();
        self.personal_access_token_expiry_index
            .iter()
            .take_while(|(expiry_micros, _, _)| *expiry_micros <= now_micros)
            .map(|(_, user_id, name)| (*user_id, Arc::clone(name)))
            .collect()
    }

    /// Collect `(name, expiry_at)` for every live personal access token of
    /// one user, sorted by name.
    ///
    /// Serves the non-replicated list path (the caller lists its own tokens)
    /// and the deactivation apply, which records one delete per token. The
    /// backing per-user map is an `AHashMap`, whose iteration order is seeded
    /// per process, so the collected list is sorted before it is returned.
    /// Never iterate that map unsorted in an apply handler: apply must stay
    /// deterministic across replicas (see the invariant on
    /// `personal_access_token_index`).
    #[must_use]
    pub fn personal_access_tokens_of(
        &self,
        user_id: UserId,
    ) -> Vec<(Arc<str>, Option<IggyTimestamp>)> {
        let mut tokens: Vec<_> =
            self.personal_access_tokens
                .get(&user_id)
                .map_or_default(|user_tokens| {
                    user_tokens
                        .values()
                        .map(|pat| (Arc::clone(&pat.name), pat.expiry_at))
                        .collect()
                });
        tokens.sort_by(|(left, _), (right, _)| left.cmp(right));
        tokens
    }

    /// Count of live personal access tokens for one user.
    ///
    /// Single-map read for the primary's create cap; the sibling
    /// `personal_access_tokens_of` allocates and sorts, too heavy for a
    /// per-request check.
    #[must_use]
    pub fn pat_count_of(&self, user_id: UserId) -> usize {
        self.personal_access_tokens
            .get(&user_id)
            .map_or(0, |user_tokens| user_tokens.len())
    }

    /// The checks `CreateUserRequest::apply` makes before it mutates state, and
    /// the decoded options when they pass. `apply_scoped_grants` runs them
    /// before it checks the grants, so their refusal wins.
    pub(crate) fn validate_create_user(
        &self,
        request: &CreateUserRequest,
    ) -> Result<ResourceOptions, CreateUserResult> {
        // `WireName` permits 1..=255 bytes, so a raw binary client bypasses the
        // length bound the edges (HTTP DTO, SDK, login) enforce. Re-check in the
        // replicated apply -- the choke point every transport shares -- so state
        // never holds a username no ingress considers valid. Rejected before any
        // mutation, committing as a deterministic no-op.
        if !(MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&request.username.as_str().len()) {
            return Err(CreateUserResult::InvalidUsername);
        }
        if self.index.contains_key(request.username.as_str()) {
            return Err(CreateUserResult::UserAlreadyExists);
        }
        resource_options_from_wire(&request.options, true)
            .map_err(|_| CreateUserResult::InvalidOptionValue)
    }

    /// Slab id of the user whose grants `UpdatePermissionsRequest::apply`
    /// replaces, or the refusal of that apply. `apply_scoped_grants` runs this
    /// before it checks the grants, so the refusal wins.
    pub(crate) fn permissions_target(
        &self,
        identifier: &WireIdentifier,
    ) -> Result<usize, UpdatePermissionsResult> {
        let user_id = self
            .resolve_user_id(identifier)
            .ok_or(UpdatePermissionsResult::UserNotFound)?;
        // Root (slab id 0) permissions are immutable, matching legacy
        // `CannotChangePermissions`. Rejected before any mutation, so the op is a
        // committed no-op: root keeps its full grants and the permissioner index
        // is untouched.
        if user_id == DEFAULT_ROOT_USER_ID as usize {
            return Err(UpdatePermissionsResult::CannotChangePermissions);
        }
        Ok(user_id)
    }

    /// Drop the token map of `user_id` with the index and expiry entries of
    /// every token in it.
    fn remove_personal_access_tokens(&mut self, user_id: UserId) {
        let Some(tokens) = self.personal_access_tokens.remove(&user_id) else {
            return;
        };
        // Removals commute, so the per-replica iteration order of `tokens`
        // cannot make replicas diverge.
        for pat in tokens.values() {
            self.personal_access_token_index.remove(&pat.token);
            if let Some(token_id) = self
                .personal_access_token_name_index
                .remove(&(user_id, Arc::clone(&pat.name)))
            {
                self.personal_access_token_id_index.remove(&token_id);
            }
            if let Some(expiry_at) = pat.expiry_at {
                self.personal_access_token_expiry_index.remove(&(
                    expiry_at.as_micros(),
                    user_id,
                    Arc::clone(&pat.name),
                ));
            }
        }
    }
}

impl Users {
    #[must_use]
    pub fn read<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&UsersInner) -> R,
    {
        self.inner.read(f)
    }

    /// Run a permissioner rule against the committed user permissions and
    /// return its decision. The dispatch-time authorization surface for the
    /// checks the in-apply RBAC gate cannot cover: non-replicated reads and
    /// partition-plane ops, both decided on the connection's own shard rather
    /// than in a replicated apply. The permissioner stays private; callers pass
    /// the rule closure.
    ///
    /// # Errors
    /// Propagates the rule's `IggyError` (always `Unauthorized`) on denial.
    pub fn authorize(
        &self,
        rule: impl FnOnce(&Permissioner) -> Result<(), IggyError>,
    ) -> Result<(), IggyError> {
        self.read(|inner| inner.authorize(rule))
    }

    pub(crate) fn apply_with_read_grants(
        &self,
        command: UsersCommand,
        index: IndexReadGrantsRequest,
        timestamp: IggyTimestamp,
        context: ApplyContext,
    ) -> Result<ApplyReply, IggyError> {
        self.inner
            .try_apply_all([
                command,
                UsersCommand::IndexReadGrants(index, timestamp, context),
            ])
            .map_err(|_| IggyError::InvalidConfiguration)?;
        Ok(self.read(|users| users.last_result.clone().unwrap_or_default()))
    }

    /// Drop every grant on a stream or topic that a committed delete removed.
    /// Applied through the writer as a deterministic side effect of that delete
    /// on each replica (not a separate replicated op), so WAL replay repeats it.
    /// Returns a record per pruned user, ascending by user id.
    pub(crate) fn remove_grants(
        &self,
        deleted: DeletedResource,
        timestamp: IggyTimestamp,
        context: ApplyContext,
        actor_user_id: Option<u32>,
    ) -> Vec<AppliedChange> {
        let cmd = UsersCommand::RemoveGrants(
            RemoveGrantsRequest {
                deleted,
                actor_user_id,
            },
            timestamp,
            context,
        );
        if let Err(error) = self.inner.try_apply(cmd) {
            tracing::error!(?deleted, %error, "remove_grants dispatched to reader-only Users STM");
            return Vec::new();
        }
        self.last_changes()
    }

    /// Insert a root fixture into an empty user set for tests and the simulator.
    ///
    /// # Panics
    ///
    /// Panics if `username` is not a valid wire-format username or its length is
    /// outside `MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH`.
    #[cfg(any(test, feature = "simulator"))]
    pub fn ensure_root_user(&self, username: &str, password_hash: &str) {
        if self.read(|users| !users.items.is_empty()) {
            return;
        }

        let length = username.len();
        assert!(
            (MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&length),
            "root fixture username length {length} outside {MIN_USERNAME_LENGTH}..={MAX_USERNAME_LENGTH}"
        );

        // Fixture setup runs before simulated traffic, so the read/apply split
        // cannot race another user creation.
        let username = WireName::new(username).expect("root username must be valid");
        // Fixtures bypass replication and need a fixed non-zero timestamp
        // so snapshots remain deterministic across simulated replicas.
        self.inner
            .try_apply(UsersCommand::CreateUser(
                CreateUserRequest {
                    username,
                    password: password_hash.to_string(),
                    status: UserStatus::Active.as_code(),
                    permissions: Some(WirePermissions {
                        global: WireGlobalPermissions {
                            manage_servers: true,
                            read_servers: true,
                            manage_users: true,
                            read_users: true,
                            manage_streams: true,
                            read_streams: true,
                            manage_topics: true,
                            read_topics: true,
                            poll_messages: true,
                            send_messages: true,
                        },
                        streams: Vec::new(),
                    }),
                    options: WireOptions::empty(),
                },
                IggyTimestamp::from(ROOT_USER_CREATED_AT_MICROS),
                ApplyContext {
                    metadata_op: ROOT_USER_ACCESS_REVISION,
                    ..ApplyContext::default()
                },
            ))
            .expect("root user bootstrap must run on the metadata writer");
    }
}

/// Replicated create-PAT command enriched with the authenticated user id
/// and a primary-minted `token_hash`.
///
/// `token_hash` is the hash of the raw token, generated once by the primary
/// in `maybe_rewrite_pat_request` and shipped in the prepare body. Apply
/// stores it directly via `PersonalAccessToken::raw`; calling
/// `PersonalAccessToken::new` inside apply would `ring::rand` per-replica
/// and produce divergent state (different hash → divergent
/// `personal_access_token_index`).
///
/// Fixed-width 64-byte hex hash on the wire (SHA-256 of the raw token).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePersonalAccessTokenRequest {
    pub user_id: UserId,
    pub name: WireName,
    pub expiry: u64,
    pub token_hash: [u8; PAT_TOKEN_HASH_BYTES],
}

pub const PAT_TOKEN_HASH_BYTES: usize = 64;

impl WireEncode for CreatePersonalAccessTokenRequest {
    fn encoded_size(&self) -> usize {
        4 + self.name.encoded_size() + 8 + PAT_TOKEN_HASH_BYTES
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.user_id);
        self.name.encode(buf);
        buf.put_u64_le(self.expiry);
        buf.put_slice(&self.token_hash);
    }
}

impl WireDecode for CreatePersonalAccessTokenRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let user_id = read_u32_le(buf, 0)?;
        let (name, mut pos) = WireName::decode(&buf[4..])?;
        pos += 4;
        let expiry = read_u64_le(buf, pos)?;
        pos += 8;
        if buf.len() < pos + PAT_TOKEN_HASH_BYTES {
            return Err(iggy_binary_protocol::WireError::UnexpectedEof {
                offset: pos,
                need: PAT_TOKEN_HASH_BYTES,
                have: buf.len() - pos,
            });
        }
        let mut token_hash = [0u8; PAT_TOKEN_HASH_BYTES];
        token_hash.copy_from_slice(&buf[pos..pos + PAT_TOKEN_HASH_BYTES]);
        pos += PAT_TOKEN_HASH_BYTES;
        Ok((
            Self {
                user_id,
                name,
                expiry,
                token_hash,
            },
            pos,
        ))
    }
}

/// Replicated delete-PAT command enriched with the authenticated user id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletePersonalAccessTokenRequest {
    pub user_id: UserId,
    pub name: WireName,
    /// `true` for a cleaner-originated delete: apply removes the token only if
    /// the stored token is still expired as of the prepare timestamp, so a
    /// token deleted and recreated under the same name with a fresh expiry
    /// between the cleaner's snapshot read and this commit survives. `false`
    /// for an unconditional client delete by name.
    pub only_if_expired: bool,
}

impl WireEncode for DeletePersonalAccessTokenRequest {
    fn encoded_size(&self) -> usize {
        4 + self.name.encoded_size() + 1
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.user_id);
        self.name.encode(buf);
        buf.put_u8(u8::from(self.only_if_expired));
    }
}

impl WireDecode for DeletePersonalAccessTokenRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let user_id = read_u32_le(buf, 0)?;
        let (name, consumed) = WireName::decode(&buf[4..])?;
        let pos = 4 + consumed;
        let Some(&flag) = buf.get(pos) else {
            return Err(iggy_binary_protocol::WireError::UnexpectedEof {
                offset: pos,
                need: 1,
                have: 0,
            });
        };
        Ok((
            Self {
                user_id,
                name,
                only_if_expired: flag != 0,
            },
            pos + 1,
        ))
    }
}

/// Replicated password change, as the primary resolved it from the client
/// request.
///
/// The primary verifies the current password against the stored hash and
/// reads the target's access revision in the same read, pins the target to the
/// id it verified, and hashes the new password. An empty `password_hash` is its
/// refusal. Apply refuses a change whose revision moved since the verify, so a
/// concurrent change verified against the replaced password has no effect.
///
/// Wire format:
/// `[user_id:WireIdentifier][access_revision:u64][keep_session:u8][password_hash_len:u8][password_hash:N]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangePasswordRequest {
    pub user_id: WireIdentifier,
    pub access_revision: u64,
    pub keep_session: bool,
    pub password_hash: String,
}

impl WireEncode for ChangePasswordRequest {
    fn encoded_size(&self) -> usize {
        self.user_id.encoded_size() + 8 + 2 + self.password_hash.len()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.user_id.encode(buf);
        buf.put_u64_le(self.access_revision);
        buf.put_u8(u8::from(self.keep_session));
        debug_assert!(
            u8::try_from(self.password_hash.len()).is_ok(),
            "password hash exceeds u8 length prefix"
        );
        #[allow(clippy::cast_possible_truncation)]
        buf.put_u8(self.password_hash.len() as u8);
        buf.put_slice(self.password_hash.as_bytes());
    }
}

impl WireDecode for ChangePasswordRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), iggy_binary_protocol::WireError> {
        let (user_id, mut pos) = WireIdentifier::decode(buf)?;
        let access_revision = read_u64_le(buf, pos)?;
        pos += 8;
        let keep_session = match read_u8(buf, pos)? {
            0 => false,
            1 => true,
            _ => {
                return Err(iggy_binary_protocol::WireError::Validation(
                    "invalid keep_session flag".into(),
                ));
            }
        };
        pos += 1;
        let hash_len = read_u8(buf, pos)? as usize;
        pos += 1;
        let password_hash = read_str(buf, pos, hash_len)?;
        pos += hash_len;
        Ok((
            Self {
                user_id,
                access_revision,
                keep_session,
                password_hash,
            },
            pos,
        ))
    }
}

impl StateHandler for CreateUserRequest {
    type State = UsersInner;
    #[allow(clippy::cast_possible_truncation)]
    fn apply(&self, state: &mut UsersInner, timestamp: IggyTimestamp) -> ApplyReply {
        let options = match state.validate_create_user(self) {
            Ok(options) => options,
            Err(result) => return ApplyReply::err(result),
        };
        // The reply is cached for retries, so it is projected before caching.
        let reply_options = public_reply_options(OptionsScope::User, &options);

        let username_arc: Arc<str> = Arc::from(self.username.as_str());
        let status = UserStatus::from_code(self.status).unwrap_or_default();
        let permissions = self
            .permissions
            .as_ref()
            .map(|p| Arc::new(Permissions::from(p.clone())));

        let user = User {
            id: 0,
            username: username_arc.clone(),
            password_hash: Arc::from(self.password.as_str()),
            status,
            created_at: timestamp,
            access_revision: state.apply_context.metadata_op,
            permissions,
            options,
        };

        let id = state.items.insert(user);
        if let Some(user) = state.items.get_mut(id) {
            user.id = id as UserId;
        }
        state.created_index.insert((timestamp.as_micros(), id));

        state.index.insert(username_arc, id as UserId);
        // A reused ID must not inherit token-index entries from its previous holder.
        state.remove_personal_access_tokens(id as UserId);
        state
            .personal_access_tokens
            .insert(id as UserId, AHashMap::default());

        let user_permissions = state.permissions_of(id);
        state
            .permissioner
            .init_permissions_for_user(id as UserId, user_permissions);
        let changes = state
            .items
            .get(id)
            .and_then(user_body)
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::UserCreated(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();

        // Reply body: the SDK `create_user` decodes a `UserDetailsResponse`.
        // Serialization local to this state machine.
        let reply = ApplyReply::ok(
            UserDetailsResponse {
                user: UserResponse {
                    id: id as u32,
                    created_at: timestamp.as_micros(),
                    status: self.status,
                    username: self.username.clone(),
                    options: reply_options.0,
                    derived_options: reply_options.1,
                },
                permissions: self.permissions.clone(),
            }
            .to_bytes(),
        );
        ApplyReply { changes, ..reply }
    }
}

impl StateHandler for UpdateUserResolvedRequest {
    type State = UsersInner;
    #[allow(clippy::cast_possible_truncation)]
    fn apply(&self, state: &mut UsersInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(user_id) = state.resolve_user_id(&self.user_id) else {
            return ApplyReply::err(UpdateUserResult::UserNotFound);
        };
        let Some(user) = state.items.get(user_id) else {
            return ApplyReply::err(UpdateUserResult::UserNotFound);
        };

        if user_id as u32 == DEFAULT_ROOT_USER_ID
            && (self.username.is_some() || self.status.is_some())
            && (state.apply_context.user_id != DEFAULT_ROOT_USER_ID
                || self.status == Some(UserStatus::Inactive.as_code()))
        {
            return ApplyReply::err(UpdateUserResult::CannotModifyRootUser);
        }

        // Every check runs before any mutation, so a refused patch leaves the
        // user exactly as it was: no half-applied rename or status change.
        let new_username: Option<Arc<str>> =
            self.username.as_ref().map(|name| Arc::from(name.as_str()));
        if let Some(new_username) = &new_username {
            // Same bound as CreateUser apply: a rename must not smuggle in a
            // username the edges reject.
            if !(MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&new_username.len()) {
                return ApplyReply::err(UpdateUserResult::InvalidUsername);
            }
            if let Some(&existing_id) = state.index.get(new_username)
                && existing_id != user_id as UserId
            {
                return ApplyReply::err(UpdateUserResult::UsernameAlreadyExists);
            }
        }
        let Ok(new_status) = self.status.map(UserStatus::from_code).transpose() else {
            return ApplyReply::err(UpdateUserResult::InvalidUserStatus);
        };
        let options =
            match patched_options(&user.options, &self.explicit_options, &self.derived_options) {
                Ok(options) => options,
                Err(PatchError::InvalidValue) => {
                    return ApplyReply::err(UpdateUserResult::InvalidOptionValue);
                }
                Err(PatchError::TooLarge) => {
                    return ApplyReply::err(UpdateUserResult::OptionsBlockTooLarge);
                }
            };
        let before = user_body(user);
        let was_active = user.status == UserStatus::Active;

        let Some(user) = state.items.get_mut(user_id) else {
            return ApplyReply::err(UpdateUserResult::UserNotFound);
        };
        if let Some(new_username) = new_username {
            state.index.remove(&user.username);
            user.username = new_username.clone();
            state.index.insert(new_username, user_id as UserId);
        }
        if let Some(new_status) = new_status {
            user.status = new_status;
        }
        user.options = options;
        let is_active = user.status == UserStatus::Active;
        let revoked = was_active && !is_active;
        // A reactivation moves it too, so a lagging node can tell a token issued after it from a revoked one.
        if was_active != is_active {
            user.access_revision = state.apply_context.metadata_op;
        }
        // An equal patch commits as ok but changes nothing public.
        let revoked_user = revoked.then(|| WireUserKey::from(&*user));
        let mut changes: Vec<_> = user_body(user)
            .filter(|after| before.as_ref() != Some(after))
            .map(|body| {
                AppliedChange::new(
                    &WireMetadataChange::UserUpdated(body),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();
        if let Some(key) = revoked_user {
            let actor = change_actor(&state.apply_context);
            changes.extend(
                state
                    .personal_access_tokens_of(key.user_id)
                    .into_iter()
                    .filter_map(|(name, _)| {
                        Some(AppliedChange::new(
                            &WireMetadataChange::PersonalAccessTokenDeleted(WireTokenDeletedBody {
                                user: key,
                                name: WireName::new(name.as_ref()).ok()?,
                                reason: WireTokenDeletedReason::Deleted,
                            }),
                            actor,
                        ))
                    }),
            );
            state.remove_personal_access_tokens(key.user_id);
        }
        ApplyReply {
            revoked_user,
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for DeleteUserRequest {
    type State = UsersInner;
    #[allow(clippy::cast_possible_truncation)]
    fn apply(&self, state: &mut UsersInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(user_id) = state.resolve_user_id(&self.user_id) else {
            return ApplyReply::err(DeleteUserResult::UserNotFound);
        };

        // Root (slab id 0) is undeletable, matching legacy `CannotDeleteUser`.
        // The rejection is deterministic, so every replica keeps slab id 0 as
        // the root user and the in-apply RBAC gate's `user_id == 0` root
        // short-circuit can never be inherited by a recreated user (the slab
        // reuses freed keys, so a deleted root's slot would be reclaimed).
        if user_id == DEFAULT_ROOT_USER_ID as usize {
            return ApplyReply::err(DeleteUserResult::CannotDeleteUser);
        }

        let mut changes = Vec::new();
        let mut revoked_user = None;
        if let Some(user) = state.items.get(user_id) {
            revoked_user = Some(WireUserKey::from(user));
            let username = user.username.clone();
            changes.extend(WireName::new(username.as_ref()).ok().map(|wire_name| {
                AppliedChange::new(
                    &WireMetadataChange::UserDeleted(WireUserIdentityBody {
                        key: WireUserKey::from(user),
                        username: wire_name,
                    }),
                    change_actor(&state.apply_context),
                )
            }));
            let removed = state.items.remove(user_id);
            state
                .created_index
                .remove(&(removed.created_at.as_micros(), user_id));
            state.index.remove(&username);
            state.grants_by_creation.remove(&(user_id as UserId));
            state.remove_personal_access_tokens(user_id as UserId);
            state
                .permissioner
                .delete_permissions_for_user(user_id as UserId);
        }
        ApplyReply {
            revoked_user,
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for ChangePasswordRequest {
    type State = UsersInner;
    fn apply(&self, state: &mut UsersInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let Some(user_id) = state.resolve_user_id(&self.user_id) else {
            return ApplyReply::err(ChangePasswordResult::UserNotFound);
        };

        // An empty `password_hash` is the primary's signal that the caller's
        // current password did not match or that the target did not resolve
        // there (see the server `verify_and_rewrite_change_password`). The
        // accept path always replicates a non-empty Argon2 hash, so this is
        // unambiguous. Rejecting here (rather than denying pre-consensus)
        // commits the op as a no-op, recording the request id in the
        // ClientTable so a retry of it dedups.
        if self.password_hash.is_empty() {
            return ApplyReply::err(ChangePasswordResult::InvalidCredentials);
        }

        let metadata_op = state.apply_context.metadata_op;
        let actor = change_actor(&state.apply_context);
        let Some(user) = state.items.get_mut(user_id) else {
            return ApplyReply::err(ChangePasswordResult::UserNotFound);
        };
        if user.access_revision != self.access_revision {
            return ApplyReply::err(ChangePasswordResult::InvalidCredentials);
        }
        user.password_hash = Arc::from(self.password_hash.as_str());
        user.access_revision = metadata_op;
        let changes = WireName::new(user.username.as_ref())
            .ok()
            .map(|username| {
                AppliedChange::new(
                    &WireMetadataChange::UserPasswordChanged(WireUserIdentityBody {
                        key: WireUserKey::from(&*user),
                        username,
                    }),
                    actor,
                )
            })
            .into_iter()
            .collect();
        ApplyReply {
            revoked_user: Some(WireUserKey::from(&*user)),
            kept_session_client: self.keep_session.then_some(state.apply_context.client_id),
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for UpdatePermissionsRequest {
    type State = UsersInner;
    #[allow(clippy::cast_possible_truncation)]
    fn apply(&self, state: &mut UsersInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let user_id = match state.permissions_target(&self.user_id) {
            Ok(user_id) => user_id,
            Err(result) => return ApplyReply::err(result),
        };

        state.grants_by_creation.remove(&(user_id as UserId));
        let mut changes = Vec::new();
        if let Some(user) = state.items.get_mut(user_id) {
            let before = user.permissions.as_deref().map(permissions_to_wire);
            user.permissions = self
                .permissions
                .as_ref()
                .map(|p| Arc::new(Permissions::from(p.clone())));
            // An equal replacement changes nothing public.
            let after = user.permissions.as_deref().map(permissions_to_wire);
            if after != before
                && let Ok(username) = WireName::new(user.username.as_ref())
            {
                changes.push(AppliedChange::new(
                    &WireMetadataChange::UserPermissionsUpdated(WireUserPermissionsBody {
                        key: WireUserKey::from(&*user),
                        username,
                        permissions: after,
                        reason: WirePermissionsUpdatedReason::Updated,
                    }),
                    change_actor(&state.apply_context),
                ));
            }
        }
        let user_permissions = state.permissions_of(user_id);
        state
            .permissioner
            .update_permissions_for_user(user_id as UserId, user_permissions);
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

#[derive(Debug, Clone)]
pub struct IndexReadGrantsRequest {
    pub(crate) user_id: WireIdentifier,
    pub(crate) index: Arc<GrantsByCreation>,
}

impl StateHandler for IndexReadGrantsRequest {
    type State = UsersInner;

    fn apply(&self, state: &mut UsersInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let reply = state
            .last_result
            .take()
            .expect("index follows the permission change in one publication");
        if reply.code == 0
            && let Some(id) = state.resolve_user_id(&self.user_id)
        {
            state
                .grants_by_creation
                .insert(state.items[id].id, Arc::clone(&self.index));
        }
        reply
    }
}

/// Server-originated request that drops every grant on a deleted resource.
///
/// Never decoded from the wire: `gated_apply` applies it right after the
/// delete, so every replica and WAL replay remove the same grants.
#[derive(Debug, Clone)]
pub struct RemoveGrantsRequest {
    pub deleted: DeletedResource,
    /// The actor of the delete, which the pruning records repeat.
    pub actor_user_id: Option<u32>,
}

impl StateHandler for RemoveGrantsRequest {
    type State = UsersInner;
    fn apply(&self, state: &mut UsersInner, _timestamp: IggyTimestamp) -> ApplyReply {
        let mut changes = Vec::new();
        for (_, user) in &mut state.items {
            let Some(pruned) = user
                .permissions
                .as_deref()
                .and_then(|permissions| without_grant(permissions, self.deleted))
            else {
                continue;
            };
            let permissioner = &mut state.permissioner;
            match self.deleted {
                DeletedResource::Stream(stream_id) => {
                    let key = (user.id, stream_id);
                    permissioner.users_streams_permissions.remove(&key);
                    permissioner
                        .users_that_can_poll_messages_from_specific_streams
                        .remove(&key);
                    permissioner
                        .users_that_can_send_messages_to_specific_streams
                        .remove(&key);
                }
                DeletedResource::Topic {
                    stream_id,
                    topic_id,
                } => {
                    if let Some(stream) = permissioner
                        .users_streams_permissions
                        .get_mut(&(user.id, stream_id))
                        && let Some(topics) = &mut stream.topics
                    {
                        topics.remove(&topic_id);
                        if topics.is_empty() {
                            stream.topics = None;
                        }
                    }
                }
            }
            if let Some(index) = state.grants_by_creation.get_mut(&user.id) {
                Arc::make_mut(index).remove(self.deleted);
            }
            user.permissions = Some(Arc::new(pruned));
            if let Ok(username) = WireName::new(user.username.as_ref()) {
                changes.push(AppliedChange::new(
                    &WireMetadataChange::UserPermissionsUpdated(WireUserPermissionsBody {
                        key: WireUserKey::from(&*user),
                        username,
                        permissions: user.permissions.as_deref().map(permissions_to_wire),
                        reason: WirePermissionsUpdatedReason::ResourceDeleted,
                    }),
                    self.actor_user_id,
                ));
            }
        }
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

/// `permissions` without its grant on `deleted`, `None` when it holds none. An
/// emptied map becomes `None`, the shape a wire decode of an empty list gives.
fn without_grant(permissions: &Permissions, deleted: DeletedResource) -> Option<Permissions> {
    let (DeletedResource::Stream(stream_id) | DeletedResource::Topic { stream_id, .. }) = deleted;
    let stream = permissions.streams.as_ref()?.get(&stream_id)?;
    // Most users hold no grant on the deleted resource: check before cloning.
    if let DeletedResource::Topic { topic_id, .. } = deleted
        && !stream.topics.as_ref()?.contains_key(&topic_id)
    {
        return None;
    }
    let mut pruned = permissions.clone();
    let streams = pruned.streams.as_mut()?;
    match deleted {
        DeletedResource::Stream(_) => {
            streams.remove(&stream_id);
        }
        DeletedResource::Topic { topic_id, .. } => {
            let stream = streams.get_mut(&stream_id)?;
            let topics = stream.topics.as_mut()?;
            topics.remove(&topic_id)?;
            if topics.is_empty() {
                stream.topics = None;
            }
        }
    }
    if streams.is_empty() {
        pruned.streams = None;
    }
    Some(pruned)
}

/// The permissioner is a denormalized index of `User.permissions`, so it is
/// built from the users alone and cannot drift from them. Slab iteration is
/// ascending by key, so the build is deterministic.
#[allow(clippy::cast_possible_truncation)]
fn permissioner_of(items: &IdSlab<User>) -> Permissioner {
    let mut permissioner = Permissioner::new();
    for (user_id, user) in items {
        permissioner
            .init_permissions_for_user(user_id as UserId, user.permissions.as_deref().cloned());
    }
    permissioner
}

/// The success reply here is deliberately empty: the raw token the caller needs
/// is the one thing this apply must never see.
///
/// The primary mints the raw token and its hash at ingress (server
/// `pat::rewrite_pat_request_for_user`) and replicates only the hash. Minting
/// inside this apply would call `ring::rand` on every replica and diverge the
/// token index, and replicating the raw token would persist a live credential in
/// every WAL and snapshot. So the raw token leaves the primary by a side channel
/// (`maybe_rewrite_pat_request` returns it alongside the rewritten request) and
/// the home shard splices it into this op's reply as a typed
/// `RawPersonalAccessTokenResponse` (server `reply_frame::build_raw_pat_reply`).
///
/// One consequence rides on that: the secret exists only on the wire of the
/// original reply, so a replayed request with a re-minted hash cannot be served
/// from the client-table cache. `impls::metadata::unreplayable_secret_refusal`
/// refuses it instead.
impl StateHandler for CreatePersonalAccessTokenRequest {
    type State = UsersInner;
    fn apply(&self, state: &mut UsersInner, timestamp: IggyTimestamp) -> ApplyReply {
        let expiry = IggyExpiry::from(self.expiry);
        let user_tokens = state
            .personal_access_tokens
            .entry(self.user_id)
            .or_default();
        if user_tokens.contains_key(self.name.as_str()) {
            return ApplyReply::err(CreatePersonalAccessTokenResult::AlreadyExists);
        }

        let Ok(expiry_at) = PersonalAccessToken::calculate_expiry_at(timestamp, expiry) else {
            return ApplyReply::err(CreatePersonalAccessTokenResult::InvalidExpiry);
        };
        if let Some(expiry_at) = expiry_at
            && expiry_at.as_micros() <= timestamp.as_micros()
        {
            return ApplyReply::err(CreatePersonalAccessTokenResult::InvalidExpiry);
        }

        // Replicas store the primary's hash directly via `raw`. Calling
        // `PersonalAccessToken::new` here would re-roll `ring::rand` per
        // replica and diverge `personal_access_token_index` -- a
        // deterministic-apply violation.
        let token_hash_str = std::str::from_utf8(&self.token_hash)
            .expect("token_hash is hex-ASCII generated by the primary");
        let pat =
            PersonalAccessToken::raw(self.user_id, self.name.as_ref(), token_hash_str, expiry_at);
        // `raw` already minted one `Arc<str>` for the name; share that single
        // allocation across the map key and both indices rather than
        // re-allocating the name per consumer.
        let name: Arc<str> = Arc::clone(&pat.name);
        let token_hash = Arc::clone(&pat.token);
        user_tokens.insert(Arc::clone(&name), pat);
        if let Some(expiry_at) = expiry_at {
            state.personal_access_token_expiry_index.insert((
                expiry_at.as_micros(),
                self.user_id,
                Arc::clone(&name),
            ));
        }
        let token_id = state.apply_context.metadata_op;
        state
            .personal_access_token_name_index
            .insert((self.user_id, Arc::clone(&name)), token_id);
        state
            .personal_access_token_id_index
            .insert(token_id, (self.user_id, Arc::clone(&name)));
        state
            .personal_access_token_index
            .insert(token_hash, (self.user_id, name, token_id));
        let changes = state
            .items
            .get(self.user_id as usize)
            .map(|user| {
                AppliedChange::new(
                    &WireMetadataChange::PersonalAccessTokenCreated(WireTokenBody {
                        user: WireUserKey::from(user),
                        name: self.name.clone(),
                        expiry: expiry_at.map_or(0, |expiry_at| expiry_at.as_micros()),
                    }),
                    change_actor(&state.apply_context),
                )
            })
            .into_iter()
            .collect();
        ApplyReply {
            changes,
            ..ApplyReply::ok(Bytes::new())
        }
    }
}

impl StateHandler for DeletePersonalAccessTokenRequest {
    type State = UsersInner;
    fn apply(&self, state: &mut UsersInner, timestamp: IggyTimestamp) -> ApplyReply {
        let Some(user_tokens) = state.personal_access_tokens.get_mut(&self.user_id) else {
            return ApplyReply::err(DeletePersonalAccessTokenResult::NotFound);
        };
        let name_arc: Arc<str> = Arc::from(self.name.as_str());
        if self.only_if_expired {
            // Cleaner-originated. Re-check the *currently stored* token
            // against this prepare's replicated timestamp and skip unless
            // it is still expired. A token deleted and recreated under the
            // same name with a fresh expiry between the cleaner's snapshot
            // and this commit is ordered before this delete, so apply sees
            // the new expiry and preserves it. A never-expiring recreate
            // (`expiry_at == None`) is likewise preserved. A gated delete of
            // an already-gone token is a deterministic no-op success, not a
            // rejection, so the cleaner stays idempotent under replay.
            let still_expired = user_tokens
                .get(&name_arc)
                .and_then(|pat| pat.expiry_at)
                .is_some_and(|expiry_at| expiry_at.as_micros() <= timestamp.as_micros());
            if !still_expired {
                return ApplyReply::ok(Bytes::new());
            }
        }
        match user_tokens.remove(&name_arc) {
            Some(pat) => {
                state.personal_access_token_index.remove(&pat.token);
                let token_id = state
                    .personal_access_token_name_index
                    .remove(&(self.user_id, Arc::clone(&name_arc)));
                if let Some(token_id) = token_id {
                    state.personal_access_token_id_index.remove(&token_id);
                }
                if let Some(expiry_at) = pat.expiry_at {
                    state.personal_access_token_expiry_index.remove(&(
                        expiry_at.as_micros(),
                        self.user_id,
                        name_arc,
                    ));
                }
                let reason = if self.only_if_expired {
                    WireTokenDeletedReason::Expired
                } else {
                    WireTokenDeletedReason::Deleted
                };
                let user = state
                    .items
                    .get(self.user_id as usize)
                    .map(WireUserKey::from);
                let changes = user
                    .map(|user| {
                        AppliedChange::new(
                            &WireMetadataChange::PersonalAccessTokenDeleted(WireTokenDeletedBody {
                                user,
                                name: self.name.clone(),
                                reason,
                            }),
                            change_actor(&state.apply_context),
                        )
                    })
                    .into_iter()
                    .collect();
                ApplyReply {
                    revoked_token: user
                        .zip(token_id)
                        .map(|(user, token_id)| RevokedToken { user, token_id }),
                    changes,
                    ..ApplyReply::ok(Bytes::new())
                }
            }
            None => ApplyReply::err(DeletePersonalAccessTokenResult::NotFound),
        }
    }
}

/// User snapshot representation for serialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserSnapshot {
    pub id: UserId,
    pub username: String,
    pub password_hash: String,
    pub status: UserStatus,
    pub created_at: IggyTimestamp,
    pub access_revision: u64,
    pub permissions: Option<Permissions>,
    #[serde(default)]
    pub options: ResourceOptions,
}

/// Personal access token snapshot representation for serialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersonalAccessTokenSnapshot {
    pub user_id: UserId,
    pub name: String,
    pub token: String,
    pub expiry_at: Option<IggyTimestamp>,
    /// The op that created the token.
    pub id: u64,
}

/// Permissioner snapshot representation for serialization.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PermissionerSnapshot {
    pub users_permissions: Vec<(UserId, GlobalPermissions)>,
    pub users_streams_permissions: Vec<((UserId, usize), StreamPermissions)>,
    pub users_that_can_poll_messages_from_all_streams: Vec<UserId>,
    pub users_that_can_send_messages_to_all_streams: Vec<UserId>,
    pub users_that_can_poll_messages_from_specific_streams: Vec<(UserId, usize)>,
    pub users_that_can_send_messages_to_specific_streams: Vec<(UserId, usize)>,
}

/// Snapshot representation for the Users state machine.
///
/// Serialized-form invariant (see [`crate::stm::snapshot::MetadataSnapshot`]):
/// `items`, `personal_access_tokens`, and the permissioner's maps stay ordered
/// (`Vec` / `BTreeMap`) even though the runtime holds them in `AHashMap`s. Swapping
/// any to an unordered map breaks the checkpoint checksum cross-check.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsersSnapshot {
    pub items: Vec<(usize, UserSnapshot)>,
    pub personal_access_tokens: Vec<(UserId, Vec<(String, PersonalAccessTokenSnapshot)>)>,
    pub permissioner: PermissionerSnapshot,
    #[serde(skip)]
    pub(crate) grants_by_creation: AHashMap<UserId, Arc<GrantsByCreation>>,
}

impl UsersSnapshot {
    pub(crate) fn index_read_grants(mut self, snapshot: &MetadataSnapshot) -> Self {
        let Some(streams) = &snapshot.streams else {
            return self;
        };
        if !self.items.iter().any(|(_, user)| {
            user.permissions
                .as_ref()
                .is_some_and(|permissions| permissions.streams.is_some())
        }) {
            return self;
        }
        let mut stream_times = AHashMap::new();
        let mut topic_times = AHashMap::new();
        for (id, stream) in &streams.items {
            stream_times.insert(*id, stream.created_at.as_micros());
            for (topic_id, topic) in &stream.topics {
                topic_times.insert((*id, *topic_id), topic.created_at.as_micros());
            }
        }
        for (_, user) in &self.items {
            if let Some(permissions) = &user.permissions
                && permissions.streams.is_some()
            {
                let ordered = GrantsByCreation::from_grants(
                    permissions,
                    |id| stream_times.get(&id).copied(),
                    |id, topic| topic_times.get(&(id, topic)).copied(),
                );
                self.grants_by_creation.insert(user.id, Arc::new(ordered));
            }
        }
        self
    }

    pub(crate) fn validate_credential_ids(
        &self,
        sequence_number: u64,
    ) -> Result<(), SnapshotError> {
        let committed = 1..=sequence_number;
        if self
            .items
            .iter()
            .any(|(_, user)| !committed.contains(&user.access_revision))
        {
            return Err(SnapshotError::InvalidState(
                "user access revision outside the checkpoint history",
            ));
        }
        let mut token_ids = BTreeSet::new();
        let mut owners = BTreeSet::new();
        for (owner, tokens) in &self.personal_access_tokens {
            if !owners.insert(owner) {
                return Err(SnapshotError::InvalidState(
                    "duplicate personal access token owner",
                ));
            }
            let mut names = BTreeSet::new();
            for (name, token) in tokens {
                if token.user_id != *owner
                    || &token.name != name
                    || !names.insert(name)
                    || !committed.contains(&token.id)
                    || !token_ids.insert(token.id)
                {
                    return Err(SnapshotError::InvalidState(
                        "invalid personal access token identity",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// The length of the msgpack array a [`UsersSnapshot`] encodes as.
const USERS_SNAPSHOT_FIELDS: usize = 3;

/// Writes what the derived `Serialize` of [`UsersSnapshot`] writes, one step
/// at a time: one user or the tokens of one user per step. The permissioner
/// is one step, because `to_snapshot` leaves its lists empty.
#[derive(Debug)]
pub(crate) struct UsersEncoder {
    head_written: bool,
    items: ArraySteps<(usize, UserSnapshot)>,
    personal_access_tokens: ArraySteps<(UserId, Vec<(String, PersonalAccessTokenSnapshot)>)>,
    permissioner: PermissionerSnapshot,
}

impl From<UsersSnapshot> for UsersEncoder {
    fn from(snapshot: UsersSnapshot) -> Self {
        Self {
            head_written: false,
            items: snapshot.items.into(),
            personal_access_tokens: snapshot.personal_access_tokens.into(),
            permissioner: snapshot.permissioner,
        }
    }
}

impl UsersEncoder {
    /// Append the next step to `out` and return whether steps remain.
    pub(crate) fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        if !self.head_written {
            encode_array_len(out, USERS_SNAPSHOT_FIELDS)?;
            self.head_written = true;
        }
        // The list of users that ended lets the tokens start in the same step.
        if self.items.encode_next(out)? || self.personal_access_tokens.encode_next(out)? {
            return Ok(true);
        }
        encode_value(out, &self.permissioner)?;
        Ok(false)
    }
}

impl Snapshotable for Users {
    type Snapshot = UsersSnapshot;

    fn to_snapshot(&self) -> Self::Snapshot {
        self.inner.read(|inner| {
            let items: Vec<(usize, UserSnapshot)> = inner
                .items
                .iter()
                .map(|(user_id, user)| {
                    (
                        user_id,
                        UserSnapshot {
                            id: user.id,
                            username: user.username.to_string(),
                            password_hash: user.password_hash.to_string(),
                            status: user.status,
                            created_at: user.created_at,
                            access_revision: user.access_revision,
                            permissions: user.permissions.as_ref().map(|p| (**p).clone()),
                            options: user.options.clone(),
                        },
                    )
                })
                .collect();

            let mut personal_access_tokens: Vec<(
                UserId,
                Vec<(String, PersonalAccessTokenSnapshot)>,
            )> = inner
                .personal_access_tokens
                .iter()
                .map(|(&user_id, tokens)| {
                    let mut token_list: Vec<(String, PersonalAccessTokenSnapshot)> = tokens
                        .iter()
                        .map(|(name, pat)| {
                            (
                                name.to_string(),
                                PersonalAccessTokenSnapshot {
                                    user_id: pat.user_id,
                                    name: pat.name.to_string(),
                                    token: pat.token.to_string(),
                                    expiry_at: pat.expiry_at,
                                    // A token without an id writes 0, which the checkpoint validation refuses.
                                    id: inner
                                        .personal_access_token_name_index
                                        .get(&(user_id, Arc::clone(name)))
                                        .copied()
                                        .unwrap_or(0),
                                },
                            )
                        })
                        .collect();
                    token_list.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
                    (user_id, token_list)
                })
                .collect();

            personal_access_tokens.sort_unstable_by_key(|(owner, _)| *owner);

            // The permissioner is a denormalized index of `User.permissions`.
            // Its `AHashMap`/`AHashSet` fields iterate in a per-replica-random
            // order, so serializing them would make the snapshot bytes differ
            // across replicas. Persist empty vecs (kept only for the positional
            // msgpack layout) and rebuild the index from the users on restore.
            let permissioner = PermissionerSnapshot {
                users_permissions: Vec::new(),
                users_streams_permissions: Vec::new(),
                users_that_can_poll_messages_from_all_streams: Vec::new(),
                users_that_can_send_messages_to_all_streams: Vec::new(),
                users_that_can_poll_messages_from_specific_streams: Vec::new(),
                users_that_can_send_messages_to_specific_streams: Vec::new(),
            };

            UsersSnapshot {
                items,
                personal_access_tokens,
                permissioner,
                grants_by_creation: AHashMap::new(),
            }
        })
    }

    fn from_snapshot(
        snapshot: Self::Snapshot,
    ) -> Result<Self, crate::stm::snapshot::SnapshotError> {
        Ok(UsersInner::inner_from_snapshot(snapshot).into())
    }
}

impl UsersInner {
    /// Rebuild from a snapshot section IN PLACE (state transfer), absorbed on
    /// both left-right buffers.
    ///
    /// Nothing here is shared across buffers the way `StreamsInner`'s stats
    /// registry is, so a wholesale replace is correct.
    pub(crate) fn restore_in_place(&mut self, snapshot: UsersSnapshot) {
        *self = Self::inner_from_snapshot(snapshot);
    }

    /// Build a complete `UsersInner` from a snapshot section. Shared by
    /// wrapper construction ([`Snapshotable::from_snapshot`]) and the
    /// in-place restore command (state transfer), which absorbs it on both
    /// left-right buffers.
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn inner_from_snapshot(snapshot: UsersSnapshot) -> Self {
        let mut index: AHashMap<Arc<str>, UserId> = AHashMap::new();
        let mut user_entries: Vec<(usize, User)> = Vec::new();

        for (slab_key, user_snap) in snapshot.items {
            let username: Arc<str> = Arc::from(user_snap.username.as_str());
            let user = User {
                id: user_snap.id,
                username: username.clone(),
                password_hash: Arc::from(user_snap.password_hash.as_str()),
                status: user_snap.status,
                created_at: user_snap.created_at,
                access_revision: user_snap.access_revision,
                permissions: user_snap.permissions.map(Arc::new),
                options: user_snap.options,
            };

            index.insert(username, slab_key as UserId);
            user_entries.push((slab_key, user));
        }

        let items: IdSlab<User> = user_entries.into_iter().collect();

        let mut personal_access_tokens: AHashMap<UserId, AHashMap<Arc<str>, PersonalAccessToken>> =
            AHashMap::new();
        let mut personal_access_token_index: AHashMap<Arc<str>, (UserId, Arc<str>, u64)> =
            AHashMap::new();
        let mut personal_access_token_expiry_index: BTreeSet<(u64, UserId, Arc<str>)> =
            BTreeSet::new();
        let mut personal_access_token_name_index: BTreeMap<(UserId, Arc<str>), u64> =
            BTreeMap::new();
        let mut personal_access_token_id_index: BTreeMap<u64, (UserId, Arc<str>)> = BTreeMap::new();
        for (user_id, tokens) in snapshot.personal_access_tokens {
            let mut token_map: AHashMap<Arc<str>, PersonalAccessToken> = AHashMap::new();
            for (name, pat_snap) in tokens {
                let name: Arc<str> = Arc::from(name.as_str());
                let pat = PersonalAccessToken::raw(
                    pat_snap.user_id,
                    &pat_snap.name,
                    &pat_snap.token,
                    pat_snap.expiry_at,
                );
                if let Some(expiry_at) = pat.expiry_at {
                    personal_access_token_expiry_index.insert((
                        expiry_at.as_micros(),
                        user_id,
                        Arc::clone(&name),
                    ));
                }
                personal_access_token_index.insert(
                    Arc::clone(&pat.token),
                    (user_id, Arc::clone(&name), pat_snap.id),
                );
                personal_access_token_name_index.insert((user_id, Arc::clone(&name)), pat_snap.id);
                personal_access_token_id_index.insert(pat_snap.id, (user_id, Arc::clone(&name)));
                token_map.insert(name, pat);
            }
            personal_access_tokens.insert(user_id, token_map);
        }

        // Rebuild the permissioner from the restored users rather than the
        // snapshot vecs, which are intentionally empty (see `to_snapshot`).
        let permissioner = permissioner_of(&items);
        let created_index = items
            .iter()
            .map(|(id, user)| (user.created_at.as_micros(), id))
            .collect();

        Self {
            index,
            items,
            created_index,
            personal_access_tokens,
            personal_access_token_index,
            personal_access_token_expiry_index,
            personal_access_token_name_index,
            personal_access_token_id_index,
            permissioner,
            grants_by_creation: snapshot.grants_by_creation,
            installed_snapshot_op: 0,
            last_result: None,
            apply_context: ApplyContext::default(),
        }
    }
}

impl_fill_restore!(Users, users, index_read_grants);

impl FillSnapshot<MetadataCapture> for Users {
    fn fill_snapshot(&self, capture: &mut MetadataCapture) -> Result<(), SnapshotError> {
        capture.users = Some(self.to_snapshot());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_binary_protocol::primitives::permissions::{
        WireStreamPermissions, WireTopicPermissions,
    };
    use iggy_common::wire_conversions::resource_options_to_wire;
    use iggy_common::{
        HeaderKey, HeaderValue, IggyError, OptionKey, OptionValue, OptionsProvenance,
    };

    #[test]
    fn create_pat_request_roundtrip_preserves_user_id() {
        let request = CreatePersonalAccessTokenRequest {
            user_id: 7,
            name: WireName::new("api-token").unwrap(),
            expiry: 3600,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        };

        let bytes = request.to_bytes();
        let (decoded, consumed) = CreatePersonalAccessTokenRequest::decode(&bytes).unwrap();

        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, request);
    }

    #[test]
    fn delete_pat_request_roundtrip_preserves_user_id() {
        let request = DeletePersonalAccessTokenRequest {
            user_id: 11,
            name: WireName::new("staging").unwrap(),
            only_if_expired: true,
        };

        let bytes = request.to_bytes();
        let (decoded, consumed) = DeletePersonalAccessTokenRequest::decode(&bytes).unwrap();

        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, request);
    }

    #[test]
    fn given_a_token_request_short_of_its_hash_when_decoding_should_report_the_missing_bytes() {
        // The user id, the name "api-token" with its length byte and the
        // expiry take 4, 10 and 8 bytes.
        const HASH_AT: usize = 22;
        let request = CreatePersonalAccessTokenRequest {
            user_id: 7,
            name: WireName::new("api-token").unwrap(),
            expiry: 3600,
            token_hash: std::array::from_fn(|index| u8::try_from(index).unwrap()),
        };
        let mut bytes = request.to_bytes().to_vec();

        for have in [0, 63] {
            assert_eq!(
                CreatePersonalAccessTokenRequest::decode(&bytes[..HASH_AT + have]),
                Err(iggy_binary_protocol::WireError::UnexpectedEof {
                    offset: HASH_AT,
                    need: 64,
                    have,
                })
            );
        }
        bytes.push(0xFF);
        assert_eq!(
            CreatePersonalAccessTokenRequest::decode(&bytes),
            Ok((request, HASH_AT + 64))
        );
    }

    #[test]
    fn given_a_password_change_when_decoding_should_consume_exactly_its_bytes() {
        // A numeric id takes 6 bytes, the revision 8, the flag and the hash
        // length 1 each and the hash 13.
        const LENGTH: usize = 29;
        let request = ChangePasswordRequest {
            user_id: WireIdentifier::numeric(3),
            access_revision: 0x0102_0304_0506_0708,
            keep_session: true,
            password_hash: "argon2id-hash".to_owned(),
        };
        let mut bytes = request.to_bytes().to_vec();
        bytes.push(0xFF);

        assert_eq!(ChangePasswordRequest::decode(&bytes), Ok((request, LENGTH)));
        for length in 0..LENGTH {
            assert!(ChangePasswordRequest::decode(&bytes[..length]).is_err());
        }
    }

    #[test]
    fn pat_apply_uses_authenticated_user_id() {
        let mut users = UsersInner::new();
        let create = CreatePersonalAccessTokenRequest {
            user_id: 5,
            name: WireName::new("deploy").unwrap(),
            expiry: 0,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        };
        create.apply(&mut users, IggyTimestamp::now());

        assert!(users.personal_access_tokens.contains_key(&5));
        assert!(!users.personal_access_tokens.contains_key(&0));
        let token = users.personal_access_tokens[&5]
            .get("deploy")
            .expect("token should be stored under the authenticated user");
        assert_eq!(token.user_id, 5);

        let delete = DeletePersonalAccessTokenRequest {
            user_id: 5,
            name: WireName::new("deploy").unwrap(),
            only_if_expired: false,
        };
        delete.apply(&mut users, IggyTimestamp::now());

        assert!(users.personal_access_tokens[&5].is_empty());
        assert!(users.personal_access_token_index.is_empty());
    }

    #[test]
    fn pat_count_of_tracks_create_and_delete() {
        let mut users = UsersInner::new();
        assert_eq!(users.pat_count_of(9), 0);

        for (name, hash_byte) in [("first", b'a'), ("second", b'b')] {
            CreatePersonalAccessTokenRequest {
                user_id: 9,
                name: WireName::new(name).unwrap(),
                expiry: 0,
                token_hash: [hash_byte; PAT_TOKEN_HASH_BYTES],
            }
            .apply(&mut users, IggyTimestamp::now());
        }
        assert_eq!(users.pat_count_of(9), 2);
        assert_eq!(users.pat_count_of(1), 0, "count is scoped per user");

        DeletePersonalAccessTokenRequest {
            user_id: 9,
            name: WireName::new("first").unwrap(),
            only_if_expired: false,
        }
        .apply(&mut users, IggyTimestamp::now());
        assert_eq!(users.pat_count_of(9), 1);
    }

    #[test]
    fn given_expiry_past_the_end_of_the_clock_when_creating_token_should_refuse_it() {
        let mut users = UsersInner::new();
        let now = IggyTimestamp::now();
        for expiry in [u64::MAX - now.as_micros() + 1, 0xFFFF_FFFF_0000_0000] {
            let reply = CreatePersonalAccessTokenRequest {
                user_id: 4,
                name: WireName::new("far").unwrap(),
                expiry,
                token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
            }
            .apply(&mut users, now);

            assert_eq!(
                reply.code,
                u32::from(CreatePersonalAccessTokenResult::InvalidExpiry)
            );
        }
        assert_eq!(users.pat_count_of(4), 0);
        assert!(users.personal_access_token_index.is_empty());
        assert!(users.personal_access_token_expiry_index.is_empty());
    }

    #[test]
    fn delete_keeps_expiry_index_in_sync() {
        let mut users = UsersInner::new();
        // Created at the epoch with a 1-unit expiry: a `Some(expiry_at)`, so
        // it lands in the expiry index (a never-expiring token would not).
        CreatePersonalAccessTokenRequest {
            user_id: 7,
            name: WireName::new("ci").unwrap(),
            expiry: 1,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::zero());
        assert_eq!(users.personal_access_token_expiry_index.len(), 1);

        DeletePersonalAccessTokenRequest {
            user_id: 7,
            name: WireName::new("ci").unwrap(),
            only_if_expired: false,
        }
        .apply(&mut users, IggyTimestamp::zero());
        assert!(users.personal_access_token_expiry_index.is_empty());
    }

    #[test]
    fn given_credential_proofs_when_checking_should_accept_only_the_current_account_and_live_tokens()
     {
        const CREATED_AT: u64 = 50;
        const REVISION: u64 = 5;
        const TOKEN_ID: u64 = 6;
        let mut users = UsersInner::new();
        users.apply_context.metadata_op = REVISION;
        let create = |username: &str| CreateUserRequest {
            username: WireName::new(username).unwrap(),
            password: "hash".to_owned(),
            status: UserStatus::Active.as_code(),
            permissions: None,
            options: WireOptions::empty(),
        };
        create("alice").apply(&mut users, IggyTimestamp::from(CREATED_AT));
        users.apply_context.metadata_op = TOKEN_ID;
        // Expires at 60 + 1000 micros.
        CreatePersonalAccessTokenRequest {
            user_id: 0,
            name: WireName::new("ci").unwrap(),
            expiry: 1_000,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::from(60));
        users.apply_context.metadata_op = 7;
        create("bob").apply(&mut users, IggyTimestamp::from(70));
        let account = CredentialProof::account(CREATED_AT, REVISION);
        let token = CredentialProof::token(CREATED_AT, TOKEN_ID);

        for (user_id, proof, now, accepted) in [
            (0, account, 0, true),
            (0, token, 1_059, true),
            (0, token, 1_060, false),
            (
                0,
                CredentialProof {
                    access_revision: REVISION,
                    ..token
                },
                100,
                true,
            ),
            (
                0,
                CredentialProof::account(CREATED_AT, REVISION - 1),
                0,
                false,
            ),
            (
                0,
                CredentialProof::account(CREATED_AT + 1, REVISION),
                0,
                false,
            ),
            (
                0,
                CredentialProof::token(CREATED_AT, TOKEN_ID + 1),
                0,
                false,
            ),
            (
                0,
                CredentialProof {
                    user_created_at: CREATED_AT,
                    access_revision: 0,
                    token_id: 0,
                },
                0,
                false,
            ),
            (1, CredentialProof::token(70, TOKEN_ID), 0, false),
        ] {
            assert_eq!(
                users.accepts_credential_at(user_id, &proof, IggyTimestamp::from(now)),
                accepted,
                "user {user_id} with {proof:?} at {now}"
            );
        }

        let restored = UsersInner::inner_from_snapshot(Users::from(users.clone()).to_snapshot());
        assert_eq!(restored.token_id_of(0, "ci"), Some(TOKEN_ID));
        assert_eq!(
            restored.items.get(0).map(|user| user.access_revision),
            Some(REVISION)
        );
        assert!(restored.accepts_credential_at(0, &token, IggyTimestamp::from(100)));
        assert!(restored.accepts_credential_at(0, &account, IggyTimestamp::from(100)));
    }

    #[test]
    fn given_multiple_token_owners_when_checkpointing_should_encode_a_stable_order() {
        let mut users = UsersInner::new();
        for owner in 0..16u32 {
            users.apply_context.metadata_op = u64::from(owner) + 1;
            create_user(&mut users, &format!("owner-{owner}"));
        }
        for owner in (0..16u32).rev() {
            for suffix in (1..=8u32).rev() {
                users.apply_context.metadata_op = u64::from(16 + owner * 8 + suffix);
                CreatePersonalAccessTokenRequest {
                    user_id: owner,
                    name: WireName::new(format!("token-{suffix}")).unwrap(),
                    expiry: 0,
                    token_hash: format!("{:064x}", users.apply_context.metadata_op)
                        .as_bytes()
                        .try_into()
                        .unwrap(),
                }
                .apply(&mut users, IggyTimestamp::from(1));
            }
        }
        let snapshot = Users::from(users).to_snapshot();
        assert!(
            snapshot
                .personal_access_tokens
                .iter()
                .map(|(owner, _)| owner)
                .is_sorted()
        );
        for (_, tokens) in snapshot.personal_access_tokens {
            assert!(tokens.iter().map(|(name, _)| name).is_sorted());
        }
    }

    #[test]
    fn given_token_lifecycle_when_indexing_names_should_follow_every_change_and_restore() {
        let mut users = UsersInner::new();
        users.apply_context.metadata_op = 1;
        create_user(&mut users, "alice");
        let token = |name: &str| CreatePersonalAccessTokenRequest {
            user_id: 0,
            name: WireName::new(name).unwrap(),
            expiry: 0,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        };
        let names = |users: &UsersInner| {
            users
                .personal_access_token_name_index
                .keys()
                .map(|(user_id, name)| (*user_id, name.to_string()))
                .collect::<Vec<_>>()
        };
        for (op, name) in [(2, "ci"), (3, "build")] {
            users.apply_context.metadata_op = op;
            token(name).apply(&mut users, IggyTimestamp::zero());
        }
        let snapshot = Users::from(users.clone()).to_snapshot();
        snapshot.validate_credential_ids(3).unwrap();
        let restored = UsersInner::inner_from_snapshot(snapshot);
        assert_eq!(restored.token_id_of(0, "ci"), Some(2));
        assert_eq!(restored.token_id_of(0, "build"), Some(3));

        DeletePersonalAccessTokenRequest {
            user_id: 0,
            name: WireName::new("ci").unwrap(),
            only_if_expired: false,
        }
        .apply(&mut users, IggyTimestamp::zero());
        assert_eq!(names(&users), [(0, "build".to_owned())]);

        let restored = UsersInner::inner_from_snapshot(Users::from(users.clone()).to_snapshot());
        assert_eq!(names(&restored), names(&users));
        assert_eq!(restored.token_id_of(0, "build"), Some(3));

        users.remove_personal_access_tokens(0);
        assert_eq!(names(&users), [] as [(UserId, String); 0]);
    }

    #[test]
    fn given_a_token_with_a_broken_identity_when_validating_credential_ids_should_refuse_the_snapshot()
     {
        const CHECKPOINT_OP: u64 = 3;
        let mut users = UsersInner::new();
        users.apply_context.metadata_op = 1;
        create_user(&mut users, "alice");
        create_user(&mut users, "bob");
        for (op, user_id, fill) in [(2, 0, b'a'), (CHECKPOINT_OP, 1, b'b')] {
            users.apply_context.metadata_op = op;
            let reply = CreatePersonalAccessTokenRequest {
                user_id,
                name: WireName::new("ci").unwrap(),
                expiry: 0,
                token_hash: [fill; PAT_TOKEN_HASH_BYTES],
            }
            .apply(&mut users, IggyTimestamp::zero());
            assert_eq!(reply.code, 0);
        }
        let snapshot = Users::from(users).to_snapshot();
        snapshot.validate_credential_ids(CHECKPOINT_OP).unwrap();

        let edited = |owner: usize, edit: fn(&mut PersonalAccessTokenSnapshot)| {
            let mut edited = snapshot.clone();
            edit(&mut edited.personal_access_tokens[owner].1[0].1);
            edited
        };
        for (edited, rule) in [
            (
                edited(0, |token| token.user_id = 1),
                "a token of another owner",
            ),
            (
                edited(0, |token| token.name = "build".to_owned()),
                "a token under another name",
            ),
            (
                edited(1, |token| token.id = CHECKPOINT_OP + 1),
                "an id past the checkpoint",
            ),
            (edited(1, |token| token.id = 2), "the id of another token"),
        ] {
            assert!(
                matches!(
                    edited.validate_credential_ids(CHECKPOINT_OP),
                    Err(SnapshotError::InvalidState(
                        "invalid personal access token identity"
                    ))
                ),
                "{rule}"
            );
        }
    }

    #[test]
    fn expiry_gated_delete_skips_token_until_expired() {
        let mut users = UsersInner::new();
        // Created at the epoch with a 1-unit expiry, so it lands in the expiry
        // index with a `Some(expiry_at)` just after the epoch.
        CreatePersonalAccessTokenRequest {
            user_id: 3,
            name: WireName::new("foo").unwrap(),
            expiry: 1,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::zero());

        // Gated delete stamped at the epoch: the token's expiry is still in the
        // future relative to this prepare, so the cleaner-style delete is a
        // no-op. Models a fresh recreate racing the cleaner.
        DeletePersonalAccessTokenRequest {
            user_id: 3,
            name: WireName::new("foo").unwrap(),
            only_if_expired: true,
        }
        .apply(&mut users, IggyTimestamp::zero());
        assert!(users.personal_access_tokens[&3].contains_key("foo"));
        assert_eq!(users.personal_access_token_expiry_index.len(), 1);

        // Gated delete stamped now (>> the epoch+1 expiry): genuinely expired,
        // so it is removed and the indices stay in sync.
        DeletePersonalAccessTokenRequest {
            user_id: 3,
            name: WireName::new("foo").unwrap(),
            only_if_expired: true,
        }
        .apply(&mut users, IggyTimestamp::now());
        assert!(users.personal_access_tokens[&3].is_empty());
        assert!(users.personal_access_token_expiry_index.is_empty());
        assert!(users.personal_access_token_index.is_empty());
    }

    #[test]
    fn expired_personal_access_tokens_collects_only_expired() {
        let mut users = UsersInner::new();
        // Created at the epoch with a 1-unit expiry: expired relative to now.
        for (user_id, name, fill) in [(5u32, "expired", b'a'), (9u32, "stale", b'b')] {
            CreatePersonalAccessTokenRequest {
                user_id,
                name: WireName::new(name).unwrap(),
                expiry: 1,
                token_hash: [fill; PAT_TOKEN_HASH_BYTES],
            }
            .apply(&mut users, IggyTimestamp::zero());
        }
        // expiry 0 -> ServerDefault -> no expiry_at, so never collected as expired.
        CreatePersonalAccessTokenRequest {
            user_id: 5,
            name: WireName::new("forever").unwrap(),
            expiry: 0,
            token_hash: [b'c'; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::zero());

        let mut expired = users.expired_personal_access_tokens(IggyTimestamp::now());
        expired.sort();
        assert_eq!(
            expired,
            vec![(5, Arc::from("expired")), (9, Arc::from("stale"))]
        );
    }

    #[test]
    fn personal_access_tokens_of_lists_only_callers_sorted_by_name() {
        let mut users = UsersInner::new();
        // Insertion order deliberately not name order; a token for user 9
        // proves the listing is caller-scoped.
        for (user_id, name, expiry, fill) in [
            (5u32, "zeta", 0u64, b'a'),
            (5u32, "alpha", 1, b'b'),
            (9u32, "other", 0, b'c'),
        ] {
            CreatePersonalAccessTokenRequest {
                user_id,
                name: WireName::new(name).unwrap(),
                expiry,
                token_hash: [fill; PAT_TOKEN_HASH_BYTES],
            }
            .apply(&mut users, IggyTimestamp::zero());
        }

        let tokens = users.personal_access_tokens_of(5);
        let names: Vec<&str> = tokens.iter().map(|(name, _)| name.as_ref()).collect();
        assert_eq!(names, ["alpha", "zeta"], "own tokens only, sorted by name");
        assert!(
            tokens[0].1.is_some(),
            "expiring token must carry its expiry_at"
        );
        assert!(
            tokens[1].1.is_none(),
            "never-expiring token must carry no expiry_at"
        );
        assert!(
            users.personal_access_tokens_of(42).is_empty(),
            "a user without tokens lists empty"
        );
    }

    /// User ids come from `items.insert`, and the free list is not part of
    /// `UsersSnapshot`, so the next `CreateUser` id depended on local delete
    /// order rather than committed state. A restored replica would hand a
    /// different id to the same log entry, forking the users table and every
    /// permission keyed off it.
    #[test]
    fn given_descending_deletes_when_round_tripping_a_snapshot_should_keep_the_next_user_id() {
        let mut users = UsersInner::new();
        for username in ["alpha", "bravo", "charlie", "delta"] {
            create_user(&mut users, username);
        }
        // Key 0 is the protected root user, so holes go above it. The highest
        // key stays occupied, or the holes are trailing and a rebuild agrees.
        let keys: Vec<usize> = users.items.iter().map(|(key, _)| key).collect();
        let last = keys.len() - 1;
        for user_id in [keys[last - 1], keys[last - 2]] {
            let request = DeleteUserRequest {
                user_id: WireIdentifier::numeric(u32::try_from(user_id).unwrap()),
            };
            assert_eq!(
                StateHandler::apply(&request, &mut users, IggyTimestamp::now()).code,
                0,
                "user {user_id} must delete"
            );
        }
        let before = users.items.vacant_key();

        let snapshot = Users::from(users.clone()).to_snapshot();
        let restored = UsersInner::inner_from_snapshot(snapshot);

        assert_eq!(
            restored.items.vacant_key(),
            before,
            "the id the next CreateUser is assigned must not depend on whether \
             a snapshot was restored in between"
        );
    }

    fn create_user(users: &mut UsersInner, username: &str) {
        let request = CreateUserRequest {
            username: WireName::new(username).unwrap(),
            password: "hash".to_owned(),
            status: 1,
            permissions: None,
            options: WireOptions::empty(),
        };
        let apply = StateHandler::apply(&request, users, IggyTimestamp::now());
        assert_eq!(apply.code, 0);
    }

    #[test]
    fn given_unknown_critical_key_when_apply_create_user_should_store_it_without_echoing_options() {
        let mut options = ResourceOptions::new();
        options.insert(
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::explicit(HeaderValue::try_from("a_future_key").unwrap()),
        );
        options.insert(
            HeaderKey::try_from("a_future_key").unwrap(),
            OptionValue::explicit(HeaderValue::from(7u64)),
        );
        let request = CreateUserRequest {
            username: WireName::new("alice").unwrap(),
            password: "hash".to_owned(),
            status: 1,
            permissions: None,
            options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
        };
        let mut users = UsersInner::new();

        let apply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());

        assert_eq!(apply.code, 0);
        assert_eq!(users.items.get(0).unwrap().options, options);
        let (reply, _) = UserDetailsResponse::decode(&apply.body).unwrap();
        assert_eq!(
            (reply.user.options, reply.user.derived_options),
            (WireOptions::empty(), WireOptions::empty())
        );
    }

    #[test]
    fn given_duplicate_username_when_apply_create_user_should_return_user_already_exists() {
        let mut users = UsersInner::new();
        create_user(&mut users, "alice");
        let request = CreateUserRequest {
            username: WireName::new("alice").unwrap(),
            password: "hash".to_owned(),
            status: 1,
            permissions: None,
            options: WireOptions::empty(),
        };
        let apply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());
        assert_eq!(apply.code, u32::from(CreateUserResult::UserAlreadyExists));
        assert!(apply.body.is_empty());
    }

    #[test]
    fn given_missing_user_when_apply_delete_user_should_return_user_not_found() {
        let mut users = UsersInner::new();
        let request = DeleteUserRequest {
            user_id: WireIdentifier::numeric(999),
        };
        let apply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());
        assert_eq!(apply.code, u32::from(DeleteUserResult::UserNotFound));
    }

    #[test]
    fn given_root_user_when_apply_delete_user_should_reject_and_keep_root() {
        // Replicated root creation takes the first slab slot, id 0.
        // Deleting it must be rejected in-apply, or
        // a later `CreateUser` would reclaim slot 0 and inherit the RBAC gate's
        // `user_id == 0` root short-circuit.
        let mut users = UsersInner::new();
        let root_id = create_user_with(&mut users, "iggy", None);
        assert_eq!(root_id, DEFAULT_ROOT_USER_ID, "root takes slab id 0");

        let delete_root = DeleteUserRequest {
            user_id: WireIdentifier::numeric(root_id),
        };
        let reply = StateHandler::apply(&delete_root, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, u32::from(DeleteUserResult::CannotDeleteUser));
        assert!(
            users.items.contains(root_id as usize),
            "root must survive a delete attempt"
        );

        // A non-root user (slab id 1) stays deletable: the guard is scoped to
        // root, so there is no over-block regression.
        let alice_id = create_user_with(&mut users, "alice", None);
        assert_ne!(alice_id, DEFAULT_ROOT_USER_ID);
        let delete_alice = DeleteUserRequest {
            user_id: WireIdentifier::numeric(alice_id),
        };
        let reply = StateHandler::apply(&delete_alice, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, 0, "non-root deletion still succeeds");
        assert!(!users.items.contains(alice_id as usize));
    }

    #[test]
    fn given_root_user_when_apply_update_permissions_should_reject_and_keep_grants() {
        // Replicated root creation occupies slab id 0. Its
        // permissions must be immutable in-apply, or a delegated manage_users
        // admin could tamper with root's grants.
        let mut users = UsersInner::new();
        let mut root_global = empty_global();
        root_global.manage_servers = true;
        root_global.poll_messages = true;
        let root_id = create_user_with(
            &mut users,
            "iggy",
            Some(WirePermissions {
                global: root_global,
                streams: Vec::new(),
            }),
        );
        assert_eq!(root_id, DEFAULT_ROOT_USER_ID, "root takes slab id 0");
        assert!(users.permissioner.poll_messages(root_id, 1, 1).is_ok());

        // Attempt to strip root's grants: rejected, nothing mutates.
        let strip = UpdatePermissionsRequest {
            user_id: WireIdentifier::numeric(root_id),
            permissions: None,
        };
        let reply = StateHandler::apply(&strip, &mut users, IggyTimestamp::now());
        assert_eq!(
            reply.code,
            u32::from(UpdatePermissionsResult::CannotChangePermissions)
        );
        assert!(
            users
                .items
                .get(root_id as usize)
                .and_then(|user| user.permissions.as_ref())
                .is_some(),
            "root permissions must survive"
        );
        assert!(
            users.permissioner.poll_messages(root_id, 1, 1).is_ok(),
            "root gate access unchanged"
        );

        // A non-root user's permissions can still be updated: no over-block.
        let alice_id = create_user_with(&mut users, "alice", None);
        assert_ne!(alice_id, DEFAULT_ROOT_USER_ID);
        let mut alice_global = empty_global();
        alice_global.poll_messages = true;
        let grant = UpdatePermissionsRequest {
            user_id: WireIdentifier::numeric(alice_id),
            permissions: Some(WirePermissions {
                global: alice_global,
                streams: Vec::new(),
            }),
        };
        let reply = StateHandler::apply(&grant, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, 0, "non-root permission update still succeeds");
        assert!(users.permissioner.poll_messages(alice_id, 1, 1).is_ok());
    }

    fn empty_global() -> WireGlobalPermissions {
        WireGlobalPermissions {
            manage_servers: false,
            read_servers: false,
            manage_users: false,
            read_users: false,
            manage_streams: false,
            read_streams: false,
            manage_topics: false,
            read_topics: false,
            poll_messages: false,
            send_messages: false,
        }
    }

    fn create_user_with(
        users: &mut UsersInner,
        username: &str,
        permissions: Option<WirePermissions>,
    ) -> UserId {
        let request = CreateUserRequest {
            username: WireName::new(username).unwrap(),
            password: "hash".to_owned(),
            status: 1,
            permissions,
            options: WireOptions::empty(),
        };
        let reply = StateHandler::apply(&request, users, IggyTimestamp::now());
        assert_eq!(reply.code, 0);
        *users.index.get(username).expect("user created")
    }

    #[test]
    fn given_global_poll_grant_when_apply_create_user_should_allow_poll_from_any_stream() {
        let mut users = UsersInner::new();
        let mut global = empty_global();
        global.poll_messages = true;
        let uid = create_user_with(
            &mut users,
            "poller",
            Some(WirePermissions {
                global,
                streams: Vec::new(),
            }),
        );

        // The global poll bit denormalizes into the can-poll-all set, so the
        // user may poll any stream/topic without a stream-specific grant.
        assert!(users.permissioner.poll_messages(uid, 7, 3).is_ok());
        assert!(
            users
                .permissioner
                .users_that_can_poll_messages_from_all_streams
                .contains(&uid)
        );
    }

    #[test]
    fn given_poll_grant_when_apply_update_permissions_removes_it_should_return_unauthorized() {
        let mut users = UsersInner::new();
        // Occupy slab id 0 with the (immutable) root user so the poller under
        // test is a non-root user; root permission changes are rejected in-apply.
        create_user_with(&mut users, "iggy", None);
        let mut global = empty_global();
        global.poll_messages = true;
        let uid = create_user_with(
            &mut users,
            "poller",
            Some(WirePermissions {
                global,
                streams: Vec::new(),
            }),
        );
        assert!(users.permissioner.poll_messages(uid, 1, 1).is_ok());

        let update = UpdatePermissionsRequest {
            user_id: WireIdentifier::numeric(uid),
            permissions: None,
        };
        let reply = StateHandler::apply(&update, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, 0);

        assert!(matches!(
            users.permissioner.poll_messages(uid, 1, 1),
            Err(IggyError::Unauthorized)
        ));
        assert!(
            !users
                .permissioner
                .users_that_can_poll_messages_from_all_streams
                .contains(&uid)
        );
    }

    #[test]
    fn given_permissioned_user_when_apply_delete_user_should_clear_all_indexes() {
        let mut users = UsersInner::new();
        // Occupy slab id 0 with the (undeletable) root user so the victim under
        // test is a non-root user; root deletion is rejected in-apply.
        create_user_with(&mut users, "iggy", None);
        let mut global = empty_global();
        global.poll_messages = true;
        global.send_messages = true;
        let stream = WireStreamPermissions {
            stream_id: 4,
            manage_stream: false,
            read_stream: false,
            manage_topics: false,
            read_topics: false,
            poll_messages: true,
            send_messages: true,
            topics: Vec::new(),
        };
        let uid = create_user_with(
            &mut users,
            "victim",
            Some(WirePermissions {
                global,
                streams: vec![stream],
            }),
        );
        assert!(!users.permissioner.users_permissions.is_empty());

        let delete = DeleteUserRequest {
            user_id: WireIdentifier::numeric(uid),
        };
        let reply = StateHandler::apply(&delete, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, 0);

        let permissioner = &users.permissioner;
        assert!(permissioner.users_permissions.is_empty());
        assert!(permissioner.users_streams_permissions.is_empty());
        assert!(
            permissioner
                .users_that_can_poll_messages_from_all_streams
                .is_empty()
        );
        assert!(
            permissioner
                .users_that_can_send_messages_to_all_streams
                .is_empty()
        );
        assert!(
            permissioner
                .users_that_can_poll_messages_from_specific_streams
                .is_empty()
        );
        assert!(
            permissioner
                .users_that_can_send_messages_to_specific_streams
                .is_empty()
        );
    }

    #[test]
    fn given_tokens_left_at_a_freed_id_when_create_user_reuses_it_should_drop_their_index_entries()
    {
        let mut users = UsersInner::new();
        create_user_with(&mut users, "iggy", None);
        let alice = create_user_with(&mut users, "alice", None);
        let delete = DeleteUserRequest {
            user_id: WireIdentifier::numeric(alice),
        };
        let reply = StateHandler::apply(&delete, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, 0);

        // A token create admitted before the delete applied commits after it.
        let reply = CreatePersonalAccessTokenRequest {
            user_id: alice,
            name: WireName::new("ci").unwrap(),
            expiry: 1,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::zero());
        assert_eq!(reply.code, 0);
        assert_eq!(users.personal_access_token_index.len(), 1);
        assert_eq!(users.personal_access_token_expiry_index.len(), 1);

        let bob = create_user_with(&mut users, "bob", None);
        assert_eq!(bob, alice, "bob must take the freed id");
        assert!(users.personal_access_token_index.is_empty());
        assert!(users.personal_access_token_expiry_index.is_empty());
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn given_shared_grants_when_removing_resource_should_preserve_other_permissions() {
        const DELETED_STREAM: usize = 4;
        const KEPT_STREAM: usize = 5;
        const TOPIC: usize = 2;

        for deleted in [
            DeletedResource::Stream(DELETED_STREAM),
            DeletedResource::Topic {
                stream_id: DELETED_STREAM,
                topic_id: TOPIC,
            },
        ] {
            let mut inner = UsersInner::new();
            create_user_with(&mut inner, "iggy", None);
            let permissions = WirePermissions {
                global: empty_global(),
                streams: [DELETED_STREAM, KEPT_STREAM]
                    .into_iter()
                    .map(|stream_id| WireStreamPermissions {
                        stream_id: u32::try_from(stream_id).unwrap(),
                        manage_stream: false,
                        read_stream: stream_id == KEPT_STREAM,
                        manage_topics: false,
                        read_topics: false,
                        poll_messages: true,
                        send_messages: true,
                        topics: vec![WireTopicPermissions {
                            topic_id: u32::try_from(TOPIC).unwrap(),
                            manage_topic: false,
                            read_topic: true,
                            poll_messages: false,
                            send_messages: false,
                        }],
                    })
                    .collect(),
            };
            let alice = create_user_with(&mut inner, "alice", Some(permissions.clone()));
            let bob = create_user_with(&mut inner, "bob", Some(permissions));
            let mut global = empty_global();
            global.poll_messages = true;
            global.send_messages = true;
            let global_user = create_user_with(
                &mut inner,
                "global",
                Some(WirePermissions {
                    global,
                    streams: Vec::new(),
                }),
            );
            let stream_only = create_user_with(
                &mut inner,
                "stream-only",
                Some(WirePermissions {
                    global: empty_global(),
                    streams: vec![WireStreamPermissions {
                        stream_id: u32::try_from(DELETED_STREAM).unwrap(),
                        manage_stream: false,
                        read_stream: false,
                        manage_topics: false,
                        read_topics: false,
                        poll_messages: true,
                        send_messages: false,
                        topics: Vec::new(),
                    }],
                }),
            );
            let stream_only_record = |inner: &UsersInner| {
                inner
                    .items
                    .get(stream_only as usize)
                    .and_then(|user| user.permissions.clone())
                    .unwrap()
            };
            let stream_only_before = stream_only_record(&inner);
            let keeps_stream = matches!(deleted, DeletedResource::Topic { .. });

            let reply = RemoveGrantsRequest {
                deleted,
                actor_user_id: None,
            }
            .apply(&mut inner, IggyTimestamp::now());
            assert_eq!(reply.code, 0);
            assert_eq!(
                Arc::ptr_eq(&stream_only_before, &stream_only_record(&inner)),
                keeps_stream,
                "a stream delete must replace the stream-only record, a topic delete must keep it"
            );
            let users: Users = inner.into();
            let restored = Users::from_snapshot(users.to_snapshot()).unwrap();
            for users in [&users, &restored] {
                let () = users.read(|inner| {
                    let permissioner = &inner.permissioner;
                    assert_eq!(
                        permissioner
                            .poll_messages(stream_only, DELETED_STREAM, TOPIC)
                            .is_ok(),
                        keeps_stream
                    );
                    for user_id in [alice, bob] {
                        assert!(
                            permissioner
                                .get_topic(user_id, DELETED_STREAM, TOPIC)
                                .is_err()
                        );
                        assert_eq!(
                            permissioner
                                .poll_messages(user_id, DELETED_STREAM, TOPIC)
                                .is_ok(),
                            keeps_stream
                        );
                        assert_eq!(
                            permissioner
                                .append_messages(user_id, DELETED_STREAM, TOPIC)
                                .is_ok(),
                            keeps_stream
                        );
                        assert!(permissioner.get_stream(user_id, KEPT_STREAM).is_ok());
                        assert!(permissioner.get_topic(user_id, KEPT_STREAM, TOPIC).is_ok());
                        assert!(
                            permissioner
                                .poll_messages(user_id, KEPT_STREAM, TOPIC)
                                .is_ok()
                        );
                        assert!(
                            permissioner
                                .append_messages(user_id, KEPT_STREAM, TOPIC)
                                .is_ok()
                        );
                    }
                    assert!(
                        permissioner
                            .poll_messages(global_user, DELETED_STREAM, TOPIC)
                            .is_ok()
                    );
                    assert!(
                        permissioner
                            .append_messages(global_user, DELETED_STREAM, TOPIC)
                            .is_ok()
                    );
                });
            }
        }
    }

    #[test]
    fn given_populated_permissions_when_snapshot_round_trip_should_rebuild_index_and_persist_empty_vecs()
     {
        let mut inner = UsersInner::new();
        let mut global = empty_global();
        global.poll_messages = true;
        global.send_messages = true;
        let stream = WireStreamPermissions {
            stream_id: 2,
            manage_stream: false,
            read_stream: false,
            manage_topics: false,
            read_topics: false,
            poll_messages: true,
            send_messages: true,
            topics: Vec::new(),
        };
        let uid = create_user_with(
            &mut inner,
            "alice",
            Some(WirePermissions {
                global,
                streams: vec![stream],
            }),
        );
        let pre_poll = inner.permissioner.poll_messages(uid, 9, 9).is_ok();
        let pre_send = inner.permissioner.append_messages(uid, 2, 0).is_ok();

        let users: Users = inner.into();
        let snapshot = users.to_snapshot();

        // The derived index is not serialized: every permissioner vec is empty.
        let snap = &snapshot.permissioner;
        assert_eq!(snap.users_permissions, []);
        assert_eq!(snap.users_streams_permissions, []);
        assert_eq!(
            snap.users_that_can_poll_messages_from_all_streams,
            [] as [u32; 0]
        );
        assert_eq!(
            snap.users_that_can_send_messages_to_all_streams,
            [] as [u32; 0]
        );
        assert_eq!(snap.users_that_can_poll_messages_from_specific_streams, []);
        assert_eq!(snap.users_that_can_send_messages_to_specific_streams, []);

        let restored = Users::from_snapshot(snapshot).expect("snapshot restore");
        let (poll_ok, send_ok, in_poll_all, in_send_specific) = restored.read(|inner| {
            let permissioner = &inner.permissioner;
            (
                permissioner.poll_messages(uid, 9, 9).is_ok(),
                permissioner.append_messages(uid, 2, 0).is_ok(),
                permissioner
                    .users_that_can_poll_messages_from_all_streams
                    .contains(&uid),
                permissioner
                    .users_that_can_send_messages_to_specific_streams
                    .contains(&(uid, 2)),
            )
        });

        // Rule results survive the round-trip...
        assert_eq!(poll_ok, pre_poll);
        assert_eq!(send_ok, pre_send);
        // ...because the index was rebuilt from the restored user: the global
        // poll bit repopulated the can-poll-all set and the stream send bit
        // repopulated the specific set.
        assert!(in_poll_all);
        assert!(in_send_specific);
    }

    #[test]
    fn given_root_user_when_ensure_root_after_bootstrap_should_have_root_grants() {
        let users = Users::default();
        users.ensure_root_user("iggy", "hash");
        // Root carries `Permissions::root()`: full grants across every rule.
        let (can_create_stream, can_get_stats, can_poll) = users.read(|inner| {
            let root = *inner.index.get("iggy").expect("root user created");
            (
                inner.permissioner.create_stream(root).is_ok(),
                inner.permissioner.get_stats(root).is_ok(),
                inner.permissioner.poll_messages(root, 1, 1).is_ok(),
            )
        });
        assert!(can_create_stream);
        assert!(can_get_stats);
        assert!(can_poll);
    }

    #[test]
    fn given_out_of_bound_username_when_apply_create_user_should_reject_without_insert() {
        let mut users = UsersInner::new();

        // `WireName` accepts 1..=255 bytes, so a raw binary client can submit a
        // username shorter than the edge-enforced minimum. Apply must reject it.
        for username in [
            "a".repeat(MIN_USERNAME_LENGTH - 1),
            "a".repeat(MAX_USERNAME_LENGTH + 1),
        ] {
            let request = CreateUserRequest {
                username: WireName::new(&username).unwrap(),
                password: "hash".to_owned(),
                status: 1,
                permissions: None,
                options: WireOptions::empty(),
            };
            let reply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());
            assert_eq!(reply.code, u32::from(CreateUserResult::InvalidUsername));
            assert!(reply.body.is_empty());
        }
        assert!(users.items.is_empty(), "no user inserted on reject");
        assert!(users.index.is_empty(), "index untouched on reject");

        // The minimum-length boundary is accepted.
        let username = "a".repeat(MIN_USERNAME_LENGTH);
        let request = CreateUserRequest {
            username: WireName::new(&username).unwrap(),
            password: "hash".to_owned(),
            status: 1,
            permissions: None,
            options: WireOptions::empty(),
        };
        let reply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, 0);
        assert!(users.index.contains_key(username.as_str()));
    }

    #[test]
    fn given_too_short_rename_when_apply_update_user_should_reject_and_keep_username() {
        let mut users = UsersInner::new();
        create_user_with(&mut users, "iggy", None);
        let alice_id = create_user_with(&mut users, "alice", None);

        let short = "a".repeat(MIN_USERNAME_LENGTH - 1);
        let rename = UpdateUserResolvedRequest {
            user_id: WireIdentifier::numeric(alice_id),
            username: Some(WireName::new(&short).unwrap()),
            status: None,
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        };
        let reply = StateHandler::apply(&rename, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, u32::from(UpdateUserResult::InvalidUsername));

        assert_eq!(
            users
                .items
                .get(alice_id as usize)
                .map(|u| u.username.as_ref()),
            Some("alice"),
            "username must survive a rejected rename"
        );
        assert_eq!(users.index.get("alice"), Some(&alice_id));
        assert!(!users.index.contains_key(short.as_str()));
    }

    #[test]
    fn given_user_status_patch_when_applying_should_revoke_inactive_sessions() {
        let mut users = UsersInner::new();
        create_user_with(&mut users, "iggy", None);
        let alice_id = create_user_with(&mut users, "alice", None);
        let patch =
            |username: Option<&str>, status: Option<UserStatus>| UpdateUserResolvedRequest {
                user_id: WireIdentifier::numeric(alice_id),
                username: username.map(|name| WireName::new(name).unwrap()),
                status: status.map(|status| status.as_code()),
                explicit_options: WireOptions::empty(),
                derived_options: WireOptions::empty(),
            };

        let rename = StateHandler::apply(
            &patch(Some("alicia"), None),
            &mut users,
            IggyTimestamp::now(),
        );
        assert_eq!(rename.code, 0);
        assert_eq!(rename.revoked_user, None);
        assert_eq!(users.index.get("alicia"), Some(&alice_id));
        assert!(!users.index.contains_key("alice"));

        let deactivate = StateHandler::apply(
            &patch(None, Some(UserStatus::Inactive)),
            &mut users,
            IggyTimestamp::now(),
        );
        assert_eq!(deactivate.code, 0);
        assert_eq!(
            deactivate.revoked_user.map(|user| user.user_id),
            Some(alice_id)
        );
        assert_eq!(
            users.items.get(alice_id as usize).map(|user| user.status),
            Some(UserStatus::Inactive)
        );

        let taken =
            StateHandler::apply(&patch(Some("iggy"), None), &mut users, IggyTimestamp::now());
        assert_eq!(
            taken.code,
            u32::from(UpdateUserResult::UsernameAlreadyExists)
        );
        assert_eq!(taken.revoked_user, None);

        let invalid_status = UpdateUserResolvedRequest {
            status: Some(9),
            ..patch(None, None)
        };
        assert_eq!(
            StateHandler::apply(&invalid_status, &mut users, IggyTimestamp::now()).code,
            u32::from(UpdateUserResult::InvalidUserStatus)
        );
    }

    #[test]
    fn given_root_patch_when_applying_should_enforce_root_identity_and_active_status() {
        let mut users = UsersInner::new();
        create_user_with(&mut users, "iggy", None);
        let manager_id = create_user_with(&mut users, "manager", None);
        let patch =
            |username: Option<&str>, status: Option<UserStatus>| UpdateUserResolvedRequest {
                user_id: WireIdentifier::numeric(DEFAULT_ROOT_USER_ID),
                username: username.map(|name| WireName::new(name).unwrap()),
                status: status.map(|value| value.as_code()),
                explicit_options: WireOptions::empty(),
                derived_options: WireOptions::empty(),
            };

        users.apply_context.user_id = manager_id;
        for request in [
            patch(Some("root-renamed"), None),
            patch(None, Some(UserStatus::Inactive)),
        ] {
            let reply = StateHandler::apply(&request, &mut users, IggyTimestamp::zero());
            assert_eq!(reply.code, IggyError::CannotModifyRootUser.as_code());
            assert_eq!(
                users.items.get(0).map(|user| user.username.as_ref()),
                Some("iggy")
            );
            assert_eq!(
                users.items.get(0).map(|user| user.status),
                Some(UserStatus::Active)
            );
        }

        users.apply_context.user_id = DEFAULT_ROOT_USER_ID;
        let renamed = StateHandler::apply(
            &patch(Some("root-renamed"), None),
            &mut users,
            IggyTimestamp::zero(),
        );
        assert_eq!(renamed.code, 0);
        assert_eq!(
            users.items.get(0).map(|user| user.username.as_ref()),
            Some("root-renamed")
        );

        let deactivated = StateHandler::apply(
            &patch(None, Some(UserStatus::Inactive)),
            &mut users,
            IggyTimestamp::zero(),
        );
        assert_eq!(deactivated.code, IggyError::CannotModifyRootUser.as_code());
        assert_eq!(
            users.items.get(0).map(|user| user.status),
            Some(UserStatus::Active)
        );
    }

    fn user_creation_keys(users: &UsersInner) -> BTreeSet<(u64, usize)> {
        users
            .items
            .iter()
            .map(|(id, user)| (user.created_at.as_micros(), id))
            .collect()
    }

    fn create_user_at(users: &mut UsersInner, username: &str, micros: u64) {
        let request = CreateUserRequest {
            username: WireName::new(username).unwrap(),
            password: "hash".to_owned(),
            status: 1,
            permissions: None,
            options: WireOptions::empty(),
        };
        let reply = StateHandler::apply(&request, users, IggyTimestamp::from(micros));
        assert_eq!(reply.code, 0);
    }

    fn delete_user_at(users: &mut UsersInner, user_id: usize, micros: u64) {
        let request = DeleteUserRequest {
            user_id: WireIdentifier::numeric(u32::try_from(user_id).unwrap()),
        };
        let reply = StateHandler::apply(&request, users, IggyTimestamp::from(micros));
        assert_eq!(reply.code, 0);
    }

    #[test]
    fn given_random_user_creates_and_deletes_when_applied_should_keep_the_creation_index_exact() {
        let mut users = UsersInner::new();
        create_user_at(&mut users, "root", 1);
        let mut seed = 0x2545_f491_4f6c_dd1d_u64;
        for step in 2..=400u64 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let deletable: Vec<usize> = users
                .items
                .iter()
                .map(|(id, _)| id)
                .filter(|&id| id != DEFAULT_ROOT_USER_ID as usize)
                .collect();
            if deletable.is_empty() || !seed.is_multiple_of(3) {
                create_user_at(&mut users, &format!("user{step}"), step);
            } else {
                let pick = usize::try_from(seed % deletable.len() as u64).unwrap();
                delete_user_at(&mut users, deletable[pick], step);
            }
            assert_eq!(
                users.created_index,
                user_creation_keys(&users),
                "step {step}"
            );
        }
        assert!(users.created_index.len() > 10);
        let snapshot = Users::from(users.clone()).to_snapshot();
        let restored = UsersInner::inner_from_snapshot(snapshot);
        assert_eq!(restored.created_index, user_creation_keys(&users));
    }

    #[test]
    fn given_a_reused_user_id_when_walking_by_creation_should_list_the_new_user_last() {
        let mut users = UsersInner::new();
        for (micros, username) in [(10, "root"), (20, "bravo"), (30, "charlie")] {
            create_user_at(&mut users, username, micros);
        }
        delete_user_at(&mut users, 1, 40);
        create_user_at(&mut users, "delta", 50);
        assert_eq!(users.items[1].username.as_ref(), "delta");

        let by_created = |after, descending| {
            users
                .users_by_created(after, descending)
                .map(|((_, id), _)| id)
                .collect::<Vec<_>>()
        };
        assert_eq!(by_created(None, false), [0, 2, 1]);
        assert_eq!(by_created(None, true), [1, 2, 0]);
        assert_eq!(by_created(Some((30, 2)), false), [1]);
        assert_eq!(
            by_created(Some((20, 1)), true),
            [0],
            "a deleted key still splits"
        );
    }
}
