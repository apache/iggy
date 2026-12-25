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
use crate::permissioner::GrantsByCreation;
use crate::stm::import::{ImportRefusal, MAX_IMPORT_SLOT_GAP, closed_import};
use crate::stm::result::{ApplyReply, ManageClusterResult};
use crate::stm::stream::{Streams, StreamsInner};
use crate::stm::user::{User, Users, UsersInner};
use crate::stm::{ApplyContext, StateHandler};
use ahash::AHashMap;
use bytes::Bytes;
use iggy_binary_protocol::primitives::metadata_changes::WireMetadataChange;
use iggy_binary_protocol::primitives::permissions::WirePermissions;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterResolvedRequest, WireClusterAction, WireImportCatalog, WireImportStep,
    WireImportUser,
};
use iggy_binary_protocol::{Operation, PrepareHeader, WireDecode};
use iggy_common::defaults::{DEFAULT_ROOT_USER_ID, MAX_USERNAME_LENGTH, MIN_USERNAME_LENGTH};
use iggy_common::{
    IggyError, IggyTimestamp, Permissions, PersonalAccessToken, ResourceOptions, UserId, UserStatus,
};
use server_common::Message;
use std::collections::BTreeSet;
use std::sync::Arc;

/// Server-originated command that installs the users of one import step at
/// their ids, with the read-grant index of each user that has stream grants.
///
/// Each replica reconstructs the request from the committed `ManageClusterResolved` prepare, including during WAL replay.
#[derive(Debug, Clone)]
pub struct ImportUsersRequest {
    users: Vec<WireImportUser>,
    read_grants: Vec<Option<Arc<GrantsByCreation>>>,
}

impl StateHandler for ImportUsersRequest {
    type State = UsersInner;

    fn apply(&self, state: &mut UsersInner, timestamp: IggyTimestamp) -> ApplyReply {
        match fresh_users(state, &self.users) {
            Ok(fresh) => {
                let changes = fresh
                    .into_iter()
                    .filter_map(|index| {
                        install_user(
                            state,
                            &self.users[index],
                            self.read_grants[index].clone(),
                            timestamp,
                        )
                    })
                    .collect();
                ApplyReply {
                    changes,
                    ..ApplyReply::ok(Bytes::new())
                }
            }
            Err(refusal) => ApplyReply::err(ManageClusterResult::from(refusal)),
        }
    }
}

/// Apply the users step of a closed migration import that `prepare`
/// carries. `None` for any other prepare, which the caller applies as usual.
///
/// The step goes to `Users` alone, and only root proposes it. Each user
/// takes its own id, never the slot of the bootstrap root, and the step
/// installs nothing when one of its users conflicts with a held slot or
/// name. The primary reuses a stored hash only after checking the password.
/// A different hash at apply means a concurrent step occupied the slot.
///
/// # Errors
/// What [`Users::import_users`] returns.
pub(crate) fn apply_user_import(
    prepare: &Message<PrepareHeader>,
    users: &Users,
    streams: &Streams,
) -> Option<Result<ApplyReply, IggyError>> {
    let header = prepare.header();
    if header.operation != Operation::ManageClusterResolved {
        return None;
    }
    let resolved = ManageClusterResolvedRequest::decode_from(prepare.body()).ok()?;
    if matches!(
        resolved.request.action,
        WireClusterAction::BeginMigration { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
    ) {
        let known = streams.read(|state| {
            state
                .cluster
                .migration
                .operation_of_request(resolved.request.request_id)
                .is_some()
        });
        return (!known
            && users.read(|state| state.items.iter().any(|(_, user)| !user.options.is_empty())))
        .then(|| {
            Ok(ApplyReply::err(
                ManageClusterResult::MigrationUnsupportedProfile,
            ))
        });
    }
    if matches!(
        resolved.request.action,
        WireClusterAction::BeginImport { .. }
    ) {
        // A replay of an accepted begin can follow its own imported users.
        let first = streams.read(|state| state.cluster.migration.is_empty());
        return (first
            && users.read(|state| {
                state
                    .items
                    .iter()
                    .any(|(id, _)| id != DEFAULT_ROOT_USER_ID as usize)
            }))
        .then(|| Ok(ApplyReply::err(ManageClusterResult::ImportNotEmpty)));
    }
    let WireClusterAction::ImportCatalog(WireImportCatalog {
        operation_id,
        generation,
        step: WireImportStep::Users(step),
    }) = resolved.request.action
    else {
        return None;
    };
    let read_grants = streams.read(|inner| {
        if header.user_id != DEFAULT_ROOT_USER_ID {
            return Err(ImportRefusal::NotRoot);
        }
        closed_import(inner, operation_id, generation)?;
        step.users
            .iter()
            .map(|user| read_grants(inner, user.user.permissions.as_ref()))
            .collect::<Result<Vec<_>, _>>()
    });
    let read_grants = match read_grants {
        Ok(read_grants) => read_grants,
        Err(refusal) => {
            return Some(Ok(ApplyReply::err(ManageClusterResult::from(refusal))));
        }
    };
    Some(users.import_users(
        ImportUsersRequest {
            users: step.users,
            read_grants,
        },
        IggyTimestamp::from(header.timestamp),
        ApplyContext::from(header),
    ))
}

/// The read-grant index of a user with `permissions`, `None` without stream
/// grants. A grant must name a stream and topic the catalog holds, because
/// the catalog step installed them first.
fn read_grants(
    streams: &StreamsInner,
    permissions: Option<&WirePermissions>,
) -> Result<Option<Arc<GrantsByCreation>>, ImportRefusal> {
    let Some(permissions) = permissions.filter(|permissions| !permissions.streams.is_empty())
    else {
        return Ok(None);
    };
    for grant in &permissions.streams {
        let stream = streams
            .items
            .get(grant.stream_id as usize)
            .ok_or(ImportRefusal::MissingParent)?;
        if grant
            .topics
            .iter()
            .any(|topic| !stream.topics.contains(topic.topic_id as usize))
        {
            return Err(ImportRefusal::MissingParent);
        }
    }
    Ok(Some(Arc::new(GrantsByCreation::from_catalog(
        &Permissions::from(permissions.clone()),
        streams,
    ))))
}

/// The positions in `users` of the users the step installs: those not
/// installed yet. Refuses the whole step when one user cannot take its slot.
fn fresh_users(state: &UsersInner, users: &[WireImportUser]) -> Result<Vec<usize>, ImportRefusal> {
    let mut names = BTreeSet::new();
    let mut previous = None;
    let mut fresh = Vec::with_capacity(users.len());
    for (index, imported) in users.iter().enumerate() {
        let user_id = imported.user_id;
        let username = imported.user.username.as_str();
        if previous.is_some_and(|previous| previous >= user_id) || !names.insert(username) {
            return Err(ImportRefusal::Malformed);
        }
        previous = Some(user_id);
        if user_id == DEFAULT_ROOT_USER_ID {
            return Err(ImportRefusal::Occupied);
        }
        if !(MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&username.len())
            || UserStatus::from_code(imported.user.status).is_err()
            || imported.user.password.is_empty()
            || !imported.user.options.is_empty()
        {
            return Err(ImportRefusal::Malformed);
        }
        if let Some(held) = state.items.get(user_id as usize) {
            if !holds(held, imported) {
                return Err(ImportRefusal::Occupied);
            }
            continue;
        }
        if state.index.contains_key(username) {
            return Err(ImportRefusal::DuplicateName);
        }
        let slot = user_id as usize;
        let occupied_below = state.items.len() - state.items.iter_from(slot).count() + fresh.len();
        if slot.saturating_sub(occupied_below) > MAX_IMPORT_SLOT_GAP {
            return Err(ImportRefusal::SparseSlot);
        }
        fresh.push(index);
    }
    Ok(fresh)
}

/// Whether `held` matches the imported credentials, status and grants.
fn holds(held: &User, imported: &WireImportUser) -> bool {
    *held.username == *imported.user.username.as_str()
        && *held.password_hash == *imported.user.password
        && held.status.as_code() == imported.user.status
        && held.permissions.as_deref()
            == imported
                .user
                .permissions
                .clone()
                .map(Permissions::from)
                .as_ref()
}

/// Insert `imported` at its id, as `CreateUser` inserts at the lowest free
/// one. `fresh_users` checked the slot, the name and the options.
fn install_user(
    state: &mut UsersInner,
    imported: &WireImportUser,
    read_grants: Option<Arc<GrantsByCreation>>,
    timestamp: IggyTimestamp,
) -> Option<AppliedChange> {
    let user_id: UserId = imported.user_id;
    let id = user_id as usize;
    let request = &imported.user;
    let username: Arc<str> = Arc::from(request.username.as_str());
    let user = User {
        id: user_id,
        username: Arc::clone(&username),
        password_hash: Arc::from(request.password.as_str()),
        status: UserStatus::from_code(request.status).unwrap_or_default(),
        created_at: timestamp,
        access_revision: state.apply_context.metadata_op,
        permissions: request
            .permissions
            .clone()
            .map(|permissions| Arc::new(Permissions::from(permissions))),
        options: ResourceOptions::new(),
    };
    if !state.items.insert_at(id, user) {
        return None;
    }
    let _: bool = state.created_index.insert((timestamp.as_micros(), id));
    let _: Option<UserId> = state.index.insert(username, user_id);
    state.remove_personal_access_tokens(user_id);
    let _: Option<AHashMap<Arc<str>, PersonalAccessToken>> = state
        .personal_access_tokens
        .insert(user_id, AHashMap::default());
    let permissions = state.permissions_of(id);
    state
        .permissioner
        .init_permissions_for_user(user_id, permissions);
    if let Some(read_grants) = read_grants {
        let _: Option<Arc<GrantsByCreation>> =
            state.grants_by_creation.insert(user_id, read_grants);
    }
    let body = state.items.get(id).and_then(user_body)?;
    Some(AppliedChange::new(
        &WireMetadataChange::UserCreated(body),
        change_actor(&state.apply_context),
    ))
}

#[cfg(test)]
mod tests;
