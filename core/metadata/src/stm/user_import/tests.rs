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

use super::*;
use iggy_binary_protocol::primitives::permissions::WireGlobalPermissions;
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, WireImportUser, WireImportUsers,
};
use iggy_binary_protocol::requests::users::CreateUserRequest;
use iggy_binary_protocol::{Command, WireEncode, WireName, WireOptions};
use iggy_common::TopicCreateOptions;
use server_common::iobuf::Owned;

const ROOT_HASH: &str = "root-hash";
const METADATA_OP: u64 = 9;

#[test]
fn given_users_at_sparse_ids_when_importing_should_install_each_at_its_id() {
    let users = users();
    let step = [
        imported(3, "auditor", "hash-a", UserStatus::Active, None),
        imported(
            8,
            "operator",
            "hash-b",
            UserStatus::Inactive,
            Some(reader()),
        ),
    ];

    let reply = import(&users, &step);

    assert_eq!(reply.code, 0);
    assert_eq!(reply.changes.len(), 2);
    let installed = users.read(|inner| {
        inner
            .items
            .iter()
            .filter(|(id, _)| *id != 0)
            .map(|(id, user)| {
                (
                    id,
                    user.id,
                    user.username.to_string(),
                    user.password_hash.to_string(),
                    user.status,
                    user.permissions.as_deref().cloned(),
                    user.access_revision,
                )
            })
            .collect::<Vec<_>>()
    });
    assert_eq!(
        installed,
        vec![
            (
                3,
                3,
                "auditor".to_owned(),
                "hash-a".to_owned(),
                UserStatus::Active,
                None,
                METADATA_OP
            ),
            (
                8,
                8,
                "operator".to_owned(),
                "hash-b".to_owned(),
                UserStatus::Inactive,
                Some(Permissions::from(reader())),
                METADATA_OP
            ),
        ]
    );
    let () = users.read(|inner| {
        assert_eq!(inner.index.get("operator"), Some(&8));
        assert_eq!(inner.index.get("iggy"), Some(&0));
        assert!(inner.permissioner.get_stats(8).is_err());
        assert!(inner.permissioner.get_stream(8, 1).is_ok());
        assert!(inner.permissioner.get_stream(3, 1).is_err());
        assert_eq!(inner.items.vacant_key(), 1);
    });
}

#[test]
fn given_an_installed_step_when_sending_it_again_should_change_nothing() {
    let users = users();
    let step = [imported(
        4,
        "auditor",
        "first-hash",
        UserStatus::Active,
        None,
    )];
    assert_eq!(import(&users, &step).code, 0);

    let resent = [imported(
        4,
        "auditor",
        "second-hash",
        UserStatus::Active,
        None,
    )];
    let refused = import(&users, &resent);
    assert_eq!(
        refused.code,
        ApplyReply::err(ManageClusterResult::RequestMismatch).code
    );
    let reply = import(&users, &step);

    assert_eq!(reply.code, 0);
    assert_eq!(reply.changes, Vec::new());
    assert_eq!(
        users.read(|inner| inner
            .items
            .get(4)
            .map(|user| user.password_hash.to_string())),
        Some("first-hash".to_owned())
    );
}

#[test]
fn given_an_installed_user_when_retrying_with_options_should_refuse_the_step() {
    let users = users();
    let mut step = [imported(4, "auditor", "hash", UserStatus::Active, None)];
    assert_eq!(import(&users, &step).code, 0);
    step[0].user.options = TopicCreateOptions {
        replication_factor: Some(3),
        ..TopicCreateOptions::default()
    }
    .to_wire()
    .unwrap();
    let refused = import(&users, &step);
    assert_eq!(
        refused.code,
        ApplyReply::err(ManageClusterResult::InvalidCommand).code
    );
    assert_eq!(refused.changes, Vec::new());
}

#[test]
fn given_a_step_that_conflicts_with_a_held_slot_or_name_when_importing_should_install_nothing() {
    let users = users();
    assert_eq!(
        import(
            &users,
            &[imported(4, "auditor", "hash", UserStatus::Active, None)]
        )
        .code,
        0
    );
    let conflicts = [
        (
            vec![imported(0, "source-root", "hash", UserStatus::Active, None)],
            ManageClusterResult::RequestMismatch,
        ),
        (
            vec![
                imported(2, "billing", "hash", UserStatus::Active, None),
                imported(4, "someone-else", "hash", UserStatus::Active, None),
            ],
            ManageClusterResult::RequestMismatch,
        ),
        (
            vec![
                imported(2, "billing", "hash", UserStatus::Active, None),
                imported(5, "auditor", "hash", UserStatus::Active, None),
            ],
            ManageClusterResult::RequestMismatch,
        ),
        (
            vec![imported(4, "auditor", "hash", UserStatus::Inactive, None)],
            ManageClusterResult::RequestMismatch,
        ),
        (
            vec![
                imported(6, "billing", "hash", UserStatus::Active, None),
                imported(2, "payments", "hash", UserStatus::Active, None),
            ],
            ManageClusterResult::InvalidCommand,
        ),
        (
            vec![imported(
                2 + u32::try_from(MAX_IMPORT_SLOT_GAP).expect("gap fits u32") + 1,
                "billing",
                "hash",
                UserStatus::Active,
                None,
            )],
            ManageClusterResult::InvalidCommand,
        ),
    ];

    for (step, expected) in conflicts {
        let reply = import(&users, &step);

        assert_eq!(reply.code, u32::from(expected), "{step:?}");
        assert_eq!(
            users.read(|inner| inner.items.iter().map(|(id, _)| id).collect::<Vec<_>>()),
            vec![0, 4],
            "{step:?}"
        );
    }
}

#[test]
fn given_no_closed_import_when_a_users_step_commits_should_refuse_it() {
    let users = users();
    let streams = Streams::default();
    let body = ManageClusterResolvedRequest {
        static_roster: 0b111,
        request: ManageClusterRequest {
            request_id: 1,
            expected_revision: 0,
            action: WireClusterAction::ImportCatalog(WireImportCatalog {
                operation_id: 1,
                generation: 1,
                step: WireImportStep::Users(WireImportUsers {
                    users: vec![imported(3, "auditor", "hash", UserStatus::Active, None)],
                }),
            }),
        },
    }
    .to_bytes();

    for user_id in [DEFAULT_ROOT_USER_ID, 5] {
        let reply = apply_user_import(
            &prepare(Operation::ManageClusterResolved, user_id, &body),
            &users,
            &streams,
        )
        .expect("a users step is applied here")
        .expect("a refusal commits");

        assert_eq!(
            reply.code,
            u32::from(if user_id == DEFAULT_ROOT_USER_ID {
                ManageClusterResult::OperationNotFound
            } else {
                ManageClusterResult::Unauthorized
            })
        );
    }
    assert!(
        apply_user_import(
            &prepare(Operation::CreateStream, DEFAULT_ROOT_USER_ID, &body),
            &users,
            &streams,
        )
        .is_none()
    );
    assert_eq!(users.read(|inner| inner.items.len()), 1);
}

fn users() -> Users {
    let users = Users::default();
    users.ensure_root_user("iggy", ROOT_HASH);
    users
}

fn import(users: &Users, step: &[WireImportUser]) -> ApplyReply {
    users
        .import_users(
            ImportUsersRequest {
                users: step.to_vec(),
                read_grants: vec![None; step.len()],
            },
            IggyTimestamp::from(1_000),
            ApplyContext {
                metadata_op: METADATA_OP,
                ..ApplyContext::default()
            },
        )
        .expect("the writer applies the step")
}

fn imported(
    user_id: u32,
    username: &str,
    password_hash: &str,
    status: UserStatus,
    permissions: Option<WirePermissions>,
) -> WireImportUser {
    WireImportUser {
        user_id,
        user: CreateUserRequest {
            username: WireName::new(username).expect("valid name"),
            password: password_hash.to_owned(),
            status: status.as_code(),
            permissions,
            options: WireOptions::empty(),
        },
    }
}

fn reader() -> WirePermissions {
    WirePermissions {
        global: WireGlobalPermissions {
            manage_servers: false,
            read_servers: false,
            manage_users: false,
            read_users: false,
            manage_streams: false,
            read_streams: true,
            manage_topics: false,
            read_topics: true,
            poll_messages: true,
            send_messages: false,
        },
        streams: Vec::new(),
    }
}

fn prepare(operation: Operation, user_id: u32, body: &[u8]) -> Message<PrepareHeader> {
    let header_size = size_of::<PrepareHeader>();
    let total = header_size + body.len();
    let mut buffer = Owned::<4096>::zeroed(total);
    {
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut buffer.as_mut_slice()[..header_size],
        );
        header.command = Command::Prepare;
        header.operation = operation;
        header.op = METADATA_OP;
        header.user_id = user_id;
        header.size = u32::try_from(total).expect("prepare fits u32");
    }
    buffer.as_mut_slice()[header_size..].copy_from_slice(body);
    Message::try_from(buffer).expect("a valid prepare")
}

#[test]
fn given_non_root_users_when_starting_an_import_should_leave_the_destination_open() {
    let users = users();
    let streams = Streams::default();
    let body = ManageClusterResolvedRequest {
        static_roster: 0b111,
        request: ManageClusterRequest {
            request_id: 1,
            expected_revision: 0,
            action: WireClusterAction::BeginImport {
                migration_id: 1,
                generation: 1,
                source_cluster: 2,
                manifest: [4; 32],
                verification_key: [5; 32],
            },
        },
    }
    .to_bytes();
    let request = prepare(
        Operation::ManageClusterResolved,
        DEFAULT_ROOT_USER_ID,
        &body,
    );
    assert!(apply_user_import(&request, &users, &streams).is_none());
    assert_eq!(
        import(
            &users,
            &[imported(7, "existing", "hash", UserStatus::Active, None)]
        )
        .code,
        0
    );
    let response = apply_user_import(&request, &users, &streams)
        .expect("refusal")
        .expect("reply");
    assert_eq!(
        response.code,
        u32::from(ManageClusterResult::ImportNotEmpty)
    );
    assert!(streams.read(|state| state.cluster.migration.is_empty()));
}

#[test]
fn given_two_fresh_users_when_importing_together_should_match_sequential_vacancy_checks() {
    let gap = u32::try_from(MAX_IMPORT_SLOT_GAP).unwrap();
    for first in [gap, gap + 1, gap + 2] {
        let together = users();
        let split = users();
        let step = [
            imported(first, "auditor", "hash", UserStatus::Active, None),
            imported(
                first + 1,
                "operator",
                "hash",
                UserStatus::Inactive,
                Some(reader()),
            ),
        ];
        let reply = import(&together, &step);
        let first_reply = import(&split, &step[..1]);
        assert_eq!(reply.code, first_reply.code, "first id {first}");
        if first <= gap + 1 {
            assert_eq!(reply.code, 0);
            assert_eq!(reply.changes.len(), 2);
            assert_eq!(import(&together, &step).changes.len(), 0);
            assert_eq!(import(&split, &step).changes.len(), 1);
            assert_eq!(split.read(|inner| inner.items.len()), 3);
            assert_eq!(split.read(|inner| inner.items.vacant_key()), 1);
        } else {
            assert_eq!(reply.code, u32::from(ManageClusterResult::InvalidCommand));
            assert_eq!(together.read(|inner| inner.items.len()), 1);
        }
    }
}

#[test]
fn given_sparse_or_duplicate_users_when_importing_should_refuse_the_whole_batch() {
    let gap = u32::try_from(MAX_IMPORT_SLOT_GAP).unwrap();
    let users = users();
    let lower = imported(1, "auditor", "hash", UserStatus::Active, None);
    for other in [
        imported(gap + 3, "operator", "hash", UserStatus::Active, None),
        imported(1, "operator", "hash", UserStatus::Active, None),
        imported(2, "auditor", "hash", UserStatus::Active, None),
    ] {
        let reply = import(&users, &[lower.clone(), other]);
        assert_eq!(reply.code, u32::from(ManageClusterResult::InvalidCommand));
        assert_eq!(users.read(|inner| inner.items.len()), 1);
    }
    let higher = imported(gap + 1, "operator", "hash", UserStatus::Active, None);
    assert_eq!(import(&users, std::slice::from_ref(&higher)).code, 0);
    assert_eq!(import(&users, &[lower, higher]).changes.len(), 1);
    let far = imported(gap + 4, "finance", "hash", UserStatus::Active, None);
    assert_eq!(
        import(&users, &[far]).code,
        u32::from(ManageClusterResult::InvalidCommand)
    );
}

#[test]
fn given_changed_user_options_when_beginning_export_should_refuse_before_capture() {
    let legacy = WireClusterAction::BeginMigration {
        verifier: None,
        migration_id: 1,
        generation: 1,
        target_cluster: 2,
    };
    let untrimmed = WireClusterAction::BeginUntrimmedMigration {
        verifier: None,
        migration_id: 1,
        generation: 1,
        target_cluster: 2,
    };
    for action in [legacy, untrimmed] {
        refuse_changed_user_options(action);
    }
}

fn refuse_changed_user_options(action: WireClusterAction) {
    let streams = Streams::default();
    let body = ManageClusterResolvedRequest {
        static_roster: 0b111,
        request: ManageClusterRequest {
            request_id: 1,
            expected_revision: 0,
            action,
        },
    }
    .to_bytes();
    let request = prepare(
        Operation::ManageClusterResolved,
        DEFAULT_ROOT_USER_ID,
        &body,
    );
    assert!(apply_user_import(&request, &users(), &streams).is_none());
    for status in [UserStatus::Active, UserStatus::Inactive] {
        let mut inner = UsersInner::new();
        let mut user = imported(0, "source", "hash", status, None).user;
        user.options = TopicCreateOptions {
            replication_factor: Some(3),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap();
        assert_eq!(
            StateHandler::apply(&user, &mut inner, IggyTimestamp::from(1_000)).code,
            0
        );
        assert!(
            inner
                .items
                .iter()
                .any(|(_, stored)| !stored.options.is_empty())
        );
        let users = Users::from(inner);
        let result = apply_user_import(&request, &users, &streams)
            .expect("the exporter cannot transfer the stored options")
            .expect("refusal");
        assert_eq!(
            result.code,
            u32::from(ManageClusterResult::MigrationUnsupportedProfile)
        );
        assert!(streams.read(|state| state.cluster.migration.is_empty()));
    }
}
