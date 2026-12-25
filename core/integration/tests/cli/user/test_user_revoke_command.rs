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

use std::collections::BTreeMap;

use assert_cmd::assert::Assert;
use async_trait::async_trait;
use iggy::prelude::{
    Client, GlobalPermissions, Identifier, Permissions, StreamPermissions, TopicPermissions,
    UserCreateOptions, UserId, UserStatus,
};
use predicates::str::diff;
use serial_test::parallel;

use crate::cli::common::{
    CLAP_INDENT, IggyCmdCommand, IggyCmdTest, IggyCmdTestCase, TestHelpCmd, TestUserId,
    USAGE_PREFIX,
};
use crate::cli::user::common::{PermissionsTestArgs, create_grant_targets};

struct TestUserRevokeCmd {
    username: String,
    current_permissions: Option<Permissions>,
    permissions: PermissionsTestArgs,
    using_identifier: TestUserId,
    user_id: Option<UserId>,
}

impl TestUserRevokeCmd {
    const fn new(
        username: String,
        current_permissions: Option<Permissions>,
        permissions: PermissionsTestArgs,
        using_identifier: TestUserId,
    ) -> Self {
        Self {
            username,
            current_permissions,
            permissions,
            using_identifier,
            user_id: None,
        }
    }

    fn to_args(&self) -> Vec<String> {
        let mut args = match self.using_identifier {
            TestUserId::Named => vec![self.username.clone()],
            TestUserId::Numeric => {
                vec![format!("{}", self.user_id.unwrap())]
            }
        };

        args.extend(self.permissions.as_arg());

        args
    }
}

#[async_trait]
impl IggyCmdTestCase for TestUserRevokeCmd {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        create_grant_targets(client, self.current_permissions.as_ref()).await;
        let create_user = client
            .create_user(
                &self.username,
                "secret",
                UserStatus::Active,
                self.current_permissions.clone(),
                &UserCreateOptions::default(),
            )
            .await;
        assert!(create_user.is_ok());
        let user = client
            .get_user(&self.username.clone().try_into().unwrap())
            .await;
        assert!(user.is_ok());
        let user = user.unwrap().expect("User not found");
        self.user_id = Some(user.id);
    }

    fn get_command(&self) -> IggyCmdCommand {
        IggyCmdCommand::new()
            .arg("user")
            .arg("revoke")
            .args(self.to_args())
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let user_id = match self.using_identifier {
            TestUserId::Named => self.username.clone(),
            TestUserId::Numeric => format!("{}", self.user_id.unwrap()),
        };
        let result = if self.current_permissions == self.permissions.expected_permissions {
            "unchanged"
        } else {
            "updated"
        };
        let message = format!(
            "Executing revoke permissions from user with ID: {user_id}\nPermissions for user with ID: {user_id} {result}\n"
        );

        command_state.success().stdout(diff(message));
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        let user = client
            .get_user(&self.username.clone().try_into().unwrap())
            .await;
        assert!(user.is_ok());
        let user = user.unwrap().expect("User not found");
        assert_eq!(user.username, self.username);
        assert_eq!(
            user.permissions,
            self.permissions.expected_permissions.clone()
        );
    }
}

/// The only grant of the user was on a stream or topic that is deleted by now.
struct TestDeletedGrantCmd {
    username: &'static str,
    granted: StreamPermissions,
    deleted_topic: Option<u32>,
    /// What the server leaves after the delete.
    left: Permissions,
}

#[async_trait]
impl IggyCmdTestCase for TestDeletedGrantCmd {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        let permissions = Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(1usize, self.granted.clone())])),
        };
        create_grant_targets(client, Some(&permissions)).await;
        client
            .create_user(
                self.username,
                "secret",
                UserStatus::Active,
                Some(permissions),
                &UserCreateOptions::default(),
            )
            .await
            .unwrap();
        let stream = Identifier::numeric(1).unwrap();
        match self.deleted_topic {
            Some(topic_id) => client
                .delete_topic(&stream, &Identifier::numeric(topic_id).unwrap())
                .await
                .unwrap(),
            None => client.delete_stream(&stream).await.unwrap(),
        }
    }

    fn get_command(&self) -> IggyCmdCommand {
        IggyCmdCommand::new()
            .arg("user")
            .arg("revoke")
            .arg(self.username)
            .arg("-s")
            .arg(
                self.deleted_topic
                    .map_or_else(|| String::from("1"), |topic_id| format!("1#{topic_id}")),
            )
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let username = self.username;
        command_state.success().stdout(diff(format!(
            "Executing revoke permissions from user with ID: {username}\nPermissions for user with ID: {username} unchanged\n"
        )));
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        let user = client
            .get_user(&Identifier::named(self.username).unwrap())
            .await
            .unwrap()
            .expect("User not found");
        // Still the set that the delete left, so the command has not written `None` over it.
        assert_eq!(user.permissions.as_ref(), Some(&self.left));
    }
}

#[tokio::test]
#[parallel]
pub async fn should_be_successful() {
    let mut iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestUserRevokeCmd::new(
            String::from("revoked"),
            Some(Permissions {
                global: GlobalPermissions {
                    read_users: true,
                    read_streams: true,
                    ..Default::default()
                },
                streams: Some(BTreeMap::from([
                    (
                        1usize,
                        StreamPermissions {
                            poll_messages: true,
                            send_messages: true,
                            topics: Some(BTreeMap::from([
                                (
                                    2usize,
                                    TopicPermissions {
                                        poll_messages: true,
                                        send_messages: true,
                                        ..Default::default()
                                    },
                                ),
                                (3usize, send_topic()),
                            ])),
                            ..Default::default()
                        },
                    ),
                    (
                        4usize,
                        StreamPermissions {
                            read_stream: true,
                            topics: Some(BTreeMap::from([(1usize, send_topic())])),
                            ..Default::default()
                        },
                    ),
                ])),
            }),
            PermissionsTestArgs::new(
                Some(String::from("r_usr")),
                vec![String::from("1:s_msg#2:s_msg#3"), String::from("4")],
                Some(Permissions {
                    global: GlobalPermissions {
                        read_streams: true,
                        ..Default::default()
                    },
                    streams: Some(BTreeMap::from([(
                        1usize,
                        StreamPermissions {
                            poll_messages: true,
                            topics: Some(BTreeMap::from([(
                                2usize,
                                TopicPermissions {
                                    poll_messages: true,
                                    ..Default::default()
                                },
                            )])),
                            ..Default::default()
                        },
                    )])),
                }),
            ),
            TestUserId::Named,
        ))
        .await;
    iggy_cmd_test
        .execute_test(TestUserRevokeCmd::new(
            String::from("revokedall"),
            Some(Permissions {
                global: GlobalPermissions::default(),
                streams: Some(BTreeMap::from([(
                    1usize,
                    StreamPermissions {
                        topics: Some(BTreeMap::from([(2usize, send_topic())])),
                        ..Default::default()
                    },
                )])),
            }),
            PermissionsTestArgs::new(None, vec![String::from("1#2:s_msg")], None),
            TestUserId::Numeric,
        ))
        .await;
    iggy_cmd_test
        .execute_test(TestUserRevokeCmd::new(
            String::from("repeatedstream"),
            Some(Permissions {
                global: GlobalPermissions::default(),
                streams: Some(BTreeMap::from([(
                    1usize,
                    StreamPermissions {
                        read_stream: true,
                        poll_messages: true,
                        send_messages: true,
                        ..Default::default()
                    },
                )])),
            }),
            PermissionsTestArgs::new(
                None,
                vec![String::from("1:p_msg"), String::from("1:s_msg")],
                Some(Permissions {
                    global: GlobalPermissions::default(),
                    streams: Some(BTreeMap::from([(
                        1usize,
                        StreamPermissions {
                            read_stream: true,
                            ..Default::default()
                        },
                    )])),
                }),
            ),
            TestUserId::Named,
        ))
        .await;
    let unchanged = Some(Permissions {
        global: GlobalPermissions {
            read_streams: true,
            ..Default::default()
        },
        streams: None,
    });
    iggy_cmd_test
        .execute_test(TestUserRevokeCmd::new(
            String::from("unchanged"),
            unchanged.clone(),
            PermissionsTestArgs::new(None, vec![String::from("7:s_msg")], unchanged),
            TestUserId::Named,
        ))
        .await;
}

#[tokio::test]
#[parallel]
pub async fn should_report_unchanged_when_delete_left_empty_permissions() {
    let mut iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestDeletedGrantCmd {
            username: "deletedtopic",
            granted: StreamPermissions {
                topics: Some(BTreeMap::from([(2usize, send_topic())])),
                ..Default::default()
            },
            deleted_topic: Some(2),
            left: Permissions {
                global: GlobalPermissions::default(),
                streams: Some(BTreeMap::from([(1usize, StreamPermissions::default())])),
            },
        })
        .await;
    iggy_cmd_test
        .execute_test(TestDeletedGrantCmd {
            username: "deletedstream",
            granted: StreamPermissions {
                poll_messages: true,
                ..Default::default()
            },
            deleted_topic: None,
            left: Permissions::default(),
        })
        .await;
}

#[tokio::test]
#[parallel]
pub async fn should_help_match() {
    let iggy_cmd_test = IggyCmdTest::help_message();

    iggy_cmd_test
        .execute_test_for_help_command(&TestHelpCmd::new(
            vec!["user", "revoke", "--help"],
            format!(
                r"Revoke permissions from user with given ID

The user ID can be specified as either a username or an ID. The command
reads the current permissions of the user, removes the given ones and sends
the full set back. All other permissions of the user are kept.

A stream ID on its own (-s 1) removes all permissions of the user for the
stream and its topics, and a topic ID without permissions (-s 1#2) removes
only those for the topic.

The read and the write are two requests. Do not delete the user, or
streams and topics the user has permissions for, while the command runs.
IDs are reused, so the full set that is sent back can end up on a new
user, stream or topic that took the ID.

Examples:
 iggy user revoke reader -g r_str
 iggy user revoke 2 -s 1:s_msg
 iggy user revoke sender -s 3#2
 iggy user revoke sender -s 3

{USAGE_PREFIX} user revoke <--global-permissions <GLOBAL_PERMISSIONS>|--stream-permissions <STREAM_PERMISSIONS>> <USER_ID>

Arguments:
  <USER_ID>
          User ID to update
{CLAP_INDENT}
          The user ID can be specified as either a username or an ID

Options:
  -g, --global-permissions <GLOBAL_PERMISSIONS>
          Global permissions to revoke
{CLAP_INDENT}
          Permissions are separated by comma, for example p_msg,s_msg.
{CLAP_INDENT}
          Available permissions (long and short versions): manage_servers / m_srv,
          read_servers / r_srv, manage_users / m_usr, read_users / r_usr,
          manage_streams / m_str, read_streams / r_str, manage_topics / m_top,
          read_topics / r_top, poll_messages / p_msg, send_messages / s_msg

  -s, --stream-permissions <STREAM_PERMISSIONS>
          Stream permissions to revoke, repeatable
{CLAP_INDENT}
          Available stream permissions: manage_stream / m_str, read_stream / r_str,
          manage_topics / m_top, read_topics / r_top, poll_messages / p_msg,
          send_messages / s_msg
{CLAP_INDENT}
          Available topic permissions: manage_topic / m_top, read_topic / r_top,
          poll_messages / p_msg, send_messages / s_msg
{CLAP_INDENT}
          Format: STREAM_ID[:...]#TOPIC_ID[:...], where ... is permissions separated
          by comma. The topic part is optional and can be repeated.
{CLAP_INDENT}
          For example 1:p_msg or 3#1:s_msg. A stream ID on its own (1)
          removes all permissions for the stream and its topics, and a
          topic ID without permissions (1#2) only those for the topic.

  -h, --help
          Print help (see a summary with '-h')
",
            ),
        ));
}

#[tokio::test]
#[parallel]
pub async fn should_short_help_match() {
    let iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test
        .execute_test_for_help_command(&TestHelpCmd::new(
            vec!["user", "revoke", "-h"],
            format!(
                r"Revoke permissions from user with given ID

{USAGE_PREFIX} user revoke <--global-permissions <GLOBAL_PERMISSIONS>|--stream-permissions <STREAM_PERMISSIONS>> <USER_ID>

Arguments:
  <USER_ID>  User ID to update

Options:
  -g, --global-permissions <GLOBAL_PERMISSIONS>  Global permissions to revoke
  -s, --stream-permissions <STREAM_PERMISSIONS>  Stream permissions to revoke, repeatable
  -h, --help                                     Print help (see more with '--help')
",
            ),
        ));
}

fn send_topic() -> TopicPermissions {
    TopicPermissions {
        send_messages: true,
        ..Default::default()
    }
}
