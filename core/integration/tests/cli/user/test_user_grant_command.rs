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
    Client, GlobalPermissions, Permissions, StreamPermissions, TopicPermissions, UserCreateOptions,
    UserId, UserStatus,
};
use predicates::str::{contains, diff};
use serial_test::parallel;

use crate::cli::common::{
    CLAP_INDENT, IggyCmdCommand, IggyCmdTest, IggyCmdTestCase, TestHelpCmd, TestUserId,
    USAGE_PREFIX,
};
use crate::cli::user::common::{PermissionsTestArgs, create_grant_targets};

struct TestUserGrantCmd {
    username: String,
    current_permissions: Option<Permissions>,
    permissions: PermissionsTestArgs,
    using_identifier: TestUserId,
    expected_error: Option<&'static str>,
    user_id: Option<UserId>,
}

impl TestUserGrantCmd {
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
            expected_error: None,
            user_id: None,
        }
    }

    /// The CLI refuses the arguments, so the user keeps its permissions.
    fn refused(username: String, permissions: PermissionsTestArgs, error: &'static str) -> Self {
        let current_permissions = Some(Permissions {
            global: GlobalPermissions {
                read_streams: true,
                ..Default::default()
            },
            streams: None,
        });
        Self {
            expected_error: Some(error),
            permissions: PermissionsTestArgs {
                expected_permissions: current_permissions.clone(),
                ..permissions
            },
            ..Self::new(
                username,
                current_permissions,
                PermissionsTestArgs::default(),
                TestUserId::Named,
            )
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
impl IggyCmdTestCase for TestUserGrantCmd {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        create_grant_targets(client, self.current_permissions.as_ref()).await;
        create_grant_targets(client, self.permissions.expected_permissions.as_ref()).await;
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
            .arg("grant")
            .args(self.to_args())
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        if let Some(error) = self.expected_error {
            command_state.failure().stderr(contains(error));
            return;
        }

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
            "Executing grant permissions to user with ID: {user_id}\nPermissions for user with ID: {user_id} {result}\n"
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

struct TestUnknownUserCmd;

#[async_trait]
impl IggyCmdTestCase for TestUnknownUserCmd {
    async fn prepare_server_state(&mut self, _client: &dyn Client) {}

    fn get_command(&self) -> IggyCmdCommand {
        IggyCmdCommand::new()
            .arg("user")
            .arg("grant")
            .arg("nobody")
            .arg("-g")
            .arg("r_str")
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        command_state
            .failure()
            .stderr(contains("User with ID: nobody was not found"));
    }

    async fn verify_server_state(&self, _client: &dyn Client) {}
}

#[tokio::test]
#[parallel]
pub async fn should_be_successful() {
    let mut iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestUserGrantCmd::new(
            String::from("granted"),
            Some(Permissions {
                global: GlobalPermissions {
                    read_streams: true,
                    ..Default::default()
                },
                streams: Some(BTreeMap::from([(
                    1usize,
                    StreamPermissions {
                        poll_messages: true,
                        ..Default::default()
                    },
                )])),
            }),
            PermissionsTestArgs::new(
                Some(String::from("r_usr")),
                vec![String::from("1:s_msg"), String::from("2#1:s_msg")],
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
                                ..Default::default()
                            },
                        ),
                        (
                            2usize,
                            StreamPermissions {
                                topics: Some(BTreeMap::from([(
                                    1usize,
                                    TopicPermissions {
                                        send_messages: true,
                                        ..Default::default()
                                    },
                                )])),
                                ..Default::default()
                            },
                        ),
                    ])),
                }),
            ),
            TestUserId::Named,
        ))
        .await;
    iggy_cmd_test
        .execute_test(TestUserGrantCmd::new(
            String::from("nopermissions"),
            None,
            PermissionsTestArgs::new(
                Some(String::from("p_msg")),
                vec![],
                Some(Permissions {
                    global: GlobalPermissions {
                        poll_messages: true,
                        ..Default::default()
                    },
                    streams: None,
                }),
            ),
            TestUserId::Numeric,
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
        .execute_test(TestUserGrantCmd::new(
            String::from("alreadygranted"),
            unchanged.clone(),
            PermissionsTestArgs::new(Some(String::from("r_str")), vec![], unchanged),
            TestUserId::Named,
        ))
        .await;
}

#[tokio::test]
#[parallel]
pub async fn should_keep_permissions_when_refused() {
    let mut iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestUserGrantCmd::refused(
            String::from("granttopic"),
            PermissionsTestArgs::new(None, vec![String::from("1:p_msg#2")], None),
            "No permissions to grant for topic ID: 2 in stream ID: 1",
        ))
        .await;
    iggy_cmd_test
        .execute_test(TestUserGrantCmd::refused(
            String::from("missingstream"),
            PermissionsTestArgs::new(None, vec![String::from("42:p_msg")], None),
            "Problem updating permissions for user with ID: missingstream",
        ))
        .await;
}

#[tokio::test]
#[parallel]
pub async fn should_fail_for_unknown_user() {
    let mut iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test.setup().await;
    iggy_cmd_test.execute_test(TestUnknownUserCmd).await;
}

#[tokio::test]
#[parallel]
pub async fn should_help_match() {
    let iggy_cmd_test = IggyCmdTest::help_message();

    iggy_cmd_test
        .execute_test_for_help_command(&TestHelpCmd::new(
            vec!["user", "grant", "--help"],
            format!(
                r"Grant permissions to user with given ID

The user ID can be specified as either a username or an ID. The command
reads the current permissions of the user, adds the given ones and sends
the full set back. All other permissions of the user are kept.

The read and the write are two requests. Do not delete the user, or
streams and topics the user has permissions for, while the command runs.
IDs are reused, so the full set that is sent back can end up on a new
user, stream or topic that took the ID.

Examples:
 iggy user grant reader -g r_str,r_top
 iggy user grant 2 -s 1:p_msg,s_msg
 iggy user grant sender -s 3#1:s_msg#2:s_msg

{USAGE_PREFIX} user grant <--global-permissions <GLOBAL_PERMISSIONS>|--stream-permissions <STREAM_PERMISSIONS>> <USER_ID>

Arguments:
  <USER_ID>
          User ID to update
{CLAP_INDENT}
          The user ID can be specified as either a username or an ID

Options:
  -g, --global-permissions <GLOBAL_PERMISSIONS>
          Global permissions to grant
{CLAP_INDENT}
          Permissions are separated by comma, for example p_msg,s_msg.
{CLAP_INDENT}
          Available permissions (long and short versions): manage_servers / m_srv,
          read_servers / r_srv, manage_users / m_usr, read_users / r_usr,
          manage_streams / m_str, read_streams / r_str, manage_topics / m_top,
          read_topics / r_top, poll_messages / p_msg, send_messages / s_msg

  -s, --stream-permissions <STREAM_PERMISSIONS>
          Stream permissions to grant, repeatable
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
          and a topic ID without permissions (1#2) are rejected.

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
            vec!["user", "grant", "-h"],
            format!(
                r"Grant permissions to user with given ID

{USAGE_PREFIX} user grant <--global-permissions <GLOBAL_PERMISSIONS>|--stream-permissions <STREAM_PERMISSIONS>> <USER_ID>

Arguments:
  <USER_ID>  User ID to update

Options:
  -g, --global-permissions <GLOBAL_PERMISSIONS>  Global permissions to grant
  -s, --stream-permissions <STREAM_PERMISSIONS>  Stream permissions to grant, repeatable
  -h, --help                                     Print help (see more with '--help')
",
            ),
        ));
}
