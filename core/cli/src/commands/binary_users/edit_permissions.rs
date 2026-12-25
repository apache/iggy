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

use anyhow::{Context, bail};
use async_trait::async_trait;
use iggy_common::{
    Client, GlobalPermissions, Identifier, Permissions, StreamPermissions, TopicPermissions,
};
use tracing::{Level, event};

use crate::commands::cli_command::{CliCommand, PRINT_TARGET};

/// Whether `EditPermissionsCmd` adds or removes the given permissions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionsEdit {
    /// `iggy user grant`: adds the given permissions.
    Grant,
    /// `iggy user revoke`: removes the given permissions.
    Revoke,
}

/// Reads the permissions of a user, grants or revokes the given ones and
/// sends the full set back if it changed.
pub struct EditPermissionsCmd {
    edit: PermissionsEdit,
    user_id: Identifier,
    global: Option<GlobalPermissions>,
    streams: Vec<(usize, StreamPermissions)>,
}

impl EditPermissionsCmd {
    /// Creates the command that grants or revokes `global` and `streams` for the user `user_id`.
    #[must_use]
    pub const fn new(
        edit: PermissionsEdit,
        user_id: Identifier,
        global: Option<GlobalPermissions>,
        streams: Vec<(usize, StreamPermissions)>,
    ) -> Self {
        Self {
            edit,
            user_id,
            global,
            streams,
        }
    }

    fn apply(&self, current: Option<Permissions>) -> Option<Permissions> {
        match self.edit {
            PermissionsEdit::Grant => Some(grant(
                current.unwrap_or_default(),
                self.global.as_ref(),
                &self.streams,
            )),
            PermissionsEdit::Revoke => {
                current.and_then(|current| revoke(current, self.global.as_ref(), &self.streams))
            }
        }
    }
}

#[async_trait]
impl CliCommand for EditPermissionsCmd {
    fn explain(&self) -> String {
        match self.edit {
            PermissionsEdit::Grant => {
                format!("grant permissions to user with ID: {}", self.user_id)
            }
            PermissionsEdit::Revoke => {
                format!("revoke permissions from user with ID: {}", self.user_id)
            }
        }
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let Some(user) = client
            .get_user(&self.user_id)
            .await
            .with_context(|| format!("Problem getting user with ID: {}", self.user_id))?
        else {
            bail!("User with ID: {} was not found", self.user_id);
        };

        // The server can leave empty entries when it removes the grants of a deleted stream or topic.
        let current = user.permissions.and_then(without_empty_entries);
        let permissions = self.apply(current.clone());
        let result = if permissions == current {
            "unchanged"
        } else {
            // The name could belong to another user by now, so send the ID that was read.
            // The ID can be reused too if the user is deleted in between.
            client
                .update_permissions(&Identifier::numeric(user.id)?, permissions)
                .await
                .with_context(|| {
                    format!(
                        "Problem updating permissions for user with ID: {}",
                        self.user_id
                    )
                })?;
            "updated"
        };

        event!(target: PRINT_TARGET, Level::INFO,
            "Permissions for user with ID: {} {result}",
            self.user_id
        );

        Ok(())
    }
}

fn grant(
    mut permissions: Permissions,
    global: Option<&GlobalPermissions>,
    streams: &[(usize, StreamPermissions)],
) -> Permissions {
    if let Some(global) = global {
        let current = &mut permissions.global;
        current.manage_servers |= global.manage_servers;
        current.read_servers |= global.read_servers;
        current.manage_users |= global.manage_users;
        current.read_users |= global.read_users;
        current.manage_streams |= global.manage_streams;
        current.read_streams |= global.read_streams;
        current.manage_topics |= global.manage_topics;
        current.read_topics |= global.read_topics;
        current.poll_messages |= global.poll_messages;
        current.send_messages |= global.send_messages;
    }

    for (stream_id, stream) in streams {
        let current = permissions
            .streams
            .get_or_insert_with(BTreeMap::new)
            .entry(*stream_id)
            .or_default();
        current.manage_stream |= stream.manage_stream;
        current.read_stream |= stream.read_stream;
        current.manage_topics |= stream.manage_topics;
        current.read_topics |= stream.read_topics;
        current.poll_messages |= stream.poll_messages;
        current.send_messages |= stream.send_messages;

        for (topic_id, topic) in stream.topics.iter().flatten() {
            let current_topic = current
                .topics
                .get_or_insert_with(BTreeMap::new)
                .entry(*topic_id)
                .or_default();
            current_topic.manage_topic |= topic.manage_topic;
            current_topic.read_topic |= topic.read_topic;
            current_topic.poll_messages |= topic.poll_messages;
            current_topic.send_messages |= topic.send_messages;
        }
    }

    permissions
}

/// Returns `None` when nothing is left, the same as `user permissions` with no options.
fn revoke(
    mut permissions: Permissions,
    global: Option<&GlobalPermissions>,
    streams: &[(usize, StreamPermissions)],
) -> Option<Permissions> {
    if let Some(global) = global {
        let current = &mut permissions.global;
        current.manage_servers &= !global.manage_servers;
        current.read_servers &= !global.read_servers;
        current.manage_users &= !global.manage_users;
        current.read_users &= !global.read_users;
        current.manage_streams &= !global.manage_streams;
        current.read_streams &= !global.read_streams;
        current.manage_topics &= !global.manage_topics;
        current.read_topics &= !global.read_topics;
        current.poll_messages &= !global.poll_messages;
        current.send_messages &= !global.send_messages;
    }

    if let Some(current_streams) = permissions.streams.as_mut() {
        for (stream_id, stream) in streams {
            if *stream == StreamPermissions::default() {
                let _: Option<StreamPermissions> = current_streams.remove(stream_id);
                continue;
            }
            let Some(current) = current_streams.get_mut(stream_id) else {
                continue;
            };
            current.manage_stream &= !stream.manage_stream;
            current.read_stream &= !stream.read_stream;
            current.manage_topics &= !stream.manage_topics;
            current.read_topics &= !stream.read_topics;
            current.poll_messages &= !stream.poll_messages;
            current.send_messages &= !stream.send_messages;

            if let Some(current_topics) = current.topics.as_mut() {
                for (topic_id, topic) in stream.topics.iter().flatten() {
                    if *topic == TopicPermissions::default() {
                        let _: Option<TopicPermissions> = current_topics.remove(topic_id);
                        continue;
                    }
                    let Some(current_topic) = current_topics.get_mut(topic_id) else {
                        continue;
                    };
                    current_topic.manage_topic &= !topic.manage_topic;
                    current_topic.read_topic &= !topic.read_topic;
                    current_topic.poll_messages &= !topic.poll_messages;
                    current_topic.send_messages &= !topic.send_messages;
                }
            }
        }
    }

    without_empty_entries(permissions)
}

/// Drops the streams and topics that have no permissions, `None` when nothing is left.
fn without_empty_entries(mut permissions: Permissions) -> Option<Permissions> {
    if let Some(streams) = permissions.streams.as_mut() {
        for stream in streams.values_mut() {
            if let Some(topics) = stream.topics.as_mut() {
                topics.retain(|_, topic| *topic != TopicPermissions::default());
                if topics.is_empty() {
                    stream.topics = None;
                }
            }
        }
        streams.retain(|_, stream| *stream != StreamPermissions::default());
        if streams.is_empty() {
            permissions.streams = None;
        }
    }

    (permissions != Permissions::default()).then_some(permissions)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(poll_messages: bool, topics: &[(usize, TopicPermissions)]) -> StreamPermissions {
        StreamPermissions {
            poll_messages,
            topics: (!topics.is_empty()).then(|| topics.iter().cloned().collect()),
            ..Default::default()
        }
    }

    fn send_topic() -> TopicPermissions {
        TopicPermissions {
            send_messages: true,
            ..Default::default()
        }
    }

    fn poll_send_topic() -> TopicPermissions {
        TopicPermissions {
            poll_messages: true,
            send_messages: true,
            ..Default::default()
        }
    }

    fn permissions(read_users: bool, streams: &[(usize, StreamPermissions)]) -> Permissions {
        Permissions {
            global: GlobalPermissions {
                read_users,
                read_streams: true,
                ..Default::default()
            },
            streams: (!streams.is_empty()).then(|| streams.iter().cloned().collect()),
        }
    }

    fn read_users() -> GlobalPermissions {
        GlobalPermissions {
            read_users: true,
            ..Default::default()
        }
    }

    #[test]
    fn given_current_permissions_when_granting_should_add_given_ones() {
        let current = permissions(false, &[(1, stream(false, &[(2, send_topic())]))]);

        let granted = grant(
            current,
            Some(&read_users()),
            &[
                (1, stream(true, &[(3, send_topic())])),
                (4, stream(false, &[(1, poll_send_topic())])),
            ],
        );

        assert_eq!(
            granted,
            permissions(
                true,
                &[
                    (1, stream(true, &[(2, send_topic()), (3, send_topic())])),
                    (4, stream(false, &[(1, poll_send_topic())])),
                ]
            )
        );
    }

    #[test]
    fn given_same_stream_twice_when_granting_should_add_both() {
        let granted = grant(
            permissions(true, &[]),
            None,
            &[
                (1, stream(true, &[])),
                (1, stream(false, &[(2, send_topic())])),
            ],
        );

        assert_eq!(
            granted,
            permissions(true, &[(1, stream(true, &[(2, send_topic())]))])
        );
    }

    #[test]
    fn given_user_without_permissions_when_granting_should_start_from_empty_set() {
        let cmd = EditPermissionsCmd::new(
            PermissionsEdit::Grant,
            Identifier::numeric(2).unwrap(),
            Some(read_users()),
            vec![],
        );

        assert_eq!(
            cmd.apply(None),
            Some(Permissions {
                global: read_users(),
                streams: None,
            })
        );
    }

    #[test]
    fn given_current_permissions_when_revoking_should_clear_only_given_ones() {
        let current = permissions(
            true,
            &[(
                1,
                stream(true, &[(2, poll_send_topic()), (3, send_topic())]),
            )],
        );

        let revoked = revoke(
            current,
            Some(&read_users()),
            &[(1, stream(true, &[(2, send_topic())]))],
        );

        assert_eq!(
            revoked,
            Some(permissions(
                false,
                &[(
                    1,
                    stream(
                        false,
                        &[
                            (
                                2,
                                TopicPermissions {
                                    poll_messages: true,
                                    ..Default::default()
                                }
                            ),
                            (3, send_topic())
                        ]
                    )
                )]
            ))
        );
    }

    #[test]
    fn given_stream_id_on_its_own_when_revoking_should_drop_stream_with_topics() {
        let current = permissions(
            true,
            &[
                (1, stream(true, &[(2, send_topic())])),
                (5, stream(true, &[])),
            ],
        );

        let revoked = revoke(current, None, &[(1, StreamPermissions::default())]);

        assert_eq!(revoked, Some(permissions(true, &[(5, stream(true, &[]))])));
    }

    #[test]
    fn given_topic_id_without_permissions_when_revoking_should_drop_only_topic() {
        let current = permissions(
            true,
            &[(
                1,
                stream(true, &[(2, poll_send_topic()), (3, send_topic())]),
            )],
        );

        let revoked = revoke(
            current,
            None,
            &[(1, stream(false, &[(2, TopicPermissions::default())]))],
        );

        assert_eq!(
            revoked,
            Some(permissions(
                true,
                &[(1, stream(true, &[(3, send_topic())]))]
            ))
        );
    }

    #[test]
    fn given_entries_left_with_nothing_set_when_revoking_should_drop_them() {
        let current = permissions(true, &[(1, stream(true, &[(2, send_topic())]))]);

        let revoked = revoke(current, None, &[(1, stream(true, &[(2, send_topic())]))]);

        assert_eq!(revoked, Some(permissions(true, &[])));
    }

    #[test]
    fn given_empty_topic_entry_when_revoking_last_permission_should_drop_stream() {
        let current = permissions(
            true,
            &[(1, stream(true, &[(2, TopicPermissions::default())]))],
        );

        let revoked = revoke(current, None, &[(1, stream(true, &[]))]);

        assert_eq!(revoked, Some(permissions(true, &[])));
    }

    #[test]
    fn given_nothing_left_when_revoking_should_return_none() {
        let current = Permissions {
            global: read_users(),
            streams: Some(BTreeMap::from([(1, stream(true, &[]))])),
        };

        let revoked = revoke(
            current,
            Some(&read_users()),
            &[(1, StreamPermissions::default())],
        );

        assert_eq!(revoked, None);
    }

    #[test]
    fn given_streams_and_topics_user_does_not_have_when_revoking_should_ignore_them() {
        let current = permissions(true, &[(1, stream(true, &[(2, send_topic())]))]);

        let revoked = revoke(
            current.clone(),
            None,
            &[
                (7, StreamPermissions::default()),
                (8, stream(true, &[])),
                (1, stream(false, &[(9, send_topic())])),
            ],
        );

        assert_eq!(revoked, Some(current));
    }

    #[test]
    fn given_user_without_permissions_when_revoking_should_leave_none() {
        let cmd = EditPermissionsCmd::new(
            PermissionsEdit::Revoke,
            Identifier::numeric(2).unwrap(),
            Some(read_users()),
            vec![(1, StreamPermissions::default())],
        );

        assert_eq!(cmd.apply(None), None);
    }
}
