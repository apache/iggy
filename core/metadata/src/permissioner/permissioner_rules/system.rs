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

use crate::permissioner::Permissioner;
use iggy_common::IggyError;

impl Permissioner {
    /// Checks that `user_id` may read the server stats.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` has neither the global `read_servers` nor
    /// the global `manage_servers` grant.
    pub fn get_stats(&self, user_id: u32) -> Result<(), IggyError> {
        self.get_server_info(user_id)
    }

    /// Checks that `user_id` may list the connected clients.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` has neither the global `read_servers` nor
    /// the global `manage_servers` grant.
    pub fn get_clients(&self, user_id: u32) -> Result<(), IggyError> {
        self.get_server_info(user_id)
    }

    /// Checks that `user_id` may read one connected client.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` has neither the global `read_servers` nor
    /// the global `manage_servers` grant.
    pub fn get_client(&self, user_id: u32) -> Result<(), IggyError> {
        self.get_server_info(user_id)
    }

    /// The archive carries raw server logs and host diagnostics, so read-only
    /// server access is not enough.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` lacks the global `manage_servers` grant.
    pub fn get_snapshot(&self, user_id: u32) -> Result<(), IggyError> {
        self.manage_servers(user_id)
    }

    /// The feed exposes deployment-wide state, sessions included, so it takes
    /// the gate of the snapshot whatever groups the caller selects.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` lacks the global `manage_servers` grant.
    pub fn get_metadata_changes(&self, user_id: u32) -> Result<(), IggyError> {
        self.manage_servers(user_id)
    }

    /// A retirement stops this cluster from following a datacenter for
    /// good, so only a user who manages the servers may ask for it.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` lacks the global `manage_servers` grant.
    pub fn retire_geo_origin(&self, user_id: u32) -> Result<(), IggyError> {
        self.manage_servers(user_id)
    }

    /// Reachability and learner progress are deployment-wide, like the change feed.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` lacks the global `manage_servers` grant.
    pub fn get_cluster_members(&self, user_id: u32) -> Result<(), IggyError> {
        self.manage_servers(user_id)
    }

    /// Checks that `user_id` may read the state of a cluster operation.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` lacks the global `manage_servers` grant.
    pub fn get_cluster_operation(&self, user_id: u32) -> Result<(), IggyError> {
        self.manage_servers(user_id)
    }

    /// An admission lets a new machine join the cluster.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` lacks the global `manage_servers` grant.
    pub fn manage_cluster(&self, user_id: u32) -> Result<(), IggyError> {
        self.manage_servers(user_id)
    }

    fn get_server_info(&self, user_id: u32) -> Result<(), IggyError> {
        if let Some(global_permissions) = self.users_permissions.get(&user_id)
            && (global_permissions.manage_servers || global_permissions.read_servers)
        {
            return Ok(());
        }

        Err(IggyError::Unauthorized)
    }

    fn manage_servers(&self, user_id: u32) -> Result<(), IggyError> {
        if let Some(global_permissions) = self.users_permissions.get(&user_id)
            && global_permissions.manage_servers
        {
            return Ok(());
        }

        Err(IggyError::Unauthorized)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::{GlobalPermissions, Permissions};

    const USER_ID: u32 = 7;

    type ClusterRule = fn(&Permissioner, u32) -> Result<(), IggyError>;

    #[test]
    fn given_read_servers_only_when_requesting_a_snapshot_should_be_unauthorized() {
        let permissioner = permissioner_with(GlobalPermissions {
            read_servers: true,
            ..GlobalPermissions::default()
        });

        assert!(matches!(
            permissioner.get_snapshot(USER_ID),
            Err(IggyError::Unauthorized)
        ));
        permissioner
            .get_stats(USER_ID)
            .expect("read_servers still reads stats");
        permissioner
            .get_clients(USER_ID)
            .expect("read_servers still lists clients");
    }

    #[test]
    fn given_manage_servers_when_requesting_a_snapshot_should_be_allowed() {
        let permissioner = permissioner_with(GlobalPermissions {
            manage_servers: true,
            ..GlobalPermissions::default()
        });

        permissioner
            .get_snapshot(USER_ID)
            .expect("manage_servers grants the snapshot");
    }

    #[test]
    fn given_no_server_permission_when_requesting_a_snapshot_should_be_unauthorized() {
        let permissioner = permissioner_with(GlobalPermissions::default());

        assert!(matches!(
            permissioner.get_snapshot(USER_ID),
            Err(IggyError::Unauthorized)
        ));
    }

    #[test]
    fn given_read_grants_without_manage_servers_when_reading_metadata_changes_should_be_unauthorized()
     {
        let permissioner = permissioner_with(GlobalPermissions {
            read_servers: true,
            read_streams: true,
            read_topics: true,
            read_users: true,
            manage_streams: true,
            manage_users: true,
            ..GlobalPermissions::default()
        });

        assert!(matches!(
            permissioner.get_metadata_changes(USER_ID),
            Err(IggyError::Unauthorized)
        ));
    }

    #[test]
    fn given_manage_servers_when_reading_metadata_changes_should_be_allowed() {
        let permissioner = permissioner_with(GlobalPermissions {
            manage_servers: true,
            ..GlobalPermissions::default()
        });

        permissioner
            .get_metadata_changes(USER_ID)
            .expect("manage_servers grants the feed");
    }

    #[test]
    fn given_only_manage_servers_when_retiring_a_geo_origin_should_be_allowed() {
        let managing = permissioner_with(GlobalPermissions {
            manage_servers: true,
            ..GlobalPermissions::default()
        });
        let reading = permissioner_with(GlobalPermissions {
            read_servers: true,
            manage_streams: true,
            ..GlobalPermissions::default()
        });

        managing
            .retire_geo_origin(USER_ID)
            .expect("manage_servers retires an origin");
        assert!(matches!(
            reading.retire_geo_origin(USER_ID),
            Err(IggyError::Unauthorized)
        ));
    }

    #[test]
    fn given_only_read_servers_when_reading_or_managing_the_cluster_should_be_refused() {
        let managing = permissioner_with(GlobalPermissions {
            manage_servers: true,
            ..GlobalPermissions::default()
        });
        let reading = permissioner_with(GlobalPermissions {
            read_servers: true,
            manage_streams: true,
            manage_users: true,
            ..GlobalPermissions::default()
        });
        let rules: [ClusterRule; 3] = [
            Permissioner::get_cluster_members,
            Permissioner::get_cluster_operation,
            Permissioner::manage_cluster,
        ];
        for rule in rules {
            rule(&managing, USER_ID).expect("manage_servers manages the cluster");
            assert!(matches!(
                rule(&reading, USER_ID),
                Err(IggyError::Unauthorized)
            ));
        }
    }

    fn permissioner_with(global: GlobalPermissions) -> Permissioner {
        let mut permissioner = Permissioner::new();
        permissioner.init_permissions_for_user(
            USER_ID,
            Some(Permissions {
                global,
                streams: None,
            }),
        );
        permissioner
    }
}
