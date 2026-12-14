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
    /// Checks that `user_id` may read the stream: the global `read_streams` or
    /// `manage_streams` grant, or the stream `read_stream` or `manage_stream`
    /// grant.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` read the stream.
    pub fn get_stream(&self, user_id: u32, stream_id: usize) -> Result<(), IggyError> {
        self.read_grants(user_id, stream_id)
            .reads_stream()
            .then_some(())
            .ok_or(IggyError::Unauthorized)
    }

    /// Checks that `user_id` may create a stream: the global `manage_streams`
    /// grant.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when `user_id` lacks the global `manage_streams` grant.
    pub fn create_stream(&self, user_id: u32) -> Result<(), IggyError> {
        if let Some(global_permissions) = self.users_permissions.get(&user_id)
            && global_permissions.manage_streams
        {
            return Ok(());
        }

        Err(IggyError::Unauthorized)
    }

    /// Checks that `user_id` may update the stream: the global
    /// `manage_streams` or the stream `manage_stream` grant.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` manage the stream.
    pub fn update_stream(&self, user_id: u32, stream_id: usize) -> Result<(), IggyError> {
        self.manage_stream(user_id, stream_id)
    }

    /// Checks that `user_id` may delete the stream: the global
    /// `manage_streams` or the stream `manage_stream` grant.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` manage the stream.
    pub fn delete_stream(&self, user_id: u32, stream_id: usize) -> Result<(), IggyError> {
        self.manage_stream(user_id, stream_id)
    }

    fn manage_stream(&self, user_id: u32, stream_id: usize) -> Result<(), IggyError> {
        if let Some(global_permissions) = self.users_permissions.get(&user_id)
            && global_permissions.manage_streams
        {
            return Ok(());
        }

        if let Some(stream_permissions) = self.users_streams_permissions.get(&(user_id, stream_id))
            && stream_permissions.manage_stream
        {
            return Ok(());
        }

        Err(IggyError::Unauthorized)
    }
}
