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
    /// Checks that `user_id` may create a consumer group in the topic. It
    /// takes the read gate of the topic, [`Self::get_topic`].
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` read the topic.
    pub fn create_consumer_group(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.get_topic(user_id, stream_id, topic_id)
    }

    /// Checks that `user_id` may delete a consumer group of the topic. It
    /// takes the read gate of the topic, [`Self::get_topic`].
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` read the topic.
    pub fn delete_consumer_group(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.get_topic(user_id, stream_id, topic_id)
    }

    /// Checks that `user_id` may read a consumer group of the topic. It takes
    /// the read gate of the topic, [`Self::get_topic`].
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` read the topic.
    pub fn get_consumer_group(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.get_topic(user_id, stream_id, topic_id)
    }

    /// Checks that `user_id` may list the consumer groups of the topic. It
    /// takes the read gate of the topic, [`Self::get_topic`].
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` read the topic.
    pub fn get_consumer_groups(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.get_topic(user_id, stream_id, topic_id)
    }

    /// Checks that `user_id` may join a consumer group of the topic. It takes
    /// the read gate of the topic, [`Self::get_topic`].
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` read the topic.
    pub fn join_consumer_group(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.get_topic(user_id, stream_id, topic_id)
    }

    /// Checks that `user_id` may leave a consumer group of the topic. It takes
    /// the read gate of the topic, [`Self::get_topic`].
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` read the topic.
    pub fn leave_consumer_group(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.get_topic(user_id, stream_id, topic_id)
    }

    /// Creating or deleting a link group of a `geo_link` topic, or storing or
    /// deleting its offset, on top of the rule of the operation itself. Its
    /// offset holds the topic's retention for a peer that pulls it, so
    /// deleting it lets retention remove what the peer has not pulled, as
    /// deleting segments would.
    ///
    /// # Errors
    /// `IggyError::Unauthorized` when no grant lets `user_id` manage the topic.
    pub fn manage_link_group(
        &self,
        user_id: u32,
        stream_id: usize,
        topic_id: usize,
    ) -> Result<(), IggyError> {
        self.delete_segments(user_id, stream_id, topic_id)
    }
}
