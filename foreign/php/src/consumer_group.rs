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

use std::sync::Arc;

use ext_php_rs::{php_class, php_impl};
use iggy::prelude::{
    ConsumerGroup as RustConsumerGroup, ConsumerGroupDetails as RustConsumerGroupDetails,
    ConsumerGroupMember as RustConsumerGroupMember,
};

/// One consumer group of a `ConsumerGroupsPage`.
#[php_class]
#[php(name = "Iggy\\ConsumerGroup")]
#[derive(Clone)]
pub struct ConsumerGroup {
    // The Rust type is not Clone, and each read of the page's items copies the group.
    inner: Arc<RustConsumerGroup>,
}

impl From<RustConsumerGroup> for ConsumerGroup {
    fn from(group: RustConsumerGroup) -> Self {
        Self {
            inner: Arc::new(group),
        }
    }
}

#[php_impl]
impl ConsumerGroup {
    #[php(getter)]
    pub fn id(&self) -> u32 {
        self.inner.id
    }

    #[php(getter)]
    pub fn name(&self) -> String {
        self.inner.name.clone()
    }

    #[php(getter, change_case = "snake_case")]
    pub fn partitions_count(&self) -> u32 {
        self.inner.partitions_count
    }

    #[php(getter, change_case = "snake_case")]
    pub fn members_count(&self) -> u32 {
        self.inner.members_count
    }
}

/// A consumer group with its members.
#[php_class]
#[php(name = "Iggy\\ConsumerGroupDetails")]
pub struct ConsumerGroupDetails {
    inner: RustConsumerGroupDetails,
}

impl From<RustConsumerGroupDetails> for ConsumerGroupDetails {
    fn from(inner: RustConsumerGroupDetails) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl ConsumerGroupDetails {
    #[php(getter)]
    pub const fn id(&self) -> u32 {
        self.inner.id
    }

    #[php(getter)]
    pub fn name(&self) -> String {
        self.inner.name.clone()
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn partitions_count(&self) -> u32 {
        self.inner.partitions_count
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn members_count(&self) -> u32 {
        self.inner.members_count
    }

    /// One `Iggy\ConsumerGroupMember` per member.
    ///
    /// The members are rebuilt on each getter call, so cache the array in PHP if you read it
    /// more than once.
    #[php(getter)]
    pub fn members(&self) -> Vec<ConsumerGroupMember> {
        self.inner
            .members
            .iter()
            .map(ConsumerGroupMember::from)
            .collect()
    }
}

/// One member of a `ConsumerGroupDetails`.
#[php_class]
#[php(name = "Iggy\\ConsumerGroupMember")]
pub struct ConsumerGroupMember {
    id: u32,
    partitions_count: u32,
    partitions: Vec<u32>,
}

impl From<&RustConsumerGroupMember> for ConsumerGroupMember {
    fn from(member: &RustConsumerGroupMember) -> Self {
        Self {
            id: member.id,
            partitions_count: member.partitions_count,
            partitions: member.partitions.clone(),
        }
    }
}

#[php_impl]
impl ConsumerGroupMember {
    #[php(getter)]
    pub const fn id(&self) -> u32 {
        self.id
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn partitions_count(&self) -> u32 {
        self.partitions_count
    }

    /// The ids of the partitions that the member reads.
    #[php(getter)]
    pub fn partitions(&self) -> Vec<u32> {
        self.partitions.clone()
    }
}
