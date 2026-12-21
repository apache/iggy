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

//! Workload-emittable server commands. Variant order is part of the
//! determinism contract; the first three positions lock the hash baseline.
//! Append only; never reorder or insert.
//!
//! Removing a variant changes the op trace, so pinned seeds need a re-scan.

use strum::{EnumCount, EnumIter};

/// A server command that the workload samples. Its discriminant indexes the
/// per-action weight and counter arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, EnumCount, EnumIter)]
#[repr(u8)]
pub enum Action {
    // DO NOT REORDER (hash baseline depends on these indices).
    /// Create a stream with a fresh name, or with a live name for `NameAlreadyExists`.
    CreateStream,
    /// Send a batch of messages to a live partition.
    SendMessages,
    /// Store an offset as a consumer or a group, within the committed messages of a
    /// live partition.
    StoreConsumerOffset,
    /// Delete a live stream, or a name never created for `StreamNotFound`.
    DeleteStream,
    /// Rename a live stream to a fresh name, or target a fabricated stream for
    /// `StreamNotFound`.
    UpdateStream,
    /// Create a topic under a live stream, or target a fabricated stream or a live
    /// topic name for the refusals.
    CreateTopic,
    /// Rename a live topic and sometimes set its options, or target a fabricated
    /// stream or topic for the refusals.
    UpdateTopic,
    /// Delete a live topic, or target a fabricated stream or topic for the
    /// refusals.
    DeleteTopic,
    /// Add partitions to a live topic, or target a fabricated stream or topic for
    /// the refusals.
    CreatePartitions,
    /// Remove partitions from a live topic, up to its count or one past it for
    /// `InvalidPartitionsCount`, or target a fabricated stream or topic.
    DeletePartitions,
    /// Delete segments of a partition. Sampling returns nothing: the shadow cannot
    /// route the request to a partition yet.
    DeleteSegments,
    /// Create a consumer group under a live topic, or target a fabricated parent or
    /// a live group name for the refusals.
    CreateConsumerGroup,
    /// Delete a live consumer group, or target a fabricated stream, topic or group
    /// for the refusals.
    DeleteConsumerGroup,
    /// Create an active user with a fresh name, or with a live name for
    /// `UserAlreadyExists`.
    CreateUser,
    /// Rename a live user and set it active or inactive, or target a fabricated user
    /// for `UserNotFound`.
    UpdateUser,
    /// Delete a live user, or a fabricated one for `UserNotFound`.
    DeleteUser,
    /// Rotate the password of a live user, or target a fabricated user for
    /// `UserNotFound`.
    ChangePassword,
    /// Update the permissions of a live user, with no permissions payload, or target
    /// a fabricated user for `UserNotFound`.
    UpdatePermissions,
    /// Create a token that never expires, with a fresh name or a live one for
    /// `AlreadyExists`.
    CreatePersonalAccessToken,
    /// Delete a live token, or a fabricated name for `NotFound`.
    DeletePersonalAccessToken,
    /// Delete the stored offset of a consumer or a group on a live partition.
    DeleteConsumerOffset,
    /// Delete a live fixture topic, or create a deleted one again under its seeded
    /// names, so its partitions keep their ids under a new incarnation.
    ReplaceFixtureTopic,
    /// Join the consumer group of a fixture topic, or create it again after a
    /// replacement dropped it.
    JoinFixtureGroup,
    /// Leave the consumer group of a fixture topic.
    LeaveFixtureGroup,
    /// Store a group offset with an owner token captured before the owner changed.
    /// The partition must refuse it.
    StoreStaleOwnerOffset,
    /// Poll from an offset as a consumer, or as the fixture group on a fixture
    /// partition. The readback checks what the reply serves.
    PollMessages,
    /// Create a stream that carries a wrapped client stream key, with a fresh name
    /// or a live one for `NameAlreadyExists`.
    CreateKeyedStream,
    /// A membership, placement, partition move or cancellation request.
    ManageCluster,
}

// Lock the discriminants of the first three variants. Inserting a new variant before
// any of these (or reordering them) shifts every downstream discriminant
// and silently corrupts both indexing and the locked baseline.
const _: () = {
    assert!(Action::CreateStream as u8 == 0);
    assert!(Action::SendMessages as u8 == 1);
    assert!(Action::StoreConsumerOffset as u8 == 2);
};
