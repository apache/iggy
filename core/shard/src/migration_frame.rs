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

use crate::migration_import::{MigrationImportReply, MigrationImportStep};
use crate::{ConsumerAttachment, Sender};
use iggy_binary_protocol::requests::cluster::AttestMigrationRequest;
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use iggy_binary_protocol::{ReplyHeader, RoutedRequestHeader};
use iggy_common::IggyError;
use server_common::Message;
use server_common::sharding::IggyNamespace;

/// The challenge shard zero answers from the applied decision.
#[derive(Debug)]
pub struct Attestation {
    /// The user that requested the attestation.
    pub user_id: u32,
    /// The export and the challenge.
    pub request: AttestMigrationRequest,
    /// The channel for the answer.
    pub reply: Sender<Result<MigrationAttestationResponse, IggyError>>,
}

/// The step sent to the partition owner.
#[derive(Debug)]
pub struct PartitionImport {
    /// The destination partition.
    pub namespace: IggyNamespace,
    /// The step to execute.
    pub step: MigrationImportStep,
    /// The channel for the answer.
    pub reply: Sender<MigrationImportReply>,
}

/// A retry that can only read the partition's committed receipt.
#[derive(Debug)]
pub struct PartitionReceipt {
    pub(super) request: Message<RoutedRequestHeader>,
    pub(super) attachment: Option<ConsumerAttachment>,
    pub(super) reply: Sender<Result<Message<ReplyHeader>, IggyError>>,
}
