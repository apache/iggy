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

/// `CreatePartitions`, code 402.
pub mod create_partitions;
/// `CreatePartitionsWithAssignments`, operation 65: a `CreatePartitions` request with the
/// assignments that the metadata primary chose. No client sends it.
pub mod create_partitions_with_assignments;
/// `DeletePartitions`, code 403.
pub mod delete_partitions;
/// `GetPartitionEnd`, code 406: where the log of one partition ends.
pub mod get_partition_end;
/// `GetPartitions`, code 404: one page of the partitions of a topic.
pub mod get_partitions;
/// `GetShadowPartition`, code 405: where a cluster holds the linked shadow of one partition.
pub mod get_shadow_partition;
/// `InstallConsumerGroupOwner`, operation 167: a partition fence that names the owner of a
/// consumer group partition. No client sends it.
pub mod install_consumer_group_owner;
/// `RetireConsumerGroupOwners`, operation 169: the live consumer group catalog that retires the
/// fences of deleted groups. No client sends it.
pub mod retire_consumer_group_owners;
/// `TransitionPartitionHistory`, operation 168: the terminal fence of a partition incarnation
/// that metadata deletes. No client sends it.
pub mod transition_partition_history;

pub use crate::primitives::partition_assignment::CreatedPartitionAssignment;
pub use create_partitions::CreatePartitionsRequest;
pub use create_partitions_with_assignments::CreatePartitionsWithAssignmentsRequest;
pub use delete_partitions::DeletePartitionsRequest;
pub use get_partition_end::GetPartitionEndRequest;
pub use get_partitions::GetPartitionsRequest;
pub use get_shadow_partition::GetShadowPartitionRequest;
pub use install_consumer_group_owner::InstallConsumerGroupOwnerRequest;
pub use retire_consumer_group_owners::RetireConsumerGroupOwnersRequest;
pub use transition_partition_history::TransitionPartitionHistoryRequest;
