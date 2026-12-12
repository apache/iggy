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

/**
 * `Operation` values and classification, ported from
 * `core/binary_protocol/src/consensus/operation.rs` and the command table in
 * `core/binary_protocol/src/dispatch.rs`.
 */

import { COMMAND_CODE } from '../command.code.js';

/** `Operation` discriminants a client sends or receives. */
export const Operation = {
  Reserved: 0,
  Register: 1,
  NonReplicated: 2,
  Logout: 3,
  CreateTopicWithAssignments: 64,
  CreatePartitionsWithAssignments: 65,
  RemoveConsumerGroupMember: 66,
  CompleteConsumerGroupRevocation: 67,
  TruncatePartition: 68,
  FinalizeSession: 70,
  CompleteLifecycle: 71,
  UpdateStreamResolved: 72,
  UpdateTopicResolved: 73,
  UpdateUserResolved: 74,
  RewrapStreamKeys: 75,
  ShadowTopic: 76,
  ManageClusterResolved: 77,
  BindClusterNode: 78,
  ReportClusterTransition: 79,
  CreateStream: 128,
  // 129 was UpdateStream. Never reuse it.
  DeleteStream: 130,
  CreateTopic: 132,
  // 133 was UpdateTopic. Never reuse it.
  DeleteTopic: 134,
  CreatePartitions: 136,
  DeletePartitions: 137,
  DeleteSegments: 138,
  CreateConsumerGroup: 139,
  DeleteConsumerGroup: 140,
  CreateUser: 141,
  // 142 was UpdateUser. Never reuse it.
  DeleteUser: 143,
  ChangePassword: 144,
  UpdatePermissions: 145,
  CreatePersonalAccessToken: 146,
  DeletePersonalAccessToken: 147,
  JoinConsumerGroup: 148,
  LeaveConsumerGroup: 149,
  UpdateResource: 150,
  RetireGeoOrigin: 151,
  ManageCluster: 152,
  SendMessages: 160,
  StoreConsumerOffset: 161,
  DeleteConsumerOffset: 162,
  RetireSession: 166,
  InstallConsumerGroupOwner: 167,
  TransitionPartitionHistory: 168,
  RetireConsumerGroupOwners: 169,
  StateMachineCommand: 170,
  RollSegment: 171
} as const;

const INTERNAL_START = 64;
const METADATA_START = 128;

/**
 * Replicated command code to `Operation` mapping, the client half of the
 * dispatch table. Codes absent here are sent as non-replicated so the server
 * remains authoritative for extension commands unknown to this SDK build.
 */
const REPLICATED_OPERATION: ReadonlyMap<number, number> = new Map([
  [COMMAND_CODE.CreateUser, Operation.CreateUser],
  [COMMAND_CODE.DeleteUser, Operation.DeleteUser],
  [COMMAND_CODE.UpdatePermissions, Operation.UpdatePermissions],
  [COMMAND_CODE.ChangePassword, Operation.ChangePassword],
  [COMMAND_CODE.CreateAccessToken, Operation.CreatePersonalAccessToken],
  [COMMAND_CODE.DeleteAccessToken, Operation.DeletePersonalAccessToken],
  [COMMAND_CODE.SendMessages, Operation.SendMessages],
  [COMMAND_CODE.StoreOffset, Operation.StoreConsumerOffset],
  [COMMAND_CODE.DeleteConsumerOffset, Operation.DeleteConsumerOffset],
  [COMMAND_CODE.CreateStream, Operation.CreateStream],
  [COMMAND_CODE.DeleteStream, Operation.DeleteStream],
  [COMMAND_CODE.CreateTopic, Operation.CreateTopic],
  [COMMAND_CODE.DeleteTopic, Operation.DeleteTopic],
  [COMMAND_CODE.CreatePartitions, Operation.CreatePartitions],
  [COMMAND_CODE.DeletePartitions, Operation.DeletePartitions],
  [COMMAND_CODE.DeleteSegments, Operation.DeleteSegments],
  [COMMAND_CODE.CreateGroup, Operation.CreateConsumerGroup],
  [COMMAND_CODE.DeleteGroup, Operation.DeleteConsumerGroup],
  [COMMAND_CODE.JoinGroup, Operation.JoinConsumerGroup],
  [COMMAND_CODE.LeaveGroup, Operation.LeaveConsumerGroup],
  [COMMAND_CODE.UpdateResource, Operation.UpdateResource],
  [COMMAND_CODE.RetireGeoOrigin, Operation.RetireGeoOrigin],
  [COMMAND_CODE.ManageCluster, Operation.ManageCluster]
]);

const KNOWN_OPERATIONS: ReadonlySet<number> =
  new Set(Object.values(Operation));

/**
 * Whether the byte is a declared `Operation` discriminant. Replies carry a
 * server-controlled operation byte; Rust validates it with a checked cast,
 * so an undeclared value must be rejected, not classified by range.
 */
export const isKnownOperation = (operation: number): boolean =>
  KNOWN_OPERATIONS.has(operation);

/** Replica-only operations, never client-sent. */
export const isInternal = (operation: number): boolean =>
  (operation >= INTERNAL_START && operation < METADATA_START) ||
    operation === Operation.RetireSession ||
    operation === Operation.InstallConsumerGroupOwner ||
    operation === Operation.TransitionPartitionHistory ||
    operation === Operation.RetireConsumerGroupOwners ||
    operation === Operation.StateMachineCommand ||
    operation === Operation.RollSegment;

/**
 * Metadata classification is an explicit allowlist, not a range:
 * `DeleteSegments` (138) sits inside the band but resolves to a partition
 * truncation server-side, so it is deliberately excluded. Port of
 * `Operation::is_metadata`.
 */
export const isMetadata = (operation: number): boolean => {
  if (isInternal(operation) && operation < Operation.SendMessages) return true;
  if (operation === Operation.DeleteSegments) return false;
  return operation >= METADATA_START &&
    operation <= Operation.ManageCluster;
};

/**
 * The client operation a committed reply answers. Preparation rewrites some
 * requests into an internal operation, so retry identity maps it back. Port of
 * `Operation::request_operation`.
 */
export const requestOperation = (operation: number): number => {
  switch (operation) {
    case Operation.CreateTopicWithAssignments:
      return Operation.CreateTopic;
    case Operation.CreatePartitionsWithAssignments:
      return Operation.CreatePartitions;
    case Operation.UpdateStreamResolved:
    case Operation.UpdateTopicResolved:
    case Operation.UpdateUserResolved:
      return Operation.UpdateResource;
    case Operation.TruncatePartition:
      return Operation.DeleteSegments;
    case Operation.ManageClusterResolved:
      return Operation.ManageCluster;
    default:
      return operation;
  }
};

/** Whether a reply body leads with a committed result section. */
export const isResultFramed = (operation: number): boolean =>
  isMetadata(operation) ||
  operation === Operation.StoreConsumerOffset ||
  operation === Operation.DeleteConsumerOffset;

/**
 * Picks the header operation for a command code. Unknown extension codes are
 * sent as non-replicated with their command code in the reserved header field,
 * allowing the server to classify or reject them.
 */
export const operationForCode = (code: number): number => {
  // The dispatch table files logout as non-replicated, but VSR routes it
  // through its own consensus operation; the raw API blocks code 39 before
  // classification, so only the typed logout path reaches this branch.
  if (code === COMMAND_CODE.LogoutUser)
    return Operation.Logout;
  return REPLICATED_OPERATION.get(code) ?? Operation.NonReplicated;
};
