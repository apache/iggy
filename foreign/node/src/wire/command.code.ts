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

import { reverseRecord } from '../type.utils.js';

export const COMMAND_CODE = {
  Ping: 1,
  GetStats: 10,
  GetSnapshot: 11,
  GetClusterMetadata: 12,
  DescribeOptions: 13,
  BindSession: 15,
  UpdateResource: 16,
  GetMetadataChanges: 17,
  RetireGeoOrigin: 18,
  GetClusterIdentity: 19,
  GetMe: 20,
  GetClient: 21,
  GetClients: 22,
  GetIpcKey: 23,
  GetNodeRacks: 24,
  GetUser: 31,
  GetUsers: 32,
  CreateUser: 33,
  DeleteUser: 34,
  // 35 is retired and must never be reused.
  UpdatePermissions: 36,
  ChangePassword: 37,
  LoginUser: 38,
  LogoutUser: 39,
  LoginRegister: 40,
  GetAccessTokens: 41,
  CreateAccessToken: 42,
  DeleteAccessToken: 43,
  LoginWithAccessToken: 44,
  LoginRegisterWithAccessToken: 45,
  PollMessages: 100,
  SendMessages: 101,
  // 103 and 104 are retired and must never be reused.
  GetPartitionRoute: 105,
  PollMessagesDeferred: 106,
  CancelDeferredRequest: 108,
  FetchMessages: 109,
  GetPartitionEpochRoute: 110,
  FetchMessagesFromReplica: 111,
  GetOffset: 120,
  StoreOffset: 121,
  DeleteConsumerOffset: 122,
  // 123 and 124 are retired and must never be reused.
  GetGeoPositions: 125,
  GetStream: 200,
  GetStreams: 201,
  CreateStream: 202,
  DeleteStream: 203,
  // 204 is retired and must never be reused.
  GetTopic: 300,
  GetTopics: 301,
  CreateTopic: 302,
  DeleteTopic: 303,
  // 304 is retired and must never be reused.
  CreatePartitions: 402,
  DeletePartitions: 403,
  GetPartitions: 404,
  GetShadowPartition: 405,
  GetPartitionEnd: 406,
  DeleteSegments: 503,
  GetGroup: 600,
  GetGroups: 601,
  CreateGroup: 602,
  DeleteGroup: 603,
  JoinGroup: 604,
  LeaveGroup: 605,
  SyncGroup: 606,
  GetClusterMembers: 700,
  GetClusterOperation: 701,
  ManageCluster: 702,
  AttestMigration: 703,
  ImportPartition: 704,
};

const reverseCommandCodeMap = reverseRecord(COMMAND_CODE);

export const translateCommandCode = (code: number): string => {
  return reverseCommandCodeMap[code] || `unknown_command_code_${code}`
};
