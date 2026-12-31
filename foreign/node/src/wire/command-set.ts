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

import type { ClientProvider, ConnectionInfo, SendCommandOptions } from '../client/client.type.js';

import { COMMAND_CODE } from './command.code.js';
import { responseError } from './error.utils.js';

import { login } from './session/login.command.js';
import { logout } from './session/logout.command.js';
import { loginWithToken } from './session/login-with-token.command.js';

import { getMe } from './client/get-me.command.js';
import { getClients } from './client/get-clients.command.js';
import { getClient } from './client/get-client.command.js';

import { createGroup } from './consumer-group/create-group.command.js';
import { joinGroup } from './consumer-group/join-group.command.js';
import { getGroup } from './consumer-group/get-group.command.js';
import { getGroups, getGroupsPage } from './consumer-group/get-groups.command.js';
import { leaveGroup } from './consumer-group/leave-group.command.js';
import { deleteGroup } from './consumer-group/delete-group.command.js';
import {
  ensureConsumerGroup, ensureConsumerGroupAndJoin
} from './consumer-group/ensure-group.virtual.command.js';

import { createTopic } from './topic/create-topic.command.js';
import { updateTopic } from './topic/update-topic.command.js';
import { getTopic } from './topic/get-topic.command.js';
import { getTopics, getTopicsPage } from './topic/get-topics.command.js';
import { deleteTopic } from './topic/delete-topic.command.js';
import { ensureTopic } from './topic/ensure-topic.virtual.command.js';

import { getOffset } from './offset/get-offset.command.js';
import { storeOffset } from './offset/store-offset.command.js';
import { deleteOffset } from './offset/delete-offset.command.js';
import { storePosition, deletePosition } from './offset/position.command.js';
import { openReader } from '../stream/partition-reader.js';
import { openConsumer, openConsumerGroup } from '../stream/iggy-consumer.js';
import { openGeoConsumerGroup } from '../stream/iggy-geo-consumer.js';

import { sendMessages } from './message/send-messages.command.js';
import { pollMessages } from './message/poll-messages.command.js';

import { createStream } from './stream/create-stream.command.js';
import { updateStream } from './stream/update-stream.command.js';
import { getStream } from './stream/get-stream.command.js';
import { getStreams, getStreamsPage } from './stream/get-streams.command.js';
import { deleteStream } from './stream/delete-stream.command.js';
import { ensureStream } from './stream/ensure-stream.virtual.command.js';

import { createPartition } from './partition/create-partition.command.js';
import { deletePartition } from './partition/delete-partition.command.js';
import { getPartitionsPage } from './partition/get-partitions.command.js';

import { deleteSegments } from './segment/delete-segments.command.js';

import { describeOptions } from './system/describe-options.command.js';
import { getMetadataChanges } from './system/get-metadata-changes.command.js';
import { getStats } from './system/get-stats.command.js';
import { snapshot } from './system/snapshot.command.js';
import { ping } from './system/ping.command.js';

import { getClusterMetadata } from './cluster/get-cluster-metadata.command.js';
import { clusterScaling } from './cluster/cluster-scaling.command.js';
import { getClusterIdentity } from './cluster/get-cluster-identity.command.js';
import { retireGeoOrigin } from './cluster/retire-geo-origin.command.js';

import { getTokens } from './token/get-tokens.command.js';
import { createToken } from './token/create-token.command.js';
import { deleteToken } from './token/delete-token.command.js';

import { getUser } from './user/get-user.command.js';
import { createUser } from './user/create-user.command.js';
import { changePassword } from './user/change-password.command.js';
import { updateUser } from './user/update-user.command.js';
import { updatePermissions } from './user/update-permissions.command.js';
import { deleteUser } from './user/delete-user.command.js';
import { getUsers, getUsersPage } from './user/get-users.command.js';


const userAPI = (c: ClientProvider) => ({
  get: getUser(c),
  list: getUsers(c),
  listPage: getUsersPage(c),
  create: createUser(c),
  update: updateUser(c),
  updatePermissions: updatePermissions(c),
  changePassword: changePassword(c),
  delete: deleteUser(c),
});

type UserAPI = ReturnType<typeof userAPI>;

const sessionAPI = (c: ClientProvider) => ({
  login: login(c),
  loginWithToken: loginWithToken(c),
  logout: logout(c)
});

type SessionAPI = ReturnType<typeof sessionAPI>;

const clientAPI = (c: ClientProvider) => ({
  get: getClient(c),
  getMe: getMe(c),
  list: getClients(c)
});

type ClientAPI = ReturnType<typeof clientAPI>;

const tokenAPI = (c: ClientProvider) => ({
  list: getTokens(c),
  create: createToken(c),
  delete: deleteToken(c),
});

type TokenAPI = ReturnType<typeof tokenAPI>;

const streamAPI = (c: ClientProvider) => ({
  get: getStream(c),
  list: getStreams(c),
  listPage: getStreamsPage(c),
  create: createStream(c),
  update: updateStream(c),
  delete: deleteStream(c),
  ensure: ensureStream(c)
});

type StreamAPI = ReturnType<typeof streamAPI>;

const topicAPI = (c: ClientProvider) => ({
  get: getTopic(c),
  list: getTopics(c),
  listPage: getTopicsPage(c),
  create: createTopic(c),
  update: updateTopic(c),
  delete: deleteTopic(c),
  ensure: ensureTopic(c)
});

type TopicAPI = ReturnType<typeof topicAPI>;

const partitionAPI = (c: ClientProvider) => ({
  listPage: getPartitionsPage(c),
  create: createPartition(c),
  delete: deletePartition(c),
});

type PartitionAPI = ReturnType<typeof partitionAPI>;

const segmentAPI = (c: ClientProvider) => ({
  delete: deleteSegments(c),
});

type SegmentAPI = ReturnType<typeof segmentAPI>;

const groupAPI = (c: ClientProvider) => ({
  get: getGroup(c),
  list: getGroups(c),
  listPage: getGroupsPage(c),
  create: createGroup(c),
  join: joinGroup(c),
  leave: leaveGroup(c),
  delete: deleteGroup(c),
  ensure: ensureConsumerGroup(c),
  ensureAndJoin: ensureConsumerGroupAndJoin(c)
});

type GroupAPI = ReturnType<typeof groupAPI>;

const offsetAPI = (c: ClientProvider) => ({
  get: getOffset(c),
  store: storeOffset(c),
  delete: deleteOffset(c),
  storePosition: storePosition(c),
  deletePosition: deletePosition(c)
});

type OffsetAPI = ReturnType<typeof offsetAPI>;

const messageAPI = (c: ClientProvider) => ({
  poll: pollMessages(c),
  reader: openReader(c),
  send: sendMessages(c)
});

type MessageAPI = ReturnType<typeof messageAPI>;

const systemAPI = (c: ClientProvider) => ({
  ping: ping(c),
  getStats: getStats(c),
  snapshot: snapshot(c),
  describeOptions: describeOptions(c),
  getMetadataChanges: getMetadataChanges(c)
});

type SystemAPI = ReturnType<typeof systemAPI>;

const clusterAPI = (c: ClientProvider) => ({
  ...clusterScaling(c),
  getClusterMetadata: getClusterMetadata(c),
  getClusterIdentity: getClusterIdentity(c),
  retireGeoOrigin: retireGeoOrigin(c)
});

type ClusterAPI = ReturnType<typeof clusterAPI>;

const SESSION_CONTROL_CODES = new Set([
  COMMAND_CODE.LoginUser,
  COMMAND_CODE.LogoutUser,
  COMMAND_CODE.LoginRegister,
  COMMAND_CODE.LoginWithAccessToken,
  COMMAND_CODE.LoginRegisterWithAccessToken,
]);

const INVALID_COMMAND_ERROR_CODE = 3;
const FEATURE_UNAVAILABLE_ERROR_CODE = 5;

export abstract class AbstractAPI {
  clientProvider: ClientProvider;

  constructor(getClient: ClientProvider) {
    this.clientProvider = getClient;
  }
}

export abstract class CommandAPI extends AbstractAPI {
  user: UserAPI = userAPI(this.clientProvider);
  session: SessionAPI = sessionAPI(this.clientProvider);
  client: ClientAPI = clientAPI(this.clientProvider);
  token: TokenAPI = tokenAPI(this.clientProvider);
  stream: StreamAPI = streamAPI(this.clientProvider);
  topic: TopicAPI = topicAPI(this.clientProvider);
  partition: PartitionAPI = partitionAPI(this.clientProvider);
  segment: SegmentAPI = segmentAPI(this.clientProvider);
  group: GroupAPI = groupAPI(this.clientProvider);
  offset: OffsetAPI = offsetAPI(this.clientProvider);
  message: MessageAPI = messageAPI(this.clientProvider);
  /** A standalone consumer of some partitions, one message at a time, on this client. */
  consumer = openConsumer(this.clientProvider);
  /** A member of a consumer group, created when it is missing, one message at a time, on this client. */
  consumerGroup = openConsumerGroup(this.clientProvider);
  /** A member of a consumer group over a geo topic and its shadow topics, one message at a time, on this client. */
  geoConsumerGroup = openGeoConsumerGroup(this.clientProvider);
  system: SystemAPI = systemAPI(this.clientProvider);
  cluster: ClusterAPI = clusterAPI(this.clientProvider);

  constructor(c: ClientProvider) {
    super(c);
  }

  async resolveOperation(operationId: bigint, options?: SendCommandOptions): Promise<void> {
    const client = await this.clientProvider();
    if (!client.resolveOperation)
      throw responseError(0, FEATURE_UNAVAILABLE_ERROR_CODE, 'the supplied raw client does not support operation recovery');
    return client.resolveOperation(operationId, options);
  }

  async abandonOperation(operationId: bigint): Promise<void> {
    const client = await this.clientProvider();
    if (!client.abandonOperation)
      throw responseError(0, FEATURE_UNAVAILABLE_ERROR_CODE, 'the supplied raw client does not support operation recovery');
    client.abandonOperation(operationId);
  }

  /**
   * Dials now, unless the client is signed in. Calls dial and sign in on
   * demand, so this is needed only to fail early, or to dial again after
   * `disconnect`. It does not sign in.
   */
  async connect(options?: SendCommandOptions): Promise<void> {
    const client = await this.clientProvider();
    if (!client.connect)
      throw responseError(0, FEATURE_UNAVAILABLE_ERROR_CODE, 'the supplied raw client cannot connect on demand');
    await client.connect(options);
  }

  /**
   * Closes every connection and ends the session, and keeps the client, as
   * `disconnect` of the Rust SDK. Each earlier call and sign-in ends. The next
   * call signs in again with the credentials of the last sign-in, unless the
   * disconnect ended that one. A write whose outcome is unknown can no longer
   * be resolved, and its lane is free. A committing read whose outcome is
   * unknown blocks its partition until `abandonOperation`. `destroy` ends the
   * client instead.
   */
  async disconnect(): Promise<void> {
    const client = await this.clientProvider();
    if (!client.disconnect)
      throw responseError(0, FEATURE_UNAVAILABLE_ERROR_CODE, 'the supplied raw client cannot disconnect');
    client.disconnect();
  }

  /**
   * The transport and the address of the node that the client talks to, as
   * `get_connection_info` of the Rust SDK: the metadata primary once the
   * client knows it, else the configured endpoint.
   */
  async getConnectionInfo(): Promise<ConnectionInfo> {
    const client = await this.clientProvider();
    if (!client.connectionInfo)
      throw responseError(0, FEATURE_UNAVAILABLE_ERROR_CODE, 'the supplied raw client does not report its connection');
    return client.connectionInfo();
  }

  /**
   * Sends a command code with a payload and returns the raw response payload.
   * Session-control codes and the cancellation of a deferred request (108),
   * which only the client sends for its own requests, are rejected with an
   * invalid-command error.
   *
   * @param code - Command code to send
   * @param payload - Raw command payload
   * @returns Raw response payload
   */
  async sendBinaryRequest(
    code: number,
    payload: Buffer
  ): Promise<Buffer> {
    return this.sendRawCommand(code, payload);
  }

  /**
   * Sends a command code with a payload to the replica with the given id, as
   * the cluster metadata names it, and returns the raw response payload. Every
   * node answers non-replicated commands such as GetStats from its own state.
   * Replicated commands, polls, fetches, consumer-offset reads
   * and session-control codes are rejected with an invalid-command error, and a replica id the cluster
   * metadata does not name with an invalid-identifier error. A `NotPrimary`
   * refusal is returned and not retried on another replica.
   *
   * @param code - Command code to send
   * @param payload - Raw command payload
   * @param replica - Replica id, as the cluster metadata names it
   * @returns Raw response payload
   */
  async sendBinaryRequestToReplica(
    code: number,
    payload: Buffer,
    replica: number
  ): Promise<Buffer> {
    return this.sendRawCommand(code, payload, { replica });
  }

  private async sendRawCommand(
    code: number,
    payload: Buffer,
    options?: SendCommandOptions
  ): Promise<Buffer> {
    // Only a link cancels a deferred request, the one that it sent.
    if (SESSION_CONTROL_CODES.has(code) || code === COMMAND_CODE.CancelDeferredRequest)
      throw responseError(code, INVALID_COMMAND_ERROR_CODE);

    const snapshot = Buffer.from(payload);
    const response = await (await this.clientProvider()).sendCommand(
      code,
      snapshot,
      options
    );
    return response.length <= 1 ? Buffer.alloc(0) : response.data;
  }
}
