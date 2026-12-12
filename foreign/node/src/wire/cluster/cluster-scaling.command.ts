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

import type { ClientProvider, CommandResponse } from '../../client/client.type.js';
import { COMMAND_CODE } from '../command.code.js';
import { wrapCommand } from '../command.utils.js';
import { responseError } from '../error.utils.js';
import { uint8ToBuf, uint16ToBuf, uint32ToBuf, uint64ToBuf, u128ToBuf } from '../number.utils.js';
import { serializePageQuery, type PageQuery } from '../page.utils.js';
import {
  deserializeClusterMembers, deserializeClusterOperation, deserializeClusterMutation,
  type ClusterMembers, type ClusterOperation, type ClusterMutation, type ClusterNodeEndpoint
} from './cluster-scaling.js';

export type ClusterOperationSelector = 'active' | { operation: bigint } | { request: bigint };
export type GetClusterOperation = PageQuery & { selector?: ClusterOperationSelector };
export type ClusterRequest = { requestId: bigint, expectedRevision: bigint };
export type AdmitClusterNode = ClusterRequest & {
  requestedSlot?: number, endpoint: ClusterNodeEndpoint, rack?: string, grantVerifier: Uint8Array, expiresAt: bigint
};
export type CancelClusterOperation = ClusterRequest & { operationId: bigint };
export type MoveClusterPartition = ClusterRequest & {
  streamId: number, topicId: number, partitionId: number, targetNodes: readonly number[], primaryNode: number
};
export type EvacuateClusterNode = ClusterRequest & { nodeId: number };
export type RedistributeClusterNodes = ClusterRequest & { nodeIds: readonly number[] };
export type ReplaceClusterNode = ClusterRequest & { nodeId: number, spareNodeId: number };
export type MaintainClusterNode = ClusterRequest & { nodeId: number };
export type PromoteMetadataVoters = ClusterRequest & { nodes: readonly number[], primaryNode: number };
export type RemoveMetadataVoter = ClusterRequest & { node: number, primaryNode: number };
export type ActivateRelease = ClusterRequest & { sourceLevel: number, targetLevel: number };

const INVALID_COMMAND = 3;
const INVALID_FORMAT = 4;
const ANY_NODE_SLOT = 255;

const requestBytes = (requestId: bigint, code: number) => {
  if (typeof requestId !== 'bigint' || requestId <= 0n || requestId >= (1n << 128n))
    throw responseError(code, INVALID_COMMAND, 'a cluster request id must be a nonzero u128');
  return u128ToBuf(requestId);
};

const u64 = (value: bigint, code: number = COMMAND_CODE.ManageCluster): Buffer => {
  if (typeof value !== 'bigint' || value < 0n || value >= (1n << 64n))
    throw responseError(code, INVALID_COMMAND, 'expected an unsigned 64-bit integer');
  return uint64ToBuf(value);
};

const selectorBytes = (selector: ClusterOperationSelector): Buffer => {
  if (selector === 'active') return uint8ToBuf(0);
  if (selector && typeof selector === 'object') {
    if ('operation' in selector && !('request' in selector))
      return Buffer.concat([uint8ToBuf(1), u64(selector.operation, COMMAND_CODE.GetClusterOperation)]);
    if ('request' in selector && !('operation' in selector))
      return Buffer.concat([uint8ToBuf(2), requestBytes(selector.request, COMMAND_CODE.GetClusterOperation)]);
  }
  throw responseError(COMMAND_CODE.GetClusterOperation, INVALID_COMMAND, 'invalid cluster operation selector');
};

export const GET_CLUSTER_MEMBERS = {
  code: COMMAND_CODE.GetClusterMembers,
  serialize: (query: PageQuery = {}) => serializePageQuery(COMMAND_CODE.GetClusterMembers, query),
  deserialize: (response: CommandResponse): ClusterMembers => deserializeClusterMembers(response.data)
};

export const GET_CLUSTER_OPERATION = {
  code: COMMAND_CODE.GetClusterOperation,
  serialize: (options: GetClusterOperation = {}) => {
    if ('request' in options || 'operation' in options)
      throw responseError(COMMAND_CODE.GetClusterOperation, INVALID_COMMAND, 'put request or operation inside selector');
    const { selector = 'active', ...query } = options;
    return Buffer.concat([selectorBytes(selector), serializePageQuery(COMMAND_CODE.GetClusterOperation, query)]);
  },
  deserialize: (response: CommandResponse): ClusterOperation =>
    deserializeClusterOperation(response.data, response.protocolVersion)
};

const integer = (value: number, maximum: number) => {
  if (!Number.isInteger(value) || value < 0 || value > maximum)
    throw responseError(COMMAND_CODE.ManageCluster, INVALID_COMMAND, `expected an integer between 0 and ${maximum}`);
  return value;
};
const node = (value: number) => integer(value, 31);
const slot = (value: number) => uint8ToBuf(node(value));
const u32 = (value: number) => uint32ToBuf(integer(value, 0xffff_ffff));

const nodes = (slots: readonly number[]) => {
  if (!Array.isArray(slots) || slots.length < 1 || slots.length > 32)
    throw responseError(COMMAND_CODE.ManageCluster, INVALID_COMMAND, 'a voter list must contain 1 to 32 nodes');
  return Buffer.from([slots.length, ...Array.from(slots, node)]);
};

const name = (value: string): Buffer => {
  const bytes = Buffer.from(value);
  if (!bytes.length || bytes.length > 255 || bytes.toString() !== value)
    throw responseError(COMMAND_CODE.ManageCluster, INVALID_FORMAT, 'a name must contain 1 to 255 UTF-8 bytes');
  return Buffer.concat([uint8ToBuf(bytes.length), bytes]);
};

const admission = ({ requestedSlot, endpoint, rack, grantVerifier, expiresAt }: AdmitClusterNode) => {
  if (!(grantVerifier instanceof Uint8Array) || grantVerifier.length !== 32)
    throw responseError(COMMAND_CODE.ManageCluster, INVALID_FORMAT, 'a join grant verifier must contain 32 bytes');
  const ports = [endpoint.tcp, endpoint.quic, endpoint.http, endpoint.websocket, endpoint.replica];
  return [
    uint8ToBuf(requestedSlot === undefined ? ANY_NODE_SLOT : node(requestedSlot)),
    name(endpoint.name), name(endpoint.ip), ...ports.map(port => uint16ToBuf(integer(port, 0xffff))),
    rack === undefined ? uint8ToBuf(0) : name(rack), Buffer.from(grantVerifier), u64(expiresAt)
  ];
};

function mutation<T extends ClusterRequest>(kind: number, action: (request: T) => Buffer[]) {
  return wrapCommand<T, ClusterMutation>({
    code: COMMAND_CODE.ManageCluster,
    serialize: request => Buffer.concat([
      requestBytes(request.requestId, COMMAND_CODE.ManageCluster), u64(request.expectedRevision),
      uint8ToBuf(kind), ...action(request)
    ]),
    deserialize: response => deserializeClusterMutation(response.data)
  });
}

export const clusterScaling = (client: ClientProvider) => ({
  getClusterMembersPage: (query: PageQuery = {}) => wrapCommand(GET_CLUSTER_MEMBERS)(client)(query),
  getClusterOperation: (query: GetClusterOperation = {}) => wrapCommand(GET_CLUSTER_OPERATION)(client)(query),
  admitClusterNode: mutation(1, admission)(client),
  cancelClusterOperation: mutation<CancelClusterOperation>(2, request => [u64(request.operationId)])(client),
  moveClusterPartition: mutation<MoveClusterPartition>(3, request => [
    u32(request.streamId), u32(request.topicId), u32(request.partitionId), nodes(request.targetNodes),
    slot(request.primaryNode)
  ])(client),
  evacuateClusterNode: mutation<EvacuateClusterNode>(8, request => [slot(request.nodeId)])(client),
  redistributeClusterNodes: mutation<RedistributeClusterNodes>(9, request => [nodes(request.nodeIds)])(client),
  replaceClusterNode: mutation<ReplaceClusterNode>(10, request => [slot(request.nodeId), slot(request.spareNodeId)])(client),
  maintainClusterNode: mutation<MaintainClusterNode>(11, request => [slot(request.nodeId)])(client),
  promoteMetadataVoters: mutation<PromoteMetadataVoters>(16, request => [nodes(request.nodes), slot(request.primaryNode)])(client),
  removeMetadataVoter: mutation<RemoveMetadataVoter>(17, request => [slot(request.node), slot(request.primaryNode)])(client),
  activateRelease: mutation<ActivateRelease>(18, request => [u32(request.sourceLevel), u32(request.targetLevel)])(client)
});
