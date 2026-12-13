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

import { boolean, fields, hex, optional, text, u32, u32s, u64, type Args } from './args.js';
import type { Method } from './calls.js';
import { Failure } from './canonical.js';
import { formatClusterUid, PageCursor, PageOrder, ResponseError, type ClusterOperationSelector } from './iggy.js';

const PAGE = ['order', 'descending', 'limit', 'cursor'];
const REQUEST = ['request_id', 'expected_revision'];
const HEX_IDS = new Set(['clusterId', 'clusterUid', 'requestId', 'boundIncarnation', 'storageIncarnation']);

function clusterView(value: unknown, key = '', parent = ''): unknown {
  if (value === null && (key === 'activation' || key === 'storeBlocker' || (key === 'blocker' && parent === 'activation')))
    return undefined;
  if (parent === 'storeBlocker' && key === 'reason' && value && typeof value === 'object' && 'kind' in value) {
    if (value.kind === 'unverified_root') return value.kind;
    if (value.kind === 'unreadable_segment' && 'startOffset' in value)
      return { unreadable_segment: { start_offset: value.startOffset } };
  }
  if (value instanceof PageCursor) return value.toString();
  if (Array.isArray(value)) return value.map(item => clusterView(item));
  if (value && typeof value === 'object')
    return Object.fromEntries(Object.entries(value).map(([field, item]) =>
      [field.replace(/[A-Z]/g, letter => '_' + letter.toLowerCase()), clusterView(item, field, key)]));
  if (typeof value === 'bigint' && (HEX_IDS.has(key) || (parent === 'stop' && key === 'incarnation')))
    return formatClusterUid(value);
  return value;
}

const order = (value: unknown) => {
  if (value === PageOrder.Id || value === PageOrder.Created) return value;
  throw new Failure('unknown page order');
};

const page = (args: Args) => ({
  order: optional(args.order, order),
  descending: optional(args.descending, boolean),
  limit: optional(args.limit, u32),
  cursor: optional(args.cursor, cursor => PageCursor.parse(text(cursor)))
});

const requestId = (value: unknown): bigint => {
  const id = text(value);
  if (!/^[0-9a-fA-F]{32}$/.test(id)) throw new ResponseError(702, 4);
  return BigInt('0x' + id);
};

const selector = (value: unknown): ClusterOperationSelector => {
  if (value === 'active') return 'active';
  const query = fields(value, ['operation', 'request']);
  if ('operation' in query && !('request' in query)) return { operation: u64(query.operation) };
  if ('request' in query && !('operation' in query)) return { request: requestId(query.request) };
  throw new Failure('invalid cluster operation selector');
};

const request = (args: Args) => ({
  requestId: requestId(args.request_id),
  expectedRevision: u64(args.expected_revision)
});

const endpoint = (value: unknown) => {
  const node = fields(value, ['name', 'ip', 'tcp', 'quic', 'http', 'websocket', 'replica']);
  return {
    name: text(node.name), ip: text(node.ip), tcp: optional(node.tcp, u32) ?? 0, quic: optional(node.quic, u32) ?? 0,
    http: optional(node.http, u32) ?? 0, websocket: optional(node.websocket, u32) ?? 0, replica: u32(node.replica)
  };
};

export const clusterMethods: Record<string, Method> = {
  get_cluster_identity: {
    args: [],
    run: async ({ client }) => clusterView(await client.cluster.getClusterIdentity())
  },
  get_cluster_members_page: {
    args: PAGE,
    run: async ({ client, args }) => clusterView(await client.cluster.getClusterMembersPage(page(args)))
  },
  get_cluster_operation: {
    args: [...PAGE, 'selector'],
    run: async ({ client, args }) => clusterView(await client.cluster.getClusterOperation({
      ...page(args), selector: selector(args.selector)
    }))
  },
  admit_cluster_node: {
    args: [...REQUEST, 'requested_slot', 'endpoint', 'rack', 'grant_verifier', 'expires_at_us'],
    run: async ({ client, args }) => clusterView(await client.cluster.admitClusterNode({
      ...request(args), requestedSlot: optional(args.requested_slot, u32), endpoint: endpoint(args.endpoint),
      rack: optional(args.rack, text), grantVerifier: hex(args.grant_verifier), expiresAt: u64(args.expires_at_us)
    }))
  },
  cancel_cluster_operation: {
    args: [...REQUEST, 'operation_id'],
    run: async ({ client, args }) => clusterView(await client.cluster.cancelClusterOperation({
      ...request(args), operationId: u64(args.operation_id)
    }))
  },
  move_cluster_partition: {
    args: [...REQUEST, 'stream_id', 'topic_id', 'partition_id', 'target_nodes', 'primary_node'],
    run: async ({ client, args }) => clusterView(await client.cluster.moveClusterPartition({
      ...request(args), streamId: u32(args.stream_id), topicId: u32(args.topic_id), partitionId: u32(args.partition_id),
      targetNodes: u32s(args.target_nodes), primaryNode: u32(args.primary_node)
    }))
  },
  evacuate_cluster_node: {
    args: [...REQUEST, 'node_id'],
    run: async ({ client, args }) => clusterView(await client.cluster.evacuateClusterNode({
      ...request(args), nodeId: u32(args.node_id)
    }))
  },
  redistribute_cluster_nodes: {
    args: [...REQUEST, 'node_ids'],
    run: async ({ client, args }) => clusterView(await client.cluster.redistributeClusterNodes({
      ...request(args), nodeIds: u32s(args.node_ids)
    }))
  },
  replace_cluster_node: {
    args: [...REQUEST, 'node_id', 'spare_node_id'],
    run: async ({ client, args }) => clusterView(await client.cluster.replaceClusterNode({
      ...request(args), nodeId: u32(args.node_id), spareNodeId: u32(args.spare_node_id)
    }))
  },
  maintain_cluster_node: {
    args: [...REQUEST, 'node_id'],
    run: async ({ client, args }) => clusterView(await client.cluster.maintainClusterNode({
      ...request(args), nodeId: u32(args.node_id)
    }))
  },
  promote_metadata_voters: {
    args: [...REQUEST, 'nodes', 'primary_node'],
    run: async ({ client, args }) => clusterView(await client.cluster.promoteMetadataVoters({
      ...request(args), nodes: u32s(args.nodes), primaryNode: u32(args.primary_node)
    }))
  },
  remove_metadata_voter: {
    args: [...REQUEST, 'node', 'primary_node'],
    run: async ({ client, args }) => clusterView(await client.cluster.removeMetadataVoter({
      ...request(args), node: u32(args.node), primaryNode: u32(args.primary_node)
    }))
  },
  activate_release: {
    args: [...REQUEST, 'source_level', 'target_level'],
    run: async ({ client, args }) => clusterView(await client.cluster.activateRelease({
      ...request(args), sourceLevel: u32(args.source_level), targetLevel: u32(args.target_level)
    }))
  }
};
