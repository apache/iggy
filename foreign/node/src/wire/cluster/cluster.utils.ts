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

import { isUtf8 } from 'node:buffer';
import { DeserializeError, deserializeError } from '../error.utils.js';

import {
  type ClusterNodeRoleKey,
  type ClusterNodeStatusKey,
  mapClusterNodeRole,
  mapClusterNodeStatus,
} from './cluster.type.js';


export type TransportEndpoints = {
  tcp: number
  quic: number
  http: number
  websocket: number
}

export type ClusterNode = {
  replicaId: number
  name: string
  ip: string
  endpoints: TransportEndpoints
  role: ClusterNodeRoleKey
  status: ClusterNodeStatusKey
}

type DeserializedClusterNode = { length: number, data: ClusterNode }

const CLUSTER_NODE_MIN_BUFFER_SIZE = 19;

export const deserializeNode = (b: Buffer, pos = 0): DeserializedClusterNode => {
  if (b.length - pos < CLUSTER_NODE_MIN_BUFFER_SIZE)
    deserializeError(
      'cluster node', pos, b.length, CLUSTER_NODE_MIN_BUFFER_SIZE
    );

  const startPos = pos;
  const replicaId = b.readUInt8(pos);
  pos += 1;

  // Read name
  const nameLen = b.readUInt32LE(pos);
  if (b.length - pos < 4 + nameLen)
    deserializeError(
      'cluster node', pos, b.length, 4 + nameLen, { nameLen }
    );

  const name = b.subarray(pos + 4, pos + 4 + nameLen).toString();
  pos += nameLen + 4;

  // Read IP
  const ipLen = b.readUInt32LE(pos);
  if (b.length - pos < 4 + ipLen)
    deserializeError(
      'cluster node', pos, b.length, 4 + ipLen, { nameLen, name, ipLen }
    );

  const ip = b.subarray(pos + 4, pos + 4 + ipLen).toString();
  pos += ipLen + 4;

  // Read transport endpoints (4 ports, each u16)
  if (b.length - pos < 8)
    deserializeError(
      'cluster node endpoints', pos, b.length, 8, { nameLen, name, ipLen, ip }
    );

  const endpoints: TransportEndpoints = {
    tcp: b.readUInt16LE(pos),
    quic: b.readUInt16LE(pos + 2),
    http: b.readUInt16LE(pos + 4),
    websocket: b.readUInt16LE(pos + 6)
  };
  pos += 8;

  // Read role and status
  if (b.length - pos < 2)
    deserializeError(
      'cluster node', pos, b.length, 2, { nameLen, name, ipLen, ip }
    );

  const role = mapClusterNodeRole(b.readUInt8(pos));
  pos += 1;

  const status = mapClusterNodeStatus(b.readUInt8(pos));
  pos += 1;

  return {
    length: pos - startPos,
    data: {
      replicaId,
      name,
      ip,
      endpoints,
      role,
      status
    }
  }
};

export type ClusterMetadata = {
  // Name of the cluster.
  name: string,
  // List of all nodes in the cluster.
  nodes: ClusterNode[],
};

// min = 4 + 1 + 4 + CLUSTER_NODE_MIN_BUFFER_SIZE;
const CLUSTER_METADATA_MIN_SIZE = 8 + CLUSTER_NODE_MIN_BUFFER_SIZE;

export const deserializeMetadata = (b: Buffer, pos = 0): ClusterMetadata => {
  if (b.length - pos < CLUSTER_METADATA_MIN_SIZE)
    deserializeError(
      'cluster metadata', pos, b.length, CLUSTER_METADATA_MIN_SIZE
    );

  // Read cluster name
  const nameLen = b.readUInt32LE(pos);
  if (b.length - pos < 4 + nameLen)
    deserializeError(
      'cluster metadata', pos, b.length, 4 + nameLen, { nameLen }
    );

  const name = b.subarray(pos + 4, pos + 4 + nameLen).toString();
  pos += nameLen + 4;

  // Read nodes count
  if (b.length - pos < 4)
    deserializeError(
      'cluster metadata', pos, b.length, 4, { nameLen, name }
    );

  const nodeCount = b.readUInt32LE(pos);
  pos += 4;

  // Read nodes array
  const nodes: ClusterNode[] = [];
  for (let i = 0; i < nodeCount; i++) {
    const { length, data } = deserializeNode(b, pos);
    nodes.push(data);
    pos += length;
  }

  return {
    name,
    nodes
  }
};

/**
 * What tells one cluster apart from every other one, as any of its nodes
 * reports it. A caller that was given an address checks this answer before it
 * trusts the cluster behind the address.
 */
export type ClusterIdentity = {
  /** `cluster.name` of the answering node. */
  name: string,
  /** `geo.origin` of the answering node, `null` when it sets none. */
  geoOrigin: string | null,
  /**
   * The id of the cluster's metadata change log, a u128 that two clusters with
   * the same names cannot share. `null` until the first metadata operation of
   * the cluster committed. `formatClusterUid` gives its text form.
   */
  clusterUid: bigint | null,
};

const CLUSTER_UID_SIZE = 16;
const U128_MAX = (1n << 128n) - 1n;

/**
 * The text form of a cluster uid: 32 lowercase hex characters, as the server
 * prints it and as `GET /cluster/identity` returns it.
 */
export const formatClusterUid = (clusterUid: bigint): string => {
  if (clusterUid < 0n || clusterUid > U128_MAX)
    throw new RangeError('A cluster uid should be between 0 and 2^128 - 1');
  return clusterUid.toString(16).padStart(2 * CLUSTER_UID_SIZE, '0');
};

const readIdentityText = (b: Buffer, pos: number, field: string) => {
  if (b.length - pos < 4)
    deserializeError('cluster identity', pos, b.length, 4, { field });

  const length = b.readUInt32LE(pos);
  if (b.length - pos - 4 < length)
    deserializeError('cluster identity', pos, b.length, 4 + length, { field, length });

  const bytes = b.subarray(pos + 4, pos + 4 + length);
  if (!isUtf8(bytes))
    throw new DeserializeError(`cannot deserialize cluster identity: ${field} is not UTF-8`);

  return { text: bytes.toString(), end: pos + 4 + length };
};

/**
 * Layout: `[name_len:u32_le][name][geo_origin_len:u32_le][geo_origin]`
 * `[has_cluster_uid:u8][cluster_uid:u128_le]`. The uid is on the wire in both
 * cases, zero when the marker is 0.
 */
export const deserializeIdentity = (b: Buffer, pos = 0): ClusterIdentity => {
  const name = readIdentityText(b, pos, 'name');
  const geoOrigin = readIdentityText(b, name.end, 'geo_origin');
  pos = geoOrigin.end;

  if (b.length - pos < 1 + CLUSTER_UID_SIZE)
    deserializeError(
      'cluster identity', pos, b.length, 1 + CLUSTER_UID_SIZE, { name: name.text, geoOrigin: geoOrigin.text }
    );

  const hasClusterUid = b.readUInt8(pos);
  if (hasClusterUid > 1)
    throw new DeserializeError(
      `cannot deserialize cluster identity: has_cluster_uid must be 0 or 1, got ${hasClusterUid}`
    );
  const clusterUid = b.readBigUInt64LE(pos + 1) | (b.readBigUInt64LE(pos + 9) << 64n);

  return {
    name: name.text,
    geoOrigin: geoOrigin.text === '' ? null : geoOrigin.text,
    clusterUid: hasClusterUid === 1 ? clusterUid : null
  };
};
