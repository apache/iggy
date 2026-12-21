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

import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { DeserializeError } from '../error.utils.js';
import { deserializeMetadata, deserializeNode } from './cluster.utils.js';
import { mapClusterNodeRole, mapClusterNodeStatus } from './cluster.type.js';

type NodeFields = {
  replicaId: number,
  name: string,
  ip: string,
  tcp: number,
  quic: number,
  http: number,
  websocket: number,
  role: number,
  status: number
};

const nodeFields = (): NodeFields => ({
  replicaId: 1,
  name: 'node-1',
  ip: '127.0.0.1',
  tcp: 8090,
  quic: 8091,
  http: 3000,
  websocket: 8081,
  role: 0,
  status: 0
});

const buildNode = (overrides: Partial<NodeFields> = {}) => {
  const fields = { ...nodeFields(), ...overrides };
  const name = Buffer.from(fields.name);
  const ip = Buffer.from(fields.ip);
  const header = Buffer.alloc(5);
  header.writeUInt8(fields.replicaId, 0);
  header.writeUInt32LE(name.length, 1);
  const ipHeader = Buffer.alloc(4);
  ipHeader.writeUInt32LE(ip.length, 0);
  const endpoints = Buffer.alloc(8);
  endpoints.writeUInt16LE(fields.tcp, 0);
  endpoints.writeUInt16LE(fields.quic, 2);
  endpoints.writeUInt16LE(fields.http, 4);
  endpoints.writeUInt16LE(fields.websocket, 6);
  return Buffer.concat([
    header,
    name,
    ipHeader,
    ip,
    endpoints,
    Buffer.from([fields.role, fields.status])
  ]);
};

const buildMetadata = (name: string, nodes: Buffer[]) => {
  const encodedName = Buffer.from(name);
  const nameHeader = Buffer.alloc(4);
  nameHeader.writeUInt32LE(encodedName.length, 0);
  const count = Buffer.alloc(4);
  count.writeUInt32LE(nodes.length, 0);
  return Buffer.concat([nameHeader, encodedName, count, ...nodes]);
};

describe('cluster utils', () => {

  describe('mapClusterNodeRole', () => {

    it('maps each valid role byte to its name', () => {
      assert.equal(mapClusterNodeRole(0), 'Leader');
      assert.equal(mapClusterNodeRole(1), 'Follower');
    });

  });

  describe('mapClusterNodeStatus', () => {

    it('maps each valid status byte to its name', () => {
      assert.equal(mapClusterNodeStatus(0), 'Healthy');
      assert.equal(mapClusterNodeStatus(1), 'Starting');
      assert.equal(mapClusterNodeStatus(2), 'Stopping');
      assert.equal(mapClusterNodeStatus(3), 'Unreachable');
      assert.equal(mapClusterNodeStatus(4), 'Maintenance');
      assert.equal(mapClusterNodeStatus(5), 'Unknown');
    });

  });

  describe('deserializeNode', () => {

    it('decodes every field and reports the consumed length', () => {
      const buffer = buildNode();
      const { length, data } = deserializeNode(buffer);

      assert.equal(length, buffer.length);
      assert.deepEqual(data, {
        replicaId: 1,
        name: 'node-1',
        ip: '127.0.0.1',
        endpoints: {
          tcp: 8090,
          quic: 8091,
          http: 3000,
          websocket: 8081
        },
        role: 'Leader',
        status: 'Healthy'
      });
    });

    it('decodes the follower role and a different status', () => {
      const { data } = deserializeNode(buildNode({
        replicaId: 2,
        role: 1,
        status: 4
      }));

      assert.equal(data.replicaId, 2);
      assert.equal(data.role, 'Follower');
      assert.equal(data.status, 'Maintenance');
    });

    it('throws when the buffer is shorter than 19 bytes', () => {
      assert.throws(
        () => deserializeNode(Buffer.alloc(18)),
        DeserializeError
      );
    });

    it('throws when the name length runs past the end of the buffer', () => {
      const buffer = buildNode();
      buffer.writeUInt32LE(100, 1);

      assert.throws(
        () => deserializeNode(buffer),
        DeserializeError
      );
    });

    it('throws on an unknown role byte', () => {
      assert.throws(
        () => deserializeNode(buildNode({ role: 2 })),
        { message: 'Invalid ClusterNodeRole' }
      );
    });

  });

  describe('deserializeMetadata', () => {

    it('decodes the cluster name and two nodes', () => {
      const first = buildNode();
      const second = buildNode({
        replicaId: 2,
        name: 'node-2',
        ip: '127.0.0.2',
        tcp: 9090,
        quic: 9091,
        http: 4000,
        websocket: 9081,
        role: 1,
        status: 3
      });

      const metadata = deserializeMetadata(
        buildMetadata('test-cluster', [first, second])
      );

      assert.equal(metadata.name, 'test-cluster');
      assert.deepEqual(metadata.nodes, [
        deserializeNode(first).data,
        deserializeNode(second).data
      ]);
      assert.equal(metadata.nodes.length, 2);
    });

  });

});
