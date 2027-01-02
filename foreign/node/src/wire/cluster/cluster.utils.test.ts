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

import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { deserializeMetadata, deserializeNode } from './cluster.utils.js';

type NodeValues = {
  replicaId: number,
  name: string,
  ip: string,
  tcp: number,
  quic: number,
  http: number,
  websocket: number,
  role: number,
  status: number,
}

const writeLengthPrefixedString = (value: string): Buffer => {
  const text = Buffer.from(value);
  const length = Buffer.alloc(4);
  length.writeUInt32LE(text.length);
  return Buffer.concat([length, text]);
};

const buildNodeBuffer = (values: NodeValues): Buffer => {
  const replicaId = Buffer.from([values.replicaId]);
  const endpoints = Buffer.alloc(8);
  endpoints.writeUInt16LE(values.tcp, 0);
  endpoints.writeUInt16LE(values.quic, 2);
  endpoints.writeUInt16LE(values.http, 4);
  endpoints.writeUInt16LE(values.websocket, 6);

  return Buffer.concat([
    replicaId,
    writeLengthPrefixedString(values.name),
    writeLengthPrefixedString(values.ip),
    endpoints,
    Buffer.from([values.role, values.status])
  ]);
};

const nodeValues = (overrides: Partial<NodeValues> = {}): NodeValues => ({
  replicaId: 7,
  name: 'node-seven',
  ip: '127.0.0.7',
  tcp: 8090,
  quic: 8091,
  http: 3000,
  websocket: 8080,
  role: 0,
  status: 0,
  ...overrides
});

describe('deserializeNode', () => {
  it('decodes all node fields and reports the consumed length', () => {
    const buffer = buildNodeBuffer(nodeValues());

    assert.deepEqual(deserializeNode(buffer), {
      length: buffer.length,
      data: {
        replicaId: 7,
        name: 'node-seven',
        ip: '127.0.0.7',
        endpoints: {
          tcp: 8090,
          quic: 8091,
          http: 3000,
          websocket: 8080
        },
        role: 'Leader',
        status: 'Healthy'
      }
    });
  });

  it('maps every valid role byte to its name', () => {
    for (const [role, name] of [[0, 'Leader'], [1, 'Follower']] as const) {
      const { data } = deserializeNode(buildNodeBuffer(nodeValues({ role })));
      assert.equal(data.role, name);
    }
  });

  it('maps every valid status byte to its name', () => {
    const statuses = [
      'Healthy',
      'Starting',
      'Stopping',
      'Unreachable',
      'Maintenance',
      'Unknown'
    ] as const;

    statuses.forEach((status, value) => {
      const { data } = deserializeNode(buildNodeBuffer(nodeValues({ status: value })));
      assert.equal(data.status, status);
    });
  });

  it('throws when the buffer is shorter than the minimum node size', () => {
    assert.throws(() => deserializeNode(Buffer.alloc(18)), {
      message: 'cannot deserialize cluster node: buffer too small'
    });
  });

  it('throws when the length-prefixed name extends past the buffer', () => {
    const buffer = Buffer.alloc(19);
    buffer.writeUInt32LE(20, 1);

    assert.throws(() => deserializeNode(buffer), {
      message: 'cannot deserialize cluster node: buffer too small'
    });
  });

  it('throws for an unknown role byte', () => {
    assert.throws(
      () => deserializeNode(buildNodeBuffer(nodeValues({ role: 2 }))),
      { message: 'Invalid ClusterNodeRole' }
    );
  });
});

describe('deserializeMetadata', () => {
  it('decodes metadata containing two nodes', () => {
    const name = writeLengthPrefixedString('test-cluster');
    const nodeBuffers = [
      buildNodeBuffer(nodeValues()),
      buildNodeBuffer(nodeValues({
        replicaId: 8,
        name: 'node-eight',
        ip: '127.0.0.8',
        role: 1,
        status: 1
      }))
    ];
    const nodeCount = Buffer.alloc(4);
    nodeCount.writeUInt32LE(nodeBuffers.length);
    const buffer = Buffer.concat([name, nodeCount, ...nodeBuffers]);

    assert.deepEqual(deserializeMetadata(buffer), {
      name: 'test-cluster',
      nodes: [
        {
          replicaId: 7,
          name: 'node-seven',
          ip: '127.0.0.7',
          endpoints: {
            tcp: 8090,
            quic: 8091,
            http: 3000,
            websocket: 8080
          },
          role: 'Leader',
          status: 'Healthy'
        },
        {
          replicaId: 8,
          name: 'node-eight',
          ip: '127.0.0.8',
          endpoints: {
            tcp: 8090,
            quic: 8091,
            http: 3000,
            websocket: 8080
          },
          role: 'Follower',
          status: 'Starting'
        }
      ]
    });
  });
});
