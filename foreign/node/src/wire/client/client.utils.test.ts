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
import { deserializeClient } from './client.utils.js';

const clientRecord = (transport: number): Buffer => {
  const address = Buffer.from('127.0.0.1:50000');
  const head = Buffer.alloc(13);
  head.writeUInt32LE(7, 0);
  head.writeUInt32LE(1, 4);
  head.writeUInt8(transport, 8);
  head.writeUInt32LE(address.length, 9);
  const consumerGroupCount = Buffer.alloc(4);
  consumerGroupCount.writeUInt32LE(2);
  return Buffer.concat([head, address, consumerGroupCount]);
};

describe('deserializeClient', () => {
  for (const [code, expected] of [
    [1, 'tcp'],
    [2, 'quic'],
    [4, 'ws'],
    [3, 'unknown_transport_3'],
  ] as const) {
    it(`maps transport code ${code} to ${expected}`, () => {
      assert.equal(deserializeClient(clientRecord(code)).data.transport, expected);
    });
  }

  it('reads the rest of the record', () => {
    const { bytesRead, data } = deserializeClient(clientRecord(4));
    assert.equal(bytesRead, 13 + 15 + 4);
    assert.deepEqual(data, {
      clientId: 7,
      userId: 1,
      transport: 'ws',
      address: '127.0.0.1:50000',
      consumerGroupCount: 2,
    });
  });

  it('reads a client at a nonzero offset and reports only its own size', () => {
    const first = clientRecord(1);
    const second = clientRecord(2);
    const { bytesRead, data } = deserializeClient(Buffer.concat([first, second]), first.length);
    assert.equal(bytesRead, second.length);
    assert.equal(data.transport, 'quic');
  });

  it('rejects a short client record', () => {
    assert.throws(() => deserializeClient(Buffer.alloc(16)), { message: 'Client does not exist' });
  });

  it('rejects a short record at a nonzero offset', () => {
    assert.throws(() => deserializeClient(Buffer.alloc(20), 10), { message: 'Client does not exist' });
  });

  it('rejects a truncated address', () => {
    const truncated = clientRecord(1).subarray(0, -5);
    assert.throws(() => deserializeClient(truncated), { message: 'Client does not exist' });
  });
});
