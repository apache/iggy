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
import { deserializeClient } from './client.utils.js';
import { GET_CLIENT } from './get-client.command.js';
import { GET_CLIENTS } from './get-clients.command.js';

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
    [5, 'ipc'],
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

  it('preserves empty replies for a missing client and an empty list', () => {
    const empty = { status: 0, length: 0, data: Buffer.alloc(0) };
    assert.equal(GET_CLIENT.deserialize(empty), null);
    assert.deepEqual(GET_CLIENTS.deserialize(empty), []);
    assert.throws(() => deserializeClient(empty.data), { message: 'Client does not exist' });
  });

  it('rejects a client truncated at any byte boundary', () => {
    const record = clientRecord(1);
    for (let length = 1; length < record.length; length++) {
      assert.throws(() => deserializeClient(record.subarray(0, length)), DeserializeError, `length ${length}`);
    }
  });

  it('rejects a short header or partial consumer group count on the second client', () => {
    const first = clientRecord(1);
    const second = clientRecord(2);
    for (const tail of [second.subarray(0, 1), second.subarray(0, -1)]) {
      const data = Buffer.concat([first, tail]);
      assert.throws(
        () => GET_CLIENTS.deserialize({ status: 0, length: data.length, data }),
        DeserializeError,
        `second client length ${tail.length}`
      );
    }
  });
});
