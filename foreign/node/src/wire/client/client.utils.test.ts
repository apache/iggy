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
import { deserializeClient, deserializeClientDetails } from './client.utils.js';
import { GET_CLIENT } from './get-client.command.js';
import { GET_CLIENTS } from './get-clients.command.js';
import { GET_ME } from './get-me.command.js';

const clientRecord = (transport: number, userId = 1, groupCount = 2): Buffer => {
  const address = Buffer.from('127.0.0.1:50000');
  const head = Buffer.alloc(13);
  head.writeUInt32LE(7, 0);
  head.writeUInt32LE(userId, 4);
  head.writeUInt8(transport, 8);
  head.writeUInt32LE(address.length, 9);
  const consumerGroupCount = Buffer.alloc(4);
  consumerGroupCount.writeUInt32LE(groupCount);
  return Buffer.concat([head, address, consumerGroupCount]);
};

/** A client record followed by its consumer groups, each a stream id, a topic id and a group id. */
const clientDetailsRecord = (groups: readonly (readonly number[])[]): Buffer => {
  const ids = Buffer.alloc(groups.length * 12);
  groups.forEach((group, index) => group.forEach((id, field) => ids.writeUInt32LE(id, index * 12 + field * 4)));
  return Buffer.concat([clientRecord(1, 1, groups.length), ids]);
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

  it('reads no user id for a client that has not signed in', () => {
    assert.equal(deserializeClient(clientRecord(1, 0xffff_ffff)).data.userId, null);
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

describe('deserializeClientDetails', () => {
  const groups = [[1, 2, 3], [4, 5, 6]];

  it('reads the consumer groups that follow the client', () => {
    const record = clientDetailsRecord(groups);
    const { bytesRead, data } = deserializeClientDetails(record);
    assert.equal(bytesRead, record.length);
    assert.equal(data.consumerGroupCount, 2);
    assert.deepEqual(data.consumerGroups, [
      { streamId: 1, topicId: 2, groupId: 3 },
      { streamId: 4, topicId: 5, groupId: 6 },
    ]);
  });

  it('reads a client without consumer groups', () => {
    assert.deepEqual(deserializeClientDetails(clientDetailsRecord([])).data.consumerGroups, []);
  });

  it('sorts the consumer groups by group id', () => {
    const { data } = deserializeClientDetails(clientDetailsRecord([[1, 1, 9], [2, 2, 4], [3, 3, 7]]));
    assert.deepEqual(data.consumerGroups.map(({ streamId, groupId }) => [streamId, groupId]), [[2, 4], [3, 7], [1, 9]]);
  });

  it('gives the consumer groups to the replies of GetMe and GetClient', () => {
    const data = clientDetailsRecord(groups);
    const reply = { status: 0, length: data.length, data };
    assert.deepEqual(GET_ME.deserialize(reply).consumerGroups.map(({ groupId }) => groupId), [3, 6]);
    assert.deepEqual(GET_CLIENT.deserialize(reply)?.consumerGroups.map(({ groupId }) => groupId), [3, 6]);
  });

  it('rejects a reply that ends inside the consumer groups', () => {
    const record = clientDetailsRecord(groups);
    for (let length = clientRecord(1).length; length < record.length; length++) {
      assert.throws(() => deserializeClientDetails(record.subarray(0, length)), DeserializeError, `length ${length}`);
    }
  });

  for (const invalid of [Number.NaN, 1.9, 2.5, -1, 0x1_0000_0000]) {
    it(`rejects invalid clientId ${invalid} in GET_CLIENT.serialize`, () => {
      assert.throws(
        () => GET_CLIENT.serialize({ clientId: invalid }),
        { name: 'RangeError', message: /clientId/ }
      );
    });
  }
});
