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
import type { CommandResponse, RawClient } from '../../client/client.type.js';
import { COMMAND_CODE } from '../command.code.js';
import { CREATE_GROUP } from './create-group.command.js';
import { ensureConsumerGroup } from './ensure-group.virtual.command.js';
import { GET_GROUP } from './get-group.command.js';
import { deserializeConsumerGroup, deserializeConsumerGroupDetails } from './group.utils.js';

/** Builds a well-formed consumer group buffer: [id:u32][partitions:u32][members:u32][nameLen:u8][name]. */
const encodeGroup = (id: number, partitionsCount: number, membersCount: number, name: string) => {
  const nameBytes = Buffer.from(name);
  const buf = Buffer.alloc(13 + nameBytes.length);
  buf.writeUInt32LE(id, 0);
  buf.writeUInt32LE(partitionsCount, 4);
  buf.writeUInt32LE(membersCount, 8);
  buf.writeUInt8(nameBytes.length, 12);
  nameBytes.copy(buf, 13);
  return buf;
};

/** Builds a member: [id:u32][partitions:u32][partition:u32]*. */
const encodeMember = (id: number, partitions: number[]) => {
  const buf = Buffer.alloc(8 + 4 * partitions.length);
  buf.writeUInt32LE(id, 0);
  buf.writeUInt32LE(partitions.length, 4);
  partitions.forEach((partition, index) => buf.writeUInt32LE(partition, 8 + 4 * index));
  return buf;
};

describe('deserializeConsumerGroup', () => {
  it('decodes a valid group', () => {
    assert.deepEqual(deserializeConsumerGroup(encodeGroup(7, 3, 2, 'group-a')), {
      bytesRead: 20,
      data: { id: 7, name: 'group-a', partitionsCount: 3, membersCount: 2 }
    });
  });

  it('decodes a group at a non-zero offset', () => {
    const buf = Buffer.concat([Buffer.alloc(5, 0xff), encodeGroup(7, 3, 2, 'group-a')]);
    const { bytesRead, data } = deserializeConsumerGroup(buf, 5);
    assert.equal(bytesRead, 20);
    assert.deepEqual(data, { id: 7, name: 'group-a', partitionsCount: 3, membersCount: 2 });
  });

  it('rejects an 8-byte buffer with DeserializeError, not RangeError', () => {
    assert.throws(() => deserializeConsumerGroup(Buffer.alloc(8)), DeserializeError);
  });

  it('rejects a truncated name with DeserializeError instead of truncating it', () => {
    const full = encodeGroup(7, 3, 2, 'group-a');
    const truncated = full.subarray(0, 16);
    assert.throws(() => deserializeConsumerGroup(truncated), DeserializeError);
  });

  it('rejects a truncated name at a non-zero offset', () => {
    const full = Buffer.concat([Buffer.alloc(5), encodeGroup(7, 3, 2, 'group-a')]);
    const truncated = full.subarray(0, 5 + 16);
    assert.throws(() => deserializeConsumerGroup(truncated, 5), DeserializeError);
  });
});

describe('deserializeConsumerGroupDetails', () => {
  const group = { id: 7, name: 'group-a', partitionsCount: 3, membersCount: 2 };
  const members = [
    { id: 2, partitionsCount: 1, partitions: [2] },
    { id: 9, partitionsCount: 2, partitions: [0, 1] }
  ];
  const encoded = Buffer.concat([encodeGroup(7, 3, 2, 'group-a'), encodeMember(9, [0, 1]), encodeMember(2, [2])]);

  it('decodes the members that follow the group, by id', () => {
    assert.deepEqual(deserializeConsumerGroupDetails(encoded), { bytesRead: 48, data: { ...group, members } });
  });

  it('decodes a group at a non-zero offset and leaves the bytes after it', () => {
    const buf = Buffer.concat([Buffer.alloc(5, 0xff), encoded, Buffer.alloc(3, 0xff)]);
    assert.deepEqual(deserializeConsumerGroupDetails(buf, 5), { bytesRead: 48, data: { ...group, members } });
  });

  it('decodes a member without partitions and a group without members', () => {
    const idle = Buffer.concat([encodeGroup(7, 3, 1, 'group-a'), encodeMember(4, [])]);
    assert.deepEqual(deserializeConsumerGroupDetails(idle).data.members, [{ id: 4, partitionsCount: 0, partitions: [] }]);
    assert.deepEqual(deserializeConsumerGroupDetails(encodeGroup(7, 3, 0, 'group-a')).data.members, []);
  });

  it('rejects a reply that ends anywhere inside the members', () => {
    for (let length = 20; length < encoded.length; length += 1)
      assert.throws(() => deserializeConsumerGroupDetails(encoded.subarray(0, length)), DeserializeError);
  });

  it('serves the replies of group.get and group.create', () => {
    const reply = (data: Buffer): CommandResponse => ({ status: 0, length: data.length, data });
    assert.deepEqual(GET_GROUP.deserialize(reply(encoded)), { ...group, members });
    assert.equal(GET_GROUP.deserialize(reply(Buffer.alloc(0))), null);
    assert.deepEqual(CREATE_GROUP.deserialize(reply(encodeGroup(7, 3, 0, 'group-a'))),
      { ...group, membersCount: 0, members: [] });
  });
});

describe('ensureConsumerGroup', () => {
  it('finds a group without decoding its members', async () => {
    // The group announces three members and the reply holds none, which only a decoder of the members refuses.
    const data = encodeGroup(7, 3, 3, 'group-a');
    const codes: number[] = [];
    const client = {
      sendCommand: async (code: number): Promise<CommandResponse> => {
        codes.push(code);
        return { status: 0, length: data.length, data };
      }
    } as unknown as RawClient;
    assert.deepEqual(await ensureConsumerGroup(async () => client)(1, 2, 'group-a'),
      { id: 7, name: 'group-a', partitionsCount: 3, membersCount: 3 });
    assert.deepEqual(codes, [COMMAND_CODE.GetGroup]);
  });
});
