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
import { GET_STREAM } from './get-stream.command.js';
import type { CommandResponse } from '../../client/client.type.js';

/** The fixed fields and the name, then two empty options blocks. */
const entry = (id: number, count: number, name: string): Buffer => {
  const fixed = Buffer.alloc(33);
  fixed.writeUInt32LE(id, 0);
  fixed.writeBigUInt64LE(1_710_000_000_000n, 4);
  fixed.writeUInt32LE(count, 12);
  fixed.writeUInt8(name.length, 32);
  return Buffer.concat([fixed, Buffer.from(name), Buffer.alloc(8)]);
};

const reply = (data: Buffer): CommandResponse => ({ status: 0, length: data.length, data });

describe('GET_STREAM', () => {
  it('reads the topics that follow the stream, by id', () => {
    const data = Buffer.concat([entry(3, 2, 'orders'), entry(5, 1, 'refunds'), entry(2, 4, 'events')]);
    const stream = GET_STREAM.deserialize(reply(data));
    assert.ok(stream);
    assert.equal(stream.name, 'orders');
    assert.equal(stream.topicsCount, 2);
    assert.deepEqual(stream.topics.map(({ id, name, partitionsCount, partitions }) =>
      ({ id, name, partitionsCount, partitions })), [
      { id: 2, name: 'events', partitionsCount: 4, partitions: [] },
      { id: 5, name: 'refunds', partitionsCount: 1, partitions: [] }
    ]);
  });

  // The count includes a topic whose stored critical option the build of the server cannot read,
  // and the server leaves that topic out of the reply.
  it('reads the topics of the reply when the count includes one that the server left out', () => {
    const stream = GET_STREAM.deserialize(reply(Buffer.concat([entry(3, 2, 'orders'), entry(5, 1, 'refunds')])));
    assert.ok(stream);
    assert.equal(stream.topicsCount, 2);
    assert.deepEqual(stream.topics.map(({ id, name }) => ({ id, name })), [{ id: 5, name: 'refunds' }]);
  });

  it('reads a stream without topics with an empty list', () => {
    const stream = GET_STREAM.deserialize(reply(entry(3, 0, 'orders')));
    assert.deepEqual(stream?.topics, []);
  });

  it('reads an empty reply as no stream', () => {
    assert.equal(GET_STREAM.deserialize(reply(Buffer.alloc(0))), null);
  });
});
