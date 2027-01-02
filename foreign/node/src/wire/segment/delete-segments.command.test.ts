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
import { MAX_U32 } from '../../constant.js';
import { DELETE_SEGMENTS } from './delete-segments.command.js';

describe('DeleteSegments', () => {

  describe('serialize', () => {

    it('serializes numeric stream and topic identifiers', () => {
      const serialized = DELETE_SEGMENTS.serialize({
        streamId: 1,
        topicId: 300,
        partitionId: 2,
        segmentsCount: 5
      });

      const expected = Buffer.from([
        1, 4, 1, 0, 0, 0,       // stream id: numeric kind, 4 bytes, 1 (u32 LE)
        1, 4, 0x2c, 0x01, 0, 0, // topic id: numeric kind, 4 bytes, 300 (u32 LE)
        2, 0, 0, 0,             // partition id (u32 LE)
        5, 0, 0, 0              // segments count (u32 LE)
      ]);

      assert.deepEqual(serialized, expected);
    });

    it('serializes string stream and topic identifiers', () => {
      const serialized = DELETE_SEGMENTS.serialize({
        streamId: 'orders',
        topicId: 'events',
        partitionId: 1,
        segmentsCount: 10
      });

      const expected = Buffer.concat([
        Buffer.from([2, 6]),           // stream id: string kind, 6 bytes
        Buffer.from('orders'),
        Buffer.from([2, 6]),           // topic id: string kind, 6 bytes
        Buffer.from('events'),
        Buffer.from([1, 0, 0, 0]),     // partition id (u32 LE)
        Buffer.from([10, 0, 0, 0])     // segments count (u32 LE)
      ]);

      assert.deepEqual(serialized, expected);
    });

    const params = { streamId: 1, topicId: 2, partitionId: 3 };

    for (const [segmentsCount, bytes] of [
      [0, [0, 0, 0, 0]],
      [1, [1, 0, 0, 0]],
      [1000, [0xe8, 0x03, 0, 0]],
      [1001, [0xe9, 0x03, 0, 0]],
      [MAX_U32, [0xff, 0xff, 0xff, 0xff]]
    ] as const) {
      it(`encodes a segment count of ${segmentsCount}`, () => {
        const serialized = DELETE_SEGMENTS.serialize({ ...params, segmentsCount });
        assert.deepEqual(serialized.subarray(-bytes.length), Buffer.from(bytes));
      });
    }

    for (const segmentsCount of [-1, 1001.5, Number.NaN, MAX_U32 + 1]) {
      it(`rejects a segment count of ${segmentsCount}`, () => {
        assert.throws(
          () => DELETE_SEGMENTS.serialize({ ...params, segmentsCount }),
          { name: 'RangeError', message: `segmentsCount must be an integer between 0 and ${MAX_U32}` }
        );
      });
    }

    const counted = { streamId: 1, topicId: 2, segmentsCount: 1 };

    for (const [partitionId, bytes] of [
      [0, [0, 0, 0, 0]],
      [3, [3, 0, 0, 0]],
      [MAX_U32, [0xff, 0xff, 0xff, 0xff]]
    ] as const) {
      it(`encodes a partition id of ${partitionId}`, () => {
        const serialized = DELETE_SEGMENTS.serialize({ ...counted, partitionId });
        // The partition id sits in the four bytes before the segments count.
        assert.deepEqual(serialized.subarray(-8, -4), Buffer.from(bytes));
      });
    }

    for (const partitionId of [-1, 1.5, 0.9, Number.NaN, MAX_U32 + 1]) {
      it(`rejects a partition id of ${partitionId}`, () => {
        assert.throws(
          () => DELETE_SEGMENTS.serialize({ ...counted, partitionId }),
          { name: 'RangeError', message: `partitionId must be an integer between 0 and ${MAX_U32}` }
        );
      });
    }

  });
});
