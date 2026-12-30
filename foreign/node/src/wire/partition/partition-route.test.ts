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
import {
  compareEpochView,
  deserializePartitionEpochRoute,
  deserializePartitionRoute,
  serializePartitionRoute
} from './partition-route.js';
import { DeserializeError } from '../error.utils.js';
import { serializeIdentifier } from '../identifier.utils.js';

describe('partition route codec', () => {
  it('decodes the route fields without interpreting view and count as metadata', () => {
    const route = Buffer.from(
      '08070605040302011817161514131211242322213433323107', 'hex');
    assert.deepEqual(deserializePartitionRoute(route), {
      context: { incarnation: 0x0102030405060708n, ownerGeneration: 0n,
        metadataOp: 0x1112131415161718n },
      configurationEpoch: 0n,
      view: 0x21222324, partitionsCount: 0x31323334, primaryReplica: 7
    });
  });

  it('decodes the 33-byte epoch route with u64 configurationEpoch', () => {
    const route = Buffer.from(
      '080706050403020158575655545352511817161514131211242322213433323141', 'hex');
    assert.deepEqual(deserializePartitionEpochRoute(route), {
      context: { incarnation: 0x0102030405060708n, ownerGeneration: 0n,
        metadataOp: 0x1112131415161718n },
      configurationEpoch: 0x5152535455565758n,
      view: 0x21222324, partitionsCount: 0x31323334, primaryReplica: 0x41
    });
  });

  for (const length of [0, 24, 26, 33]) {
    it(`rejects a ${length}-byte legacy route`, () => {
      assert.throws(() => deserializePartitionRoute(Buffer.alloc(length)), DeserializeError);
    });
  }

  for (const length of [0, 25, 32, 34]) {
    it(`rejects a ${length}-byte epoch route`, () => {
      assert.throws(() => deserializePartitionEpochRoute(Buffer.alloc(length)), DeserializeError);
    });
  }

  it('orders (configurationEpoch, view) lexicographically', () => {
    assert.equal(compareEpochView(1n, 0, 0n, 99), 1);
    assert.equal(compareEpochView(0n, 99, 1n, 0), -1);
    assert.equal(compareEpochView(1n, 4, 1n, 3), 1);
    assert.equal(compareEpochView(1n, 3, 1n, 3), 0);
  });

  it('serializes both identifier forms and the concrete partition', () => {
    assert.deepEqual(serializePartitionRoute('stream', 9, 7), Buffer.concat([
      serializeIdentifier('stream'), serializeIdentifier(9), Buffer.from([7, 0, 0, 0])
    ]));
  });

  for (const invalid of [Number.NaN, 1.9, 2.5, -1, 0x1_0000_0000]) {
    it(`rejects invalid partitionId ${invalid}`, () => {
      assert.throws(
        () => serializePartitionRoute('stream', 9, invalid),
        { name: 'RangeError', message: /partitionId/ }
      );
    });
  }
});
