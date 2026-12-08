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
  head.writeUInt32LE(1, 0);
  head.writeUInt32LE(7, 4);
  head.writeUInt8(transport, 8);
  head.writeUInt32LE(address.length, 9);
  return Buffer.concat([head, address, Buffer.alloc(4)]);
};

describe('deserializeClient', () => {
  for (const [transportCode, transport] of [
    [1, 'tcp'], [2, 'quic'], [5, 'ipc']
  ] as const) {
    it(`reads transport ${transportCode} as ${transport}`, () => {
      assert.equal(deserializeClient(clientRecord(transportCode)).data.transport, transport);
    });
  }
});
