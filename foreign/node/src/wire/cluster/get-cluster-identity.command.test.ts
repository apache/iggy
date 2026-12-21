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
import { COMMAND_CODE } from '../command.code.js';
import { DeserializeError } from '../error.utils.js';
import { u128ToBuf } from '../number.utils.js';
import { formatClusterUid } from './cluster.utils.js';
import { GET_CLUSTER_IDENTITY } from './get-cluster-identity.command.js';

const text = (value: string) => {
  const length = Buffer.alloc(4);
  length.writeUInt32LE(Buffer.byteLength(value));
  return Buffer.concat([length, Buffer.from(value)]);
};

const reply = (name: string, geoOrigin: string, clusterUid: bigint | null, marker = clusterUid === null ? 0 : 1) =>
  Buffer.concat([text(name), text(geoOrigin), Buffer.from([marker]), u128ToBuf(clusterUid ?? 0n)]);

const deserialize = (data: Buffer) =>
  GET_CLUSTER_IDENTITY.deserialize({ status: 0, length: data.length, data });

/** Same bytes as the Rust `ClusterIdentityResponse` layout vector. */
const PINNED_IDENTITY = Buffer.concat([
  Buffer.from('0100000063020000006463010201', 'hex'), Buffer.alloc(14)
]);

describe('GetClusterIdentity', () => {
  it('sends code 19 with an empty payload', () => {
    assert.equal(GET_CLUSTER_IDENTITY.code, COMMAND_CODE.GetClusterIdentity);
    assert.equal(GET_CLUSTER_IDENTITY.code, 19);
    assert.equal(GET_CLUSTER_IDENTITY.serialize().length, 0);
  });

  it('reads the documented layout', () => {
    assert.equal(PINNED_IDENTITY.length, 28);
    assert.deepEqual(deserialize(PINNED_IDENTITY), { name: 'c', geoOrigin: 'dc', clusterUid: 0x0102n });
    assert.deepEqual(reply('c', 'dc', 0x0102n), PINNED_IDENTITY);
  });

  it('reads a uid above 64 bits without losing precision', () => {
    const clusterUid = (1n << 128n) - 3n;
    assert.deepEqual(
      deserialize(reply('iggy-cluster', 'dc-a', clusterUid)),
      { name: 'iggy-cluster', geoOrigin: 'dc-a', clusterUid }
    );
  });

  it('reads marker 0 as no uid, also when the uid bytes are set', () => {
    assert.equal(deserialize(reply('iggy-cluster', 'dc-a', null)).clusterUid, null);
    assert.equal(deserialize(reply('iggy-cluster', 'dc-a', 9n, 0)).clusterUid, null);
  });

  it('keeps a zero uid that the marker announces', () => {
    assert.equal(deserialize(reply('iggy-cluster', 'dc-a', 0n)).clusterUid, 0n);
  });

  it('reads an empty geo origin as none', () => {
    assert.deepEqual(deserialize(reply('', '', null)), { name: '', geoOrigin: null, clusterUid: null });
  });

  it('counts the name lengths in bytes, not characters', () => {
    assert.deepEqual(
      deserialize(reply('clüster', 'dc-ü', 1n)),
      { name: 'clüster', geoOrigin: 'dc-ü', clusterUid: 1n }
    );
  });

  it('refuses a uid marker other than 0 or 1', () => {
    for (const marker of [2, 255])
      assert.throws(() => deserialize(reply('iggy-cluster', 'dc-a', 9n, marker)), DeserializeError);
  });

  it('refuses every truncation of a valid reply', () => {
    const bytes = reply('iggy-cluster', 'dc-a', 9n);
    for (let end = 0; end < bytes.length; end++)
      assert.throws(() => deserialize(bytes.subarray(0, end)), DeserializeError, `truncation at byte ${end}`);
  });

  it('refuses a name that is not UTF-8', () => {
    const bytes = reply('c', 'dc', 9n);
    bytes[4] = 0xff;
    assert.throws(() => deserialize(bytes), DeserializeError);
  });

  it('does not change the reply bytes', () => {
    const bytes = reply('iggy-cluster', 'dc-a', (1n << 128n) - 3n);
    const before = Buffer.from(bytes);
    deserialize(bytes);
    assert.deepEqual(bytes, before);
  });
});

describe('formatClusterUid', () => {
  it('prints 32 lowercase hex characters', () => {
    assert.equal(formatClusterUid(0x0102n), '00000000000000000000000000000102');
    assert.equal(formatClusterUid((1n << 128n) - 3n), 'fffffffffffffffffffffffffffffffd');
    assert.equal(formatClusterUid(0n), '0'.repeat(32));
  });

  it('refuses a value that is not a u128', () => {
    assert.throws(() => formatClusterUid(-1n), RangeError);
    assert.throws(() => formatClusterUid(1n << 128n), RangeError);
  });
});
