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
import { deserializeToStream } from './stream.utils.js';
import { serializeOptions, type OptionEntry } from '../options.utils.js';
import { HeaderValue } from '../message/header.utils.js';
import { EncryptionKeySource } from './stream-options.js';
import { DeserializeError } from '../error.utils.js';

/** The fixed part of a stream record, before the two options blocks. */
type StreamFields = {
  id: number,
  createdAtMicros: bigint,
  topicsCount: number,
  sizeBytes: bigint,
  messagesCount: bigint,
  name: string
};

/** Wraps a block in the `u32_le` length prefix both options blocks carry. */
const prefix = (block: Buffer): Buffer => {
  const length = Buffer.alloc(4);
  length.writeUInt32LE(block.length, 0);
  return Buffer.concat([length, block]);
};

/**
 * Builds one stream record: the 33-byte fixed part, the name, then the
 * explicit and derived options blocks, which default to empty.
 */
const streamRecord = (
  fields: StreamFields,
  explicit: OptionEntry[] = [],
  derived: OptionEntry[] = []
): Buffer => {
  const name = Buffer.from(fields.name);
  const fixed = Buffer.alloc(33 + name.length);
  fixed.writeUInt32LE(fields.id, 0);
  fixed.writeBigUInt64LE(fields.createdAtMicros, 4);
  fixed.writeUInt32LE(fields.topicsCount, 12);
  fixed.writeBigUInt64LE(fields.sizeBytes, 16);
  fixed.writeBigUInt64LE(fields.messagesCount, 24);
  fixed.writeUInt8(name.length, 32);
  name.copy(fixed, 33);
  return Buffer.concat([
    fixed,
    prefix(serializeOptions(explicit)),
    prefix(serializeOptions(derived))
  ]);
};

const ORDERS: StreamFields = {
  id: 7,
  createdAtMicros: 1_700_000_000_000_000n,
  topicsCount: 3,
  sizeBytes: 4096n,
  messagesCount: 12n,
  name: 'orders'
};

describe('deserializeToStream', () => {
  it('reads the fixed fields, the name and both options blocks', () => {
    const record = streamRecord(ORDERS);

    const { bytesRead, data: stream } = deserializeToStream(record);

    // 33 fixed + 6 name + 4 per empty options block
    assert.equal(bytesRead, 33 + 6 + 4 + 4);
    assert.equal(bytesRead, record.length);
    assert.equal(stream.id, 7);
    assert.equal(stream.name, 'orders');
    assert.equal(stream.topicsCount, 3);
    assert.equal(stream.sizeBytes, 4096n);
    assert.equal(stream.messagesCount, 12n);
    assert.deepEqual(stream.createdAt, new Date(1_700_000_000_000));
    assert.deepEqual(stream.options, {});
    assert.deepEqual(stream.derivedOptions, {});
    // Both blocks empty, so every option-backed field falls back to its default.
    assert.equal(stream.encryptionKeySource, null);
    assert.equal(stream.encryptionKeyFingerprint, null);
    assert.deepEqual(stream.encryptionKekFingerprints, []);
    assert.equal(stream.shadowOrigin, null);
  });

  it('rejects an empty buffer', () => {
    assert.throws(
      () => deserializeToStream(Buffer.alloc(0)),
      { message: 'Stream does not exist' }
    );
  });

  it('reads a record at a non-zero pos without reaching into the next one', () => {
    const lead = streamRecord({ ...ORDERS, id: 1, name: 'lead' });
    const target = streamRecord(ORDERS);
    const trailer = streamRecord({ ...ORDERS, id: 9, name: 'trailer' });

    const { bytesRead, data: stream } = deserializeToStream(
      Buffer.concat([lead, target, trailer]), lead.length);

    assert.equal(bytesRead, target.length);
    assert.deepEqual(stream, deserializeToStream(target).data);
  });

  it('reports the none key source that a plaintext stream carries', () => {
    const record = streamRecord(ORDERS, [], [
      { key: 'encryption_key_source', value: HeaderValue.String(EncryptionKeySource.None) }
    ]);

    const { data: stream } = deserializeToStream(record);

    assert.equal(stream.encryptionKeySource, EncryptionKeySource.None);
    assert.equal(stream.encryptionKeyFingerprint, null);
    assert.deepEqual(stream.encryptionKekFingerprints, []);
  });

  it('splits the kek fingerprints of an encrypted stream on the comma', () => {
    const record = streamRecord(ORDERS, [], [
      { key: 'encryption_key_source', value: HeaderValue.String(EncryptionKeySource.Server) },
      { key: 'encryption_key_fingerprint', value: HeaderValue.String('aa11') },
      { key: 'encryption_kek_fingerprint', value: HeaderValue.String('bb22,cc33') }
    ]);

    const { bytesRead, data: stream } = deserializeToStream(record);

    assert.equal(bytesRead, record.length);
    assert.equal(stream.encryptionKeySource, EncryptionKeySource.Server);
    assert.equal(stream.encryptionKeyFingerprint, 'aa11');
    assert.deepEqual(stream.encryptionKekFingerprints, ['bb22', 'cc33']);
  });
  it('ignores an encryption key source it does not recognise', () => {
    const record = streamRecord(ORDERS, [], [
      { key: 'encryption_key_source', value: HeaderValue.String('rot13') },
      { key: 'encryption_key_fingerprint', value: HeaderValue.String('ee55') }
    ]);

    const { data: stream } = deserializeToStream(record);

    // The fingerprint still arrives, so the null is the guard and not a parse failure.
    assert.equal(stream.encryptionKeySource, null);
    assert.equal(stream.encryptionKeyFingerprint, 'ee55');
  });

  it('takes the explicit value when both blocks carry the same key', () => {
    // The server writes each key into one block only, so no real response looks
    // like this. The case is here to pin the tie-break the two decoders share,
    // which they resolved in opposite directions before.
    const record = streamRecord(
      ORDERS,
      [{ key: 'encryption_key_source', value: HeaderValue.String(EncryptionKeySource.Stream) }],
      [{ key: 'encryption_key_source', value: HeaderValue.String(EncryptionKeySource.Server) }]
    );

    const { data: stream } = deserializeToStream(record);

    assert.equal(stream.encryptionKeySource, EncryptionKeySource.Stream);
  });

  it('counts the name in bytes, not characters', () => {
    const record = streamRecord({ ...ORDERS, name: 'caf\u00e9' });

    const { bytesRead, data: stream } = deserializeToStream(record);

    assert.equal(stream.name, 'caf\u00e9');
    // Four characters, five UTF-8 bytes
    assert.equal(bytesRead, 33 + 5 + 4 + 4);
  });

  it('rejects a record cut anywhere before its last byte', () => {
    const record = streamRecord(ORDERS);

    // From 1: a zero-length buffer takes the "does not exist" branch instead.
    for (let length = 1; length < record.length; length++)
      assert.throws(
        () => deserializeToStream(record.subarray(0, length)),
        DeserializeError,
        `accepted a ${length}-byte prefix`
      );
  });

  it('rejects a pos that starts past the end of the buffer', () => {
    const record = streamRecord(ORDERS);

    assert.throws(
      () => deserializeToStream(record, record.length + 1),
      DeserializeError
    );
  });

  it('rejects a record carrying real options, cut anywhere before its last byte', () => {
    // A record with empty blocks can only be cut inside a 4-byte length prefix,
    // so it never reaches the cut-inside-the-block path.
    const record = streamRecord(ORDERS, [], [
      { key: 'encryption_key_source', value: HeaderValue.String(EncryptionKeySource.Server) }
    ]);

    for (let length = 1; length < record.length; length++)
      assert.throws(
        () => deserializeToStream(record.subarray(0, length)),
        DeserializeError,
        `accepted a ${length}-byte prefix`
      );
  });

  it('names the stream, not its options, when the cut lands inside the name', () => {
    const record = streamRecord(ORDERS);

    // 35 clears the 33-byte fixed part but falls short of the 6-byte name.
    assert.throws(
      () => deserializeToStream(record.subarray(0, 35)),
      /cannot deserialize stream/
    );
  });
});
