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
  deserializeBaseTopic, deserializePartition, deserializeTopic, GeoMode, TopicType
} from './topic.utils.js';
import { serializeOptions } from '../options.utils.js';
import { HeaderValue } from '../message/header.utils.js';
import { DeserializeError } from '../error.utils.js';

/** Same bytes as the Rust `PartitionResponse` round-trip vector. */
const PINNED_PARTITION = Buffer.from(
  '01000000004cf1238e0100000200000063000000000000000004000000000000640000000000000017000000000000000000000000000000650000000000000003010304020104',
  'hex'
);

const partitionEntry = (id: number, members: number[], inSyncMembers: number[]): Buffer => {
  const counters = Buffer.alloc(64);
  counters.writeUInt32LE(id, 0);
  counters.writeBigUInt64LE(1_710_000_000_000n, 4);
  counters.writeUInt32LE(id, 12);
  counters.writeBigUInt64LE(BigInt(id) * 10n, 16);
  counters.writeBigUInt64LE(BigInt(id) * 100n, 24);
  counters.writeBigUInt64LE(BigInt(id) * 11n, 32);
  counters.writeBigUInt64LE(BigInt(id) + 20n, 40);
  counters.writeBigUInt64LE(BigInt(id) + 30n, 48);
  counters.writeBigUInt64LE(BigInt(id) + 40n, 56);
  return Buffer.concat([
    counters,
    Buffer.from([members.length, ...members]),
    Buffer.from([inSyncMembers.length, ...inSyncMembers])
  ]);
};

const topicHeader = (partitionsCount: number): Buffer => {
  const fixed = Buffer.alloc(34);
  fixed.writeUInt32LE(9, 0);
  fixed.writeUInt32LE(partitionsCount, 12);
  fixed.writeUInt8(1, 32);
  fixed.write('t', 33);
  return Buffer.concat([fixed, Buffer.alloc(8)]);
};

describe('deserializeBaseTopic', () => {
  it('uses the 33-byte fixed layout with settings in two options blocks', () => {
    const fixed = Buffer.alloc(34);
    fixed.writeUInt32LE(7, 0);
    fixed.writeBigUInt64LE(1_710_000_000_000n, 4);
    fixed.writeUInt32LE(3, 12);
    fixed.writeBigUInt64LE(4096n, 16);
    fixed.writeBigUInt64LE(12n, 24);
    fixed.writeUInt8(1, 32);
    fixed.write('t', 33);

    const explicit = serializeOptions([
      { key: 'message_expiry', value: HeaderValue.Uint64(86_400_000_000n) }
    ]);
    const derived = serializeOptions([
      { key: 'compression_algorithm', value: HeaderValue.String('gzip') },
      { key: 'max_topic_size', value: HeaderValue.Uint64(1_000_000n) }
    ]);
    const prefix = (block: Buffer) => {
      const len = Buffer.alloc(4);
      len.writeUInt32LE(block.length, 0);
      return Buffer.concat([len, block]);
    };
    const data = Buffer.concat([fixed, prefix(explicit), prefix(derived)]);

    const { bytesRead, data: topic } = deserializeBaseTopic(data);

    assert.equal(bytesRead, data.length);
    assert.equal(topic.id, 7);
    assert.equal(topic.partitionsCount, 3);
    assert.equal(topic.messageExpiry, 86_400_000_000n);
    assert.equal(topic.compressionAlgorithm, 2);
    assert.equal(topic.maxTopicSize, 1_000_000n);
    assert.equal(topic.sizeBytes, 4096n);
    assert.equal(topic.messagesCount, 12n);
    assert.equal(topic.name, 't');
    assert.deepEqual(topic.options, { message_expiry: 86_400_000_000n });
    assert.deepEqual(topic.derivedOptions, {
      compression_algorithm: 'gzip',
      max_topic_size: 1_000_000n
    });
  });

  it('skips empty options blocks and falls back to the catalog defaults', () => {
    const fixed = Buffer.alloc(34);
    fixed.writeUInt32LE(1, 0);
    fixed.writeUInt32LE(2, 12);
    fixed.writeUInt8(1, 32);
    fixed.write('t', 33);
    const data = Buffer.concat([fixed, Buffer.alloc(8)]);

    const { bytesRead, data: topic } = deserializeBaseTopic(data);

    assert.equal(bytesRead, data.length);
    assert.equal(topic.partitionsCount, 2);
    assert.deepEqual(topic.options, {});
    assert.deepEqual(topic.derivedOptions, {});
    assert.equal(topic.compressionAlgorithm, 1);
    assert.equal(topic.messageExpiry, 0xffff_ffff_ffff_ffffn);
    assert.equal(topic.maxTopicSize, 0xffff_ffff_ffff_ffffn);
    assert.equal(topic.segmentMaxAge, 0xffff_ffff_ffff_ffffn);
    assert.equal(topic.tieredStorage, false);
    assert.equal(topic.localRetentionAge, 86_400_000_000n);
    assert.equal(topic.localRetentionSize, 0xffff_ffff_ffff_ffffn);
    assert.equal(topic.topicType, TopicType.Normal);
    assert.equal(topic.geoMode, null);
    assert.equal(topic.readCacheSize, null);
    assert.equal(topic.readAhead, null);
  });

  it('reads a 0n read cache size as 0n and an unset readahead as null', () => {
    const fixed = Buffer.alloc(34);
    fixed.writeUInt8(1, 32);
    fixed.write('t', 33);
    const explicit = serializeOptions([{ key: 'read_cache_size', value: HeaderValue.Uint64(0n) }]);
    const length = Buffer.alloc(4);
    length.writeUInt32LE(explicit.length, 0);

    const { data: topic } = deserializeBaseTopic(Buffer.concat([fixed, length, explicit, Buffer.alloc(4)]));

    assert.equal(topic.readCacheSize, 0n);
    assert.equal(topic.readAhead, null);
  });

  it('reads the topic type and the geo mode of a geo topic from either options block', () => {
    const fixed = Buffer.alloc(34);
    fixed.writeUInt32LE(4, 0);
    fixed.writeUInt32LE(1, 12);
    fixed.writeUInt8(1, 32);
    fixed.write('g', 33);
    const prefix = (block: Buffer) => {
      const len = Buffer.alloc(4);
      len.writeUInt32LE(block.length, 0);
      return Buffer.concat([len, block]);
    };
    const explicit = serializeOptions([{ key: 'topic_type', value: HeaderValue.String('geo') }]);
    const derived = serializeOptions([{ key: 'geo_mode', value: HeaderValue.String('geo_tiered') }]);
    const data = Buffer.concat([fixed, prefix(explicit), prefix(derived)]);

    const { bytesRead, data: topic } = deserializeBaseTopic(data);

    assert.equal(bytesRead, data.length);
    assert.equal(topic.topicType, TopicType.Geo);
    assert.equal(topic.geoMode, GeoMode.GeoTiered);
    assert.deepEqual(topic.options, { topic_type: 'geo' });
    assert.deepEqual(topic.derivedOptions, { geo_mode: 'geo_tiered' });
  });

  it('takes the explicit value when both blocks carry the same key', () => {
    // The counterpart of the stream decoder's case: the same tie-break, pinned
    // on the decoder that already resolved it this way.
    const fixed = Buffer.alloc(34);
    fixed.writeUInt32LE(4, 0);
    fixed.writeUInt32LE(1, 12);
    fixed.writeUInt8(1, 32);
    fixed.write('g', 33);
    const prefix = (block: Buffer) => {
      const len = Buffer.alloc(4);
      len.writeUInt32LE(block.length, 0);
      return Buffer.concat([len, block]);
    };
    const explicit = serializeOptions([{ key: 'topic_type', value: HeaderValue.String('geo') }]);
    const derived = serializeOptions([{ key: 'topic_type', value: HeaderValue.String('normal') }]);
    const data = Buffer.concat([fixed, prefix(explicit), prefix(derived)]);

    const { data: topic } = deserializeBaseTopic(data);

    assert.equal(topic.topicType, TopicType.Geo);
  });

  it('reads a geo_link topic with the tiering and durabilities its mode fixes', () => {
    const fixed = Buffer.alloc(34);
    fixed.writeUInt8(1, 32);
    fixed.write('l', 33);
    const prefix = (block: Buffer) => {
      const len = Buffer.alloc(4);
      len.writeUInt32LE(block.length, 0);
      return Buffer.concat([len, block]);
    };
    const explicit = serializeOptions([
      { key: 'geo_mode', value: HeaderValue.String('geo_link') },
      { key: 'topic_type', value: HeaderValue.String('geo') }
    ]);
    const derived = serializeOptions([
      { key: 'consumer_offset_durability', value: HeaderValue.String('persisted') },
      { key: 'durability', value: HeaderValue.String('persisted') },
      { key: 'tiered_storage', value: HeaderValue.Bool(true) }
    ]);

    const { data: topic } = deserializeBaseTopic(Buffer.concat([fixed, prefix(explicit), prefix(derived)]));

    assert.equal(topic.topicType, TopicType.Geo);
    assert.equal(topic.geoMode, GeoMode.GeoLink);
    assert.equal(topic.tieredStorage, true);
    assert.deepEqual(topic.options, { geo_mode: 'geo_link', topic_type: 'geo' });
    assert.deepEqual(topic.derivedOptions, {
      consumer_offset_durability: 'persisted', durability: 'persisted', tiered_storage: true
    });
  });

  it('reads a mode this build does not know as geo, and no mode on a normal topic', () => {
    const topicWith = (topicType: string) => {
      const fixed = Buffer.alloc(34);
      fixed.writeUInt8(1, 32);
      fixed.write('u', 33);
      const explicit = serializeOptions([
        { key: 'geo_mode', value: HeaderValue.String('geo_later') },
        { key: 'topic_type', value: HeaderValue.String(topicType) }
      ]);
      const length = Buffer.alloc(4);
      length.writeUInt32LE(explicit.length, 0);
      return deserializeBaseTopic(Buffer.concat([fixed, length, explicit, Buffer.alloc(4)])).data;
    };

    assert.equal(topicWith('geo').geoMode, GeoMode.Geo);
    assert.equal(topicWith('normal').geoMode, null);
  });

  it('rejects a header carrying real options, cut anywhere before its last byte', () => {
    // A header with empty blocks can only be cut inside a 4-byte length prefix,
    // so it never reaches the cut-inside-the-block path.
    const block = serializeOptions([
      { key: 'compression_algorithm', value: HeaderValue.String('gzip') }
    ]);
    const len = Buffer.alloc(4);
    len.writeUInt32LE(block.length, 0);
    const header = Buffer.concat([topicHeader(3).subarray(0, 34), Buffer.alloc(4), len, block]);

    for (let length = 0; length < header.length; length++)
      assert.throws(
        () => deserializeBaseTopic(header.subarray(0, length)),
        DeserializeError,
        `accepted a ${length}-byte prefix`
      );
  });

  it('names the topic, not its options, when the cut lands inside the name', () => {
    // topicHeader carries a 1-byte name, so 33 falls one byte short of it.
    assert.throws(
      () => deserializeBaseTopic(topicHeader(3).subarray(0, 33)),
      /cannot deserialize topic/
    );
  });

  it('rejects a header cut anywhere before its last byte', () => {
    // deserializeTopic owns the empty-buffer message, so this inner decoder
    // treats a zero-length buffer as a truncated reply too.
    const header = topicHeader(3);

    for (let length = 0; length < header.length; length++)
      assert.throws(
        () => deserializeBaseTopic(header.subarray(0, length)),
        DeserializeError,
        `accepted a ${length}-byte prefix`
      );
  });
});

describe('deserializeBaseTopic durations', () => {
  const topicWith = (topicType: string) => {
    const fixed = Buffer.alloc(34);
    fixed.writeUInt32LE(4, 0);
    fixed.writeUInt8(1, 32);
    fixed.write('g', 33);
    const explicit = serializeOptions([
      { key: 'consumer_offset_upload_interval', value: HeaderValue.Uint64(0n) },
      { key: 'tombstone_grace', value: HeaderValue.Uint64(3_600_000_000n) },
      { key: 'topic_type', value: HeaderValue.String(topicType) }
    ]);
    const length = Buffer.alloc(4);
    length.writeUInt32LE(explicit.length, 0);
    return deserializeBaseTopic(Buffer.concat([fixed, length, explicit, Buffer.alloc(4)])).data;
  };

  it('reads the durations a geo topic sets, 0n included, and null for the unset ones', () => {
    const topic = topicWith('geo');
    assert.equal(topic.consumerOffsetUploadInterval, 0n);
    assert.equal(topic.tombstoneGrace, 3_600_000_000n);
    assert.equal(topic.freshUploadInterval, null);
    assert.equal(topic.positionsPublishInterval, null);
    assert.equal(topic.positionsResumeTimeout, null);
    assert.equal(topic.longTermRewriteMaxInterval, null);
  });

  it('ignores durations stored on a normal topic', () => {
    const topic = topicWith('normal');
    assert.equal(topic.consumerOffsetUploadInterval, null);
    assert.equal(topic.tombstoneGrace, null);
  });
});

describe('deserializePartition', () => {
  it('decodes the pinned vector with its member and in-sync lists', () => {
    assert.equal(PINNED_PARTITION.length, 71);

    const { bytesRead, data: partition } = deserializePartition(PINNED_PARTITION);

    assert.equal(bytesRead, 71);
    assert.deepEqual(partition, {
      id: 1,
      createdAt: new Date(1_710_000_000),
      segmentsCount: 2,
      currentOffset: 99n,
      sizeBytes: 1024n,
      messagesCount: 100n,
      context: { incarnation: 23n, ownerGeneration: 0n, metadataOp: 101n },
      members: [1, 3, 4],
      inSyncMembers: [1, 4]
    });
  });

  it('reads two empty node lists as a 66-byte entry', () => {
    const entry = partitionEntry(5, [], []);
    assert.equal(entry.length, 66);

    const { bytesRead, data: partition } = deserializePartition(entry);

    assert.equal(bytesRead, 66);
    assert.equal(partition.id, 5);
    assert.deepEqual(partition.members, []);
    assert.deepEqual(partition.inSyncMembers, []);
  });

  it('decodes from a non-zero position', () => {
    const data = Buffer.concat([Buffer.from([0xaa, 0xbb, 0xcc]), PINNED_PARTITION]);

    const { bytesRead, data: partition } = deserializePartition(data, 3);

    assert.equal(bytesRead, 71);
    assert.deepEqual(partition.members, [1, 3, 4]);
    assert.deepEqual(partition.inSyncMembers, [1, 4]);
  });

  it('rejects an entry cut anywhere before its last byte', () => {
    for (let length = 0; length < PINNED_PARTITION.length; length++)
      assert.throws(
        () => deserializePartition(PINNED_PARTITION.subarray(0, length)),
        DeserializeError,
        `accepted a ${length}-byte prefix`
      );
  });
});

describe('deserializeTopic', () => {
  it('advances by the bytes each partition entry consumed', () => {
    const partitions = [
      partitionEntry(1, [1, 3, 4], [1, 4]),
      partitionEntry(2, [], []),
      partitionEntry(3, [0, 1, 2], [0])
    ];
    assert.deepEqual(partitions.map((entry) => entry.length), [71, 66, 70]);
    const data = Buffer.concat([topicHeader(3), ...partitions]);

    const { bytesRead, data: topic } = deserializeTopic(data);

    assert.equal(bytesRead, data.length);
    assert.equal(topic.partitionsCount, 3);
    assert.deepEqual(
      topic.partitions.map(({ id, segmentsCount, messagesCount, context, members, inSyncMembers }) =>
        ({ id, segmentsCount, messagesCount, context, members, inSyncMembers })),
      [
        {
          id: 1, segmentsCount: 1, messagesCount: 11n,
          context: { incarnation: 21n, ownerGeneration: 31n, metadataOp: 41n },
          members: [1, 3, 4], inSyncMembers: [1, 4]
        },
        {
          id: 2, segmentsCount: 2, messagesCount: 22n,
          context: { incarnation: 22n, ownerGeneration: 32n, metadataOp: 42n },
          members: [], inSyncMembers: []
        },
        {
          id: 3, segmentsCount: 3, messagesCount: 33n,
          context: { incarnation: 23n, ownerGeneration: 33n, metadataOp: 43n },
          members: [0, 1, 2], inSyncMembers: [0]
        }
      ]
    );
  });

  it('rejects a response holding fewer partitions than the header counts', () => {
    const data = Buffer.concat([topicHeader(2), PINNED_PARTITION]);

    assert.throws(() => deserializeTopic(data), DeserializeError);
  });
});
