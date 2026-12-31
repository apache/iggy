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

import { toDate } from '../serialize.utils.js';
import { deserializePrefixedOptions, type ParsedOptions } from '../options.utils.js';
import { deserializeBaseTopic, type Topic } from '../topic/topic.utils.js';
import { deserializeError } from '../error.utils.js';
import { EncryptionKeySource } from './stream-options.js';

/**
 * Stream information returned from the server.
 */
export type Stream = {
  /** Stream ID */
  id: number,
  /** Stream name */
  name: string,
  /** Number of topics in the stream */
  topicsCount: number,
  /** Total size of the stream in bytes */
  sizeBytes: bigint,
  /** Total number of messages in the stream */
  messagesCount: bigint,
  /** Stream creation timestamp */
  createdAt: Date,
  /** Options the client explicitly sent at create */
  options: ParsedOptions,
  /** Options the server filled or computes, such as the encryption key source */
  derivedOptions: ParsedOptions,
  /**
   * Who chose the stream's at-rest key. `None` for a plaintext stream, `null` when
   * the server sent no value the enum recognizes
   */
  encryptionKeySource: EncryptionKeySource | null,
  /** Fingerprint of the stream's data key, `null` for a plaintext stream */
  encryptionKeyFingerprint: string | null,
  /** Fingerprints of the server keys wrapping the data key, empty for a plaintext stream */
  encryptionKekFingerprints: string[],
  /**
   * The geo origin whose topics this shadow stream serves, such as `dc-a`,
   * `null` for any other stream
   */
  shadowOrigin: string | null
}

/**
 * A stream with its topics, as the creation and a read of one stream return it.
 * A topic of it carries no partition details.
 */
export type StreamDetails = Stream & {
  /** The topics of the stream, by id */
  topics: Topic[]
};

/**
 * Result of deserializing a stream.
 */
type StreamDeserialized = {
  /** Number of bytes consumed */
  bytesRead: number,
  /** Deserialized stream data */
  data: Stream
};

// id (u32), created_at (u64), topics_count (u32), size_bytes (u64),
// messages_count (u64), name length (u8)
const STREAM_FIXED_SIZE = 33;

/**
 * Deserializes a stream from a buffer.
 *
 * @param r - Buffer containing serialized stream data
 * @param pos - Starting position in the buffer
 * @returns Object with bytes read and deserialized stream data
 * @throws Error if the buffer is empty (stream does not exist)
 * @throws DeserializeError if the buffer ends inside the fixed part or the name
 */
export const deserializeToStream = (r: Buffer, pos = 0): StreamDeserialized => {
  if (r.length === 0)
    throw new Error('Stream does not exist');

  // Two guards, as deserializeClient does: the fixed part, then the name, so a
  // reply cut inside the name names the stream rather than its options block.
  const remaining = r.length - pos;
  if (remaining < STREAM_FIXED_SIZE)
    deserializeError('stream', pos, r.length, STREAM_FIXED_SIZE);

  const nameLength = r.readUInt8(pos + 32);
  const named = STREAM_FIXED_SIZE + nameLength;
  if (remaining < named)
    deserializeError('stream', pos, r.length, named, { nameLength });

  const id = r.readUInt32LE(pos);
  const createdAt = toDate(r.readBigUint64LE(pos + 4));
  const topicsCount = r.readUInt32LE(pos + 12);
  const sizeBytes = r.readBigUint64LE(pos + 16);
  const messagesCount = r.readBigUint64LE(pos + 24);
  const name = r.subarray(pos + STREAM_FIXED_SIZE, pos + named).toString();
  const explicit = deserializePrefixedOptions(r, pos + named);
  const derived = deserializePrefixedOptions(r, pos + named + explicit.bytesRead);
  const text = (key: string) => {
    const value = explicit.options[key] ?? derived.options[key];
    return typeof value === 'string' ? value : null;
  };
  const source = text('encryption_key_source');
  const keks = text('encryption_kek_fingerprint');

  return {
    bytesRead: named + explicit.bytesRead + derived.bytesRead,
    data: {
      id, name, topicsCount, messagesCount, sizeBytes, createdAt,
      options: explicit.options,
      derivedOptions: derived.options,
      encryptionKeySource: Object.values<string>(EncryptionKeySource).includes(source ?? '')
        ? source as EncryptionKeySource : null,
      encryptionKeyFingerprint: text('encryption_key_fingerprint'),
      encryptionKekFingerprints: keks === null ? [] : keks.split(','),
      shadowOrigin: text('shadow_origin')
    }
  };
};

/**
 * Deserializes a stream and the topics that follow it, up to its topic count.
 * The count includes every topic of the stream, but the server leaves out a
 * topic whose stored critical option its build cannot read, so the topics can
 * also end with the reply.
 *
 * @param r - Buffer containing a serialized stream and its topics
 * @param pos - Starting position in the buffer
 * @returns Object with bytes read and the stream with its topics
 */
export const deserializeToStreamDetails = (r: Buffer, pos = 0): { bytesRead: number, data: StreamDetails } => {
  const stream = deserializeToStream(r, pos);
  let bytesRead = stream.bytesRead;
  const topics: Topic[] = [];
  while (topics.length < stream.data.topicsCount && pos + bytesRead < r.length) {
    const topic = deserializeBaseTopic(r, pos + bytesRead);
    bytesRead += topic.bytesRead;
    topics.push({ ...topic.data, partitions: [] });
  }
  topics.sort((left, right) => left.id - right.id);
  return { bytesRead, data: { ...stream.data, topics } };
};
