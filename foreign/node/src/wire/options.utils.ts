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

import { HeaderKind } from './message/header.type.js';
import {
  serializeHeaders,
  serializeHeaderValue,
  deserializeHeaderValue,
  HeaderKeyFactory,
  type HeaderValue,
  type ParsedHeaderValue,
} from './message/header.utils.js';
import { OptionFlag, OptionsScope } from './system/describe-options.command.js';
import { deserializeError, DeserializeError } from './error.utils.js';

/** Byte length of the `u32_le` prefix that precedes an options block. */
const OPTIONS_LENGTH_PREFIX_SIZE = 4;

/** Maximum number of key-value entries in one options block. */
export const MAX_OPTIONS = 1024;

/**
 * Maximum total byte length of an encoded options block.
 *
 * Mirrors the Rust `MAX_OPTIONS_BYTES`, which in turn mirrors the user-headers
 * budget: options ride that codec and inherit its limit.
 */
export const MAX_OPTIONS_BYTES = 100 * 1000;

/**
 * Key and value length bound, in encoded bytes rather than characters.
 * Inherited from the header-field codec rather than being an options-specific
 * rule: the server refuses a block carrying a field outside this range.
 */
const MAX_HEADER_FIELD_LENGTH = 255;

/** Stream option keys a client can name: create, update, reset or read. */
export const StreamOptionKey = {
  Name: 'name',
  EncryptionKey: 'encryption_key',
  EncryptionKeySource: 'encryption_key_source',
  EncryptionKeyFingerprint: 'encryption_key_fingerprint',
  EncryptionKekFingerprint: 'encryption_kek_fingerprint',
  ShadowOrigin: 'shadow_origin'
} as const;

export type StreamOptionKey = typeof StreamOptionKey[keyof typeof StreamOptionKey];

/** Topic option keys a client can name: create, update, reset or read. */
export const TopicOptionKey = {
  Name: 'name',
  CompressionAlgorithm: 'compression_algorithm',
  MessageExpiry: 'message_expiry',
  MaxTopicSize: 'max_topic_size',
  SegmentSize: 'segment_size',
  Durability: 'durability',
  ConsumerOffsetDurability: 'consumer_offset_durability',
  PartitionResizePolicy: 'partition_resize_policy',
  MessagesRequiredToSave: 'messages_required_to_save',
  SizeOfMessagesRequiredToSave: 'size_of_messages_required_to_save',
  PreallocateSegments: 'preallocate_segments',
  ReplicationFactor: 'replication_factor',
  SegmentMaxAge: 'segment_max_age',
  TieredStorage: 'tiered_storage',
  LocalRetentionAge: 'local_retention_age',
  LocalRetentionSize: 'local_retention_size',
  TopicType: 'topic_type',
  GeoMode: 'geo_mode',
  FreshUploadInterval: 'fresh_upload_interval',
  ConsumerOffsetUploadInterval: 'consumer_offset_upload_interval',
  PositionsPublishInterval: 'positions_publish_interval',
  TombstoneGrace: 'tombstone_grace',
  PositionsResumeTimeout: 'positions_resume_timeout',
  LongTermRewriteMaxInterval: 'long_term_rewrite_max_interval',
  ReadCacheSize: 'read_cache_size',
  ReadAhead: 'read_ahead'
} as const;

export type TopicOptionKey = typeof TopicOptionKey[keyof typeof TopicOptionKey];

/** User option keys a client can name: create, update, reset or read. */
export const UserOptionKey = {
  Username: 'username',
  Status: 'status'
} as const;

export type UserOptionKey = typeof UserOptionKey[keyof typeof UserOptionKey];

/** What the server catalog lets a client do with one key. */
export type OptionDescriptor = {
  scopes: readonly OptionsScope[],
  /** `OptionFlag` bits, as `describeOptions` reports them */
  flags: number,
  /** Written only by the server, never accepted and never returned */
  internal: boolean,
  /**
   * A bool an update may set to `true`, never to `false`, and may not reset.
   * `describeOptions` reports such a key as updatable and not resettable.
   */
  enableOnly?: true
};

const { Topic, Stream, User } = OptionsScope;
const { Updatable, Resettable, Secret, ReadOnly, Critical } = OptionFlag;

/** The server option catalog in catalog order. */
export const OPTION_CATALOG: ReadonlyMap<string, OptionDescriptor> = new Map([
  ['name', { scopes: [Stream, Topic], flags: Updatable, internal: false }],
  ['username', { scopes: [User], flags: Updatable, internal: false }],
  ['status', { scopes: [User], flags: Updatable, internal: false }],
  ['compression_algorithm', { scopes: [Topic], flags: 0, internal: false }],
  ['message_expiry', { scopes: [Topic], flags: Updatable | Resettable, internal: false }],
  ['max_topic_size', { scopes: [Topic], flags: Updatable | Resettable, internal: false }],
  ['segment_size', { scopes: [Topic], flags: 0, internal: false }],
  ['durability', { scopes: [Topic], flags: 0, internal: false }],
  ['consumer_offset_durability', { scopes: [Topic], flags: 0, internal: false }],
  ['partition_resize_policy', { scopes: [Topic], flags: 0, internal: false }],
  ['messages_required_to_save', { scopes: [Topic], flags: 0, internal: false }],
  ['size_of_messages_required_to_save', { scopes: [Topic], flags: 0, internal: false }],
  ['preallocate_segments', { scopes: [Topic], flags: 0, internal: false }],
  ['replication_factor', { scopes: [Topic], flags: 0, internal: false }],
  ['encryption_key', { scopes: [Stream], flags: Secret | Critical, internal: false }],
  ['encryption_key_wrapped', { scopes: [Stream], flags: Critical, internal: true }],
  ['encryption_key_source', { scopes: [Stream], flags: ReadOnly, internal: false }],
  ['encryption_key_fingerprint', { scopes: [Stream], flags: ReadOnly, internal: false }],
  ['encryption_kek_fingerprint', { scopes: [Stream], flags: ReadOnly, internal: false }],
  ['segment_max_age', { scopes: [Topic], flags: Critical, internal: false }],
  ['tiered_storage', { scopes: [Topic], flags: Updatable | Critical, internal: false, enableOnly: true }],
  ['local_retention_age', { scopes: [Topic], flags: Updatable | Resettable, internal: false }],
  ['local_retention_size', { scopes: [Topic], flags: Updatable | Resettable, internal: false }],
  ['topic_type', { scopes: [Topic], flags: Critical, internal: false }],
  ['geo_mode', { scopes: [Topic], flags: Updatable | Critical, internal: false }],
  ['fresh_upload_interval', { scopes: [Topic], flags: Updatable, internal: false }],
  ['consumer_offset_upload_interval', { scopes: [Topic], flags: Updatable, internal: false }],
  ['positions_publish_interval', { scopes: [Topic], flags: Updatable, internal: false }],
  ['tombstone_grace', { scopes: [Topic], flags: Updatable, internal: false }],
  ['positions_resume_timeout', { scopes: [Topic], flags: Updatable, internal: false }],
  ['long_term_rewrite_max_interval', { scopes: [Topic], flags: Updatable, internal: false }],
  ['read_cache_size', { scopes: [Topic], flags: Updatable, internal: false }],
  ['read_ahead', { scopes: [Topic], flags: Updatable, internal: false }],
  ['shadow_origin', { scopes: [Stream], flags: ReadOnly, internal: false }],
  ['critical_keys', { scopes: [Stream, Topic, User], flags: 0, internal: true }]
]);

/** A resource option entry: UTF-8 string key with a typed value. */
export type OptionEntry = {
  key: string,
  value: HeaderValue
};

/** Deserialized options block keyed by option name. */
export type ParsedOptions = Record<string, ParsedHeaderValue>;

/** Result of deserializing a length-prefixed options block. */
export type OptionsDeserialized = {
  /** Number of bytes consumed, length prefix included */
  bytesRead: number,
  /** Deserialized options */
  options: ParsedOptions
};

/**
 * Keeps the last entry for each key, preserving first-seen order.
 *
 * A block carrying a key twice is refused whole by wire validation, so callers
 * that append their own entries ahead of the typed ones rely on this to let the
 * typed value win.
 */
export const dedupeOptions = (options: OptionEntry[]): OptionEntry[] => {
  const byKey = new Map<string, OptionEntry>();
  for (const entry of options)
    byKey.set(entry.key, entry);
  return [...byKey.values()];
};

/**
 * Orders entries by key bytes, the order the server's own encoders write, so a
 * command block is byte-identical to the one any other SDK sends.
 */
export const sortOptions = (options: OptionEntry[]): OptionEntry[] =>
  [...options].sort((left, right) =>
    Buffer.compare(Buffer.from(left.key), Buffer.from(right.key)));

/**
 * Rejects a key or value the codec cannot express.
 *
 * `serializeHeaders` writes whatever field length it is handed, so without
 * this the block leaves here well-formed and comes back as a generic server
 * error naming neither the key nor the bound it broke.
 */
const checkFieldLength = (length: number, field: string): void => {
  if (length < 1 || length > MAX_HEADER_FIELD_LENGTH)
    throw new Error(
      `Invalid option ${field} length: ${length} bytes, ` +
      `must be between 1 and ${MAX_HEADER_FIELD_LENGTH}`);
};

/**
 * Serializes resource options into a TLV block.
 * Reuses the user-headers TLV encoding: each field is
 * `[kind:u8][len:u32_le][bytes]`, alternating key, value.
 * Empty options serialize to zero bytes.
 *
 * @param options - Option entries to serialize
 * @returns Serialized options block
 * @throws Error if an options constraint is violated
 */
export const serializeOptions = (options: OptionEntry[]): Buffer => {
  if (options.length > MAX_OPTIONS)
    throw new Error(
      `Options block has ${options.length} entries, exceeds maximum ${MAX_OPTIONS}`);

  for (const { key, value } of options) {
    checkFieldLength(Buffer.byteLength(key), `key '${key}'`);
    checkFieldLength(
      serializeHeaderValue(value).length, `value for key '${key}'`);
  }

  const block = serializeHeaders(options.map(({ key, value }) =>
    ({ key: HeaderKeyFactory.String(key), value })));

  if (block.length > MAX_OPTIONS_BYTES)
    throw new Error(
      `Options block is ${block.length} bytes, exceeds maximum ${MAX_OPTIONS_BYTES}`);

  return block;
};

/**
 * Deserializes a bare options TLV block spanning `[pos, end)`.
 *
 * @param p - Buffer containing the options block
 * @param pos - Starting position of the block
 * @param end - End position of the block (exclusive)
 * @returns Deserialized options keyed by option name
 * @throws Error if a key is not a string or the block is malformed
 */
export const deserializeOptions = (
  p: Buffer, pos = 0, end = p.length
): ParsedOptions => {
  const options: ParsedOptions = {};
  while (pos < end) {
    const keyKind = p.readUInt8(pos);
    if (keyKind !== HeaderKind.String)
      throw new Error(`Option key kind ${keyKind} is not a string`);
    const keyLength = p.readUInt32LE(pos + 1);
    if (keyLength < 1 || keyLength > MAX_HEADER_FIELD_LENGTH)
      throw new Error(
        `Invalid option key length: ${keyLength}, ` +
        `must be between 1 and ${MAX_HEADER_FIELD_LENGTH}`);
    if (pos + 5 + keyLength > end)
      throw new Error('Option key overruns the block');
    const key = p.subarray(pos + 5, pos + 5 + keyLength).toString();
    pos += 5 + keyLength;

    const valueKind = p.readUInt8(pos);
    const valueLength = p.readUInt32LE(pos + 1);
    if (pos + 5 + valueLength > end)
      throw new Error(`Option value for key '${key}' overruns the block`);
    const valueBytes = p.subarray(pos + 5, pos + 5 + valueLength);
    pos += 5 + valueLength;

    let value: ParsedHeaderValue;
    try {
      value = deserializeHeaderValue(valueKind, valueBytes);
    } catch {
      // Unknown value kinds stay raw bytes, mirroring the wire
      // forward-compatibility contract for options.
      value = valueBytes;
    }
    options[key] = value;
  }
  return options;
};

/**
 * Deserializes a `u32_le`-length-prefixed options block at `pos`.
 *
 * A response carries two of these blocks in order, explicit then derived. The
 * server writes each key into one block only, so a key never appears in both.
 * Where a decoder resolves a key either block could carry, explicit wins, the
 * order `resource_options_from_wire_split` uses in
 * `core/common/src/wire_conversions.rs`.
 *
 * @param p - Buffer containing `[options_len:u32_le][options TLV]`
 * @param pos - Starting position of the length prefix
 * @returns Bytes consumed (prefix included) and deserialized options
 * @throws DeserializeError if the buffer ends inside the prefix or the block
 */
export const deserializePrefixedOptions = (
  p: Buffer, pos = 0
): OptionsDeserialized => {
  // A buffer that ends inside the length prefix would make the read below raise
  // a RangeError, which no caller can tell from a truncated reply.
  if (p.length - pos < OPTIONS_LENGTH_PREFIX_SIZE)
    deserializeError('options', pos, p.length, OPTIONS_LENGTH_PREFIX_SIZE);

  const length = p.readUInt32LE(pos);
  const end = pos + OPTIONS_LENGTH_PREFIX_SIZE + length;
  // Without this, `subarray` clamps a truncated block silently: a known-kind
  // value throws inside `deserializeHeaderValue`, the forward-compat catch
  // swallows it and hands back raw bytes, and `bytesRead` over-reports so every
  // later field decodes from the wrong offset.
  if (end > p.length)
    throw new DeserializeError(
      `Options block overruns the payload: ${length} bytes declared at ${pos}, ` +
      `${p.length - pos - OPTIONS_LENGTH_PREFIX_SIZE} available`,
      { cause: { position: pos, buffer_size: p.length, lookup: end - pos } });
  const options = deserializeOptions(p, pos + OPTIONS_LENGTH_PREFIX_SIZE, end);
  return { bytesRead: OPTIONS_LENGTH_PREFIX_SIZE + length, options };
};
