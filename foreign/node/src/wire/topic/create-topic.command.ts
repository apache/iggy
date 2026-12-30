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

import type { CommandResponse } from '../../client/client.type.js';
import { serializeIdentifier, type Id } from '../identifier.utils.js';
import { writeUInt32LE } from '../number.utils.js';
import { wrapCommand } from '../command.utils.js';
import { COMMAND_CODE } from '../command.code.js';
import { dedupeOptions, serializeOptions, sortOptions, type OptionEntry } from '../options.utils.js';
import { HeaderValue } from '../message/header.utils.js';
import {
  isValidCompressionAlgorithm, CompressionAlgorithm, Durability, PartitionResizePolicy,
  TopicType, GeoMode,
  compressionAlgorithmName,
  deserializeTopic,
  geoDurationOptions,
  readCacheOptions,
  type GeoTopicDurations,
  type TopicReadCache,
  type Topic,
  type CompressionAlgorithm as CompressionAlgorithmT
} from './topic.utils.js';


/**
 * Settings a topic takes at create. Only the message expiry, the size cap,
 * the local retention, turning tiered storage on, the read cache settings and
 * the durations of a geo topic can change later, through `updateTopic`.
 */
export type TopicOptions = GeoTopicDurations & TopicReadCache & {
  /** Compression algorithm label (None or Gzip), stored and reported only */
  compressionAlgorithm?: CompressionAlgorithmT,
  /**
   * Message expiry time in microseconds. `0n` is not "unlimited": it omits the
   * key so the server resolves its own default, reported back as a derived
   * option on `getTopic`.
   */
  messageExpiry?: bigint,
  /**
   * Maximum topic size in bytes. `0n` is not "unlimited": it omits the key so
   * the server resolves its own default, reported back as a derived option on
   * `getTopic`.
   */
  maxTopicSize?: bigint,
  /** Segment size in bytes: 512-byte multiple between 1 MiB and 1 GiB */
  segmentSize?: bigint,
  /** Message completion policy. Defaults to replicated, independently of offsets. */
  durability?: Durability,
  consumerOffsetDurability?: Durability,
  /** Whether partitions can be added or deleted later. The server default is mutable. */
  partitionResizePolicy?: PartitionResizePolicy,
  /** Message count that triggers a save (must be non-zero) */
  messagesRequiredToSave?: number,
  /** Accumulated message bytes that trigger a save */
  sizeOfMessagesRequiredToSave?: bigint,
  /** Preallocate segment files when the topic is created */
  preallocateSegments?: boolean,
  /**
   * Number of nodes that store each partition of the topic: 1 to 32 and at most
   * the cluster's node count. Omitted, the server's `[cluster]
   * default_replication_factor` applies: every node unless an operator set a
   * number. A write commits on a quorum of those nodes, so 2 keeps two copies
   * but stops taking writes while either node is down, like Kafka with
   * `min.insync.replicas=2`. A value out of range is refused with error 2018,
   * invalid replication factor.
   */
  replicationFactor?: number,
  /**
   * Rolls the active segment once a batch is stamped this long after the
   * segment's first batch, in microseconds (u64 max = never). `0n` is not
   * "never": it omits the key so the server resolves its own default, reported
   * back as a derived option on `getTopic`. The server refuses values under 10
   * minutes, and the key alongside `preallocateSegments: true`.
   */
  segmentMaxAge?: bigint,
  /**
   * Moves sealed segments to the object store and keeps only the local
   * retention on disk. The server does not offer tiering yet and refuses
   * `true` with error 5, feature unavailable.
   */
  tieredStorage?: boolean,
  /**
   * How long a tiered topic keeps an uploaded segment on local disk, in
   * microseconds (u64 max = never). `0n` is not "never": it omits the key so
   * the server resolves its own default, reported back as a derived option on
   * `getTopic`. The server refuses a value above a finite `messageExpiry`.
   */
  localRetentionAge?: bigint,
  /**
   * Cap in bytes on the uploaded segments a tiered topic keeps on local disk,
   * split across all partitions (u64 max = unlimited). `0n` is not
   * "unlimited": it omits the key so the server resolves its own default,
   * reported back as a derived option on `getTopic`. The server refuses a
   * value above a finite `maxTopicSize`.
   */
  localRetentionSize?: bigint,
  /**
   * Whether the topic is normal or geo. The server default is normal. A geo
   * topic needs an object store on every node of the cluster: while one is
   * not ready, the server refuses `geo` with error 5, feature unavailable. A
   * geo topic refuses an encrypted stream, keeps its name and options, and can
   * add partitions but never delete one. Only the `geo_link` mode takes
   * `tieredStorage: true`, and without it that mode needs no object store. The
   * server refuses `true` in the other modes with error 4042, invalid option
   * value. Every mode takes `false`.
   */
  topicType?: TopicType,
  /**
   * How a geo topic writes its messages. A geo topic created without one uses
   * `geo`. A topic update switches a geo topic between `geo` and
   * `geo_tiered`. Every mode fixes both durabilities to `persisted`, so the
   * server ignores `durability` and `consumerOffsetDurability` on a geo topic.
   * `geo_link` needs a cluster that sets a `[geo] origin`. Only a geo
   * topic takes a mode: the server refuses one on a normal topic with error
   * 4042, invalid option value.
   */
  geoMode?: GeoMode,
  /**
   * Option keys with no field of their own, for a key the server catalog gained
   * after this build shipped. A field above wins on collision, since the block
   * must not carry a key twice. Call `describeOptions` for the keys a server
   * accepts.
   */
  options?: OptionEntry[]
};

/**
 * Parameters for the create topic command.
 */
export type CreateTopic = {
  /** Stream identifier (ID or name) */
  streamId: Id,
  /** Topic name (1-255 bytes) */
  name: string,
  /** Number of partitions to create */
  partitionCount: number
} & TopicOptions;

/**
 * Create topic command definition.
 * Creates a new topic within a stream.
 * Layout: `[stream_id][partitions_count:u32_le][name_len:u8][name]`
 * followed by the options TLV block running to the end of the payload.
 */
export const CREATE_TOPIC = {
  code: COMMAND_CODE.CreateTopic,

  serialize: ({
    streamId,
    name,
    partitionCount,
    compressionAlgorithm = CompressionAlgorithm.None,
    messageExpiry = 0n,
    maxTopicSize = 0n,
    segmentSize,
    durability = Durability.Replicated,
    consumerOffsetDurability = Durability.Replicated,
    partitionResizePolicy,
    messagesRequiredToSave,
    sizeOfMessagesRequiredToSave,
    preallocateSegments,
    replicationFactor,
    segmentMaxAge = 0n,
    tieredStorage,
    localRetentionAge = 0n,
    localRetentionSize = 0n,
    topicType,
    geoMode,
    freshUploadInterval,
    consumerOffsetUploadInterval,
    positionsPublishInterval,
    tombstoneGrace,
    positionsResumeTimeout,
    longTermRewriteMaxInterval,
    readCacheSize,
    readAhead,
    options: extraOptions = []
  }: CreateTopic
  ) => {
    // Topic ID is now auto-assigned by the server, not sent in the protocol
    const streamIdentifier = serializeIdentifier(streamId);
    const bName = Buffer.from(name)

    if (bName.length < 1 || bName.length > 255)
      throw new Error('Topic name should be between 1 and 255 bytes');
    if(!isValidCompressionAlgorithm(compressionAlgorithm))
      throw new Error(`createTopic: invalid compressionAlgorithm (${compressionAlgorithm})`);

    // partitions_count rides the command's own fixed field, never the
    // options block: the server rejects it as an unsupported option key.
    // Server-default sentinels (expiry, segment age and local retention 0,
    // size 0, compression none) and unset optionals are omitted so the server resolves them from
    // its own config and reports them back as derived options. A geo topic's
    // durations and the read cache settings have no sentinel, so their `0n` is
    // sent.
    // Caller keys first so a typed field below overwrites one of them.
    const options: OptionEntry[] = [...extraOptions];
    if (compressionAlgorithm !== CompressionAlgorithm.None)
      options.push({
        key: 'compression_algorithm',
        value: HeaderValue.String(compressionAlgorithmName(compressionAlgorithm))
      });
    if (messageExpiry !== 0n)
      options.push({
        key: 'message_expiry', value: HeaderValue.Uint64(messageExpiry)
      });
    if (maxTopicSize !== 0n)
      options.push({
        key: 'max_topic_size', value: HeaderValue.Uint64(maxTopicSize)
      });
    if (segmentSize !== undefined)
      options.push({
        key: 'segment_size', value: HeaderValue.Uint64(segmentSize)
      });
    for (const [key, policy] of [
      ['durability', durability],
      ['consumer_offset_durability', consumerOffsetDurability]
    ] as const) {
      if (policy !== Durability.Replicated && policy !== Durability.Persisted)
        throw new Error(`Invalid ${key}: ${policy}`);
      const expected = HeaderValue.String(policy);
      for (const entry of extraOptions) {
        if (entry.key === key && (entry.value.kind !== expected.kind || entry.value.value !== expected.value))
          throw new Error(`Conflicting ${key}`);
      }
      options.push({ key, value: expected });
    }
    if (partitionResizePolicy !== undefined) {
      if (!Object.values<string>(PartitionResizePolicy).includes(partitionResizePolicy))
        throw new Error(`Invalid partition_resize_policy: ${partitionResizePolicy}`);
      options.push({
        key: 'partition_resize_policy', value: HeaderValue.String(partitionResizePolicy)
      });
    }
    if (messagesRequiredToSave !== undefined)
      options.push({
        key: 'messages_required_to_save',
        value: HeaderValue.Uint32(messagesRequiredToSave)
      });
    if (sizeOfMessagesRequiredToSave !== undefined)
      options.push({
        key: 'size_of_messages_required_to_save',
        value: HeaderValue.Uint64(sizeOfMessagesRequiredToSave)
      });
    if (preallocateSegments !== undefined)
      options.push({
        key: 'preallocate_segments',
        value: HeaderValue.Bool(preallocateSegments)
      });
    if (replicationFactor !== undefined)
      options.push({
        key: 'replication_factor',
        value: HeaderValue.Uint32(replicationFactor)
      });
    if (segmentMaxAge !== 0n)
      options.push({
        key: 'segment_max_age', value: HeaderValue.Uint64(segmentMaxAge)
      });
    if (tieredStorage !== undefined)
      options.push({
        key: 'tiered_storage', value: HeaderValue.Bool(tieredStorage)
      });
    if (localRetentionAge !== 0n)
      options.push({
        key: 'local_retention_age', value: HeaderValue.Uint64(localRetentionAge)
      });
    if (localRetentionSize !== 0n)
      options.push({
        key: 'local_retention_size', value: HeaderValue.Uint64(localRetentionSize)
      });
    if (topicType !== undefined) {
      if (!Object.values<string>(TopicType).includes(topicType))
        throw new Error(`Invalid topic_type: ${topicType}`);
      options.push({
        key: 'topic_type', value: HeaderValue.String(topicType)
      });
    }
    if (geoMode !== undefined) {
      if (!Object.values<string>(GeoMode).includes(geoMode))
        throw new Error(`Invalid geo_mode: ${geoMode}`);
      options.push({
        key: 'geo_mode', value: HeaderValue.String(geoMode)
      });
    }
    options.push(...geoDurationOptions({
      freshUploadInterval, consumerOffsetUploadInterval, positionsPublishInterval,
      tombstoneGrace, positionsResumeTimeout, longTermRewriteMaxInterval
    }));
    options.push(...readCacheOptions({ readCacheSize, readAhead }));
    const b = Buffer.allocUnsafe(4 + 1);
    writeUInt32LE(b, partitionCount, 0, 'partitionCount');
    b.writeUInt8(bName.length, 4);

    return Buffer.concat([
      streamIdentifier,
      b,
      bName,
      serializeOptions(sortOptions(dedupeOptions(options))),
    ]);
  },

  deserialize: (r: CommandResponse) => {
    return deserializeTopic(r.data).data;
  }
};


/**
 * Executable create topic command function.
 */
export const createTopic = wrapCommand<CreateTopic, Topic>(CREATE_TOPIC);
