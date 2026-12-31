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

import { setTimeout as delay } from 'node:timers/promises';
import { xxh32 } from '@node-rs/xxhash';
import { serializeIdentifier, type Id } from '../identifier.utils.js';
import {
  serializeSendMessages, serializeSendMessagesWithHeadroom, type CreateMessage
} from './message.utils.js';
import { Partitioning, PartitionKind, serializeMessageKey } from './partitioning.utils.js';
import type {
  ClientProvider, CommandResponse, RawClient, SendCommandOptions
} from '../../client/client.type.js';
import { PartitionCountChangedError, subscribeSession } from '../../client/client.operation.js';
import { DeserializeError, ResponseError, responseError } from '../error.utils.js';
import { COMMAND_CODE } from '../command.code.js';
import { deserializePartitionRoute, serializePartitionRoute } from '../partition/partition-route.js';

/** Size of the confirmation count prefixing the list. */
const CONFIRMATIONS_COUNT_SIZE = 4;

/**
 * Size of one confirmation entry:
 * `stream_id(4) + topic_id(4) + partition_id(4) + base_offset(8)`.
 */
const CONFIRMATION_SIZE = 20;

/**
 * Parameters for the send messages command.
 */
export type SendMessages = {
  /** Stream identifier */
  streamId: Id,
  /** Topic identifier */
  topicId: Id,
  /** Array of messages to send */
  messages: CreateMessage[],
  /** Optional partitioning strategy */
  partition?: Partitioning,
};

/** Commit confirmation for one partition written by a send. */
export type SendMessagesConfirmation = {
  /** Numeric id of the stream the batch was written to */
  streamId: number,
  /** Numeric id of the topic the batch was written to */
  topicId: number,
  /** Partition the batch was written to */
  partitionId: number,
  /**
   * Offset assigned to the first message of the batch in that partition.
   *
   * Delivery is at-least-once, so an earlier retry of the same batch may
   * already have committed at a lower offset: this never identifies a batch
   * uniquely. Confirmation follows VSR quorum commit. Persisted message
   * durability also requires recoverable stable-storage copies on the quorum.
   */
  baseOffset: bigint,
};

/**
 * Outcome of a successful send, one confirmation per written partition. The
 * legacy server returns an empty list: it commits without reporting offsets.
 */
export type SendMessagesResponse = {
  /** Commit confirmations, one per partition the batch was written to */
  confirmations: SendMessagesConfirmation[],
};

/**
 * Decodes the reply body of a send: `[confirmations_count:4]` then that many
 * `[stream_id:4 topic_id:4 partition_id:4 base_offset:8]` entries.
 *
 * The legacy server reports a commit by sending no body at all, so absence
 * decodes to no confirmations instead of surfacing as a decode failure.
 */
const deserializeSendMessages = (data: Buffer): SendMessagesResponse => {
  if (data.length === 0) return { confirmations: [] };
  if (data.length < CONFIRMATIONS_COUNT_SIZE)
    throw new DeserializeError('send messages confirmation count is truncated');

  const count = data.readUInt32LE(0);
  const expected = CONFIRMATIONS_COUNT_SIZE + count * CONFIRMATION_SIZE;
  if (expected > data.length)
    throw new DeserializeError('send messages confirmation list is truncated');
  if (expected !== data.length)
    throw new DeserializeError('send messages confirmations have trailing bytes');

  const confirmations = new Array<SendMessagesConfirmation>(count);
  for (let index = 0; index < count; index += 1) {
    const at = CONFIRMATIONS_COUNT_SIZE + index * CONFIRMATION_SIZE;
    confirmations[index] = {
      streamId: data.readUInt32LE(at),
      topicId: data.readUInt32LE(at + 4),
      partitionId: data.readUInt32LE(at + 8),
      baseOffset: data.readBigUInt64LE(at + 12)
    };
  }
  return { confirmations };
};

/**
 * Send messages command definition.
 * Publishes messages to a topic.
 */
export const SEND_MESSAGES = {
  code: COMMAND_CODE.SendMessages,

  serialize: ({ streamId, topicId, messages, partition }: SendMessages) => {
    return serializeSendMessages(streamId, topicId, messages, partition);
  },

  deserialize: (r: CommandResponse) => deserializeSendMessages(r.data)
};

/** Rust `calculate_32` hashes message keys with XXH32 under this seed. */
const MESSAGE_KEY_SEED = 0;
const TOPIC_ID_NOT_FOUND = 2010;
const PARTITION_NOT_FOUND = 3007;
const UNAUTHENTICATED = 40;
const HISTORY_UNAVAILABLE = 87;
const SEND_TIMEOUT_MS = 30_000;
const PARTITION_COUNT_TTL_MS = 30_000;
const ROUTE_RETRY_INTERVAL_MS = 50;
const TRANSIENT_NOT_ACCEPTED = 58;
const NOT_PRIMARY = 89;

type TopicCursor = { value: number };

type TopicPartitions = {
  lineage?: number,
  count?: number,
  metadataOp?: bigint,
  updatedAt?: number,
  retryAfter?: number,
  refreshFailures: number,
  refreshing?: Promise<void>,
  routeEvents: number,
  cursor: TopicCursor
};

type ClientTopicCache = {
  topics: Map<string, TopicPartitions>,
  cursors: Map<string, TopicCursor>,
  keys: Map<string, string>
};

const topicPartitions = new WeakMap<RawClient, ClientTopicCache>();

const setTopicCount = (topic: TopicPartitions, count: number, metadataOp?: bigint): void => {
  if (metadataOp !== undefined && topic.metadataOp !== undefined && metadataOp < topic.metadataOp)
    return;
  topic.count = count;
  if (metadataOp !== undefined) topic.metadataOp = metadataOp;
  topic.updatedAt = Date.now();
  topic.retryAfter = undefined;
  topic.refreshFailures = 0;
};

const clearTopicCount = (topic: TopicPartitions): void => {
  // Concurrent refusals share the replacement lookup. Only discard a refresh of the old cached count.
  if (topic.count === undefined) return;
  topic.count = undefined;
  topic.metadataOp = undefined;
  topic.updatedAt = undefined;
  topic.retryAfter = undefined;
  topic.refreshFailures = 0;
  topic.refreshing = undefined;
};

const getTopicPartitions = (client: RawClient, streamId: Id, topicId: Id): TopicPartitions => {
  let cache = topicPartitions.get(client);
  if (!cache) {
    const created: ClientTopicCache = { topics: new Map(), cursors: new Map(), keys: new Map() };
    topicPartitions.set(client, created);
    // The client's own stream, topic or partition change can alter any
    // count, as it drops the Rust SDK's topic discovery.
    client.on('topicDiscoveryReset', () => {
      for (const topic of created.topics.values())
        clearTopicCount(topic);
    });
    subscribeSession(client, (change) => {
      if (change?.state !== 'active')
        for (const [key, topic] of created.topics)
          created.topics.set(key, {
            lineage: client.lineage, cursor: topic.cursor, routeEvents: 0, refreshFailures: 0
          });
    });
    client.on('partitionRoute', (event) => {
      const { topic, count, metadataOp } = event as { topic: string, count: number, metadataOp: bigint };
      const cached = created.topics.get(topic);
      if (cached) {
        cached.routeEvents += 1;
        setTopicCount(cached, count, metadataOp);
      }
    });
    cache = created;
  }
  const lookupKey = `${typeof streamId}:${streamId}\0${typeof topicId}:${topicId}`;
  let key = cache.keys.get(lookupKey);
  if (!key) {
    key = Buffer.concat([serializeIdentifier(streamId), serializeIdentifier(topicId)]).toString('hex');
    cache.keys.set(lookupKey, key);
  }
  let cursor = cache.cursors.get(key);
  if (!cursor) {
    cursor = { value: 0 };
    cache.cursors.set(key, cursor);
  }
  let topic = cache.topics.get(key);
  // An explicit login changes the lineage before the preceding logout has a reply.
  if (!topic || topic.lineage !== client.lineage) {
    topic = { lineage: client.lineage, cursor, routeEvents: 0, refreshFailures: 0 };
    cache.topics.set(key, topic);
  }
  return topic;
};

type SendCall = SendCommandOptions & { deadline: number };

const refreshCount = (
  client: RawClient, topic: TopicPartitions, streamId: Id, topicId: Id, call: SendCall
): Promise<void> => {
  if (topic.refreshing) return topic.refreshing;
  const lookup = async () => {
    for (;;) {
      try {
        const events = topic.routeEvents;
        if (client.partitionCount) {
          const count = await client.partitionCount(streamId, topicId, call);
          if (topic.refreshing === refresh && topic.routeEvents === events) setTopicCount(topic, count);
        } else {
          const response = await client.sendCommand(COMMAND_CODE.GetPartitionRoute,
            serializePartitionRoute(streamId, topicId, 0), call);
          const route = deserializePartitionRoute(response.data);
          if (topic.refreshing === refresh) setTopicCount(topic, route.partitionsCount, route.context.metadataOp);
        }
        return;
      } catch (error) {
        if (topic.count || !(error instanceof ResponseError) ||
            (error.errorCode !== TRANSIENT_NOT_ACCEPTED && error.errorCode !== NOT_PRIMARY) ||
            call.deadline - Date.now() <= ROUTE_RETRY_INTERVAL_MS)
          throw error;
        await delay(ROUTE_RETRY_INTERVAL_MS);
      }
    }
  };
  const refresh = lookup().finally(() => {
    if (topic.refreshing === refresh) topic.refreshing = undefined;
  });
  topic.refreshing = refresh;
  return refresh;
};

type ResolvedPartition = {
  partition: Partitioning,
  usedCount?: number,
  balancedIndex?: number
};

/**
 * The partition of `count` that a send goes to. A balanced send moves over
 * `preferred`, the partitions that the client prefers, or over every
 * partition when it prefers none.
 */
const partitionForCount = (
  partition: Partitioning | undefined,
  count: number,
  balancedIndex = 0,
  preferred: number[] = []
): Partitioning => {
  if (partition?.kind === PartitionKind.MessageKey)
    return Partitioning.PartitionId(
      xxh32(serializeMessageKey(partition.value), MESSAGE_KEY_SEED) % count);
  return Partitioning.PartitionId(
    preferred.length > 0 ? preferred[balancedIndex % preferred.length] : balancedIndex % count);
};

/**
 * Resolves Balanced and MessageKey to an explicit partition id as the Rust SDK
 * does, so the send carries that partition's incarnation.
 */
const resolvePartitioning = async (
  client: RawClient,
  { streamId, topicId, partition }: SendMessages,
  call: SendCall
): Promise<ResolvedPartition> => {
  if (partition?.kind === PartitionKind.PartitionId)
    return { partition };
  if (call.lineage !== client.lineage) throw responseError(COMMAND_CODE.SendMessages, UNAUTHENTICATED);
  const topic = getTopicPartitions(client, streamId, topicId);
  const now = Date.now();
  if (!topic.count) {
    const shared = topic.refreshing;
    try {
      await refreshCount(client, topic, streamId, topicId, call);
    } catch (error) {
      // The first sender's deadline may have expired while this sender still has time.
      if (!shared || call.lineage !== client.lineage || Date.now() >= call.deadline) throw error;
      await refreshCount(client, topic, streamId, topicId, call);
    }
  } else if (!topic.refreshing && topic.updatedAt !== undefined &&
      now - topic.updatedAt >= PARTITION_COUNT_TTL_MS &&
      (topic.retryAfter === undefined || now >= topic.retryAfter)) {
    // A slow metadata replica must not stall sends that already have a usable partition count.
    void refreshCount(client, topic, streamId, topicId, call).catch(() => {
      const backoff = Math.min(ROUTE_RETRY_INTERVAL_MS * 2 ** Math.min(topic.refreshFailures, 10), PARTITION_COUNT_TTL_MS);
      topic.refreshFailures += 1;
      topic.retryAfter = Date.now() + backoff;
    });
  }
  if (!topic.count)
    throw responseError(COMMAND_CODE.SendMessages, TOPIC_ID_NOT_FOUND);
  // A change of the client's topics or partitions clears the shared count while the rack lookup below waits.
  const usedCount = topic.count;
  if (partition?.kind === PartitionKind.MessageKey)
    return { partition: partitionForCount(partition, usedCount), usedCount };
  const balancedIndex = topic.cursor.value;
  topic.cursor.value += 1;
  const preferred = await client.balancedPartitions?.(streamId, topicId, usedCount, call) ?? [];
  return { partition: partitionForCount(partition, usedCount, balancedIndex, preferred), usedCount, balancedIndex };
};

/**
 * Executable send messages command function. Resolves to the commit
 * confirmations of the written partitions, empty against the legacy server.
 */
export const sendMessages = (getClient: ClientProvider) =>
  async (request: SendMessages): Promise<SendMessagesResponse> => {
    const client = await getClient();
    const release = client.hold?.();
    // No command of the call runs under a session that the caller opened after it started.
    const call = { deadline: Date.now() + SEND_TIMEOUT_MS, lineage: client.lineage };
    try {
      const computed = request.partition?.kind !== PartitionKind.PartitionId;
      for (let attempt = 0; ; attempt += 1) {
        let resolved = await resolvePartitioning(client, request, call);
        let recomputed = false;
        for (;;) {
          const sendCall: SendCommandOptions = computed
            ? {
              ...call,
              skipHistoryRetry: true,
              ...(recomputed ? {} : { expectedPartitionCount: resolved.usedCount })
            }
            : call;
          try {
            return SEND_MESSAGES.deserialize(await client.sendCommand(
              SEND_MESSAGES.code,
              serializeSendMessagesWithHeadroom(
                request.streamId, request.topicId, request.messages, resolved.partition
              ),
              sendCall));
          } catch (error) {
            if (computed && !recomputed && error instanceof PartitionCountChangedError) {
              recomputed = true;
              const nextCount = error.partitionsCount;
              if (client.lineage === call.lineage) {
                const topic = getTopicPartitions(client, request.streamId, request.topicId);
                if (topic.count !== nextCount) setTopicCount(topic, nextCount);
              }
              const preferred = request.partition?.kind === PartitionKind.MessageKey ? []
                : await client.balancedPartitions?.(request.streamId, request.topicId, nextCount, call) ?? [];
              resolved = {
                partition: partitionForCount(request.partition, nextCount, resolved.balancedIndex, preferred),
                usedCount: nextCount,
                balancedIndex: resolved.balancedIndex
              };
              continue;
            }
            if (!(error instanceof ResponseError)) throw error;
            // Only a send refusal invalidates a count. A failed lookup may already have a new sender retrying it.
            if (client.lineage === call.lineage)
              clearTopicCount(getTopicPartitions(client, request.streamId, request.topicId));
            if (attempt !== 0 || !computed ||
                (error.errorCode !== PARTITION_NOT_FOUND && error.errorCode !== HISTORY_UNAVAILABLE))
              throw error;
            break;
          }
        }
      }
    } finally {
      release?.();
    }
  };
