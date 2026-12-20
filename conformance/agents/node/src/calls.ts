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

// The methods of the agent: read the arguments, call the SDK and return the
// canonical form of the result.

import {
  commit, consumer, expiry, fields, hex, identifier, messages, metadataStart, millis, namedPageQuery, optional,
  pageQuery, partitioning, permissions, scope, snapshotCompression, snapshotTypes, strategy, text, texts, topicSize,
  u32, u32s, u64, userStatus, type Args
} from './args.js';
import {
  Failure, Unsupported, answerFor, clientInfoView, clusterView, groupSummaryView, groupView, identityView,
  offsetView, optionSpecView, pageView, partitionView, polledView, rawView, receivedView, statsView,
  streamDetailsView, streamView, tokenView, topicDetailsView, topicView, userDetailsView, userView, type Answer
} from './canonical.js';
import {
  PollingStrategy, StreamEncryptionKey, type Checkpoint, type Client, type MetadataChangeGroup
} from './iggy.js';
import { changesView } from './metadata.js';
import { clusterMethods } from './cluster.js';
import type { Agent, Polled } from './main.js';

type Call = {
  agent: Agent, entity: string, client: Client, args: Args, saveAs?: string, signal: AbortSignal,
  /** The polls of the call, which the agent keeps when the orchestrator takes the answer. */
  polls: Polled[]
};

export type Method = { args: readonly string[], run: (call: Call) => Promise<unknown> };

// The values of absent optional arguments, as conformance/README.md lists them.
const DEFAULT_MAX_WAIT_MS = 0;
const DEFAULT_MIN_COUNT = 1;
const DEFAULT_CONSUMER_COUNT = 1000;
const DEFAULT_DEADLINE_MS = 30_000;
const DEFAULT_CHANGES_LIMIT = 100;
/** The partitions of a topic that names none. The SDK has no default, so this is DEFAULT_PARTITIONS_COUNT of Rust. */
const DEFAULT_PARTITIONS_COUNT = 1;

/**
 * Calls a method of an entity. The answer of the SDK, or of the agent, never a
 * rejection. A reset aborts `signal`, which ends a read that waits. A poll adds
 * its batch to `polls`.
 */
export const call = async (
  agent: Agent, entity: string, name: string, args: unknown, signal: AbortSignal, polls: Polled[], saveAs?: string
): Promise<Answer> => {
  try {
    if (name === 'next') return { result: await next(agent, entity, args, signal) };
    const client = agent.clients.get(entity);
    if (client === undefined) throw new Failure(`no client ${entity}`);
    if (!Object.hasOwn(METHODS, name)) throw new Unsupported(`the method ${name}`);
    const method = METHODS[name];
    return {
      result: await method.run({ agent, entity, client, args: fields(args, method.args), saveAs, signal, polls })
    };
  } catch (error) {
    return answerFor(error);
  }
};

const next = async (agent: Agent, entity: string, args: unknown, signal: AbortSignal): Promise<unknown> => {
  fields(args, []);
  const reader = agent.readers.get(entity);
  if (reader !== undefined) {
    return polledView(await reader.run((partitionReader) => {
      // A read that a cancel or a reset ended while it waited for its turn
      // must not take a batch that the reader holds for the next caller.
      signal.throwIfAborted();
      return partitionReader.next({ signal });
    }));
  }
  const consumer = agent.consumers.get(entity);
  if (consumer === undefined) throw new Failure(`no reader or consumer ${entity}`);
  const received = await consumer.run((entity) => entity.next(signal));
  if (received.done) throw new Failure('the consumer ended');
  return receivedView(received.value);
};

const nullOr = <T, R>(value: T | null, view: (value: T) => R): R | null => value === null ? null : view(value);

const saveAsOf = ({ saveAs }: Call): string => {
  if (saveAs === undefined) throw new Failure('a call that builds an entity needs save_as');
  return saveAs;
};

/** `{message: N}`, the checkpoint of message N of the last `poll_messages` answer of the client. */
const checkpointOf = ({ agent, entity, client, args }: Call): Checkpoint => {
  const message = u32(fields(args.checkpoint, ['message']).message);
  const checkpoint = agent.checkpoint(client, message);
  if (checkpoint === undefined) throw new Failure(`the last poll of ${entity} has no message ${message}`);
  return checkpoint;
};

const METHODS: Record<string, Method> = {
  ...clusterMethods,
  connect: {
    args: [],
    run: async ({ client, signal }) => { await client.connect({ signal }); return null; }
  },
  disconnect: {
    args: [],
    run: async ({ client }) => { await client.disconnect(); return null; }
  },
  ping: {
    args: [],
    run: async ({ client }) => { await client.system.ping(); return null; }
  },
  login_user: {
    args: ['username', 'password'],
    run: async ({ client, args }) =>
      identityView(await client.session.login({ username: text(args.username), password: text(args.password) }))
  },
  logout_user: {
    args: [],
    run: async ({ client }) => { await client.session.logout(); return null; }
  },
  get_stream: {
    args: ['stream_id'],
    run: async ({ client, args }) =>
      nullOr(await client.stream.get({ streamId: identifier(args.stream_id) }), streamDetailsView)
  },
  get_streams: {
    args: [],
    run: async ({ client }) => (await client.stream.list()).map(streamView)
  },
  get_streams_page: {
    args: ['order', 'descending', 'limit', 'cursor', 'name'],
    run: async ({ client, args }) => pageView(await client.stream.listPage(namedPageQuery(args)), streamView)
  },
  create_stream: {
    args: ['name', 'encryption_key_hex'],
    run: async ({ client, args }) => streamDetailsView(await client.stream.create({
      name: text(args.name),
      encryptionKey: optional(args.encryption_key_hex, (key) => StreamEncryptionKey.from(hex(key)))
    }))
  },
  update_stream: {
    args: ['stream_id', 'name', 'reset'],
    run: async ({ client, args }) => {
      await client.stream.update({
        streamId: identifier(args.stream_id), name: optional(args.name, text), rawReset: optional(args.reset, texts)
      });
      return null;
    }
  },
  delete_stream: {
    args: ['stream_id'],
    run: async ({ client, args }) => { await client.stream.delete({ streamId: identifier(args.stream_id) }); return null; }
  },
  get_topic: {
    args: ['stream_id', 'topic_id'],
    run: async ({ client, args }) => nullOr(
      await client.topic.get({ streamId: identifier(args.stream_id), topicId: identifier(args.topic_id) }),
      topicDetailsView
    )
  },
  get_topics: {
    args: ['stream_id'],
    run: async ({ client, args }) => (await client.topic.list({ streamId: identifier(args.stream_id) })).map(topicView)
  },
  get_topics_page: {
    args: ['stream_id', 'order', 'descending', 'limit', 'cursor', 'name'],
    run: async ({ client, args }) => pageView(await client.topic.listPage({
      streamId: identifier(args.stream_id), ...namedPageQuery(args)
    }), topicView)
  },
  create_topic: {
    args: ['stream_id', 'name', 'partitions_count', 'message_expiry', 'max_topic_size'],
    run: async ({ client, args }) => topicDetailsView(await client.topic.create({
      streamId: identifier(args.stream_id),
      name: text(args.name),
      partitionCount: optional(args.partitions_count, u32) ?? DEFAULT_PARTITIONS_COUNT,
      messageExpiry: optional(args.message_expiry, expiry),
      maxTopicSize: optional(args.max_topic_size, topicSize)
    }))
  },
  update_topic: {
    args: ['stream_id', 'topic_id', 'name', 'message_expiry', 'max_topic_size', 'reset'],
    run: async ({ client, args }) => {
      await client.topic.update({
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        name: optional(args.name, text),
        messageExpiry: optional(args.message_expiry, expiry),
        maxTopicSize: optional(args.max_topic_size, topicSize),
        rawReset: optional(args.reset, texts)
      });
      return null;
    }
  },
  delete_topic: {
    args: ['stream_id', 'topic_id'],
    run: async ({ client, args }) => {
      await client.topic.delete({
        streamId: identifier(args.stream_id), topicId: identifier(args.topic_id)
      });
      return null;
    }
  },
  create_partitions: {
    args: ['stream_id', 'topic_id', 'partitions_count'],
    run: async ({ client, args }) => {
      await client.partition.create({
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        partitionCount: u32(args.partitions_count)
      });
      return null;
    }
  },
  delete_partitions: {
    args: ['stream_id', 'topic_id', 'partitions_count'],
    run: async ({ client, args }) => {
      await client.partition.delete({
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        partitionCount: u32(args.partitions_count)
      });
      return null;
    }
  },
  delete_segments: {
    args: ['stream_id', 'topic_id', 'partition_id', 'segments_count'],
    run: async ({ client, args }) => {
      await client.segment.delete({
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        partitionId: u32(args.partition_id),
        segmentsCount: u32(args.segments_count)
      });
      return null;
    }
  },
  get_partitions_page: {
    args: ['stream_id', 'topic_id', 'order', 'descending', 'limit', 'cursor'],
    run: async ({ client, args }) => pageView(await client.partition.listPage({
      streamId: identifier(args.stream_id), topicId: identifier(args.topic_id), ...pageQuery(args)
    }), partitionView)
  },
  send_messages: {
    args: ['stream_id', 'topic_id', 'partitioning', 'messages'],
    run: async ({ client, args }) => {
      await client.message.send({
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        partition: partitioning(args.partitioning),
        messages: messages(args.messages)
      });
      return null;
    }
  },
  poll_messages: {
    args: ['stream_id', 'topic_id', 'partition_id', 'consumer', 'strategy', 'count', 'commit', 'max_wait_ms', 'min_count'],
    run: async ({ client, args, signal, polls }) => {
      const polled = await client.message.poll({
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        partitionId: u32(args.partition_id),
        consumer: consumer(args.consumer),
        strategy: strategy(args.strategy),
        options: {
          count: u32(args.count),
          commit: commit(args.commit),
          maxWait: optional(args.max_wait_ms, millis) ?? DEFAULT_MAX_WAIT_MS,
          minCount: optional(args.min_count, u32) ?? DEFAULT_MIN_COUNT
        },
        signal
      });
      const view = polledView(polled);
      polls.push({ client, batch: polled });
      return view;
    }
  },
  create_consumer_group: {
    args: ['stream_id', 'topic_id', 'name'],
    run: async ({ client, args }) => groupView(await client.group.create({
      streamId: identifier(args.stream_id), topicId: identifier(args.topic_id), name: text(args.name)
    }))
  },
  get_consumer_group: {
    args: ['stream_id', 'topic_id', 'group_id'],
    run: async ({ client, args }) => nullOr(await client.group.get({
      streamId: identifier(args.stream_id), topicId: identifier(args.topic_id), groupId: identifier(args.group_id)
    }), groupView)
  },
  delete_consumer_group: {
    args: ['stream_id', 'topic_id', 'group_id'],
    run: async ({ client, args }) => {
      await client.group.delete({
        streamId: identifier(args.stream_id), topicId: identifier(args.topic_id), groupId: identifier(args.group_id)
      });
      return null;
    }
  },
  get_consumer_groups: {
    args: ['stream_id', 'topic_id'],
    run: async ({ client, args }) => (await client.group.list({
      streamId: identifier(args.stream_id), topicId: identifier(args.topic_id)
    })).map(groupSummaryView)
  },
  get_consumer_groups_page: {
    args: ['stream_id', 'topic_id', 'order', 'descending', 'limit', 'cursor', 'name'],
    run: async ({ client, args }) => pageView(await client.group.listPage({
      streamId: identifier(args.stream_id), topicId: identifier(args.topic_id), ...namedPageQuery(args)
    }), groupSummaryView)
  },
  join_consumer_group: {
    args: ['stream_id', 'topic_id', 'group_id'],
    run: async ({ client, args }) => {
      await client.group.join({
        streamId: identifier(args.stream_id), topicId: identifier(args.topic_id), groupId: identifier(args.group_id)
      });
      return null;
    }
  },
  leave_consumer_group: {
    args: ['stream_id', 'topic_id', 'group_id'],
    run: async ({ client, args }) => {
      await client.group.leave({
        streamId: identifier(args.stream_id), topicId: identifier(args.topic_id), groupId: identifier(args.group_id)
      });
      return null;
    }
  },
  store_consumer_offset: {
    args: ['consumer', 'stream_id', 'topic_id', 'partition_id', 'offset'],
    run: async ({ client, args }) => {
      await client.offset.store({
        consumer: consumer(args.consumer),
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        partitionId: u32(args.partition_id),
        offset: u64(args.offset)
      });
      return null;
    }
  },
  get_consumer_offset: {
    args: ['consumer', 'stream_id', 'topic_id', 'partition_id'],
    run: async ({ client, args }) => nullOr(await client.offset.get({
      consumer: consumer(args.consumer),
      streamId: identifier(args.stream_id),
      topicId: identifier(args.topic_id),
      partitionId: u32(args.partition_id)
    }), offsetView)
  },
  delete_consumer_offset: {
    args: ['consumer', 'stream_id', 'topic_id', 'partition_id'],
    run: async ({ client, args }) => {
      await client.offset.delete({
        consumer: consumer(args.consumer),
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        partitionId: u32(args.partition_id)
      });
      return null;
    }
  },
  store_consumer_position: {
    args: ['consumer', 'stream_id', 'topic_id', 'checkpoint'],
    run: async (call) => {
      const { client, args } = call;
      await client.offset.storePosition({
        consumer: consumer(args.consumer),
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        checkpoint: checkpointOf(call)
      });
      return null;
    }
  },
  delete_consumer_position: {
    args: ['consumer', 'stream_id', 'topic_id', 'checkpoint'],
    run: async (call) => {
      const { client, args } = call;
      await client.offset.deletePosition({
        consumer: consumer(args.consumer),
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        checkpoint: checkpointOf(call)
      });
      return null;
    }
  },
  build_reader: {
    args: ['stream_id', 'topic_id', 'consumer', 'partitions', 'start', 'max_wait_ms', 'commit'],
    run: async (call) => {
      const { agent, client, args, signal } = call;
      const entity = saveAsOf(call);
      await agent.keepReader(entity, await client.message.reader({
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        consumer: consumer(args.consumer),
        partitions: optional(args.partitions, u32s),
        start: optional(args.start, strategy) ?? PollingStrategy.Next,
        options: {
          commit: commit(args.commit), maxWait: optional(args.max_wait_ms, millis) ?? DEFAULT_MAX_WAIT_MS
        }
      }), signal);
      return null;
    }
  },
  build_consumer: {
    args: ['stream_id', 'topic_id', 'group', 'max_wait_ms', 'count', 'commit'],
    run: async (call) => {
      const { agent, client, args, signal } = call;
      const entity = saveAsOf(call);
      await agent.keepConsumer(entity, await client.consumerGroup({
        name: text(args.group),
        streamId: identifier(args.stream_id),
        topicId: identifier(args.topic_id),
        createGroup: false,
        options: {
          commit: commit(args.commit),
          maxWait: optional(args.max_wait_ms, millis) ?? DEFAULT_MAX_WAIT_MS,
          count: optional(args.count, u32) ?? DEFAULT_CONSUMER_COUNT
        }
      }), signal);
      return null;
    }
  },
  resolve_operation: {
    args: ['operation_id', 'deadline_ms'],
    run: async ({ client, args, signal }) => {
      const budget = optional(args.deadline_ms, millis) ?? DEFAULT_DEADLINE_MS;
      await client.resolveOperation(u64(args.operation_id), { deadline: Date.now() + budget, signal });
      return null;
    }
  },
  abandon_operation: {
    args: ['operation_id'],
    run: async ({ client, args }) => { await client.abandonOperation(u64(args.operation_id)); return null; }
  },
  send_binary_request: {
    args: ['code', 'payload_hex'],
    run: async ({ client, args }) =>
      rawView(await client.sendBinaryRequest(u32(args.code), optional(args.payload_hex, hex) ?? Buffer.alloc(0)))
  },
  send_binary_request_to_replica: {
    args: ['code', 'payload_hex', 'replica'],
    run: async ({ client, args }) => rawView(await client.sendBinaryRequestToReplica(
      u32(args.code), optional(args.payload_hex, hex) ?? Buffer.alloc(0), u32(args.replica)
    ))
  },
  describe_options: {
    args: ['scope'],
    run: async ({ client, args }) =>
      (await client.system.describeOptions({ scope: scope(args.scope) })).map(optionSpecView)
  },
  get_me: {
    args: [],
    run: async ({ client }) => clientInfoView(await client.client.getMe())
  },
  get_client: {
    args: ['client_id'],
    run: async ({ client, args }) =>
      nullOr(await client.client.get({ clientId: u32(args.client_id) }), clientInfoView)
  },
  get_clients: {
    args: [],
    run: async ({ client }) => (await client.client.list()).map(clientInfoView)
  },
  get_stats: {
    args: [],
    run: async ({ client }) => statsView(await client.system.getStats())
  },
  snapshot: {
    args: ['compression', 'snapshot_types'],
    run: async ({ client, args }) => rawView(await client.system.snapshot({
      compression: snapshotCompression(args.compression), snapshotTypes: snapshotTypes(args.snapshot_types)
    }))
  },
  create_user: {
    args: ['username', 'password', 'status', 'permissions'],
    run: async ({ client, args }) => userDetailsView(await client.user.create({
      username: text(args.username),
      password: text(args.password),
      status: userStatus(args.status),
      permissions: optional(args.permissions, permissions)
    }))
  },
  get_user: {
    args: ['user_id'],
    run: async ({ client, args }) =>
      nullOr(await client.user.get({ userId: identifier(args.user_id) }), userDetailsView)
  },
  update_user: {
    args: ['user_id', 'username', 'status'],
    run: async ({ client, args }) => {
      await client.user.update({
        userId: identifier(args.user_id),
        username: optional(args.username, text),
        status: optional(args.status, userStatus)
      });
      return null;
    }
  },
  delete_user: {
    args: ['user_id'],
    run: async ({ client, args }) => { await client.user.delete({ userId: identifier(args.user_id) }); return null; }
  },
  get_users: {
    args: [],
    run: async ({ client }) => (await client.user.list()).map(userView)
  },
  get_users_page: {
    args: ['order', 'descending', 'limit', 'cursor', 'name'],
    run: async ({ client, args }) => pageView(await client.user.listPage(namedPageQuery(args)), userView)
  },
  update_permissions: {
    args: ['user_id', 'permissions'],
    run: async ({ client, args }) => {
      const userPermissions = optional(args.permissions, permissions);
      if (userPermissions === undefined)
        throw new Unsupported('an update to no permissions, which the SDK cannot send');
      await client.user.updatePermissions({ userId: identifier(args.user_id), permissions: userPermissions });
      return null;
    }
  },
  change_password: {
    args: ['user_id', 'current_password', 'new_password'],
    run: async ({ client, args }) => {
      const userId = identifier(args.user_id);
      if (typeof userId !== 'number')
        throw new Unsupported('a password change by user name, which the SDK takes only by numeric id');
      await client.user.changePassword({
        userId, currentPassword: text(args.current_password), newPassword: text(args.new_password)
      });
      return null;
    }
  },
  get_personal_access_tokens: {
    args: [],
    run: async ({ client }) => (await client.token.list()).map(tokenView)
  },
  create_personal_access_token: {
    args: ['name', 'expiry'],
    run: async ({ client, args }) =>
      ({ token: (await client.token.create({ name: text(args.name), expiry: expiry(args.expiry) })).token })
  },
  delete_personal_access_token: {
    args: ['name'],
    run: async ({ client, args }) => { await client.token.delete({ name: text(args.name) }); return null; }
  },
  login_with_personal_access_token: {
    args: ['token'],
    run: async ({ client, args }) => identityView(await client.session.loginWithToken({ token: text(args.token) }))
  },
  get_metadata_changes: {
    args: ['start', 'groups', 'limit'],
    run: async ({ client, args }) => changesView(await client.system.getMetadataChanges({
      start: metadataStart(args.start),
      groups: (optional(args.groups, texts) ?? []) as MetadataChangeGroup[],
      limit: optional(args.limit, u32) ?? DEFAULT_CHANGES_LIMIT
    }))
  },
  get_connection_info: {
    args: [],
    run: async ({ client }) => ({ server_address: (await client.getConnectionInfo()).serverAddress })
  },
  get_cluster_metadata: {
    args: [],
    run: async ({ client }) => clusterView(await client.cluster.getClusterMetadata())
  },
  retire_geo_origin: {
    args: ['origin'],
    run: async ({ client, args }) => {
      await client.cluster.retireGeoOrigin({ origin: text(args.origin) });
      return null;
    }
  }
};
