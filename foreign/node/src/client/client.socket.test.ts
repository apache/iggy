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

import assert from 'node:assert/strict';
import { once, type EventEmitter } from 'node:events';
import { readFileSync } from 'node:fs';
import { performance } from 'node:perf_hooks';
import type { AddressInfo, Socket } from 'node:net';
import { createServer, type Server } from 'node:net';
import type { Readable } from 'node:stream';
import { describe, it, type TestContext } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { createServer as createTlsServer } from 'node:tls';
import { COMMAND_CODE } from '../wire/command.code.js';
import { closeTimeouts, groupConsumerStream, singleConsumerStream, type ConsumerStreamRequest } from '../stream/consumer-stream.js';
import { PartitionReader } from '../stream/partition-reader.js';
import { IggyConsumer } from '../stream/iggy-consumer.js';
import { CommitPolicy } from '../wire/message/poll-options.js';
import { LOGIN, LOGIN_WITH_TOKEN, LOGOUT } from '../wire/index.js';
import { GET_CLUSTER_OPERATION } from '../wire/cluster/cluster-scaling.command.js';
import { GET_CLUSTER_IDENTITY, getClusterIdentity } from '../wire/cluster/get-cluster-identity.command.js';
import { LEAVE_GROUP } from '../wire/consumer-group/leave-group.command.js';
import { SYNC_GROUP } from '../wire/consumer-group/sync-group.command.js';
import { UPDATE_USER } from '../wire/user/update-user.command.js';
import { UPDATE_TOPIC } from '../wire/topic/update-topic.command.js';
import { UPDATE_STREAM } from '../wire/stream/update-stream.command.js';
import { getStreams } from '../wire/stream/get-streams.command.js';
import { OptionsScope } from '../wire/system/describe-options.command.js';
import { MetadataChangeStart, getMetadataChanges } from '../wire/system/get-metadata-changes.command.js';
import { CHANGE_PASSWORD } from '../wire/user/change-password.command.js';
import { POLL_MESSAGES, pollMessages } from '../wire/message/poll-messages.command.js';
import {
  DEFERRED_POLL_OFFSET, DEFERRED_POLL_OPTIONS_SIZE, MAX_PARTITIONS_PER_REQUEST,
  type DeferredPollOptions
} from '../wire/message/deferred-poll.utils.js';
import {
  FETCH_MESSAGES, FETCH_MESSAGES_FIELD, FETCH_MESSAGES_FIELDS_SIZE, FETCH_SECTION_FIELD, FETCH_TARGET_FIELD,
  FETCH_TARGET_SIZE, decodeFetchSection, fetchReplyHeadSize, type FetchMessages, type FetchTarget
} from '../wire/message/fetch-messages.command.js';
import { encodeMessagesBatch } from '../wire/message/message.utils.js';
import { u128ToBuf } from '../wire/number.utils.js';
import { SEND_MESSAGES, sendMessages } from '../wire/message/send-messages.command.js';
import { GET_OFFSET } from '../wire/offset/get-offset.command.js';
import { STORE_OFFSET } from '../wire/offset/store-offset.command.js';
import { DELETE_OFFSET } from '../wire/offset/delete-offset.command.js';
import { serializePartitionRoute } from '../wire/partition/partition-route.js';
import { Partitioning } from '../wire/message/partitioning.utils.js';
import { PollingStrategy, PollingStrategyKind, type PollMessagesResponse } from '../wire/message/poll.utils.js';
import { ConsumerKind } from '../wire/offset/offset.utils.js';
import { readWireName } from '../wire/vsr/index.js';
import { BIND_SECRET_BYTES, IGGY_PROTOCOL_VERSION, IGGY_PROTOCOL_VERSION_MIN, PLACEMENT_STATUS_PROTOCOL, ROUTES_BY_EPOCH } from '../wire/vsr/register.js';
import { ResponseError } from '../wire/error.utils.js';
import {
  Command,
  EMPTY_PARTITION_CONTEXT,
  EVICTION_OFFSET,
  EvictionReason,
  HEADER_SIZE,
  REPLY_OFFSET,
  REQUEST_OFFSET,
  type PartitionContext
} from '../wire/vsr/header.js';
import { Operation, operationForCode } from '../wire/vsr/operation.js';
import { VsrEvictionError } from '../wire/vsr/reply.js';
import { IggyConnection, type LinkAttempt } from './client.connection.js';
import {
  FETCH_PROGRESS_UNCERTAIN, FetchSessionChangedError, OPERATION_TIMEOUT_MS, PARTITION_LANE_BLOCKED, VsrResponseTimeoutError
} from './client.operation.js';
import {
  CommandResponseStream, FetchProgressUncertainError, LaneBlockedError, NotConnectedError, OperationNotRetainedError,
  OperationUncertainError
} from './client.socket.js';
import type { ClientConfig, RawClient, SessionChange } from './client.type.js';
import { Client, SimpleClient } from './client.js';

const TEST_SESSION = 42n;
const PARTITION_ID_SIZE = 4;
const DEFERRED_POLL_CAPACITY_EXCEEDED = 90;
const FREE_SPACE_RESERVE_REACHED = 4109;
const INVALID_SIZE_BYTES = 80;
const HISTORY_UNAVAILABLE = 87;
const LIFECYCLE_BUSY = 88;
const NOT_PRIMARY = 89;
const TIERED_READ_FAILED = 96;
const TRANSIENT_NOT_COMMITTED = 57;
const TRANSIENT_NOT_ACCEPTED = 58;
const REQUEST_ALREADY_APPLIED = 59;
const INVALID_COMMAND = 3;
const INVALID_CREDENTIALS = 42;
const STALE_CLIENT = 30;
const UNAUTHENTICATED = 40;
const UNAUTHORIZED = 41;
const WAIT_LIMIT_MS = 2_000;
const PARTITION_NOT_FOUND = 3007;
const SHADOW_STREAM_READ_ONLY = 1021;
/** How long a test server holds a logout reply while the client goes on. */
const LOGOUT_DELAY_MS = 50;
/** The error of a request whose link the server closed. */
const CLOSED_LINK = 'replica connection closed';
const TLS_CERTIFICATE = readFileSync(
  new URL('../../../../core/certs/iggy_cert.pem', import.meta.url)
);
const TLS_KEY = readFileSync(
  new URL('../../../../core/certs/iggy_key.pem', import.meta.url)
);
const TLS_CA_CERTIFICATE = readFileSync(
  new URL('../../../../core/certs/iggy_ca_cert.pem', import.meta.url)
);

type FrameHandler = (frame: Buffer, socket: Socket) => void;
/** Answers a frame in place of the default handler, and says whether it did. */
type FrameOverride = (frame: Buffer, socket: Socket) => boolean;

type VsrTestServer = {
  port: number,
  frames: Buffer[],
  sockets: Set<Socket>,
  close: () => Promise<void>,
  /** Listens again on the same port after `close`. */
  reopen: () => Promise<void>
};

/** Loopback server speaking just enough VSR framing for the client tests. */
const startVsrServer = async (
  handler: FrameHandler,
  transport: 'TCP' | 'TLS' = 'TCP'
): Promise<VsrTestServer> => {
  const frames: Buffer[] = [];
  const sockets = new Set<Socket>();
  const handleConnection = (socket: Socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    let pending = Buffer.alloc(0);
    socket.on('data', (data: Buffer) => {
      pending = Buffer.concat([pending, data]);
      while (pending.length >= HEADER_SIZE) {
        const size = pending.readUInt32LE(REQUEST_OFFSET.size);
        if (pending.length < size) break;
        const frame = pending.subarray(0, size);
        pending = pending.subarray(size);
        frames.push(Buffer.from(frame));
        handler(Buffer.from(frame), socket);
      }
    });
    socket.on('error', () => {});
  };
  const server: Server = transport === 'TLS'
    ? createTlsServer(
      { cert: TLS_CERTIFICATE, key: TLS_KEY },
      handleConnection
    )
    : createServer(handleConnection);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = (server.address() as AddressInfo).port;
  return {
    port, frames, sockets,
    close: () => new Promise((resolve) => server.close(() => resolve())),
    reopen: async () => {
      server.listen(port, '127.0.0.1');
      await once(server, 'listening');
    }
  };
};

const replyFrame = (
  request: Buffer | undefined,
  operation: number,
  body: Buffer = Buffer.alloc(0),
  status = 0
): Buffer => {
  const frame = Buffer.alloc(HEADER_SIZE + body.length);
  frame.writeUInt32LE(frame.length, REPLY_OFFSET.size);
  frame.writeUInt8(Command.Reply, REPLY_OFFSET.command);
  frame.writeUInt8(operation, REPLY_OFFSET.operation);
  frame.writeUInt32LE(status, REPLY_OFFSET.status);
  if (request) {
    frame.writeBigUInt64LE(request.readBigUInt64LE(REQUEST_OFFSET.request), REPLY_OFFSET.request);
    request.copy(frame, REPLY_OFFSET.client, REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16);
    request.copy(frame, REPLY_OFFSET.requestChecksum, REQUEST_OFFSET.requestChecksum, REQUEST_OFFSET.requestChecksum + 16);
    frame.writeBigUInt64LE(request.readBigUInt64LE(REQUEST_OFFSET.partitionIncarnation), REPLY_OFFSET.partitionIncarnation);
  }
  body.copy(frame, HEADER_SIZE);
  return frame;
};

const evictionFrame = (reason: number): Buffer => {
  const frame = Buffer.alloc(HEADER_SIZE);
  frame.writeUInt32LE(HEADER_SIZE, REPLY_OFFSET.size);
  frame.writeUInt8(Command.Eviction, REPLY_OFFSET.command);
  frame.writeUInt8(reason, EVICTION_OFFSET.reason);
  return frame;
};

const bindingIdentity = (frame: Buffer): Buffer => frame.subarray(-64, -32);

const assertSharedBinding = (register: Buffer, binding: Buffer): void => {
  assert.deepEqual(bindingIdentity(binding).subarray(0, 16),
    register.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16));
  assert.equal(bindingIdentity(binding).readBigUInt64LE(16), TEST_SESSION);
  const sdkName = readWireName(register, HEADER_SIZE + 4);
  const sdkVersion = readWireName(register, sdkName.next);
  assert.deepEqual(binding.subarray(-BIND_SECRET_BYTES),
    register.subarray(sdkVersion.next, sdkVersion.next + BIND_SECRET_BYTES));
};

const registerReplyBody = (session = TEST_SESSION): Buffer => {
  const serverVersion = Buffer.from('0.0.0');
  const body = Buffer.alloc(4 + 17 + serverVersion.length);
  body.writeUInt32LE(0, 0);
  body.writeUInt32LE(7, 4);
  body.writeBigUInt64LE(session, 8);
  body.writeUInt32LE(0, 16);
  body.writeUInt8(serverVersion.length, 20);
  serverVersion.copy(body, 21);
  return body;
};

const metadataBody = (nodes: { port: number, replicaId: number, role?: number, status?: number }[]): Buffer => {
  const name = Buffer.from('iggy-cluster');
  const header = Buffer.alloc(4 + name.length + 4);
  header.writeUInt32LE(name.length, 0);
  name.copy(header, 4);
  header.writeUInt32LE(nodes.length, 4 + name.length);
  return Buffer.concat([header, ...nodes.map(({ port, replicaId, role = 1, status = 0 }) => {
    const nodeName = Buffer.from(`iggy-node-${replicaId}`);
    const ip = Buffer.from('127.0.0.1');
    const encoded = Buffer.alloc(1 + 4 + nodeName.length + 4 + ip.length + 8 + 2);
    let offset = 0;
    encoded.writeUInt8(replicaId, offset); offset += 1;
    encoded.writeUInt32LE(nodeName.length, offset); offset += 4;
    nodeName.copy(encoded, offset); offset += nodeName.length;
    encoded.writeUInt32LE(ip.length, offset); offset += 4;
    ip.copy(encoded, offset); offset += ip.length;
    encoded.writeUInt16LE(port, offset); offset += 8;
    encoded.writeUInt8(role, offset); offset += 1;
    encoded.writeUInt8(status, offset);
    return encoded;
  })]);
};

const singleNodeMetadataBody = (port: number): Buffer => metadataBody([{ port, replicaId: 0, role: 0 }]);

const twoNodeMetadataBody = (followerPort: number, leaderPort: number, leaderRole = 0, leaderStatus = 0): Buffer =>
  metadataBody([{ port: leaderPort, replicaId: 0, role: leaderRole, status: leaderStatus },
    { port: followerPort, replicaId: 7 }]);

const threeNodeMetadataBody = (firstPort: number, secondPort: number, thirdPort: number): Buffer =>
  metadataBody([{ port: firstPort, replicaId: 0, role: 0 }, { port: secondPort, replicaId: 7 },
    { port: thirdPort, replicaId: 9 }]);

/** Register, metadata, and echo behavior of a healthy single VSR node. */
const singleNodeHandler = (port: number): FrameHandler =>
  (frame, socket) => {
    const operation = frame.readUInt8(REQUEST_OFFSET.operation);
    if (operation === Operation.Register) {
      socket.write(replyFrame(frame, Operation.Register, registerReplyBody()));
      return;
    }
    const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
    if (code === COMMAND_CODE.BindSession) {
      socket.write(replyFrame(frame, Operation.NonReplicated, registerReplyBody().subarray(4)));
      return;
    }
    if (code === COMMAND_CODE.GetClusterMetadata) {
      socket.write(
        replyFrame(frame, Operation.NonReplicated, singleNodeMetadataBody(port))
      );
      return;
    }
    if (code === COMMAND_CODE.GetPartitionRoute) {
      socket.write(replyFrame(frame, Operation.NonReplicated,
        routingBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n, LIVE_INCARNATION, 0)));
      return;
    }
    socket.write(replyFrame(frame, operation));
  };

/** `{ name: "c", geo_origin: "dc", cluster_uid: 0x0102 }`, the Rust layout vector. */
const identityBody = (): Buffer =>
  Buffer.concat([Buffer.from('0100000063020000006463010201', 'hex'), Buffer.alloc(14)]);

const vsrConfig = (port: number): ClientConfig => ({
  transport: 'TCP',
  options: { host: '127.0.0.1', port },
  credentials: { username: 'iggy', password: 'iggy' },
  reconnect: { enabled: false, interval: 100, maxRetries: 1 }
});

const groupPollPayload = (autocommit = true, partitionId = 0): Buffer =>
  POLL_MESSAGES.serialize({
    streamId: 1,
    topicId: 1,
    consumer: { kind: ConsumerKind.Group, id: 1 },
    partitionId,
    pollingStrategy: PollingStrategy.Next,
    count: 1,
    autocommit
  });

/** The incarnation that a test route names. As on the server, no partition has history 0. */
const LIVE_INCARNATION = 1n;

const routingBody = (watermark: bigint, incarnation = LIVE_INCARNATION,
  primaryReplica = 7): Buffer => {
  const route = Buffer.alloc(25);
  route.writeBigUInt64LE(incarnation, 0);
  route.writeBigUInt64LE(watermark, 8);
  route.writeUInt32LE(Number(watermark), 16);
  route.writeUInt32LE(4, 20);
  route.writeUInt8(primaryReplica, 24);
  return route;
};

const countCommand = (server: VsrTestServer, code: number): number =>
  server.frames.filter((frame) =>
    frame.readUInt8(REQUEST_OFFSET.operation) === Operation.NonReplicated &&
    frame.readUInt32LE(REQUEST_OFFSET.reserved) === code).length;

const registerCredentialsBody = (frame: Buffer): Buffer => {
  const sdkName = readWireName(frame, HEADER_SIZE + 4);
  const sdkVersion = readWireName(frame, sdkName.next);
  return frame.subarray(sdkVersion.next + BIND_SECRET_BYTES);
};

const startPollCluster = async (
  primaryOverride?: (frame: Buffer, socket: Socket) => boolean,
  coordinatorOverride?: (frame: Buffer, socket: Socket) => boolean,
  transport: 'TCP' | 'TLS' = 'TCP',
  overrides: Partial<ClientConfig> = {}
) => {
  const primary = await startVsrServer((frame, socket) => {
    if (primaryOverride?.(frame, socket))
      return;
    if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.PollMessages) {
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('primary')));
      return;
    }
    singleNodeHandler(primary.port)(frame, socket);
  }, transport);
  const coordinator = await startVsrServer((frame, socket) => {
    if (coordinatorOverride?.(frame, socket))
      return;
    const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
    if (code === COMMAND_CODE.GetClusterMetadata) {
      socket.write(replyFrame(frame, Operation.NonReplicated,
        twoNodeMetadataBody(primary.port, coordinator.port)));
      return;
    }
    if (code === COMMAND_CODE.GetPartitionRoute) {
      socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n)));
      return;
    }
    singleNodeHandler(coordinator.port)(frame, socket);
  }, transport);
  const config = {
    ...vsrConfig(coordinator.port), transport, heartbeatInterval: 0,
    options: {
      ...vsrConfig(coordinator.port).options,
      ...(transport === 'TLS' ? { ca: TLS_CA_CERTIFICATE, servername: 'localhost' } : {})
    },
    ...overrides
  };
  const client = new CommandResponseStream(config);
  return {
    client, primary, coordinator,
    close: async () => {
      client.destroy();
      await Promise.all([coordinator.close(), primary.close()]);
    }
  };
};

const sendTo = (partition: Partitioning): Buffer => SEND_MESSAGES.serialize({
  streamId: 1, topicId: 2, messages: [{ payload: 'message' }], partition
});

const explicitSend = sendTo(Partitioning.PartitionId(3));

const storeOffsetPayload = STORE_OFFSET.serialize({
  streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3, offset: 5n
});

const deleteOffsetPayload = DELETE_OFFSET.serialize({
  streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3
});

const groupStoreOffsetPayload = STORE_OFFSET.serialize({
  streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Group, id: 1 }, partitionId: 3, offset: 5n
});

const groupDeleteOffsetPayload = DELETE_OFFSET.serialize({
  streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Group, id: 1 }, partitionId: 3
});

const groupGetOffsetPayload = GET_OFFSET.serialize({
  streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Group, id: 1 }, partitionId: 3
});

/** A poll by offset without a commit, as a partition reader sends from a skip. */
const offsetPollPayload = POLL_MESSAGES.serialize({
  streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Group, id: 1 }, partitionId: 3,
  pollingStrategy: PollingStrategy.Offset(5n), count: 1, autocommit: false
});

/** Group calls whose header names one partition history, which the server fences. */
const GROUP_HISTORY_CALLS = [
  ['a poll', COMMAND_CODE.PollMessages, offsetPollPayload, Operation.NonReplicated],
  ['an offset store', COMMAND_CODE.StoreOffset, groupStoreOffsetPayload, Operation.StoreConsumerOffset],
  ['an offset delete', COMMAND_CODE.DeleteConsumerOffset, groupDeleteOffsetPayload, Operation.DeleteConsumerOffset],
  ['an offset lookup', COMMAND_CODE.GetOffset, groupGetOffsetPayload, Operation.NonReplicated]
] as const;

const CALLER_CONTEXT = { incarnation: 7n, ownerGeneration: 8n, metadataOp: 9n };

const stampedContext = (frame: Buffer) => ({
  incarnation: frame.readBigUInt64LE(REQUEST_OFFSET.partitionIncarnation),
  ownerGeneration: frame.readBigUInt64LE(REQUEST_OFFSET.ownerGeneration),
  metadataOp: frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp)
});

const framesOf = (server: VsrTestServer, operation: number): Buffer[] =>
  server.frames.filter((frame) => frame.readUInt8(REQUEST_OFFSET.operation) === operation);

/** The requests of `code`, whose frames carry `operation`. */
const callsOf = (server: VsrTestServer, code: number, operation: number): Buffer[] =>
  framesOf(server, operation).filter((frame) =>
    operation !== Operation.NonReplicated || frame.readUInt32LE(REQUEST_OFFSET.reserved) === code);

/** Body of a committed metadata reply whose single result is `code`. */
const metadataResult = (code: number): Buffer => {
  const body = Buffer.alloc(12);
  body.writeUInt32LE(1, 0);
  body.writeUInt32LE(code, 8);
  return body;
};

const RESOLVED_UPDATES = new Map<number, number>([
  [OptionsScope.Topic, Operation.UpdateTopicResolved],
  [OptionsScope.Stream, Operation.UpdateStreamResolved],
  [OptionsScope.User, Operation.UpdateUserResolved]
]);

/** The operation a committed reply carries: the primary resolves an update by its scope. */
const committedOperation = (frame: Buffer): number => {
  const operation = frame[REQUEST_OFFSET.operation];
  return operation === Operation.UpdateResource
    ? RESOLVED_UPDATES.get(frame[HEADER_SIZE]) ?? operation : operation;
};

/** A single node that also commits offset writes. */
const offsetCommittingHandler = (port: number): FrameHandler => (frame, socket) => {
  const operation = frame.readUInt8(REQUEST_OFFSET.operation);
  if (operation === Operation.StoreConsumerOffset || operation === Operation.DeleteConsumerOffset) {
    socket.write(replyFrame(frame, operation, metadataResult(0)));
    return;
  }
  singleNodeHandler(port)(frame, socket);
};

const contextServer = async (state: {
  live: bigint, refuseAll: boolean, contextStatus: number, onSend?: () => void
}) => {
  const server: VsrTestServer = await startVsrServer((frame, socket) => {
    if (frame.readUInt8(REQUEST_OFFSET.operation) === Operation.SendMessages) {
      state.onSend?.();
      const sent = frame.readBigUInt64LE(REQUEST_OFFSET.partitionIncarnation);
      socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0),
        !state.refuseAll && sent === state.live ? 0 : HISTORY_UNAVAILABLE));
      return;
    }
    if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
      const context = routingBody(0n, 0n, 0);
      context.writeBigUInt64LE(state.live, 0);
      socket.write(replyFrame(frame, Operation.NonReplicated, context, state.contextStatus));
      return;
    }
    singleNodeHandler(server.port)(frame, socket);
  });
  return server;
};

describe('raw commands to a chosen replica', () => {
  const statsCode = 10;
  const isStats = (frame: Buffer) =>
    frame[REQUEST_OFFSET.operation] === Operation.NonReplicated &&
    frame.readUInt32LE(REQUEST_OFFSET.reserved) === statsCode;

  it('sends the command to the chosen replica only, with the metadata watermark', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (!isStats(frame))
        return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('replica-7')));
      return true;
    });
    try {
      await cluster.client.sendCommand(statsCode, Buffer.alloc(0), { deadline: Date.now() + 1_000 });
      const response = await cluster.client.sendCommand(statsCode, Buffer.alloc(0),
        { replica: 7, deadline: Date.now() + 1_000 });
      assert.deepEqual(response.data, Buffer.from('replica-7'));
      const sent = cluster.primary.frames.filter(isStats);
      const routed = cluster.coordinator.frames.filter(isStats);
      assert.equal(sent.length, 1);
      assert.equal(routed.length, 1, 'only the request without a replica reached the metadata primary');
      assert.equal(stampedContext(sent[0]).incarnation, 0n);
      assert.equal(stampedContext(sent[0]).metadataOp, stampedContext(routed[0]).metadataOp);
    } finally {
      await cluster.close();
    }
  });

  it('returns 89 from the chosen replica without trying another replica', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (!isStats(frame))
        return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 89));
      return true;
    });
    try {
      await assert.rejects(cluster.client.sendCommand(statsCode, Buffer.alloc(0),
        { replica: 7, deadline: Date.now() + 1_000 }),
      (error: unknown) => error instanceof ResponseError && error.errorCode === 89);
      assert.equal(cluster.primary.frames.filter(isStats).length, 1);
      assert.equal(cluster.coordinator.frames.filter(isStats).length, 0);
    } finally {
      await cluster.close();
    }
  });

  it('retries a transient refusal on the same replica', async () => {
    let refused = false;
    const cluster = await startPollCluster((frame, socket) => {
      if (!isStats(frame))
        return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('served'), refused ? 0 : 58));
      refused = true;
      return true;
    });
    try {
      const response = await cluster.client.sendCommand(statsCode, Buffer.alloc(0),
        { replica: 7, deadline: Date.now() + 1_000 });
      assert.deepEqual(response.data, Buffer.from('served'));
      assert.equal(cluster.primary.frames.filter(isStats).length, 2);
      assert.equal(cluster.coordinator.frames.filter(isStats).length, 0);
    } finally {
      await cluster.close();
    }
  });

  it('asks the chosen replica for the cluster identity', async () => {
    const isIdentity = (frame: Buffer) =>
      frame[REQUEST_OFFSET.operation] === Operation.NonReplicated &&
      frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterIdentity;
    const cluster = await startPollCluster((frame, socket) => {
      if (!isIdentity(frame))
        return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, identityBody()));
      return true;
    });
    try {
      const response = await cluster.client.sendCommand(GET_CLUSTER_IDENTITY.code, GET_CLUSTER_IDENTITY.serialize(),
        { replica: 7, deadline: Date.now() + 1_000 });
      assert.deepEqual(GET_CLUSTER_IDENTITY.deserialize(response), { name: 'c', geoOrigin: 'dc', clusterUid: 0x0102n });
      assert.equal(cluster.primary.frames.filter(isIdentity).length, 1);
      assert.equal(cluster.coordinator.frames.filter(isIdentity).length, 0);
    } finally {
      await cluster.close();
    }
  });

  it('fails a replica the roster does not name with status 6 after one roster read', async () => {
    const cluster = await startPollCluster();
    try {
      await cluster.client.sendCommand(COMMAND_CODE.GetStreams, Buffer.alloc(0), { deadline: Date.now() + 1_000 });
      const rosters = countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata) +
        countCommand(cluster.primary, COMMAND_CODE.GetClusterMetadata);
      await assert.rejects(cluster.client.sendCommand(statsCode, Buffer.alloc(0),
        { replica: 200, deadline: Date.now() + 1_000 }),
      (error: unknown) => error instanceof ResponseError && error.errorCode === 6);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata) +
        countCommand(cluster.primary, COMMAND_CODE.GetClusterMetadata), rosters + 1);
      assert.equal(cluster.primary.frames.filter(isStats).length + cluster.coordinator.frames.filter(isStats).length, 0);
    } finally {
      await cluster.close();
    }
  });

  it('refuses replicated commands, partition reads, session control and invalid ids before the wire', async () => {
    const cluster = await startPollCluster();
    try {
      for (const command of [COMMAND_CODE.SendMessages, COMMAND_CODE.StoreOffset, COMMAND_CODE.CreateStream,
        COMMAND_CODE.PollMessages, COMMAND_CODE.GetOffset, LOGIN.code, LOGOUT.code, COMMAND_CODE.LoginRegister,
        COMMAND_CODE.LoginRegisterWithAccessToken])
        await assert.rejects(cluster.client.sendCommand(command, Buffer.alloc(0), { replica: 7 }),
          (error: unknown) => error instanceof ResponseError && error.errorCode === 3);
      for (const replica of [-1, 1.5, 256])
        await assert.rejects(cluster.client.sendCommand(statsCode, Buffer.alloc(0), { replica }),
          (error: unknown) => error instanceof ResponseError && error.errorCode === 6);
      assert.equal(cluster.primary.frames.length, 0);
      assert.equal(cluster.coordinator.frames.length, 0);
    } finally {
      await cluster.close();
    }
  });
});

describe('unified partition routing', () => {
  it('closes every link when destroyed from a replica connected listener', async () => {
    const cluster = await startPollCluster();
    const events: string[] = [];
    let connected = 0;
    const ended = once(cluster.client, 'end');
    for (const event of ['connecting', 'connectionError', 'end'])
      cluster.client.on(event, () => events.push(event));
    cluster.client.on('connected', () => {
      events.push('connected');
      if (++connected === 2) cluster.client.destroy();
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await ended;
      const afterEnd = [...events];
      await waitUntil(() => cluster.primary.sockets.size === 0 && cluster.coordinator.sockets.size === 0);
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(connected, 2);
      assert.equal(events.filter((event) => event === 'end').length, 1);
      assert.equal(events.at(-1), 'end');
      assert.deepEqual(events, afterEnd);
    } finally {
      await cluster.close();
    }
  });

  it('does not dial a late roster endpoint after destruction', async () => {
    let held: { frame: Buffer, socket: Socket } | undefined;
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata) return false;
      held = { frame, socket };
      return true;
    });
    const events: string[] = [];
    for (const event of ['connecting', 'connected', 'connectionError', 'end'])
      cluster.client.on(event, () => events.push(event));
    try {
      const login = cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      const rejected = assert.rejects(login);
      await waitUntil(() => held !== undefined);
      const { frame, socket } = held!;
      const ended = once(cluster.client, 'end');
      cluster.client.destroy();
      socket.write(replyFrame(frame, Operation.NonReplicated,
        twoNodeMetadataBody(cluster.primary.port, cluster.coordinator.port)));
      await rejected;
      await ended;
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(cluster.primary.frames.length, 0);
      assert.equal(cluster.primary.sockets.size, 0);
      assert.deepEqual(events, ['connecting', 'connected', 'end']);
    } finally {
      await cluster.close();
    }
  });

  const offset = { streamId: 1, topicId: 2, partitionId: 3,
    consumer: { kind: ConsumerKind.Single, id: 1 } };
  const poll = POLL_MESSAGES.serialize({ ...offset, count: 1,
    pollingStrategy: PollingStrategy.Next, autocommit: false });
  const requests = [
    [COMMAND_CODE.SendMessages, explicitSend, Operation.SendMessages],
    [COMMAND_CODE.PollMessages, poll, Operation.NonReplicated],
    [COMMAND_CODE.GetOffset, GET_OFFSET.serialize(offset), Operation.NonReplicated],
    [COMMAND_CODE.StoreOffset, storeOffsetPayload, Operation.StoreConsumerOffset],
    [COMMAND_CODE.DeleteConsumerOffset, deleteOffsetPayload, Operation.DeleteConsumerOffset]
  ] as const;

  for (const [command, payload, operation] of requests) {
    it(`reroutes command ${command} after89 with the identical request`, async () => {
      const replacement = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === operation &&
            (operation !== Operation.NonReplicated || frame.readUInt32LE(REQUEST_OFFSET.reserved) === command)) {
          socket.write(replyFrame(frame, operation, operation === Operation.StoreConsumerOffset ||
            operation === Operation.DeleteConsumerOffset ? metadataResult(0) : Buffer.alloc(0)));
          return;
        }
        singleNodeHandler(replacement.port)(frame, socket);
      });
      let routes = 0;
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] !== operation ||
            (operation === Operation.NonReplicated && frame.readUInt32LE(REQUEST_OFFSET.reserved) !== command))
          return false;
        socket.write(replyFrame(frame, operation, Buffer.alloc(0), 89));
        return true;
      }, (frame, socket) => {
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (code === COMMAND_CODE.GetClusterMetadata) {
          socket.write(replyFrame(frame, Operation.NonReplicated,
            threeNodeMetadataBody(cluster.coordinator.port, cluster.primary.port, replacement.port)));
          return true;
        }
        if (code !== COMMAND_CODE.GetPartitionRoute)
          return false;
        routes += 1;
        socket.write(replyFrame(frame, Operation.NonReplicated,
          routingBody(BigInt(routes), BigInt(routes), routes === 1 ? 7 : 9)));
        return true;
      });
      try {
        await cluster.client.sendCommand(command, payload, { deadline: Date.now() + 1_000 });
        const matching = (server: VsrTestServer) => framesOf(server, operation).filter((frame) =>
          operation !== Operation.NonReplicated || frame.readUInt32LE(REQUEST_OFFSET.reserved) === command);
        assert.equal(matching(cluster.primary).length, 1);
        assert.equal(matching(replacement).length, 1);
        assert.deepEqual(matching(cluster.primary)[0], matching(replacement)[0]);
        assert.deepEqual(stampedContext(matching(replacement)[0]),
          { incarnation: 1n, ownerGeneration: 0n, metadataOp: 1n });
        assert.equal(routes, 2);
        assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata), 1);
        assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1);
        const initial = cluster.coordinator.frames[0];
        for (const server of [cluster.primary, replacement]) {
          const binding = server.frames.find((frame) =>
            frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession)!;
          assertSharedBinding(initial, binding);
        }
      } finally {
        await cluster.close();
        await replacement.close();
      }
    });
  }

  it('stamps the latest metadata acknowledgement on typed send route discovery', async () => {
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.CreateStream)
        return false;
      const response = replyFrame(frame, Operation.CreateStream, metadataResult(0));
      response.writeBigUInt64LE(19n, REPLY_OFFSET.commit);
      response.writeBigUInt64LE(19n, REPLY_OFFSET.op);
      response[REPLY_OFFSET.reserved] = 1;
      socket.write(response);
      return true;
    });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      await sendMessages(async () => cluster.client)({
        streamId: 1, topicId: 2, messages: [{ payload: 'balanced' }]
      });
      const lookups = cluster.coordinator.frames.filter((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute);
      assert.equal(lookups.length, 1);
      assert.equal(stampedContext(lookups[0]).metadataOp, 19n);
    } finally {
      await cluster.close();
    }
  });

  for (const command of [COMMAND_CODE.PollMessages, COMMAND_CODE.GetOffset]) {
    it(`refreshes cached history after observing a newer metadata commit for ${command}`, async () => {
      let watermark = 1n;
      let incarnation = 7n;
      const histories: bigint[] = [];
      const cluster = await startPollCluster((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== command)
          return false;
        histories.push(stampedContext(frame).incarnation);
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0)));
        return true;
      }, (frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.UpdateResource) {
          watermark = 19n;
          incarnation = 8n;
          const response = replyFrame(frame, Operation.UpdateUserResolved, metadataResult(0));
          response.writeBigUInt64LE(watermark, REPLY_OFFSET.commit);
          response.writeBigUInt64LE(watermark, REPLY_OFFSET.op);
          response[REPLY_OFFSET.reserved] = 1;
          socket.write(response);
          return true;
        }
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute)
          return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(watermark, incarnation)));
        return true;
      });
      try {
        const payload = command === COMMAND_CODE.PollMessages
          ? groupPollPayload() : GET_OFFSET.serialize({ streamId: 1, topicId: 2,
            consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3 });
        await cluster.client.sendCommand(command, payload);
        await cluster.client.sendCommand(COMMAND_CODE.UpdateResource, Buffer.alloc(0));
        await cluster.client.sendCommand(command, payload);
        assert.deepEqual(histories, [7n, 8n]);
        assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 2);
        const lookups = cluster.coordinator.frames.filter((frame) =>
          frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute);
        assert.equal(stampedContext(lookups[1]).metadataOp, watermark);
      } finally {
        await cluster.close();
      }
    });
  }

  it('shares one route and request counter across all five partition commands', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      const operation = frame[REQUEST_OFFSET.operation];
      if (operation !== Operation.StoreConsumerOffset && operation !== Operation.DeleteConsumerOffset)
        return false;
      socket.write(replyFrame(frame, operation, metadataResult(0)));
      return true;
    });
    try {
      for (const [command, payload] of requests)
        await cluster.client.sendCommand(command, payload);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
      const boundFrames = [...cluster.coordinator.frames, ...cluster.primary.frames]
        .filter((frame) => frame.readBigUInt64LE(REQUEST_OFFSET.session) === TEST_SESSION);
      const ids = boundFrames.map((frame) => frame.readBigUInt64LE(REQUEST_OFFSET.request));
      assert.equal(new Set(ids).size, ids.length);
      assert.ok(ids.every((id) => id > 0n));
      assert.equal(framesOf(cluster.primary, Operation.Register).length, 0);
    } finally {
      await cluster.close();
    }
  });

  /**
   * Answers the first `refusals` sends below the free-space reserve, and every later one with success. `atSend` sees
   * the number of each send before its answer, and a send that it returns false for gets no answer.
   */
  const reserveCluster = (refusals: number, atSend: (send: number) => boolean = () => true) => {
    let sends = 0;
    return startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
      sends += 1;
      if (atSend(sends))
        socket.write(sends <= refusals
          ? replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), FREE_SPACE_RESERVE_REACHED)
          : replyFrame(frame, Operation.SendMessages, Buffer.alloc(0)));
      return true;
    });
  };

  /** The budget of a send below the reserve, on a mocked clock that only the server moves. */
  const RESERVE_BUDGET_MS = 300;

  it('sends the same request again on its route while the primary is below its free-space reserve', async () => {
    const cluster = await reserveCluster(2);
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      const sends = framesOf(cluster.primary, Operation.SendMessages);
      assert.equal(sends.length, 3);
      for (const send of sends) assert.deepEqual(send, sends[0]);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
    } finally {
      await cluster.close();
    }
  });

  it('ends a send refused below the free-space reserve until its deadline with that refusal', async (context) => {
    // The deadline passes as the second refusal arrives, so it ends the call between two sends.
    const cluster = await reserveCluster(Number.POSITIVE_INFINITY, (send) => {
      if (send === 2) context.mock.timers.tick(RESERVE_BUDGET_MS);
      return true;
    });
    try {
      context.mock.timers.enable({ apis: ['Date'], now: Date.now() });
      const deadline = Date.now() + RESERVE_BUDGET_MS;
      await assert.rejects(
        cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline }),
        (error: unknown) => error instanceof ResponseError &&
          error.errorCode === FREE_SPACE_RESERVE_REACHED && error.commandCode === COMMAND_CODE.SendMessages);
      const sends = framesOf(cluster.primary, Operation.SendMessages);
      assert.equal(sends.length, 2);
      for (const send of sends) assert.deepEqual(send, sends[0]);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
    } finally {
      context.mock.timers.reset();
      await cluster.close();
    }
  });

  it('ends a send as uncertain when its deadline passes before its last attempt is answered', async (context) => {
    // The second send can still commit after the deadline, so the earlier refusal does not settle the call.
    const cluster = await reserveCluster(Number.POSITIVE_INFINITY, (send) => {
      if (send === 1) return true;
      context.mock.timers.tick(RESERVE_BUDGET_MS);
      return false;
    });
    try {
      context.mock.timers.enable({ apis: ['Date'], now: Date.now() });
      const deadline = Date.now() + RESERVE_BUDGET_MS;
      await assert.rejects(
        cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline }),
        OperationUncertainError);
      const sends = framesOf(cluster.primary, Operation.SendMessages);
      assert.equal(sends.length, 2);
      for (const send of sends) assert.deepEqual(send, sends[0]);
    } finally {
      context.mock.timers.reset();
      await cluster.close();
    }
  });
});

describe('primary auto-commit polling', () => {
  for (const transport of ['TCP', 'TLS'] as const) {
    for (const refused of [false, true]) {
      it(`preserves raw poll responses over ${transport}${refused ? ' after a refusal' : ''}`, async () => {
        let expected!: Buffer;
        let polls = 0;
        const cluster = await startPollCluster((frame, socket) => {
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages)
            return false;
          polls += 1;
          expected = replyFrame(frame, Operation.NonReplicated, Buffer.from('raw primary'));
          socket.write(refused && polls === 1
            ? replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 58)
            : expected);
          return true;
        }, undefined, transport);
        let resets = 0;
        onSessionReset(cluster.client, () => { resets += 1; });
        try {
          for (let poll = 0; poll < 2; poll += 1) {
            const response = await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(),
              { handleResponse: false });
            assert.ok(Buffer.isBuffer(response), 'raw polls must return the complete VSR frame');
            assert.deepEqual(response, expected);
          }
          assert.equal(polls, refused ? 3 : 2);
          assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), refused ? 2 : 1);
          assert.equal(countCommand(cluster.primary, COMMAND_CODE.BindSession), 1);
          assert.equal(resets, 0);
        } finally {
          await cluster.close();
        }
      });
    }
  }

  for (const transport of ['TCP', 'TLS'] as const) {
    it(`retains the coordinator session and reuses authenticated primary polls over ${transport}`, async () => {
      const cluster = await startPollCluster(undefined, undefined, transport);
      const { client, primary, coordinator } = cluster;
      let resets = 0;
      onSessionReset(client, () => { resets += 1; });
      try {
        const first = await client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        const second = await client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        assert.equal(first.data.toString(), 'primary');
        assert.equal(second.data.toString(), 'primary');
        assert.equal(countCommand(coordinator, COMMAND_CODE.GetPartitionRoute), 1);
        assert.equal(countCommand(coordinator, COMMAND_CODE.PollMessages), 0);
        assert.equal(countCommand(primary, COMMAND_CODE.PollMessages), 2);
        assert.equal(countCommand(primary, COMMAND_CODE.BindSession), 1);
        assert.equal(countCommand(primary, COMMAND_CODE.GetClusterMetadata), 0,
          'auxiliary login must stay on the partition primary');
        assert.equal(primary.frames.filter((frame) =>
          frame[REQUEST_OFFSET.operation] === Operation.Register).length, 0);
        const route = coordinator.frames.find((frame) =>
          frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute)!;
        const attach = primary.frames.find((frame) =>
          frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession)!;
        assert.deepEqual(bindingIdentity(attach).subarray(0, 16),
          route.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16));
        assert.equal(bindingIdentity(attach).readBigUInt64LE(16), TEST_SESSION);
        assert.deepEqual(attach.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16),
          route.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16),
          'the auxiliary must bind the coordinator identity');
        assert.equal(resets, 0);
      } finally {
        await cluster.close();
      }
    });
  }

  it('routes manual-commit polls to the primary and keeps the standalone path', async () => {
    const cluster = await startPollCluster();
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const standalone = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(false));
      await standalone.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.PollMessages), 0);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), 1);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
      assert.equal(countCommand(server, COMMAND_CODE.PollMessages), 1);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 1);
    } finally {
      standalone.destroy();
      await cluster.close();
      await server.close();
    }
  });

  it('refreshes discovery after metadata acknowledgement while reusing healthy links and ignoring partition commits', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages)
        return false;
      const response = replyFrame(frame, Operation.SendMessages);
      response.writeBigUInt64LE(900n, REPLY_OFFSET.commit);
      response.writeBigUInt64LE(900n, REPLY_OFFSET.op);
      response[REPLY_OFFSET.reserved] = 1;
      socket.write(response);
      return true;
    }, (frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.UpdateResource)
        return false;
      const response = replyFrame(frame, Operation.UpdateTopicResolved, Buffer.alloc(4));
      response.writeBigUInt64LE(15n, REPLY_OFFSET.commit);
      response.writeBigUInt64LE(15n, REPLY_OFFSET.op);
      response[REPLY_OFFSET.reserved] = 1;
      socket.write(response);
      return true;
    });
    try {
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 2);
      await cluster.client.sendCommand(COMMAND_CODE.UpdateResource, Buffer.alloc(0), { handleResponse: false });
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const attachments = cluster.primary.frames.filter((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession);
      assert.deepEqual(attachments.map((frame) => bindingIdentity(frame).readBigUInt64LE(24)), [0n]);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 3);
      await cluster.client.sendCommand(LOGOUT.code, LOGOUT.serialize());
      // After a logout only the caller signs in again.
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const replacement = cluster.primary.frames.filter((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession).at(-1)!;
      assert.equal(bindingIdentity(replacement).readBigUInt64LE(24), 15n,
        'a new coordinator session must retain previously acknowledged metadata');
    } finally {
      await cluster.close();
    }
  });

  it('refreshes a not-admitted route without moving the coordinator', async () => {
    let polls = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages)
        return false;
      polls += 1;
      if (polls > 1)
        return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 58));
      return true;
    });
    let resets = 0;
    onSessionReset(cluster.client, () => { resets += 1; });
    try {
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      assert.equal(polls, 2);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 2);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.BindSession), 1);
      assert.equal(resets, 0);
    } finally {
      await cluster.close();
    }
  });

  for (const refusing of [COMMAND_CODE.GetPartitionRoute, COMMAND_CODE.BindSession,
    COMMAND_CODE.PollMessages]) {
    it(`reports not accepted after command ${refusing} refuses the whole poll budget`, async () => {
      const refuse = (frame: Buffer, socket: Socket): boolean => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== refusing)
          return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 58));
        return true;
      };
      const cluster = await startPollCluster(refuse, refuse);
      let resets = 0;
      onSessionReset(cluster.client, () => { resets += 1; });
      try {
        await assert.rejects(cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(),
          { deadline: Date.now() + 1_000 }), (error: unknown) =>
          error instanceof ResponseError && error.errorCode === 58);
        if (refusing === COMMAND_CODE.BindSession)
          assert.ok(countCommand(cluster.primary, COMMAND_CODE.BindSession) >= 2);
        else
          assert.ok(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute) >= 2);
        if (refusing === COMMAND_CODE.GetPartitionRoute)
          assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), 0);
        if (refusing === COMMAND_CODE.BindSession)
          assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), 0);
        assert.equal(resets, 0);
      } finally {
        await cluster.close();
      }
    });
  }

  it('refreshes the roster on each lookup pass when the primary has no TCP endpoint', async () => {
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata)
        return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, twoNodeMetadataBody(0, cluster.coordinator.port)));
      return true;
    });
    try {
      await assert.rejects(cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(),
        { deadline: Date.now() + 500 }),
      (error: unknown) => error instanceof ResponseError && error.errorCode === 58);
      assert.equal(cluster.primary.frames.length, 0);
      const rosterReads = countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata);
      assert.ok(rosterReads >= 2 && rosterReads <= 12, `expected bounded roster refreshes, got ${rosterReads}`);
    } finally {
      await cluster.close();
    }
  });

  it('sends once the next route lookup replaces a route that names an unknown primary', async () => {
    const unknownReplica = 9;
    let lookups = 0;
    const answerLookup = (frame: Buffer, socket: Socket): boolean => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated,
        ++lookups === 1 ? routingBody(1n, 0n, unknownReplica) : routingBody(2n)));
      return true;
    };
    const cluster = await startPollCluster(answerLookup, answerLookup);
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      assert.equal(lookups, 2);
      // The unknown primary refreshes the roster once, which still lacks it.
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata), 2);
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 1);
    } finally {
      await cluster.close();
    }
  });

  it('refreshes the roster again on a later pass when the first roster refresh still misses a new primary', async () => {
    const newPrimary = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.SendMessages) {
        socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0)));
        return;
      }
      singleNodeHandler(newPrimary.port)(frame, socket);
    });
    let rosters = 0;
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(2n, LIVE_INCARNATION, 9)));
        return true;
      }
      if (code === COMMAND_CODE.GetClusterMetadata) {
        rosters += 1;
        const nodes = rosters < 3
          ? [{ port: cluster.coordinator.port, replicaId: 0, role: 0 }, { port: cluster.primary.port, replicaId: 7 }]
          : [{ port: cluster.coordinator.port, replicaId: 0, role: 0 }, { port: cluster.primary.port, replicaId: 7 },
            { port: newPrimary.port, replicaId: 9 }];
        const reply = replyFrame(frame, Operation.NonReplicated, metadataBody(nodes));
        reply.writeBigUInt64LE(BigInt(rosters), REPLY_OFFSET.commit);
        socket.write(reply);
        return true;
      }
      return false;
    });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 2_000 });
      assert.equal(framesOf(newPrimary, Operation.SendMessages).length, 1);
      assert.ok(rosters >= 3);
    } finally {
      await cluster.close();
      await newPrimary.close();
    }
  });

  it('ignores an older cluster roster with a lower commit and keeps the newer fourth node connected', async () => {
    const node2 = await startVsrServer((frame, socket) => singleNodeHandler(node2.port)(frame, socket));
    const node3 = await startVsrServer((frame, socket) => singleNodeHandler(node3.port)(frame, socket));
    let metadataCalls = 0;
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata) return false;
      metadataCalls += 1;
      const nodes = metadataCalls === 1
        ? [{ port: cluster.coordinator.port, replicaId: 0, role: 0 }, { port: cluster.primary.port, replicaId: 7 },
          { port: node2.port, replicaId: 2 }, { port: node3.port, replicaId: 3 }]
        : [{ port: cluster.coordinator.port, replicaId: 0, role: 0 }, { port: cluster.primary.port, replicaId: 7 },
          { port: node2.port, replicaId: 2 }];
      const reply = replyFrame(frame, Operation.NonReplicated, metadataBody(nodes));
      reply.writeBigUInt64LE(metadataCalls === 1 ? 10n : 5n, REPLY_OFFSET.commit);
      socket.write(reply);
      return true;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(node3, COMMAND_CODE.BindSession) === 1);
      // Normal GetClusterMetadata returns older commit 5n with only 3 nodes -> must be ignored.
      await cluster.client.sendCommand(COMMAND_CODE.GetClusterMetadata, Buffer.alloc(0));
      // Explicit { replica } read returns older 3-node roster -> must never install either.
      await cluster.client.sendCommand(COMMAND_CODE.GetClusterMetadata, Buffer.alloc(0), { replica: 0 });
      assert.equal(node3.sockets.size, 1);
      await cluster.client.sendCommand(COMMAND_CODE.Ping, Buffer.alloc(0), { replica: 3 });
      assert.equal(countCommand(node3, COMMAND_CODE.Ping), 1);
    } finally {
      await cluster.close();
      await node2.close();
      await node3.close();
    }
  });

  for (const standalone of [false, true]) {
    for (const failure of ['empty reply', 'empty roster', 'unavailable']) {
      it(`requires valid topology after ${failure} before ${standalone ? 'standalone' : 'cluster'} polling`, async () => {
        const clusterName = Buffer.from('cluster-without-nodes');
        const emptyRoster = Buffer.alloc(4 + clusterName.length + 4);
        emptyRoster.writeUInt32LE(clusterName.length, 0);
        clusterName.copy(emptyRoster, 4);
        let rejectMetadata = true;
        let coordinatorPort = 0;
        const cluster = await startPollCluster(undefined, (frame, socket) => {
          if (standalone && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
            socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(0n, LIVE_INCARNATION, 0)));
            return true;
          }
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata)
            return false;
          if (rejectMetadata) {
            socket.write(replyFrame(frame, Operation.NonReplicated,
              failure === 'empty roster' ? emptyRoster : Buffer.alloc(0),
              failure === 'unavailable' ? 5 : 0));
            return true;
          }
          if (standalone) {
            socket.write(replyFrame(frame, Operation.NonReplicated, singleNodeMetadataBody(coordinatorPort)));
            return true;
          }
          return false;
        });
        coordinatorPort = cluster.coordinator.port;
        let resets = 0;
        onSessionReset(cluster.client, () => { resets += 1; });
        try {
          await assert.rejects(cluster.client.authenticate(vsrConfig(coordinatorPort).credentials));
          await assert.rejects(cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload()));
          assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.PollMessages), 0);
          assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 0);
          assert.equal(cluster.primary.frames.length, 0);
          rejectMetadata = false;
          await cluster.client.authenticate(vsrConfig(coordinatorPort).credentials);
          await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
          rejectMetadata = true;
          const refresh = cluster.client.sendCommand(COMMAND_CODE.GetClusterMetadata, Buffer.alloc(0));
          if (failure === 'unavailable')
            await assert.rejects(refresh, (error: unknown) => error instanceof ResponseError && error.errorCode === 5);
          else
            await assert.rejects(refresh);
          const reads = countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata);
          await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
          assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata), reads);
          assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.PollMessages), standalone ? 2 : 0);
          assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
          assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), standalone ? 0 : 2);
          assert.equal(resets, 1);
        } finally {
          await cluster.close();
        }
      });
    }
  }

  it('refreshes a stalled auxiliary TLS dial within the shared poll budget', async () => {
    const held: Socket[] = [];
    const silent = createServer((socket) => {
      held.push(socket);
      socket.resume();
    });
    silent.listen(0, '127.0.0.1');
    await once(silent, 'listening');
    const silentPort = (silent.address() as AddressInfo).port;
    let routes = 0;
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        socket.write(replyFrame(frame, Operation.NonReplicated,
          threeNodeMetadataBody(cluster.coordinator.port, cluster.primary.port, silentPort)));
        return true;
      }
      if (code !== COMMAND_CODE.GetPartitionRoute)
        return false;
      routes += 1;
      socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(BigInt(routes), LIVE_INCARNATION, routes === 1 ? 9 : 7)));
      return true;
    }, 'TLS');
    let resets = 0;
    onSessionReset(cluster.client, () => { resets += 1; });
    try {
      const response = await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(),
        { deadline: Date.now() + 5_000 });
      assert.equal(response.data.toString(), 'primary');
      assert.equal(routes, 2);
      assert.equal(held.length, 1);
      assert.equal(held[0].destroyed, true);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), 1);
      assert.equal(resets, 0);
    } finally {
      await cluster.close();
      held.forEach((socket) => socket.destroy());
      await new Promise<void>((resolve) => silent.close(() => resolve()));
    }
  });

  for (const operation of [Operation.TruncatePartition, Operation.DeleteSegments]) {
    it(`raises the discovery floor for a DeleteSegments acknowledgement with operation ${operation}`, async () => {
      const cluster = await startPollCluster(undefined, (frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] !== Operation.DeleteSegments)
          return false;
        const response = replyFrame(frame, operation,
          operation === Operation.TruncatePartition ? Buffer.alloc(4) : Buffer.alloc(0));
        response.writeBigUInt64LE(50n, REPLY_OFFSET.commit);
        response.writeBigUInt64LE(50n, REPLY_OFFSET.op);
        response[REPLY_OFFSET.reserved] = 1;
        socket.write(response);
        return true;
      });
      try {
        await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        await cluster.client.sendCommand(COMMAND_CODE.DeleteSegments, Buffer.alloc(0));
        await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        const attachments = cluster.primary.frames.filter((frame) =>
          frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession);
        assert.deepEqual(attachments.map((frame) => bindingIdentity(frame).readBigUInt64LE(24)), [0n]);
        const lookup = cluster.coordinator.frames.filter((frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute).at(-1)!;
        assert.equal(stampedContext(lookup).metadataOp, 50n);
        assert.equal(cluster.primary.frames.filter((frame) => frame[REQUEST_OFFSET.operation] === Operation.Register).length, 0);
      } finally {
        await cluster.close();
      }
    });
  }

  it('keeps queued poll context captured and refreshes the next call after metadata acknowledgement', async () => {
    let firstPoll!: (value: { socket: Socket, frame: Buffer }) => void;
    const admitted = new Promise<{ socket: Socket, frame: Buffer }>((resolve) => { firstPoll = resolve; });
    let polls = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages || ++polls !== 1)
        return false;
      firstPoll({ socket, frame });
      return true;
    }, (frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.UpdateResource)
        return false;
      const response = replyFrame(frame, Operation.UpdateTopicResolved, Buffer.alloc(4));
      response.writeBigUInt64LE(21n, REPLY_OFFSET.commit);
      response.writeBigUInt64LE(21n, REPLY_OFFSET.op);
      response[REPLY_OFFSET.reserved] = 1;
      socket.write(response);
      return true;
    });
    try {
      const first = cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const { socket, frame } = await admitted;
      const second = cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      await cluster.client.sendCommand(COMMAND_CODE.UpdateResource, Buffer.alloc(0));
      assert.equal(polls, 1, 'progress polls on one partition share its mutation lane');
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('primary')));
      await Promise.all([first, second]);
      assert.equal(polls, 2);
      const attachments = cluster.primary.frames.filter((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession);
      assert.deepEqual(attachments.map((frame) => bindingIdentity(frame).readBigUInt64LE(24)), [0n]);
      const queued = cluster.primary.frames.filter((frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.PollMessages);
      assert.deepEqual(queued.map(stampedContext), [stampedContext(frame), stampedContext(frame)]);
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const fresh = cluster.primary.frames.filter((frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.PollMessages).at(-1)!;
      assert.equal(stampedContext(fresh).metadataOp, 21n);
    } finally {
      await cluster.close();
    }
  });

  for (const failure of ['disconnect', 'not committed', 'timeout', 'partial reply', 'stale session', 'unauthenticated'] as const) {
    it(`replays only a refused primary poll after ${failure}`, async () => {
      // Only these two polls get no whole reply and end at the deadline.
      const pollLimit = failure === 'timeout' || failure === 'partial reply' ? 300 : WAIT_LIMIT_MS;
      let polls = 0;
      const cluster = await startPollCluster((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages)
          return false;
        polls += 1;
        if (polls > 1)
          return false;
        if (failure === 'disconnect') socket.destroy();
        if (failure === 'not committed')
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 57));
        if (failure === 'stale session')
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 30));
        if (failure === 'unauthenticated')
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 40));
        if (failure === 'partial reply')
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('partial')).subarray(0, HEADER_SIZE + 1));
        return true;
      }, undefined, 'TCP', { reconnect: { enabled: true, interval: 10, maxRetries: 2 } });
      let resets = 0;
      onSessionReset(cluster.client, () => { resets += 1; });
      try {
        const first = cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(),
          { deadline: Date.now() + pollLimit });
        if (failure === 'unauthenticated') {
          await first;
          assert.equal(polls, 2);
          assert.equal(resets, 0);
          assert.equal(countCommand(cluster.primary, COMMAND_CODE.BindSession), 2);
          return;
        }
        let operationId!: bigint;
        await assert.rejects(first, (error: unknown) => {
          assert.ok(error instanceof FetchProgressUncertainError, String(error));
          operationId = error.operationId!;
          return true;
        });
        assert.equal(polls, 1);
        assert.equal(resets, 0);
        if (failure === 'partial reply') {
          await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
          assert.equal(polls, 1);
        } else {
          await assert.rejects(cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload()), (error: unknown) =>
            error instanceof LaneBlockedError && error.errorCode === PARTITION_LANE_BLOCKED &&
            error.operationId === operationId);
          cluster.client.abandonOperation(operationId);
          await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
          assert.equal(polls, 2);
          assert.equal(countCommand(cluster.primary, COMMAND_CODE.BindSession),
            failure === 'disconnect' || failure === 'stale session' ? 2 : 1);
        }
      } finally {
        await cluster.close();
      }
    });
  }

  for (const status of [30, 40]) {
    it(`rebuilds an auxiliary rejected with session status ${status} before poll admission`, async () => {
      let attachments = 0;
      const cluster = await startPollCluster((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.BindSession || ++attachments > 1)
          return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), status));
        return true;
      }, undefined, 'TCP', { reconnect: { enabled: true, interval: 10, maxRetries: 1 } });
      let resets = 0;
      onSessionReset(cluster.client, () => { resets += 1; });
      try {
        // A 30 refusal fails only the link, so the slot binds the same session
        // again. A 40 ends the session, and the poll that never left the
        // client starts again under the next one.
        await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        assert.equal(attachments, 2);
        assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), 2);
        assert.equal(cluster.primary.frames.filter((frame) => frame[REQUEST_OFFSET.operation] === Operation.Register).length, 0);
        assert.equal(resets, status === STALE_CLIENT ? 0 : 1);
      } finally {
        await cluster.close();
      }
    });

    it(`rebinds a detached control link after status ${status}`, async () => {
      const registered = new Set<Socket>();
      let routes = 0;
      const cluster = await startPollCluster(undefined, (frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.Register ||
            frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession) {
          assert.equal(registered.has(socket), false,
            'session recovery must replace the rejected control transport');
          registered.add(socket);
        }
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute || ++routes > 1)
          return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), status));
        return true;
      }, 'TCP', { reconnect: { enabled: true, interval: 10, maxRetries: 1 } });
      let resets = 0;
      onSessionReset(cluster.client, () => { resets += 1; });
      try {
        const first = cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        if (status === STALE_CLIENT) {
          await assert.rejects(first, (error: unknown) => error instanceof ResponseError && error.errorCode === status);
          assert.equal(routes, 1);
          assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), 0);
        } else {
          await first;
        }
        // A lookup on the fake primary routes the poll to replica 0, so wait
        // until the metadata link is bound again on a new socket.
        const replicas = (cluster.client as unknown as { replicas: Map<number, { attached: boolean }> }).replicas;
        await waitUntil(() => registered.size === 2 && replicas.get(0)?.attached === true);
        await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        assert.equal(registered.size, 2);
        assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages) +
          countCommand(cluster.coordinator, COMMAND_CODE.PollMessages), status === STALE_CLIENT ? 1 : 2);
        assert.equal(resets, 0);
      } finally {
        await cluster.close();
      }
    });
  }

  it('binds primary connections after credential changes without another login', async () => {
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      const operation = frame[REQUEST_OFFSET.operation];
      if (operation !== Operation.UpdateResource && operation !== Operation.ChangePassword)
        return false;
      socket.write(replyFrame(frame, committedOperation(frame), Buffer.alloc(4)));
      return true;
    });
    try {
      await cluster.client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'manual', password: 'first' }));
      await cluster.client.sendCommand(UPDATE_USER.code, UPDATE_USER.serialize({ userId: 7, username: 'renamed' }));
      await cluster.client.sendCommand(CHANGE_PASSWORD.code, CHANGE_PASSWORD.serialize({
        userId: 7, currentPassword: 'first', newPassword: 'second'
      }));
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const login = cluster.coordinator.frames.find((frame) => frame[REQUEST_OFFSET.operation] === Operation.Register)!;
      const credentials = registerCredentialsBody(login);
      const username = readWireName(credentials, 0);
      const password = readWireName(credentials, username.next);
      assert.equal(username.value, 'manual');
      assert.equal(password.value, 'first');
      const binding = cluster.primary.frames.find((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession)!;
      assertSharedBinding(login, binding);
      assert.equal(cluster.primary.frames.filter((frame) =>
        frame[REQUEST_OFFSET.operation] === Operation.Register).length, 0);
    } finally {
      await cluster.close();
    }
  });

  it('binds auxiliaries with the proof from PAT registration', async () => {
    const cluster = await startPollCluster();
    try {
      await cluster.client.sendCommand(LOGIN_WITH_TOKEN.code, LOGIN_WITH_TOKEN.serialize({ token: 'manual-token' }));
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const login = cluster.coordinator.frames.find((frame) => frame[REQUEST_OFFSET.operation] === Operation.Register)!;
      const sdkName = readWireName(login, HEADER_SIZE + 4);
      const sdkVersion = readWireName(login, sdkName.next);
      assert.equal(readWireName(login, sdkVersion.next + BIND_SECRET_BYTES).value, 'manual-token');
      assertSharedBinding(login, cluster.primary.frames.find((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession)!);
    } finally {
      await cluster.close();
    }
  });

  for (const manual of [
    { command: LOGIN.code, payload: LOGIN.serialize({ username: 'manual', password: 'first' }), identity: 'manual' },
    { command: LOGIN_WITH_TOKEN.code, payload: LOGIN_WITH_TOKEN.serialize({ token: 'manual-token' }), identity: 'manual-token' }
  ]) {
    it(`retains ${manual.identity} across recovery and never signs in by itself after logout`, async () => {
      let coordinatorSocket!: Socket;
      const cluster = await startPollCluster(undefined, (_frame, socket) => {
        coordinatorSocket = socket;
        return false;
      });
      try {
        await cluster.client.sendCommand(manual.command, manual.payload);
        await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        const reset = onceSessionReset(cluster.client);
        coordinatorSocket.write(evictionFrame(EvictionReason.SessionError));
        await reset;
        await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
        for (const server of [cluster.coordinator]) {
          const login = server.frames.filter((frame) => frame[REQUEST_OFFSET.operation] === Operation.Register).at(-1)!;
          assert.equal(readWireName(registerCredentialsBody(login), 0).value, manual.identity);
          assertSharedBinding(login, cluster.primary.frames.filter((frame) =>
            frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession).at(-1)!);
        }
        await cluster.client.sendCommand(LOGOUT.code, LOGOUT.serialize());
        const registers = framesOf(cluster.coordinator, Operation.Register).length;
        await assert.rejects(cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload()), (error: unknown) =>
          error instanceof ResponseError && error.errorCode === UNAUTHENTICATED &&
          error.commandCode === COMMAND_CODE.PollMessages);
        assert.equal(framesOf(cluster.coordinator, Operation.Register).length, registers);
      } finally {
        await cluster.close();
      }
    });
  }

  it('updates the configured identity after its password and username change', async () => {
    let coordinatorSocket!: Socket;
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      coordinatorSocket = socket;
      const operation = frame[REQUEST_OFFSET.operation];
      if (operation !== Operation.UpdateResource && operation !== Operation.ChangePassword)
        return false;
      socket.write(replyFrame(frame, committedOperation(frame), Buffer.alloc(4)));
      return true;
    });
    try {
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      await cluster.client.sendCommand(UPDATE_USER.code, UPDATE_USER.serialize({ userId: 7, username: 'renamed' }));
      await cluster.client.sendCommand(CHANGE_PASSWORD.code, CHANGE_PASSWORD.serialize({
        userId: 7, currentPassword: 'iggy', newPassword: 'second'
      }));
      const reset = onceSessionReset(cluster.client);
      coordinatorSocket.write(evictionFrame(EvictionReason.SessionError));
      await reset;
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      for (const server of [cluster.coordinator]) {
        const login = server.frames.filter((frame) => frame[REQUEST_OFFSET.operation] === Operation.Register).at(-1)!;
        const credentials = registerCredentialsBody(login);
        const username = readWireName(credentials, 0);
        assert.equal(username.value, 'renamed');
        assert.equal(readWireName(credentials, username.next).value, 'second');
        assertSharedBinding(login, cluster.primary.frames.filter((frame) =>
          frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession).at(-1)!);
      }
    } finally {
      await cluster.close();
    }
  });

  it('keeps the signed-in identity when a stream or topic rename names it', async () => {
    let coordinatorSocket!: Socket;
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      coordinatorSocket = socket;
      if (frame[REQUEST_OFFSET.operation] !== Operation.UpdateResource)
        return false;
      socket.write(replyFrame(frame, committedOperation(frame), Buffer.alloc(4)));
      return true;
    });
    try {
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      for (const streamId of [7, 'iggy'])
        await cluster.client.sendCommand(UPDATE_TOPIC.code,
          UPDATE_TOPIC.serialize({ streamId, topicId: 'iggy', name: 'renamed' }));
      for (const streamId of [7, 'iggy'])
        await cluster.client.sendCommand(UPDATE_STREAM.code,
          UPDATE_STREAM.serialize({ streamId, name: 'renamed' }));
      const reset = onceSessionReset(cluster.client);
      coordinatorSocket.write(evictionFrame(EvictionReason.SessionError));
      await reset;
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const login = cluster.coordinator.frames.filter((frame) =>
        frame[REQUEST_OFFSET.operation] === Operation.Register).at(-1)!;
      assert.equal(readWireName(registerCredentialsBody(login), 0).value, 'iggy');
    } finally {
      await cluster.close();
    }
  });

  it('keeps the old identity when its rename is refused', async () => {
    let coordinatorSocket!: Socket;
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      coordinatorSocket = socket;
      if (frame[REQUEST_OFFSET.operation] !== Operation.UpdateResource)
        return false;
      const response = replyFrame(frame, committedOperation(frame), metadataResult(UNAUTHORIZED));
      response.writeBigUInt64LE(3n, REPLY_OFFSET.commit);
      response.writeBigUInt64LE(3n, REPLY_OFFSET.op);
      response[REPLY_OFFSET.reserved] = 1;
      socket.write(response);
      return true;
    });
    try {
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      await assert.rejects(
        cluster.client.sendCommand(UPDATE_USER.code, UPDATE_USER.serialize({ userId: 7, username: 'renamed' })),
        (error: unknown) => error instanceof ResponseError && error.errorCode === UNAUTHORIZED
      );
      const reset = onceSessionReset(cluster.client);
      coordinatorSocket.write(evictionFrame(EvictionReason.SessionError));
      await reset;
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const login = cluster.coordinator.frames.filter((frame) =>
        frame[REQUEST_OFFSET.operation] === Operation.Register).at(-1)!;
      assert.equal(readWireName(registerCredentialsBody(login), 0).value, 'iggy');
    } finally {
      await cluster.close();
    }
  });

  it('closes a waiting primary exchange on coordinator logout without replay', async () => {
    let admitted!: () => void;
    const pendingAdmission = new Promise<void>((resolve) => { admitted = resolve; });
    const cluster = await startPollCluster((frame) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages)
        return false;
      admitted();
      return true;
    });
    try {
      const polling = cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      const failed = assert.rejects(polling, FetchProgressUncertainError);
      await pendingAdmission;
      await cluster.client.sendCommand(LOGOUT.code, LOGOUT.serialize());
      await failed;
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), 1);
      assert.equal(cluster.client.isAuthenticated, false);
    } finally {
      await cluster.close();
    }
  });
});

describe('VSR client socket', () => {

  it('exchanges VSR frames over TLS', async () => {
    const server = await startVsrServer(
      (frame, socket) => singleNodeHandler(server.port)(frame, socket),
      'TLS'
    );
    const client = new CommandResponseStream({
      ...vsrConfig(server.port),
      transport: 'TLS',
      options: {
        host: '127.0.0.1',
        port: server.port,
        servername: 'localhost',
        ca: TLS_CA_CERTIFICATE
      }
    });
    try {
      const response = await client.sendCommand(60_015, Buffer.from('tls'));

      assert.equal(response.status, 0);
      assert.equal(server.frames.length, 3);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('registers one session before the first authenticated command', async () => {
    const server = await startVsrServer(
      (frame, socket) => singleNodeHandler(server.port)(frame, socket)
    );
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      const response = await client.sendCommand(
        60_001,
        Buffer.from('opaque')
      );
      assert.equal(response.status, 0);

      const operations = server.frames.map(
        (frame) => frame.readUInt8(REQUEST_OFFSET.operation)
      );
      assert.deepEqual(operations, [
        Operation.Register,
        Operation.NonReplicated,
        Operation.NonReplicated
      ]);
      const register = server.frames[0];
      assert.equal(register.readBigUInt64LE(REQUEST_OFFSET.request), 0n);
      assert.equal(register.readBigUInt64LE(REQUEST_OFFSET.session), 0n);
      const settlement = server.frames[1];
      assert.equal(
        settlement.readUInt32LE(REQUEST_OFFSET.reserved),
        COMMAND_CODE.GetClusterMetadata
      );
      const request = server.frames[2];
      assert.equal(
        request.readBigUInt64LE(REQUEST_OFFSET.session),
        TEST_SESSION
      );
      assert.equal(request.readUInt32LE(REQUEST_OFFSET.reserved), 60_001);
      assert.equal(client.isAuthenticated, true);
      assert.equal(client.userId, 7);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  for (const code of [COMMAND_CODE.GetStats, COMMAND_CODE.GetUsers, COMMAND_CODE.GetStreams,
    COMMAND_CODE.GetTopics, COMMAND_CODE.GetPartitions, COMMAND_CODE.GetGroups]) {
    it(`replays the identical frame of read ${code} on a transient response`, async () => {
      let attempts = 0;
      const server = await startVsrServer((frame, socket) => {
        const operation = frame.readUInt8(REQUEST_OFFSET.operation);
        if (operation !== Operation.NonReplicated ||
            frame.readUInt32LE(REQUEST_OFFSET.reserved) !== code)
          return singleNodeHandler(server.port)(frame, socket);
        attempts += 1;
        socket.write(
          attempts === 1
            ? replyFrame(frame, operation, Buffer.alloc(0), 57)
            : replyFrame(frame, operation, Buffer.from('done'))
        );
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        const response = await client.sendCommand(
          code,
          Buffer.from('retry-me')
        );
        assert.equal(attempts, 2);
        assert.deepEqual(response.data, Buffer.from('done'));
        const sent = server.frames.filter(
          (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === code
        );
        assert.equal(sent.length, 2);
        assert.deepEqual(sent[0], sent[1]);
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  it('resends a metadata changes read after an uncommitted response', async () => {
    // A behind answer before op 1: status 1, phase 0, no log id, zero ops, no cursor.
    const behind = Buffer.concat([Buffer.from([1, 0, 0]), Buffer.alloc(24), Buffer.alloc(2 + 4 + 4 + 2)]);
    let attempts = 0;
    const server = await startVsrServer((frame, socket) => {
      const operation = frame.readUInt8(REQUEST_OFFSET.operation);
      if (operation !== Operation.NonReplicated ||
          frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetMetadataChanges)
        return singleNodeHandler(server.port)(frame, socket);
      attempts += 1;
      socket.write(
        attempts === 1
          ? replyFrame(frame, operation, Buffer.alloc(0), 57)
          : replyFrame(frame, operation, behind)
      );
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      const changes = await getMetadataChanges(async () => client)({ start: MetadataChangeStart.Latest });
      assert.equal(attempts, 2);
      assert.equal(changes.status, 'behind');
      assert.equal(changes.next, null);
      const sent = server.frames.filter(
        (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetMetadataChanges
      );
      assert.equal(sent.length, 2);
      assert.deepEqual(sent[0], sent[1]);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('reads the cluster identity with an empty non-replicated request, resent after an uncommitted response', async () => {
    let attempts = 0;
    const server = await startVsrServer((frame, socket) => {
      const operation = frame.readUInt8(REQUEST_OFFSET.operation);
      if (operation !== Operation.NonReplicated ||
          frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterIdentity)
        return singleNodeHandler(server.port)(frame, socket);
      attempts += 1;
      socket.write(
        attempts === 1
          ? replyFrame(frame, operation, Buffer.alloc(0), TRANSIENT_NOT_COMMITTED)
          : replyFrame(frame, operation, identityBody())
      );
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      const identity = await getClusterIdentity(async () => client)();
      assert.deepEqual(identity, { name: 'c', geoOrigin: 'dc', clusterUid: 0x0102n });
      assert.equal(attempts, 2);
      const sent = server.frames.filter(
        (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterIdentity
      );
      assert.equal(sent.length, 2);
      assert.equal(sent[0].length, HEADER_SIZE);
      assert.equal(sent[0].readUInt8(REQUEST_OFFSET.operation), Operation.NonReplicated);
      assert.deepEqual(sent[0], sent[1]);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('routes eviction out of band without desynchronizing replies', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_003) {
        socket.write(Buffer.concat([
          evictionFrame(EvictionReason.InvalidCredentials),
          replyFrame(frame, Operation.NonReplicated, Buffer.from('stale'))
        ]));
        return;
      }
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_014) {
        socket.write(
          replyFrame(frame, Operation.NonReplicated, Buffer.from('fresh'))
        );
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      let sessionResets = 0;
      let evictions = 0;
      onSessionReset(client, () => { sessionResets += 1; });
      client.on('eviction', () => { evictions += 1; });
      await assert.rejects(
        () => client.sendCommand(
          60_003,
          Buffer.alloc(0)
        ),
        (error: unknown) =>
          error instanceof VsrEvictionError && error.errorCode === INVALID_CREDENTIALS
      );
      assert.ok(sessionResets >= 1);
      assert.equal(evictions, 1);
      assert.equal(client.isAuthenticated, false);
      const response = await client.sendCommand(60_014, Buffer.alloc(0));
      assert.deepEqual(response.data, Buffer.from('fresh'));
    } finally {
      client.destroy();
      await server.close();
    }
  });

  for (const order of ['before', 'after'] as const) {
    it(`suppresses eviction when destroyed ${order} the socket's data handler`, async () => {
      const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
      const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
      try {
        await client.sendCommand(COMMAND_CODE.Ping, Buffer.alloc(0));
        const socket = client.getReadStream();
        const peer = [...server.sockets].find((candidate) => candidate.remotePort === socket.localPort);
        assert.ok(peer);
        const events: string[] = [];
        client.on('eviction', () => events.push('eviction'));
        client.on('end', () => events.push('end'));
        const ended = once(client, 'end', { signal: AbortSignal.timeout(WAIT_LIMIT_MS) });
        if (order === 'before') socket.prependOnceListener('data', () => client.destroy());
        else socket.once('data', () => client.destroy());
        peer.write(evictionFrame(EvictionReason.SessionError));
        await ended;
        assert.deepEqual(events, ['end']);
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  it('reports whether a session reset ended a signed-in session', async () => {
    let registers = 0;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.Register && ++registers === 1) {
        socket.write(evictionFrame(EvictionReason.InvalidCredentials));
        return;
      }
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetStats) {
        socket.write(evictionFrame(EvictionReason.SessionError));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    const resets: unknown[] = [];
    onSessionReset(client, ({ signedIn }) => { resets.push(signedIn); });
    try {
      await assert.rejects(client.authenticate(vsrConfig(server.port).credentials), VsrEvictionError);
      await client.authenticate(vsrConfig(server.port).credentials);
      // A group poll retries after this reset: the client signs in again by itself.
      await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), VsrEvictionError);
      await waitUntil(() => client.isAuthenticated);
      assert.equal(registers, 3);
      await client.sendCommand(LOGOUT.code, LOGOUT.serialize());
      // The sign-in after the refused one, the recovery after the session failure, then the logout.
      assert.deepEqual(resets, [false, true, true]);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('fails an in-flight request when the connection drops', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_004) {
        socket.destroy();
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await assert.rejects(
        () => client.sendCommand(
          60_004,
          Buffer.alloc(0)
        )
      );
      assert.equal(client.isAuthenticated, true);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  // The node a client authenticated on dies. Its next command has to complete
  // on a survivor the roster named, under a session established there.
  // Mirrors `core/integration/tests/cluster/failover_client_continuity.rs`.
  it('resumes on a survivor after the node it authenticated on dies',
    async () => {
      const primarySockets = new Set<Socket>();
      let primaryDead = false;

      const survivor = await startVsrServer((frame, socket) => {
        const operation = frame.readUInt8(REQUEST_OFFSET.operation);
        if (operation === Operation.Register ||
            frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession) {
          singleNodeHandler(survivor.port)(frame, socket);
          return;
        }
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (code === COMMAND_CODE.GetClusterMetadata) {
          // The survivor leads once the primary is gone.
          socket.write(replyFrame(frame,
            Operation.NonReplicated,
            twoNodeMetadataBody(primary.port, survivor.port)
          ));
          return;
        }
        socket.write(replyFrame(frame, operation));
      });

      const primary = await startVsrServer((frame, socket) => {
        primarySockets.add(socket);
        if (primaryDead) {
          socket.destroy();
          return;
        }
        const operation = frame.readUInt8(REQUEST_OFFSET.operation);
        if (operation === Operation.Register) {
          socket.write(replyFrame(frame, Operation.Register, registerReplyBody()));
          return;
        }
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (code === COMMAND_CODE.GetClusterMetadata) {
          // The primary leads, so the login settles here and the roster is
          // only remembered, not acted on, until the node dies.
          socket.write(replyFrame(frame,
            Operation.NonReplicated,
            twoNodeMetadataBody(survivor.port, primary.port)
          ));
          return;
        }
        socket.write(replyFrame(frame, operation));
      });

      const config: ClientConfig = {
        ...vsrConfig(primary.port),
        reconnect: { enabled: true, interval: 1, maxRetries: 3 }
      };
      const client = new CommandResponseStream(config);
      try {
        await client.authenticate(config.credentials);
        await client.sendCommand(60_021, Buffer.alloc(0));
        assert.ok(
          primary.frames.some(
            (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_021
          ),
          'the live primary answered the first command'
        );

        primaryDead = true;
        for (const socket of primarySockets)
          socket.destroy();
        await primary.close();

        // The attempt in flight when the socket died is allowed to fail. The
        // one after it has to land on the survivor. Two attempts, not a
        // polling loop: the comment above promises at most one failed
        // submission, and a loop of twenty would pass with nineteen failures.
        let resumed = false;
        let lastError: unknown;
        for (let attempt = 0; attempt < 2 && !resumed; attempt += 1) {
          try {
            await client.sendCommand(60_021, Buffer.alloc(0));
            resumed = true;
          } catch (error) {
            lastError = error;
          }
        }
        assert.ok(resumed, `the client never resumed: ${String(lastError)}`);

        assert.equal(countCommand(survivor, COMMAND_CODE.BindSession), 1);
        assertSharedBinding(primary.frames[0], survivor.frames[0]);
        assert.ok(
          survivor.frames.some(
            (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_021
          ),
          'the command landed on the survivor the roster named'
        );
      } finally {
        client.destroy();
        await survivor.close();
      }
    });

  it('keeps a single-node login on its node', async () => {
    const server = await startVsrServer(
      (frame, socket) => singleNodeHandler(server.port)(frame, socket)
    );
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.authenticate(vsrConfig(server.port).credentials);

      const operations = server.frames.map(
        (frame) => frame.readUInt8(REQUEST_OFFSET.operation)
      );
      assert.deepEqual(operations, [
        Operation.Register,
        Operation.NonReplicated
      ]);
      assert.equal(
        server.frames[1].readUInt32LE(REQUEST_OFFSET.reserved),
        COMMAND_CODE.GetClusterMetadata
      );
      assert.equal(client.isAuthenticated, true);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('redials the configured endpoint of a single node that advertises another', async () => {
    const unreachable = await startVsrServer(() => {});
    const advertisedPort = unreachable.port;
    await unreachable.close();
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
        socket.write(replyFrame(frame, Operation.NonReplicated, singleNodeMetadataBody(advertisedPort)));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0,
      reconnect: { enabled: true, interval: 1, maxRetries: 3 } });
    try {
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { deadline: Date.now() + 2_000 });
      assert.equal(countCommand(server, COMMAND_CODE.BindSession), 0);
      const slot = (client as unknown as { replicas: Map<number, { dialEndpoint: unknown }> }).replicas.get(0);
      assert.deepEqual(slot?.dialEndpoint, vsrConfig(server.port).options);

      for (const socket of server.sockets) socket.destroy();
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { deadline: Date.now() + 2_000 });
      assert.equal(countCommand(server, COMMAND_CODE.BindSession), 1);
      assert.equal(framesOf(server, Operation.Register).length, 1);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('redials the advertised endpoint of the original node after the roster grows', async () => {
    const original = await startVsrServer((frame, socket) => singleNodeHandler(original.port)(frame, socket));
    const follower = await startVsrServer((frame, socket) => singleNodeHandler(follower.port)(frame, socket));
    let clustered = false;
    const seed = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
        const nodes = [{ port: original.port, replicaId: 0, role: 0 }];
        if (clustered) nodes.push({ port: follower.port, replicaId: 1, role: 1 });
        socket.write(replyFrame(frame, Operation.NonReplicated, metadataBody(nodes)));
        return;
      }
      singleNodeHandler(seed.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(seed.port), heartbeatInterval: 0,
      reconnect: { enabled: true, interval: 1, maxRetries: 3 } });
    try {
      await client.authenticate(vsrConfig(seed.port).credentials);
      assert.equal(client.connectionInfo().serverAddress, `127.0.0.1:${seed.port}`);
      clustered = true;
      await client['refreshRoster'](Date.now() + 2000, new AbortController().signal);
      assert.equal(client.connectionInfo().serverAddress, `127.0.0.1:${original.port}`);
      for (const socket of seed.sockets) socket.destroy();
      await waitUntil(() => countCommand(original, COMMAND_CODE.BindSession) === 1);
    } finally {
      client.destroy();
      await Promise.all([original.close(), follower.close(), seed.close()]);
    }
  });

  it('keeps a login alive when the session dies mid-poll', async () => {
    let rosterReads = 0;
    const server = await startVsrServer((frame, socket) => {
      const operation = frame.readUInt8(REQUEST_OFFSET.operation);
      if (operation === Operation.Register) {
        socket.write(replyFrame(frame, Operation.Register, registerReplyBody()));
        return;
      }
      rosterReads += 1;
      // The roster stays leaderless and the session dies in the same breath.
      // Polling on without a session would re-enter authentication, which
      // awaits the login being settled, and the login would never return.
      socket.write(Buffer.concat([
        replyFrame(frame,
          Operation.NonReplicated,
          twoNodeMetadataBody(server.port, server.port, 1)
        ),
        evictionFrame(EvictionReason.NoSession)
      ]));
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      const outcome = await Promise.race([
        client.authenticate(vsrConfig(server.port).credentials)
          .then(() => 'authenticated'),
        // Unreferenced so a passing run is not held open by the stall timer.
        new Promise((resolve) => {
          setTimeout(() => resolve('stalled'), 500).unref();
        })
      ]);

      assert.equal(outcome, 'authenticated');
      assert.equal(rosterReads, 1);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('keeps a login on its node when no leader appears in the budget',
    async () => {
      const unavailable = await startVsrServer(() => {});
      const unavailablePort = unavailable.port;
      await unavailable.close();
      // The roster marks its leader-role node unhealthy on a dead port, so a
      // redirect would fail the dial instead of passing unnoticed.
      const server = await startVsrServer((frame, socket) => {
        const operation = frame.readUInt8(REQUEST_OFFSET.operation);
        if (operation === Operation.Register) {
          socket.write(replyFrame(frame, Operation.Register, registerReplyBody()));
          return;
        }
        socket.write(replyFrame(frame,
          Operation.NonReplicated,
          twoNodeMetadataBody(server.port, unavailablePort, 0, 1)
        ));
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await client.authenticate(vsrConfig(server.port).credentials);

        const operations = server.frames.map(
          (frame) => frame.readUInt8(REQUEST_OFFSET.operation)
        );
        assert.deepEqual(operations, [
          Operation.Register,
          Operation.NonReplicated
        ]);
        assert.equal(client.isAuthenticated, true);
      } finally {
        client.destroy();
        await server.close();
      }
    });

  it('rejects instead of hanging while a connection attempt is unresolved', async () => {
    const server = await startVsrServer(() => {});
    const port = server.port;
    await server.close();
    const client = new CommandResponseStream({
      ...vsrConfig(port),
      reconnect: { enabled: true, interval: 300, maxRetries: 1 }
    });
    try {
      await assert.rejects(
        () => client.sendCommand(
          60_006,
          Buffer.alloc(0)
        )
      );
      await assert.rejects(
        () => client.sendCommand(
          60_006,
          Buffer.alloc(0)
        )
      );
    } finally {
      client.destroy();
    }
  });

  it('resets the session before an authenticated VSR login', async () => {
    const server = await startVsrServer(
      (frame, socket) => singleNodeHandler(server.port)(frame, socket)
    );
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.sendCommand(60_007, Buffer.alloc(0));
      let sessionResets = 0;
      onSessionReset(client, () => { sessionResets += 1; });

      await client.sendCommand(
        COMMAND_CODE.LoginUser,
        Buffer.concat([
          Buffer.from([4]),
          Buffer.from('iggy'),
          Buffer.from([4]),
          Buffer.from('iggy')
        ])
      );

      const operations = server.frames.map(
        (frame) => frame.readUInt8(REQUEST_OFFSET.operation)
      );
      assert.equal(
        operations.filter((operation) => operation === Operation.Register)
          .length,
        2
      );
      assert.ok(operations.includes(Operation.Logout));
      assert.equal(sessionResets, 1);
      assert.equal(client.isAuthenticated, true);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('supports raw VSR responses without decoding', async () => {
    const server = await startVsrServer(
      (frame, socket) => singleNodeHandler(server.port)(frame, socket)
    );
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const raw = await client.sendCommand(
        60_008,
        Buffer.alloc(0),
        { handleResponse: false }
      );
      assert.ok(Buffer.isBuffer(raw));
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('remaps a terminal VSR response to the original command', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_009) {
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 3));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await assert.rejects(
        () => client.sendCommand(60_009, Buffer.alloc(0)),
        (error: unknown) =>
          error instanceof ResponseError &&
          error.commandCode === 60_009 &&
          error.errorCode === 3
      );
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('expires a VSR request before writing after its deadline', async () => {
    const server = await startVsrServer(
      (frame, socket) => singleNodeHandler(server.port)(frame, socket)
    );
    const client = new CommandResponseStream(vsrConfig(server.port));
    const realNow = Date.now;
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      let sessionResets = 0;
      onSessionReset(client, () => { sessionResets += 1; });
      let now = 0;
      Date.now = () => {
        now += 30_001;
        return now;
      };
      await assert.rejects(
        () => client.sendCommand(60_013, Buffer.alloc(0)),
        (error: unknown) => error instanceof ResponseError && error.errorCode === TRANSIENT_NOT_ACCEPTED
      );
      assert.equal(
        server.frames.some(
          (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_013
        ),
        false
      );
      assert.equal(client.isAuthenticated, true);
      assert.equal(sessionResets, 0);
    } finally {
      Date.now = realNow;
      client.destroy();
      await server.close();
    }
  });

  it('re-issues every request refused by a demoted node, not just the first',
    async () => {
      // One demotion, several refused requests: each of them re-checking on
      // its own would move the client once per request, and the first
      // redirect's drop would fail the others' roster reads - reporting a
      // refusal they never had to.
      const leader = await startVsrServer((frame, socket) => {
        singleNodeHandler(leader.port)(frame, socket);
      });
      // Leader at login, so the settlement leaves the client here, then
      // demoted: the refusals below are what tells the client to look again.
      let demotedYet = false;
      const demoted = await startVsrServer((frame, socket) => {
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (code === COMMAND_CODE.GetClusterMetadata) {
          socket.write(replyFrame(frame,
            Operation.NonReplicated,
            demotedYet
              ? twoNodeMetadataBody(demoted.port, leader.port)
              : twoNodeMetadataBody(leader.port, demoted.port)
          ));
          return;
        }
        if (code === 60_032) {
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 58));
          return;
        }
        singleNodeHandler(demoted.port)(frame, socket);
      });

      const client = new CommandResponseStream(vsrConfig(demoted.port));
      try {
        await client.authenticate(vsrConfig(demoted.port).credentials);
        demotedYet = true;
        const rosterReadsBefore = demoted.frames.filter(
          (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) ===
            COMMAND_CODE.GetClusterMetadata
        ).length;

        // Two commands, both refused by the demoted node: one re-check between
        // them, and both answered on the node it moved to.
        const answers = await Promise.all([
          client.sendCommand(60_032, Buffer.alloc(0)),
          client.sendCommand(60_032, Buffer.alloc(0))
        ]);

        assert.deepEqual(answers.map((answer) => answer.status), [0, 0]);
        const rosterReads = demoted.frames.filter(
          (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) ===
            COMMAND_CODE.GetClusterMetadata
        ).length - rosterReadsBefore;
        assert.equal(rosterReads, 1,
          'each refusal re-read the roster on its own'
        );
        const reissued = leader.frames.filter(
          (frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_032
        ).length;
        assert.equal(reissued, 2,
          'a refused command was not re-issued on the node the move landed on'
        );
        assert.equal(framesOf(leader, Operation.Register).length, 0);
        assert.equal(framesOf(demoted, Operation.Register).length, 1);
      } finally {
        client.destroy();
        await leader.close();
        await demoted.close();
      }
    }
  );

  it('paces the re-issues while the roster still names this node',
    async () => {
      // Re-issuing is right, spinning is not: the in-connection replay window
      // belongs to the request's budget and is spent after the first pass, so
      // without a wait the client would hammer the node for the whole budget.
      let refusals = 0;
      const server = await startVsrServer((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_035) {
          refusals += 1;
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 58));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await client.authenticate(vsrConfig(server.port).credentials);

        const pending = client.sendCommand(60_035, Buffer.alloc(0));
        pending.catch(() => undefined);
        await new Promise((resolve) => {
          setTimeout(resolve, 5_000).unref();
        });

        // The first 2s window replays on the connection at its own interval;
        // every window after it costs one refusal per pace.
        assert.ok(refusals < 200,
          `the re-issues were not paced: ${refusals} refusals in 5s`
        );
      } finally {
        client.destroy();
        await server.close();
      }
    }
  );

  it('keeps re-issuing a not-admitted request while the roster still names this node',
    async () => {
      const server = await startVsrServer((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === 60_031) {
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 58));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await client.authenticate(vsrConfig(server.port).credentials);

        // A refusal the roster cannot explain is a wait, not a verdict: an
        // election may still be in flight, so the request keeps going for its
        // whole budget instead of failing after the first re-check window.
        const pending = client.sendCommand(60_031, Buffer.alloc(0));
        const outcome = await Promise.race([
          pending.then(() => 'answered', () => 'gave up'),
          new Promise((resolve) => {
            setTimeout(() => resolve('still trying'), 4_000).unref();
          })
        ]);

        assert.equal(outcome, 'still trying');
      } finally {
        client.destroy();
        await server.close();
      }
    }
  );

  for (const refusal of [58, 89, 41, 40, 30, 87, 3007]) {
  it(`keeps an uncertain write uncertain after a later refusal ${refusal}`, async () => {
    const EXPIRED_REQUEST_TIME = 30_001;
    let now = 0;
    let attempts = 0;
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt8(REQUEST_OFFSET.operation) === Operation.SendMessages) {
        attempts += 1;
        now = attempts === 1 ? 1 : EXPIRED_REQUEST_TIME;
        socket.write(replyFrame(frame,
          Operation.SendMessages, Buffer.alloc(0), attempts === 1 ? 57 : refusal
        ));
        return;
      }
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(0n, 0n, 0)));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    const realNow = Date.now;
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      let sessionResets = 0;
      onSessionReset(client, () => { sessionResets += 1; });
      Date.now = () => now;
      await assert.rejects(
        () => client.sendCommand(COMMAND_CODE.SendMessages, explicitSend),
        (error: unknown) =>
          error instanceof OperationUncertainError && error.operationId !== undefined
      );
      const writes = server.frames.filter(
        (frame) => frame.readUInt8(REQUEST_OFFSET.operation) === Operation.SendMessages
      );
      assert.equal(writes.length, 2);
      assert.deepEqual(writes[1], writes[0]);
      assert.equal(sessionResets, 0);
    } finally {
      Date.now = realNow;
      client.destroy();
      await server.close();
    }
  });
  }

  it('reuses a send context and refreshes it once after a history refusal', async () => {
    const state = { live: 1n, refuseAll: false, contextStatus: 0 };
    const server = await contextServer(state);
    const client = new CommandResponseStream(vsrConfig(server.port));
    const incarnations = () => server.frames
      .filter((frame) => frame.readUInt8(REQUEST_OFFSET.operation) === Operation.SendMessages)
      .map((frame) => frame.readBigUInt64LE(REQUEST_OFFSET.partitionIncarnation));
    try {
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 1);
      state.live = 2n;
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 2);
      assert.deepEqual(incarnations(), [1n, 1n, 1n, 2n]);
      state.refuseAll = true;
      await assert.rejects(() => client.sendCommand(COMMAND_CODE.SendMessages, explicitSend),
        (error: unknown) => error instanceof ResponseError &&
          error.commandCode === COMMAND_CODE.SendMessages && error.errorCode === HISTORY_UNAVAILABLE);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 3);
      assert.equal(incarnations().length, 6);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('recomputes the partition for MessageKey sends after a topic is recreated and refuses with 87', async () => {
    let partitionsCount = 4;
    let liveIncarnation = 1n;
    const acceptedPartitions: number[] = [];
    const server = await startVsrServer((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      const operation = frame[REQUEST_OFFSET.operation];
      if (code === COMMAND_CODE.GetPartitionRoute) {
        const route = routingBody(liveIncarnation, liveIncarnation, 0);
        route.writeUInt32LE(partitionsCount, 20);
        socket.write(replyFrame(frame, Operation.NonReplicated, route));
        return;
      }
      if (operation === Operation.SendMessages) {
        if (stampedContext(frame).incarnation !== liveIncarnation) {
          socket.write(replyFrame(frame, operation, Buffer.alloc(0), HISTORY_UNAVAILABLE));
          return;
        }
        acceptedPartitions.push(frame.readUInt32LE(HEADER_SIZE + 18));
        socket.write(replyFrame(frame, operation, Buffer.alloc(0)));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      const send = sendMessages(async () => client);
      // XXH32("abc", 0) = 0x32D153FF: % 4 = 3, % 8 = 7.
      await send({ streamId: 1, topicId: 2, partition: Partitioning.MessageKey('abc'), messages: [{ payload: 'a' }] });
      partitionsCount = 8;
      liveIncarnation = 2n;
      await send({ streamId: 1, topicId: 2, partition: Partitioning.MessageKey('abc'), messages: [{ payload: 'b' }] });
      assert.deepEqual(acceptedPartitions, [3, 7]);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('resets topic discovery on CreateTopic and non-User UpdateResource, but not User UpdateResource', async () => {
    const server = await startVsrServer((frame, socket) => {
      const operation = frame[REQUEST_OFFSET.operation];
      if (operation === Operation.CreateTopic || operation === Operation.UpdateResource) {
        const op = operation === Operation.UpdateResource && frame[HEADER_SIZE] === OptionsScope.User
          ? Operation.UpdateUserResolved : operation === Operation.UpdateResource
            ? Operation.UpdateTopicResolved : operation;
        socket.write(replyFrame(frame, op, metadataResult(0)));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    let resets = 0;
    client.on('topicDiscoveryReset', () => { resets += 1; });
    try {
      await client.sendCommand(COMMAND_CODE.CreateTopic, Buffer.from([1, 0, 0, 0]));
      assert.equal(resets, 1);
      await client.sendCommand(COMMAND_CODE.UpdateResource, Buffer.from([OptionsScope.Topic, 1]));
      assert.equal(resets, 2);
      await client.sendCommand(COMMAND_CODE.UpdateResource, Buffer.from([OptionsScope.Stream, 1]));
      assert.equal(resets, 3);
      await client.sendCommand(COMMAND_CODE.UpdateResource, Buffer.from([OptionsScope.User, 1]));
      assert.equal(resets, 3);
      await client.sendCommand(COMMAND_CODE.UpdateResource, Buffer.alloc(0));
      assert.equal(resets, 3);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('sends under the route context and refreshes it once after a history refusal under a context that is all ' +
    'zero, as without a context', async () => {
    const state = { live: 1n, refuseAll: false, contextStatus: 0 };
    const server = await contextServer(state);
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { context: EMPTY_PARTITION_CONTEXT });
      state.live = 2n;
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { context: EMPTY_PARTITION_CONTEXT });
      const sent = framesOf(server, Operation.SendMessages).map(stampedContext);
      assert.deepEqual([sent, countCommand(server, COMMAND_CODE.GetPartitionRoute)],
        [[1n, 1n, 2n].map((incarnation) => ({ ...EMPTY_PARTITION_CONTEXT, incarnation })), 2]);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('reports a refused context query as an error of the send', async () => {
    const server = await contextServer({ live: 1n, refuseAll: false, contextStatus: 2010 });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await assert.rejects(() => client.sendCommand(COMMAND_CODE.SendMessages, explicitSend),
        (error: unknown) => error instanceof ResponseError &&
          error.commandCode === COMMAND_CODE.SendMessages && error.errorCode === 2010);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('keeps an eviction during the send context query typed', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
        socket.write(evictionFrame(EvictionReason.InvalidCredentials));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await assert.rejects(() => client.sendCommand(COMMAND_CODE.SendMessages, explicitSend),
        (error: unknown) => error instanceof VsrEvictionError && error.errorCode === INVALID_CREDENTIALS);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('surfaces a history refusal the remaining budget cannot refresh', async () => {
    const realNow = Date.now;
    const deadline = realNow() + 30_000;
    let offset = 0;
    const server = await contextServer({
      live: 1n, refuseAll: true, contextStatus: 0,
      // Expire the original deadline as the history refusal arrives.
      onSend: () => { offset = deadline - realNow() + 1; }
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      Date.now = () => realNow() + offset;
      await assert.rejects(
        () => client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline }),
        (error: unknown) => error instanceof ResponseError &&
          error.commandCode === COMMAND_CODE.SendMessages && error.errorCode === HISTORY_UNAVAILABLE);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 1);
    } finally {
      Date.now = realNow;
      client.destroy();
      await server.close();
    }
  });

  for (const partition of [Partitioning.Balanced, Partitioning.MessageKey('key')]) {
    it(`refuses a raw send with partitioning kind ${partition.kind} before writing it`, async () => {
      const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await assert.rejects(() => client.sendCommand(COMMAND_CODE.SendMessages, sendTo(partition)),
          (error: unknown) => error instanceof ResponseError &&
            error.commandCode === COMMAND_CODE.SendMessages && error.errorCode === 5 &&
            error.message.includes('explicit partition id') && error.message.includes('typed send API'));
        assert.equal(framesOf(server, Operation.SendMessages).length, 0);
        assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 0);
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  for (const [name, code, payload, operation] of [
    ['an explicit-partition send', COMMAND_CODE.SendMessages, explicitSend, Operation.SendMessages],
    ['an offset store', COMMAND_CODE.StoreOffset, storeOffsetPayload, Operation.StoreConsumerOffset],
    ['an offset delete', COMMAND_CODE.DeleteConsumerOffset, deleteOffsetPayload, Operation.DeleteConsumerOffset],
    ['a standalone poll', COMMAND_CODE.PollMessages, groupPollPayload(false), Operation.NonReplicated]
  ] as const) {
    it(`stamps the caller's context on ${name} while looking up its primary`, async () => {
      const server = await startVsrServer((frame, socket) => offsetCommittingHandler(server.port)(frame, socket));
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await client.sendCommand(code, payload, { context: CALLER_CONTEXT });
        const requests = framesOf(server, operation).filter((frame) =>
          operation !== Operation.NonReplicated || frame.readUInt32LE(REQUEST_OFFSET.reserved) === code);
        assert.equal(requests.length, 1);
        assert.deepEqual(stampedContext(requests[0]), CALLER_CONTEXT);
        assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 1);
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  for (const [name, code, group, single, operation] of [
    ['an offset store', COMMAND_CODE.StoreOffset, groupStoreOffsetPayload, storeOffsetPayload,
      Operation.StoreConsumerOffset],
    ['an offset delete', COMMAND_CODE.DeleteConsumerOffset, groupDeleteOffsetPayload, deleteOffsetPayload,
      Operation.DeleteConsumerOffset]
  ] as const) {
    it(`names at least the metadata watermark only on a group ${name} under owner 0`, async () => {
      const watermark = 50n;
      const routeIncarnation = 5n;
      const server = await startVsrServer((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
          socket.write(replyFrame(frame, Operation.NonReplicated,
            routingBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n, routeIncarnation, 0)));
          return;
        }
        if (frame[REQUEST_OFFSET.operation] !== Operation.UpdateResource) {
          offsetCommittingHandler(server.port)(frame, socket);
          return;
        }
        const response = replyFrame(frame, Operation.UpdateUserResolved, metadataResult(0));
        response.writeBigUInt64LE(watermark, REPLY_OFFSET.commit);
        response.writeBigUInt64LE(watermark, REPLY_OFFSET.op);
        response[REPLY_OFFSET.reserved] = 1;
        socket.write(response);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      const ownerless = { ...CALLER_CONTEXT, ownerGeneration: 0n };
      try {
        await client.sendCommand(COMMAND_CODE.UpdateResource, Buffer.alloc(0));
        await client.sendCommand(code, group, { context: ownerless });
        await client.sendCommand(code, group, { context: CALLER_CONTEXT });
        // A standalone write always names owner 0 and binds without the op, so no replica waits for that op.
        await client.sendCommand(code, single, { context: ownerless });
        // The history of the route fills in history 0 and leaves owner 0 and the raised op as they are.
        await client.sendCommand(code, group, { context: { ...ownerless, incarnation: 0n } });
        assert.deepEqual(framesOf(server, operation).map(stampedContext),
          [{ ...ownerless, metadataOp: watermark }, CALLER_CONTEXT, ownerless,
            { ...ownerless, incarnation: routeIncarnation, metadataOp: watermark }]);
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  for (const [name, code, payload, operation] of GROUP_HISTORY_CALLS) {
    it(`names the history of its first route on each attempt of ${name} under a caller context of history 0`,
      async () => {
        const historyless = { incarnation: 0n, ownerGeneration: 9n, metadataOp: 100n };
        let routes = 0n;
        let refuse: (() => void) | undefined;
        let firstSent!: () => void;
        const sent = new Promise<void>((resolve) => { firstSent = resolve; });
        const isCall = (frame: Buffer) => frame[REQUEST_OFFSET.operation] === operation &&
          (operation !== Operation.NonReplicated || frame.readUInt32LE(REQUEST_OFFSET.reserved) === code);
        const server = await startVsrServer((frame, socket) => {
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
            routes += 1n;
            socket.write(replyFrame(frame, Operation.NonReplicated,
              routingBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n, routes, 0)));
            return;
          }
          if (isCall(frame) && !refuse) {
            refuse = () => socket.write(replyFrame(frame, operation, Buffer.alloc(0), LIFECYCLE_BUSY));
            firstSent();
            return;
          }
          offsetCommittingHandler(server.port)(frame, socket);
        });
        const client = new CommandResponseStream(vsrConfig(server.port));
        try {
          const call = client.sendCommand(code, payload, { context: historyless });
          await sent;
          // A lookup of history 2 replaces the route. Then the refusal spends the request id, so a new frame goes out.
          await client.sendCommand(COMMAND_CODE.GetPartitionRoute, serializePartitionRoute(1, 2, 3));
          refuse!();
          await call;
          assert.deepEqual([server.frames.filter(isCall).map(stampedContext), routes],
            [Array(2).fill({ ...historyless, incarnation: 1n }), 2n]);
        } finally {
          client.destroy();
          await server.close();
        }
      });
  }

  for (const [name, code, payload, operation] of [
    // A partition reader polls the skip of a reply that ends before its context under a context that is all zero.
    ['a poll from a skip', COMMAND_CODE.PollMessages, offsetPollPayload, Operation.NonReplicated],
    ['an offset store', COMMAND_CODE.StoreOffset, storeOffsetPayload, Operation.StoreConsumerOffset],
    ['an offset delete', COMMAND_CODE.DeleteConsumerOffset, deleteOffsetPayload, Operation.DeleteConsumerOffset],
    ['an offset lookup', COMMAND_CODE.GetOffset, groupGetOffsetPayload, Operation.NonReplicated]
  ] as const) {
    it(`names the route context on ${name} under a context that is all zero, as without a context`, async () => {
      const server = await startVsrServer((frame, socket) => offsetCommittingHandler(server.port)(frame, socket));
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await client.sendCommand(code, payload, { context: EMPTY_PARTITION_CONTEXT });
        await client.sendCommand(code, payload);
        const [zero, none] = callsOf(server, code, operation).map(stampedContext);
        assert.deepEqual(zero, { ...none, incarnation: LIVE_INCARNATION });
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  for (const [name, code, payload, operation] of GROUP_HISTORY_CALLS) {
    it(`looks up the route of ${name} again while it names history 0, as after a transient refusal`, async () => {
      const historyless = { incarnation: 0n, ownerGeneration: 9n, metadataOp: 100n };
      const historylessRoutes = 2;
      let lookups = 0;
      const server = await startVsrServer((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
          lookups += 1;
          socket.write(replyFrame(frame, Operation.NonReplicated,
            routingBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n,
              lookups > historylessRoutes ? LIVE_INCARNATION : 0n, 0)));
          return;
        }
        offsetCommittingHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await client.sendCommand(code, payload, { context: historyless });
        assert.deepEqual([callsOf(server, code, operation).map(stampedContext), lookups],
          [[{ ...historyless, incarnation: LIVE_INCARNATION }], historylessRoutes + 1]);
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  it('fails a poll with 58 at its deadline while its route names history 0, and sends nothing', async () => {
    /** Room for a few lookups and the pauses between them. */
    const budgetMs = 500;
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated,
          routingBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n, 0n, 0)));
        return;
      }
      offsetCommittingHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      await assert.rejects(
        () => client.sendCommand(COMMAND_CODE.PollMessages, offsetPollPayload, { deadline: Date.now() + budgetMs }),
        (error: unknown) => error instanceof ResponseError &&
          error.commandCode === COMMAND_CODE.PollMessages && error.errorCode === TRANSIENT_NOT_ACCEPTED);
      assert.deepEqual([callsOf(server, COMMAND_CODE.PollMessages, Operation.NonReplicated).length,
        countCommand(server, COMMAND_CODE.GetPartitionRoute) > 1], [0, true]);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it("stamps the caller's context on a primary poll", async () => {
    const cluster = await startPollCluster();
    try {
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(), { context: CALLER_CONTEXT });
      const polls = cluster.primary.frames.filter((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.PollMessages);
      assert.equal(polls.length, 1);
      assert.deepEqual(stampedContext(polls[0]), CALLER_CONTEXT);
    } finally {
      await cluster.close();
    }
  });

  it('keeps a caller context on a send refused as history unavailable', async () => {
    const server = await contextServer({ live: 1n, refuseAll: true, contextStatus: 0 });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await assert.rejects(
        () => client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { context: CALLER_CONTEXT }),
        (error: unknown) => error instanceof ResponseError && error.errorCode === HISTORY_UNAVAILABLE);
      assert.deepEqual(framesOf(server, Operation.SendMessages).map(stampedContext), [CALLER_CONTEXT]);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 1);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('retries primary lifecycle refusals with new ids and the current route context while the coordinator proceeds', async () => {
    const order: string[] = [];
    let refusals = 2;
    let routes = 0;
    let refuseFirst: (() => void) | undefined;
    let firstSent!: () => void;
    const sent = new Promise<void>((resolve) => { firstSent = resolve; });
    let firstRefusal!: () => void;
    const refused = new Promise<void>((resolve) => { firstRefusal = resolve; });
    const otherCommand = 60_041;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt8(REQUEST_OFFSET.operation) !== Operation.SendMessages)
        return false;
      order.push('send');
      const reply = () => {
        socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), refusals-- > 0 ? LIFECYCLE_BUSY : 0));
        firstRefusal();
      };
      if (refuseFirst) reply();
      else {
        refuseFirst = reply;
        firstSent();
      }
      return true;
    }, (frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetPartitionRoute) {
        routes += 1;
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(BigInt(routes), BigInt(routes))));
        return true;
      }
      if (code === otherCommand)
        order.push('other');
      return false;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      const started = Date.now();
      const send = cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      await sent;
      // Another lookup replaces the cached route before the first refusal.
      await cluster.client.sendCommand(COMMAND_CODE.GetPartitionRoute, serializePartitionRoute(1, 2, 3));
      refuseFirst!();
      await refused;
      await cluster.client.sendCommand(otherCommand, Buffer.alloc(0));
      await send;
      const sends = framesOf(cluster.primary, Operation.SendMessages);
      assert.equal(sends.length, 3);
      assert.equal(new Set(sends.map((frame) => frame.readBigUInt64LE(REQUEST_OFFSET.request))).size, 3);
      const replaced = { incarnation: 2n, ownerGeneration: 0n, metadataOp: 2n };
      assert.deepEqual(sends.map(stampedContext), [{ incarnation: 1n, ownerGeneration: 0n, metadataOp: 1n },
        replaced, replaced], 'a new request takes the context of the route at that time');
      assert.deepEqual(order, ['send', 'other', 'send', 'send']);
      assert.ok(Date.now() - started >= 145, 'the pauses grow from 50 ms to 100 ms');
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetClusterMetadata), 0);
    } finally {
      await cluster.close();
    }
  });

  for (const code of [COMMAND_CODE.GetPartitionRoute, COMMAND_CODE.BindSession]) {
    it(`does not retry a lifecycle refusal from routing command ${code}`, async () => {
      const override = (frame: Buffer, socket: Socket): boolean => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== code)
          return false;
        socket.write(replyFrame(frame, frame.readUInt8(REQUEST_OFFSET.operation), Buffer.alloc(0), 88));
        return true;
      };
      const cluster = await startPollCluster(override, override);
      try {
        await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
        await assert.rejects(
          () => cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
            { deadline: Date.now() + 200 }),
          (error: unknown) => error instanceof ResponseError &&
            error.commandCode === COMMAND_CODE.SendMessages && error.errorCode === 88);
        assert.equal(countCommand(code === COMMAND_CODE.GetPartitionRoute
          ? cluster.coordinator : cluster.primary, code), 1);
        assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 0);
      } finally {
        await cluster.close();
      }
    });
  }

  it('returns a primary lifecycle refusal within the original request deadline', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt8(REQUEST_OFFSET.operation) !== Operation.SendMessages)
        return false;
      socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), 88));
      return true;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      const deadline = Date.now() + 400;
      await assert.rejects(
        () => cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline }),
        (error: unknown) => error instanceof ResponseError &&
          error.commandCode === COMMAND_CODE.SendMessages && error.errorCode === 88);
      assert.ok(Date.now() <= deadline + 100, 'the original deadline bounds the call');
      assert.ok(framesOf(cluster.primary, Operation.SendMessages).length >= 2);
    } finally {
      await cluster.close();
    }
  });

  it('sends a batch once that the server refuses as a write to a shadow stream', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt8(REQUEST_OFFSET.operation) !== Operation.SendMessages)
        return false;
      socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), SHADOW_STREAM_READ_ONLY));
      return true;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await assert.rejects(
        () => cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
          { deadline: Date.now() + WAIT_LIMIT_MS }),
        (error: unknown) => error instanceof ResponseError && error.fromServer &&
          error.commandCode === COMMAND_CODE.SendMessages && error.errorCode === SHADOW_STREAM_READ_ONLY);
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 1, 'the batch went out again');
    } finally {
      await cluster.close();
    }
  });

  it('keeps a lifecycle restart ahead of later mutations in its lane', async () => {
    let refuse!: () => void;
    let received!: () => void;
    const firstReceived = new Promise<void>((resolve) => { received = resolve; });
    const names: string[] = [];
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
        names.push(frame.subarray(HEADER_SIZE).toString());
        if (names.length === 1) {
          refuse = () => socket.write(replyFrame(frame, Operation.CreateStream, metadataResult(88)));
          received();
        } else socket.write(replyFrame(frame, Operation.CreateStream, metadataResult(0)));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const body = Buffer.from('first');
      const first = client.sendCommand(COMMAND_CODE.CreateStream, body);
      await firstReceived;
      body.write('other');
      const second = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.from('second'));
      await new Promise<void>((resolve) => setImmediate(resolve));
      refuse();
      await Promise.all([first, second]);
      assert.deepEqual(names, ['first', 'first', 'second']);
      const ids = framesOf(server, Operation.CreateStream).map((frame) => frame.readBigUInt64LE(REQUEST_OFFSET.request));
      assert.equal(new Set(ids).size, 3, 'each admitted mutation has a fresh identity');
    } finally { client.destroy(); await server.close(); }
  });

  it('retries a lifecycle refusal as new requests while other commands proceed', async () => {
    let refusals = 2;
    let firstRefusal!: () => void;
    const refused = new Promise<void>((resolve) => { firstRefusal = resolve; });
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt8(REQUEST_OFFSET.operation) === Operation.CreateStream) {
        socket.write(replyFrame(frame, Operation.CreateStream, metadataResult(refusals-- > 0 ? 88 : 0)));
        firstRefusal();
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const started = Date.now();
      const create = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      await refused;
      const other = client.sendCommand(60_040, Buffer.alloc(0));
      await Promise.all([create, other]);
      const elapsed = Date.now() - started;
      const creates = framesOf(server, Operation.CreateStream);
      assert.equal(creates.length, 3);
      assert.equal(new Set(creates.map((frame) =>
        frame.readBigUInt64LE(REQUEST_OFFSET.request))).size, 3, 'each retry is a new request');
      assert.ok(elapsed >= 145, `the pauses grow from 50 ms, took ${elapsed} ms`);
      const order = server.frames.map((frame) => frame.readUInt8(REQUEST_OFFSET.operation) === Operation.CreateStream
        ? 'create' : frame.readUInt32LE(REQUEST_OFFSET.reserved)).filter((entry) => entry === 'create' || entry === 60_040);
      assert.deepEqual(order, ['create', 60_040, 'create', 'create'], 'the pause must not hold the queue');
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('returns the lifecycle refusal once the request deadline leaves no room for a retry', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt8(REQUEST_OFFSET.operation) === Operation.CreateStream) {
        socket.write(replyFrame(frame, Operation.CreateStream, metadataResult(88)));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const deadline = Date.now() + 400;
      await assert.rejects(
        () => client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0), { deadline }),
        (error: unknown) => error instanceof ResponseError &&
          error.commandCode === COMMAND_CODE.CreateStream && error.errorCode === 88);
      assert.ok(Date.now() <= deadline + 100, 'the original deadline bounds the call');
      assert.ok(framesOf(server, Operation.CreateStream).length >= 2);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('invalidates a refused partition without evicting another partition', async () => {
    const state = { live: 1n, refuseAll: false, contextStatus: 0 };
    const server = await contextServer(state);
    const client = new CommandResponseStream(vsrConfig(server.port));
    const otherPartition = sendTo(Partitioning.PartitionId(4));
    try {
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      await client.sendCommand(COMMAND_CODE.SendMessages, otherPartition);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 2);
      state.live = 2n;
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 3);
      await client.sendCommand(COMMAND_CODE.SendMessages, otherPartition);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 4,
        'each stale partition refreshes when its own history is refused');
      assert.deepEqual(framesOf(server, Operation.SendMessages).map((frame) =>
        stampedContext(frame).incarnation), [1n, 1n, 1n, 2n, 1n, 2n]);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  for (const code of [COMMAND_CODE.DeleteStream, COMMAND_CODE.DeleteTopic,
    COMMAND_CODE.CreatePartitions, COMMAND_CODE.DeletePartitions]) {
    it(`drops every cached send context after the client's own command ${code}`, async () => {
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === operationForCode(code)) {
          socket.write(replyFrame(frame, frame[REQUEST_OFFSET.operation], metadataResult(0)));
          return;
        }
        offsetCommittingHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      let resets = 0;
      client.on('topicDiscoveryReset', () => { resets += 1; });
      try {
        await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
        await client.sendCommand(code, Buffer.alloc(0), { handleResponse: false });
        await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
        assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 2);
        assert.equal(resets, 1, 'typed sends read the partition count again');
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  for (const [name, code, operation, payload] of [
    ['store', COMMAND_CODE.StoreOffset, Operation.StoreConsumerOffset, storeOffsetPayload],
    ['delete', COMMAND_CODE.DeleteConsumerOffset, Operation.DeleteConsumerOffset, deleteOffsetPayload]
  ] as const) {
    it(`writes an offset ${name} on the partition primary and keeps the main connection`, async () => {
      const cluster = await startPollCluster(
        (frame, socket) => {
          if (frame.readUInt8(REQUEST_OFFSET.operation) !== operation)
            return false;
          socket.write(replyFrame(frame, operation, metadataResult(0)));
          return true;
        },
        (frame, socket) => {
          if (frame.readUInt8(REQUEST_OFFSET.operation) !== operation)
            return false;
          socket.write(replyFrame(frame, operation, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED));
          return true;
        });
      try {
        await cluster.client.sendCommand(code, payload, { deadline: Date.now() + 2_000 });
        assert.equal(framesOf(cluster.coordinator, operation).length, 0);
        assert.equal(framesOf(cluster.primary, operation).length, 1);
        const rosterReads = countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata);
        await cluster.client.sendCommand(COMMAND_CODE.GetClusterMetadata, Buffer.alloc(0));
        assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata), rosterReads + 1,
          'the main connection stays on its node');
        assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1, 'the session stays');
        assert.equal(framesOf(cluster.primary, Operation.Register).length, 0);
      } finally {
        await cluster.close();
      }
    });
  }

  it('takes the request ids of primary offset writes from the session counter', async () => {
    // The partition deduplicates by client id and request id, so an id the
    // session already used would answer a write with the cached reply of
    // another. Reading routes also consumes ids from the same counter.
    let stores = 0;
    const cluster = await startPollCluster(
      (frame, socket) => {
        if (frame.readUInt8(REQUEST_OFFSET.operation) !== Operation.StoreConsumerOffset)
          return false;
        stores += 1;
        socket.write(replyFrame(frame, Operation.StoreConsumerOffset, metadataResult(0),
          stores === 1 ? HISTORY_UNAVAILABLE : 0));
        return true;
      },
      (frame, socket) => {
        if (frame.readUInt8(REQUEST_OFFSET.operation) !== Operation.CreateStream)
          return false;
        socket.write(replyFrame(frame, Operation.CreateStream, metadataResult(0)));
        return true;
      });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload),
        (error: unknown) => error instanceof ResponseError && error.errorCode === HISTORY_UNAVAILABLE);
      await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.BindSession), 1,
        'a history refusal retains the authenticated connection');
      const requests = [
        ...framesOf(cluster.coordinator, Operation.CreateStream),
        ...framesOf(cluster.primary, Operation.StoreConsumerOffset)
      ].map((frame) => frame.readBigUInt64LE(REQUEST_OFFSET.request));
      assert.equal(new Set(requests).size, requests.length);
      assert.ok(requests[0] < requests[1] && requests[1] < requests[2]);
    } finally {
      await cluster.close();
    }
  });

  for (const callerContext of [undefined, CALLER_CONTEXT]) {
    it(`keeps one ${callerContext ? 'caller' : 'route'} context across primary retries of an offset store`, async () => {
      let routes = 0;
      let writes = 0;
      const cluster = await startPollCluster(
        (frame, socket) => {
          if (frame.readUInt8(REQUEST_OFFSET.operation) !== Operation.StoreConsumerOffset)
            return false;
          writes += 1;
          socket.write(writes === 1
            ? replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED)
            : replyFrame(frame, Operation.StoreConsumerOffset, metadataResult(0)));
          return true;
        },
        (frame, socket) => {
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute)
            return false;
          routes += 1;
          socket.write(replyFrame(frame, Operation.NonReplicated,
            routingBody(1n, BigInt(routes))));
          return true;
        });
      let resets = 0;
      onSessionReset(cluster.client, () => { resets += 1; });
      try {
        await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload,
          { context: callerContext });
        assert.equal(routes, 2, 'a refused write routes again');
        assert.equal(resets, 0, 'a primary refusal leaves the main connection alone');
        assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1);
        assert.deepEqual(framesOf(cluster.primary, Operation.StoreConsumerOffset).map(stampedContext),
          Array(2).fill(callerContext ?? { incarnation: 1n, ownerGeneration: 0n, metadataOp: 1n }));
      } finally {
        await cluster.close();
      }
    });
  }

  it('refreshes standalone routes after metadata commits', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt8(REQUEST_OFFSET.operation) === Operation.CreateStream) {
        const reply = replyFrame(frame, Operation.CreateStream, metadataResult(0));
        reply.writeBigUInt64LE(5n, REPLY_OFFSET.commit);
        reply.writeBigUInt64LE(5n, REPLY_OFFSET.op);
        reply[REPLY_OFFSET.reserved] = 1;
        socket.write(reply);
        return;
      }
      offsetCommittingHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      for (let call = 0; call < 2; call += 1) {
        await client.sendCommand(POLL_MESSAGES.code, groupPollPayload(false));
        await client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
        await client.sendCommand(COMMAND_CODE.DeleteConsumerOffset, deleteOffsetPayload);
      }
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 2);
      await client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      await client.sendCommand(POLL_MESSAGES.code, groupPollPayload(false));
      await client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 4);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('surfaces a refusal under a stale route once and routes the next call again', async () => {
    let live = 1n;
    const server = await startVsrServer((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(1n, live, 0)));
        return;
      }
      if (code === COMMAND_CODE.PollMessages) {
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0),
          stampedContext(frame).incarnation === live ? 0 : HISTORY_UNAVAILABLE));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.sendCommand(POLL_MESSAGES.code, groupPollPayload(false));
      live = 2n;
      await assert.rejects(() => client.sendCommand(POLL_MESSAGES.code, groupPollPayload(false)),
        (error: unknown) => error instanceof ResponseError && error.errorCode === HISTORY_UNAVAILABLE);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 1, 'no silent retry');
      await client.sendCommand(POLL_MESSAGES.code, groupPollPayload(false));
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 2);
      assert.deepEqual(server.frames
        .filter((frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.PollMessages)
        .map((frame) => stampedContext(frame).incarnation), [1n, 1n, 2n]);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  // A refused read returns no messages, so a committing poll stored nothing either.
  for (const autocommit of [false, true]) {
    it(`sends a poll once that the server fails with a tiered read failure (autocommit ${autocommit})`, async () => {
      const server = await startVsrServer((frame, socket) => {
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (code === COMMAND_CODE.GetPartitionRoute) {
          socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(1n, 1n, 0)));
          return;
        }
        if (code === COMMAND_CODE.PollMessages) {
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TIERED_READ_FAILED));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await assert.rejects(() => client.sendCommand(POLL_MESSAGES.code, groupPollPayload(autocommit)),
          (error: unknown) => error instanceof ResponseError && error.fromServer &&
            error.commandCode === COMMAND_CODE.PollMessages && error.errorCode === TIERED_READ_FAILED);
        assert.equal(countCommand(server, COMMAND_CODE.PollMessages), 1, 'the poll went out again');
        assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), 1, 'the refusal invalidated the route');
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }

  it('rediscovers an evicted route when the partition cache is full', async () => {
    const server = await contextServer({ live: 1n, refuseAll: false, contextStatus: 0 });
    const client = new CommandResponseStream(vsrConfig(server.port));
    const partitions = Array.from({ length: 4097 }, (_, partitionId) => sendTo(Partitioning.PartitionId(partitionId)));
    try {
      await Promise.all(partitions.map((payload) => client.sendCommand(COMMAND_CODE.SendMessages, payload)));
      const before = countCommand(server, COMMAND_CODE.GetPartitionRoute);
      await client.sendCommand(COMMAND_CODE.SendMessages, partitions[4096]);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), before, 'capacity eviction preserves the newest route');
      await client.sendCommand(COMMAND_CODE.SendMessages, partitions[0]);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), partitions.length + 1);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('shares token authentication between concurrent callers', async () => {
    const server = await startVsrServer(
      (frame, socket) => singleNodeHandler(server.port)(frame, socket)
    );
    const client = new CommandResponseStream({
      ...vsrConfig(server.port),
      credentials: { token: 'secret' }
    });
    try {
      await Promise.all([
        client.sendCommand(60_011, Buffer.alloc(0)),
        client.sendCommand(60_012, Buffer.alloc(0))
      ]);
      assert.equal(
        server.frames.filter(
          (frame) =>
            frame.readUInt8(REQUEST_OFFSET.operation) === Operation.Register
        ).length,
        1
      );
      assert.equal(client.isAuthenticated, true);
    } finally {
      client.destroy();
      await server.close();
    }
  });
});

const provedReply = (request: Buffer, code = 0, marker = 1): Buffer => {
  const operation = request[REQUEST_OFFSET.operation];
  const body = operation === Operation.SendMessages ? Buffer.alloc(0) : metadataResult(code);
  const reply = replyFrame(request, operation, body);
  reply[REPLY_OFFSET.reserved] = marker;
  reply.writeBigUInt64LE(1n, REPLY_OFFSET.op);
  reply.writeBigUInt64LE(1n, REPLY_OFFSET.commit);
  return reply;
};

const onceSessionReset = (client: CommandResponseStream): Promise<SessionChange> =>
  new Promise((resolve) => {
    const onSession = (event?: unknown) => {
      const change = event as SessionChange;
      if (change.state === 'active') return;
      client.off('session', onSession);
      resolve(change);
    };
    client.on('session', onSession);
  });

const onSessionReset = (client: CommandResponseStream, listener: (change: SessionChange) => void): void => {
  client.on('session', (event?: unknown) => {
    const change = event as SessionChange;
    if (change.state !== 'active') listener(change);
  });
};

const waitUntil = async (predicate: () => boolean): Promise<void> => {
  const deadline = Date.now() + WAIT_LIMIT_MS;
  while (!predicate()) {
    if (Date.now() >= deadline) assert.fail('condition was not reached');
    await new Promise<void>((resolve) => setTimeout(resolve, 5));
  }
};

/** Like `waitUntil`, but by the real clock, so it also ends while a test mocks `Date` and `setTimeout`. */
const waitUntilUnmocked = async (predicate: () => boolean): Promise<void> => {
  const deadline = performance.now() + WAIT_LIMIT_MS;
  while (!predicate()) {
    if (performance.now() >= deadline) assert.fail('condition was not reached');
    await new Promise<void>((resolve) => setImmediate(resolve));
  }
};

describe('native mutation recovery', () => {
  it('freezes a raw request before awaiting route discovery', async () => {
    const payload = Buffer.from(explicitSend);
    const submitted = Buffer.from(payload);
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute)
        payload.fill(0xff);
      offsetCommittingHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.sendCommand(COMMAND_CODE.SendMessages, payload);
      assert.deepEqual(framesOf(server, Operation.SendMessages)[0].subarray(HEADER_SIZE), submitted);
    } finally { client.destroy(); await server.close(); }
  });

  it('admits a recreated history while retaining an unresolved write to its old history', async () => {
    let incarnation = 1n;
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
        const route = routingBody(0n, 0n, 0);
        route.writeBigUInt64LE(incarnation, 0);
        socket.write(replyFrame(frame, Operation.NonReplicated, route));
      } else if (frame[REQUEST_OFFSET.operation] === Operation.SendMessages) {
        socket.write(incarnation === 1n
          ? replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), 85)
          : provedReply(frame));
      } else if (frame[REQUEST_OFFSET.operation] === Operation.DeleteTopic) {
        incarnation = 2n;
        socket.write(replyFrame(frame, Operation.DeleteTopic, metadataResult(0)));
      } else singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      let retained!: bigint;
      await assert.rejects(client.sendCommand(COMMAND_CODE.SendMessages, explicitSend), (error: unknown) => {
        assert.ok(error instanceof OperationUncertainError);
        retained = error.operationId!;
        return true;
      });
      await assert.rejects(client.sendCommand(COMMAND_CODE.SendMessages, explicitSend), LaneBlockedError);
      await client.sendCommand(COMMAND_CODE.DeleteTopic, Buffer.alloc(0));
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      assert.deepEqual(framesOf(server, Operation.SendMessages).map((frame) => stampedContext(frame).incarnation), [1n, 2n]);
      client.abandonOperation(retained);
    } finally { client.destroy(); await server.close(); }
  });

  for (const resolving of [false, true]) {
    it(`preserves uncertainty when a session resets before ${resolving ? 'a retained replay' : 'a retry'} reaches the wire`, async () => {
      let retain = resolving;
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
          socket.write(replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), retain ? 85 : 57));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
      let release!: () => void;
      const released = new Promise<void>((resolve) => { release = resolve; });
      try {
        await client.authenticate(vsrConfig(server.port).credentials);
        let operationId!: bigint;
        if (resolving) {
          await assert.rejects(client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0)), (error: unknown) => {
            assert.ok(error instanceof OperationUncertainError);
            operationId = error.operationId!;
            return true;
          });
          retain = false;
        }
        const routing = client as unknown as {
          readyLink: (deadline: number, signal: AbortSignal, avoid?: IggyConnection) => Promise<IggyConnection>
        };
        const readyLink = routing.readyLink.bind(client);
        let selections = 0;
        let retryWaiting = false;
        routing.readyLink = async (...args) => {
          const link = await readyLink(...args);
          if (++selections === (resolving ? 1 : 2)) {
            retryWaiting = true;
            await released;
          }
          return link;
        };
        const pending = resolving ? client.resolveOperation(operationId)
          : client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
        const outcome = pending.then(() => undefined, (error: unknown) => error);
        await waitUntil(() => retryWaiting);
        operationId = framesOf(server, Operation.CreateStream)[0].readBigUInt64LE(REQUEST_OFFSET.request);
        await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' }));
        release();
        const error = await outcome;
        assert.ok(error instanceof OperationUncertainError, `expected uncertainty, received ${String(error)}`);
        assert.equal(error.operationId, operationId);
        assert.equal(framesOf(server, Operation.CreateStream).length, 1);
        await assert.rejects(client.resolveOperation(operationId), OperationNotRetainedError);
      } finally { release(); client.destroy(); await server.close(); }
    });
  }

  for (const bootstrapOnly of [false, true]) {
    it(`ends a sent mutation uncertain after an eviction on ${bootstrapOnly ? 'the bootstrap link' : 'a replica link'}`, async () => {
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
          socket.write(evictionFrame(EvictionReason.SessionError));
          return;
        }
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
          socket.write(replyFrame(frame, Operation.NonReplicated,
            metadataBody([{ port: bootstrapOnly ? 0 : server.port, replicaId: 0, role: 0 }])));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
      try {
        await assert.rejects(client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0)), (error: unknown) =>
          error instanceof OperationUncertainError && error.cause instanceof VsrEvictionError);
        assert.equal(framesOf(server, Operation.CreateStream).length, 1);
      } finally { client.destroy(); await server.close(); }
    });
  }

  it('restarts a call that waits in its lane behind an evicted mutation under the next session', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
        socket.write(framesOf(server, Operation.CreateStream).length === 1
          ? evictionFrame(EvictionReason.SessionError) : provedReply(frame));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    const identity = (frame: Buffer): Buffer => frame.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16);
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const sent = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      const waiting = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      await assert.rejects(sent, (error: unknown) =>
        error instanceof OperationUncertainError && error.cause instanceof VsrEvictionError);
      await waiting;
      const registers = framesOf(server, Operation.Register);
      const creates = framesOf(server, Operation.CreateStream);
      assert.equal(registers.length, 2);
      assert.equal(creates.length, 2);
      assert.deepEqual(identity(creates[0]), identity(registers[0]));
      assert.deepEqual(identity(creates[1]), identity(registers[1]));
    } finally { client.destroy(); await server.close(); }
  });

  it('ends a call that waits for a lost session with 58 at its deadline', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
        socket.write(evictionFrame(EvictionReason.SessionError));
        return;
      }
      // The sign-in that would replace the session never ends.
      if (frame[REQUEST_OFFSET.operation] === Operation.Register && framesOf(server, Operation.Register).length > 1)
        return;
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const sent = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      const waiting = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0), { deadline: Date.now() + 300 });
      await assert.rejects(sent, OperationUncertainError);
      await assert.rejects(waiting, (error: unknown) => error instanceof ResponseError &&
        error.errorCode === TRANSIENT_NOT_ACCEPTED && error.commandCode === COMMAND_CODE.CreateStream);
      assert.equal(framesOf(server, Operation.CreateStream).length, 1);
    } finally { client.destroy(); await server.close(); }
  });

  it('ends a call parked between attempts with 40 when the caller logs out and signs in as another user', async () => {
    let lookups = 0;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.SendMessages) {
        socket.write(framesOf(server, Operation.SendMessages).length === 1
          ? replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED) : provedReply(frame));
        return;
      }
      // The route lookup after the refusal never ends, so the call waits between attempts.
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute && ++lookups === 2) return;
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'first', password: 'secret' }));
      // The call ends while the logout runs, so its rejection needs a handler from the start.
      const parked = assert.rejects(client.sendCommand(COMMAND_CODE.SendMessages, explicitSend),
        (error: unknown) => error instanceof ResponseError &&
          error.errorCode === UNAUTHENTICATED && error.commandCode === COMMAND_CODE.SendMessages);
      await waitUntil(() => lookups === 2);
      await client.sendCommand(LOGOUT.code, LOGOUT.serialize());
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' }));
      await parked;
      assert.equal(readWireName(registerCredentialsBody(framesOf(server, Operation.Register).at(-1)!), 0).value, 'other');
      assert.equal(framesOf(server, Operation.SendMessages).length, 1);
    } finally { client.destroy(); await server.close(); }
  });

  it('ends a group poll with 40 when the caller logs out and signs in as another user while it runs', async () => {
    let assignments = 0;
    const server = await startVsrServer((frame, socket) => {
      // The first assignment read never ends, so the poll still runs when the caller signs in again.
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.SyncGroup && ++assignments === 1) return;
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'first', password: 'secret' }));
      const poll = assert.rejects(pollMessages(async () => client)({
        streamId: 1, topicId: 1, consumer: { kind: ConsumerKind.Group, id: 1 }, partitionId: null,
        pollingStrategy: PollingStrategy.Next, count: 1, autocommit: true
      }), (error: unknown) => error instanceof ResponseError && error.errorCode === UNAUTHENTICATED);
      await waitUntil(() => assignments === 1);
      await client.sendCommand(LOGOUT.code, LOGOUT.serialize());
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' }));
      await poll;
      assert.equal(assignments, 1);
      assert.equal(countCommand(server, COMMAND_CODE.PollMessages), 0);
    } finally { client.destroy(); await server.close(); }
  });

  it('ends a typed send with 40 when the caller logs out and signs in as another user before it sends again', async () => {
    let refuseFirstSend: (() => void) | undefined;
    let loggingOut = false;
    const server = await startVsrServer((frame, socket) => {
      const operation = frame[REQUEST_OFFSET.operation];
      if (operation === Operation.SendMessages && !refuseFirstSend) {
        refuseFirstSend = () => socket.write(replyFrame(frame, operation, Buffer.alloc(0), PARTITION_NOT_FOUND));
        return;
      }
      if (operation === Operation.Logout) {
        // The refusal starts a new partition lookup, which goes out before the logout ends the session.
        loggingOut = true;
        refuseFirstSend!();
        setTimeout(() => {
          loggingOut = false;
          singleNodeHandler(server.port)(frame, socket);
        }, LOGOUT_DELAY_MS);
        return;
      }
      if (loggingOut && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) return;
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'first', password: 'secret' }));
      const send = assert.rejects(sendMessages(async () => client)({ streamId: 1, topicId: 2, messages: [{ payload: 'balanced' }] }),
        (error: unknown) => error instanceof ResponseError && error.errorCode === UNAUTHENTICATED);
      await waitUntil(() => refuseFirstSend !== undefined);
      await client.sendCommand(LOGOUT.code, LOGOUT.serialize());
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' }));
      await send;
      assert.equal(framesOf(server, Operation.SendMessages).length, 1);
    } finally { client.destroy(); await server.close(); }
  });

  /** A node whose stream list has `pages` empty pages. It runs `onPage` before it answers each one. */
  const startStreamListServer = async (pages: number, onPage = () => {}): Promise<VsrTestServer> => {
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetStreams) {
        singleNodeHandler(server.port)(frame, socket);
        return;
      }
      onPage();
      const page = countCommand(server, COMMAND_CODE.GetStreams);
      // `[next_len:u8][next][count:u32 = 0]`, with a one-byte next on each page but the last.
      socket.write(replyFrame(frame, Operation.NonReplicated,
        page < pages ? Buffer.from([1, page, 0, 0, 0, 0]) : Buffer.alloc(5)));
    });
    return server;
  };

  it('ends a whole list walk with 40 when the caller signs in as another user between its pages', async () => {
    const server = await startStreamListServer(2);
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'first', password: 'secret' }));
      const sendCommand = client.sendCommand.bind(client);
      let pages = 0;
      client.sendCommand = async (code, payload, options) => {
        if (code === COMMAND_CODE.GetStreams && ++pages === 2)
          await sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' }));
        return sendCommand(code, payload, options);
      };
      await assert.rejects(getStreams(async () => client)(), (error: unknown) => error instanceof ResponseError &&
        error.errorCode === UNAUTHENTICATED && error.commandCode === COMMAND_CODE.GetStreams);
      assert.equal(readWireName(registerCredentialsBody(framesOf(server, Operation.Register).at(-1)!), 0).value, 'other');
      assert.equal(countCommand(server, COMMAND_CODE.GetStreams), 1);
    } finally { client.destroy(); await server.close(); }
  });

  it('ends a whole list walk with 58 at the deadline it started with and sends no later page', async (context) => {
    // Each page takes 0.6 of the deadline, so the third page would start after it.
    const server = await startStreamListServer(3, () => context.mock.timers.tick(0.6 * OPERATION_TIMEOUT_MS));
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      context.mock.timers.enable({ apis: ['Date'], now: Date.now() });
      await assert.rejects(getStreams(async () => client)(), (error: unknown) => error instanceof ResponseError &&
        error.errorCode === TRANSIENT_NOT_ACCEPTED && error.commandCode === COMMAND_CODE.GetStreams);
      assert.equal(countCommand(server, COMMAND_CODE.GetStreams), 2);
    } finally { context.mock.timers.reset(); client.destroy(); await server.close(); }
  });

  it('ends a call that waits for its first sign-in with 58 at its deadline', async () => {
    // The sign-in never ends.
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.Register) singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { deadline: Date.now() + 300 }),
        (error: unknown) => error instanceof ResponseError && error.errorCode === TRANSIENT_NOT_ACCEPTED &&
          error.commandCode === COMMAND_CODE.GetStats);
      assert.equal(countCommand(server, COMMAND_CODE.GetStats), 0);
    } finally { client.destroy(); await server.close(); }
  });

  it('ends a call that waits for a refused sign-in with 40 and never signs in with those credentials again', async () => {
    const server = await startVsrServer((frame, socket) => {
      const operation = frame[REQUEST_OFFSET.operation];
      if (operation === Operation.CreateStream) {
        socket.write(evictionFrame(EvictionReason.SessionError));
        return;
      }
      // The sign-in that would replace the evicted session is refused.
      if (operation === Operation.Register && framesOf(server, Operation.Register).length > 1) {
        socket.write(replyFrame(frame, Operation.Register, Buffer.alloc(0), INVALID_CREDENTIALS));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const sent = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      const waiting = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      await assert.rejects(sent, OperationUncertainError);
      await assert.rejects(waiting, (error: unknown) => error instanceof ResponseError &&
        error.errorCode === UNAUTHENTICATED && error.commandCode === COMMAND_CODE.CreateStream &&
        error.cause instanceof ResponseError && error.cause.errorCode === INVALID_CREDENTIALS);
      await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), (error: unknown) =>
        error instanceof ResponseError && error.errorCode === UNAUTHENTICATED);
      assert.equal(framesOf(server, Operation.Register).length, 2);
      assert.equal(framesOf(server, Operation.CreateStream).length, 1);
    } finally { client.destroy(); await server.close(); }
  });

  for (const [name, command, payload, operation] of [
    ['a send', COMMAND_CODE.SendMessages, explicitSend, Operation.SendMessages],
    ['an offset store', COMMAND_CODE.StoreOffset, storeOffsetPayload, Operation.StoreConsumerOffset]
  ] as const) {
    for (const commits of [true, false]) {
      it(`replays ${name} refused with 57 under its request id until ${commits ? 'it commits' : 'its deadline'}`, async () => {
        const writes: Buffer[] = [];
        const cluster = await startPollCluster((frame, socket) => {
          if (frame[REQUEST_OFFSET.operation] !== operation) return false;
          writes.push(frame);
          socket.write(commits && writes.length === 2 ? provedReply(frame)
            : replyFrame(frame, operation, Buffer.alloc(0), TRANSIENT_NOT_COMMITTED));
          return true;
        });
        try {
          await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
          const pending = cluster.client.sendCommand(command, payload, { deadline: Date.now() + 500 });
          if (commits) {
            await pending;
            assert.equal(writes.length, 2);
          } else {
            await assert.rejects(pending, (error: unknown) => error instanceof OperationUncertainError &&
              error.operationId === writes[0].readBigUInt64LE(REQUEST_OFFSET.request) &&
              error.cause instanceof ResponseError && error.cause.errorCode === TRANSIENT_NOT_COMMITTED);
            assert.ok(writes.length > 1, `${writes.length} writes`);
          }
          for (const write of writes) assert.deepEqual(write, writes[0], 'a replay keeps its request');
        } finally { await cluster.close(); }
      });
    }
  }

  for (const [name, command, payload, operation] of [
    ['store offset', COMMAND_CODE.StoreOffset, storeOffsetPayload, Operation.StoreConsumerOffset],
    ['delete offset', COMMAND_CODE.DeleteConsumerOffset, deleteOffsetPayload, Operation.DeleteConsumerOffset],
    ['progress poll', COMMAND_CODE.PollMessages, groupPollPayload(), Operation.NonReplicated]
  ] as const) {
    it(`stamps the route context of the next session on a restarted ${name} and one queued in its lane`, async () => {
      let incarnation = 1n;
      let bindHeld = false;
      const isCall = (frame: Buffer): boolean => frame[REQUEST_OFFSET.operation] === operation &&
        (operation !== Operation.NonReplicated || frame.readUInt32LE(REQUEST_OFFSET.reserved) === command);
      const cluster = await startPollCluster((frame, socket) => {
        // The first bind never ends, so the call holds its frame until the session ends.
        if (!bindHeld && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession) {
          bindHeld = true;
          return true;
        }
        if (!isCall(frame)) return false;
        socket.write(stampedContext(frame).incarnation === incarnation
          ? replyFrame(frame, operation, metadataResult(0))
          : replyFrame(frame, operation, Buffer.alloc(0), HISTORY_UNAVAILABLE));
        return true;
      }, (frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
          incarnation = 2n;
          socket.write(evictionFrame(EvictionReason.SessionError));
          return true;
        }
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(1n, incarnation)));
        return true;
      });
      try {
        await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
        const routed = once(cluster.client, 'partitionRoute');
        const restarted = cluster.client.sendCommand(command, payload);
        await routed;
        await new Promise<void>((resolve) => setImmediate(resolve));
        // The second call takes the cached route and waits in the lane of the first one, which it
        // enters only after the restart.
        const queued = cluster.client.sendCommand(command, payload);
        await new Promise<void>((resolve) => setImmediate(resolve));
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0)),
          OperationUncertainError);
        await Promise.all([restarted, queued]);
        assert.deepEqual(cluster.primary.frames.filter(isCall).map((frame) => stampedContext(frame).incarnation),
          [2n, 2n]);
      } finally { await cluster.close(); }
    });
  }

  for (const ending of ['stale client', 'eviction', 'refused sign-in'] as const) {
    it(`ends a mutation uncertain when its reply is lost and the session then ends by ${ending}`, async () => {
      let binds = 0;
      const server = await startVsrServer((frame, socket) => {
        const operation = frame[REQUEST_OFFSET.operation];
        if (operation === Operation.CreateStream) {
          if (framesOf(server, Operation.CreateStream).length === 1) socket.destroy();
          else socket.write(ending === 'stale client'
            ? replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), STALE_CLIENT)
            : evictionFrame(EvictionReason.SessionError));
          return;
        }
        // Only the first bind finds the session, unless the sign-in fails.
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession &&
            (ending === 'refused sign-in' || ++binds > 1)) {
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), UNAUTHENTICATED));
          return;
        }
        if (operation === Operation.Register && ending === 'refused sign-in' &&
            framesOf(server, Operation.Register).length > 1) {
          socket.write(replyFrame(frame, Operation.Register, Buffer.alloc(0), INVALID_CREDENTIALS));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream({
        ...vsrConfig(server.port), heartbeatInterval: 0, reconnect: { enabled: true, interval: 10, maxRetries: 2 }
      });
      let resets = 0;
      onSessionReset(client, () => { resets += 1; });
      try {
        await client.authenticate(vsrConfig(server.port).credentials);
        const outcome = await client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0))
          .catch((error: unknown) => error);
        const creates = framesOf(server, Operation.CreateStream);
        const id = creates[0].readBigUInt64LE(REQUEST_OFFSET.request);
        assert.ok(outcome instanceof OperationUncertainError && outcome.operationId === id, `received ${String(outcome)}`);
        assert.equal(creates.length, ending === 'refused sign-in' ? 1 : 2);
        for (const create of creates) assert.deepEqual(create, creates[0]);
        await waitUntil(() => resets === 1);
        await assert.rejects(client.resolveOperation(id), OperationNotRetainedError);
      } finally { client.destroy(); await server.close(); }
    });
  }

  for (const bootstrapOnly of [false, true]) {
    for (const written of ['in-flight', 'retained'] as const) {
      for (const reason of [EvictionReason.StaleClient, EvictionReason.NoSession]) {
      it(`binds the same session and proves the ${written} mutation after eviction ${reason} on ${bootstrapOnly ? 'the bootstrap link' : 'a replica link'}`, async () => {
        let link!: Socket;
        const server = await startVsrServer((frame, socket) => {
          if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
            link = socket;
            if (framesOf(server, Operation.CreateStream).length > 1) socket.write(provedReply(frame));
            else if (written === 'in-flight') socket.write(evictionFrame(reason));
            else socket.write(replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), 85));
            return;
          }
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
            socket.write(replyFrame(frame, Operation.NonReplicated,
              metadataBody([{ port: bootstrapOnly ? 0 : server.port, replicaId: 0, role: 0 }])));
            return;
          }
          singleNodeHandler(server.port)(frame, socket);
        });
        const client = new CommandResponseStream({
          ...vsrConfig(server.port), heartbeatInterval: 0, reconnect: { enabled: true, interval: 10, maxRetries: 1 }
        });
        let resets = 0;
        onSessionReset(client, () => { resets += 1; });
        try {
          const created = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
          if (written === 'retained') {
            let id!: bigint;
            await assert.rejects(created, (error: unknown) => {
              assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
            });
            const evicted = once(client, 'eviction');
            link.write(evictionFrame(reason));
            await evicted;
            await client.resolveOperation(id);
          } else await created;
          assert.equal(resets, 0);
          const registers = framesOf(server, Operation.Register);
          const binds = server.frames.filter((frame) =>
            frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession);
          assert.equal(registers.length, 1);
          assert.equal(binds.length, 1);
          assertSharedBinding(registers[0], binds[0]);
          const [original, replay] = framesOf(server, Operation.CreateStream);
          assert.deepEqual(replay, original);
        } finally { client.destroy(); await server.close(); }
      });
    }
  }
  }

  for (const status of [STALE_CLIENT, UNAUTHENTICATED]) {
    const committed = true;
    for (const attempt of ['first attempt', 'retry', 'resolve'] as const) {
      it(`drops the session at once after a ${committed ? 'committed' : 'denied'} ${status} reply to a ${attempt}`, async () => {
        const server = await startVsrServer((frame, socket) => {
          if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
            if (attempt !== 'first attempt' && framesOf(server, Operation.CreateStream).length === 1)
              socket.write(replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), attempt === 'retry' ? 57 : 85));
            else socket.write(committed ? provedReply(frame, status)
              : replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), status));
            return;
          }
          singleNodeHandler(server.port)(frame, socket);
        });
        const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
        let resets = 0;
        onSessionReset(client, () => { resets += 1; });
        try {
          let outcome = await client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0))
            .catch((error: unknown) => error);
          const id = framesOf(server, Operation.CreateStream)[0].readBigUInt64LE(REQUEST_OFFSET.request);
          if (attempt === 'resolve') {
            assert.ok(outcome instanceof OperationUncertainError && outcome.operationId === id);
            outcome = await client.resolveOperation(id).catch((error: unknown) => error);
          }
          assert.ok(committed || attempt === 'first attempt'
            ? outcome instanceof ResponseError && outcome.errorCode === status && outcome.committed === committed
            : outcome instanceof OperationUncertainError && outcome.operationId === id &&
              outcome.cause instanceof ResponseError && outcome.cause.errorCode === status,
          `received ${String(outcome)}`);
          assert.equal(resets, 1);
          const again = await client.resolveOperation(id).catch((error: unknown) => error);
          if (committed && attempt === 'resolve') assert.equal(again, outcome);
          else assert.ok(again instanceof OperationNotRetainedError, `received ${String(again)}`);
          assert.equal(framesOf(server, Operation.CreateStream).length, attempt === 'first attempt' ? 1 : 2);
          await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
          assert.equal(framesOf(server, Operation.Register).length, 2);
        } finally { client.destroy(); await server.close(); }
      });
    }
  }

  for (const live of [true, false]) {
    for (const attempt of ['first attempt', 'retry', 'resolve'] as const) {
      it(`lets the bind decide after a denied 30 reply to a ${attempt} on ${live ? 'a live' : 'an ended'} session`, async () => {
        const server = await startVsrServer((frame, socket) => {
          if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
            const creates = framesOf(server, Operation.CreateStream).length;
            if (attempt !== 'first attempt' && creates === 1)
              socket.write(replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), attempt === 'retry' ? 57 : 85));
            else if (creates <= 2)
              socket.write(replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), STALE_CLIENT));
            else socket.write(provedReply(frame));
            return;
          }
          if (!live && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession) {
            socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), UNAUTHENTICATED));
            return;
          }
          singleNodeHandler(server.port)(frame, socket);
        });
        const client = new CommandResponseStream({
          ...vsrConfig(server.port), heartbeatInterval: 0, reconnect: { enabled: true, interval: 10, maxRetries: 1 }
        });
        let resets = 0;
        onSessionReset(client, () => { resets += 1; });
        try {
          let outcome = await client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0))
            .catch((error: unknown) => error);
          const [original] = framesOf(server, Operation.CreateStream);
          const id = original.readBigUInt64LE(REQUEST_OFFSET.request);
          if (attempt === 'resolve') {
            assert.ok(outcome instanceof OperationUncertainError && outcome.operationId === id);
            outcome = await client.resolveOperation(id).catch((error: unknown) => error);
          }
          assert.ok(attempt === 'first attempt'
            ? outcome instanceof ResponseError && outcome.errorCode === STALE_CLIENT && !outcome.committed
            : outcome instanceof OperationUncertainError && outcome.operationId === id &&
              outcome.cause instanceof ResponseError && outcome.cause.errorCode === STALE_CLIENT,
          `received ${String(outcome)}`);
          assert.equal(resets, 0);
          if (live && attempt !== 'first attempt') {
            await client.resolveOperation(id);
            assert.deepEqual(framesOf(server, Operation.CreateStream)[2], original);
          } else {
            if (!live) await waitUntil(() => resets === 1);
            await assert.rejects(client.resolveOperation(id), OperationNotRetainedError);
          }
          await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
          const registers = framesOf(server, Operation.Register);
          const binds = server.frames.filter((frame) =>
            frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession);
          assert.equal(resets, live ? 0 : 1);
          assert.equal(registers.length, live ? 1 : 2);
          assert.equal(binds.length, 1);
          if (live) assertSharedBinding(registers[0], binds[0]);
        } finally { client.destroy(); await server.close(); }
      });
    }
  }

  for (const live of [true, false]) {
    it(`uses a bind to check an unauthenticated link on a ${live ? 'live' : 'lost'} session`, async () => {
      let refuses = true;
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
          socket.write(framesOf(server, Operation.CreateStream).length === 1
            ? replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), 85) : provedReply(frame));
          return;
        }
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if ((code === COMMAND_CODE.GetStats && refuses) || (!live && code === COMMAND_CODE.BindSession)) {
          refuses = false;
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), UNAUTHENTICATED));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream({
        ...vsrConfig(server.port), heartbeatInterval: 0,
        reconnect: { enabled: true, interval: 1, maxRetries: 1 }
      });
      try {
        let id!: bigint;
        await assert.rejects(client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0)), (error: unknown) => {
          assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
        });
        // On a lost session the read waits for the next one.
        await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
        assert.equal(framesOf(server, Operation.Register).length, live ? 1 : 2);
        if (live) {
          await client.resolveOperation(id);
          const [original, replay] = framesOf(server, Operation.CreateStream);
          assert.deepEqual(replay, original);
        } else await assert.rejects(client.resolveOperation(id), OperationNotRetainedError);
      } finally { client.destroy(); await server.close(); }
    });
  }

  it('retains a canceled send, blocks its lane, and resolves the original frame', async () => {
    const cancel = new AbortController();
    const sends: Buffer[] = [];
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
      sends.push(frame);
      if (sends.length === 1) cancel.abort();
      else socket.write(provedReply(frame));
      return true;
    });
    try {
      let id!: bigint;
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
        { signal: cancel.signal, deadline: Date.now() + 1_000 }), (error: unknown) => {
          assert.ok(error instanceof OperationUncertainError);
          assert.equal(typeof error.operationId, 'bigint');
          id = error.operationId!;
          return true;
        });
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend),
        (error: unknown) => error instanceof LaneBlockedError && error.operationId === id);
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, sendTo(Partitioning.PartitionId(4)));
      await cluster.client.resolveOperation(id, { deadline: Date.now() + 1_000 });
      assert.deepEqual(sends[0], sends[2]);
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      assert.ok(sends[3].readBigUInt64LE(REQUEST_OFFSET.request) > id);
      await cluster.client.resolveOperation(id);
      assert.equal(sends.length, 4);
    } finally { await cluster.close(); }
  });

  for (const rejected of [false, true]) {
    it(`gives every resolver the ${rejected ? 'committed rejection' : 'commit'} that one replay proved`, async () => {
      const stores: Buffer[] = [];
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] !== Operation.StoreConsumerOffset) return false;
        stores.push(frame);
        socket.write(stores.length === 1 ? replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), 85)
          : provedReply(frame, rejected ? HISTORY_UNAVAILABLE : 0));
        return true;
      });
      try {
        let id!: bigint;
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) => {
          assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
        });
        const racing = await Promise.allSettled([cluster.client.resolveOperation(id), cluster.client.resolveOperation(id)]);
        const outcomes = [...racing, ...await Promise.allSettled([cluster.client.resolveOperation(id)])];
        assert.equal(stores.length, 2);
        assert.deepEqual(stores[0], stores[1]);
        const [first] = outcomes;
        if (rejected)
          assert.ok(first.status === 'rejected' && first.reason instanceof ResponseError &&
            first.reason.errorCode === HISTORY_UNAVAILABLE && first.reason.committed);
        else assert.equal(first.status, 'fulfilled');
        for (const outcome of outcomes) assert.deepEqual(outcome, first);
      } finally { await cluster.close(); }
    });
  }

  it('ends a resolver uncertain when its deadline passes behind a running replay', async () => {
    let answer!: () => void;
    let replayed!: () => void;
    const replaying = new Promise<void>((resolve) => { replayed = resolve; });
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
        if (framesOf(server, Operation.CreateStream).length === 1)
          socket.write(replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), 85));
        else {
          answer = () => socket.write(provedReply(frame));
          replayed();
        }
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      let id!: bigint;
      await assert.rejects(client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0)), (error: unknown) => {
        assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
      });
      const resolving = client.resolveOperation(id).then(() => undefined, (error: unknown) => error);
      await replaying;
      await assert.rejects(client.resolveOperation(id, { deadline: Date.now() + 20 }), (error: unknown) =>
        error instanceof OperationUncertainError && error.operationId === id);
      answer();
      assert.equal(await resolving, undefined);
      await client.resolveOperation(id);
      assert.equal(framesOf(server, Operation.CreateStream).length, 2);
    } finally { client.destroy(); await server.close(); }
  });

  it('keeps the newest proved outcomes up to the pending operation limit across a session reset', async () => {
    const stores: Buffer[] = [];
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.StoreConsumerOffset) return false;
      stores.push(frame);
      socket.write(stores.length % 2 === 1
        ? replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), 85) : provedReply(frame));
      return true;
    }, undefined, 'TCP', { maxPendingOperations: 1 });
    try {
      const ids: bigint[] = [];
      for (let operation = 0; operation < 2; operation += 1) {
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) => {
          assert.ok(error instanceof OperationUncertainError); ids.push(error.operationId!); return true;
        });
        await cluster.client.resolveOperation(ids[operation]);
      }
      await cluster.client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' }));
      await cluster.client.resolveOperation(ids[1]);
      await assert.rejects(cluster.client.resolveOperation(ids[0]), OperationNotRetainedError);
      assert.equal(stores.length, 4);
    } finally { await cluster.close(); }
  });

  for (const proved of [true, false]) {
    it(`keeps an abandoned replay in its lane until it ends ${proved ? 'proved and keeps its outcome' : 'uncertain'}`, async () => {
      let answer!: () => void;
      let replayed!: () => void;
      const replaying = new Promise<void>((resolve) => { replayed = resolve; });
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
          const creates = framesOf(server, Operation.CreateStream).length;
          const uncertain = replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), 85);
          if (creates === 1) socket.write(uncertain);
          else if (creates === 2) {
            answer = () => socket.write(proved ? provedReply(frame) : uncertain);
            replayed();
          } else socket.write(provedReply(frame));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
      try {
        let id!: bigint;
        await assert.rejects(client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0)), (error: unknown) => {
          assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
        });
        const resolving = client.resolveOperation(id).then(() => undefined, (error: unknown) => error);
        await replaying;
        client.abandonOperation(id);
        const next = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
        await new Promise<void>((resolve) => setTimeout(resolve, 50));
        assert.equal(framesOf(server, Operation.CreateStream).length, 2, 'the replay keeps its lane');
        answer();
        const outcome = await resolving;
        await next;
        if (proved) {
          assert.equal(outcome, undefined);
          await client.resolveOperation(id);
        } else {
          assert.ok(outcome instanceof OperationUncertainError && outcome.operationId === id);
          await assert.rejects(client.resolveOperation(id), OperationNotRetainedError);
        }
        const creates = framesOf(server, Operation.CreateStream);
        assert.equal(creates.length, 3);
        assert.ok(creates[2].readBigUInt64LE(REQUEST_OFFSET.request) > id);
      } finally { client.destroy(); await server.close(); }
    });
  }

  for (const rejected of [false, true]) {
    it(`signs in with the ${rejected ? 'old' : 'new'} password after a resolve proves a ${rejected ? 'rejected' : 'committed'} change`, async () => {
      let session!: Socket;
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.ChangePassword) {
          session = socket;
          socket.write(framesOf(server, Operation.ChangePassword).length === 1
            ? replyFrame(frame, Operation.ChangePassword, Buffer.alloc(0), 85)
            : provedReply(frame, rejected ? INVALID_CREDENTIALS : 0));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
      try {
        let id!: bigint;
        await assert.rejects(client.sendCommand(CHANGE_PASSWORD.code, CHANGE_PASSWORD.serialize({
          userId: 7, currentPassword: 'iggy', newPassword: 'second'
        })), (error: unknown) => {
          assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
        });
        const resolved = client.resolveOperation(id);
        if (rejected)
          await assert.rejects(resolved, (error: unknown) =>
            error instanceof ResponseError && error.errorCode === INVALID_CREDENTIALS);
        else await resolved;
        const reset = onceSessionReset(client);
        session.write(evictionFrame(EvictionReason.SessionError));
        await reset;
        await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
        const registers = framesOf(server, Operation.Register);
        assert.equal(registers.length, 2);
        const credentials = registerCredentialsBody(registers[1]);
        const username = readWireName(credentials, 0);
        assert.equal(username.value, 'iggy');
        assert.equal(readWireName(credentials, username.next).value, rejected ? 'iggy' : 'second');
      } finally { client.destroy(); await server.close(); }
    });
  }

  for (const marker of [0, 2]) {
    it(`keeps an uncertain operation retained after unproved marker ${marker}`, async () => {
      let calls = 0;
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] !== Operation.StoreConsumerOffset) return false;
        calls += 1;
        socket.write(calls === 1 ? replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), 57)
          : provedReply(frame, 0, calls === 2 ? marker : 1));
        return true;
      });
      try {
        let id!: bigint;
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) => {
          assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
        });
        await cluster.client.resolveOperation(id);
        assert.equal(calls, 3);
      } finally { await cluster.close(); }
    });
  }

  for (const field of ['client', 'request checksum', 'incarnation', 'op', 'commit', 'zero op'] as const) {
    for (const result of [0, 40]) {
      it(`rejects contradictory ${field} proof with result ${result} before session effects`, async () => {
        let calls = 0;
        const cluster = await startPollCluster((frame, socket) => {
          if (frame[REQUEST_OFFSET.operation] !== Operation.StoreConsumerOffset) return false;
          calls += 1;
          if (calls === 1) socket.write(replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), 57));
          else {
            const response = provedReply(frame, calls === 2 ? result : 0);
            if (calls === 2) {
              if (field === 'client') response[REPLY_OFFSET.client] ^= 1;
              if (field === 'request checksum') response[REPLY_OFFSET.requestChecksum] ^= 1;
              if (field === 'incarnation') response[REPLY_OFFSET.partitionIncarnation] ^= 1;
              if (field === 'op') response.writeBigUInt64LE(2n, REPLY_OFFSET.op);
              if (field === 'commit') response.writeBigUInt64LE(2n, REPLY_OFFSET.commit);
              if (field === 'zero op') { response.writeBigUInt64LE(0n, REPLY_OFFSET.op); response.writeBigUInt64LE(0n, REPLY_OFFSET.commit); }
            }
            socket.write(response);
          }
          return true;
        });
        try {
          let id!: bigint;
          await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) => {
            assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
          });
          assert.equal(cluster.client.isAuthenticated, true);
          await cluster.client.resolveOperation(id);
          assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1);
        } finally { await cluster.close(); }
      });
    }
  }

  for (const uncertain of [false, true]) {
    it(`handles proved LifecycleBusy correctly ${uncertain ? 'after' : 'before'} uncertainty`, async () => {
      const mutations: Buffer[] = [];
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] !== Operation.StoreConsumerOffset) return false;
        mutations.push(frame);
        if (uncertain && mutations.length === 1)
          socket.write(replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), 57));
        else socket.write(provedReply(frame, mutations.length === (uncertain ? 2 : 1) ? 88 : 0));
        return true;
      });
      try {
        const call = cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
        if (uncertain) await assert.rejects(call, (error: unknown) => error instanceof ResponseError && error.errorCode === 88);
        else await call;
        assert.equal(mutations.length, 2);
        assert.equal(mutations[0].readBigUInt64LE(REQUEST_OFFSET.request) === mutations[1].readBigUInt64LE(REQUEST_OFFSET.request), uncertain);
        await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
        assert.equal(mutations.length, 3);
      } finally { await cluster.close(); }
    });
  }

  it('never starts a fresh identity for OperationNotRetained without abandonment', async () => {
    const mutations: Buffer[] = [];
    let allow = false;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.StoreConsumerOffset) return false;
      mutations.push(frame);
      socket.write(allow ? provedReply(frame) : replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), 85));
      return true;
    });
    try {
      let id!: bigint;
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) => {
        assert.ok(error instanceof OperationUncertainError); id = error.operationId!; return true;
      });
      await assert.rejects(cluster.client.resolveOperation(id), OperationUncertainError);
      assert.deepEqual(mutations[0], mutations[1]);
      cluster.client.abandonOperation(id);
      allow = true;
      await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      assert.ok(mutations[2].readBigUInt64LE(REQUEST_OFFSET.request) > id);
    } finally { await cluster.close(); }
  });

  for (const strategy of ['auto-commit', 'Next'] as const) {
    for (const failure of ['not committed', 'cancel'] as const) {
      const code = strategy === 'auto-commit' ? FETCH_PROGRESS_UNCERTAIN : TRANSIENT_NOT_COMMITTED;
      it(`ends uncertain ${strategy} polls with ${code} after ${failure} and releases the transient lane`, async () => {
        const cancel = new AbortController();
        let polls = 0;
        const cluster = await startPollCluster((frame, socket) => {
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages) return false;
          polls += 1;
          if (failure === 'cancel') cancel.abort();
          else socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 57));
          return true;
        });
        const body = POLL_MESSAGES.serialize({ streamId: 1, topicId: 2, partitionId: 3,
          consumer: { kind: ConsumerKind.Single, id: 1 }, count: 1,
          pollingStrategy: strategy === 'Next' ? PollingStrategy.Next : PollingStrategy.First,
          autocommit: strategy === 'auto-commit' });
        try {
          await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.PollMessages, body,
            { signal: cancel.signal }), (error: unknown) => (error as { errorCode?: number }).errorCode === code);
          assert.equal(polls, 1);
          await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
        } finally { await cluster.close(); }
      });
    }
  }

  it('keeps pure reads retryable after an uncommitted response', async () => {
    let polls = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('read'), ++polls === 1 ? 57 : 0));
      return true;
    });
    try {
      const body = POLL_MESSAGES.serialize({ streamId: 1, topicId: 2, partitionId: 3,
        consumer: { kind: ConsumerKind.Single, id: 1 }, count: 1, pollingStrategy: PollingStrategy.First, autocommit: false });
      assert.equal((await cluster.client.sendCommand(COMMAND_CODE.PollMessages, body)).data.toString(), 'read');
      assert.equal(polls, 2);
    } finally { await cluster.close(); }
  });

  it('attaches every known replica proactively without a partition call', async () => {
    const cluster = await startPollCluster();
    try {
      await cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 0);
      assert.equal(framesOf(cluster.primary, Operation.Register).length, 0);
      assertSharedBinding(cluster.coordinator.frames[0], cluster.primary.frames[0]);
    } finally { await cluster.close(); }
  });
});


describe('native replica and selection lifecycle', () => {
  it('keeps normal login and logout out of public connection errors', async () => {
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const client = new Client({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    const errors: Error[] = [];
    client.on('error', (error) => errors.push(error));
    try {
      await client.system.ping();
      for (let attempt = 0; attempt < 2; attempt++) {
        const connected = once(client as unknown as EventEmitter, 'connected')
          .then(() => undefined, (error: Error) => error);
        await client.session.login({ username: 'iggy', password: 'iggy' });
        assert.equal(await connected, undefined);
        assert.deepEqual(errors, []);
      }
      await client.session.logout();
      assert.deepEqual(errors, []);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  for (const partition of [Partitioning.Balanced, Partitioning.MessageKey('key'), Partitioning.PartitionId(0)]) {
    for (const uncertain of [false, true]) {
      it(`handles partition-not-found for kind ${partition.kind} with uncertainty ${uncertain}`, async () => {
        let count = 1;
        const sends: Buffer[] = [];
        // The metadata primary owns the partition, so its miss is final.
        const cluster = await startPollCluster(undefined, (frame, socket) => {
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
            const route = routingBody(1n, 0n, 0);
            route.writeUInt32LE(count, 20);
            socket.write(replyFrame(frame, Operation.NonReplicated, route));
            return true;
          }
          if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
          sends.push(frame);
          count = 2;
          socket.write(uncertain && sends.length === 1
            ? replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), 57)
            : sends.length === (uncertain ? 2 : 1)
              ? replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), 3007)
              : provedReply(frame));
          return true;
        });
        try {
          const pending = sendMessages(async () => cluster.client)({
            streamId: 1, topicId: 2, messages: [{ payload: 'selected' }], partition
          });
          if (uncertain) {
            await assert.rejects(pending, OperationUncertainError);
            assert.equal(sends.length, 2);
            assert.deepEqual(sends[0], sends[1]);
            assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
          } else if (partition.kind === Partitioning.PartitionId(0).kind) {
            await assert.rejects(pending, (error: unknown) => error instanceof ResponseError && error.errorCode === 3007);
            assert.equal(sends.length, 1);
          } else {
            await pending;
            assert.equal(sends.length, 2);
            assert.ok(sends[1].readBigUInt64LE(REQUEST_OFFSET.request) > sends[0].readBigUInt64LE(REQUEST_OFFSET.request));
            assert.ok(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute) >= 2);
          }
        } finally { await cluster.close(); }
      });
    }
  }

  it('reuses another authenticated link when metadata discovery is refused', async () => {
    let refuse = false;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, twoNodeMetadataBody(cluster.primary.port, cluster.coordinator.port)));
      return true;
    }, (frame, socket) => {
      if (!refuse || frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 58));
      return true;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      refuse = true;
      await cluster.client.sendCommand(COMMAND_CODE.GetClusterMetadata, Buffer.alloc(0), { deadline: Date.now() + 1000 });
      assert.ok(countCommand(cluster.primary, COMMAND_CODE.GetClusterMetadata) >= 1);
      assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1);
      assert.equal(framesOf(cluster.primary, Operation.Register).length, 0);
    } finally { await cluster.close(); }
  });

  it('binds the same session after losing its first roster response', async () => {
    let reads = 0;
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata && ++reads === 1) {
        socket.destroy();
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 15 });
    try {
      const active: unknown[] = [];
      client.on('session', (change) => active.push(change));
      // SDK recovery may keep its bound session after discovery fails.
      await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)));
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      await waitUntil(() => countCommand(server, COMMAND_CODE.Ping) >= 2);
      assert.equal(framesOf(server, Operation.Register).length, 1);
      assert.equal(countCommand(server, COMMAND_CODE.BindSession), 1);
      assert.equal(client.sessionState, 'active');
      assert.deepEqual(active, [{ state: 'active', signedIn: true }]);
      assertSharedBinding(framesOf(server, Operation.Register)[0], server.frames.find((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession)!);
    } finally { client.destroy(); await server.close(); }
  });

  /**
   * A client that signs in on `configured`, binds its session on `later` and
   * then loses the roster of SDK recovery, so it stays signed in without
   * links. Each later bind on an endpoint goes to its entry in `binds` first.
   */
  const startUnlinkedClient = async (config: Partial<ClientConfig> = {}) => {
    const binds: { configured?: FrameOverride, later?: FrameOverride } = {};
    const isBind = (frame: Buffer): boolean => frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession;
    let rosterReads = 0;
    let endSession = false;
    const later: VsrTestServer = await startVsrServer((frame, socket) => {
      if (!isBind(frame) || !binds.later?.(frame, socket)) singleNodeHandler(later.port)(frame, socket);
    });
    const configured: VsrTestServer = await startVsrServer((frame, socket) => {
      if (endSession && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetStats) {
        endSession = false;
        socket.write(evictionFrame(EvictionReason.SessionError));
        return;
      }
      if (isBind(frame) && binds.configured?.(frame, socket)) return;
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata)
        singleNodeHandler(configured.port)(frame, socket);
      else if (++rosterReads === 2) socket.destroy();
      else socket.write(replyFrame(frame, Operation.NonReplicated, twoNodeMetadataBody(later.port, configured.port)));
    });
    const credentials = { username: 'iggy', password: 'iggy' };
    const client = new CommandResponseStream({ ...vsrConfig(configured.port), heartbeatInterval: 0, ...config });
    const close = async (): Promise<void> => {
      client.destroy();
      await Promise.all([later.close(), configured.close()]);
    };
    try {
      await client.authenticate(credentials);
      await waitUntil(() => countCommand(later, COMMAND_CODE.BindSession) === 1);
      endSession = true;
      await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), VsrEvictionError);
      await waitUntil(() => rosterReads === 2);
      await (client as unknown as { recoveryPromise?: Promise<void> }).recoveryPromise;
    } catch (error) {
      await close();
      throw error;
    }
    return { client, configured, later, binds, close };
  };
  const closesLink = (_frame: Buffer, socket: Socket): boolean => {
    socket.destroy();
    return true;
  };
  const isClosedLink = (error: unknown): boolean => error instanceof Error && error.message === CLOSED_LINK;
  const refusesBind = (frame: Buffer, socket: Socket): boolean => {
    socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), LIFECYCLE_BUSY));
    return true;
  };
  const isBindRefusal = (error: unknown): boolean => error instanceof ResponseError && error.errorCode === LIFECYCLE_BUSY;

  it('names no dial failure when the deadline ends the bind of a later endpoint', async (context) => {
    const unlinked = await startUnlinkedClient();
    try {
      for (const socket of unlinked.configured.sockets) socket.destroy();
      await unlinked.configured.close();
      unlinked.binds.later = () => true;
      context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
      // The roster read dials the configured endpoint, which refuses, and then binds on the later one.
      const outcome = unlinked.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0),
        { deadline: Date.now() + 2 * OPERATION_TIMEOUT_MS }).then(() => 'resolved', (error: unknown) => error);
      await waitUntilUnmocked(() => countCommand(unlinked.later, COMMAND_CODE.BindSession) === 2);
      context.mock.timers.tick(OPERATION_TIMEOUT_MS);
      const error = await outcome;
      assert.ok(error instanceof ResponseError && error.errorCode === TRANSIENT_NOT_ACCEPTED, String(error));
    } finally {
      context.mock.timers.reset();
      await unlinked.close();
    }
  });

  it('refuses a call as not accepted when the retry budget ends after the bind deadline of a dialed endpoint', async (context) => {
    const reconnect = { enabled: true, interval: 1, maxRetries: 1 };
    const unlinked = await startUnlinkedClient({ reconnect });
    try {
      for (const socket of unlinked.configured.sockets) socket.destroy();
      await unlinked.configured.close();
      unlinked.binds.later = () => true;
      context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
      const getStats = () => unlinked.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0),
        { deadline: Date.now() + 2 * OPERATION_TIMEOUT_MS }).then(() => 'resolved', (error: unknown) => error);
      const first = getStats();
      await waitUntilUnmocked(() => countCommand(unlinked.later, COMMAND_CODE.BindSession) === 2);
      // No endpoint accepts a dial of the second pass.
      void unlinked.later.close();
      // The deadline of the first roster read ends with the bind, whose own deadline ends the first pass.
      context.mock.timers.tick(OPERATION_TIMEOUT_MS);
      await first;
      // A second roster read waits for the same bootstrap until its retry budget ends.
      const second = getStats();
      await new Promise<void>((resolve) => setImmediate(resolve));
      context.mock.timers.tick(reconnect.interval);
      const error = await second;
      assert.ok(error instanceof ResponseError && error.errorCode === TRANSIENT_NOT_ACCEPTED, String(error));
    } finally {
      context.mock.timers.reset();
      await unlinked.close();
    }
  });

  for (const [failure, bind, isFailure] of [
    ['refusal', refusesBind, isBindRefusal],
    ['lost link', closesLink, isClosedLink]
  ] as const) {
    it(`reports the bind ${failure} of a dialed endpoint over the dial failure of a later one`, async () => {
      const unlinked = await startUnlinkedClient();
      try {
        for (const socket of unlinked.later.sockets) socket.destroy();
        await unlinked.later.close();
        unlinked.binds.configured = bind;
        // The roster read dials the configured endpoint, which fails the bind, and then fails to dial the later one.
        await assert.rejects(unlinked.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0),
          { deadline: Date.now() + 2_000 }), isFailure);
      } finally { await unlinked.close(); }
    });
  }

  it('reports the lost bind of a dialed endpoint when the deadline ends the later dials', async (context) => {
    // The default retry budget outlasts the deadline.
    const unlinked = await startUnlinkedClient({ reconnect: undefined });
    try {
      for (const socket of unlinked.later.sockets) socket.destroy();
      await unlinked.later.close();
      unlinked.binds.configured = (frame, socket) => {
        // No endpoint accepts a later dial, so the lost bind stays the last failure.
        void unlinked.configured.close();
        return closesLink(frame, socket);
      };
      const dials = context.mock.method(IggyConnection.prototype, 'connect');
      context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
      const outcome = unlinked.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0),
        { deadline: Date.now() + 2 * OPERATION_TIMEOUT_MS }).then(() => 'resolved', (error: unknown) => error);
      // The bind fails before the dial of the later endpoint starts.
      await waitUntilUnmocked(() => dials.mock.callCount() === 2);
      await dials.mock.calls[1].result?.catch(() => undefined);
      context.mock.timers.tick(OPERATION_TIMEOUT_MS);
      const error = await outcome;
      assert.ok(isClosedLink(error), String(error));
    } finally {
      context.mock.timers.reset();
      await unlinked.close();
    }
  });

  it('logs out a retained metadata lane before relogin and never reuses its operation id', async () => {
    let calls = 0;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
        socket.write(replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), ++calls === 1 ? 57 : 41));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      let id!: bigint;
      await assert.rejects(client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0)), (error: unknown) => {
        assert.ok(error instanceof OperationUncertainError);
        id = error.operationId!;
        return true;
      });
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' }));
      await assert.rejects(client.resolveOperation(id), OperationNotRetainedError);
      const controls = server.frames.filter((frame) => frame[REQUEST_OFFSET.operation] === Operation.Register || frame[REQUEST_OFFSET.operation] === Operation.Logout);
      assert.deepEqual(controls.map((frame) => frame[REQUEST_OFFSET.operation]), [Operation.Register, Operation.Logout, Operation.Register]);
      assert.ok(controls[1].readBigUInt64LE(REQUEST_OFFSET.request) > id);
    } finally { client.destroy(); await server.close(); }
  });

  it('does not start Register when explicit relogin loses the Logout outcome', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.Logout) { socket.destroy(); return; }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      await assert.rejects(client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' })),
        (error: unknown) => error instanceof ResponseError && error.errorCode === TRANSIENT_NOT_COMMITTED);
      assert.equal(framesOf(server, Operation.Register).length, 1);
      assert.equal(framesOf(server, Operation.Logout).length, 1);
    } finally { client.destroy(); await server.close(); }
  });

  it('preserves its watermark across reset and ignores a completed old-session receipt', async () => {
    let commit = 47n;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
        const reply = provedReply(frame);
        reply.writeBigUInt64LE(commit, REPLY_OFFSET.op);
        reply.writeBigUInt64LE(commit, REPLY_OFFSET.commit);
        socket.write(reply);
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    let release!: () => void;
    const released = new Promise<void>((resolve) => { release = resolve; });
    let received!: () => void;
    const completedRead = new Promise<void>((resolve) => { received = resolve; });
    try {
      await client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      const link = (client as unknown as { replicas: Map<number, { connection: IggyConnection }> }).replicas.get(0)!.connection;
      const exchange = link.exchange.bind(link);
      link.exchange = async (...args): Promise<LinkAttempt> => {
        const reply = await exchange(...args);
        if (reply.response?.[REPLY_OFFSET.operation] === Operation.CreateStream) {
          received();
          await released;
        }
        return reply;
      };
      commit = 999n;
      const old = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
      const rejected = assert.rejects(old, OperationUncertainError);
      await completedRead;
      await client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'other', password: 'secret' }));
      release();
      await rejected;
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      const latest = server.frames.at(-1)!;
      assert.equal(stampedContext(latest).metadataOp, 47n);
      const creates = framesOf(server, Operation.CreateStream);
      assert.ok(latest.readBigUInt64LE(REQUEST_OFFSET.request) > creates[1].readBigUInt64LE(REQUEST_OFFSET.request));
      assert.notDeepEqual(latest.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16),
        creates[1].subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16));
    } finally { release(); client.destroy(); await server.close(); }
  });
});


describe('native retry pacing', () => {
  for (const retry of ['request', 'lookup', 'metadata', 'register'] as const) {
    for (const [sample, delays] of [
      [0, [0, 0, 0, 0, 0, 0, 0]],
      [0.5, [25, 50, 100, 200, 400, 500, 500]],
      [1 - Number.EPSILON, [50, 100, 200, 400, 800, 1_000, 1_000]]
    ] as const) {
      it(`backs off ${retry} retries with capped full jitter at random sample ${sample}`, async (context) => {
        const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
        const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
        const attempts: Buffer[] = [];
        let attempted!: () => void;
        const firstAttempt = new Promise<void>((resolve) => { attempted = resolve; });
        const random = context.mock.method(Math, 'random', () => sample);
        context.mock.method(IggyConnection.prototype, 'exchange', async (encode: () => Buffer): Promise<LinkAttempt> => {
          const frame = encode();
          const operation = frame[REQUEST_OFFSET.operation];
          const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
          const matches = retry === 'request' ? operation === Operation.StoreConsumerOffset
            : retry === 'lookup' ? code === COMMAND_CODE.GetPartitionRoute
              : retry === 'metadata' ? code === COMMAND_CODE.GetClusterMetadata : operation === Operation.Register;
          if (matches) { attempts.push(Buffer.from(frame)); attempted(); }
          const refused = matches && attempts.length <= delays.length;
          const body = operation === Operation.Register ? registerReplyBody()
            : code === COMMAND_CODE.GetClusterMetadata ? singleNodeMetadataBody(server.port)
              : code === COMMAND_CODE.GetPartitionRoute ? routingBody(1n, 1n, 0) : metadataResult(0);
          return { started: true, response: replyFrame(frame, operation,
            refused ? Buffer.alloc(0) : body, refused ? TRANSIENT_NOT_ACCEPTED : 0) };
        });
        try {
          context.mock.timers.enable({ apis: ['setTimeout'] });
          const pending = retry === 'metadata' || retry === 'register'
            ? client.authenticate(vsrConfig(server.port).credentials)
            : client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
          void pending.catch(() => undefined);
          await firstAttempt;
          await new Promise<void>((resolve) => setImmediate(resolve));
          for (const [index, delay] of delays.entries()) {
            assert.equal(attempts.length, index + 1);
            if (delay > 0) {
              context.mock.timers.tick(delay - 1);
              await new Promise<void>((resolve) => setImmediate(resolve));
              assert.equal(attempts.length, index + 1, 'a retry cannot start before its sampled delay');
            }
            context.mock.timers.tick(delay > 0 ? 1 : 0);
            await new Promise<void>((resolve) => setImmediate(resolve));
            assert.equal(attempts.length, index + 2, 'a retry starts at its sampled delay');
          }
          await pending;
          assert.equal(random.mock.callCount(), delays.length);
          if (retry !== 'lookup')
            for (const frame of attempts) assert.deepEqual(frame, attempts[0]);
        } finally { context.mock.timers.reset(); client.destroy(); await server.close(); }
      });
    }
  }

  it('refreshes immediately on a first 89 and backs off repeated refusals with the same identity', async (context) => {
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    const mutations: Buffer[] = [];
    const statuses = [89, 89, TRANSIENT_NOT_ACCEPTED, 89, 0];
    let lookups = 0;
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const random = context.mock.method(Math, 'random', () => 1 - Number.EPSILON);
      context.mock.method(IggyConnection.prototype, 'exchange', async (encode: () => Buffer): Promise<LinkAttempt> => {
        const frame = encode();
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
          const route = routingBody(1n, 1n, 0);
          route.writeUInt32LE(lookups++, 16);
          return { started: true, response: replyFrame(frame, Operation.NonReplicated, route) };
        }
        assert.equal(frame[REQUEST_OFFSET.operation], Operation.StoreConsumerOffset);
        mutations.push(Buffer.from(frame));
        const status = statuses[mutations.length - 1];
        return { started: true, response: replyFrame(frame, Operation.StoreConsumerOffset,
          status === 0 ? metadataResult(0) : Buffer.alloc(0), status) };
      });
      context.mock.timers.enable({ apis: ['setTimeout'] });
      const pending = client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      void pending.catch(() => undefined);
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(mutations.length, 2, 'the first 89 refreshes and retries without a timer');
      assert.equal(lookups, 2);
      assert.equal(random.mock.callCount(), 1);
      for (const [delay, before, after] of [[50, 2, 3], [100, 3, 5]]) {
        context.mock.timers.tick(delay - 1);
        await new Promise<void>((resolve) => setImmediate(resolve));
        assert.equal(mutations.length, before);
        context.mock.timers.tick(1);
        await new Promise<void>((resolve) => setImmediate(resolve));
        assert.equal(mutations.length, after);
        assert.equal(lookups, after);
      }
      await pending;
      assert.equal(random.mock.callCount(), 2, 'a new 89 after a different refusal is immediate again');
      for (const frame of mutations) assert.deepEqual(frame, mutations[0]);
    } finally { context.mock.timers.reset(); client.destroy(); await server.close(); }
  });

  it('ends a call that gets 89 until its deadline with 58', async (context) => {
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    let lookups = 0;
    let refusals = 0;
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      context.mock.method(IggyConnection.prototype, 'exchange', async (encode: () => Buffer): Promise<LinkAttempt> => {
        const frame = encode();
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
          const route = routingBody(1n, 1n, 0);
          route.writeUInt32LE(lookups++, 16);
          return { started: true, response: replyFrame(frame, Operation.NonReplicated, route) };
        }
        refusals += 1;
        return { started: true, response: replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), 89) };
      });
      await assert.rejects(client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload,
        { deadline: Date.now() + 300 }), (error: unknown) => error instanceof ResponseError &&
        error.errorCode === TRANSIENT_NOT_ACCEPTED && error.fromServer);
      assert.ok(refusals > 1);
    } finally { client.destroy(); await server.close(); }
  });

  for (const [sample, delays] of [
    [0, [0]],
    [0.5, [500, 1_000, 2_000, 4_000, 5_000, 5_000]],
    [1 - Number.EPSILON, [1_000]]
  ] as const) {
    it(`jitters failed bootstrap passes with a capped exponential delay at sample ${sample}`, async (context) => {
      const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
      const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0,
        reconnect: { enabled: true, interval: 1_000, maxRetries: delays.length } });
      const connect = IggyConnection.prototype.connect;
      let attempts = 0;
      const dials = context.mock.method(IggyConnection.prototype, 'connect', function (this: IggyConnection, signal?: AbortSignal) {
        return ++attempts <= delays.length ? Promise.reject(new Error('bootstrap unavailable')) : connect.call(this, signal);
      });
      const random = context.mock.method(Math, 'random', () => sample);
      try {
        context.mock.timers.enable({ apis: ['setTimeout'] });
        const pending = client.authenticate(vsrConfig(server.port).credentials);
        void pending.catch(() => undefined);
        await new Promise<void>((resolve) => setImmediate(resolve));
        assert.equal(dials.mock.callCount(), 1, 'the first bootstrap attempt is immediate');
        for (const [index, delay] of delays.entries()) {
          if (delay > 0) {
            context.mock.timers.tick(delay - 1);
            await new Promise<void>((resolve) => setImmediate(resolve));
            assert.equal(dials.mock.callCount(), index + 1);
          }
          context.mock.timers.tick(delay > 0 ? 1 : 0);
          await new Promise<void>((resolve) => setImmediate(resolve));
          assert.equal(dials.mock.callCount(), index + 2);
        }
        context.mock.timers.reset();
        await pending;
        assert.equal(random.mock.callCount(), delays.length);
        assert.equal(framesOf(server, Operation.Register).length, 1);
      } finally { context.mock.timers.reset(); client.destroy(); await server.close(); }
    });
  }
});

describe('native replica resources and route floors', () => {
  it('reconnects an unused replica independently without registering another session', async () => {
    const cluster = await startPollCluster(undefined, undefined, 'TCP', {
      reconnect: { enabled: true, interval: 10, maxRetries: 2 }
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      for (const socket of cluster.primary.sockets) socket.destroy();
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 2);
      assert.equal(framesOf(cluster.primary, Operation.Register).length, 0);
      assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.PollMessages), 0);
      assert.equal(cluster.primary.sockets.size, 1);
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
    } finally { await cluster.close(); }
  });

  for (const [sample, delay] of [[0, 0], [0.5, 500], [1 - Number.EPSILON, 1_000]]) {
    it(`uses the full jitter range for the first background redial with random sample ${sample}`, async (context) => {
      const interval = 1_000;
      const dials = context.mock.method(IggyConnection.prototype, 'connect');
      const random = context.mock.method(Math, 'random', () => sample);
      const cluster = await startPollCluster(undefined, undefined, 'TCP', {
        reconnect: { enabled: true, interval, maxRetries: 2 }
      });
      try {
        await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
        await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
        assert.equal(dials.mock.callCount(), 2);
        assert.equal(random.mock.callCount(), 0, 'bootstrap and initial replica attachment stay immediate');
        const link = (cluster.client as unknown as {
          replicas: Map<number, { connection: IggyConnection }>
        }).replicas.get(7)!.connection;
        const disconnected = new Promise<void>((resolve) => { link.once('disconnected', resolve); });
        context.mock.timers.enable({ apis: ['setTimeout'] });
        for (const socket of cluster.primary.sockets) socket.destroy();
        await disconnected;
        await new Promise<void>((resolve) => setImmediate(resolve));
        assert.equal(random.mock.callCount(), 1);
        assert.equal(dials.mock.callCount(), 2);
        if (delay > 0) {
          context.mock.timers.tick(delay - 1);
          await new Promise<void>((resolve) => setImmediate(resolve));
          assert.equal(dials.mock.callCount(), 2);
        }
        context.mock.timers.tick(delay > 0 ? 1 : 0);
        await new Promise<void>((resolve) => setImmediate(resolve));
        assert.equal(dials.mock.callCount(), 3, 'the first redial starts at the sampled delay');
        context.mock.timers.reset();
        await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 2);
        assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1);
        assert.equal(framesOf(cluster.primary, Operation.Register).length, 0);
      } finally { context.mock.timers.reset(); await cluster.close(); }
    });
  }

  it('refreshes a known slot after a failed dial and follows its replacement', async () => {
    const retired = await startVsrServer(() => {});
    const replacement = await startVsrServer((frame, socket) => singleNodeHandler(replacement.port)(frame, socket));
    await retired.close();
    const routesAtRefresh: number[] = [];
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata) return false;
      routesAtRefresh.push(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute));
      const port = routesAtRefresh.length <= 2 ? retired.port : replacement.port;
      socket.write(replyFrame(frame, Operation.NonReplicated, twoNodeMetadataBody(port, cluster.coordinator.port)));
      return true;
    }, 'TCP', { reconnect: { enabled: true, interval: 10, maxRetries: 2 } });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 2_000 });
      assert.equal(routesAtRefresh.length, 3);
      assert.ok(routesAtRefresh[2] > routesAtRefresh[1]);
      assert.equal(framesOf(replacement, Operation.SendMessages).length, 1);
      assert.equal(framesOf(cluster.coordinator, Operation.SendMessages).length, 0);
    } finally { await cluster.close(); await replacement.close(); }
  });

  it('replaces one replica endpoint, preserves its session, and closes every link on destroy', async () => {
    let endpoint = 0;
    const replacement = await startVsrServer((frame, socket) => singleNodeHandler(replacement.port)(frame, socket));
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      if (!endpoint || frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, twoNodeMetadataBody(endpoint, cluster.coordinator.port)));
      return true;
    });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      const original = framesOf(cluster.primary, Operation.SendMessages)[0];
      endpoint = replacement.port;
      await cluster.client.sendCommand(COMMAND_CODE.GetClusterMetadata, Buffer.alloc(0));
      await waitUntil(() => countCommand(replacement, COMMAND_CODE.BindSession) === 1 && cluster.primary.sockets.size === 0);
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      const subsequent = framesOf(replacement, Operation.SendMessages)[0];
      assert.deepEqual(stampedContext(subsequent), stampedContext(original));
      assert.deepEqual(subsequent.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16),
        original.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16));
      assert.equal(framesOf(replacement, Operation.Register).length, 0);
      cluster.client.destroy();
      await waitUntil(() => replacement.sockets.size === 0 && cluster.coordinator.sockets.size === 0);
    } finally { await cluster.close(); await replacement.close(); }
  });

  it('keeps healthy replica heartbeats running while another replica is unavailable', async () => {
    const cluster = await startPollCluster(undefined, undefined, 'TCP', {
      heartbeatInterval: 15, reconnect: { enabled: true, interval: 10, maxRetries: 2 }
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      for (const socket of cluster.primary.sockets) socket.destroy();
      await cluster.primary.close();
      await waitUntil(() => countCommand(cluster.coordinator, COMMAND_CODE.Ping) >= 2);
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1);
      cluster.client.destroy();
      await waitUntil(() => cluster.coordinator.sockets.size === 0);
      const pings = countCommand(cluster.coordinator, COMMAND_CODE.Ping);
      await new Promise<void>((resolve) => setTimeout(resolve, 45));
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.Ping), pings);
    } finally { await cluster.close(); }
  });

  it('closes a silent replica connection after the silence timeout and routes the next call to a healthy node', async (context) => {
    let silent = false;
    const cluster = await startPollCluster(undefined, (frame) => {
      return silent && frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.BindSession;
    }, 'TCP', { heartbeatInterval: 0, reconnect: { enabled: false, interval: 10, maxRetries: 0 } });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      silent = true;
      let heartbeats = 0;
      cluster.client.on('heartbeat', () => { heartbeats += 1; });
      context.mock.timers.enable({ apis: ['Date', 'setTimeout', 'setInterval'] });
      cluster.client.heartbeat(5_000);
      for (let tick = 1; tick <= 8; tick += 1) {
        context.mock.timers.tick(5_000);
        await waitUntilUnmocked(() => heartbeats >= tick);
      }
      context.mock.timers.reset();
      await waitUntil(() => cluster.coordinator.sockets.size === 0);
      assert.equal(cluster.primary.sockets.size, 1);
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { deadline: Date.now() + 1_000 });
      assert.ok(countCommand(cluster.primary, COMMAND_CODE.GetStats) >= 1);
    } finally {
      context.mock.timers.reset();
      await cluster.close();
    }
  });

  it('restarts a replica link after its retry budget on each heartbeat until destroy', async () => {
    let down = false;
    const server = await startVsrServer((frame, socket) => {
      if (down) { socket.destroy(); return; }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 20,
      reconnect: { enabled: true, interval: 1, maxRetries: 1 } });
    const bindings = () => countCommand(server, COMMAND_CODE.BindSession);
    const outage = async () => {
      const before = bindings();
      down = true;
      for (const socket of server.sockets) socket.destroy();
      // One budget allows a single redial, so a third bind attempt proves a restart.
      await waitUntil(() => bindings() >= before + 3);
    };
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      await outage();
      down = false;
      // A call fails at once while every link is stopped, so wait until a restart binds.
      const restarted = bindings();
      await waitUntil(() => bindings() > restarted);
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { deadline: Date.now() + 2_000 });
      const register = framesOf(server, Operation.Register);
      assert.equal(register.length, 1);
      assertSharedBinding(register[0], server.frames.findLast((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession)!);

      await outage();
      client.destroy();
      await waitUntil(() => server.sockets.size === 0);
      const settled = server.frames.length;
      await new Promise<void>((resolve) => setTimeout(resolve, 100));
      assert.equal(server.frames.length, settled);
    } finally { client.destroy(); await server.close(); }
  });

  it('never restarts a stopped replica link when reconnection is disabled', async () => {
    const cluster = await startPollCluster(undefined, undefined, 'TCP', { heartbeatInterval: 20 });
    const pings = () => countCommand(cluster.coordinator, COMMAND_CODE.Ping);
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      for (const socket of cluster.primary.sockets) socket.destroy();
      const before = pings();
      await waitUntil(() => pings() >= before + 3);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.BindSession), 1);
    } finally { await cluster.close(); }
  });

  it('never restarts a stopped replica link after logout', async (context) => {
    let down = false;
    const cluster = await startPollCluster((_frame, socket) => {
      if (!down) return false;
      socket.destroy();
      return true;
    }, undefined, 'TCP', { heartbeatInterval: 20, reconnect: { enabled: true, interval: 1, maxRetries: 1 } });
    const bindings = () => countCommand(cluster.primary, COMMAND_CODE.BindSession);
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => bindings() === 1);
      down = true;
      for (const socket of cluster.primary.sockets) socket.destroy();
      await waitUntil(() => bindings() >= 2);
      // After logout no session is left to bind, so count dials, not binds.
      const dials = context.mock.method(IggyConnection.prototype, 'connect');
      await cluster.client.sendCommand(LOGOUT.code, LOGOUT.serialize());
      const settled = dials.mock.callCount();
      await new Promise<void>((resolve) => setTimeout(resolve, 100));
      assert.equal(dials.mock.callCount(), settled);
    } finally { await cluster.close(); }
  });

  /** A heartbeat interval that never ticks within a test. */
  const idleHeartbeat = 60_000;
  const stoppingClient = (port: number, heartbeatInterval: number): CommandResponseStream =>
    new CommandResponseStream({ ...vsrConfig(port), heartbeatInterval,
      reconnect: { enabled: true, interval: 1, maxRetries: 1 } });
  /** Closes a single node and waits until its link used the retry budget. */
  const stopEveryLink = async (client: CommandResponseStream, server: VsrTestServer): Promise<void> => {
    for (const socket of server.sockets) socket.destroy();
    await server.close();
    const slots = (client as unknown as { replicas: Map<number, { failure?: unknown }> }).replicas;
    await waitUntil(() => slots.size > 0 && [...slots.values()].every((slot) => slot.failure !== undefined));
  };
  const isExhausted = (error: unknown): boolean => error instanceof Error &&
    !(error instanceof NotConnectedError) && error.message === 'replica reconnect attempts exhausted';

  for (const heartbeat of [true, false]) {
    for (const command of [COMMAND_CODE.GetStats, COMMAND_CODE.SendMessages]) {
      it(`fails command ${command} at once when every link used its budget with heartbeats ${heartbeat ? 'on' : 'off'}`,
        async (context) => {
          const firstBackoff = 50;
          const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
          const client = stoppingClient(server.port, heartbeat ? idleHeartbeat : 0);
          try {
            await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
            await stopEveryLink(client, server);
            context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
            const outcome = client.sendCommand(command, command === COMMAND_CODE.SendMessages ? explicitSend : Buffer.alloc(0))
              .then(() => 'resolved', (error: unknown) => error);
            await new Promise<void>((resolve) => setImmediate(resolve));
            // The send first refreshes the route of its stopped primary after one retry pause.
            context.mock.timers.tick(firstBackoff);
            const settled = await Promise.race([outcome, new Promise((resolve) => setImmediate(() => resolve('pending')))]);
            assert.ok(heartbeat ? settled instanceof NotConnectedError : isExhausted(settled), String(settled));
          } finally { context.mock.timers.reset(); client.destroy(); await server.close(); }
        });
    }
  }

  for (const toggle of ['off after the stop', 'off before the stop', 'off and on again'] as const) {
    const restarted = toggle === 'off and on again';
    it(`fails a call on a stopped link as ${restarted ? 'not connected' : 'exhausted'} when heartbeats go ${toggle}`,
      async () => {
        const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
        const client = stoppingClient(server.port, idleHeartbeat);
        try {
          await client.authenticate(vsrConfig(server.port).credentials);
          if (toggle === 'off before the stop') client.heartbeat(0);
          await stopEveryLink(client, server);
          if (toggle !== 'off before the stop') client.heartbeat(0);
          if (restarted) client.heartbeat(idleHeartbeat);
          await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)),
            restarted ? NotConnectedError : isExhausted);
        } finally { client.destroy(); await server.close(); }
      });
  }

  it('restarts a replica slot on heartbeat after a refused bind 14003 and marks cached route stale', async () => {
    let refuseBind = true;
    let movedToCoordinator = false;
    const cluster = await startPollCluster(
      (frame, socket) => {
        if (refuseBind && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession) {
          refuseBind = false;
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 14003));
          return true;
        }
        return false;
      },
      (frame, socket) => {
        if (movedToCoordinator && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
          socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(2n, 1n, 0)));
          return true;
        }
        if (movedToCoordinator && frame[REQUEST_OFFSET.operation] === Operation.SendMessages) {
          socket.write(provedReply(frame));
          return true;
        }
        return false;
      },
      'TCP',
      { heartbeatInterval: 0, reconnect: { enabled: true, interval: 1, maxRetries: 0 } }
    );
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      // Bind refused with 14003; first send sees 14003 and marks route stale so moving primary works immediately.
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend),
        (error: unknown) => error instanceof ResponseError && error.errorCode === 14003);
      movedToCoordinator = true;
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      // Enabling heartbeats restarts the slot even with maxRetries: 0 and binds primary again.
      cluster.client.heartbeat(20);
      const slots = (cluster.client as unknown as { replicas: Map<number, { attached: boolean }> }).replicas;
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) >= 2 && slots.get(7)?.attached === true);
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { replica: 7, deadline: Date.now() + 1_000 });
    } finally { await cluster.close(); }
  });

  it('restarts a replica slot on heartbeat after a transient CA file TypeError', async (context) => {
    let failCa = false;
    const originalConnect = IggyConnection.prototype.connect;
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const client = new CommandResponseStream({
      ...vsrConfig(server.port), heartbeatInterval: 0,
      reconnect: { enabled: true, interval: 1, maxRetries: 1 }
    });
    const mockConnect = context.mock.method(IggyConnection.prototype, 'connect', function (this: IggyConnection, signal?: AbortSignal) {
      if (failCa) {
        failCa = false;
        return Promise.reject(new TypeError('cannot read tls_ca_file "/tmp/missing.pem"'));
      }
      return originalConnect.call(this, signal);
    });
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      failCa = true;
      for (const socket of server.sockets) socket.destroy();
      await waitUntil(() => !failCa);
      await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), TypeError);
      client.heartbeat(20);
      // The slot keeps the TypeError and fails calls at once until the client reads the bind reply.
      const slots = (client as unknown as { replicas: Map<number, { attached: boolean }> }).replicas;
      await waitUntil(() => countCommand(server, COMMAND_CODE.BindSession) >= 1 && slots.get(0)?.attached === true);
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { deadline: Date.now() + 1_000 });
    } finally { mockConnect.mock.restore(); client.destroy(); await server.close(); }
  });

  it('waits for the reconnect when a redial after a CA file TypeError fails on the network', async (context) => {
    let dial: 'connect' | 'missing CA' | 'refused' = 'connect';
    let refused = 0;
    const originalConnect = IggyConnection.prototype.connect;
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const client = new CommandResponseStream({
      ...vsrConfig(server.port), heartbeatInterval: 0,
      reconnect: { enabled: true, interval: 1, maxRetries: 10 }
    });
    const mockConnect = context.mock.method(IggyConnection.prototype, 'connect', function (this: IggyConnection, signal?: AbortSignal) {
      if (dial === 'missing CA') return Promise.reject(new TypeError('cannot read tls_ca_file "/tmp/missing.pem"'));
      if (dial === 'refused') {
        refused += 1;
        return Promise.reject(new Error('connect ECONNREFUSED'));
      }
      return originalConnect.call(this, signal);
    });
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      dial = 'missing CA';
      for (const socket of server.sockets) socket.destroy();
      const slots = (client as unknown as { replicas: Map<number, { failure?: unknown }> }).replicas;
      await waitUntil(() => slots.get(0)?.failure instanceof TypeError);
      dial = 'refused';
      client.heartbeat(20);
      // The second refused dial starts only after the client handled the first.
      await waitUntil(() => refused >= 2);
      const call = client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { deadline: Date.now() + WAIT_LIMIT_MS });
      dial = 'connect';
      await call;
    } finally { mockConnect.mock.restore(); client.destroy(); await server.close(); }
  });

  it('fails replica and partition calls at once when the target node exhausted retries without heartbeats', async () => {
    const cluster = await startPollCluster(undefined, undefined, 'TCP', {
      heartbeatInterval: 0, reconnect: { enabled: true, interval: 1, maxRetries: 0 }
    });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      for (const socket of cluster.primary.sockets) socket.destroy();
      await cluster.primary.close();
      const slots = (cluster.client as unknown as { replicas: Map<number, { failure?: unknown }> }).replicas;
      await waitUntil(() => slots.get(7)?.failure !== undefined);
      const started = Date.now();
      await assert.rejects(
        cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { replica: 7, deadline: Date.now() + 5_000 }),
        isExhausted
      );
      await assert.rejects(
        cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 5_000 }),
        isExhausted
      );
      assert.ok(Date.now() - started < 1_000, `expected early failure, took ${Date.now() - started}ms`);
    } finally { await cluster.close(); }
  });

  it('refreshes the roster and finds a moved node when its old address accepts TCP and closes on bind', async () => {
    let moved = false;
    let replacementPort = 0;
    const replacement = await startVsrServer((frame, socket) => singleNodeHandler(replacement.port)(frame, socket));
    replacementPort = replacement.port;
    const cluster = await startPollCluster(
      (frame, socket) => {
        if (moved && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession) {
          socket.destroy();
          return true;
        }
        return false;
      },
      (frame, socket) => {
        if (moved && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
          socket.write(replyFrame(frame, Operation.NonReplicated,
            twoNodeMetadataBody(replacementPort, cluster.coordinator.port)));
          return true;
        }
        return false;
      },
      'TCP',
      { heartbeatInterval: 0, reconnect: { enabled: true, interval: 10, maxRetries: 4 } }
    );
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      moved = true;
      for (const socket of cluster.primary.sockets) socket.destroy();
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) >= 2);
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { replica: 7, deadline: Date.now() + 2_000 });
      assert.ok(countCommand(replacement, COMMAND_CODE.GetStats) >= 1);
    } finally {
      await cluster.close();
      await replacement.close();
    }
  });

  it('resets a replacement history view floor without accepting older metadata', async () => {
    const original = { incarnation: 17n, metadata: 10n, view: 12 };
    const replacement = { incarnation: 18n, metadata: 11n, view: 0 };
    let replaced = false;
    let lookups = 0;
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
        const current = replaced ? replacement : original;
        const metadata = ++lookups === 2 ? original.metadata - 1n : current.metadata;
        const route = routingBody(metadata, current.incarnation, 0);
        route.writeUInt32LE(current.view, 16);
        socket.write(replyFrame(frame, Operation.NonReplicated, route));
        return;
      }
      if (frame[REQUEST_OFFSET.operation] === Operation.SendMessages) {
        const stale = replaced && stampedContext(frame).incarnation === original.incarnation;
        socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), stale ? HISTORY_UNAVAILABLE : 0));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      replaced = true;
      await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 500 });
      const sends = framesOf(server, Operation.SendMessages);
      assert.deepEqual(sends.map((frame) => stampedContext(frame).incarnation),
        [original.incarnation, original.incarnation, replacement.incarnation]);
      assert.equal(stampedContext(sends[2]).metadataOp, replacement.metadata);
      assert.equal(lookups, 3);
    } finally { client.destroy(); await server.close(); }
  });

  it('ignores an older partition count from a lagging node when a newer route already reported more partitions', async () => {
    const acceptedPartitions: number[] = [];
    const cluster = await startPollCluster((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      const operation = frame[REQUEST_OFFSET.operation];
      if (code === COMMAND_CODE.GetPartitionRoute) {
        // Lagging replica 7 still reports 2 partitions at older metadataOp 5n.
        const route = routingBody(5n, 1n, 7);
        route.writeUInt32LE(2, 20);
        socket.write(replyFrame(frame, Operation.NonReplicated, route));
        return true;
      }
      if (operation === Operation.SendMessages) {
        acceptedPartitions.push(frame.readUInt32LE(HEADER_SIZE + 18));
        socket.write(replyFrame(frame, operation, Buffer.alloc(0)));
        return true;
      }
      return false;
    }, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
      // Leader replica 0 reports 4 partitions at newer metadataOp 10n.
      const route = routingBody(10n, 1n, 7);
      route.writeUInt32LE(4, 20);
      socket.write(replyFrame(frame, Operation.NonReplicated, route));
      return true;
    });
    try {
      const send = sendMessages(async () => cluster.client);
      // First send learns 4 partitions at metadataOp 10n from replica 0 -> XXH32("abc", 0) % 4 = 3.
      await send({ streamId: 1, topicId: 2, partition: Partitioning.MessageKey('abc'), messages: [{ payload: 'a' }] });
      // Explicitly query replica 7 for partition 1 -> lagging node reports 2 partitions at metadataOp 5n.
      await cluster.client.sendCommand(COMMAND_CODE.GetPartitionRoute,
        serializePartitionRoute(1, 2, 1), { replica: 7 });
      // Next send with same key must still hash modulo 4 (partition 3), not modulo 2 (partition 1).
      await send({ streamId: 1, topicId: 2, partition: Partitioning.MessageKey('abc'), messages: [{ payload: 'b' }] });
      assert.deepEqual(acceptedPartitions, [3, 3]);
    } finally {
      await cluster.close();
    }
  });

  for (const status of [1009, 1010, 2010, 2011, 3007]) {
    it(`ignores a backup namespace miss ${status} while the primary materializes the route`, async (context) => {
      const lookups: number[] = [];
      let primaryLookups = 0;
      const cluster = await startPollCluster((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
        lookups.push(7);
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), status));
        return true;
      }, (frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
        lookups.push(0);
        socket.write(++primaryLookups === 1
          ? replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED)
          : replyFrame(frame, Operation.NonReplicated, routingBody(1n)));
        return true;
      });
      try {
        await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
        await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
        context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
        let backoffStarted!: () => void;
        const backoff = new Promise<void>((resolve) => { backoffStarted = resolve; });
        context.mock.method(Math, 'random', () => { backoffStarted(); return 1 - Number.EPSILON; });
        const pending = cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 500 });
        await Promise.race([backoff, pending]);
        await new Promise<void>((resolve) => setImmediate(resolve));
        assert.deepEqual(lookups, [0, 7]);
        context.mock.timers.tick(50);
        await pending;
        assert.deepEqual(lookups, [0, 7, 0]);
        assert.equal(framesOf(cluster.coordinator, Operation.SendMessages).length, 0);
        assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 1);
      } finally { context.mock.timers.reset(); await cluster.close(); }
    });

    it(`returns a known metadata primary namespace miss ${status} without sending`, async (context) => {
      const cluster = await startPollCluster(undefined, (frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), status));
        return true;
      });
      try {
        await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
        await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
        context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
        await assert.rejects(
          cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 500 }),
          (error: unknown) => error instanceof ResponseError && error.errorCode === status &&
            error.commandCode === COMMAND_CODE.SendMessages
        );
        assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
        assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetPartitionRoute), 0);
        assert.equal(framesOf(cluster.coordinator, Operation.SendMessages).length, 0);
        assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 0);
      } finally { context.mock.timers.reset(); await cluster.close(); }
    });
  }

  it('keeps backup namespace misses transient until the route deadline expires', async (context) => {
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 2010));
      return true;
    }, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED));
      return true;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
      let backoffStarted!: () => void;
      const backoff = new Promise<void>((resolve) => { backoffStarted = resolve; });
      context.mock.method(Math, 'random', () => { backoffStarted(); return 1 - Number.EPSILON; });
      const routeTimeout = 25;
      const pending = cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + routeTimeout });
      await Promise.race([backoff, pending]);
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetPartitionRoute), 1);
      const rejected = assert.rejects(pending,
        (error: unknown) => error instanceof ResponseError && error.errorCode === TRANSIENT_NOT_ACCEPTED
      );
      context.mock.timers.tick(routeTimeout);
      await rejected;
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetPartitionRoute), 1);
      assert.equal(framesOf(cluster.coordinator, Operation.SendMessages).length, 0);
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 0);
    } finally { context.mock.timers.reset(); await cluster.close(); }
  });

  const missingTopic = 2010;
  const isSendRefusal = (status: number) => (error: unknown): boolean =>
    error instanceof ResponseError && error.errorCode === status && error.commandCode === COMMAND_CODE.SendMessages;

  for (const status of [1009, 1010, 2010, 2011, 3007]) {
    it(`retries a backup primary namespace miss ${status} with a route from the metadata primary`, async () => {
      const sends: Buffer[] = [];
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
        sends.push(frame);
        socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), sends.length === 1 ? status : 0));
        return true;
      });
      try {
        await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
        assert.equal(sends.length, 2);
        assert.deepEqual(sends[1], sends[0], 'the retry resends the same request');
        assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 2);
        assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetPartitionRoute), 0);
      } finally { await cluster.close(); }
    });
  }

  for (const proved of [true, false]) {
    it(`resends an uncertain send unchanged after backup primary namespace misses until ${
      proved ? 'a proof' : 'its deadline'}`, async () => {
      const sends: Buffer[] = [];
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
        sends.push(frame);
        socket.write(sends.length === 1
          ? replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), TRANSIENT_NOT_COMMITTED)
          : proved && sends.length === 3 ? provedReply(frame)
            : replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), missingTopic));
        return true;
      });
      try {
        const pending = cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
          { deadline: Date.now() + (proved ? 2_000 : 500) });
        if (proved) {
          await pending;
          assert.equal(sends.length, 3);
          assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 2);
        } else {
          await assert.rejects(pending, (error: unknown) => error instanceof OperationUncertainError &&
            error.operationId === sends[0].readBigUInt64LE(REQUEST_OFFSET.request) &&
            isSendRefusal(TRANSIENT_NOT_ACCEPTED)(error.cause));
        }
        for (const send of sends) assert.deepEqual(send, sends[0], 'an uncertain send keeps its request');
      } finally { await cluster.close(); }
    });
  }

  it('reports backup primary namespace misses past the deadline as not accepted', async (context) => {
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
      socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), missingTopic));
      return true;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
      let backoffStarted!: () => void;
      const nextBackoff = () => new Promise<void>((resolve) => { backoffStarted = resolve; });
      context.mock.method(Math, 'random', () => { backoffStarted(); return 1 - Number.EPSILON; });
      const firstBackoff = 50;
      const sendTimeout = 500;
      let backoff = nextBackoff();
      const pending = cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
        { deadline: Date.now() + sendTimeout });
      await Promise.race([backoff, pending]);
      backoff = nextBackoff();
      context.mock.timers.tick(firstBackoff);
      await Promise.race([backoff, pending]);
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 2);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 2);
      const rejected = assert.rejects(pending, isSendRefusal(TRANSIENT_NOT_ACCEPTED));
      context.mock.timers.tick(sendTimeout);
      await rejected;
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 2);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetPartitionRoute), 0);
    } finally { context.mock.timers.reset(); await cluster.close(); }
  });

  it('keeps a namespace miss final when the metadata primary owns the partition', async () => {
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated,
          routingBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n, 0n, 0)));
        return true;
      }
      if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
      socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), missingTopic));
      return true;
    });
    try {
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
        { deadline: Date.now() + 2_000 }), isSendRefusal(missingTopic));
      assert.equal(framesOf(cluster.coordinator, Operation.SendMessages).length, 1);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
      // A roster read after the miss confirms the metadata primary.
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata), 2);
    } finally { await cluster.close(); }
  });

  it('ends with the namespace miss of the metadata primary lookup after a backup primary miss', async () => {
    let lookups = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
      socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), missingTopic));
      return true;
    }, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute || ++lookups === 1)
        return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), missingTopic));
      return true;
    });
    try {
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
        { deadline: Date.now() + 2_000 }), isSendRefusal(missingTopic));
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 1);
      assert.equal(lookups, 2);
    } finally { await cluster.close(); }
  });

  for (const cached of [false, true]) {
    it(`ends with the namespace miss of the elected metadata primary while the believed one has no link, ${
      cached ? 'cached' : 'new'} route`, async () => {
      let elected = false;
      const cluster = await startPollCluster((frame, socket) => {
        if (!elected) return false;
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
          socket.write(replyFrame(frame, Operation.NonReplicated, metadataBody([
            { port: cluster.coordinator.port, replicaId: 0 }, { port: cluster.primary.port, replicaId: 7, role: 0 }])));
          return true;
        }
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute &&
            frame[REQUEST_OFFSET.operation] !== Operation.SendMessages) return false;
        socket.write(replyFrame(frame, frame[REQUEST_OFFSET.operation], Buffer.alloc(0), missingTopic));
        return true;
      });
      const slots = (cluster.client as unknown as { replicas: Map<number, { failure?: unknown }> }).replicas;
      try {
        await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
        await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
        if (cached) await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
        for (const socket of cluster.coordinator.sockets) socket.destroy();
        await cluster.coordinator.close();
        await waitUntil(() => slots.get(0)?.failure !== undefined);
        elected = true;
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
          { deadline: Date.now() + 2_000 }), isSendRefusal(missingTopic));
        assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetClusterMetadata), 1);
      } finally { await cluster.close(); }
    });
  }

  it('retries a backup namespace miss to the partition count lookup of a balanced send', async () => {
    let lookups = 0;
    const cluster = await startPollCluster((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        socket.write(replyFrame(frame, Operation.NonReplicated,
          twoNodeMetadataBody(cluster.primary.port, cluster.coordinator.port)));
        return true;
      }
      if (code !== COMMAND_CODE.GetPartitionRoute) return false;
      socket.write(++lookups === 1
        ? replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), missingTopic)
        : replyFrame(frame, Operation.NonReplicated, routingBody(1n)));
      return true;
    });
    const slots = (cluster.client as unknown as { replicas: Map<number, { failure?: unknown }> }).replicas;
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      for (const socket of cluster.coordinator.sockets) socket.destroy();
      await cluster.coordinator.close();
      await waitUntil(() => slots.get(0)?.failure !== undefined);
      await sendMessages(async () => cluster.client)({ streamId: 1, topicId: 2, messages: [{ payload: 'balanced' }] });
      assert.equal(lookups, 2);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetClusterMetadata), 1);
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 1);
    } finally { await cluster.close(); }
  });

  for (const missed of ['lookup', 'send'] as const) {
    it(`asks the elected metadata primary after the deposed one misses the namespace in a ${missed}`, async () => {
      let elected = false;
      const cluster = await startPollCluster((frame, socket) => {
        if (!elected || frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(2n)));
        return true;
      }, (frame, socket) => {
        if (!elected) return false;
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (code === COMMAND_CODE.GetClusterMetadata) {
          socket.write(replyFrame(frame, Operation.NonReplicated, metadataBody([
            { port: cluster.coordinator.port, replicaId: 0 }, { port: cluster.primary.port, replicaId: 7, role: 0 }])));
          return true;
        }
        if (code === COMMAND_CODE.GetPartitionRoute && missed === 'send') {
          socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(1n, 0n, 0)));
          return true;
        }
        if (code !== COMMAND_CODE.GetPartitionRoute && frame[REQUEST_OFFSET.operation] !== Operation.SendMessages)
          return false;
        socket.write(replyFrame(frame, frame[REQUEST_OFFSET.operation], Buffer.alloc(0), missingTopic));
        return true;
      });
      try {
        await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
        await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
        elected = true;
        await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 2_000 });
        assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata), 2);
        assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 1);
      } finally { await cluster.close(); }
    });
  }

  it('asks a second connected node before treating a not-found from a partitioned old leader that still names itself as final', async () => {
    let partitioned = false;
    const cluster = await startPollCluster((frame, socket) => {
      if (!partitioned) return false;
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        // Healthy replica 7 knows that replica 7 is now the leader.
        socket.write(replyFrame(frame, Operation.NonReplicated, metadataBody([
          { port: cluster.coordinator.port, replicaId: 0 }, { port: cluster.primary.port, replicaId: 7, role: 0 }])));
        return true;
      }
      if (code === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(2n)));
        return true;
      }
      return false;
    }, (frame, socket) => {
      if (!partitioned) return false;
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        // Partitioned old leader 0 still names itself as leader.
        socket.write(replyFrame(frame, Operation.NonReplicated,
          twoNodeMetadataBody(cluster.primary.port, cluster.coordinator.port)));
        return true;
      }
      if (code === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), missingTopic));
        return true;
      }
      return false;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      partitioned = true;
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 2_000 });
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 1);
    } finally { await cluster.close(); }
  });

  for (const elected of [false, true]) {
    it(elected ? 'asks the elected metadata primary after the deposed one misses a raw route lookup'
      : 'keeps a raw route lookup miss final while the roster of the metadata primary names it', async () => {
      let signedIn = false;
      const cluster = await startPollCluster((frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(1n)));
        return true;
      }, (frame, socket) => {
        if (!signedIn) return false;
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (elected && code === COMMAND_CODE.GetClusterMetadata) {
          socket.write(replyFrame(frame, Operation.NonReplicated, metadataBody([
            { port: cluster.coordinator.port, replicaId: 0 }, { port: cluster.primary.port, replicaId: 7, role: 0 }])));
          return true;
        }
        if (code !== COMMAND_CODE.GetPartitionRoute) return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), missingTopic));
        return true;
      });
      try {
        await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
        await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
        signedIn = true;
        const lookup = cluster.client.sendCommand(COMMAND_CODE.GetPartitionRoute, serializePartitionRoute(1, 2, 0),
          { deadline: Date.now() + 2_000 });
        if (elected) await lookup;
        else await assert.rejects(lookup, (error: unknown) => error instanceof ResponseError &&
          error.errorCode === missingTopic && error.commandCode === COMMAND_CODE.GetPartitionRoute);
        // The roster read on the link of the believed metadata primary decides the miss.
        assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata), 2);
        assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetPartitionRoute), elected ? 1 : 0);
      } finally { await cluster.close(); }
    });
  }

  it('reads the roster that decides a namespace miss only once and only on the link that missed', async () => {
    let signedIn = false;
    let rosterRefused = false;
    const cluster = await startPollCluster((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        socket.write(replyFrame(frame, Operation.NonReplicated,
          twoNodeMetadataBody(cluster.primary.port, cluster.coordinator.port)));
        return true;
      }
      if (code !== COMMAND_CODE.GetPartitionRoute) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(1n)));
      return true;
    }, (frame, socket) => {
      if (!signedIn) return false;
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata && !rosterRefused) {
        rosterRefused = true;
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED));
        return true;
      }
      if (code !== COMMAND_CODE.GetPartitionRoute) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), missingTopic));
      return true;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      signedIn = true;
      // The refused roster read leaves the miss open, so the lookup asks the next replica.
      await cluster.client.sendCommand(COMMAND_CODE.GetPartitionRoute, serializePartitionRoute(1, 2, 0),
        { deadline: Date.now() + 2_000 });
      assert.ok(rosterRefused);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetClusterMetadata), 2);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetClusterMetadata), 0);
      assert.equal(countCommand(cluster.primary, COMMAND_CODE.GetPartitionRoute), 1);
    } finally { await cluster.close(); }
  });

  it('starts the next lookup pass at the metadata primary that a roster read names', async () => {
    let signedIn = false;
    let primaryLookups = 0;
    const lookups: number[] = [];
    const cluster = await startPollCluster((frame, socket) => {
      if (!signedIn || frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
      lookups.push(7);
      // The first refusal ends the first pass.
      socket.write(++primaryLookups === 1
        ? replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED)
        : replyFrame(frame, Operation.NonReplicated, routingBody(1n)));
      return true;
    }, (frame, socket) => {
      if (!signedIn) return false;
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        socket.write(replyFrame(frame, Operation.NonReplicated, metadataBody([
          { port: cluster.coordinator.port, replicaId: 0 }, { port: cluster.primary.port, replicaId: 7, role: 0 }])));
        return true;
      }
      if (code !== COMMAND_CODE.GetPartitionRoute) return false;
      lookups.push(0);
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), missingTopic));
      return true;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      signedIn = true;
      // The deposed metadata primary misses the namespace, and its roster names replica 7.
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 2_000 });
      assert.deepEqual(lookups, [0, 7, 7]);
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 1);
    } finally { await cluster.close(); }
  });

  for (const refusal of ['stale', 'conflicting', 'refused'] as const) {
    it(`visits every ready replica when earlier route replies are ${refusal}`, async () => {
      const incarnation = 17n;
      const originalView = 10;
      const primaryReplica = 7;
      const lastReplica = 9;
      const lookups: number[] = [];
      let discover = false;
      let sends = 0;
      const handleRoute = (replica: number, frame: Buffer, socket: Socket): boolean => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
        if (discover) lookups.push(replica);
        if (discover && replica !== lastReplica && refusal === 'refused') {
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED));
          return true;
        }
        const current = !discover || replica === lastReplica;
        const route = routingBody(1n, incarnation, !current && refusal === 'conflicting' ? 0 : primaryReplica);
        route.writeUInt32LE(!discover ? originalView : current ? originalView + 1
          : refusal === 'stale' ? originalView - 1 : originalView, 16);
        socket.write(replyFrame(frame, Operation.NonReplicated, route));
        return true;
      };
      const last = await startVsrServer((frame, socket) => {
        if (!handleRoute(lastReplica, frame, socket)) singleNodeHandler(last.port)(frame, socket);
      });
      const primary = await startVsrServer((frame, socket) => {
        if (handleRoute(primaryReplica, frame, socket)) return;
        if (frame[REQUEST_OFFSET.operation] === Operation.SendMessages && ++sends === 2) {
          discover = true;
          socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED));
          return;
        }
        singleNodeHandler(primary.port)(frame, socket);
      });
      const coordinator = await startVsrServer((frame, socket) => {
        if (handleRoute(0, frame, socket)) return;
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
          socket.write(replyFrame(frame, Operation.NonReplicated,
            threeNodeMetadataBody(coordinator.port, primary.port, last.port)));
          return;
        }
        singleNodeHandler(coordinator.port)(frame, socket);
      });
      const client = new CommandResponseStream({ ...vsrConfig(coordinator.port), heartbeatInterval: 0 });
      try {
        await client.authenticate(vsrConfig(coordinator.port).credentials);
        await waitUntil(() => countCommand(primary, COMMAND_CODE.BindSession) === 1 &&
          countCommand(last, COMMAND_CODE.BindSession) === 1);
        await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
        await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 500 });
        assert.deepEqual(lookups, [0, primaryReplica, lastReplica]);
        assert.equal(sends, 3);
      } finally {
        client.destroy();
        await Promise.all([coordinator.close(), primary.close(), last.close()]);
      }
    });
  }

  it('keeps a newer route usable after a late refusal from an older view', async () => {
    let view = 0;
    const polls: { frame: Buffer, socket: Socket }[] = [];
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages) return false;
      polls.push({ frame, socket });
      if (polls.length > 2) socket.write(replyFrame(frame, Operation.NonReplicated));
      return true;
    }, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
      const route = routingBody(1n, 17n);
      route.writeUInt32LE(view, 16);
      socket.write(replyFrame(frame, Operation.NonReplicated, route));
      return true;
    });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      // Polls without progress go out at once. Offset reads of one partition would wait in its progress lane.
      const body = POLL_MESSAGES.serialize({ streamId: 1, topicId: 2, partitionId: 3,
        consumer: { kind: ConsumerKind.Single, id: 1 }, pollingStrategy: PollingStrategy.Offset(0n),
        count: 1, autocommit: false });
      const deadline = Date.now() + 1_000;
      const first = cluster.client.sendCommand(COMMAND_CODE.PollMessages, body, { deadline });
      const second = cluster.client.sendCommand(COMMAND_CODE.PollMessages, body, { deadline });
      void first.catch(() => undefined);
      void second.catch(() => undefined);
      await waitUntil(() => polls.length === 2);
      view = 1;
      polls[0].socket.write(replyFrame(polls[0].frame, Operation.NonReplicated, Buffer.alloc(0), 89));
      await first;
      polls[1].socket.write(replyFrame(polls[1].frame, Operation.NonReplicated, Buffer.alloc(0), 89));
      await second;
      assert.equal(polls.length, 4);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 3);
    } finally { await cluster.close(); }
  });

  it('shares accepted view floors across aliases and rejects conflicting equal-view primaries', async () => {
    const views = [10, 12, 11, 12, 13];
    let lookups = 0;
    const handleRoute = (frame: Buffer, socket: Socket): boolean => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
      const route = routingBody(1n, 17n, lookups === 3 ? 0 : 7);
      route.writeUInt32LE(views[lookups++], 16);
      socket.write(replyFrame(frame, Operation.NonReplicated, route));
      return true;
    };
    const cluster = await startPollCluster(handleRoute, handleRoute);
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      const alias = SEND_MESSAGES.serialize({ streamId: 'stream', topicId: 'topic',
        messages: [{ payload: 'alias' }], partition: Partitioning.PartitionId(3) });
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, alias);
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      assert.equal(lookups, 5);
      assert.equal(framesOf(cluster.primary, Operation.SendMessages).length, 3);
      assert.equal(framesOf(cluster.coordinator, Operation.SendMessages).length, 0);
    } finally { await cluster.close(); }
  });

  it('limits concurrent TCP plus TLS dials to four and attaches a healthy later replica', async () => {
    let active = 0;
    let peak = 0;
    const sockets = new Set<Socket>();
    const stalled: Server[] = [];
    for (let index = 0; index < 5; index += 1) {
      const server = createServer((socket) => {
        sockets.add(socket);
        active += 1;
        peak = Math.max(peak, active);
        socket.on('error', () => undefined);
        socket.once('close', () => { sockets.delete(socket); active -= 1; });
        socket.resume();
      });
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
      stalled.push(server);
    }
    const healthy = await startVsrServer((frame, socket) => singleNodeHandler(healthy.port)(frame, socket), 'TLS');
    const coordinator = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
        const nodes = [{ port: coordinator.port, replicaId: 0, role: 0 },
          ...stalled.map((server, index) => ({ port: (server.address() as AddressInfo).port, replicaId: index + 1, role: 1 })),
          { port: healthy.port, replicaId: 7, role: 1 }];
        socket.write(replyFrame(frame, Operation.NonReplicated, metadataBody(nodes)));
        return;
      }
      singleNodeHandler(coordinator.port)(frame, socket);
    }, 'TLS');
    const client = new CommandResponseStream({ ...vsrConfig(coordinator.port), transport: 'TLS', heartbeatInterval: 0,
      options: { host: '127.0.0.1', port: coordinator.port, servername: 'localhost', ca: TLS_CA_CERTIFICATE } });
    try {
      await client.authenticate(vsrConfig(coordinator.port).credentials);
      await waitUntil(() => active === 4);
      assert.equal(countCommand(healthy, COMMAND_CODE.BindSession), 0);
      assert.equal(peak, 4);
      const deadline = Date.now() + 3000;
      while (countCommand(healthy, COMMAND_CODE.BindSession) === 0 && Date.now() < deadline)
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      assert.equal(countCommand(healthy, COMMAND_CODE.BindSession), 1);
      assert.equal(framesOf(healthy, Operation.Register).length, 0);
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
    } finally {
      client.destroy();
      for (const socket of sockets) socket.destroy();
      await Promise.all([coordinator.close(), healthy.close(), ...stalled.map((server) =>
        new Promise<void>((resolve) => server.close(() => resolve())))]);
    }
  });
});


describe('committed password refresh ordering', () => {
  const original = { username: 'caller', password: 'first' };
  const passwordChange = { userId: 7, currentPassword: 'first', newPassword: 'second' };

  for (const inFlight of [false, true]) {
    for (const eviction of [false, true]) {
      it(`does not acknowledge a ${inFlight ? 'previously sent' : 'queued'} password change during a held automatic ${eviction ? 'eviction' : 'refusal'}`, async () => {
        let heldRegister: (() => void) | undefined;
        let heldChange: (() => void) | undefined;
        const server = await startVsrServer((frame, socket) => {
          if (frame[REQUEST_OFFSET.operation] === Operation.Register && framesOf(server, Operation.Register).length === 2) {
            heldRegister = () => socket.write(eviction ? evictionFrame(EvictionReason.InvalidCredentials)
              : replyFrame(frame, Operation.Register, Buffer.alloc(0), INVALID_CREDENTIALS));
            return;
          }
          if (frame[REQUEST_OFFSET.operation] === Operation.ChangePassword) {
            heldChange = () => socket.write(provedReply(frame));
            return;
          }
          singleNodeHandler(server.port)(frame, socket);
        });
        const client = new CommandResponseStream(vsrConfig(server.port));
        const facade = new SimpleClient(client);
        let changing: Promise<unknown> | undefined;
        try {
          await facade.session.login(original);
          const lineage = client.lineage;
          if (inFlight) {
            changing = facade.user.changePassword(passwordChange).catch((error: unknown) => error);
            await waitUntil(() => heldChange !== undefined);
          }
          for (const socket of server.sockets) socket.write(evictionFrame(EvictionReason.SessionError));
          await waitUntil(() => heldRegister !== undefined);
          if (inFlight) {
            heldChange!();
            assert.ok(await changing instanceof OperationUncertainError);
          } else {
            changing = facade.user.changePassword(passwordChange).catch((error: unknown) => error);
            await waitUntil(() => client.busy);
          }
          assert.equal(client.lineage, lineage);
          assert.equal(framesOf(server, Operation.ChangePassword).length, inFlight ? 1 : 0);
          heldRegister!();
          if (!inFlight) {
            const error = await changing;
            assert.ok(error instanceof ResponseError && error.errorCode === UNAUTHENTICATED);
            assert.ok(eviction ? error.cause instanceof VsrEvictionError
              : error.cause instanceof ResponseError && error.cause.errorCode === INVALID_CREDENTIALS);
          }
          await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)),
            (error: unknown) => error instanceof ResponseError && error.errorCode === UNAUTHENTICATED);
          assert.equal(framesOf(server, Operation.ChangePassword).length, inFlight ? 1 : 0);
          assert.equal(framesOf(server, Operation.Register).length, 2);
        } finally { client.destroy(); await changing; await server.close(); }
      });
    }
  }

  it('finishes automatic roster discovery before a password change and retains its acknowledged password', async () => {
    let heldRoster: (() => void) | undefined;
    let holdRoster = false;
    let rosterReleased = false;
    const server = await startVsrServer((frame, socket) => {
      if (holdRoster && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
        heldRoster = () => {
          rosterReleased = true;
          holdRoster = false;
          singleNodeHandler(server.port)(frame, socket);
        };
        return;
      }
      if (frame[REQUEST_OFFSET.operation] === Operation.ChangePassword) {
        assert.equal(rosterReleased, true, 'the password change crossed unfinished automatic discovery');
        socket.write(provedReply(frame));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    const facade = new SimpleClient(client);
    let changing: Promise<boolean> | undefined;
    try {
      await facade.session.login(original);
      const lineage = client.lineage;
      holdRoster = true;
      for (const socket of server.sockets) socket.write(evictionFrame(EvictionReason.SessionError));
      await waitUntil(() => heldRoster !== undefined);
      assert.equal(client.isAuthenticated, true);
      changing = facade.user.changePassword(passwordChange);
      await waitUntil(() => client.busy);
      assert.equal(framesOf(server, Operation.ChangePassword).length, 0);
      heldRoster!();
      assert.equal(await changing, true);
      for (const socket of server.sockets) socket.write(evictionFrame(EvictionReason.SessionError));
      await waitUntil(() => framesOf(server, Operation.Register).length === 3);
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      assert.equal(client.lineage, lineage);
      assert.deepEqual(framesOf(server, Operation.Register).map((frame) => {
        const body = registerCredentialsBody(frame);
        const username = readWireName(body, 0);
        return [username.value, readWireName(body, username.next).value];
      }), [['caller', 'first'], ['caller', 'first'], ['caller', 'second']]);
    } finally { client.destroy(); await changing?.catch(() => undefined); await server.close(); }
  });

  it('keeps another explicit identity after a delayed old password reply', async () => {
    let heldChange: (() => void) | undefined;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.ChangePassword) {
        heldChange = () => socket.write(provedReply(frame));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    const facade = new SimpleClient(client);
    let changing: Promise<unknown> | undefined;
    try {
      await facade.session.login(original);
      changing = facade.user.changePassword(passwordChange).catch((error: unknown) => error);
      await waitUntil(() => heldChange !== undefined);
      await facade.session.login({ username: 'other', password: 'own-secret' });
      heldChange!();
      assert.ok(await changing instanceof OperationUncertainError);
      for (const socket of server.sockets) socket.write(evictionFrame(EvictionReason.SessionError));
      await waitUntil(() => framesOf(server, Operation.Register).length === 3);
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      const recovered = registerCredentialsBody(framesOf(server, Operation.Register).at(-1)!);
      const username = readWireName(recovered, 0);
      assert.equal(username.value, 'other');
      assert.equal(readWireName(recovered, username.next).value, 'own-secret');
    } finally { client.destroy(); await changing; await server.close(); }
  });
});

describe('explicit sign-in ownership', () => {
  const caller = { username: 'caller', password: 'secret' };
  const isSignedOut = (error: unknown): boolean => error instanceof ResponseError && error.errorCode === UNAUTHENTICATED;

  for (const alreadyBound of [false, true]) {
    it(`uses explicit credentials after ${alreadyBound ? 'a bound identity' : 'an automatic register in flight'}`, async () => {
      let held: (() => void) | undefined;
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.Register && framesOf(server, Operation.Register).length === 1 && !alreadyBound) {
          held = () => singleNodeHandler(server.port)(frame, socket);
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        const earlier = client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)).catch((error: unknown) => error);
        if (alreadyBound) await earlier;
        else await waitUntil(() => held !== undefined);
        const pending = client.authenticate(caller);
        held?.();
        assert.equal(await pending, true);
        if (!alreadyBound) assert.ok(isSignedOut(await earlier), 'the earlier call crossed an explicit sign-in');
        assert.deepEqual(framesOf(server, Operation.Register).map((frame) => readWireName(registerCredentialsBody(frame), 0).value), ['iggy', 'caller']);
      } finally { held?.(); client.destroy(); await server.close(); }
    });
  }

  for (const kind of ['authenticate', 'password', 'token'] as const) {
    it(`withdraws remembered and configured fallback before ${kind} input validation`, async () => {
      let ended = false;
      const server = await startVsrServer((frame, socket) => {
        if (ended && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession) {
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), UNAUTHENTICATED));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      const facade = new SimpleClient(client);
      try {
        await client.sendCommand(LOGIN.code, LOGIN.serialize(caller));
        const before = client.lineage;
        await assert.rejects(kind === 'authenticate' ? client.authenticate({ username: '', password: 'secret' })
          : kind === 'password' ? facade.session.login({ username: '', password: 'secret' })
          : facade.session.loginWithToken({ token: '' }));
        assert.notEqual(client.lineage, before);
        ended = true;
        for (const socket of server.sockets) socket.write(evictionFrame(EvictionReason.SessionError));
        await waitUntil(() => !client.isAuthenticated);
        await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), isSignedOut);
        assert.equal(framesOf(server, Operation.Register).length, 1);
        await client.authenticate(caller);
        assert.equal(client.isAuthenticated, true);
      } finally { client.destroy(); await server.close(); }
    });
  }

  for (const failure of [INVALID_CREDENTIALS, 53, 54, 47, 'eviction', 'timeout', 'cancel', 'type error'] as const) {
    it(`withdraws explicit fallback after ${failure} and preserves its cause`, async (context) => {
      const cancellation = new Error('caller cancelled sign-in');
      const configuration = new TypeError('invalid transport configuration');
      const abort = new AbortController();
      let refuse = true;
      const server = await startVsrServer((frame, socket) => {
        if (refuse && frame[REQUEST_OFFSET.operation] === Operation.Register) {
          if (typeof failure === 'number') socket.write(replyFrame(frame, Operation.Register, Buffer.alloc(0), failure));
          else if (failure === 'eviction') socket.write(evictionFrame(EvictionReason.InvalidCredentials));
          else if (failure === 'cancel') abort.abort(cancellation);
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      const dial = failure === 'type error'
        ? context.mock.method(IggyConnection.prototype, 'connect', () => Promise.reject(configuration)) : undefined;
      try {
        const error = await client.sendCommand(LOGIN.code, LOGIN.serialize(caller),
          { deadline: Date.now() + 150, signal: abort.signal }).catch((error: unknown) => error);
        if (typeof failure === 'number') assert.ok(error instanceof ResponseError && error.errorCode === failure);
        else if (failure === 'eviction') assert.ok(error instanceof VsrEvictionError);
        else if (failure === 'timeout') assert.ok(error instanceof ResponseError &&
          error.errorCode === TRANSIENT_NOT_ACCEPTED);
        else assert.equal(error, failure === 'cancel' ? cancellation : configuration);
        dial?.mock.restore();
        refuse = false;
        await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), isSignedOut);
        assert.equal(framesOf(server, Operation.Register).length, failure === 'type error' ? 0 : 1);
        await client.authenticate(caller);
        assert.equal(client.isAuthenticated, true);
      } finally { dial?.mock.restore(); client.destroy(); await server.close(); }
    });
  }

  for (const automatic of [false, true]) {
    it(`fences old ${automatic ? 'automatic' : 'explicit'} and queued sign-ins after a newer validation failure`, async () => {
      let held: (() => void) | undefined;
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.Register && framesOf(server, Operation.Register).length === 1) {
          held = () => singleNodeHandler(server.port)(frame, socket);
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        const older = (automatic ? client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0))
          : client.sendCommand(LOGIN.code, LOGIN.serialize(caller))).catch((error: unknown) => error);
        await waitUntil(() => held !== undefined);
        const queued = client.sendCommand(LOGIN.code, LOGIN.serialize({ username: 'queued', password: 'secret' })).catch((error: unknown) => error);
        const invalid = client.authenticate({ username: '', password: '' }).catch((error: unknown) => error);
        held!();
        assert.ok(await invalid instanceof Error);
        assert.ok(isSignedOut(await older));
        assert.ok(isSignedOut(await queued));
        await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), isSignedOut);
        assert.equal(framesOf(server, Operation.Register).length, 1);
      } finally { held?.(); client.destroy(); await server.close(); }
    });
  }

  it('withdraws a queued explicit sign-in at its deadline before an older reply arrives', async () => {
    let held: (() => void) | undefined;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.Register && framesOf(server, Operation.Register).length === 1) {
        held = () => singleNodeHandler(server.port)(frame, socket);
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      const older = client.sendCommand(LOGIN.code, LOGIN.serialize(caller)).catch((error: unknown) => error);
      await waitUntil(() => held !== undefined);
      let failure: unknown;
      const queued = client.sendCommand(LOGIN.code, LOGIN.serialize(caller), { deadline: Date.now() + 50 })
        .catch((error: unknown) => { failure = error; });
      await waitUntil(() => failure !== undefined);
      assert.ok(failure instanceof ResponseError && failure.errorCode === TRANSIENT_NOT_ACCEPTED);
      held!();
      await queued;
      assert.ok(isSignedOut(await older));
      await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), isSignedOut);
      assert.equal(framesOf(server, Operation.Register).length, 1);
    } finally { held?.(); client.destroy(); await server.close(); }
  });

  for (const typeError of [false, true]) {
    it(`maps an automatic ${typeError ? 'configuration failure' : 'register eviction'} to 40 with its cause`, async (context) => {
      const configuration = new TypeError('invalid transport configuration');
      const server = await startVsrServer((_frame, socket) => socket.write(evictionFrame(EvictionReason.InvalidCredentials)));
      const client = new CommandResponseStream(vsrConfig(server.port));
      if (typeError) context.mock.method(IggyConnection.prototype, 'connect', () => Promise.reject(configuration));
      try {
        await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), (error: unknown) =>
          isSignedOut(error) && (typeError ? (error as Error).cause === configuration : (error as Error).cause instanceof VsrEvictionError));
        await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), isSignedOut);
        assert.equal(framesOf(server, Operation.Register).length, typeError ? 0 : 1);
      } finally { client.destroy(); await server.close(); }
    });
  }


  for (const failure of ['refusal', 'closed link', 'timeout', 'cancellation'] as const) {
    it(`discards an explicit session when its roster fails with ${failure}`, async () => {
      const abort = new AbortController();
      const cancellation = new Error('cancel after register');
      let failRoster = true;
      const server = await startVsrServer((frame, socket) => {
        if (failRoster && frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
          if (failure === 'refusal') socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), LIFECYCLE_BUSY));
          else if (failure === 'closed link') socket.destroy();
          else if (failure === 'cancellation') abort.abort(cancellation);
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        const error = await client.sendCommand(LOGIN.code, LOGIN.serialize(caller),
          { deadline: Date.now() + 100, signal: abort.signal }).catch((error: unknown) => error);
        if (failure === 'refusal') assert.ok(error instanceof ResponseError && error.errorCode === LIFECYCLE_BUSY);
        else if (failure === 'closed link') assert.ok(error instanceof Error && error.message === CLOSED_LINK);
        else if (failure === 'timeout') assert.ok(error instanceof ResponseError &&
          error.errorCode === TRANSIENT_NOT_ACCEPTED);
        else assert.equal(error, cancellation);
        assert.equal(client.isAuthenticated, false);
        await waitUntil(() => server.sockets.size === 0);
        failRoster = false;
        await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), isSignedOut);
        assert.equal(framesOf(server, Operation.Register).length, 1);
        assert.equal(countCommand(server, COMMAND_CODE.BindSession), 0);
        await client.authenticate(caller);
        assert.equal(framesOf(server, Operation.Register).length, 2);
        assert.equal(client.isAuthenticated, true);
      } finally { client.destroy(); await server.close(); }
    });
  }

  for (const step of ['roster 30', 'bind 40'] as const) {
    it(`keeps credentials and resets an automatic session when its ${step} fails`, async () => {
      let failedOnce = false;
      const server = await startVsrServer((frame, socket) => {
        const reserved = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (step === 'bind 40' && frame[REQUEST_OFFSET.operation] === Operation.Register) {
          const response = registerReplyBody();
          response.writeUInt32LE(IGGY_PROTOCOL_VERSION, 16);
          socket.write(replyFrame(frame, Operation.Register, response));
          return;
        }
        if (!failedOnce && step === 'roster 30' && reserved === COMMAND_CODE.GetClusterMetadata) {
          failedOnce = true;
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), STALE_CLIENT));
          return;
        }
        if (step === 'bind 40' && reserved === COMMAND_CODE.BindSession) {
          if (!failedOnce) {
            failedOnce = true;
            socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), UNAUTHENTICATED));
          } else {
            const response = registerReplyBody();
            response.writeUInt32LE(IGGY_PROTOCOL_VERSION, 16);
            socket.write(replyFrame(frame, Operation.NonReplicated, response.subarray(4)));
          }
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 15 });
      try {
        await assert.rejects(client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)));
        assert.equal(client.isAuthenticated, false);
        assert.equal(client.userId, undefined);
        await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
        assert.equal(client.isAuthenticated, true);
        assert.equal(framesOf(server, Operation.Register).length, 2);
      } finally { client.destroy(); await server.close(); }
    });
  }

  it('starts a third sign-in when the recovered session fails while recovery still reads the roster', async () => {
    let registers = 0;
    let primaryBinds = 0;
    let evictFirst = false;

    const cluster = await startPollCluster(
      (frame, socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.BindSession) return false;
        primaryBinds += 1;
        const response = registerReplyBody();
        response.writeUInt32LE(IGGY_PROTOCOL_VERSION, 16);
        socket.write(replyFrame(frame, Operation.NonReplicated, response.subarray(4)));
        return true;
      },
      (frame, socket) => {
        const op = frame[REQUEST_OFFSET.operation];
        const reserved = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (op === Operation.Register) {
          registers += 1;
          const response = registerReplyBody();
          response.writeUInt32LE(IGGY_PROTOCOL_VERSION, 16);
          socket.write(replyFrame(frame, Operation.Register, response));
          return true;
        }
        if (reserved === COMMAND_CODE.BindSession) {
          const response = registerReplyBody();
          response.writeUInt32LE(IGGY_PROTOCOL_VERSION, 16);
          socket.write(replyFrame(frame, Operation.NonReplicated, response.subarray(4)));
          return true;
        }
        if (registers === 2 && reserved === COMMAND_CODE.GetClusterMetadata) {
          // End session #2 while recoveryPromise is still reading its roster.
          socket.write(evictionFrame(EvictionReason.SessionError));
          return true;
        }
        if (evictFirst && reserved === COMMAND_CODE.GetStats) {
          evictFirst = false;
          socket.write(evictionFrame(EvictionReason.SessionError));
          return true;
        }
        return false;
      },
      'TCP',
      { heartbeatInterval: 0, reconnect: { enabled: true, interval: 10, maxRetries: 2 } }
    );
    try {
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      await waitUntil(() => primaryBinds === 1);
      evictFirst = true;
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0)), VsrEvictionError);
      await waitUntil(() => registers >= 3 && primaryBinds >= 2);
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0), { replica: 7, deadline: Date.now() + 1_000 });
    } finally {
      await cluster.close();
    }
  });

  for (const mode of ['logout', 'refused login', 'accepted login'] as const) {
    it(`does not send a call under the old session during a ${mode}`, async () => {
      let heldLogout: (() => void) | undefined;
      let nextSession = 0n;
      const sendSessions: bigint[] = [];
      const server = await startVsrServer((frame, socket) => {
        const op = frame[REQUEST_OFFSET.operation];
        if (op === Operation.Register) {
          if (mode === 'refused login' && nextSession >= 1n) {
            socket.write(replyFrame(frame, Operation.Register, Buffer.alloc(0), INVALID_CREDENTIALS));
            return;
          }
          nextSession += 1n;
          const body = registerReplyBody();
          body.writeBigUInt64LE(nextSession, 8);
          socket.write(replyFrame(frame, Operation.Register, body));
          return;
        }
        if (op === Operation.SendMessages) {
          sendSessions.push(frame.readBigUInt64LE(REQUEST_OFFSET.session));
          socket.write(provedReply(frame));
          return;
        }
        if (op === Operation.Logout) {
          heldLogout = () => socket.write(replyFrame(frame, Operation.Logout));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
        assert.deepEqual(sendSessions, [1n]);
        const transition = mode === 'logout'
          ? client.sendCommand(LOGOUT.code, LOGOUT.serialize())
          : client.authenticate(caller).catch((error: unknown) => error);
        await waitUntil(() => heldLogout !== undefined);
        const concurrent = client.sendCommand(COMMAND_CODE.SendMessages, explicitSend)
          .then(() => 'resolved', (error: unknown) => error);
        // Give the concurrent call a chance to sneak out before releasing logout.
        await new Promise<void>((resolve) => setImmediate(resolve));
        assert.deepEqual(sendSessions, [1n]);
        heldLogout!();
        await transition;
        const result = await concurrent;
        if (mode === 'accepted login') {
          assert.equal(result, 'resolved');
          assert.deepEqual(sendSessions, [1n, 2n]);
        } else {
          assert.ok(isSignedOut(result), String(result));
          assert.deepEqual(sendSessions, [1n]);
        }
      } finally {
        heldLogout?.();
        client.destroy();
        await server.close();
      }
    });
  }

  for (const first of ['logout', 'login'] as const) {
    it(`succeeds when login overtakes a ${first} while a second node reconnects`, async () => {
      let heldLogout: (() => void) | undefined;
      let logouts = 0;
      let endedSession: bigint | undefined;
      let currentSession = 0n;
      const cluster = await startPollCluster(
        (frame, socket) => {
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.BindSession) return false;
          if (endedSession !== undefined && endedSession === currentSession) {
            socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), UNAUTHENTICATED));
            return true;
          }
          const body = registerReplyBody();
          body.writeBigUInt64LE(currentSession, 8);
          socket.write(replyFrame(frame, Operation.NonReplicated, body.subarray(4)));
          return true;
        },
        (frame, socket) => {
          const op = frame[REQUEST_OFFSET.operation];
          if (op === Operation.Register) {
            currentSession += 1n;
            const body = registerReplyBody();
            body.writeBigUInt64LE(currentSession, 8);
            socket.write(replyFrame(frame, Operation.Register, body));
            return true;
          }
          if (op === Operation.Logout) {
            logouts += 1;
            const reply = () => {
              endedSession = currentSession;
              socket.write(replyFrame(frame, Operation.Logout));
            };
            if (logouts === 1) {
              heldLogout = reply;
              return true;
            }
            // A second logout on an already ended session fails with 40 on a real server.
            if (endedSession === currentSession) {
              socket.write(replyFrame(frame, Operation.Logout, Buffer.alloc(0), UNAUTHENTICATED));
              return true;
            }
            reply();
            return true;
          }
          return false;
        },
        'TCP',
        { heartbeatInterval: 0, reconnect: { enabled: true, interval: 1, maxRetries: 4 } }
      );
      try {
        await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
        await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
        const firstCall = first === 'logout'
          ? cluster.client.sendCommand(LOGOUT.code, LOGOUT.serialize()).catch((error: unknown) => error)
          : cluster.client.authenticate({ username: 'other', password: 'secret' }).catch((error: unknown) => error);
        await waitUntil(() => heldLogout !== undefined);
        const secondLogin = cluster.client.authenticate(caller);
        // Drop the primary link as the first logout confirms so its redial hits 40 if the session stays alive.
        heldLogout!();
        for (const socket of cluster.primary.sockets) socket.destroy();
        await firstCall;
        assert.equal(await secondLogin, true);
        assert.equal(logouts, 1);
        assert.equal(cluster.client.isAuthenticated, true);
      } finally {
        heldLogout?.();
        await cluster.close();
      }
    });
  }

  it('exposes lineage without allowing callers to rewrite it', () => {
    const client = new CommandResponseStream(vsrConfig(1));
    try {
      const lineage = client.lineage;
      assert.equal(Reflect.set(client, 'lineage', lineage + 10), false);
      assert.equal(client.lineage, lineage);
    } finally { client.destroy(); }
  });
});

describe('replacement incarnation lane ownership', () => {
  it('orders an 88 restart against later writes in its replacement incarnation', async () => {
    let incarnation = 1n;
    let held: (() => void) | undefined;
    let refused: (() => void) | undefined;
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(incarnation, incarnation, 0)));
      } else if (frame[REQUEST_OFFSET.operation] === Operation.SendMessages) {
        const count = framesOf(server, Operation.SendMessages).length;
        if (count === 1) {
          incarnation = 2n;
          refused = () => socket.write(replyFrame(frame, Operation.SendMessages, Buffer.alloc(0), LIFECYCLE_BUSY));
        } else if (count === 2) held = () => socket.write(provedReply(frame));
        else socket.write(provedReply(frame));
      } else singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      const first = client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      void first.catch(() => undefined);
      await waitUntil(() => refused !== undefined);
      await client.sendCommand(COMMAND_CODE.GetPartitionRoute, serializePartitionRoute(1, 2, 3));
      refused!();
      await waitUntil(() => held !== undefined);
      const later = client.sendCommand(COMMAND_CODE.SendMessages, explicitSend);
      void later.catch(() => undefined);
      // This read reaches the same link after the later write has entered admission.
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      assert.equal(framesOf(server, Operation.SendMessages).length, 2);
      held!();
      await Promise.all([first, later]);
      assert.deepEqual(framesOf(server, Operation.SendMessages).map((frame) => stampedContext(frame).incarnation), [1n, 2n, 2n]);
    } finally { refused?.(); held?.(); client.destroy(); await server.close(); }
  });
});

/** The base offset follows the partition id in a batch header. */
const BATCH_BASE_OFFSET_AT = 8;

/** Where the fields of a fetch body start, after the consumer kind and the consumer, stream and topic ids. */
const fetchFieldsAt = (body: Buffer): number => {
  let at = 1;
  // An identifier holds its kind, its length and its value.
  for (let identifier = 0; identifier < 3; identifier += 1) at += 2 + body[at + 1];
  return at;
};

/** The byte limit and the targets of a fetch frame. */
const fetchOf = (frame: Buffer) => {
  const body = frame.subarray(HEADER_SIZE);
  const fieldsAt = fetchFieldsAt(body);
  const targetsAt = fieldsAt + FETCH_MESSAGES_FIELDS_SIZE;
  return {
    maxBytes: body.readUInt32LE(fieldsAt + FETCH_MESSAGES_FIELD.maxBytes),
    targets: Array.from({ length: body.readUInt32LE(fieldsAt + FETCH_MESSAGES_FIELD.targetsCount) }, (_, index) => {
      const target = body.subarray(targetsAt + index * FETCH_TARGET_SIZE);
      return {
        partitionId: target.readUInt32LE(FETCH_TARGET_FIELD.partitionId),
        kind: target[FETCH_TARGET_FIELD.kind],
        value: target.readBigUInt64LE(FETCH_TARGET_FIELD.value),
        maxBytes: target.readUInt32LE(FETCH_TARGET_FIELD.maxBytes),
        incarnation: target.readBigUInt64LE(FETCH_TARGET_FIELD.incarnation),
        ownerGeneration: target.readBigUInt64LE(FETCH_TARGET_FIELD.ownerGeneration)
      };
    })
  };
};

/** A section of a fetch reply: `count` messages from `offset` on, or a refusal with `status`. */
type ReplySection = {
  partitionId: number, status?: number, offset?: bigint, count?: number, context?: PartitionContext,
  /** The messages in the records, when they do not match the count of the table. */
  recorded?: number
};

/** The body of a fetch reply with `sections`. */
const fetchReplyBody = (...sections: ReplySection[]): Buffer => {
  const records = sections.map(({ offset = 0n, count = 0, recorded = count }) => {
    if (recorded === 0) return Buffer.alloc(0);
    const batch = encodeMessagesBatch(Array.from({ length: recorded }, (_, index) => ({
      id: u128ToBuf(BigInt(index + 1)), payload: Buffer.from('fetched'), userHeaders: Buffer.alloc(0), originTimestamp: 0n
    })));
    batch.writeBigUInt64LE(offset, BATCH_BASE_OFFSET_AT);
    return batch;
  });
  const head = Buffer.alloc(fetchReplyHeadSize(sections.length));
  head.writeUInt32LE(sections.length, 0);
  sections.forEach(({ partitionId, status = 0, offset = 0n, count = 0, context }, index) => {
    const at = fetchReplyHeadSize(index);
    head.writeUInt32LE(partitionId, at + FETCH_SECTION_FIELD.partitionId);
    head.writeUInt32LE(status, at + FETCH_SECTION_FIELD.status);
    head.writeUInt32LE(count, at + FETCH_SECTION_FIELD.messagesCount);
    if (context) {
      head.writeBigUInt64LE(context.incarnation, at + FETCH_SECTION_FIELD.context);
      head.writeBigUInt64LE(context.ownerGeneration, at + FETCH_SECTION_FIELD.context + 8);
      head.writeBigUInt64LE(context.metadataOp, at + FETCH_SECTION_FIELD.context + 16);
    }
    head.writeBigUInt64LE(offset + BigInt(count), at + FETCH_SECTION_FIELD.nextOffset);
    head.writeUInt32LE(records[index].length, at + FETCH_SECTION_FIELD.recordsLength);
  });
  return Buffer.concat([head, ...records]);
};

/** The body of a sync reply: the group generation and the partitions of the member. */
const assignmentBody = (generation: bigint, partitions: number[]): Buffer => {
  const body = Buffer.alloc(12 + 4 * partitions.length);
  body.writeBigUInt64LE(generation, 0);
  body.writeUInt32LE(partitions.length, 8);
  partitions.forEach((partition, index) => body.writeUInt32LE(partition, 12 + 4 * index));
  return body;
};

describe('consumer stream', () => {
  const POLLED_PARTITION = 3;
  const streamConfig = (port: number): ClientConfig => ({
    ...vsrConfig(port), heartbeatInterval: 20, reconnect: { enabled: true, interval: 10, maxRetries: 2 }
  });
  const pollRequest = {
    streamId: 1, topicId: 2, pollingStrategy: PollingStrategy.Next, count: 1, pollingRetryInterval: 10,
    endOnLastOffset: true
  };
  /**
   * The context of each read that the server serves. A reply with a zero context is the one of a server that could not
   * serve the read, and it ends no stream.
   */
  const SECTION_CONTEXT = { incarnation: 3n, ownerGeneration: 9n, metadataOp: 12n };

  /** The head of a served poll reply with its partition, current offset and message count, under `SECTION_CONTEXT`. */
  const pollHead = (partition: number, offset: bigint, count: number): Buffer => {
    const head = Buffer.alloc(40);
    head.writeUInt32LE(partition, 0);
    head.writeBigUInt64LE(offset, 4);
    head.writeUInt32LE(count, 12);
    head.writeBigUInt64LE(SECTION_CONTEXT.incarnation, 16);
    head.writeBigUInt64LE(SECTION_CONTEXT.ownerGeneration, 24);
    head.writeBigUInt64LE(SECTION_CONTEXT.metadataOp, 32);
    return head;
  };
  const emptyPoll = (frame: Buffer): Buffer =>
    replyFrame(frame, Operation.NonReplicated, pollHead(POLLED_PARTITION, 0n, 0));

  /** The reads of a stream: the polls of a single stream and the fetches of a group stream. */
  const READ_CODES = new Set<number>([COMMAND_CODE.PollMessagesDeferred, COMMAND_CODE.FetchMessages]);
  const isRead = (frame: Buffer): boolean => READ_CODES.has(frame.readUInt32LE(REQUEST_OFFSET.reserved));
  // A group stream hands out only the sections with messages, so an empty
  // fetch gives it nothing to hand out.
  const emptyRead = (frame: Buffer): Buffer =>
    frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.FetchMessages
      ? replyFrame(frame, Operation.NonReplicated,
        fetchReplyBody({ partitionId: POLLED_PARTITION, context: SECTION_CONTEXT }))
      : emptyPoll(frame);

  /** Group 1, whose only member owns the partitions that `assigned` returns at each sync. */
  const groupHandlerOf = (assigned: () => number[]) => (frame: Buffer, socket: Socket): boolean => {
    const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
    if (frame[REQUEST_OFFSET.operation] === Operation.JoinConsumerGroup) {
      socket.write(replyFrame(frame, Operation.JoinConsumerGroup, metadataResult(0)));
    } else if (code === COMMAND_CODE.GetGroup) {
      const group = Buffer.alloc(13);
      group.writeUInt32LE(1, 0);
      socket.write(replyFrame(frame, Operation.NonReplicated, group));
    } else if (code === COMMAND_CODE.SyncGroup) {
      socket.write(replyFrame(frame, Operation.NonReplicated, assignmentBody(1n, assigned())));
    } else return false;
    return true;
  };
  const groupHandler = groupHandlerOf(() => [POLLED_PARTITION]);

  /** Collects what a stream yields. The returned wait fails on the error that ended it. */
  const consume = (stream: Readable): () => Promise<unknown[]> => {
    const polled: unknown[] = [];
    let ended = false;
    let failed: unknown;
    stream.on('data', (response) => polled.push(response));
    stream.once('end', () => { ended = true; });
    stream.once('error', (error) => { failed = error; });
    return async () => {
      await waitUntil(() => ended || failed !== undefined);
      assert.ifError(failed);
      return polled;
    };
  };

  const closeAll = async (servers: VsrTestServer[], ...streams: (Readable | undefined)[]): Promise<void> => {
    for (const stream of streams) {
      if (!stream) continue;
      if (stream.listenerCount('error') === 0) stream.on('error', () => undefined);
      stream.destroy();
    }
    for (const server of servers)
      for (const socket of server.sockets) socket.destroy();
    await Promise.all(servers.map((server) => server.close()));
    await Promise.all(streams.map((stream) =>
      !stream || stream.closed ? Promise.resolve() : new Promise<void>((resolve) => stream.once('close', () => resolve()))));
  };


  it('keeps polling after a repairable bootstrap bind loses its socket', async (context) => {
    const refusals = pollRefusals(context);
    let binds = 0;
    let polls = 0;
    let rosters = 0;
    const server = await startVsrServer((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        socket.write(replyFrame(frame, Operation.NonReplicated, metadataBody([{ port: ++rosters === 1 ? 0 : server.port, replicaId: 0, role: 0 }])));
      } else if (code === COMMAND_CODE.BindSession && ++binds === 1) socket.destroy();
      else if (isRead(frame)) {
        polls += 1;
        socket.write(emptyRead(frame));
      } else singleNodeHandler(server.port)(frame, socket);
    });
    let stream: Readable | undefined;
    try {
      stream = await singleConsumerStream({ ...streamConfig(server.port), reconnect: { enabled: true, interval: 1, maxRetries: 0 } })(
        { ...pollRequest, partitionId: POLLED_PARTITION });
      // Empty roster retains only bootstrap. The next poll must dial and bind it.
      for (const socket of server.sockets) socket.destroy();
      await waitUntil(() => server.sockets.size === 0);
      assert.equal((await consume(stream)()).length, 0);
      assert.equal(polls, 1);
      assert.equal(binds, 2);
      assert.ok(refusals.some((error) => error instanceof Error && error.message === CLOSED_LINK));
      assert.equal(framesOf(server, Operation.Register).length, 1);
    } finally { await closeAll([server], stream); }
  });

  // A budget far shorter than the heartbeat interval lets every link use it up
  // before a heartbeat restarts one.
  const outageConfig = (port: number): ClientConfig => ({
    ...streamConfig(port), reconnect: { enabled: true, interval: 1, maxRetries: 1 }
  });

  /** Records each error that a read, or the grouping of a fetch, returns to the stream. */
  const pollRefusals = (context: TestContext): unknown[] => {
    const refusals: unknown[] = [];
    const record = <T>(pending: Promise<T>): Promise<T> => {
      void pending.catch((error: unknown) => { refusals.push(error); });
      return pending;
    };
    const sendCommand = CommandResponseStream.prototype.sendCommand;
    context.mock.method(CommandResponseStream.prototype, 'sendCommand',
      function (this: CommandResponseStream, ...args: Parameters<typeof sendCommand>) {
        const pending = sendCommand.apply(this, args);
        return READ_CODES.has(args[0]) ? record(pending) : pending;
      });
    const readinessGroups = CommandResponseStream.prototype.readinessGroups;
    context.mock.method(CommandResponseStream.prototype, 'readinessGroups',
      function (this: CommandResponseStream, ...args: Parameters<typeof readinessGroups>) {
        return record(readinessGroups.apply(this, args));
      });
    return refusals;
  };

  /** A cluster whose replicas all stop listening at the first route lookup, until `reopen`. */
  const startOutageCluster = async () => {
    let outage = false;
    const cluster = await startPollCluster((frame, socket) => {
      if (!isRead(frame)) return false;
      socket.write(emptyRead(frame));
      return true;
    }, (frame, socket) => {
      if (outage || frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute)
        return groupHandler(frame, socket);
      // A poll without a route asks for any ready link, so it sees every link out of budget.
      outage = true;
      for (const server of [cluster.coordinator, cluster.primary]) {
        void server.close();
        for (const link of server.sockets) link.destroy();
      }
      return true;
    });
    return cluster;
  };

  for (const group of [false, true]) {
    for (const failure of ['a stale client refusal', 'a lost poll reply', 'a primary link lost past the poll deadline'] as const) {
      it(`keeps a ${group ? 'group' : 'single'} consumer polling after ${failure}`, async () => {
        const lostPrimary = failure === 'a primary link lost past the poll deadline';
        let primaryDown = lostPrimary;
        let polls = 0;
        const third = await startVsrServer((frame, socket) => singleNodeHandler(third.port)(frame, socket));
        const cluster = await startPollCluster((frame, socket) => {
          const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
          if (primaryDown && code === COMMAND_CODE.BindSession) {
            socket.destroy();
            return true;
          }
          if (!isRead(frame)) return false;
          polls += 1;
          if (polls > 1 || lostPrimary) socket.write(emptyRead(frame));
          else if (failure === 'a lost poll reply') socket.destroy();
          else socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), STALE_CLIENT));
          return true;
        }, (frame, socket) => {
          if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata)
            return groupHandler(frame, socket);
          socket.write(replyFrame(frame, Operation.NonReplicated,
            threeNodeMetadataBody(cluster.coordinator.port, cluster.primary.port, third.port)));
          return true;
        });
        const realNow = Date.now;
        let clockOffset = 0;
        Date.now = () => realNow() + clockOffset;
        let stream: Readable | undefined;
        try {
          const config = streamConfig(cluster.coordinator.port);
          stream = group
            ? await groupConsumerStream(config)({ ...pollRequest, groupName: 'group' })
            : await singleConsumerStream(config)({ ...pollRequest, partitionId: POLLED_PARTITION });
          const ended = consume(stream);
          if (primaryDown) {
            // The poll retries its route while the primary link is down, until its deadline passes.
            await waitUntil(() => countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute) >= 2);
            clockOffset = OPERATION_TIMEOUT_MS;
            primaryDown = false;
          }
          assert.equal((await ended()).length, 0);
          assert.equal(polls, lostPrimary ? 1 : 2);
          const registers = framesOf(cluster.coordinator, Operation.Register);
          const binds = cluster.primary.frames.filter((frame) =>
            frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession);
          assert.equal(registers.length, 1);
          assert.ok(binds.length >= 2);
          for (const bind of binds) assertSharedBinding(registers[0], bind);
          await waitUntil(() => [cluster.coordinator, cluster.primary, third].every((server) => server.sockets.size === 0));
        } finally {
          Date.now = realNow;
          cluster.client.destroy();
          await closeAll([cluster.coordinator, cluster.primary, third], stream);
        }
      });
    }
  }

  it('keeps a single consumer polling after its session ends and the client signs in again', async () => {
    let polls = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (!isRead(frame)) return false;
      polls += 1;
      socket.write(polls > 1 ? emptyRead(frame) : evictionFrame(EvictionReason.SessionError));
      return true;
    });
    let stream: Readable | undefined;
    try {
      stream = await singleConsumerStream(streamConfig(cluster.coordinator.port))(
        { ...pollRequest, partitionId: POLLED_PARTITION });
      assert.equal((await consume(stream)()).length, 0);
      assert.equal(polls, 2);
      assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 2);
    } finally {
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  for (const group of [false, true]) {
    it(`keeps a ${group ? 'group' : 'single'} consumer polling through an outage longer than every link budget`, async (context) => {
      const refusals = pollRefusals(context);
      const cluster = await startOutageCluster();
      let stream: Readable | undefined;
      try {
        const config = outageConfig(cluster.coordinator.port);
        stream = group
          ? await groupConsumerStream(config)({ ...pollRequest, groupName: 'group' })
          : await singleConsumerStream(config)({ ...pollRequest, partitionId: POLLED_PARTITION });
        const ended = consume(stream);
        await waitUntil(() => refusals.length > 0);
        await cluster.coordinator.reopen();
        // The coordinator comes back first, so that it answers the route lookup.
        await waitUntil(() => stream!.destroyed || countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute) >= 2);
        await cluster.primary.reopen();
        assert.equal((await ended()).length, 0);
        assert.equal(framesOf(cluster.coordinator, Operation.Register).length, 1);
        for (const refusal of refusals) assert.ok(refusal instanceof NotConnectedError, String(refusal));
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });
  }

  for (const [setting, overrides] of [
    ['reconnection is disabled', { reconnect: { enabled: false, interval: 1, maxRetries: 0 } }],
    ['heartbeats are disabled', { heartbeatInterval: 0 }]
  ] as const) {
    it(`ends a consumer stream after an outage when ${setting}`, async () => {
      const cluster = await startOutageCluster();
      let stream: Readable | undefined;
      try {
        stream = await singleConsumerStream({ ...outageConfig(cluster.coordinator.port), ...overrides })(
          { ...pollRequest, partitionId: POLLED_PARTITION });
        stream.on('error', () => undefined).resume();
        await waitUntil(() => stream!.destroyed);
        // The client never restarts these links, so the stream must not wait for them.
        assert.ok(stream.errored && !(stream.errored instanceof NotConnectedError), String(stream.errored));
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });
  }

  it('keeps a single consumer polling while its session ends and no replica accepts a dial', async (context) => {
    const refusals = pollRefusals(context);
    let polls = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (!isRead(frame)) return false;
      polls += 1;
      if (polls > 1) {
        socket.write(emptyRead(frame));
        return true;
      }
      // The client drops every link when its session ends, so the new sign-in has to dial.
      void cluster.coordinator.close();
      void cluster.primary.close();
      socket.write(evictionFrame(EvictionReason.SessionError));
      return true;
    });
    let stream: Readable | undefined;
    try {
      stream = await singleConsumerStream(outageConfig(cluster.coordinator.port))(
        { ...pollRequest, partitionId: POLLED_PARTITION });
      const ended = consume(stream);
      await waitUntil(() => refusals.length >= 2);
      await cluster.coordinator.reopen();
      // The coordinator comes back first, so that it answers the sign-in.
      await waitUntil(() => stream!.destroyed || framesOf(cluster.coordinator, Operation.Register).length === 2);
      await cluster.primary.reopen();
      assert.equal((await ended()).length, 0);
      assert.equal(polls, 2);
      assert.ok(refusals[0] instanceof ResponseError && refusals[0].errorCode === TRANSIENT_NOT_COMMITTED,
        String(refusals[0]));
      for (const refusal of refusals.slice(1)) assert.ok(refusal instanceof NotConnectedError, String(refusal));
    } finally {
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  for (const group of [false, true]) {
    const kind = group ? 'group' : 'single';
    const openStream = (config: ClientConfig): Promise<Readable> => group
      ? groupConsumerStream(config)({ ...pollRequest, groupName: 'group' })
      : singleConsumerStream(config)({ ...pollRequest, partitionId: POLLED_PARTITION });

    it(`rejects a ${kind} consumer stream at creation and releases its client when no replica accepts a dial`, async (context) => {
      const unreachable = await startVsrServer(() => undefined);
      await unreachable.close();
      const destroys = context.mock.method(CommandResponseStream.prototype, 'destroy');
      const dials = context.mock.method(IggyConnection.prototype, 'connect');
      await assert.rejects(openStream(outageConfig(unreachable.port)), NotConnectedError);
      assert.equal(destroys.mock.callCount(), 1);
      const settled = dials.mock.callCount();
      await new Promise<void>((resolve) => setTimeout(resolve, 50));
      assert.equal(dials.mock.callCount(), settled);
    });

    it(`rejects a ${kind} consumer stream with the last dial error when its sign-in deadline ends the dials`, async (context) => {
      const unreachable = await startVsrServer(() => undefined);
      await unreachable.close();
      const dials = context.mock.method(IggyConnection.prototype, 'connect');
      context.mock.timers.enable({ apis: ['Date', 'setTimeout'] });
      try {
        // The default retry budget outlasts the sign-in deadline.
        const outcome = openStream({ ...vsrConfig(unreachable.port), reconnect: undefined })
          .then(() => 'resolved', (error: unknown) => error);
        await waitUntilUnmocked(() => dials.mock.callCount() > 0);
        await dials.mock.calls[0].result?.catch(() => undefined);
        await new Promise<void>((resolve) => setImmediate(resolve));
        context.mock.timers.tick(OPERATION_TIMEOUT_MS);
        const error = await outcome;
        assert.ok(error instanceof NotConnectedError &&
          (error.cause as NodeJS.ErrnoException).code === 'ECONNREFUSED', String(error));
      } finally { context.mock.timers.reset(); }
    });

    it(`rejects a ${kind} consumer stream with its refused sign-in and releases its client`, async (context) => {
      const server = await startVsrServer((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.Register)
          socket.write(evictionFrame(EvictionReason.InvalidCredentials));
        else singleNodeHandler(server.port)(frame, socket);
      });
      const destroys = context.mock.method(CommandResponseStream.prototype, 'destroy');
      try {
        await assert.rejects(openStream(outageConfig(server.port)), (error: unknown) =>
          error instanceof VsrEvictionError && error.errorCode === INVALID_CREDENTIALS);
        assert.equal(destroys.mock.callCount(), 1);
        assert.equal(framesOf(server, Operation.Register).length, 1);
      } finally {
        await closeAll([server]);
      }
    });

    it(`ends a ${kind} consumer stream at its first retry when the server refuses its next sign-in with 40`, async () => {
      let registers = 0;
      const cluster = await startPollCluster((frame, socket) => {
        if (!isRead(frame)) return false;
        socket.write(evictionFrame(EvictionReason.SessionError));
        return true;
      }, (frame, socket) => {
        // The user became inactive after the stream signed in.
        if (frame[REQUEST_OFFSET.operation] !== Operation.Register || ++registers === 1)
          return groupHandler(frame, socket);
        socket.write(evictionFrame(EvictionReason.UserInactive));
        return true;
      });
      let stream: Readable | undefined;
      try {
        stream = await openStream(streamConfig(cluster.coordinator.port));
        stream.on('error', () => undefined).resume();
        await waitUntil(() => stream!.destroyed);
        assert.ok(stream.errored instanceof VsrEvictionError && stream.errored.errorCode === UNAUTHENTICATED &&
          stream.errored.reason === EvictionReason.UserInactive, String(stream.errored));
        // The first sign-in, the recovery, the sign-in of the retry and the one that the retry waits for.
        assert.ok(registers <= 4, `${registers} sign-ins`);
        await waitUntil(() => cluster.coordinator.sockets.size === 0 && cluster.primary.sockets.size === 0);
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });

    it(`releases the client of a ${kind} consumer stream destroyed while its retry waits for a sign-in`, async (context) => {
      const calls = context.mock.method(CommandResponseStream.prototype, 'sendCommand');
      // The retry of a reader starts with the route lookup of its next read.
      const lookups = context.mock.method(CommandResponseStream.prototype, 'readinessGroups');
      let callsBeforeRetry = Number.POSITIVE_INFINITY;
      let registers = 0;
      const cluster = await startPollCluster((frame, socket) => {
        if (!isRead(frame)) return false;
        callsBeforeRetry = calls.mock.callCount();
        socket.write(evictionFrame(EvictionReason.SessionError));
        return true;
      }, (frame, socket) => {
        // The sign-in that recovers the session never ends.
        if (frame[REQUEST_OFFSET.operation] === Operation.Register && ++registers > 1) return true;
        return groupHandler(frame, socket);
      });
      let stream: Readable | undefined;
      try {
        stream = await openStream(streamConfig(cluster.coordinator.port));
        stream.on('error', () => undefined).resume();
        await waitUntil(() => calls.mock.callCount() > callsBeforeRetry || lookups.mock.callCount() >= 2);
        stream.destroy();
        await waitUntil(() => cluster.coordinator.sockets.size === 0 && cluster.primary.sockets.size === 0);
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });
  }

  it('rejects a group consumer stream with its refused join and releases its signed-in client', async () => {
    const cluster = await startPollCluster(undefined, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetGroup) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), UNAUTHORIZED));
      return true;
    });
    try {
      await assert.rejects(groupConsumerStream(streamConfig(cluster.coordinator.port))({ ...pollRequest, groupName: 'group' }),
        (error: unknown) => error instanceof ResponseError && error.errorCode === UNAUTHORIZED);
      await waitUntil(() => cluster.coordinator.sockets.size === 0 && cluster.primary.sockets.size === 0);
    } finally {
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary]);
    }
  });

  it('stops polling and releases its client when a retrying stream is destroyed', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (!isRead(frame)) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), STALE_CLIENT));
      return true;
    });
    const stream = await singleConsumerStream(streamConfig(cluster.coordinator.port))(
      { ...pollRequest, partitionId: POLLED_PARTITION });
    let failed: unknown;
    stream.once('error', (error) => { failed = error; });
    try {
      stream.resume();
      await waitUntil(() => failed !== undefined || cluster.primary.frames.filter(isRead).length >= 2);
      assert.ifError(failed);
      stream.destroy();
      await waitUntil(() => cluster.coordinator.sockets.size === 0 && cluster.primary.sockets.size === 0);
    } finally {
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  it('releases the client of a stream destroyed during a poll whose session then ends', async () => {
    let polled: Socket | undefined;
    let registers = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (!isRead(frame)) return false;
      polled = socket;
      return true;
    }, (frame) => {
      // The sign-in that recovers the session never ends.
      return frame[REQUEST_OFFSET.operation] === Operation.Register && ++registers > 1;
    });
    let stream: Readable | undefined;
    try {
      // A poll without progress outlives the end of its session, and the stream then waits for a sign-in.
      stream = await singleConsumerStream(streamConfig(cluster.coordinator.port))({ ...pollRequest,
        partitionId: POLLED_PARTITION, pollingStrategy: PollingStrategy.First, autocommit: false });
      stream.on('error', () => undefined).resume();
      await waitUntil(() => polled !== undefined);
      stream.destroy();
      polled!.write(evictionFrame(EvictionReason.SessionError));
      await waitUntil(() => cluster.coordinator.sockets.size === 0 && cluster.primary.sockets.size === 0);
    } finally {
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  it('reads again after a read that the server refuses for its deferred capacity',
    async () => {
      const requests: bigint[] = [];
      const server = await startVsrServer((frame, socket) => {
        if (!isRead(frame)) {
          singleNodeHandler(server.port)(frame, socket);
          return;
        }
        requests.push(frame.readBigUInt64LE(REQUEST_OFFSET.request));
        socket.write(requests.length === 1
          ? replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), DEFERRED_POLL_CAPACITY_EXCEEDED)
          : emptyRead(frame));
      });
      let stream: Readable | undefined;
      try {
        stream = await singleConsumerStream(streamConfig(server.port))({
          ...pollRequest, partitionId: POLLED_PARTITION, pollOptions: { maxWait: 0 }
        });
        assert.equal((await consume(stream)()).length, 0);
        assert.equal(requests.length, 2);
      } finally { await closeAll([server], stream); }
    });

  it('cancels its parked read on the server when the stream is destroyed', async () => {
    let parked: Buffer | undefined;
    const server = await startVsrServer((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (isRead(frame)) parked = frame;
      // A cancelled committing read answers once, here with nothing stored.
      else if (code === COMMAND_CODE.CancelDeferredRequest && parked)
        socket.write(replyFrame(parked, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED));
      else if (code !== COMMAND_CODE.CancelDeferredRequest) singleNodeHandler(server.port)(frame, socket);
    });
    let stream: Readable | undefined;
    try {
      stream = await singleConsumerStream(streamConfig(server.port))({
        ...pollRequest, partitionId: POLLED_PARTITION, pollOptions: { maxWait: 10_000, requestTimeout: 11_000 }
      });
      stream.resume();
      await waitUntil(() => parked !== undefined);
      stream.destroy();
      await waitUntil(() => countCommand(server, COMMAND_CODE.CancelDeferredRequest) === 1);
      const cancellation = server.frames.find((frame) =>
        frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.CancelDeferredRequest)!;
      assert.equal(cancellation.readBigUInt64LE(REQUEST_OFFSET.request), parked!.readBigUInt64LE(REQUEST_OFFSET.request));
      await waitUntil(() => server.sockets.size === 0);
    } finally { await closeAll([server], stream); }
  });

  for (const [leave, status] of [['an accepted', 0], ['a refused', UNAUTHORIZED]] as const) {
    it(`leaves its group and releases its client when a group stream with ${leave} leave is destroyed`, async () => {
      const cluster = await startPollCluster((frame, socket) => {
        if (!isRead(frame)) return false;
        socket.write(emptyRead(frame));
        return true;
      }, (frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] !== Operation.LeaveConsumerGroup) return groupHandler(frame, socket);
        socket.write(replyFrame(frame, Operation.LeaveConsumerGroup, metadataResult(status)));
        return true;
      });
      let stream: Readable | undefined;
      try {
        stream = await groupConsumerStream(streamConfig(cluster.coordinator.port))(
          { ...pollRequest, groupName: 'group', endOnLastOffset: false });
        stream.resume();
        await waitUntil(() => cluster.primary.frames.some(isRead));
        stream.destroy();
        await waitUntil(() => cluster.coordinator.sockets.size === 0 && cluster.primary.sockets.size === 0);
        const leaves = framesOf(cluster.coordinator, Operation.LeaveConsumerGroup);
        assert.equal(leaves.length, 1);
        assert.deepEqual(leaves[0].subarray(HEADER_SIZE), LEAVE_GROUP.serialize(
          { streamId: pollRequest.streamId, topicId: pollRequest.topicId, groupId: 'group' }));
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });
  }

  /**
   * A cluster whose group member owns the partitions that `assigned`
   * returns. Its primary hands each fetch to `onFetch`, takes every offset
   * store and delete, and leaves cancellations without a reply.
   */
  const startGroupCluster = (onFetch: (frame: Buffer, socket: Socket) => void,
    assigned: () => number[] = () => [POLLED_PARTITION],
    startOffset: (partition: number) => bigint = () => 0n,
    coordinator = groupHandlerOf(assigned)) =>
    startPollCluster((frame, socket) => {
      const operation = frame[REQUEST_OFFSET.operation];
      if (operation === Operation.StoreConsumerOffset || operation === Operation.DeleteConsumerOffset) {
        socket.write(replyFrame(frame, operation, metadataResult(0)));
        return true;
      }
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.PollMessagesDeferred) {
        const suffix = 1 + 8 + 4 + 1;
        const partition = frame.readUInt32LE(frame.length - DEFERRED_POLL_OPTIONS_SIZE - suffix - 4);
        const offset = startOffset(partition);
        const records = fetchReplyBody({ partitionId: partition, offset, count: 1, context: SECTION_CONTEXT })
          .subarray(fetchReplyHeadSize(1));
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.concat([pollHead(partition, offset, 1), records])));
        return true;
      }
      if (code === COMMAND_CODE.FetchMessages) onFetch(frame, socket);
      return code === COMMAND_CODE.FetchMessages || code === COMMAND_CODE.CancelDeferredRequest;
    }, coordinator);
  const openGroupStream = (port: number, request: Partial<ConsumerStreamRequest> = {}): Promise<Readable> =>
    groupConsumerStream(streamConfig(port))({ ...pollRequest, groupName: 'group', ...request });
  const fetchFrames = (server: VsrTestServer): Buffer[] =>
    server.frames.filter((frame) => frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.FetchMessages);
  /** The partition, start point and fence of each target of each fetch that `server` got. */
  const fetchStarts = (server: VsrTestServer) => fetchFrames(server).map((frame) => fetchOf(frame).targets
    .map(({ partitionId, kind, value, incarnation, ownerGeneration }) => ({ partitionId, kind, value, incarnation, ownerGeneration })));
  const nextStart = (partitionId: number, value = 0n) =>
    ({ partitionId, kind: PollingStrategyKind.Next, value,
      incarnation: SECTION_CONTEXT.incarnation, ownerGeneration: SECTION_CONTEXT.ownerGeneration });
  const offsetStart = (partitionId: number, offset: bigint, { incarnation, ownerGeneration }: PartitionContext) =>
    ({ partitionId, kind: PollingStrategyKind.Offset, value: offset, incarnation, ownerGeneration });
  const offsetsOf = (polled: unknown[]) => (polled as PollMessagesResponse[])
    .map(({ partitionId, messages }) => [partitionId, messages.map(({ headers }) => headers.offset)]);
  const cancellationsOf = (server: VsrTestServer): Buffer[] => server.frames.filter((frame) =>
    frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.CancelDeferredRequest);
  const offsetWritesOf = (server: VsrTestServer): Buffer[] =>
    [...framesOf(server, Operation.StoreConsumerOffset), ...framesOf(server, Operation.DeleteConsumerOffset)];
  /** Long enough for a stream to send a read or to close when it must not. */
  const QUIET_MS = 50;
  const GROUP_MEMBER = {
    streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Group, id: 'group' }, partitionId: POLLED_PARTITION
  };

  it('fetches the partitions of a group stream from their next offsets, and moves the served ones to the end of the next fetch',
    async () => {
      let served = false;
      const cluster = await startGroupCluster((frame, socket) => {
        const sections = fetchOf(frame).targets.map(({ partitionId }) => {
          if (partitionId === 1 && !served) {
            served = true;
            return { partitionId, offset: 41n, count: 2, context: SECTION_CONTEXT };
          }
          return { partitionId, context: SECTION_CONTEXT };
        });
        socket.write(replyFrame(frame, Operation.NonReplicated, fetchReplyBody(...sections)));
      }, () => [1, 2, 3], (partition) => partition === 1 ? 41n : 0n);
      let stream: Readable | undefined;
      try {
        stream = await openGroupStream(cluster.coordinator.port, { count: 10 });
        assert.deepEqual(offsetsOf(await consume(stream)()), [[1, [41n, 42n]]]);
        const starts = fetchStarts(cluster.primary);
        assert.deepEqual([...new Set(starts.flat().map(({ partitionId }) => partitionId))].sort(), [1, 2, 3]);
        const first = starts.flat().find(({ partitionId }) => partitionId === 1);
        assert.deepEqual(first, nextStart(1, 41n));
        const continued = starts.filter((targets) => targets.some(({ partitionId, value }) =>
          partitionId === 1 && value === 43n));
        assert.ok(continued.length > 0);
        for (const targets of continued) assert.equal(targets.at(-1)!.partitionId, 1);
        for (const target of starts.flat().filter(({ partitionId }) => partitionId !== 1))
          assert.deepEqual(target, nextStart(target.partitionId));
        for (const cancellation of cancellationsOf(cluster.primary)) {
          assert.ok(fetchFrames(cluster.primary).some((frame) =>
            frame.readBigUInt64LE(REQUEST_OFFSET.request) === cancellation.readBigUInt64LE(REQUEST_OFFSET.request)));
        }
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });

  it('reads ahead of the reader of a group stream that commits nothing',
    async () => {
      const cluster = await startGroupCluster((frame, socket) => socket.write(replyFrame(frame, Operation.NonReplicated,
        fetchReplyBody({ partitionId: POLLED_PARTITION, count: 1, context: SECTION_CONTEXT }))));
      let stream: Readable | undefined;
      try {
        stream = await openGroupStream(cluster.coordinator.port, { autocommit: false, endOnLastOffset: false });
        stream.read();
        await waitUntil(() => fetchFrames(cluster.primary).length >= 2);
        assert.equal(stream.readableLength, 1, 'the reply of the first fetch is handed out already');
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });

  it('sends the next fetch of a committing group stream only when the reader requests another reply',
    async () => {
      const cluster = await startGroupCluster((frame, socket) => socket.write(replyFrame(frame, Operation.NonReplicated,
        fetchReplyBody({ partitionId: POLLED_PARTITION, count: 1, context: SECTION_CONTEXT }))));
      let stream: Readable | undefined;
      try {
        stream = await openGroupStream(cluster.coordinator.port, { endOnLastOffset: false });
        stream.read();
        await waitUntil(() => stream!.readableLength === 1);
        await sleep(QUIET_MS);
        assert.equal(fetchFrames(cluster.primary).length, 1, 'the stream fetched before the reader took the reply');
        stream.read();
        await sleep(QUIET_MS);
        assert.equal(fetchFrames(cluster.primary).length, 1, 'the stream fetched before the reader requested another reply');
        stream.read();
        await waitUntil(() => fetchFrames(cluster.primary).length === 2);
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });

  it('does not fetch ahead while an async iterator handles the last committing batch', async () => {
    const cluster = await startGroupCluster((frame, socket) => socket.write(replyFrame(frame, Operation.NonReplicated,
      fetchReplyBody({ partitionId: POLLED_PARTITION, count: 1, context: SECTION_CONTEXT }))));
    let stream: Readable | undefined;
    let requestNext!: () => void;
    const handled = new Promise<void>((resolve) => { requestNext = resolve; });
    const delivered: PollMessagesResponse[] = [];
    let consuming: Promise<void> | undefined;
    try {
      stream = await openGroupStream(cluster.coordinator.port, { endOnLastOffset: false });
      consuming = (async () => {
        for await (const reply of stream!) {
          delivered.push(reply);
          if (delivered.length === 2) break;
          await handled;
        }
      })();
      await waitUntil(() => delivered.length === 1);
      await sleep(QUIET_MS);
      assert.equal(fetchFrames(cluster.primary).length, 1, 'another batch committed while the reader handled its first batch');
      assert.equal(stream.readableLength, 0);
      requestNext();
      await consuming;
      assert.equal(fetchFrames(cluster.primary).length, 2);
    } finally {
      requestNext();
      await consuming?.catch(() => undefined);
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  for (const [rewind, parkedOffset, handsOut, stored] of [
    ['stores the offset of the last message that it handed out', 12n, true, 11n]
  ] as const) {
    it(`lets the committing fetch of a destroyed group stream end, then ${rewind}`, async () => {
      const served = handsOut
        ? [fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 2, context: SECTION_CONTEXT })] : [];
      let parked: { frame: Buffer, socket: Socket } | undefined;
      const cluster = await startGroupCluster((frame, socket) => {
        const reply = served.shift();
        if (reply) socket.write(replyFrame(frame, Operation.NonReplicated, reply));
        else parked = { frame, socket };
      });
      let stream: Readable | undefined;
      try {
        stream = await openGroupStream(cluster.coordinator.port,
          { count: 10, endOnLastOffset: false, pollingStrategy: PollingStrategy.Offset(0n) });
        stream.resume();
        await waitUntil(() => parked !== undefined);
        stream.destroy();
        await sleep(QUIET_MS);
        assert.equal(stream.closed, false, 'the stream closed before its committing fetch ended');
        parked!.socket.write(replyFrame(parked!.frame, Operation.NonReplicated,
          fetchReplyBody({ partitionId: POLLED_PARTITION, offset: parkedOffset, count: 1, context: SECTION_CONTEXT })));

        const operation = stored === undefined ? Operation.DeleteConsumerOffset : Operation.StoreConsumerOffset;
        await waitUntil(() => framesOf(cluster.primary, operation).length > 0);
        const [write] = framesOf(cluster.primary, operation);
        assert.deepEqual(write.subarray(HEADER_SIZE), stored === undefined
          ? DELETE_OFFSET.serialize(GROUP_MEMBER) : STORE_OFFSET.serialize({ ...GROUP_MEMBER, offset: stored }));
        assert.deepEqual(stampedContext(write), SECTION_CONTEXT);
        await waitUntil(() => cluster.primary.sockets.size === 0);
        assert.equal(offsetWritesOf(cluster.primary).length, 1);
        assert.equal(cancellationsOf(cluster.primary).length, 1);
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });
  }

  it('stores the offset before the reply that waits unread in the buffer of a destroyed committing group stream',
    async () => {
      const cluster = await startGroupCluster((frame, socket) => socket.write(replyFrame(frame, Operation.NonReplicated,
        fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 2, context: SECTION_CONTEXT }))), undefined, () => 10n);
      let stream: Readable | undefined;
      try {
        stream = await openGroupStream(cluster.coordinator.port, { count: 10, endOnLastOffset: false });
        stream.read();
        await waitUntil(() => stream!.readableLength === 1);
        stream.destroy();
        await waitUntil(() => cluster.primary.sockets.size === 0);
        assert.deepEqual(offsetWritesOf(cluster.primary).map((write) => write.subarray(HEADER_SIZE)),
          [STORE_OFFSET.serialize({ ...GROUP_MEMBER, offset: 9n })]);
        assert.equal(fetchFrames(cluster.primary).length, 1);
      } finally {
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });

  it('does not report a rewind timeout when only the group leave stalls', async () => {
    const cluster = await startGroupCluster((frame, socket) => socket.write(replyFrame(frame, Operation.NonReplicated,
      fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 2, context: SECTION_CONTEXT }))),
    undefined, () => 10n, (frame, socket) =>
      frame[REQUEST_OFFSET.operation] === Operation.LeaveConsumerGroup || groupHandler(frame, socket));
    let stream: Readable | undefined;
    const savedCloseMs = closeTimeouts.closeMs;
    const savedOwnerMs = closeTimeouts.ownerBudgetMs;
    closeTimeouts.closeMs = 120;
    closeTimeouts.ownerBudgetMs = 80;
    try {
      stream = await openGroupStream(cluster.coordinator.port, { count: 10, endOnLastOffset: false });
      stream.read();
      await waitUntil(() => stream!.readableLength === 1);
      const closed = new Promise<void>((resolve, reject) => {
        stream!.once('close', resolve);
        stream!.once('error', reject);
      });
      stream.destroy();
      await closed;
      assert.equal(offsetWritesOf(cluster.primary).length, 1);
      assert.equal(framesOf(cluster.coordinator, Operation.LeaveConsumerGroup).length, 1);
    } finally {
      closeTimeouts.closeMs = savedCloseMs;
      closeTimeouts.ownerBudgetMs = savedOwnerMs;
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  it('emits a close timeout error when a committing group stream cannot rewind before its close limit', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) return true;
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.PollMessagesDeferred) {
        const records = fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 1, context: SECTION_CONTEXT })
          .subarray(fetchReplyHeadSize(1));
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.concat([pollHead(POLLED_PARTITION, 10n, 1), records])));
        return true;
      }
      if (code === COMMAND_CODE.FetchMessages) {
        socket.write(replyFrame(frame, Operation.NonReplicated,
          fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 2, context: SECTION_CONTEXT })));
        return true;
      }
      return code === COMMAND_CODE.CancelDeferredRequest;
    }, groupHandler);
    let stream: Readable | undefined;
    const savedCloseMs = closeTimeouts.closeMs;
    const savedOwnerMs = closeTimeouts.ownerBudgetMs;
    closeTimeouts.closeMs = 120;
    closeTimeouts.ownerBudgetMs = 80;
    try {
      stream = await openGroupStream(cluster.coordinator.port, { count: 10, endOnLastOffset: false });
      stream.read();
      await waitUntil(() => stream!.readableLength === 1);
      const emitted: Error[] = [];
      stream.on('error', (error: Error) => emitted.push(error));
      const closed = new Promise<void>((resolve) => stream!.once('close', resolve));
      stream.destroy();
      await closed;
      assert.equal(emitted.length, 1);
      assert.match(emitted[0].message, /timed out before rewinding offsets/);
    } finally {
      closeTimeouts.closeMs = savedCloseMs;
      closeTimeouts.ownerBudgetMs = savedOwnerMs;
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  it('emits a missing-session error when a committing stream closes after credentials are withdrawn', async () => {
    let refuseRelogin = false;
    const cluster = await startGroupCluster((frame, socket) => socket.write(replyFrame(frame, Operation.NonReplicated,
      fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 2, context: SECTION_CONTEXT }))),
    undefined, () => 10n, (frame, socket) => {
      if (refuseRelogin && frame[REQUEST_OFFSET.operation] === Operation.Register) {
        socket.write(replyFrame(frame, Operation.Register, Buffer.alloc(0), INVALID_CREDENTIALS));
        return true;
      }
      return groupHandler(frame, socket);
    });
    let stream: Readable | undefined;
    try {
      stream = await openGroupStream(cluster.coordinator.port, { count: 10, endOnLastOffset: false });
      stream.read();
      await waitUntil(() => stream!.readableLength === 1);
      // Force the stream's session to expire and refuse automatic sign-in so canAuthenticate becomes false.
      refuseRelogin = true;
      for (const socket of cluster.coordinator.sockets) {
        socket.write(evictionFrame(EvictionReason.SessionTooLow));
      }
      await sleep(80);
      const emitted: Error[] = [];
      stream.on('error', (error: Error) => emitted.push(error));
      const closed = new Promise<void>((resolve) => stream!.once('close', resolve));
      stream.destroy();
      await closed;
      assert.equal(emitted.length, 1);
      assert.match(emitted[0].message, /without a session before rewinding offsets/);
    } finally {
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  it('emits the close error when a destroyed committing group stream fails to rewind its unread offset', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) {
        socket.write(replyFrame(frame, Operation.StoreConsumerOffset, metadataResult(UNAUTHORIZED)));
        return true;
      }
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.PollMessagesDeferred) {
        const records = fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 1, context: SECTION_CONTEXT })
          .subarray(fetchReplyHeadSize(1));
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.concat([pollHead(POLLED_PARTITION, 10n, 1), records])));
        return true;
      }
      if (code === COMMAND_CODE.FetchMessages) {
        socket.write(replyFrame(frame, Operation.NonReplicated,
          fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 2, context: SECTION_CONTEXT })));
        return true;
      }
      return code === COMMAND_CODE.CancelDeferredRequest;
    }, groupHandlerOf(() => [POLLED_PARTITION]));
    let stream: Readable | undefined;
    try {
      stream = await openGroupStream(cluster.coordinator.port, { count: 10, endOnLastOffset: false });
      const errors: Error[] = [];
      stream.on('error', (error: Error) => errors.push(error));
      const closed = new Promise<void>((resolve) => stream!.once('close', () => resolve()));
      stream.read();
      await waitUntil(() => stream!.readableLength === 1);
      stream.destroy();
      await closed;
      assert.equal(errors.length, 1);
      assert.ok(errors[0] instanceof ResponseError && errors[0].errorCode === UNAUTHORIZED, String(errors[0]));
      assert.equal(stream.errored, errors[0]);
    } finally {
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  for (const group of [false, true]) {
    it(`waits for an automatic sign-in to rewind an unread batch when a ${group ? 'group' : 'single'} consumer stream is destroyed`, async () => {
      let registers = 0;
      let holdSecondRegister: (() => void) | undefined;
      let evictSocket: Socket | undefined;
      let storedOffset: bigint | undefined;
      const cluster = await startPollCluster((frame, socket) => {
        const operation = frame[REQUEST_OFFSET.operation];
        if (operation === Operation.StoreConsumerOffset) {
          storedOffset = frame.readBigUInt64LE(frame.length - 9);
          socket.write(replyFrame(frame, operation, metadataResult(0)));
          return true;
        }
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (code === COMMAND_CODE.GetOffset) {
          const offset = storedOffset ?? 11n;
          const body = Buffer.alloc(20);
          body.writeUInt32LE(POLLED_PARTITION, 0);
          body.writeBigUInt64LE(offset, 4);
          body.writeBigUInt64LE(offset, 12);
          socket.write(replyFrame(frame, Operation.NonReplicated, body));
          return true;
        }
        if (code === COMMAND_CODE.PollMessagesDeferred) {
          const records = fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 1, context: SECTION_CONTEXT })
            .subarray(fetchReplyHeadSize(1));
          socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.concat([pollHead(POLLED_PARTITION, 10n, 1), records])));
          return true;
        }
        if (code === COMMAND_CODE.FetchMessages) {
          evictSocket = socket;
          socket.write(replyFrame(frame, Operation.NonReplicated,
            fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 10n, count: 2, context: SECTION_CONTEXT })));
          return true;
        }
        return code === COMMAND_CODE.CancelDeferredRequest;
      }, (frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.Register) {
          registers += 1;
          if (registers === 2) {
            holdSecondRegister = () => singleNodeHandler(cluster.coordinator.port)(frame, socket);
            return true;
          }
        }
        return groupHandlerOf(() => [POLLED_PARTITION])(frame, socket);
      });
      let stream: Readable | undefined;
      try {
        const config = streamConfig(cluster.coordinator.port);
        stream = group
          ? await groupConsumerStream(config)({ ...pollRequest, groupName: 'group', count: 10, endOnLastOffset: false })
          : await singleConsumerStream(config)({ ...pollRequest, partitionId: POLLED_PARTITION, count: 10, endOnLastOffset: false });
        stream.on('error', () => undefined);
        const closed = once(stream, 'close');
        stream.read();
        await waitUntil(() => stream!.readableLength === 1);
        // Evict session so recoverSession() starts and holds on Register #2.
        evictSocket!.write(evictionFrame(EvictionReason.SessionError));
        await waitUntil(() => holdSecondRegister !== undefined);
        stream.destroy();
        // Release Register #2 while destroy waits for the rewind.
        holdSecondRegister!();
        await closed;
        assert.equal(storedOffset, 9n);
      } finally {
        holdSecondRegister?.();
        cluster.client.destroy();
        await closeAll([cluster.coordinator, cluster.primary], stream);
      }
    });
  }

  it('cancels the parked fetch of a group stream that commits nothing when the stream is destroyed', async () => {
    let parked: Buffer | undefined;
    const cluster = await startGroupCluster((frame) => { parked = frame; });
    let stream: Readable | undefined;
    try {
      stream = await openGroupStream(cluster.coordinator.port, { autocommit: false });
      stream.resume();
      await waitUntil(() => parked !== undefined);
      stream.destroy();
      await waitUntil(() => cancellationsOf(cluster.primary).length === 1);
      assert.equal(cancellationsOf(cluster.primary)[0].readBigUInt64LE(REQUEST_OFFSET.request),
        parked!.readBigUInt64LE(REQUEST_OFFSET.request));
      await waitUntil(() => cluster.primary.sockets.size === 0);
      assert.equal(framesOf(cluster.primary, Operation.StoreConsumerOffset).length, 0);
    } finally {
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], stream);
    }
  });

  it('opens both groupConsumerStream() calls when they race to create the same new group', async () => {
    let created = false;
    let getGroupCalls = 0;
    let createGroupCalls = 0;
    let releaseFirstGetGroup: (() => void) | undefined;
    const cluster = await startPollCluster((frame, socket) => {
      if (isRead(frame)) {
        socket.write(emptyRead(frame));
        return true;
      }
      return frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.CancelDeferredRequest;
    }, (frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      const operation = frame[REQUEST_OFFSET.operation];
      if (code === COMMAND_CODE.GetGroup) {
        getGroupCalls += 1;
        const replyGroup = () => {
          if (!created) {
            socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0)));
          } else {
            const group = Buffer.alloc(13);
            group.writeUInt32LE(1, 0);
            socket.write(replyFrame(frame, Operation.NonReplicated, group));
          }
        };
        if (getGroupCalls === 1) {
          releaseFirstGetGroup = replyGroup;
        } else {
          if (releaseFirstGetGroup) {
            const first = releaseFirstGetGroup;
            releaseFirstGetGroup = undefined;
            first();
          }
          replyGroup();
        }
        return true;
      }
      if (operation === Operation.CreateConsumerGroup) {
        createGroupCalls += 1;
        if (!created) {
          created = true;
          const group = Buffer.alloc(13);
          group.writeUInt32LE(1, 0);
          socket.write(replyFrame(frame, operation, Buffer.concat([metadataResult(0), group])));
        } else {
          socket.write(replyFrame(frame, operation, metadataResult(5004)));
        }
        return true;
      }
      return groupHandler(frame, socket);
    });
    let first: Readable | undefined;
    let second: Readable | undefined;
    try {
      const config = streamConfig(cluster.coordinator.port);
      [first, second] = await Promise.all([
        groupConsumerStream(config)({ ...pollRequest, groupName: 'new-group', count: 10, endOnLastOffset: false }),
        groupConsumerStream(config)({ ...pollRequest, groupName: 'new-group', count: 10, endOnLastOffset: false })
      ]);
      assert.equal(createGroupCalls, 2);
      assert.ok(first && second);
    } finally {
      releaseFirstGetGroup?.();
      cluster.client.destroy();
      await closeAll([cluster.coordinator, cluster.primary], first, second);
    }
  });

  for (const [status, reason, restarts] of [
    [NOT_PRIMARY, 'it moved', false]
  ] as const) {
    it(`fetches a partition on a new route after a section refuses it because ${reason}, ${restarts ? 'from the start strategy' : 'at the same offset'}`,
      async () => {
        const replies = [
          fetchReplyBody({ partitionId: POLLED_PARTITION, offset: 5n, count: 1, context: SECTION_CONTEXT }),
          fetchReplyBody({ partitionId: POLLED_PARTITION, status }),
          fetchReplyBody({ partitionId: POLLED_PARTITION, context: SECTION_CONTEXT })
        ];
        const cluster = await startGroupCluster((frame, socket) =>
          socket.write(replyFrame(frame, Operation.NonReplicated, replies.shift())), undefined, () => 5n);
        let stream: Readable | undefined;
        try {
          stream = await openGroupStream(cluster.coordinator.port, { count: 10 });
          assert.deepEqual(offsetsOf(await consume(stream)()), [[POLLED_PARTITION, [5n]]]);
          const fenced = { ...offsetStart(POLLED_PARTITION, 6n, SECTION_CONTEXT), kind: PollingStrategyKind.Next };
          assert.deepEqual(fetchStarts(cluster.primary),
            [[nextStart(POLLED_PARTITION, 5n)], [fenced], [restarts ? nextStart(POLLED_PARTITION) : fenced]]);
          assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 2);
        } finally {
          cluster.client.destroy();
          await closeAll([cluster.coordinator, cluster.primary], stream);
        }
      });
  }

});

describe('deferred requests', () => {
  const MAX_DEFERRED_REQUESTS = 64;

  const deferredPoll = (deferred: Partial<DeferredPollOptions> = {}): Buffer => POLL_MESSAGES.serialize({
    streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3,
    pollingStrategy: PollingStrategy.Offset(0n), count: 1, autocommit: false, deferred
  });
  const codeOf = (frame: Buffer): number => frame.readUInt32LE(REQUEST_OFFSET.reserved);
  const framesWith = (server: VsrTestServer, code: number): Buffer[] => server.frames.filter((frame) =>
    frame[REQUEST_OFFSET.operation] === Operation.NonReplicated && codeOf(frame) === code);
  const pollBudget = (frame: Buffer) => {
    const at = frame.length - DEFERRED_POLL_OPTIONS_SIZE;
    return {
      wait: frame.readBigUInt64LE(at + DEFERRED_POLL_OFFSET.wait),
      maxBytes: frame.readUInt32LE(at + DEFERRED_POLL_OFFSET.maxBytes),
      timeout: frame.readBigUInt64LE(at + DEFERRED_POLL_OFFSET.requestTimeout)
    };
  };
  const identity = (frame: Buffer) => ({
    client: frame.subarray(REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16).toString('hex'),
    request: frame.readBigUInt64LE(REQUEST_OFFSET.request),
    session: frame.readBigUInt64LE(REQUEST_OFFSET.session)
  });
  const isAbort = (error: unknown): boolean => error instanceof Error && error.name === 'AbortError';
  const isRefusal = (code: number) => (error: unknown): boolean =>
    error instanceof ResponseError && error.errorCode === code;
  const fetchBody = (targets: FetchTarget[], request: Partial<FetchMessages> = {}): Buffer => FETCH_MESSAGES.serialize({
    streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, targets, count: 1, autocommit: false,
    ...request
  });
  const offsetTargets = (...partitions: number[]): FetchTarget[] =>
    partitions.map((partitionId) => ({ partitionId, pollingStrategy: PollingStrategy.Offset(0n) }));
  const emptyFetch = (frame: Buffer): Buffer => replyFrame(frame, Operation.NonReplicated, fetchReplyBody());

  for (const timeout of [999_999n, 1_000_000n]) {
    it(`rejects a raw fetch timeout of ${timeout} us before connecting or routing`, async () => {
      const cluster = await startPollCluster();
      const body = fetchBody(offsetTargets(3), { options: { maxWait: 0, requestTimeout: 2_000 } });
      body.writeBigUInt64LE(timeout, fetchFieldsAt(body) + FETCH_MESSAGES_FIELD.requestTimeout);
      try {
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages, body), isRefusal(3));
        assert.equal(cluster.coordinator.frames.length, 0);
        assert.equal(cluster.primary.frames.length, 0);
      } finally { await cluster.close(); }
    });
  }

  for (const routingMs of [500, 1_000, 1_500]) {
    it(`keeps the caller deadline after ${routingMs} ms of routing a zero-wait fetch`, async (context) => {
      let now = Date.now();
      context.mock.method(Date, 'now', () => now);
      const cluster = await startPollCluster((frame, socket) => {
        if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
        socket.write(emptyFetch(frame));
        return true;
      }, (frame) => {
        if (codeOf(frame) === COMMAND_CODE.GetPartitionRoute) now += routingMs;
        return false;
      });
      try {
        const request = cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
          fetchBody(offsetTargets(3), { options: { maxWait: 0, requestTimeout: 2_000 } }));
        if (routingMs > 1_000) {
          await assert.rejects(request, isRefusal(TRANSIENT_NOT_ACCEPTED));
          assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 0);
        } else {
          assert.deepEqual(FETCH_MESSAGES.deserialize(await request), []);
          const [frame] = framesWith(cluster.primary, COMMAND_CODE.FetchMessages);
          const fieldsAt = HEADER_SIZE + fetchFieldsAt(frame.subarray(HEADER_SIZE));
          assert.equal(frame.readBigUInt64LE(fieldsAt + FETCH_MESSAGES_FIELD.wait), 0n);
          assert.equal(frame.readBigUInt64LE(fieldsAt + FETCH_MESSAGES_FIELD.requestTimeout), BigInt(2_000 - routingMs) * 1_000n);
        }
      } finally { await cluster.close(); }
    });
  }

  it('cancels a parked deferred poll on its link when the caller aborts, and ignores its late reply', async () => {
    let parked: { frame: Buffer, socket: Socket } | undefined;
    let cancelledOn: Socket | undefined;
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) === COMMAND_CODE.CancelDeferredRequest) {
        cancelledOn = socket;
        return true;
      }
      if (codeOf(frame) !== COMMAND_CODE.PollMessagesDeferred) return false;
      if (parked) socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('next')));
      else parked = { frame, socket };
      return true;
    });
    try {
      const controller = new AbortController();
      const polling = cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred, deferredPoll(),
        { signal: controller.signal });
      await waitUntil(() => parked !== undefined);
      controller.abort();
      await assert.rejects(polling, isAbort);
      await waitUntil(() => cancelledOn !== undefined);
      const [cancellation] = framesWith(cluster.primary, COMMAND_CODE.CancelDeferredRequest);
      assert.equal(cancellation.length, HEADER_SIZE);
      assert.deepEqual(identity(cancellation), identity(parked!.frame));
      assert.equal(cancelledOn, parked!.socket);

      parked!.socket.write(replyFrame(parked!.frame, Operation.NonReplicated, Buffer.from('late')));
      const next = await cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred, deferredPoll());
      assert.equal(next.data.toString(), 'next');
      assert.equal(cluster.primary.sockets.size, 1);
    } finally {
      await cluster.close();
    }
  });

  for (const code of [COMMAND_CODE.PollMessagesDeferred, COMMAND_CODE.FetchMessages]) {
    for (const cancelWins of [true, false]) {
      it(`cancels a parked committing ${code === COMMAND_CODE.FetchMessages ? 'fetch' : 'poll'} on the server and ${cancelWins ? 'ends as aborted when the cancel won' : 'delivers the reply that stored first'}`, async () => {
        let parked: { frame: Buffer, socket: Socket } | undefined;
        const cluster = await startPollCluster((frame, socket) => {
          if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) {
            socket.write(replyFrame(frame, Operation.StoreConsumerOffset, metadataResult(0)));
            return true;
          }
          if (codeOf(frame) === COMMAND_CODE.CancelDeferredRequest) return true;
          if (codeOf(frame) !== code) return false;
          parked = { frame, socket };
          return true;
        });
        try {
          const controller = new AbortController();
          const body = code === COMMAND_CODE.FetchMessages
            ? fetchBody(offsetTargets(3), { autocommit: true })
            : POLL_MESSAGES.serialize({
              streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3,
              pollingStrategy: PollingStrategy.Offset(0n), count: 1, autocommit: true, deferred: {}
            });
          let settled = false;
          const pending = cluster.client.sendCommand(code, body, { signal: controller.signal });
          void pending.finally(() => { settled = true; }).catch(() => undefined);
          await waitUntil(() => parked !== undefined);

          controller.abort();

          await waitUntil(() => framesWith(cluster.primary, COMMAND_CODE.CancelDeferredRequest).length === 1);
          await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
          assert.equal(settled, false, 'a committing request keeps its reply slot after the cancel');
          const storing = cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
          void storing.catch(() => undefined);
          await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
          assert.equal(framesOf(cluster.primary, Operation.StoreConsumerOffset).length, 0,
            'the partition takes no store until the cancelled request has its reply');
          if (cancelWins) {
            parked!.socket.write(replyFrame(parked!.frame, Operation.NonReplicated, Buffer.alloc(0),
              TRANSIENT_NOT_ACCEPTED));
            await assert.rejects(pending, isAbort);
          } else {
            const reply = code === COMMAND_CODE.FetchMessages ? Buffer.alloc(4) : Buffer.from('stored');
            parked!.socket.write(replyFrame(parked!.frame, Operation.NonReplicated, reply));
            assert.deepEqual((await pending).data, reply);
          }
          await storing;
          await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
        } finally {
          await cluster.close();
        }
      });
    }
  }

  it('sends to the partition of a parked progress poll at once, while an offset store waits for the poll', async () => {
    const SEND_DEADLINE_MS = 2_000;
    const progressPoll = POLL_MESSAGES.serialize({
      streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3,
      pollingStrategy: PollingStrategy.Next, count: 1, autocommit: false, deferred: {}
    });
    let parked: { frame: Buffer, socket: Socket } | undefined;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) {
        socket.write(replyFrame(frame, Operation.StoreConsumerOffset, metadataResult(0)));
        return true;
      }
      if (codeOf(frame) !== COMMAND_CODE.PollMessagesDeferred) return false;
      parked = { frame, socket };
      return true;
    });
    try {
      const polling = cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred, progressPoll);
      void polling.catch(() => undefined);
      await waitUntil(() => parked !== undefined);
      const storing = cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      void storing.catch(() => undefined);
      // One lane for polls and sends would hold the send until the poll ends.
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend,
        { deadline: Date.now() + SEND_DEADLINE_MS });
      assert.equal(framesOf(cluster.primary, Operation.StoreConsumerOffset).length, 0,
        'the store waits for the parked poll');

      parked!.socket.write(replyFrame(parked!.frame, Operation.NonReplicated, Buffer.from('polled')));
      assert.equal((await polling).data.toString(), 'polled');
      await storing;
      const [send] = framesOf(cluster.primary, Operation.SendMessages);
      const [store] = framesOf(cluster.primary, Operation.StoreConsumerOffset);
      assert.ok(store.readBigUInt64LE(REQUEST_OFFSET.request) > send.readBigUInt64LE(REQUEST_OFFSET.request),
        'the partition sees the request ids of its mutations in order');
    } finally {
      await cluster.close();
    }
  });

  it('gives up at its request timeout and cancels the parked request', async () => {
    const REQUEST_TIMEOUT_MS = 200;
    const cluster = await startPollCluster((frame) =>
      codeOf(frame) === COMMAND_CODE.PollMessagesDeferred || codeOf(frame) === COMMAND_CODE.CancelDeferredRequest);
    try {
      const started = Date.now();
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred,
        deferredPoll({ maxWait: 0, requestTimeout: REQUEST_TIMEOUT_MS })));
      assert.ok(Date.now() - started < OPERATION_TIMEOUT_MS / 10);
      await waitUntil(() => framesWith(cluster.primary, COMMAND_CODE.CancelDeferredRequest).length === 1);
      assert.deepEqual(identity(framesWith(cluster.primary, COMMAND_CODE.CancelDeferredRequest)[0]),
        identity(framesWith(cluster.primary, COMMAND_CODE.PollMessagesDeferred)[0]));
    } finally {
      await cluster.close();
    }
  });

  it(`parks at most ${MAX_DEFERRED_REQUESTS} deferred requests and sends the next one when a parked one ends`, async () => {
    const parked: { frame: Buffer, socket: Socket }[] = [];
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) === COMMAND_CODE.FetchMessages) {
        socket.write(emptyFetch(frame));
        return true;
      }
      if (codeOf(frame) !== COMMAND_CODE.PollMessagesDeferred) return false;
      parked.push({ frame, socket });
      return true;
    });
    try {
      const polls = Array.from({ length: MAX_DEFERRED_REQUESTS }, () =>
        cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred, deferredPoll()));
      await waitUntil(() => parked.length === MAX_DEFERRED_REQUESTS);
      // A request that finds no free slot within its deadline was never sent.
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred,
        deferredPoll({ maxWait: 0, requestTimeout: 100 })), isRefusal(TRANSIENT_NOT_ACCEPTED));
      // Fetches take slots of the same pool.
      const waiting = cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(3)));
      await new Promise((resolve) => setTimeout(resolve, 50));
      assert.equal(parked.length, MAX_DEFERRED_REQUESTS);
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 0);
      parked[0].socket.write(replyFrame(parked[0].frame, Operation.NonReplicated, Buffer.from('first')));
      assert.deepEqual(FETCH_MESSAGES.deserialize(await waiting), []);
      for (const { frame, socket } of parked.slice(1))
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('rest')));
      await Promise.all(polls);
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.PollMessagesDeferred).length, MAX_DEFERRED_REQUESTS);
    } finally {
      await cluster.close();
    }
  });

  it('sends a deferred poll again on its route after a capacity refusal, with what remains of its budget', async () => {
    const REFUSAL_DELAY_MS = 30;
    let polls = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) !== COMMAND_CODE.PollMessagesDeferred) return false;
      polls += 1;
      if (polls === 1)
        setTimeout(() => socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0),
          DEFERRED_POLL_CAPACITY_EXCEEDED)), REFUSAL_DELAY_MS);
      else socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('primary')));
      return true;
    });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred,
        deferredPoll({ maxWait: 5_000, requestTimeout: 8_000 }));
      const [first, second] = framesWith(cluster.primary, COMMAND_CODE.PollMessagesDeferred).map(pollBudget);
      const spent = first.wait - second.wait;
      assert.ok(spent >= BigInt(REFUSAL_DELAY_MS - 10) * 1_000n, `the second attempt waits ${spent} us less`);
      assert.equal(first.timeout - second.timeout, spent);
      assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 1);
    } finally {
      await cluster.close();
    }
  });

  it('lowers the byte limit of a deferred poll to the largest reply that its link reads', async () => {
    const MAX_RESPONSE_FRAME_SIZE = 4_096;
    const cluster = await startPollCluster(undefined, undefined, 'TCP', { maxResponseFrameSize: MAX_RESPONSE_FRAME_SIZE });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred, deferredPoll());
      const [frame] = framesWith(cluster.primary, COMMAND_CODE.PollMessagesDeferred);
      assert.equal(pollBudget(frame).maxBytes, MAX_RESPONSE_FRAME_SIZE - HEADER_SIZE);
    } finally {
      await cluster.close();
    }
  });

  it('refuses a raw cancellation, a deferred request to a chosen replica and a malformed deferred body', async () => {
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const client = new CommandResponseStream(vsrConfig(server.port));
    const malformed = deferredPoll();
    malformed.writeBigUInt64LE(0n, malformed.length - DEFERRED_POLL_OPTIONS_SIZE + DEFERRED_POLL_OFFSET.requestTimeout);
    const duplicatedFetch = fetchBody(offsetTargets(3, 4));
    duplicatedFetch.writeUInt32LE(3, fetchFieldsAt(duplicatedFetch) + FETCH_MESSAGES_FIELDS_SIZE + FETCH_TARGET_SIZE);
    try {
      for (const [command, payload, options] of [
        [COMMAND_CODE.CancelDeferredRequest, Buffer.alloc(0), {}],
        [COMMAND_CODE.PollMessagesDeferred, deferredPoll(), { replica: 0 }],
        [COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(3)), { replica: 0 }],
        [COMMAND_CODE.PollMessagesDeferred, malformed, {}],
        [COMMAND_CODE.FetchMessages, duplicatedFetch, {}]
      ] as const)
        await assert.rejects(client.sendCommand(command, payload, options), (error: unknown) =>
          error instanceof ResponseError && error.commandCode === command && error.errorCode === 3);
      assert.equal(server.frames.length, 0);
    } finally { client.destroy(); await server.close(); }
  });

  /**
   * A cluster whose metadata primary is replica 0, with partition primaries 7
   * and 9. `primaryOf` routes each partition, given its lookup count, unless
   * `answerLookup` answers that lookup.
   */
  const startReadinessCluster = async (
    waitOn7: FrameOverride, waitOn9: FrameOverride, primaryOf: (partition: number, lookup: number) => number,
    answerLookup: (frame: Buffer, socket: Socket, partition: number, lookup: number) => boolean = () => false
  ) => {
    const lookups = new Map<number, number>();
    const ninth = await startVsrServer((frame, socket) => {
      if (!waitOn9(frame, socket)) singleNodeHandler(ninth.port)(frame, socket);
    });
    const cluster = await startPollCluster(waitOn7, (frame, socket) => {
      const code = codeOf(frame);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        socket.write(replyFrame(frame, Operation.NonReplicated,
          threeNodeMetadataBody(cluster.coordinator.port, cluster.primary.port, ninth.port)));
        return true;
      }
      if (code !== COMMAND_CODE.GetPartitionRoute) return false;
      const partition = frame.readUInt32LE(frame.length - PARTITION_ID_SIZE);
      const lookup = (lookups.get(partition) ?? 0) + 1;
      lookups.set(partition, lookup);
      if (answerLookup(frame, socket, partition, lookup)) return true;
      socket.write(replyFrame(frame, Operation.NonReplicated,
        routingBody(BigInt(lookup), LIVE_INCARNATION, primaryOf(partition, lookup))));
      return true;
    });
    return {
      ...cluster, ninth, lookups,
      close: async () => {
        await cluster.close();
        await ninth.close();
      }
    };
  };

  it('sends a fetch to the primary of its partitions with the metadata watermark, and gives each target of ' +
    'history 0 the incarnation of its route and keeps its owner', async () => {
      const ROUTE_INCARNATION = 5n;
      const WATERMARK = 50n;
      const fence = { incarnation: 3n, ownerGeneration: 9n, metadataOp: 0n };
      const historyless = { incarnation: 0n, ownerGeneration: 9n, metadataOp: 100n };
      const cluster = await startPollCluster((frame, socket) => {
        if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
        socket.write(emptyFetch(frame));
        return true;
      }, (frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
          const reply = provedReply(frame);
          reply.writeBigUInt64LE(WATERMARK, REPLY_OFFSET.op);
          reply.writeBigUInt64LE(WATERMARK, REPLY_OFFSET.commit);
          socket.write(reply);
          return true;
        }
        if (codeOf(frame) !== COMMAND_CODE.GetPartitionRoute) return false;
        socket.write(replyFrame(frame, Operation.NonReplicated,
          routingBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n, ROUTE_INCARNATION)));
        return true;
      });
      try {
        await cluster.client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
        await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody([
          { partitionId: 1, pollingStrategy: PollingStrategy.Offset(0n) },
          { partitionId: 2, pollingStrategy: PollingStrategy.Offset(4n), context: fence },
          { partitionId: 3, pollingStrategy: PollingStrategy.Offset(0n), context: historyless },
          { partitionId: 4, pollingStrategy: PollingStrategy.Offset(0n), context: EMPTY_PARTITION_CONTEXT }
        ]));
        const [frame] = framesWith(cluster.primary, COMMAND_CODE.FetchMessages);
        // A target has no field for an op, and the header names the one that the session saw.
        assert.deepEqual(stampedContext(frame), { ...EMPTY_PARTITION_CONTEXT, metadataOp: WATERMARK });
        assert.deepEqual(fetchOf(frame).targets.map(({ partitionId, incarnation, ownerGeneration }) =>
          ({ partitionId, incarnation, ownerGeneration })), [
          { partitionId: 1, incarnation: ROUTE_INCARNATION, ownerGeneration: 0n },
          { partitionId: 2, incarnation: fence.incarnation, ownerGeneration: fence.ownerGeneration },
          { partitionId: 3, incarnation: ROUTE_INCARNATION, ownerGeneration: historyless.ownerGeneration },
          { partitionId: 4, incarnation: ROUTE_INCARNATION, ownerGeneration: 0n }
        ]);
        assert.equal(framesWith(cluster.coordinator, COMMAND_CODE.FetchMessages).length, 0);
      } finally {
        await cluster.close();
      }
    });

  it('names in the next fetch the commit of a sync that returned a new assignment, and not that of a sync that ' +
    'returned it again', async () => {
      const ASSIGNED_AT = 60n;
      const SYNCED_AGAIN_AT = 70n;
      const ASSIGNMENT = { generation: 3n, partitions: [1] };
      let syncCommit = ASSIGNED_AT;
      const cluster = await startPollCluster((frame, socket) => {
        if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
        socket.write(emptyFetch(frame));
        return true;
      }, (frame, socket) => {
        if (codeOf(frame) !== COMMAND_CODE.SyncGroup) return false;
        const reply = replyFrame(frame, Operation.NonReplicated,
          assignmentBody(ASSIGNMENT.generation, ASSIGNMENT.partitions));
        reply.writeBigUInt64LE(syncCommit, REPLY_OFFSET.commit);
        socket.write(reply);
        return true;
      });
      const sync = SYNC_GROUP.serialize({ streamId: 1, topicId: 2, groupId: 1 });
      const fetch = fetchBody(offsetTargets(1), { consumer: { kind: ConsumerKind.Group, id: 1 } });
      try {
        assert.deepEqual(SYNC_GROUP.deserialize(await cluster.client.sendCommand(COMMAND_CODE.SyncGroup, sync)),
          ASSIGNMENT);
        await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetch);
        syncCommit = SYNCED_AGAIN_AT;
        await cluster.client.sendCommand(COMMAND_CODE.SyncGroup, sync);
        await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetch);
        assert.deepEqual(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).map(stampedContext),
          Array(2).fill({ ...EMPTY_PARTITION_CONTEXT, metadataOp: ASSIGNED_AT }));
      } finally {
        await cluster.close();
      }
    });

  it('looks up the route of a fetch target again while it names history 0, and only that route', async () => {
    const cluster = await startReadinessCluster((frame, socket) => {
      if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
      socket.write(emptyFetch(frame));
      return true;
    }, () => false, () => 7, (frame, socket, partition, lookup) => {
      if (partition !== 1 || lookup > 1) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(BigInt(lookup), 0n)));
      return true;
    });
    try {
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1, 2)));
      const fetches = framesWith(cluster.primary, COMMAND_CODE.FetchMessages);
      assert.deepEqual([fetches.map((frame) => fetchOf(frame).targets.map(({ incarnation }) => incarnation)),
        cluster.lookups.get(1), cluster.lookups.get(2)], [[[LIVE_INCARNATION, LIVE_INCARNATION]], 2, 1]);
    } finally {
      await cluster.close();
    }
  });

  it('fails a fetch with 58 at its deadline while the route of a target names history 0, and sends nothing',
    async () => {
      const cluster = await startReadinessCluster(() => false, () => false, () => 7,
        (frame, socket, partition, lookup) => {
          if (partition !== 1) return false;
          socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(BigInt(lookup), 0n)));
          return true;
        });
      try {
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1, 2),
          { options: { maxWait: 0, requestTimeout: 1_200 } })), isRefusal(TRANSIENT_NOT_ACCEPTED));
        assert.deepEqual([framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length,
          (cluster.lookups.get(1) ?? 0) > 1], [0, true]);
      } finally {
        await cluster.close();
      }
    });

  it('gives a fetch and each target the room that its link reads after the section table, and refuses one without room',
    async () => {
      const MAX_RESPONSE_FRAME_SIZE = 4_096;
      // The table of 63 sections leaves 308 of the 3840 body bytes, less than
      // the 344 bytes of a reply with one message.
      const ROOMLESS_TARGETS = 63;
      const cluster = await startPollCluster((frame, socket) => {
        if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
        socket.write(emptyFetch(frame));
        return true;
      }, undefined, 'TCP', { maxResponseFrameSize: MAX_RESPONSE_FRAME_SIZE });
      try {
        await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1, 2)));
        const { maxBytes, targets } = fetchOf(framesWith(cluster.primary, COMMAND_CODE.FetchMessages)[0]);
        const room = MAX_RESPONSE_FRAME_SIZE - HEADER_SIZE - fetchReplyHeadSize(2);
        assert.deepEqual([maxBytes, ...targets.map((target) => target.maxBytes)], [room, room, room]);
        const partitions = Array.from({ length: ROOMLESS_TARGETS }, (_, index) => index + 1);
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(...partitions))),
          isRefusal(INVALID_SIZE_BYTES));
        assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 1);
        assert.equal(countCommand(cluster.coordinator, COMMAND_CODE.GetPartitionRoute), 2);
      } finally {
        await cluster.close();
      }
    });

  it('parks a fetch of many partitions in one deferred slot', async () => {
    const parked: { frame: Buffer, socket: Socket }[] = [];
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) !== COMMAND_CODE.PollMessagesDeferred && codeOf(frame) !== COMMAND_CODE.FetchMessages)
        return false;
      parked.push({ frame, socket });
      return true;
    });
    try {
      const requests = [
        cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1, 2, 3))),
        ...Array.from({ length: MAX_DEFERRED_REQUESTS - 1 }, () =>
          cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred, deferredPoll()))
      ];
      await waitUntil(() => parked.length === MAX_DEFERRED_REQUESTS);
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred,
        deferredPoll({ maxWait: 0, requestTimeout: 100 })), isRefusal(TRANSIENT_NOT_ACCEPTED));
      for (const { frame, socket } of parked)
        socket.write(codeOf(frame) === COMMAND_CODE.FetchMessages
          ? emptyFetch(frame) : replyFrame(frame, Operation.NonReplicated, Buffer.from('polled')));
      await Promise.all(requests);
    } finally {
      await cluster.close();
    }
  });

  it('blocks every target of a still-live committing fetch after its deadline until explicit abandonment', async () => {
    let parked: { frame: Buffer, socket: Socket } | undefined;
    const answer: FrameOverride = (frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) {
        socket.write(provedReply(frame));
        return true;
      }
      if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
      if (!parked) parked = { frame, socket };
      else socket.write(emptyFetch(frame));
      return true;
    };
    const cluster = await startReadinessCluster(answer, answer, (_partition, lookup) => lookup === 1 ? 7 : 9);
    try {
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(5, 3), { autocommit: true, options: { maxWait: 0, requestTimeout: 1_200 } })));
      assert.ok(parked && !parked.socket.destroyed, 'the old request remains live on its original connection');
      await cluster.client.sendCommand(COMMAND_CODE.GetPartitionRoute, serializePartitionRoute(1, 2, 3));
      await cluster.client.sendCommand(COMMAND_CODE.GetPartitionRoute, serializePartitionRoute(1, 2, 5));
      let operationId!: bigint;
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) => {
        assert.ok(error instanceof LaneBlockedError);
        assert.equal(error.partitionId, 3);
        operationId = error.operationId;
        return true;
      });
      assert.equal(framesOf(cluster.primary, Operation.StoreConsumerOffset).length, 0);
      assert.equal(framesOf(cluster.ninth, Operation.StoreConsumerOffset).length, 0);
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(1, 5), { autocommit: true })), (error: unknown) =>
        error instanceof LaneBlockedError && error.operationId === operationId && error.partitionId === 5);
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1), { autocommit: true }));
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(3)));
      await cluster.client.sendCommand(COMMAND_CODE.GetOffset, GET_OFFSET.serialize({
        streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3
      }));
      await assert.rejects(cluster.client.resolveOperation(operationId), (error: unknown) =>
        error instanceof OperationUncertainError && error.operationId === operationId);
      parked.socket.write(emptyFetch(parked.frame));
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) =>
        error instanceof LaneBlockedError && error.operationId === operationId);
      const fetches = framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length;
      cluster.client.abandonOperation(operationId);
      await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, fetches, 'recovery never replays109');
      assert.equal(framesOf(cluster.ninth, Operation.StoreConsumerOffset).length, 1);
    } finally { await cluster.close(); }
  });

  for (const status of [TRANSIENT_NOT_COMMITTED, REQUEST_ALREADY_APPLIED, INVALID_COMMAND, 11001]) {
    it(`preserves healthy committing sections and retains only the section with unknown status ${status}`, async () => {
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) socket.write(provedReply(frame));
        else if (codeOf(frame) === COMMAND_CODE.FetchMessages)
          socket.write(replyFrame(frame, Operation.NonReplicated, fetchReplyBody(
            { partitionId: 1, count: 1, context: EMPTY_PARTITION_CONTEXT }, { partitionId: 3, status })));
        else return false;
        return true;
      });
      try {
        const response = await cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
          fetchBody(offsetTargets(1, 3), { autocommit: true }));
        assert.equal(response.data.readUInt32LE(fetchReplyHeadSize(1) + FETCH_SECTION_FIELD.status), status, 'raw bytes stay unchanged');
        const [healthy, uncertain] = FETCH_MESSAGES.deserialize(response);
        assert.equal(decodeFetchSection(healthy).count, 1);
        assert.ok(uncertain.progressError instanceof FetchProgressUncertainError);
        assert.equal(uncertain.status, uncertain.progressError.errorCode);
        const operationId = uncertain.progressError.operationId!;
        await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, STORE_OFFSET.serialize({
          streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 1, offset: 0n
        }));
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) =>
          error instanceof LaneBlockedError && error.partitionId === 3 && error.operationId === operationId);
        cluster.client.abandonOperation(operationId);
        await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      } finally { await cluster.close(); }
    });
  }

  for (const status of [TRANSIENT_NOT_ACCEPTED, 3024]) {
    it(`keeps a committing section refused with status ${status} a plain refusal that blocks nothing`, async () => {
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) socket.write(provedReply(frame));
        else if (codeOf(frame) === COMMAND_CODE.FetchMessages)
          socket.write(replyFrame(frame, Operation.NonReplicated, fetchReplyBody({ partitionId: 3, status })));
        else return false;
        return true;
      });
      try {
        const [refused] = FETCH_MESSAGES.deserialize(await cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
          fetchBody(offsetTargets(3), { autocommit: true })));
        assert.deepEqual([refused.status, refused.progressError], [status, undefined]);
        await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      } finally { await cluster.close(); }
    });
  }

  for (const malformed of ['missing table', 'duplicate target', 'foreign target'] as const) {
    it(`retains every committing target for a malformed reply with ${malformed}`, async () => {
      const cluster = await startPollCluster((frame, socket) => {
        if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
        const body = malformed === 'missing table' ? Buffer.alloc(0)
          : malformed === 'duplicate target' ? fetchReplyBody({ partitionId: 3 }, { partitionId: 3 })
            : fetchReplyBody({ partitionId: 9 });
        socket.write(replyFrame(frame, Operation.NonReplicated, body));
        return true;
      });
      try {
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
          fetchBody(offsetTargets(1, 3), { autocommit: true })), FetchProgressUncertainError);
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), (error: unknown) =>
          error instanceof LaneBlockedError && error.partitionId === 3 && error.requiresExplicitRecovery &&
          error.errorCode === 14009);
      } finally { await cluster.close(); }
    });
  }

  for (const loss of ['link loss', 'not committed'] as const) {
    it(`ends a committing poll with unknown outcome after ${loss} with 14010 and blocks its partition until abandoned`,
      async () => {
        let polls = 0;
        const cluster = await startPollCluster((frame, socket) => {
          if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) socket.write(provedReply(frame));
          else if (codeOf(frame) !== COMMAND_CODE.PollMessagesDeferred) return false;
          else if (++polls > 1) socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.from('polled')));
          else if (loss === 'link loss') socket.destroy();
          else socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_COMMITTED));
          return true;
        }, undefined, 'TCP', { reconnect: { enabled: true, interval: 10, maxRetries: 5 } });
        const committing = POLL_MESSAGES.serialize({
          streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3,
          pollingStrategy: PollingStrategy.Next, count: 1, autocommit: true, deferred: {}
        });
        try {
          let operationId!: bigint;
          await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred, committing),
            (error: unknown) => {
              assert.ok(error instanceof FetchProgressUncertainError, String(error));
              operationId = error.operationId!;
              return true;
            });
          await cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
          for (const [code, body] of [[COMMAND_CODE.PollMessagesDeferred, committing],
            [COMMAND_CODE.StoreOffset, storeOffsetPayload], [COMMAND_CODE.DeleteConsumerOffset, deleteOffsetPayload]] as const)
            await assert.rejects(cluster.client.sendCommand(code, body), (error: unknown) =>
              error instanceof LaneBlockedError && error.errorCode === PARTITION_LANE_BLOCKED &&
              error.operationId === operationId && error.partitionId === 3);
          assert.equal(polls, 1);
          cluster.client.abandonOperation(operationId);
          await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
          await cluster.client.sendCommand(COMMAND_CODE.PollMessagesDeferred, committing);
          assert.equal(polls, 2);
        } finally { await cluster.close(); }
      });
  }

  it('preserves committing recovery across sign-in, resolves aliases, and separates new incarnations', async () => {
    let incarnation = 7n;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) socket.write(stampedContext(frame).incarnation === 0n
        ? replyFrame(frame, Operation.StoreConsumerOffset, Buffer.alloc(0), HISTORY_UNAVAILABLE) : provedReply(frame));
      else if (codeOf(frame) === COMMAND_CODE.FetchMessages)
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_COMMITTED));
      else return false;
      return true;
    }, (frame, socket) => {
      if (codeOf(frame) !== COMMAND_CODE.GetPartitionRoute) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(1n, incarnation)));
      return true;
    });
    try {
      let operationId!: bigint;
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(3), { autocommit: true })), (error: unknown) => {
        assert.ok(error instanceof FetchProgressUncertainError);
        operationId = error.operationId!;
        return true;
      });
      await cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, STORE_OFFSET.serialize({
        streamId: 'stream', topicId: 'topic', consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 3, offset: 0n
      })), (error: unknown) => error instanceof LaneBlockedError && error.operationId === operationId);
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload,
        { context: EMPTY_PARTITION_CONTEXT }), (error: unknown) =>
        error instanceof LaneBlockedError && error.operationId === operationId);
      incarnation = 8n;
      await cluster.client.sendCommand(COMMAND_CODE.GetPartitionRoute, serializePartitionRoute(1, 2, 3));
      await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      await assert.rejects(cluster.client.resolveOperation(operationId), FetchProgressUncertainError);
      cluster.client.abandonOperation(operationId);
      await assert.rejects(cluster.client.resolveOperation(operationId), OperationNotRetainedError);
      // The server refuses history 0, so the history of the route fills it in.
      await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload, { context: EMPTY_PARTITION_CONTEXT });
      assert.equal(stampedContext(framesOf(cluster.primary, Operation.StoreConsumerOffset).at(-1)!).incarnation,
        incarnation);
    } finally { await cluster.close(); }
  });

  for (const [limit, configuration] of [
    ['count', { maxPendingOperations: 1 }],
    ['bytes', { maxPendingOperationBytes: HEADER_SIZE + fetchBody(offsetTargets(3)).length }]
  ] as const) it(`reserves committing recovery ${limit} before send and releases it on explicit abandonment`, async () => {
    let fetches = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
      socket.write(++fetches === 1
        ? replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_COMMITTED) : emptyFetch(frame));
      return true;
    }, undefined, 'TCP', configuration);
    try {
      let operationId!: bigint;
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(3), { autocommit: true })), (error: unknown) => {
        assert.ok(error instanceof FetchProgressUncertainError);
        operationId = error.operationId!;
        return true;
      });
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(1), { autocommit: true })), isRefusal(TRANSIENT_NOT_ACCEPTED));
      assert.equal(fetches, 1);
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1)));
      cluster.client.abandonOperation(operationId);
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1), { autocommit: true }));
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1), { autocommit: true }));
      assert.equal(fetches, 4);
    } finally { await cluster.close(); }
  });

  it('cancels a sent committing fetch on the server, keeps its reply slot and retains its later unknown reply', async () => {
    let parked: { frame: Buffer, socket: Socket } | undefined;
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) === COMMAND_CODE.CancelDeferredRequest) return true;
      if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
      parked = { frame, socket };
      return true;
    });
    try {
      const cancel = new AbortController();
      let settled = false;
      const pending = cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(3), { autocommit: true }), { signal: cancel.signal });
      void pending.finally(() => { settled = true; }).catch(() => undefined);
      await waitUntil(() => parked !== undefined);
      cancel.abort();
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      await waitUntil(() => framesWith(cluster.primary, COMMAND_CODE.CancelDeferredRequest).length === 1);
      assert.equal(settled, false);
      parked!.socket.write(replyFrame(parked!.frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_COMMITTED));
      await assert.rejects(pending, FetchProgressUncertainError);
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload), LaneBlockedError);
    } finally { await cluster.close(); }
  });

  it('releases a committing fetch canceled behind an active progress lane before any send', async () => {
    let parked: { frame: Buffer, socket: Socket } | undefined;
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
      if (parked) socket.write(emptyFetch(frame));
      else parked = { frame, socket };
      return true;
    }, undefined, 'TCP', { maxPendingOperations: 1 });
    try {
      const active = cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody([{ partitionId: 3, pollingStrategy: PollingStrategy.Next }]));
      await waitUntil(() => parked !== undefined);
      const cancel = new AbortController();
      const waiting = cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(3), { autocommit: true }), { signal: cancel.signal });
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      cancel.abort();
      await assert.rejects(waiting, (error: unknown) => error instanceof Error && error.name === 'AbortError');
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 1);
      parked!.socket.write(emptyFetch(parked!.frame));
      await active;
      for (let index = 0; index < 2; index++)
        await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(3), { autocommit: true }));
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 3);
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.CancelDeferredRequest).length, 0);
    } finally { await cluster.close(); }
  });

  for (const replacement of ['automatic', 'explicit'] as const)
    it(`settles a correlated healthy committing reply before ${replacement} session replacement without false retention`, async () => {
    let first = true;
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) === COMMAND_CODE.FetchMessages) {
        socket.write(first ? Buffer.concat([emptyFetch(frame), evictionFrame(EvictionReason.SessionError)]) : emptyFetch(frame));
        first = false;
      } else if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) socket.write(provedReply(frame));
      else return false;
      return true;
    }, undefined, 'TCP', { reconnect: { enabled: true, interval: 10, maxRetries: 2 }, maxPendingOperations: 1 });
    try {
      let signedOut: Promise<unknown> | undefined;
      if (replacement === 'explicit') cluster.client.once('eviction', () => {
        signedOut = cluster.client.sendCommand(LOGOUT.code, LOGOUT.serialize()).catch(() => undefined);
      });
      const fetching = cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(3), { autocommit: true }));
      if (replacement === 'explicit') {
        await assert.rejects(fetching, isRefusal(UNAUTHENTICATED));
        await signedOut;
        await cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
      } else await fetching;
      await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(3), { autocommit: true }));
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 2);
    } finally { await cluster.close(); }
  });

  it('distinguishes a superseded committing fetch reply from a 40 before the fetch was sent', async () => {
    let reply: (() => void) | undefined;
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
      reply = () => socket.write(replyFrame(frame, Operation.NonReplicated, fetchReplyBody(
        { partitionId: 1, count: 2 }, { partitionId: 2 }, { partitionId: 3, status: 5009 }
      )));
      return true;
    });
    try {
      const body = fetchBody(offsetTargets(1, 2, 3), { autocommit: true });
      const lineage = cluster.client.lineage;
      const fetching = cluster.client.sendCommand(COMMAND_CODE.FetchMessages, body);
      await waitUntil(() => reply !== undefined);
      const relogin = cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
      reply!();
      await assert.rejects(fetching, (error) => {
        assert.ok(error instanceof FetchSessionChangedError);
        assert.equal(error.errorCode, UNAUTHENTICATED);
        assert.deepEqual([...error.partitions], [1]);
        return true;
      });
      await relogin;
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages, body, { lineage }),
        (error) => error instanceof ResponseError && error.errorCode === UNAUTHENTICATED &&
          !(error instanceof FetchSessionChangedError));
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 1);
    } finally { await cluster.close(); }
  });

  it('retains only uncertain partitions and throws FetchProgressUncertainError when explicit session replacement overtakes a partial committing fetch', async () => {
    let heldFetch: { frame: Buffer, socket: Socket } | undefined;
    const cluster = await startPollCluster((frame, socket) => {
      if (codeOf(frame) === COMMAND_CODE.FetchMessages) {
        if (!heldFetch) {
          heldFetch = { frame, socket };
          return true;
        }
        socket.write(emptyFetch(frame));
        return true;
      }
      if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) {
        socket.write(provedReply(frame));
        return true;
      }
      return false;
    }, undefined, 'TCP', { reconnect: { enabled: true, interval: 10, maxRetries: 2 } });
    try {
      const fetching = cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
        fetchBody(offsetTargets(1, 2), { autocommit: true }));
      await waitUntil(() => heldFetch !== undefined);
      const relogin = cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
      // Reply arrives after lineage moved: partition 1 healthy (status 0), partition 2 uncertain (status 57).
      const body = fetchReplyBody(
        { partitionId: 1, status: 0, offset: 0n, count: 1 },
        { partitionId: 2, status: TRANSIENT_NOT_COMMITTED }
      );
      heldFetch!.socket.write(replyFrame(heldFetch!.frame, Operation.NonReplicated, body));
      let operationId!: bigint;
      await assert.rejects(fetching, (error: unknown) => {
        assert.ok(error instanceof FetchProgressUncertainError, String(error));
        assert.ok(error.cause instanceof FetchSessionChangedError);
        assert.deepEqual(error.cause.partitions, new Set([1, 2]));
        operationId = error.operationId!;
        return true;
      });
      await relogin;
      // Healthy partition 1 must NOT be blocked; uncertain partition 2 IS blocked until abandoned.
      await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, STORE_OFFSET.serialize({
        streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 1, offset: 0n
      }));
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, STORE_OFFSET.serialize({
        streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 2, offset: 0n
      })), (error: unknown) => error instanceof LaneBlockedError && error.operationId === operationId);
      cluster.client.abandonOperation(operationId);
      await cluster.client.sendCommand(COMMAND_CODE.StoreOffset, STORE_OFFSET.serialize({
        streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 }, partitionId: 2, offset: 0n
      }));
    } finally { await cluster.close(); }
  });

  const linkLosses: [string, Partial<FetchMessages>, boolean][] = [
    ['retains an uncertain auto-commit fetch and never sends it again', { autocommit: true }, true],
    ['fails a fetch with a Next target with 57 and never sends it again',
      { targets: [{ partitionId: 1, pollingStrategy: PollingStrategy.Next }] }, true],
    ['sends a fetch that commits nothing again', {}, false]
  ];
  for (const [name, request, progress] of linkLosses)
    it(`${name} when its link closes while it waits`, async () => {
      let fetches = 0;
      const cluster = await startPollCluster((frame, socket) => {
        if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
        if (++fetches === 1) socket.destroy();
        else socket.write(emptyFetch(frame));
        return true;
      }, undefined, 'TCP', { reconnect: { enabled: true, interval: 10, maxRetries: 2 } });
      try {
        const fetching = cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1, 2), request));
        if (request.autocommit) await assert.rejects(fetching, FetchProgressUncertainError);
        else if (progress) await assert.rejects(fetching, isRefusal(TRANSIENT_NOT_COMMITTED));
        else await fetching;
        assert.equal(fetches, progress ? 1 : 2);
      } finally {
        await cluster.close();
      }
    });

  it('holds the progress lane of each partition of an auto-commit fetch, while a fetch that commits nothing holds none',
    async () => {
      let parked: { frame: Buffer, socket: Socket } | undefined;
      const cluster = await startPollCluster((frame, socket) => {
        if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) {
          socket.write(replyFrame(frame, Operation.StoreConsumerOffset, metadataResult(0)));
          return true;
        }
        if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
        if (parked) socket.write(emptyFetch(frame));
        else parked = { frame, socket };
        return true;
      });
      try {
        const fetching = cluster.client.sendCommand(COMMAND_CODE.FetchMessages,
          fetchBody(offsetTargets(3, 1), { autocommit: true }));
        void fetching.catch(() => undefined);
        await waitUntil(() => parked !== undefined);
        const storing = cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload);
        void storing.catch(() => undefined);
        await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(3)));
        assert.equal(framesOf(cluster.primary, Operation.StoreConsumerOffset).length, 0,
          'the store waits for the auto-commit fetch');

        parked!.socket.write(emptyFetch(parked!.frame));
        await fetching;
        await storing;
        assert.equal(framesOf(cluster.primary, Operation.StoreConsumerOffset).length, 1);
      } finally {
        await cluster.close();
      }
    });

  it('names a blocked fetch target and its retained operation, frees earlier lanes, and retries after repair', async () => {
    const cancel = new AbortController();
    let stores = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.StoreConsumerOffset) {
        if (++stores === 1) cancel.abort();
        else socket.write(provedReply(frame));
      } else if (codeOf(frame) === COMMAND_CODE.FetchMessages) socket.write(emptyFetch(frame));
      else return false;
      return true;
    });
    try {
      let operationId!: bigint;
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload, { signal: cancel.signal }),
        (error: unknown) => {
          assert.ok(error instanceof OperationUncertainError && error.operationId !== undefined);
          operationId = error.operationId;
          return true;
        });
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.StoreOffset, storeOffsetPayload),
        (error: unknown) => error instanceof LaneBlockedError && error.operationId === operationId && error.partitionId === undefined);
      const request = fetchBody(offsetTargets(5, 1, 3), { autocommit: true });
      await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages, request), (error: unknown) => {
        assert.ok(error instanceof LaneBlockedError);
        assert.equal(error.operationId, operationId);
        assert.equal(error.partitionId, 3);
        return true;
      });
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 0);
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1), { autocommit: true }));
      await cluster.client.resolveOperation(operationId);
      await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, request);
      assert.equal(framesWith(cluster.primary, COMMAND_CODE.FetchMessages).length, 2);
    } finally { await cluster.close(); }
  });

  it('looks up the routes of every target of a fetch refused as not the primary, and only the route of a refused section',
    async () => {
      let fetches = 0;
      const cluster = await startReadinessCluster((frame, socket) => {
        if (codeOf(frame) !== COMMAND_CODE.FetchMessages) return false;
        fetches += 1;
        socket.write(fetches === 1
          ? replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), NOT_PRIMARY)
          : replyFrame(frame, Operation.NonReplicated, fetchReplyBody({ partitionId: 2, status: NOT_PRIMARY })));
        return true;
      }, () => false, (partition, lookup) => partition === 1 && lookup > 1 ? 9 : 7);
      try {
        const groups = () => cluster.client.readinessGroups(1, 2, [1, 2]);
        assert.deepEqual(await groups(), [[1, 2]]);
        await assert.rejects(cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(1, 2))),
          isRefusal(NOT_PRIMARY));
        assert.deepEqual(await groups(), [[2], [1]]);
        await cluster.client.sendCommand(COMMAND_CODE.FetchMessages, fetchBody(offsetTargets(2)));
        assert.deepEqual(await groups(), [[2], [1]]);
        assert.deepEqual([...cluster.lookups], [[1, 2], [2, 3]]);
      } finally {
        await cluster.close();
      }
    });

  it('groups partitions by primary in replica id order, each group in the order asked, and splits a group to fit a fetch',
    async () => {
      const FIRST_OF_MANY = 4;
      const cluster = await startReadinessCluster(() => false, () => false, (partition) => partition === 3 ? 7 : 9);
      try {
        assert.deepEqual(await cluster.client.readinessGroups(1, 2, [2, 3, 1]), [[3], [2, 1]]);
        const many = Array.from({ length: MAX_PARTITIONS_PER_REQUEST + 1 }, (_, index) => index + FIRST_OF_MANY);
        assert.deepEqual(await cluster.client.readinessGroups(1, 2, many),
          [many.slice(0, MAX_PARTITIONS_PER_REQUEST), many.slice(MAX_PARTITIONS_PER_REQUEST)]);
      } finally {
        await cluster.close();
      }
    });
});

describe('connection info', () => {
  it('reports the configured endpoint, then the metadata primary that the roster names', async () => {
    const roster = (frame: Buffer, socket: Socket): boolean => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetClusterMetadata) return false;
      socket.write(replyFrame(frame, Operation.NonReplicated, twoNodeMetadataBody(follower.port, leader.port)));
      return true;
    };
    const leader = await startVsrServer((frame, socket) => {
      if (!roster(frame, socket)) singleNodeHandler(leader.port)(frame, socket);
    });
    const follower = await startVsrServer((frame, socket) => {
      if (!roster(frame, socket)) singleNodeHandler(follower.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(follower.port), heartbeatInterval: 0 });
    try {
      assert.deepEqual(client.connectionInfo(), { protocol: 'tcp', serverAddress: `127.0.0.1:${follower.port}` });
      await client.authenticate({ username: 'iggy', password: 'iggy' });
      assert.deepEqual(client.connectionInfo(), { protocol: 'tcp', serverAddress: `127.0.0.1:${leader.port}` });
    } finally {
      client.destroy();
      await Promise.all([leader.close(), follower.close()]);
    }
  });

  it('writes an IPv6 host in brackets', () => {
    const client = new CommandResponseStream({ ...vsrConfig(8090), options: { host: '::1', port: 8090 } });
    assert.equal(client.connectionInfo().serverAddress, '[::1]:8090');
    client.destroy();
  });
});

describe('disconnect and connect', () => {
  it('fails a parked committing poll as uncertain, and keeps its partition blocked after a new sign-in', async () => {
    let polls = 0;
    const cluster = await startPollCluster((frame) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.PollMessages) return false;
      polls += 1;
      // The first poll parks and gets no reply.
      return polls === 1;
    });
    try {
      await cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
      const parked = cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      await waitUntil(() => polls === 1);
      cluster.client.disconnect();
      let operationId!: bigint;
      await assert.rejects(parked, (error: unknown) => {
        assert.ok(error instanceof FetchProgressUncertainError, String(error));
        operationId = error.operationId!;
        return true;
      });
      assert.equal(cluster.client.isAuthenticated, false);

      await cluster.client.connect();
      await cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
      await assert.rejects(cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload()), (error: unknown) =>
        error instanceof LaneBlockedError && error.errorCode === PARTITION_LANE_BLOCKED &&
        error.operationId === operationId);
      cluster.client.abandonOperation(operationId);
      await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload());
      assert.equal(polls, 2);
    } finally {
      await cluster.close();
    }
  });

  it('ends a call paused in backoff on disconnect() immediately so a new call on the same lane succeeds', async () => {
    let createCalls = 0;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
        createCalls += 1;
        if (createCalls <= 5) {
          socket.write(replyFrame(frame, Operation.CreateStream, Buffer.alloc(0), 88));
          return;
        }
        socket.write(replyFrame(frame, Operation.CreateStream, metadataResult(0)));
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({ ...vsrConfig(server.port), heartbeatInterval: 0 });
    try {
      await client.authenticate(vsrConfig(server.port).credentials);
      const first = client.sendCommand(COMMAND_CODE.CreateStream, Buffer.from([1, 0, 0, 0]));
      // Wait for the 5th 88 refusal to reach the client so it is paused in the 800 ms lifecycle backoff.
      await waitUntil(() => createCalls === 5);
      await new Promise((resolve) => setTimeout(resolve, 20));
      const startedAt = Date.now();
      client.disconnect();
      await assert.rejects(first, (error: unknown) => error instanceof ResponseError && error.errorCode === UNAUTHENTICATED);
      assert.ok(Date.now() - startedAt < 250, 'paused call did not end immediately on disconnect()');
      await client.connect();
      await client.authenticate(vsrConfig(server.port).credentials);
      await client.sendCommand(COMMAND_CODE.CreateStream, Buffer.from([1, 0, 0, 0]), { deadline: Date.now() + 300 });
      assert.equal(createCalls, 6);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  it('cancels background connectBootstrap() retries when the last connect() caller aborts', async () => {
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const port = server.port;
    await server.close();
    const client = new CommandResponseStream({
      ...vsrConfig(port),
      heartbeatInterval: 0,
      reconnect: { enabled: true, interval: 40, maxRetries: 10 }
    });
    try {
      const controller = new AbortController();
      const connecting = client.connect({ signal: controller.signal });
      await new Promise((resolve) => setTimeout(resolve, 25));
      controller.abort(new Error('cancelled connect'));
      await assert.rejects(connecting, /cancelled connect/);
      await server.reopen();
      await new Promise((resolve) => setTimeout(resolve, 150));
      assert.equal(server.sockets.size, 0, 'cancelled connect() still opened a socket after reopen');
    } finally {
      client.destroy();
      await server.close();
    }
  });

  const isSignedOut = (error: unknown): boolean => error instanceof ResponseError && error.errorCode === UNAUTHENTICATED;

  for (const automatic of [false, true]) {
    for (const phase of ['is still queued', 'dials', 'waits for its reply', 'reads its roster'] as const) {
      it(`ends ${automatic ? 'an automatic' : 'an explicit'} sign-in that ${phase}`, async (context) => {
        const server = await startVsrServer((frame, socket) => {
          const first = frame[REQUEST_OFFSET.operation] === Operation.Register && framesOf(server, Operation.Register).length === 1;
          const firstRoster = frame[REQUEST_OFFSET.operation] === Operation.NonReplicated &&
            frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata &&
            countCommand(server, COMMAND_CODE.GetClusterMetadata) === 1;
          if (phase === 'reads its roster' && firstRoster) return;
          if (!first || phase !== 'waits for its reply') singleNodeHandler(server.port)(frame, socket);
        });
        const client = new CommandResponseStream(vsrConfig(server.port));
        const dial = context.mock.method(IggyConnection.prototype, 'connect');
        if (phase === 'dials')
          dial.mock.mockImplementationOnce((signal: AbortSignal) => new Promise((_resolve, reject) => {
            signal.addEventListener('abort', () => { reject(signal.reason); });
          }));
        const call = () => client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
        try {
          const earlier = (automatic ? call() : client.authenticate({ username: 'caller', password: 'secret' }))
            .catch((error: unknown) => error);
          if (phase === 'dials') await waitUntil(() => dial.mock.callCount() === 1);
          if (phase === 'waits for its reply') await waitUntil(() => framesOf(server, Operation.Register).length === 1);
          if (phase === 'reads its roster') await waitUntil(() => countCommand(server, COMMAND_CODE.GetClusterMetadata) === 1);
          const dials = dial.mock.callCount();

          client.disconnect();

          const refusal = await earlier;
          assert.ok(isSignedOut(refusal), String(refusal));
          assert.equal(dial.mock.callCount(), dials);
          assert.equal(client.isAuthenticated, false);
          // A sign-in of the caller that fails leaves nobody to sign in as.
          if (!automatic) await assert.rejects(call(), isSignedOut);
          else await call();
          await client.authenticate({ username: 'caller', password: 'secret' });
        } finally { client.destroy(); await server.close(); }
      });
    }
  }

  it('signs in on the link that connect dialed', async (context) => {
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const client = new CommandResponseStream(vsrConfig(server.port));
    const dial = context.mock.method(IggyConnection.prototype, 'connect');
    try {
      await client.connect();
      await client.authenticate({ username: 'iggy', password: 'iggy' });
      await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      assert.equal(dial.mock.callCount(), 1);

      client.disconnect();
      await client.connect();
      await client.authenticate({ username: 'iggy', password: 'iggy' });
      assert.equal(dial.mock.callCount(), 2);
    } finally { client.destroy(); await server.close(); }
  });

  it('starts no dial for a connect that is already cancelled or past its deadline', async (context) => {
    const server = await startVsrServer((frame, socket) => singleNodeHandler(server.port)(frame, socket));
    const client = new CommandResponseStream(vsrConfig(server.port));
    const dial = context.mock.method(IggyConnection.prototype, 'connect');
    try {
      await assert.rejects(client.connect({ signal: AbortSignal.abort() }), { name: 'AbortError' });
      await assert.rejects(client.connect({ deadline: Date.now() - 1 }), VsrResponseTimeoutError);
      assert.equal(dial.mock.callCount(), 0);
      await client.connect();
      assert.equal(dial.mock.callCount(), 1);
    } finally { client.destroy(); await server.close(); }
  });

  it('signs in for a call that starts while an older sign-in still ends', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] !== Operation.Register || framesOf(server, Operation.Register).length > 1)
        singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    const call = () => client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
    try {
      const earlier = call().catch((error: unknown) => error);
      await waitUntil(() => framesOf(server, Operation.Register).length === 1);

      client.disconnect();
      const later = call();

      assert.ok(isSignedOut(await earlier));
      await later;
      assert.equal(client.isAuthenticated, true);
      assert.equal(framesOf(server, Operation.Register).length, 2);
    } finally { client.destroy(); await server.close(); }
  });

  // As in the Rust SDK: a new session cannot replay the write, so it does not block the lane of that session.
  it('forgets a write whose outcome is unknown, and frees its lane', async () => {
    let refused = false;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.CreateStream) {
        // 85 leaves the outcome unknown.
        socket.write(replyFrame(frame, Operation.CreateStream, refused ? metadataResult(0) : Buffer.alloc(0), refused ? 0 : 85));
        refused = true;
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    const create = () => client.sendCommand(COMMAND_CODE.CreateStream, Buffer.alloc(0));
    try {
      let operationId!: bigint;
      await assert.rejects(create(), (error: unknown) => {
        assert.ok(error instanceof OperationUncertainError);
        operationId = error.operationId!;
        return true;
      });
      await assert.rejects(create(), LaneBlockedError);

      client.disconnect();

      await assert.rejects(client.resolveOperation(operationId), OperationNotRetainedError);
      await create();
    } finally { client.destroy(); await server.close(); }
  });

  it('signs in again by itself on the next call after a disconnect', async () => {
    const cluster = await startPollCluster();
    try {
      await cluster.client.authenticate({ username: 'iggy', password: 'iggy' });
      cluster.client.disconnect();
      assert.equal(cluster.client.isAuthenticated, false);
      await cluster.client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
      assert.equal(cluster.client.isAuthenticated, true);
    } finally {
      await cluster.close();
    }
  });

  for (const commit of [CommitPolicy.Manual, CommitPolicy.OnRead] as const) {
    it(`keeps the client disconnected when a ${commit.kind} reader is open until the application calls again`, async () => {
      const server = await startVsrServer((frame, socket) => {
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (code === COMMAND_CODE.FetchMessages) {
          socket.write(replyFrame(frame, Operation.NonReplicated, fetchReplyBody()));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream({
        ...vsrConfig(server.port), heartbeatInterval: 0,
        reconnect: { enabled: false, interval: 10, maxRetries: 0 }
      });
      const reader = await PartitionReader.open(async () => client, {
        streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 },
        partitions: [0], options: { commit, maxWait: 0 }, retryInterval: 15
      });
      try {
        await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
        assert.equal(framesOf(server, Operation.Register).length, 1);
        client.disconnect();
        await waitUntil(() => server.sockets.size === 0);
        await sleep(80);
        assert.equal(client.isAuthenticated, false);
        assert.equal(server.sockets.size, 0);
        assert.equal(framesOf(server, Operation.Register).length, 1);
        // An application call signs in again cleanly.
        await client.sendCommand(COMMAND_CODE.GetStats, Buffer.alloc(0));
        assert.equal(client.isAuthenticated, true);
        assert.equal(framesOf(server, Operation.Register).length, 2);
      } finally {
        await reader.close();
        client.destroy();
        await server.close();
      }
    });
  }

  it('ends open readers and consumers when destroy() is called on the client', async () => {
    const server = await startVsrServer((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.FetchMessages) return;
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream({
      ...vsrConfig(server.port), heartbeatInterval: 0,
      reconnect: { enabled: false, interval: 10, maxRetries: 0 }
    });
    const reader = await PartitionReader.open(async () => client, {
      streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 1 },
      partitions: [0], options: { commit: CommitPolicy.Manual, maxWait: 1_000 }, retryInterval: 15
    });
    const errors: unknown[] = [];
    const consumer = new IggyConsumer(await PartitionReader.open(async () => client, {
      streamId: 1, topicId: 2, consumer: { kind: ConsumerKind.Single, id: 2 },
      partitions: [0], options: { commit: CommitPolicy.Manual, maxWait: 1_000 }, retryInterval: 15
    }), undefined, (error) => errors.push(error));
    try {
      const nextCall = reader.next();
      const consumeCall = consumer.consume(async () => undefined);
      await waitUntil(() => countCommand(server, COMMAND_CODE.FetchMessages) >= 1);
      client.destroy();
      await assert.rejects(nextCall, (error: unknown) => error instanceof Error && error.message === 'client destroyed');
      await assert.rejects(consumeCall, (error: unknown) => error instanceof Error && error.message === 'client destroyed');
      // Worker promises exit promptly with no lingering retry timers.
      await Promise.race([
        (reader as unknown as { worker: Promise<void> }).worker,
        sleep(500).then(() => { throw new Error('reader worker did not exit after destroy'); })
      ]);
      assert.equal(errors.length, 0);
    } finally {
      client.destroy();
      await server.close();
    }
  });
});

describe('epoch-aware partition routing', () => {
  for (const [streamId, topicId] of [['stream', 2], [1, 'topic'], [1, 2]] as const) {
    it(`accepts an older history only after a rename with newer metadata for ${streamId}/${topicId}`, async () => {
      const numeric = typeof streamId === 'number' && typeof topicId === 'number';
      const replies = [routingBody(10n, 9n), routingBody(10n, 4n), routingBody(11n, 4n), routingBody(12n, 10n)];
      const route = (frame: Buffer, socket: Socket) => {
        if (frame.readUInt32LE(REQUEST_OFFSET.reserved) !== COMMAND_CODE.GetPartitionRoute) return false;
        socket.write(replyFrame(frame, Operation.NonReplicated, replies.shift()!));
        return true;
      };
      const cluster = await startPollCluster(route, route);
      try {
        for (let index = 0; index < 2; index++)
          await cluster.client.partitionCount(streamId, topicId, { deadline: Date.now() + 2_000 });
        const send = SEND_MESSAGES.serialize({ streamId, topicId, partition: Partitioning.PartitionId(0),
          messages: [{ payload: 'after rename' }] });
        await cluster.client.sendCommand(COMMAND_CODE.SendMessages, send);
        const [sent] = framesOf(cluster.primary, Operation.SendMessages);
        assert.equal(sent.readBigUInt64LE(REQUEST_OFFSET.partitionIncarnation), numeric ? 10n : 4n);
        assert.equal(replies.length, numeric ? 0 : 1);
      } finally { await cluster.close(); }
    });
  }

  it('decodes an in-flight status reply with the protocol from before a rebind', async () => {
    let pending: Buffer | undefined;
    const server = await startVsrServer((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      const operation = frame[REQUEST_OFFSET.operation];
      if (code === COMMAND_CODE.GetClusterOperation) {
        pending = replyFrame(frame, operation);
      } else if (code === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, operation, Buffer.alloc(0), 98));
      } else if (code === COMMAND_CODE.BindSession) {
        const response = registerReplyBody();
        response.writeUInt32LE(IGGY_PROTOCOL_VERSION, 16);
        socket.write(replyFrame(frame, operation, response.subarray(4)));
      } else if (code === COMMAND_CODE.GetPartitionEpochRoute) {
        assert.ok(pending);
        socket.write(pending);
        const route = Buffer.alloc(33);
        route.writeBigUInt64LE(1n, 0);
        route.writeBigUInt64LE(1n, 8);
        route.writeBigUInt64LE(7n, 16);
        route.writeUInt32LE(4, 28);
        socket.write(replyFrame(frame, operation, route));
      } else {
        singleNodeHandler(server.port)(frame, socket);
      }
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    try {
      const options = { deadline: Date.now() + 2_000 };
      const status = client.sendCommand(GET_CLUSTER_OPERATION.code, GET_CLUSTER_OPERATION.serialize(), options);
      await waitUntil(() => pending !== undefined);
      const [reply] = await Promise.all([status, client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, options)]);
      assert.equal(reply.protocolVersion, IGGY_PROTOCOL_VERSION_MIN);
      assert.equal(countCommand(server, COMMAND_CODE.GetPartitionEpochRoute), 1);
    } finally {
      client.destroy();
      await server.close();
    }
  });

  for (const [fallback, description] of [
    [undefined, 'binds before discovery and follows a lower view in a newer epoch'],
    [IGGY_PROTOCOL_VERSION_MIN, 'falls back to static routes for a legacy replica'],
    [PLACEMENT_STATUS_PROTOCOL, 'upgrades the fallback bind to the epoch version supported by the replica']
  ] as const) {
    it(description, async () => {
      const binds: number[] = [];
      let lookups = 0;
      let sends = 0;
      const server = await startVsrServer((frame, socket) => {
        const operation = frame[REQUEST_OFFSET.operation];
        const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
        if (operation === Operation.Register || code === COMMAND_CODE.BindSession) {
          const response = registerReplyBody();
          response.writeUInt32LE(operation === Operation.Register ? IGGY_PROTOCOL_VERSION :
            fallback ?? IGGY_PROTOCOL_VERSION, 16);
          if (operation === Operation.Register) {
            socket.write(replyFrame(frame, operation, response));
          } else {
            binds.push(frame.readUInt32LE(HEADER_SIZE));
            if (fallback && binds.length === 1) socket.write(replyFrame(frame, operation, Buffer.alloc(0), 14003));
            else socket.write(replyFrame(frame, operation, response.subarray(4)));
          }
          return;
        }
        if (code === COMMAND_CODE.GetPartitionEpochRoute) {
          const route = Buffer.alloc(33);
          const [epoch, view] = [[3, 10], [3, 10], [4, 0]][lookups++];
          route.writeBigUInt64LE(1n, 0);
          route.writeBigUInt64LE(BigInt(epoch), 8);
          route.writeBigUInt64LE(lookups === 2 ? 6n : 7n, 16);
          route.writeUInt32LE(view, 24);
          route.writeUInt32LE(4, 28);
          socket.write(replyFrame(frame, operation, route));
          return;
        }
        if (operation === Operation.SendMessages && !fallback && ++sends === 1) {
          socket.write(replyFrame(frame, operation, Buffer.alloc(0), NOT_PRIMARY));
          return;
        }
        singleNodeHandler(server.port)(frame, socket);
      });
      const client = new CommandResponseStream(vsrConfig(server.port));
      try {
        await client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 2_000 });
        const negotiated = IGGY_PROTOCOL_VERSION | ROUTES_BY_EPOCH;
        assert.equal(server.frames[0].readUInt32LE(HEADER_SIZE), IGGY_PROTOCOL_VERSION_MIN);
        assert.equal(server.frames[1].readUInt32LE(REQUEST_OFFSET.reserved), COMMAND_CODE.BindSession);
        assertSharedBinding(server.frames[0], server.frames[1]);
        const expected = [negotiated];
        if (fallback) expected.push(IGGY_PROTOCOL_VERSION_MIN);
        if (fallback === PLACEMENT_STATUS_PROTOCOL) expected.push(fallback | ROUTES_BY_EPOCH);
        assert.deepEqual(binds, expected);
        const legacy = fallback === IGGY_PROTOCOL_VERSION_MIN;
        assert.equal(countCommand(server, COMMAND_CODE.GetPartitionRoute), legacy ? 1 : 0);
        assert.equal(lookups, legacy ? 0 : fallback ? 1 : 3);
        if (!fallback) {
          const writes = framesOf(server, Operation.SendMessages);
          assert.equal(writes.length, 2);
          assert.deepEqual(writes[0], writes[1]);
        }
      } finally {
        client.destroy();
        await server.close();
      }
    });
  }
});

describe('moved primary reconfirmation', () => {
  it('accepts the refused tuple only from the same primary after it catches up', async () => {
    const lookups: number[] = [];
    const sends: Buffer[] = [];
    const handler = (replica: number): FrameOverride => (frame, socket) => {
      const operation = frame[REQUEST_OFFSET.operation];
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (operation === Operation.Register || code === COMMAND_CODE.BindSession) {
        const registration = registerReplyBody();
        registration.writeUInt32LE(IGGY_PROTOCOL_VERSION, 16);
        socket.write(replyFrame(frame, operation, operation === Operation.Register ? registration : registration.subarray(4)));
        return true;
      }
      if (code === COMMAND_CODE.GetPartitionEpochRoute) {
        lookups.push(replica);
        const route = Buffer.alloc(33);
        route.writeBigUInt64LE(1n, 0);
        route.writeBigUInt64LE(1n, 8);
        route.writeBigUInt64LE(lookups.length === 1 ? 21n : 24n, 16);
        route.writeUInt32LE(2, 24);
        route.writeUInt32LE(4, 28);
        route.writeUInt8(7, 32);
        socket.write(replyFrame(frame, operation, route));
        return true;
      }
      if (operation !== Operation.SendMessages) return false;
      sends.push(frame);
      socket.write(sends.length === 1 ? replyFrame(frame, operation, Buffer.alloc(0), NOT_PRIMARY) : provedReply(frame));
      return true;
    };
    const cluster = await startPollCluster(handler(7), handler(0));
    try {
      await cluster.client.sendCommand(COMMAND_CODE.SendMessages, explicitSend, { deadline: Date.now() + 2_000 });
      assert.deepEqual(lookups, [0, 7]);
      assert.equal(sends.length, 2);
      assert.deepEqual(sends[0], sends[1]);
      assert.equal(framesOf(cluster.coordinator, Operation.SendMessages).length, 0);
    } finally { await cluster.close(); }
  });

  it('decides namespace-miss finality from the reply leader even when a lagging replica has a lower commit', async () => {
    let coordinatorReads = 0;
    let routeReads = 0;
    const cluster = await startPollCluster((frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        // Primary (replica 7) is now the real leader at commit 10.
        const reply = replyFrame(frame, Operation.NonReplicated, metadataBody([
          { port: cluster.coordinator.port, replicaId: 0, role: 1 },
          { port: cluster.primary.port, replicaId: 7, role: 0 }
        ]));
        reply.writeBigUInt64LE(10n, REPLY_OFFSET.commit);
        socket.write(reply);
        return true;
      }
      if (code === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated, routingBody(0n, LIVE_INCARNATION, 7)));
        return true;
      }
      return false;
    }, (frame, socket) => {
      const code = frame.readUInt32LE(REQUEST_OFFSET.reserved);
      if (code === COMMAND_CODE.GetClusterMetadata) {
        coordinatorReads += 1;
        // First roster names coordinator (0) as leader at commit 10; later lagging roster (commit 5) names replica 7.
        const reply = replyFrame(frame, Operation.NonReplicated, metadataBody(
          coordinatorReads === 1
            ? [{ port: cluster.coordinator.port, replicaId: 0, role: 0 }, { port: cluster.primary.port, replicaId: 7, role: 1 }]
            : [{ port: cluster.coordinator.port, replicaId: 0, role: 1 }, { port: cluster.primary.port, replicaId: 7, role: 0 }]
        ));
        reply.writeBigUInt64LE(coordinatorReads === 1 ? 10n : 5n, REPLY_OFFSET.commit);
        socket.write(reply);
        return true;
      }
      if (code === COMMAND_CODE.GetPartitionRoute) {
        routeReads += 1;
        // Lagging old leader replies 2010 (topic not found); its roster check then names replica 7 at commit 5.
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 2010));
        return true;
      }
      return false;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      // Close primary temporarily so coordinator is the only connected link during the lagging roster check,
      // then let the retry succeed against the new leader once it reconnects.
      const response = await cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(),
        { deadline: Date.now() + 2_000 });
      assert.equal(response.status, 0);
      assert.ok(routeReads >= 1);
      assert.ok(coordinatorReads >= 2);
    } finally { await cluster.close(); }
  });

  it('keeps the first roster verdict for a namespace miss when the second replica fails its roster check', async () => {
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetClusterMetadata) {
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), TRANSIENT_NOT_ACCEPTED));
        return true;
      }
      return false;
    }, (frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.GetPartitionRoute) {
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), 2010));
        return true;
      }
      return false;
    });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => countCommand(cluster.primary, COMMAND_CODE.BindSession) === 1);
      await assert.rejects(cluster.client.sendCommand(POLL_MESSAGES.code, groupPollPayload(),
        { deadline: Date.now() + 2_000 }),
      (error: unknown) => error instanceof ResponseError && error.errorCode === 2010);
    } finally { await cluster.close(); }
  });

  it('backs off heartbeat restarts after a lasting bind refusal instead of redialing on every tick', async () => {
    let binds = 0;
    const cluster = await startPollCluster((frame, socket) => {
      if (frame.readUInt32LE(REQUEST_OFFSET.reserved) === COMMAND_CODE.BindSession) {
        binds += 1;
        socket.write(replyFrame(frame, Operation.NonReplicated, Buffer.alloc(0), INVALID_COMMAND));
        return true;
      }
      return false;
    }, undefined, 'TCP', { reconnect: { enabled: true, interval: 120, maxRetries: 2 }, heartbeatInterval: 20 });
    try {
      await cluster.client.authenticate(vsrConfig(cluster.coordinator.port).credentials);
      await waitUntil(() => binds === 1);
      // Several 20 ms heartbeat ticks pass inside the 120 ms initial backoff window: must not redial on every tick.
      await sleep(70);
      assert.equal(binds, 1);
      await waitUntil(() => binds === 2);
    } finally { await cluster.close(); }
  });

  it('keeps sessionState destroyed across disconnect and late login failure after destroy()', async () => {
    let releaseRegister!: () => void;
    const server = await startVsrServer((frame, socket) => {
      if (frame[REQUEST_OFFSET.operation] === Operation.Register) {
        void new Promise<void>((resolve) => { releaseRegister = resolve; }).then(() => {
          if (!socket.destroyed)
            socket.write(replyFrame(frame, Operation.Register, Buffer.alloc(0), INVALID_CREDENTIALS));
        });
        return;
      }
      singleNodeHandler(server.port)(frame, socket);
    });
    const client = new CommandResponseStream(vsrConfig(server.port));
    const states: SessionChange[] = [];
    // Strict typed overload check for RawClient.on('session', (change: SessionChange) => void).
    const raw: RawClient = client;
    raw.on('session', (change: SessionChange) => { states.push(change); });
    try {
      const login = client.authenticate({ username: 'iggy', password: 'iggy' });
      await waitUntil(() => releaseRegister !== undefined);
      client.destroy();
      client.disconnect();
      releaseRegister();
      await assert.rejects(login);
      assert.equal(client.sessionState, 'destroyed');
      assert.deepEqual(states.map((change) => change.state), ['destroyed']);
    } finally {
      await server.close();
    }
  });
});
