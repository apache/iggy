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
import { once } from 'node:events';
import { createServer, type AddressInfo, type Socket } from 'node:net';
import { describe, it } from 'node:test';
import { COMMAND_CODE } from '../wire/command.code.js';
import { DeserializeError } from '../wire/error.utils.js';
import {
  FETCH_MESSAGES, FETCH_SECTION_FIELD, fetchReplyHeadSize, type FetchTarget
} from '../wire/message/fetch-messages.command.js';
import { sendMessages } from '../wire/message/send-messages.command.js';
import { Partitioning } from '../wire/message/partitioning.utils.js';
import { PollingStrategy } from '../wire/message/poll.utils.js';
import { ConsumerKind, type ConsumerKindValue } from '../wire/offset/offset.utils.js';
import { Command, HEADER_SIZE, REPLY_OFFSET, REQUEST_OFFSET } from '../wire/vsr/header.js';
import { Operation } from '../wire/vsr/operation.js';
import { serializeIdentifier } from '../wire/identifier.utils.js';
import {
  RACKS_RETRY_MS, RACKS_TTL_MS, REPLICA_READ_PAUSE_MS, RackCache, deserializeNodeRacks, preferredPartitions
} from './client.racks.js';
import { CommandResponseStream } from './client.socket.js';

const RACK = 'zone-a';
const PRIMARY = 0;
const TOPIC = 'topic';
const NOT_PRIMARY = 89;
const INVALID_COMMAND = 3;
const UNAUTHENTICATED = 40;
const UNAUTHORIZED = 41;
const TOPIC_ID_NOT_FOUND = 2010;
const PARTITIONS_COUNT = 4;
/** The most routes that a client keeps. */
const MAX_PARTITION_ROUTES = 4096;
/** How long a balanced send keeps the set it computed once every primary is known. */
const BALANCED_PARTITIONS_TTL_MS = 1_000;

const racks = (): RackCache => {
  const cache = new RackCache();
  cache.setNodes(new Map([[0, 'zone-b'], [1, RACK], [2, RACK], [3, 'zone-c']]));
  cache.setTopic(TOPIC, new Map([0, 1, 2, 3].map((partition) => [partition, [0, 1, 2, 3]])));
  return cache;
};

const readNodes = (cache: RackCache, rack: string, partitions: number[], primary: number, now: number): number[] =>
  cache.readNodes(rack, TOPIC, partitions, partitions.map(() => primary), now);

const nodeRacksBody = (nodes: [number, string][]): Buffer => Buffer.concat([Buffer.from([nodes.length]),
  ...nodes.map(([node, rack]) => Buffer.concat([Buffer.from([node, Buffer.byteLength(rack)]), Buffer.from(rack)]))]);

const NODE_RACKS = nodeRacksBody([[0, 'zone-b'], [1, RACK], [2, 'zone-b']]);

describe('rack cache', () => {
  it('spreads the partitions over the in-sync replicas in the rack', () => {
    assert.deepEqual(readNodes(racks(), RACK, [0, 1, 2, 3], PRIMARY, 0), [1, 2, 1, 2]);
  });

  it('reads from the primary when it is in the rack or no replica is there', () => {
    const cache = racks();
    assert.deepEqual(readNodes(cache, RACK, [1], 2, 0), [2]);
    assert.deepEqual(readNodes(cache, 'zone-c', [1], PRIMARY, 0), [3]);
    assert.deepEqual(readNodes(cache, 'zone-d', [1], PRIMARY, 0), [PRIMARY]);
    assert.deepEqual(cache.readNodes(RACK, 'other', [0], [PRIMARY], 0), [PRIMARY]);
  });

  it('skips a replica out of sync', () => {
    const cache = racks();
    cache.setTopic(TOPIC, new Map([[0, [0, 2, 3]]]));
    assert.deepEqual(readNodes(cache, RACK, [0, 1], PRIMARY, 0), [2, PRIMARY]);
  });

  it('reads elsewhere from a paused node or partition until the pause ends', () => {
    const cache = racks();
    const now = 1_000;
    cache.pauseNode(1, now);
    cache.pausePartitions(TOPIC, [1], now);
    assert.deepEqual(readNodes(cache, RACK, [0, 1], PRIMARY, now), [2, PRIMARY]);
    assert.deepEqual(readNodes(cache, RACK, [0, 1], PRIMARY, now + REPLICA_READ_PAUSE_MS), [1, 2]);
  });

  it('hands each due lookup to one caller per TTL', () => {
    const cache = new RackCache();
    assert.equal(cache.claimNodes(0), true);
    assert.equal(cache.claimNodes(0), false);
    assert.equal(cache.claimNodes(RACKS_TTL_MS), true);
    assert.equal(cache.claimTopic(TOPIC, 0), true);
    assert.equal(cache.claimTopic(TOPIC, 0), false);
  });

  it('looks a failed lookup up again after a second, and a cancelled one at once', () => {
    const cache = new RackCache();
    assert.equal(cache.claimNodes(0), true);
    cache.retryNodes(0);
    assert.equal(cache.claimNodes(RACKS_RETRY_MS - 1), false);
    assert.equal(cache.claimNodes(RACKS_RETRY_MS), true);
    cache.releaseNodes();
    assert.equal(cache.claimNodes(RACKS_RETRY_MS), true);
    assert.equal(cache.claimTopic(TOPIC, 0), true);
    cache.retryTopic(TOPIC, 0);
    assert.equal(cache.claimTopic(TOPIC, RACKS_RETRY_MS - 1), false);
    assert.equal(cache.claimTopic(TOPIC, RACKS_RETRY_MS), true);
    cache.releaseTopic(TOPIC);
    assert.equal(cache.claimTopic(TOPIC, RACKS_RETRY_MS), true);
  });

  it('knows whether any node is in a rack', () => {
    assert.equal(racks().hasRack(RACK), true);
    assert.equal(racks().hasRack('zone-d'), false);
    assert.equal(new RackCache().hasRack(RACK), false);
  });

  it('prefers the partitions with a primary in the rack or not known yet', () => {
    assert.deepEqual(preferredPartitions(5, (partition) => partition === 0 || partition === 3 ? true
      : partition === 1 ? false : undefined), { partitions: [0, 2, 3, 4], everyPrimaryKnown: false });
    assert.deepEqual(preferredPartitions(3, (partition) => partition === 1 ? undefined : false),
      { partitions: [], everyPrimaryKnown: false });
    assert.deepEqual(preferredPartitions(2, (partition) => partition === 1),
      { partitions: [1], everyPrimaryKnown: true });
  });

  it('moves the destinations of a topic only when a node that reads one of its partitions may change', () => {
    const cache = racks();
    const inSync = (partition1: number[]) =>
      new Map([0, 1, 2, 3].map((partition) => [partition, partition === 1 ? partition1 : [0, 1, 2, 3]]));
    const initial = cache.destinations(TOPIC);
    const initialOther = cache.destinations('other');

    cache.setNodes(new Map([[0, 'zone-b'], [1, RACK], [2, RACK], [3, 'zone-c']]));
    cache.setTopic(TOPIC, inSync([0, 1, 2, 3]));
    assert.equal(cache.destinations(TOPIC), initial, 'an identical lookup moves nothing');

    cache.setTopic(TOPIC, inSync([0, 2, 3]));
    const changed = cache.destinations(TOPIC);
    assert.notEqual(changed, initial, 'partition 1 left an in-sync replica in the rack');
    assert.equal(cache.destinations('other'), initialOther, 'the in-sync replicas of another topic did not change');

    cache.moveDestinations(TOPIC);
    const split = cache.destinations(TOPIC);
    assert.notEqual(split, changed, 'a fetch found its partitions on more than one node');

    cache.setNodes(new Map([[0, 'zone-b'], [1, RACK], [2, RACK], [3, RACK]]));
    assert.notEqual(cache.destinations(TOPIC), split, 'node 3 moved into the rack');
    assert.notEqual(cache.destinations('other'), initialOther, 'the racks of the nodes move every topic');
  });

  it('reads a node racks reply and refuses a malformed one', () => {
    assert.deepEqual(deserializeNodeRacks(nodeRacksBody([[0, 'zone-b'], [2, RACK]])),
      new Map([[0, 'zone-b'], [2, RACK]]));
    for (const malformed of [[2, 1, 0, 1, 0], [1, 1, 3, 97], [0, 9], []])
      assert.throws(() => deserializeNodeRacks(Buffer.from(malformed)), DeserializeError);
  });
});

type Node = { port: number, frames: Buffer[], close: () => Promise<void> };

const startNode = async (handler: (frame: Buffer, socket: Socket) => void): Promise<Node> => {
  const frames: Buffer[] = [];
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    socket.on('error', () => {});
    let pending = Buffer.alloc(0);
    socket.on('data', (data: Buffer) => {
      pending = Buffer.concat([pending, data]);
      while (pending.length >= HEADER_SIZE && pending.length >= pending.readUInt32LE(REQUEST_OFFSET.size)) {
        const frame = Buffer.from(pending.subarray(0, pending.readUInt32LE(REQUEST_OFFSET.size)));
        pending = pending.subarray(frame.length);
        frames.push(frame);
        handler(frame, socket);
      }
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {
    port: (server.address() as AddressInfo).port, frames,
    close: () => new Promise((resolve) => {
      for (const socket of sockets) socket.destroy();
      server.close(() => resolve());
    })
  };
};

const reply = (request: Buffer, body: Buffer = Buffer.alloc(0), status = 0): Buffer => {
  const frame = Buffer.alloc(HEADER_SIZE + body.length);
  frame.writeUInt32LE(frame.length, REPLY_OFFSET.size);
  frame.writeUInt8(Command.Reply, REPLY_OFFSET.command);
  frame.writeUInt8(request[REQUEST_OFFSET.operation], REPLY_OFFSET.operation);
  frame.writeUInt32LE(status, REPLY_OFFSET.status);
  frame.writeBigUInt64LE(request.readBigUInt64LE(REQUEST_OFFSET.request), REPLY_OFFSET.request);
  request.copy(frame, REPLY_OFFSET.client, REQUEST_OFFSET.client, REQUEST_OFFSET.client + 16);
  request.copy(frame, REPLY_OFFSET.requestChecksum, REQUEST_OFFSET.requestChecksum, REQUEST_OFFSET.requestChecksum + 16);
  frame.writeBigUInt64LE(request.readBigUInt64LE(REQUEST_OFFSET.partitionIncarnation), REPLY_OFFSET.partitionIncarnation);
  body.copy(frame, HEADER_SIZE);
  return frame;
};

const registerBody = (): Buffer => {
  const version = Buffer.from('0.0.0');
  const body = Buffer.alloc(4 + 17 + version.length);
  body.writeUInt32LE(7, 4);
  body.writeBigUInt64LE(42n, 8);
  body.writeUInt8(version.length, 20);
  version.copy(body, 21);
  return body;
};

const rosterBody = (ports: number[]): Buffer => {
  const name = Buffer.from('iggy-cluster');
  const header = Buffer.alloc(8 + name.length);
  header.writeUInt32LE(name.length, 0);
  name.copy(header, 4);
  header.writeUInt32LE(ports.length, 4 + name.length);
  return Buffer.concat([header, ...ports.map((port, replicaId) => {
    const nodeName = Buffer.from(`iggy-node-${replicaId}`);
    const ip = Buffer.from('127.0.0.1');
    const node = Buffer.alloc(1 + 4 + nodeName.length + 4 + ip.length + 10);
    let offset = node.writeUInt8(replicaId, 0);
    offset = node.writeUInt32LE(nodeName.length, offset);
    offset += nodeName.copy(node, offset);
    offset = node.writeUInt32LE(ip.length, offset);
    offset += ip.copy(node, offset);
    node.writeUInt16LE(port, offset);
    node.writeUInt8(replicaId === 0 ? 0 : 1, offset + 8);
    return node;
  })]);
};

const routeBody = (metadataOp: bigint, primary: number, view: number): Buffer => {
  const route = Buffer.alloc(25);
  route.writeBigUInt64LE(1n, 0);
  route.writeBigUInt64LE(metadataOp, 8);
  route.writeUInt32LE(view, 16);
  route.writeUInt32LE(PARTITIONS_COUNT, 20);
  route.writeUInt8(primary, 24);
  return route;
};

/** One page of every partition: in sync on nodes 2, 1 and 0, except partition 3, in sync on node 2 only. */
const partitionsPage = (next: number[] = []): Buffer => {
  const head = Buffer.alloc(1 + next.length + 4);
  let offset = head.writeUInt8(next.length, 0);
  offset += Buffer.from(next).copy(head, offset);
  head.writeUInt32LE(PARTITIONS_COUNT, offset);
  return Buffer.concat([head, ...Array.from({ length: PARTITIONS_COUNT }, (_, partition) => {
    const counters = Buffer.alloc(64);
    counters.writeUInt32LE(partition, 0);
    const inSync = partition === 3 ? [2] : [2, 1, 0];
    return Buffer.concat([counters, Buffer.from([3, 0, 1, 2, inSync.length, ...inSync])]);
  })]);
};

const fetchedPartitions = (frame: Buffer): number[] => {
  const body = frame.subarray(HEADER_SIZE);
  let at = 1;
  for (let identifier = 0; identifier < 3; identifier++) at += 2 + body[at + 1];
  const count = body.readUInt32LE(at + 8 + 8 + 4 + 4 + 4 + 1);
  const targetsAt = at + 8 + 8 + 4 + 4 + 4 + 1 + 4;
  const targetSize = (body.length - targetsAt) / count;
  return Array.from({ length: count }, (_, index) => body.readUInt32LE(targetsAt + index * targetSize));
};

const fetchReply = (sections: { partitionId: number, status?: number }[]): Buffer => {
  const head = Buffer.alloc(fetchReplyHeadSize(sections.length));
  head.writeUInt32LE(sections.length, 0);
  sections.forEach(({ partitionId, status = 0 }, index) => {
    head.writeUInt32LE(partitionId, fetchReplyHeadSize(index) + FETCH_SECTION_FIELD.partitionId);
    head.writeUInt32LE(status, fetchReplyHeadSize(index) + FETCH_SECTION_FIELD.status);
  });
  return head;
};

const servedSections = (frame: Buffer): Buffer =>
  fetchReply(fetchedPartitions(frame).map((partitionId) => ({ partitionId })));

const codeOf = (frame: Buffer): number => frame.readUInt32LE(REQUEST_OFFSET.reserved);

/** The partition of a SendMessages frame: `[metadata length:u32][stream][topic][kind:u8][length:u8][partition:u32]`. */
const sentPartition = (frame: Buffer): number => {
  const body = frame.subarray(HEADER_SIZE);
  let at = 4;
  for (let identifier = 0; identifier < 2; identifier++) at += 2 + body[at + 1];
  return body.readUInt32LE(at + 2);
};

/** The reply of a node to a frame, none to leave the request unanswered. */
type Answer = (frame: Buffer) => Buffer | undefined;

type RackClusterOptions = {
  /** How node 1 answers a FetchMessagesFromReplica. Default: it serves every section. */
  onReplicaFetch?: Answer,
  /** The primary of each partition. Default: node 2. */
  primaryOf?: (partition: number) => number,
  /** How node 0 answers a GetNodeRacks. Default: the racks of the three nodes. */
  onNodeRacks?: Answer,
  /** How node 0 answers a GetPartitions. Default: one page of every partition. */
  onPartitions?: Answer
};

/**
 * Node 0 in zone-b leads the metadata, node 1 is in zone-a and node 2 in
 * zone-b. Node 2 is the primary of every partition unless `primaryOf` says
 * otherwise, and only the primary of a partition takes a send to it. A route
 * names a new view each time `primaryOf` moves the primary of a partition.
 */
const startRackCluster = async ({
  onReplicaFetch = (frame) => reply(frame, servedSections(frame)),
  primaryOf = () => 2,
  onNodeRacks = (frame) => reply(frame, NODE_RACKS),
  onPartitions = (frame) => reply(frame, partitionsPage())
}: RackClusterOptions = {}) => {
  const sent: number[] = [];
  let routeLookups = 0;
  const nodes: Node[] = [];
  const primaries = new Map<number, { primary: number, view: number }>();
  const routeOf = (partition: number) => {
    const primary = primaryOf(partition);
    const known = primaries.get(partition);
    const route = { primary, view: known === undefined ? 1 : known.view + (known.primary === primary ? 0 : 1) };
    primaries.set(partition, route);
    return route;
  };
  const answer = (node: number, frame: Buffer): Buffer | undefined => {
    const operation = frame[REQUEST_OFFSET.operation];
    if (operation === Operation.Register) return reply(frame, registerBody());
    if (operation === Operation.SendMessages) {
      const partition = sentPartition(frame);
      if (primaryOf(partition) !== node) return reply(frame, Buffer.alloc(0), NOT_PRIMARY);
      sent.push(partition);
      return reply(frame);
    }
    switch (codeOf(frame)) {
      case COMMAND_CODE.BindSession: return reply(frame, registerBody().subarray(4));
      case COMMAND_CODE.GetClusterMetadata: return reply(frame, rosterBody(nodes.map(({ port }) => port)));
      case COMMAND_CODE.GetPartitionRoute: {
        routeLookups += 1;
        const { primary, view } = routeOf(frame.readUInt32LE(frame.length - 4));
        return reply(frame, routeBody(frame.readBigUInt64LE(REQUEST_OFFSET.minimumMetadataOp) || 1n, primary, view));
      }
      case COMMAND_CODE.GetNodeRacks: return onNodeRacks(frame);
      case COMMAND_CODE.GetPartitions: return onPartitions(frame);
      case COMMAND_CODE.FetchMessages: return reply(frame, servedSections(frame));
      case COMMAND_CODE.FetchMessagesFromReplica: return onReplicaFetch(frame);
      default: return reply(frame);
    }
  };
  for (let node = 0; node < 3; node++) nodes.push(await startNode((frame, socket) => {
    const answered = answer(node, frame);
    if (answered) socket.write(answered);
  }));
  const client = new CommandResponseStream({
    transport: 'TCP', options: { host: '127.0.0.1', port: nodes[0].port },
    credentials: { username: 'iggy', password: 'iggy' },
    reconnect: { enabled: false, interval: 100, maxRetries: 1 }, heartbeatInterval: 0, clientRack: RACK
  });
  return {
    client, coordinator: nodes[0], local: nodes[1], primary: nodes[2], sent,
    get routeLookups() { return routeLookups; },
    count: (node: Node, code: number) => node.frames.filter((frame) =>
      frame[REQUEST_OFFSET.operation] === Operation.NonReplicated && codeOf(frame) === code).length,
    close: async () => {
      client.destroy();
      await Promise.all(nodes.map((node) => node.close()));
    }
  };
};

type FetchShape = {
  strategy?: FetchTarget['pollingStrategy'],
  autocommit?: boolean,
  consumer?: ConsumerKindValue,
  requestTimeout?: number
};

const fetchBody = (partitions: number[], {
  strategy = PollingStrategy.Offset(0n), autocommit = false, consumer = ConsumerKind.Single, requestTimeout = 5_000
}: FetchShape = {}): Buffer =>
  FETCH_MESSAGES.serialize({
    streamId: 1, topicId: 2, consumer: { kind: consumer, id: 4 }, count: 10, autocommit,
    targets: partitions.map((partitionId): FetchTarget => ({ partitionId, pollingStrategy: strategy })),
    options: { maxWait: 0, requestTimeout }
  });

const fetch = async (client: CommandResponseStream, body: Buffer) =>
  FETCH_MESSAGES.deserialize(await client.sendCommand(COMMAND_CODE.FetchMessages, body));

const pausedNodes = (client: CommandResponseStream): Map<number, number> =>
  (client as unknown as { racks: { pausedNodes: Map<number, number> } }).racks.pausedNodes;

const TOPIC_KEY = Buffer.concat([serializeIdentifier(1), serializeIdentifier(2)]).toString('hex');

const pausedPartitions = (client: CommandResponseStream): number[] => [...((client as unknown as
  { racks: { topics: Map<string, { paused: Map<number, number> }> } }).racks.topics.get(TOPIC_KEY)?.paused.keys() ?? [])];

const balancedSend = (client: CommandResponseStream) => sendMessages(async () => client)({
  streamId: 1, topicId: 2, messages: [{ payload: 'rack' }], partition: Partitioning.Balanced
});

describe('rack-aware client', () => {
  it('sends a fetch to the replica in its rack, and groups partitions by the node that reads them', async () => {
    const cluster = await startRackCluster();
    try {
      assert.deepEqual(await cluster.client.readinessGroups(1, 2, [3, 0, 1, 2]), [[0, 1, 2], [3]]);
      const sections = await fetch(cluster.client, fetchBody([0, 1]));
      assert.deepEqual(sections.map(({ partitionId }) => partitionId), [0, 1]);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 1);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 0);
      assert.equal(cluster.count(cluster.coordinator, COMMAND_CODE.GetNodeRacks), 1);
      assert.equal(cluster.count(cluster.coordinator, COMMAND_CODE.GetPartitions), 1);
    } finally { await cluster.close(); }
  });

  it('sends a progress fetch, and one whose partitions read on different nodes, to the primary', async () => {
    const cluster = await startRackCluster();
    try {
      await cluster.client.readinessGroups(1, 2, [0, 3]);
      await fetch(cluster.client, fetchBody([0], { autocommit: true }));
      await fetch(cluster.client, fetchBody([0], { strategy: PollingStrategy.Next }));
      await fetch(cluster.client, fetchBody([0, 3]));
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 3);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 0);
    } finally { await cluster.close(); }
  });

  it('reads from the primary when the replica fails the whole read, and pauses the replica', async () => {
    const cluster = await startRackCluster({ onReplicaFetch: (frame) => reply(frame, Buffer.alloc(0), INVALID_COMMAND) });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
      await fetch(cluster.client, fetchBody([0, 1]));
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 1);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 2);
    } finally { await cluster.close(); }
  });

  it('pauses only the partition of a section the replica refuses, and keeps its route', async () => {
    const cluster = await startRackCluster({ onReplicaFetch: (frame) => reply(frame, fetchReply(fetchedPartitions(frame)
      .map((partitionId) => ({ partitionId, status: partitionId === 1 ? NOT_PRIMARY : 0 })))) });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      const refused = await fetch(cluster.client, fetchBody([0, 1]));
      const lookups = cluster.routeLookups;
      await fetch(cluster.client, fetchBody([0]));
      await fetch(cluster.client, fetchBody([1]));
      assert.equal(refused[1].status, NOT_PRIMARY);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 2);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 1);
      assert.equal(cluster.routeLookups, lookups);
    } finally { await cluster.close(); }
  });

  it('reads from the primary when the replica reply does not decode, and pauses the replica', async () => {
    const cluster = await startRackCluster({ onReplicaFetch: (frame) => reply(frame, fetchReply([{ partitionId: 0 }]).subarray(0, 8)) });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
      await fetch(cluster.client, fetchBody([0, 1]));
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 1);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 2);
      assert.equal(pausedNodes(cluster.client).has(1), true);
    } finally { await cluster.close(); }
  });

  it('reads from the primary without pausing the replica when the replica refuses the session', async () => {
    const cluster = await startRackCluster({ onReplicaFetch: (frame) => reply(frame, Buffer.alloc(0), UNAUTHENTICATED) });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 1);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 1);
      assert.equal(pausedNodes(cluster.client).has(1), false);
    } finally { await cluster.close(); }
  });

  it('reads from the primary without pausing the replica when the session recovers during the rack lookup', async () => {
    type Recovering = { routingGeneration: number, recoverSession(generation: number): void };
    const started: { client?: Recovering } = {};
    let resets = 0;
    const cluster = await startRackCluster({
      onPartitions: (frame) => {
        if (resets++ === 0) started.client?.recoverSession(started.client.routingGeneration);
        return reply(frame, partitionsPage());
      }
    });
    started.client = cluster.client as unknown as Recovering;
    try {
      assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
      assert.equal(resets > 0, true);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 0);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 1);
      assert.equal(pausedNodes(cluster.client).has(1), false);
    } finally { await cluster.close(); }
  });

  it('stops the in-sync walk and reads from the primary when a page repeats its cursor', async () => {
    const cluster = await startRackCluster({ onPartitions: (frame) => reply(frame, partitionsPage([1])) });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 0);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 1);
      assert.equal(cluster.count(cluster.coordinator, COMMAND_CODE.GetPartitions), 2);
    } finally { await cluster.close(); }
  });

  it('sends a raw FetchMessagesFromReplica the way of a raw FetchMessages', async () => {
    const cluster = await startRackCluster();
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      const raw = (body: Buffer) => cluster.client.sendCommand(COMMAND_CODE.FetchMessagesFromReplica, body);
      assert.deepEqual(FETCH_MESSAGES.deserialize(await raw(fetchBody([0, 1]))).map(({ partitionId }) => partitionId),
        [0, 1]);
      await raw(fetchBody([0], { autocommit: true }));
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 1);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 1);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessagesFromReplica), 0);
    } finally { await cluster.close(); }
  });

  it('refuses a raw FetchMessagesFromReplica to a replica that the caller names', async () => {
    const cluster = await startRackCluster();
    try {
      await assert.rejects(
        cluster.client.sendCommand(COMMAND_CODE.FetchMessagesFromReplica, fetchBody([0]), { replica: 1 }),
        (error: unknown) => (error as { errorCode?: number }).errorCode === INVALID_COMMAND);
      assert.equal(cluster.local.frames.length, 0);
    } finally { await cluster.close(); }
  });

  it('sends balanced messages to the partitions with a primary in its rack, and to those not seen yet', async () => {
    const cluster = await startRackCluster({ primaryOf: (partition) => partition % 2 === 0 ? 1 : 2 });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1, 2]);
      for (let send = 0; send < 4; send++)
        await sendMessages(async () => cluster.client)({
          streamId: 1, topicId: 2, messages: [{ payload: 'rack' }], partition: Partitioning.Balanced
        });
      // The send to partition 3 learns that its primary is out of the rack.
      assert.deepEqual(cluster.sent, [0, 2, 3, 2]);
    } finally { await cluster.close(); }
  });

  it('sends balanced messages to a partition whose route a NotPrimary or newer metadata invalidated', async (context) => {
    type Internals = {
      partitionRoutes: Map<string, { partition: number }>,
      invalidateRoute(route: unknown, advanceView: boolean): void,
      metadataWatermark: bigint
    };
    const cluster = await startRackCluster({ primaryOf: (partition) => partition === 0 ? 1 : 2 });
    const internals = cluster.client as unknown as Internals;
    context.mock.timers.enable({ apis: ['Date'], now: Date.now() });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1, 2, 3]);
      assert.deepEqual(await cluster.client.balancedPartitions(1, 2, PARTITIONS_COUNT), [0]);

      // As a send that its primary refused with NotPrimary does.
      internals.invalidateRoute([...internals.partitionRoutes.values()].find(({ partition }) => partition === 1), true);
      context.mock.timers.tick(BALANCED_PARTITIONS_TTL_MS);
      assert.deepEqual(await cluster.client.balancedPartitions(1, 2, PARTITIONS_COUNT), [0, 1],
        'a primary that refused with NotPrimary is unknown');

      internals.metadataWatermark = 1_000n;
      assert.deepEqual(await cluster.client.balancedPartitions(1, 2, PARTITIONS_COUNT), [],
        'routes older than the metadata of the session name no primary in the rack, so the sends spread');
    } finally {
      context.mock.timers.reset();
      await cluster.close();
    }
  });

  it('prefers the partitions with a primary in its rack or no route on a topic larger than its route cache, ' +
    'without a buffer per partition', async (context) => {
    const count = MAX_PARTITION_ROUTES + 4;
    const cluster = await startRackCluster({ primaryOf: (partition) => partition % 2 === 0 ? 1 : 2 });
    try {
      // The routes of partitions 0 to 3 go in first, so the cache evicts them for the others.
      await cluster.client.readinessGroups(1, 2, [0, 1, 2, 3]);
      await cluster.client.readinessGroups(1, 2, Array.from({ length: count - 4 }, (_, index) => index + 4));
      const concat = context.mock.method(Buffer, 'concat');
      const preferred = await cluster.client.balancedPartitions(1, 2, count);
      assert.ok(concat.mock.callCount() <= 2, `${concat.mock.callCount()} buffers joined for one balanced send`);
      assert.deepEqual(preferred, Array.from({ length: count }, (_, partition) => partition)
        .filter((partition) => partition % 2 === 0 || partition < 4));
    } finally { await cluster.close(); }
  });

  it('moves the destinations of the topic for a fetch whose partitions read on different nodes', async () => {
    const cluster = await startRackCluster();
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1, 2, 3]);
      const generation = cluster.client.destinationsGeneration(1, 2);
      await fetch(cluster.client, fetchBody([0, 1]));
      assert.equal(cluster.client.destinationsGeneration(1, 2), generation);
      await fetch(cluster.client, fetchBody([0, 3]));
      assert.notEqual(cluster.client.destinationsGeneration(1, 2), generation,
        'partition 3 reads from its primary and partition 0 from the replica');
    } finally { await cluster.close(); }
  });

  it('keeps a group fetch on the primary, and never pauses the replica for it', async () => {
    const cluster = await startRackCluster({ onReplicaFetch: (frame) => reply(frame, Buffer.alloc(0), INVALID_COMMAND) });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      assert.equal((await fetch(cluster.client, fetchBody([0, 1], { consumer: ConsumerKind.Group }))).length, 2);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 0);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 1);
      assert.equal(pausedNodes(cluster.client).has(1), false);
    } finally { await cluster.close(); }
  });

  it('pauses a replica that takes a read and never answers it', async () => {
    const cluster = await startRackCluster({ onReplicaFetch: () => undefined });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      await assert.rejects(fetch(cluster.client, fetchBody([0, 1], { requestTimeout: 1_500 })));
      assert.equal(pausedNodes(cluster.client).has(1), true);
      assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 1);
    } finally { await cluster.close(); }
  });

  it('pauses only the partitions of a read that the replica refuses for its topic or its user', async () => {
    for (const status of [UNAUTHORIZED, TOPIC_ID_NOT_FOUND]) {
      const cluster = await startRackCluster({ onReplicaFetch: (frame) => reply(frame, Buffer.alloc(0), status) });
      try {
        await cluster.client.readinessGroups(1, 2, [0, 1, 2]);
        assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
        await fetch(cluster.client, fetchBody([0, 1]));
        assert.deepEqual(pausedPartitions(cluster.client), [0, 1]);
        await fetch(cluster.client, fetchBody([2]));
        assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 2, `status ${status}`);
        assert.equal(pausedNodes(cluster.client).has(1), false);
      } finally { await cluster.close(); }
    }
  });

  it('keeps the last racks after a failed lookup, and looks them up again a second later', async (context) => {
    let failing = false;
    const failOr = (body: Buffer): Answer => (frame) =>
      failing ? reply(frame, Buffer.alloc(0), INVALID_COMMAND) : reply(frame, body);
    const cluster = await startRackCluster({ onNodeRacks: failOr(NODE_RACKS), onPartitions: failOr(partitionsPage()) });
    context.mock.timers.enable({ apis: ['Date'], now: Date.now() });
    const lookups = () => [COMMAND_CODE.GetNodeRacks, COMMAND_CODE.GetPartitions]
      .map((code) => cluster.count(cluster.coordinator, code));
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      failing = true;
      context.mock.timers.tick(RACKS_TTL_MS);
      await fetch(cluster.client, fetchBody([0, 1]));
      await fetch(cluster.client, fetchBody([0, 1]));
      assert.deepEqual(lookups(), [2, 2]);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 2);
      context.mock.timers.tick(RACKS_RETRY_MS);
      await fetch(cluster.client, fetchBody([0, 1]));
      assert.deepEqual(lookups(), [3, 3]);
      assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 3);
    } finally {
      context.mock.timers.reset();
      await cluster.close();
    }
  });

  it('sends balanced messages again to a partition whose primary moved into its rack', async (context) => {
    let movedIn = false;
    const cluster = await startRackCluster({ primaryOf: (partition) => partition === 0 || (partition === 1 && movedIn) ? 1 : 2 });
    context.mock.timers.enable({ apis: ['Date'], now: Date.now() });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1, 2, 3]);
      await balancedSend(cluster.client);
      await balancedSend(cluster.client);
      movedIn = true;
      context.mock.timers.tick(RACKS_TTL_MS + 1);
      // The partition count expires with the racks. A send refreshes it in the background, and that lookup of
      // partition 0 learns its primary again. Refreshing it first keeps the sends independent of when it returns.
      await cluster.client.partitionCount(1, 2, {});
      for (let send = 0; send < 6; send++) await balancedSend(cluster.client);
      // Each primary older than the racks counts as unknown, so a send to it learns it again.
      assert.deepEqual(cluster.sent, [0, 0, 2, 0, 1, 3, 0, 1]);
    } finally {
      context.mock.timers.reset();
      await cluster.close();
    }
  });

  it('reads with the last known racks once the lookups outlast their budget', async () => {
    for (const silent of ['onNodeRacks', 'onPartitions'] as const) {
      const cluster = await startRackCluster({ [silent]: () => undefined });
      try {
        const started = Date.now();
        assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
        assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
        const waited = Date.now() - started;
        assert.ok(waited < 2_500, `two fetches with a silent ${silent} took ${waited} ms`);
        assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 2);
        assert.equal(cluster.count(cluster.coordinator,
          silent === 'onNodeRacks' ? COMMAND_CODE.GetNodeRacks : COMMAND_CODE.GetPartitions), 1);
      } finally { await cluster.close(); }
    }
  });

  it('skips the in-sync lookup when no node is in its rack', async () => {
    const cluster = await startRackCluster({
      onNodeRacks: (frame) => reply(frame, nodeRacksBody([[0, 'zone-b'], [2, 'zone-c']]))
    });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
      assert.equal(cluster.count(cluster.coordinator, COMMAND_CODE.GetNodeRacks), 1);
      assert.equal(cluster.count(cluster.coordinator, COMMAND_CODE.GetPartitions), 0);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 1);
    } finally { await cluster.close(); }
  });

  it('warns when the user may not list the in-sync replicas, and keeps the full interval', async (context) => {
    const warn = context.mock.method(process, 'emitWarning', () => undefined);
    const cluster = await startRackCluster({ onPartitions: (frame) => reply(frame, Buffer.alloc(0), UNAUTHORIZED) });
    context.mock.timers.enable({ apis: ['Date'], now: Date.now() });
    try {
      await cluster.client.readinessGroups(1, 2, [0, 1]);
      context.mock.timers.tick(RACKS_RETRY_MS);
      assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
      const warnings = warn.mock.calls.map(({ arguments: [message] }) => String(message))
        .filter((message) => message.includes('read_topic'));
      assert.equal(warnings.length, 1);
      assert.match(warnings[0], /stream: 1, topic: 2/);
      assert.equal(cluster.count(cluster.coordinator, COMMAND_CODE.GetPartitions), 1);
      assert.equal(cluster.count(cluster.primary, COMMAND_CODE.FetchMessages), 1);
    } finally {
      context.mock.timers.reset();
      await cluster.close();
    }
  });

  it('hands the rack lookup of a caller that cancels to the next caller', async () => {
    for (const site of ['onNodeRacks', 'onPartitions'] as const) {
      const cancel = new AbortController();
      const answered: Record<typeof site, Answer> = {
        onNodeRacks: (frame) => reply(frame, NODE_RACKS),
        onPartitions: (frame) => reply(frame, partitionsPage())
      };
      let lookups = 0;
      const cluster = await startRackCluster({
        [site]: (frame: Buffer) => {
          if (lookups++ > 0) return answered[site](frame);
          cancel.abort();
          return undefined;
        }
      });
      try {
        await assert.rejects(cluster.client.readinessGroups(1, 2, [0, 1], { signal: cancel.signal }));
        assert.equal((await fetch(cluster.client, fetchBody([0, 1]))).length, 2);
        assert.equal(lookups, 2, site);
        assert.equal(cluster.count(cluster.local, COMMAND_CODE.FetchMessagesFromReplica), 1);
      } finally { await cluster.close(); }
    }
  });
});
