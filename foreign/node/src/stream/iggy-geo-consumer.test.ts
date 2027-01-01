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
import { EventEmitter, getEventListeners } from 'node:events';
import { afterEach, describe, it } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import type { CommandResponse, RawClient, SendCommandOptions } from '../client/client.type.js';
import { COMMAND_CODE } from '../wire/command.code.js';
import { Checkpoint, continuation } from '../wire/message/checkpoint.js';
import { PollingStrategy, PollingStrategyKind, type Message } from '../wire/message/poll.utils.js';
import { ResponseError, responseError } from '../wire/error.utils.js';
import type { ConsumerMessage } from './iggy-consumer.js';
import {
  GeoReadError, GeoSources, IggyGeoConsumer, openGeoConsumerGroup,
  type GeoCatalog, type GeoConsumerMessage, type GeoLogConsumer, type GeoOrigin
} from './iggy-geo-consumer.js';
import { IggyConsumer } from './iggy-consumer.js';
import { PartitionReader, ReadError } from './partition-reader.js';
import { CommitPolicy } from '../wire/message/poll-options.js';
import { encodeMessagesBatch } from '../wire/message/message.utils.js';
import { HeaderValue } from '../wire/message/header.utils.js';
import { serializeOptions } from '../wire/options.utils.js';
import {
  FETCH_SECTION_FIELD, FETCH_TARGET_FIELD, FETCH_TARGET_SIZE, fetchReplyHeadSize
} from '../wire/message/fetch-messages.command.js';
import { u128ToBuf, uint32ToBuf } from '../wire/number.utils.js';

const DISCOVERY_MS = 5;
const WAIT_MS = 5_000;
/** The id of the stream of the one shadow that a test has. */
const SHADOW_ID = 7;
const INVALID_CONFIGURATION = 2;
const INVALID_COMMAND = 3;
const TOPIC_NAME_NOT_FOUND = 2011;
const CONTEXT = { incarnation: 1n, ownerGeneration: 1n, metadataOp: 1n };

const hasCode = (code: number) => (error: unknown) => error instanceof ResponseError && error.errorCode === code;
const labelOf = (origin: GeoOrigin) => origin.kind === 'local' ? 'local' : origin.name;
const missingTopic = (stops: boolean) =>
  new ReadError(0, responseError(0, TOPIC_NAME_NOT_FOUND), undefined, stops);

const until = async (condition: () => boolean) => {
  const deadline = Date.now() + WAIT_MS;
  while (!condition()) {
    assert.ok(Date.now() < deadline, 'the condition did not hold in time');
    await sleep(1);
  }
};

/** Streams and topics share the fixed header, name and two option blocks. */
const catalogEntry = (id: number, name: string, count: number, settings: Record<string, string> = {}) => {
  const fixed = Buffer.alloc(33);
  fixed.writeUInt32LE(id);
  fixed.writeUInt32LE(count, 12);
  fixed.writeUInt8(Buffer.byteLength(name), 32);
  const options = serializeOptions(Object.entries(settings).map(([key, value]) => ({ key, value: HeaderValue.String(value) })));
  return Buffer.concat([fixed, Buffer.from(name), uint32ToBuf(options.length), options, Buffer.alloc(4)]);
};

const reply = (data: Buffer): CommandResponse => ({ status: 0, length: data.length, data });

/** The consumer of one topic. Its items are the partitions of messages, and errors. */
class FakeLog implements GeoLogConsumer {
  /** A hold found a message, and only then one is handed over. */
  held = false;
  handed = 0;
  counted = 0;
  commits = 0;
  shutdowns = 0;
  shutdownError?: Error;
  shutdownRelease?: Promise<void>;
  private readonly generations = new Map<number, number>();
  private readonly items: (number | Error)[];
  private wake = () => {};

  constructor(...items: (number | Error)[]) {
    this.items = items;
  }

  push(item: number | Error): void {
    this.items.push(item);
    this.wake();
  }

  async hold({ signal }: { signal?: AbortSignal } = {}): Promise<boolean> {
    this.held = false;
    while (this.items.length === 0) {
      if (this.shutdowns > 0) return false;
      signal?.throwIfAborted();
      await new Promise<void>((resolve) => {
        this.wake = resolve;
        signal?.addEventListener('abort', () => resolve());
      });
    }
    const item = this.items[0];
    if (typeof item === 'number') return this.held = true;
    this.items.shift();
    throw item;
  }

  takeHeld(): ConsumerMessage | undefined {
    if (!this.held || typeof this.items[0] !== 'number') {
      this.held = false;
      return undefined;
    }
    const partitionId = this.items.shift() as number;
    this.handed += 1;
    return { partitionId, message: {} as Message, checkpoint: new Checkpoint(partitionId, 0n, CONTEXT) };
  }

  countProcessed(): void {
    this.counted = this.handed;
  }

  async commit(): Promise<void> {
    this.commits += 1;
  }

  mark(): void {
    this.commits += 1;
  }

  /** Drops the messages, as a seek of the only partition of a topic does. */
  async seek(partitionId: number): Promise<void> {
    this.items.length = 0;
    this.generations.set(partitionId, (this.generations.get(partitionId) ?? 1) + 1);
  }

  partitionGeneration(partitionId: number): number {
    return this.generations.get(partitionId) ?? 1;
  }

  async shutdown(): Promise<void> {
    await this.shutdownRelease;
    this.shutdowns += 1;
    this.wake();
    if (this.shutdownError) throw this.shutdownError;
  }
}

/** Serves the topic payments of the stream orders, and its shadows by the name of their origin. */
class FakeCatalog implements GeoCatalog {
  geo = true;
  shadowOrigin: string | null = null;
  topic = 'payments';
  stream = 'orders';
  topicGone = false;
  createdAt = 0;
  opened = 0;
  listError?: Error;
  openError?: Error;
  /** Holds each shadow that opens until it resolves. */
  openRelease?: Promise<void>;
  listings = 0;
  /** Runs once, when the next shadow opens. */
  onOpen?: () => void;
  watchSession?: GeoCatalog['watchSession'];
  readonly shadows: Map<string, FakeLog>;

  constructor(readonly local = new FakeLog(), shadows: Record<string, FakeLog> = {}) {
    this.shadows = new Map(Object.entries(shadows));
  }

  async findNames() {
    return { stream: this.stream, topic: this.topic };
  }

  async findLocal() {
    return { ...await this.findNames(), shadowOrigin: this.shadowOrigin, geo: this.geo };
  }

  async openLocal() {
    return this.local;
  }

  async shadowStreams() {
    this.listings += 1;
    if (this.listError) throw this.listError;
    return [
      { id: 99, name: '__shadow_dc-z_invoices', origin: 'dc-z' },
      ...[...this.shadows.keys()].map((origin) => ({ id: SHADOW_ID, name: `__shadow_${origin}_${this.stream}`, origin }))
    ];
  }

  async findTopic({ id, origin }: { id: number, origin: string }) {
    return !this.topicGone && id === SHADOW_ID && this.shadows.has(origin) ? { id: 0, createdAt: this.createdAt } : undefined;
  }

  async openShadow({ id: streamId }: { id: number }) {
    this.opened += 1;
    const { openError } = this;
    const log = this.find(streamId)!;
    await this.openRelease;
    if (openError) throw openError;
    this.onOpen?.();
    this.onOpen = undefined;
    return log;
  }

  private find(streamId: number): FakeLog | undefined {
    return streamId === SHADOW_ID ? [...this.shadows.values()][0] : undefined;
  }
}

describe('IggyGeoConsumer', () => {
  const opened: IggyGeoConsumer[] = [];
  afterEach(async () => {
    await Promise.allSettled(opened.splice(0).map((consumer) => consumer.shutdown()));
  });

  const open = async (catalog: GeoCatalog, sources?: GeoSources) => {
    const errors: GeoReadError[] = [];
    const consumer = await IggyGeoConsumer.open(catalog,
      { sources, discoveryInterval: DISCOVERY_MS, onError: (error) => errors.push(error) });
    opened.push(consumer);
    return { consumer, errors, origins: () => consumer.origins().map(labelOf) };
  };

  const receive = async (consumer: IggyGeoConsumer, count: number) => {
    const messages: GeoConsumerMessage[] = [];
    const deadline = AbortSignal.timeout(WAIT_MS);
    const late = new Promise<never>((_, reject) =>
      deadline.addEventListener('abort', () => reject(new Error('the messages did not arrive in time'))));
    const read = async () => {
      for await (const message of consumer) if (messages.push(message) === count) break;
    };
    await Promise.race([read(), late]);
    return messages;
  };

  it('takes turns between the topic in this cluster and its shadows', async () => {
    const catalog = new FakeCatalog(new FakeLog(0, 0, 0), { 'dc-b': new FakeLog(1, 1, 1) });
    const { consumer, origins } = await open(catalog);
    await until(() => origins().length === 2);
    await sleep(DISCOVERY_MS);

    const messages = await receive(consumer, 6);

    assert.deepEqual(messages.map(({ origin }) => labelOf(origin)), ['local', 'dc-b', 'local', 'dc-b', 'local', 'dc-b']);
    for (const { origin, partitionId } of messages) assert.equal(partitionId, origin.kind === 'shadow' ? 1 : 0);
  });

  for (const [sources, expected] of [[GeoSources.LocalOnly, 'local'], [GeoSources.ShadowsOnly, 'dc-b']] as const) {
    it(`reads only ${expected} with the sources ${sources}`, async () => {
      const { origins } = await open(new FakeCatalog(new FakeLog(), { 'dc-b': new FakeLog() }), sources);
      await until(() => origins().length === 1);
      await sleep(3 * DISCOVERY_MS);
      assert.deepEqual(origins(), [expected]);
    });
  }

  it('refuses an ordinary topic, a shadow stream, a bad interval and a group without a name', async () => {
    const refused = hasCode(INVALID_CONFIGURATION);
    const ordinary = new FakeCatalog();
    ordinary.geo = false;
    await assert.rejects(IggyGeoConsumer.open(ordinary), refused);
    const shadow = new FakeCatalog();
    shadow.shadowOrigin = 'dc-b';
    await assert.rejects(IggyGeoConsumer.open(shadow), refused);
    for (const discoveryInterval of [0, NaN, Infinity])
      await assert.rejects(IggyGeoConsumer.open(new FakeCatalog(), { discoveryInterval }), refused);
    await assert.rejects(IggyGeoConsumer.open(new FakeCatalog(), { sources: 'all' as GeoSources }), refused);
    await assert.rejects(openGeoConsumerGroup(async () => ({}) as RawClient)({ name: '', streamId: 1, topicId: 2 }), refused);
  });

  it('follows a shadow that appears and goes away', async () => {
    const catalog = new FakeCatalog();
    const shadow = new FakeLog(1);
    const { consumer, origins } = await open(catalog);
    catalog.shadows.set('dc-b', shadow);
    const [message] = await receive(consumer, 1);
    assert.deepEqual(message.origin, { kind: 'shadow', name: 'dc-b' });

    catalog.shadows.delete('dc-b');
    await until(() => origins().length === 1);
    await consumer.commit(message.checkpoint);
    assert.equal(shadow.shutdowns, 0, 'the shutdown would count the message that the application works on');
    catalog.local.push(0);
    await receive(consumer, 1);
    await until(() => shadow.shutdowns === 1);

    await assert.rejects(consumer.commit(message.checkpoint), hasCode(INVALID_COMMAND));
  });

  it('shuts down a dropped topic whose message was the last', async () => {
    const shadow = new FakeLog(1);
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': shadow });
    const { consumer, origins } = await open(catalog);
    await receive(consumer, 1);
    catalog.shadows.delete('dc-b');
    await until(() => origins().length === 1);

    await consumer.shutdown();

    assert.equal(shadow.shutdowns, 1);
  });

  it('reopens a topic that returned under the same name', async () => {
    const old = new FakeLog();
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': old });
    const { consumer, origins } = await open(catalog);
    await until(() => origins().length === 2);

    catalog.createdAt = 1;
    catalog.shadows.set('dc-b', new FakeLog(1));

    assert.equal((await receive(consumer, 1)).length, 1);
    assert.equal(old.shutdowns, 1);
  });

  it('leaves a shadow whose stream id went to another origin', async () => {
    const old = new FakeLog(1);
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': old });
    catalog.onOpen = () => {
      catalog.shadows.delete('dc-b');
      catalog.shadows.set('dc-c', new FakeLog(2));
    };
    const { consumer } = await open(catalog);

    const [message] = await receive(consumer, 1);

    assert.equal(labelOf(message.origin), 'dc-c');
    assert.deepEqual([old.handed, old.shutdowns], [0, 1]);
  });

  it('reads on demand only when a read stores offsets', async () => {
    const local = new FakeLog();
    const shadow = new FakeLog(1);
    const consumer = await IggyGeoConsumer.open(new FakeCatalog(local, { 'dc-b': shadow }),
      { discoveryInterval: DISCOVERY_MS, options: { commit: { kind: 'onRead' } } });
    opened.push(consumer);
    await until(() => consumer.origins().length === 2);
    await sleep(3 * DISCOVERY_MS);
    assert.equal(shadow.held, false);

    assert.equal((await receive(consumer, 1))[0].origin.kind, 'shadow');
    local.push(0);
    await sleep(3 * DISCOVERY_MS);
    assert.equal(local.held, false);

    assert.equal((await receive(consumer, 1))[0].origin.kind, 'local');
  });

  it('cancels the open committing read of a paused topic when another topic delivers under OnRead', async () => {
    const makeReply = (partitionId: number, offset: bigint) => {
      const batch = encodeMessagesBatch([{
        id: u128ToBuf(offset + 1n), payload: Buffer.from(`m${offset}`), userHeaders: Buffer.alloc(0), originTimestamp: 0n
      }]);
      batch.writeBigUInt64LE(offset, 8);
      const head = Buffer.alloc(fetchReplyHeadSize(1));
      head.writeUInt32LE(1, 0);
      const at = fetchReplyHeadSize(0);
      head.writeUInt32LE(partitionId, at + FETCH_SECTION_FIELD.partitionId);
      head.writeUInt32LE(0, at + FETCH_SECTION_FIELD.status);
      head.writeUInt32LE(1, at + FETCH_SECTION_FIELD.messagesCount);
      head.writeBigUInt64LE(offset, at + FETCH_SECTION_FIELD.currentOffset);
      head.writeBigUInt64LE(1n, at + FETCH_SECTION_FIELD.context);
      head.writeBigUInt64LE(1n, at + FETCH_SECTION_FIELD.context + 8);
      head.writeBigUInt64LE(1n, at + FETCH_SECTION_FIELD.context + 16);
      head.writeBigUInt64LE(offset + 1n, at + FETCH_SECTION_FIELD.nextOffset);
      head.writeUInt32LE(batch.length, at + FETCH_SECTION_FIELD.recordsLength);
      return { status: 0, length: head.length + batch.length, data: Buffer.concat([head, batch]) };
    };
    let shadowSignal: AbortSignal | undefined;
    let releaseLocal!: () => void;
    const localReady = new Promise<void>((resolve) => { releaseLocal = resolve; });
    const makeReaderClient = (isShadow: boolean) => ({
      isAuthenticated: true,
      sessionState: 'active' as const,
      sendCommand: async (code: number, _payload: Buffer, options?: { signal?: AbortSignal }) => {
        if (code === COMMAND_CODE.GetOffset)
          return { status: 0, length: 0, data: Buffer.alloc(0) };
        if (code === COMMAND_CODE.FetchMessages) {
          if (isShadow) {
            shadowSignal = options?.signal;
            await new Promise<void>((_, reject) => {
              options?.signal?.addEventListener('abort', () => reject(options.signal!.reason), { once: true });
            });
          }
          await localReady;
          return makeReply(0, 0n);
        }
        return { status: 0, length: 0, data: Buffer.alloc(0) };
      },
      readinessGroups: async () => [[0]],
      authenticate: async () => true,
      destroy: () => {},
      on: () => {},
      once: () => {},
      off: () => {},
      getReadStream: () => { throw new Error('unused'); }
    }) as unknown as RawClient;
    const localReader = await PartitionReader.open(async () => makeReaderClient(false), {
      streamId: 1, topicId: 1, consumer: { kind: 1, id: 1 }, partitions: [0],
      start: PollingStrategy.Offset(0n), options: { commit: CommitPolicy.OnRead, maxWait: 5_000 }
    });
    const shadowReader = await PartitionReader.open(async () => makeReaderClient(true), {
      streamId: 2, topicId: 1, consumer: { kind: 1, id: 1 }, partitions: [0],
      start: PollingStrategy.Offset(0n), options: { commit: CommitPolicy.OnRead, maxWait: 5_000 }
    });
    const localConsumer = new IggyConsumer(localReader);
    const shadowConsumer = new IggyConsumer(shadowReader);
    const catalog: GeoCatalog = {
      findLocal: async () => ({ stream: 'orders', topic: 'payments', shadowOrigin: null, geo: true }),
      openLocal: async () => localConsumer,
      findNames: async () => ({ stream: 'orders', topic: 'payments' }),
      shadowStreams: async () => [{ id: 2, name: '__shadow_dc-b_orders', origin: 'dc-b' }],
      findTopic: async () => ({ id: 1, createdAt: 0 }),
      openShadow: async () => shadowConsumer
    };
    const geo = await IggyGeoConsumer.open(catalog, {
      discoveryInterval: DISCOVERY_MS, options: { commit: CommitPolicy.OnRead }
    });
    opened.push(geo);
    await until(() => geo.origins().length === 2);
    const iter = geo[Symbol.asyncIterator]();
    const nextMsg = iter.next();
    await until(() => shadowSignal !== undefined);
    releaseLocal();
    const result = await nextMsg;
    assert.equal(result.done, false);
    assert.equal(result.value.origin.kind, 'local');
    await until(() => shadowSignal!.aborted);
    assert.equal(shadowSignal!.aborted, true, 'expected paused shadow committing fetch to be aborted');
  });

  it('checks the options of the readers before it looks for shadows', async () => {
    const openGroup = openGeoConsumerGroup(() => assert.fail('a request went out'));
    const request = { name: 'billing', streamId: 1, topicId: 2, sources: GeoSources.ShadowsOnly };
    await assert.rejects(openGroup({ ...request, options: { count: 0 } }), ResponseError);
    await assert.rejects(openGroup({ ...request, start: continuation(0, PollingStrategyKind.Offset, 1n, CONTEXT) }), hasCode(INVALID_COMMAND));
    for (const names of [{ streamId: '' }, { topicId: '' }, { streamId: 's'.repeat(256) }, { name: 'g'.repeat(256) }])
      await assert.rejects(openGroup({ ...request, ...names }), /between 1 and 255 bytes/);
  });

  it('refuses a numeric identifier that is not an integer before it sends a request', async () => {
    const openGroup = openGeoConsumerGroup(() => assert.fail('a request went out'));
    const request = { name: 'billing', streamId: 1, topicId: 2 };
    for (const ids of [{ streamId: NaN }, { streamId: 1.5 }, { topicId: NaN }, { topicId: 2.5 }])
      await assert.rejects(openGroup({ ...request, ...ids }), hasCode(INVALID_COMMAND));
  });

  it('joins a shadow that returned only after its old consumer left', async () => {
    let release = () => {};
    const old = new FakeLog();
    old.shutdownRelease = new Promise<void>((resolve) => { release = resolve; });
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': old });
    const { origins } = await open(catalog);
    await until(() => origins().length === 2);
    catalog.shadows.delete('dc-b');
    await until(() => origins().length === 1);

    catalog.shadows.set('dc-b', new FakeLog());
    await sleep(3 * DISCOVERY_MS);
    assert.equal(catalog.opened, 1);
    release();

    await until(() => origins().length === 2);
  });

  it('ends the iteration with an error that stops a partition, and a new one reads on', async () => {
    const shadow = new FakeLog(new ReadError(3, new Error('gone'), undefined, true), 3);
    const { consumer } = await open(new FakeCatalog(new FakeLog(), { 'dc-b': shadow }));

    await assert.rejects(receive(consumer, 1), (error: unknown) => {
      assert.ok(error instanceof GeoReadError && error.error instanceof ReadError);
      assert.deepEqual([error.origin, error.stream, error.error.partitionId],
        [{ kind: 'shadow', name: 'dc-b' }, '__shadow_dc-b_orders', 3]);
      return true;
    });

    assert.equal((await receive(consumer, 1))[0].partitionId, 3);
  });

  it('does not leave a session listener after a failed open', async () => {
    const catalog = new FakeCatalog();
    catalog.geo = false;
    let listeners = 0;
    await assert.rejects(IggyGeoConsumer.open(Object.assign(catalog, {
      watchSession: () => {
        listeners += 1;
        return () => { listeners -= 1; };
      }
    })));
    assert.equal(listeners, 0);
  });

  it('resumes discovery after disconnect and aborts a pending stream listing when the client is destroyed', async () => {
    let listing: AbortSignal | undefined;
    let searches = 0;
    const client = Object.assign(new EventEmitter(), {
      sessionState: 'disconnected',
      sendCommand: async (code: number, _payload: Buffer, options?: SendCommandOptions) => {
        assert.equal(code, COMMAND_CODE.GetStreams);
        searches += 1;
        listing = options?.signal;
        return new Promise<never>((_, reject) =>
          listing?.addEventListener('abort', () => reject(listing?.reason), { once: true }));
      }
    });
    const errors: GeoReadError[] = [];
    const consumer = await openGeoConsumerGroup(async () => client as unknown as RawClient)({
      name: 'workers', streamId: 'orders', topicId: 'payments', sources: GeoSources.ShadowsOnly,
      discoveryInterval: DISCOVERY_MS, onError: (error) => errors.push(error)
    });
    opened.push(consumer);
    assert.equal(searches, 0);
    const next = consumer[Symbol.asyncIterator]().next();
    client.emit('session', { state: 'active', signedIn: true });
    await until(() => listing !== undefined);
    client.emit('session', { state: 'disconnected', signedIn: true });
    client.emit('session', { state: 'active', signedIn: true });
    await new Promise(setImmediate);
    assert.equal(searches, 1);
    client.emit('session', { state: 'destroyed', signedIn: true });
    await assert.rejects(next, { message: 'client destroyed' });
    assert.equal(listing?.aborted, true);
    assert.equal(client.listenerCount('session'), 0);
    assert.deepEqual(errors, []);
  });

  it('checks a shadow stream by ID before rejoining and refuses a different stream that reused it', async () => {
    const shadow = catalogEntry(SHADOW_ID, '__shadow_dc-b_orders', 1, { shadow_origin: 'dc-b' });
    const topic = catalogEntry(2, 'payments', 0, { topic_type: 'geo' });
    const group = Buffer.concat([Buffer.alloc(12), Buffer.from([7]), Buffer.from('workers')]);
    let replaced = false;
    let shadowJoins = 0;
    let discovered: AbortSignal | undefined;
    const client = Object.assign(new EventEmitter(), {
      sendCommand: async (code: number, payload: Buffer, options?: SendCommandOptions) => {
        switch (code) {
          case COMMAND_CODE.GetStream:
            if (payload.readUInt32LE(2) !== SHADOW_ID) return reply(catalogEntry(1, 'orders', 1));
            return reply(replaced ? catalogEntry(SHADOW_ID, 'other', 0) : shadow);
          case COMMAND_CODE.GetTopic:
            return reply(topic);
          case COMMAND_CODE.GetStreams:
            discovered = options?.signal;
            return reply(Buffer.concat([Buffer.from([0]), uint32ToBuf(1), shadow]));
          case COMMAND_CODE.GetGroup:
            return reply(group);
          case COMMAND_CODE.JoinGroup:
            if (payload.readUInt32LE(2) === SHADOW_ID) shadowJoins += 1;
            return reply(Buffer.alloc(0));
          case COMMAND_CODE.SyncGroup:
            return reply(Buffer.alloc(12));
          case COMMAND_CODE.LeaveGroup:
            return reply(Buffer.alloc(0));
          default:
            throw new Error(`unexpected command ${code}`);
        }
      }
    });
    const consumer = await openGeoConsumerGroup(async () => client as unknown as RawClient)({
      name: 'workers', streamId: 1, topicId: 2, discoveryInterval: DISCOVERY_MS
    });
    opened.push(consumer);
    await until(() => consumer.origins().length === 2);
    assert.deepEqual(consumer.origins().map(labelOf), ['local', 'dc-b']);
    assert.equal(shadowJoins, 1);
    replaced = true;
    client.emit('session', { state: 'lost', signedIn: true });
    await until(() => consumer.origins().length === 1);
    assert.equal(shadowJoins, 1);
    assert.deepEqual(consumer.origins(), [{ kind: 'local' }]);
    await consumer.shutdown();
    assert.equal(discovered?.aborted, true);
    assert.equal(client.listenerCount('session'), 0);
  });

  it('starts one discovery when sign-in resumes during open', async () => {
    const catalog = new FakeCatalog();
    const consumer = await IggyGeoConsumer.open(Object.assign(catalog, {
      watchSession: (listener: Parameters<NonNullable<GeoCatalog['watchSession']>>[0]) => {
        listener({ state: 'disconnected', signedIn: false });
        listener({ state: 'active', signedIn: true });
        return () => {};
      }
    }));
    opened.push(consumer);
    assert.equal(catalog.listings, 1);
  });

  it('keeps the terminal error of another partition across a seek', async () => {
    const local = new FakeLog();
    const { consumer } = await open(new FakeCatalog(local), GeoSources.LocalOnly);
    await consumer.seek({ kind: 'local' }, 1, PollingStrategy.Next);
    const failure = new ReadError(2, new Error('stopped'), undefined, true);
    local.push(failure);
    local.push(1);
    await assert.rejects(receive(consumer, 1), (error) => error instanceof GeoReadError && error.error === failure);
  });

  it('ignores a late failure from a superseded generation and surfaces an error from the seek generation', async () => {
    const local = new FakeLog();
    const { consumer, errors } = await open(new FakeCatalog(local), GeoSources.LocalOnly);
    const oldGeneration = local.partitionGeneration(1);
    await consumer.seek({ kind: 'local' }, 1, PollingStrategy.Next);
    const newGeneration = local.partitionGeneration(1);
    // An error from the pre-seek generation is superseded and ignored.
    local.push(new ReadError(1, new Error('old position'), undefined, true, false, undefined, oldGeneration));
    local.push(1);
    assert.equal((await receive(consumer, 1))[0].partitionId, 1);
    assert.deepEqual(errors, []);
    // An error from the generation set by seek (such as 87 on a stale checkpoint) must be surfaced.
    const seekFailure = new ReadError(1, new Error('history unavailable'), undefined, true, true, undefined, newGeneration);
    local.push(seekFailure);
    await assert.rejects(receive(consumer, 1), (error) => error instanceof GeoReadError && error.error === seekFailure);
  });

  it('delivers a queued error on partition 2 after seeking partition 1 without stalling', async () => {
    const local = new FakeLog();
    const { consumer } = await open(new FakeCatalog(local), GeoSources.LocalOnly);
    const failure = new ReadError(2, new Error('partition 2 stopped'), undefined, true);
    local.push(failure);
    await until(() => local.handed === 0);
    // Let hold() park on log.failure for partition 2 before seeking partition 1.
    await sleep(5);
    await consumer.seek({ kind: 'local' }, 1, PollingStrategy.Next);
    await assert.rejects(receive(consumer, 1), (error) => error instanceof GeoReadError && error.error === failure);
  });

  it('skips discovery error reports and shadow refusals while paused after disconnect', async () => {
    const local = new FakeLog();
    let emitSession: ((change: { state: 'disconnected' | 'active', signedIn: boolean }) => void) | undefined;
    let releaseFindNames!: () => void;
    let failNextFindNames = false;
    const catalog = new FakeCatalog(local);
    const origFindNames = catalog.findNames.bind(catalog);
    catalog.findNames = async () => {
      if (failNextFindNames) {
        await new Promise<void>((resolve) => { releaseFindNames = resolve; });
        throw responseError(0, 40);
      }
      return origFindNames();
    };
    catalog.watchSession = (listener) => {
      emitSession = listener;
      return () => { emitSession = undefined; };
    };
    const { consumer, errors } = await open(catalog, GeoSources.Both);
    failNextFindNames = true;
    await until(() => releaseFindNames !== undefined);
    emitSession!({ state: 'disconnected', signedIn: true });
    releaseFindNames();
    await sleep(20);
    assert.equal(errors.length, 0);
    // After reconnecting, a real listing failure must still be reported (listingFailed was not poisoned while paused).
    failNextFindNames = false;
    catalog.listError = new Error('real listing failure');
    emitSession!({ state: 'active', signedIn: true });
    await until(() => errors.length === 1);
    assert.equal(errors[0].error, catalog.listError);
    await consumer.shutdown();
  });

  it('does not replay a stale decode error after seeking past an undecodable message', async () => {
    const makeBatch = (offset: bigint, bad: boolean) => {
      const userHeaders = bad ? Buffer.from([1, 0, 0, 0, 0]) : Buffer.alloc(0);
      const batch = encodeMessagesBatch([{
        id: u128ToBuf(offset + 1n), payload: Buffer.from(`m${offset}`), userHeaders, originTimestamp: 0n
      }]);
      batch.writeBigUInt64LE(offset, 8);
      return batch;
    };
    const makeFetchReply = (offset: bigint, bad: boolean) => {
      const batch = makeBatch(offset, bad);
      const head = Buffer.alloc(fetchReplyHeadSize(1));
      head.writeUInt32LE(1, 0);
      const at = fetchReplyHeadSize(0);
      head.writeUInt32LE(0, at + FETCH_SECTION_FIELD.partitionId);
      head.writeUInt32LE(0, at + FETCH_SECTION_FIELD.status);
      head.writeUInt32LE(1, at + FETCH_SECTION_FIELD.messagesCount);
      head.writeBigUInt64LE(1n, at + FETCH_SECTION_FIELD.currentOffset);
      head.writeBigUInt64LE(1n, at + FETCH_SECTION_FIELD.context);
      head.writeBigUInt64LE(1n, at + FETCH_SECTION_FIELD.context + 8);
      head.writeBigUInt64LE(1n, at + FETCH_SECTION_FIELD.context + 16);
      head.writeBigUInt64LE(offset + 1n, at + FETCH_SECTION_FIELD.nextOffset);
      head.writeUInt32LE(batch.length, at + FETCH_SECTION_FIELD.recordsLength);
      return { status: 0, length: head.length + batch.length, data: Buffer.concat([head, batch]) };
    };
    const makePollReply = (offset: bigint, bad: boolean) => {
      const batch = makeBatch(offset, bad);
      const head = Buffer.alloc(4 + 8 + 4 + 24);
      head.writeUInt32LE(0, 0);
      head.writeBigUInt64LE(1n, 4);
      head.writeUInt32LE(1, 12);
      head.writeBigUInt64LE(1n, 16);
      head.writeBigUInt64LE(1n, 24);
      head.writeBigUInt64LE(1n, 32);
      return { status: 0, length: head.length + batch.length, data: Buffer.concat([head, batch]) };
    };
    const readerClient = {
      isAuthenticated: true,
      sessionState: 'active' as const,
      sendCommand: async (code: number, payload: Buffer) => {
        if (code === COMMAND_CODE.FetchMessages) {
          const offset = payload.readBigUInt64LE(payload.length - FETCH_TARGET_SIZE + FETCH_TARGET_FIELD.value);
          return makeFetchReply(offset, offset === 0n);
        }
        if (code === COMMAND_CODE.PollMessages || code === COMMAND_CODE.PollMessagesDeferred) {
          const tail = code === COMMAND_CODE.PollMessagesDeferred ? 24 : 0;
          const offset = payload.readBigUInt64LE(payload.length - tail - 14 + 1);
          return makePollReply(offset, offset === 0n);
        }
        return { status: 0, length: 0, data: Buffer.alloc(0) };
      },
      readinessGroups: async () => [[0]],
      authenticate: async () => true,
      destroy: () => {},
      on: () => {},
      once: () => {},
      off: () => {},
      getReadStream: () => { throw new Error('unused'); }
    } as unknown as RawClient;
    const reader = await PartitionReader.open(async () => readerClient, {
      streamId: 1, topicId: 1, consumer: { kind: 1, id: 1 }, partitions: [0],
      start: PollingStrategy.Offset(0n), options: { commit: CommitPolicy.Manual, maxWait: 0 }, retryInterval: 10
    });
    const localConsumer = new IggyConsumer(reader);
    const catalog: GeoCatalog = {
      findLocal: async () => ({ stream: 'orders', topic: 'payments', shadowOrigin: null, geo: true }),
      openLocal: async () => localConsumer,
      findNames: async () => ({ stream: 'orders', topic: 'payments' }),
      shadowStreams: async () => [],
      findTopic: async () => undefined,
      openShadow: async () => { throw new Error('unused'); }
    };
    const geo = await IggyGeoConsumer.open(catalog, {
      sources: GeoSources.LocalOnly, discoveryInterval: DISCOVERY_MS
    });
    opened.push(geo);
    let caught: GeoReadError | undefined;
    try {
      await receive(geo, 1);
    } catch (error) {
      caught = error as GeoReadError;
    }
    assert.ok(caught instanceof GeoReadError && caught.error instanceof ReadError && caught.error.skip !== undefined);
    // Wait long enough for a background retry to queue a second error if take() resumed prematurely.
    await sleep(40);
    await geo.seek(caught.origin!, caught.error.partitionId!, caught.error.skip);
    const [next] = await receive(geo, 1);
    assert.equal(next.message.headers.offset, 1n);
  });

  it('gives an error that the reader retries to onError and reads on', async () => {
    const { consumer, errors } = await open(new FakeCatalog(new FakeLog(new ReadError(0, new Error('retried')), 0)));
    assert.equal((await receive(consumer, 1)).length, 1);
    assert.deepEqual(errors.map(({ origin }) => origin), [{ kind: 'local' }]);
  });

  it('reads on when an async onError rejects', async () => {
    const unhandled: unknown[] = [];
    const record = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', record);
    try {
      const consumer = await IggyGeoConsumer.open(new FakeCatalog(new FakeLog(new ReadError(0, new Error('retried')), 0)), {
        discoveryInterval: DISCOVERY_MS,
        onError: async () => { throw new Error('the callback failed'); }
      });
      opened.push(consumer);
      assert.equal((await receive(consumer, 1)).length, 1);
      await sleep(10);
    } finally {
      process.off('unhandledRejection', record);
    }
    assert.deepEqual(unhandled, []);
  });

  it('reports a shadow that it cannot open once and tries it again', async () => {
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': new FakeLog(1) });
    catalog.openError = new Error('refused');
    const { consumer, errors } = await open(catalog);
    await until(() => catalog.opened >= 3);
    catalog.openError = undefined;

    assert.equal((await receive(consumer, 1))[0].origin.kind, 'shadow');
    assert.deepEqual(errors.map(({ stream }) => stream), ['__shadow_dc-b_orders']);
  });

  it('reports the refusal of another origin that took the id of a refused shadow', async () => {
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': new FakeLog(1) });
    catalog.openError = new Error('refused');
    const { errors } = await open(catalog);
    await until(() => catalog.opened >= 3);

    catalog.shadows.delete('dc-b');
    catalog.shadows.set('dc-c', new FakeLog(2));

    await until(() => errors.length === 2);
    assert.deepEqual(errors.map(({ stream }) => stream), ['__shadow_dc-b_orders', '__shadow_dc-c_orders']);
  });

  it('reports a failed listing once and finds the shadows later', async () => {
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': new FakeLog(1) });
    catalog.listError = new Error('refused');
    const { consumer, errors } = await open(catalog);
    await sleep(3 * DISCOVERY_MS);
    catalog.listError = undefined;

    assert.equal((await receive(consumer, 1)).length, 1);
    assert.deepEqual(errors.map(({ origin, error }) => [origin, error]), [[undefined, new Error('refused')]]);
  });

  for (const stops of [false, true]) {
    it(`drops a shadow whose topic is gone without an error, ${stops ? 'stopped' : 'retried'}`, async () => {
      const shadow = new FakeLog();
      const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': shadow });
      const { consumer, errors, origins } = await open(catalog);
      await until(() => origins().length === 2);

      catalog.topicGone = true;
      shadow.push(missingTopic(stops));
      await until(() => origins().length === 1);
      catalog.local.push(0);

      assert.equal((await receive(consumer, 1))[0].origin.kind, 'local');
      assert.deepEqual(errors, []);
    });
  }

  it('reports a missing error of a shadow that still holds its topic and reads on', async () => {
    const { consumer } = await open(new FakeCatalog(new FakeLog(), { 'dc-b': new FakeLog(missingTopic(true), 1) }));
    await assert.rejects(receive(consumer, 1), GeoReadError);
    assert.equal((await receive(consumer, 1)).length, 1);
  });

  it('opens the shadow of a renamed topic under the new name', async () => {
    const old = new FakeLog();
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': old });
    const { consumer, origins } = await open(catalog);
    await until(() => origins().length === 2);

    catalog.shadows.set('dc-b', new FakeLog(1));
    catalog.topic = 'invoices';

    assert.equal((await receive(consumer, 1)).length, 1);
    assert.equal(old.shutdowns, 1);
  });

  it('opens a shadow stream that both clusters renamed again, once its old consumer left', async () => {
    const old = new FakeLog();
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': old });
    const { consumer, origins } = await open(catalog);
    await until(() => origins().length === 2);

    catalog.onOpen = () => assert.equal(old.shutdowns, 1);
    catalog.shadows.set('dc-b', new FakeLog(1));
    catalog.stream = 'invoices';

    assert.equal((await receive(consumer, 1)).length, 1);
    assert.equal(catalog.opened, 2);
  });

  for (const refused of [false, true]) {
    it(`drops a join that ${refused ? 'is refused' : 'ends'} after both clusters renamed the stream`, async () => {
      const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': new FakeLog(1) });
      if (refused) catalog.openError = new Error('the old name is refused');
      let release!: () => void;
      catalog.openRelease = new Promise((resolve) => { release = resolve; });
      const { consumer, errors } = await open(catalog);
      await until(() => catalog.opened === 1);
      catalog.shadows.set('dc-b', new FakeLog(2));
      catalog.stream = 'invoices';
      catalog.openError = undefined;
      const { listings } = catalog;
      await until(() => catalog.listings >= listings + 2);
      release();

      assert.equal((await receive(consumer, 1))[0].partitionId, 2);
      assert.deepEqual(errors, []);
    });
  }

  it('commits and marks in the topic that handed the message over', async () => {
    const shadow = new FakeLog(1);
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': shadow });
    const { consumer } = await open(catalog);
    const { consumer: other } = await open(new FakeCatalog());
    const [{ checkpoint }] = await receive(consumer, 1);

    await consumer.commit(checkpoint);
    consumer.mark(checkpoint);

    assert.deepEqual([catalog.local.commits, shadow.commits], [0, 2]);
    assert.throws(() => other.mark(checkpoint), hasCode(INVALID_COMMAND));
  });

  it('counts a message only once the next one is asked for', async () => {
    const local = new FakeLog(0, 0);
    const { consumer } = await open(new FakeCatalog(local));
    await receive(consumer, 1);
    assert.deepEqual([local.handed, local.counted], [1, 0]);
    await receive(consumer, 1);
    assert.deepEqual([local.handed, local.counted], [2, 1]);
  });

  it('reads on after a seek drops the messages that a topic holds', async () => {
    const shadow = new FakeLog(1, 1);
    const { consumer } = await open(new FakeCatalog(new FakeLog(), { 'dc-b': shadow }));
    const [{ origin }] = await receive(consumer, 1);

    await consumer.seek(origin, 1, PollingStrategy.Offset(0n));
    const next = receive(consumer, 1);
    await sleep(DISCOVERY_MS);
    shadow.push(1);

    assert.equal((await next).length, 1);
    await assert.rejects(consumer.seek({ kind: 'shadow', name: 'dc-x' }, 1, PollingStrategy.Next), hasCode(INVALID_COMMAND));
  });

  it('shuts every topic down, ends the iteration and returns the error of the topic in this cluster', async () => {
    const local = new FakeLog();
    const shadow = new FakeLog();
    local.shutdownError = new Error('local failure');
    shadow.shutdownError = new Error('shadow failure');
    const { consumer, origins } = await open(new FakeCatalog(local, { 'dc-b': shadow }));
    await until(() => origins().length === 2);
    const receiving = receive(consumer, 1);

    const ofLocal = (error: unknown) => error instanceof GeoReadError && error.error === local.shutdownError;
    await assert.rejects(consumer.shutdown(), ofLocal);
    await assert.rejects(consumer.shutdown(), ofLocal);

    assert.deepEqual(await receiving, []);
    assert.deepEqual([local.shutdowns, shadow.shutdowns], [1, 1]);
  });

  it('aborts an in-flight search on shutdown() and sends no further catalog requests', async () => {
    const catalog = new FakeCatalog(new FakeLog());
    let holdSearch = false;
    let searchStarted = false;
    let releaseSearch: (() => void) | undefined;
    let searchSignalAborted = false;
    let shadowCallsAfterShutdown = 0;
    let shutdownCalled = false;
    const origFindNames = catalog.findNames.bind(catalog);
    const origShadowStreams = catalog.shadowStreams.bind(catalog);
    catalog.findNames = async (signal?: AbortSignal) => {
      if (holdSearch) {
        holdSearch = false;
        searchStarted = true;
        await new Promise<void>((resolve) => {
          releaseSearch = resolve;
          signal?.addEventListener('abort', () => {
            searchSignalAborted = true;
            resolve();
          }, { once: true });
        });
        signal?.throwIfAborted();
      }
      return origFindNames();
    };
    catalog.shadowStreams = async () => {
      if (shutdownCalled) shadowCallsAfterShutdown += 1;
      return origShadowStreams();
    };
    const { consumer } = await open(catalog);
    holdSearch = true;
    await until(() => searchStarted);
    shutdownCalled = true;
    const shuttingDown = consumer.shutdown();
    await sleep(20);
    releaseSearch?.();
    await shuttingDown;
    await sleep(20);
    assert.equal(searchSignalAborted, true);
    assert.equal(shadowCallsAfterShutdown, 0);
  });

  it('forwards a later abort to a local topic and detaches the shutdown listener', async () => {
    const local = new FakeLog();
    let closing: AbortSignal | undefined;
    local.shutdown = async ({ signal }: { signal?: AbortSignal } = {}) => {
      closing = signal;
      await new Promise<void>((resolve) => signal?.addEventListener('abort', () => resolve(), { once: true }));
    };
    const { consumer } = await open(new FakeCatalog(local), GeoSources.LocalOnly);
    const cancel = new AbortController();
    const closed = consumer.shutdown({ signal: cancel.signal });
    await until(() => closing !== undefined);
    cancel.abort(new Error('stop waiting for the owner'));
    await closed;
    assert.equal(closing?.reason, cancel.signal.reason);
    assert.equal(getEventListeners(cancel.signal, 'abort').length, 0);
  });

  it('forwards shutdown({ signal }) to a shadow topic that already started closing', async () => {
    const shadow = new FakeLog();
    let shadowShutdownStarted = false;
    let shadowSignalAborted = false;
    shadow.shutdown = async ({ signal }: { signal?: AbortSignal } = {}) => {
      shadowShutdownStarted = true;
      await new Promise<void>((resolve) => {
        if (signal?.aborted) {
          shadowSignalAborted = true;
          resolve();
          return;
        }
        const timer = setTimeout(resolve, 2_000);
        signal?.addEventListener('abort', () => {
          clearTimeout(timer);
          shadowSignalAborted = true;
          resolve();
        }, { once: true });
      });
      shadow.shutdowns += 1;
    };
    const catalog = new FakeCatalog(new FakeLog(), { 'dc-b': shadow });
    const { consumer, origins } = await open(catalog);
    await until(() => origins().length === 2);
    // Rename topic so the old shadow begins shutting down before consumer.shutdown({ signal }).
    catalog.topic = 'invoices';
    await until(() => shadowShutdownStarted);
    const startedAt = Date.now();
    await consumer.shutdown({ signal: AbortSignal.abort(new Error('cancel close')) });
    assert.equal(shadowSignalAborted, true);
    assert.ok(Date.now() - startedAt < 500, 'shutdown waited for already-closing shadow');
  });
});
