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
import { afterEach, describe, it } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import type { RawClient } from '../client/client.type.js';
import { Checkpoint, continuation } from '../wire/message/checkpoint.js';
import { PollingStrategy, PollingStrategyKind, type Message } from '../wire/message/poll.utils.js';
import { ResponseError, responseError } from '../wire/error.utils.js';
import type { ConsumerMessage } from './iggy-consumer.js';
import {
  GeoReadError, GeoSources, IggyGeoConsumer, openGeoConsumerGroup,
  type GeoCatalog, type GeoConsumerMessage, type GeoLogConsumer, type GeoOrigin
} from './iggy-geo-consumer.js';
import { ReadError } from './partition-reader.js';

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
  async seek(): Promise<void> {
    this.items.length = 0;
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
});
