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

import type { ClientProvider } from '../client/client.type.js';
import { debug } from '../client/client.debug.js';
import type { Checkpoint } from '../wire/message/checkpoint.js';
import type { Message, PollingStrategy } from '../wire/message/poll.utils.js';
import { serializeIdentifier, type Id } from '../wire/identifier.utils.js';
import { ConsumerKind } from '../wire/offset/offset.utils.js';
import { ResponseError, responseError } from '../wire/error.utils.js';
import { MAX_PAGE_LIMIT, type PageCursor } from '../wire/page.utils.js';
import { getStream } from '../wire/stream/get-stream.command.js';
import { getStreamsPage } from '../wire/stream/get-streams.command.js';
import { getTopic } from '../wire/topic/get-topic.command.js';
import { TopicType } from '../wire/topic/topic.utils.js';
import { isRetried, openCheckedConsumerGroup, type ConsumerGroupRequest, type ConsumerMessage } from './iggy-consumer.js';
import { PartitionReader, ReadError, resolvers } from './partition-reader.js';

/** How often a geo consumer looks for shadow topics by default, in milliseconds. */
const DEFAULT_DISCOVERY_INTERVAL_MS = 5_000;
/** The longest wait of a timer. */
const MAX_DISCOVERY_INTERVAL_MS = 2 ** 31 - 1;
/** The wait before a shadow that keeps refusing is tried again grows to 2^4 discovery intervals. */
const MAX_REFUSAL_BACKOFF_SHIFT = 4;
/**
 * A shadow stream is named __shadow_{origin}_{stream}. The name is the only
 * link from it to the stream that it shadows.
 */
const SHADOW_STREAM_PREFIX = '__shadow_';
const INVALID_CONFIGURATION = 2;
const INVALID_COMMAND = 3;
const MAX_NUMERIC_ID = 2 ** 32 - 1;
const STREAM_ID_NOT_FOUND = 1009;
const TOPIC_ID_NOT_FOUND = 2010;
/** The stream or the topic does not exist, by its id or by its name. */
const MISSING_LOG = new Set([STREAM_ID_NOT_FOUND, 1010, TOPIC_ID_NOT_FOUND, 2011]);

/** The topics of a geo topic that an `IggyGeoConsumer` reads. */
export const GeoSources = {
  /** The topic in this cluster and each of its shadow topics */
  Both: 'both',
  /** Only the messages written in this datacenter */
  LocalOnly: 'local_only',
  /** Only the messages written in the other datacenters */
  ShadowsOnly: 'shadows_only'
} as const;

export type GeoSources = typeof GeoSources[keyof typeof GeoSources];

/**
 * Where a message was written: `local` for the topic in this cluster, because
 * a client cannot read the origin of its cluster, or the `shadow_origin` of
 * the shadow stream that serves the log of another datacenter.
 */
export type GeoOrigin =
  { readonly kind: 'local' } |
  { readonly kind: 'shadow', readonly name: string };

/** The position after one message, in the topic that handed it over. A copy of it belongs to no topic. */
export type GeoCheckpoint = {
  readonly origin: GeoOrigin,
  /** The position in the topic of `origin`. */
  readonly checkpoint: Checkpoint
};

/** One message that a geo consumer hands over. Offsets and order hold within one origin and partition. */
export type GeoConsumerMessage = {
  origin: GeoOrigin,
  partitionId: number,
  message: Message,
  /** The position after this message, to commit it with `IggyGeoConsumer.commit`. */
  checkpoint: GeoCheckpoint
};

/** Parameters of `client.geoConsumerGroup`. */
export type GeoConsumerGroupRequest = Omit<ConsumerGroupRequest, 'name' | 'onError'> & {
  /** The name of the group on each topic. */
  name: string,
  /** The topics to read, both kinds by default. */
  sources?: GeoSources,
  /** How often the consumer looks for shadow topics that appeared or went away, in milliseconds, 5 s by default. */
  discoveryInterval?: number,
  /**
   * Gets each error that ends no loop: a read error that the reader retries, a
   * failed listing of the streams, a shadow topic that the consumer cannot
   * open, and the failed shutdown of one that is gone.
   */
  onError?: (error: GeoReadError) => void
};

/**
 * An error of one topic of an `IggyGeoConsumer`, or of its search for shadow
 * topics. The consumer stays usable after it.
 */
export class GeoReadError extends Error {
  constructor(
    /** The error itself, a `ReadError` for an error of a read. */
    readonly error: unknown,
    /** The origin of the topic, or undefined for an error of the consumer itself, such as a failed listing. */
    readonly origin?: GeoOrigin,
    /** The stream of the topic, undefined without `origin`. */
    readonly stream?: string
  ) {
    super(origin ? `stream ${stream} of origin ${nameOf(origin)}: ${String(error)}` : `geo consumer: ${String(error)}`,
      { cause: error });
    this.name = 'GeoReadError';
  }
}

/** @internal What a geo consumer needs of the `IggyConsumer` of one topic. */
export type GeoLogConsumer = {
  hold(options?: { signal?: AbortSignal }): Promise<boolean>,
  takeHeld(): ConsumerMessage | undefined,
  countProcessed(): void,
  commit(checkpoint: Checkpoint, options: { signal?: AbortSignal }): Promise<void>,
  mark(checkpoint: Checkpoint): void,
  seek(partitionId: number, start: PollingStrategy): Promise<void>,
  shutdown(options?: { signal?: AbortSignal }): Promise<void>
};

type TopicNames = { stream: string, topic: string };
type ShadowStream = { id: number, name: string, origin: string };
/** Tells a topic from another one that took its name or its id. */
type ShadowTopic = { id: number, createdAt: number };

/** @internal Finds and opens the topics of a geo consumer. */
export type GeoCatalog = {
  findLocal(): Promise<TopicNames & { shadowOrigin: string | null, geo: boolean }>,
  openLocal(): Promise<GeoLogConsumer>,
  /** The current names of the stream and the topic. */
  findNames(): Promise<TopicNames>,
  /** Every shadow stream that the user may list. */
  shadowStreams(): Promise<ShadowStream[]>,
  /**
   * The topic named `topic` in `shadow`, undefined when the stream of that id
   * has another name or origin, or holds none.
   */
  findTopic(shadow: ShadowStream, topic: string): Promise<ShadowTopic | undefined>,
  /**
   * Opens the consumer of the topic that `findTopic` found. After a lost session the consumer joins again only while
   * `findTopic` still returns it.
   */
  openShadow(shadow: ShadowStream, topic: string, found: ShadowTopic): Promise<GeoLogConsumer>
};

/** One topic that a geo consumer reads, through its own consumer. */
type GeoLog = {
  /** The identity of the log, which a checkpoint refers to without keeping the consumer alive. */
  readonly token: object,
  readonly origin: GeoOrigin,
  /** The name of the stream. That of the stream of the consumer follows a rename. */
  stream: string,
  /** The id of a shadow stream and its topic, undefined for the topic in this cluster. */
  readonly shadow?: { readonly streamId: number, readonly topic: ShadowTopic },
  readonly topic: string,
  readonly consumer: GeoLogConsumer,
  dropped: boolean,
  checking: boolean,
  /** Set while the log waits, with a message, an error or nothing, until the loop needs more of it. */
  resume?: (signal?: AbortSignal) => void,
  /** Ends a wait for messages whose reads store offsets. */
  pause?: () => void,
  /** An error that ends the next loop. */
  failure?: GeoReadError,
  /**
   * The error of a shadow whose stream or topic was missing. A check after the next search drops the log or reports
   * the error.
   */
  missing?: GeoReadError
};

/**
 * Reads a geo topic and its shadow topics as one consumer, through one
 * consumer group name. Open one with `client.geoConsumerGroup`.
 *
 * A geo topic exists in each datacenter under the same stream and topic name.
 * The messages written in another datacenter are in a read-only shadow topic
 * of the same name. Each topic is a separate log, with its own group of that
 * name, offsets and partition assignment, and commits as the commit policy
 * says. Order holds within one origin and partition only.
 *
 * The consumer takes turns between the topics that have messages. Every
 * discovery interval it lists the streams that the user may read, starts to
 * read each new shadow topic and stops reading each one that is gone. A shadow
 * topic that it cannot open is reported once and tried again later.
 *
 * An error that ends the iteration of an `IggyConsumer`, such as one that
 * stops a partition, ends the iteration here too, with a `GeoReadError`. A new
 * iteration reads on. Use one iterator at a time.
 */
export class IggyGeoConsumer implements AsyncIterable<GeoConsumerMessage> {
  private readonly logs: GeoLog[] = [];
  /** The token of the log of each checkpoint, which keeps a checkpoint off another consumer and off a topic that was joined again. */
  private readonly handed = new WeakMap<GeoCheckpoint, object>();
  /** The shadow streams that join, leave or refused, by id, because a peer can rename a stream. */
  private readonly joining = new Set<number>();
  private readonly removing = new Set<number>();
  /** A refusal belongs to the stream of that name and origin, as another origin can take the id. */
  private readonly refused = new Map<number, { name: string, origin: string, attempts: number, retryAt: number }>();
  /** The joins and the shutdowns of topics, which the shutdown waits for. */
  private readonly work = new Set<Promise<void>>();
  /** The failed shutdowns of topics once the shutdown of this consumer started. */
  private readonly closeFailures: GeoReadError[] = [];
  private names: TopicNames = { stream: '', topic: '' };
  /** The ids of the shadow streams of the latest listing. */
  private listed = new Map<number, ShadowStream>();
  private listingFailed = false;
  /**
   * The log of the message that the application works on. When it is dropped, its shutdown waits for the next message or
   * the shutdown of this consumer, because the shutdown counts that message.
   */
  private lastHanded?: GeoLog;
  /** The index of the log that gets the next turn. */
  private turn = 0;
  private changed = resolvers();
  private timer?: NodeJS.Timeout;
  private closing?: Promise<void>;
  private closeSignal?: AbortSignal;

  private constructor(
    private readonly catalog: GeoCatalog,
    private readonly discoveryInterval: number,
    /** A read stores the offset of its batch, so the topics read only while the loop waits. */
    private readonly onRead: boolean,
    private readonly onError?: (error: GeoReadError) => void
  ) {}

  /**
   * @internal Checks and opens the topic in this cluster and starts to look for shadow topics. It waits for the first
   * listing of the streams, and for no join of a shadow topic.
   */
  static async open(
    catalog: GeoCatalog,
    { sources = GeoSources.Both, discoveryInterval = DEFAULT_DISCOVERY_INTERVAL_MS, options, onError }:
      Pick<GeoConsumerGroupRequest, 'sources' | 'discoveryInterval' | 'options' | 'onError'> = {}
  ): Promise<IggyGeoConsumer> {
    if (!Object.values(GeoSources).includes(sources))
      throw responseError(0, INVALID_CONFIGURATION, `unknown sources ${String(sources)}`);
    if (!(discoveryInterval >= 1 && discoveryInterval <= MAX_DISCOVERY_INTERVAL_MS))
      throw responseError(0, INVALID_CONFIGURATION,
        `discoveryInterval must be 1 to ${MAX_DISCOVERY_INTERVAL_MS} ms, not ${discoveryInterval}`);
    const consumer = new IggyGeoConsumer(catalog, discoveryInterval, options?.commit?.kind === 'onRead', onError);
    if (sources === GeoSources.ShadowsOnly) {
      consumer.names = await catalog.findNames();
    } else {
      const { stream, topic, shadowOrigin, geo } = await catalog.findLocal();
      if (shadowOrigin !== null) throw responseError(0, INVALID_CONFIGURATION, `stream ${stream} is a shadow stream`);
      if (!geo) throw responseError(0, INVALID_CONFIGURATION, `topic ${topic} is not a geo topic`);
      consumer.names = { stream, topic };
      consumer.addLog({ origin: { kind: 'local' }, stream, topic, consumer: await catalog.openLocal() });
    }
    if (sources !== GeoSources.LocalOnly) await consumer.search();
    return consumer;
  }

  /** The origins of the topics that the consumer reads now, the topic in this cluster first. */
  origins(): GeoOrigin[] {
    return this.logs.map(({ origin }) => origin);
  }

  async *[Symbol.asyncIterator](): AsyncIterator<GeoConsumerMessage> {
    while (true) {
      this.settleLastHanded();
      let message: GeoConsumerMessage | undefined;
      let demanded = false;
      try {
        while (!this.closing && !(message = this.take())) {
          demanded = this.demand() || demanded;
          await this.changed.promise;
        }
      } finally {
        // Otherwise a read could store offsets after the loop got its message.
        if (demanded) this.pause();
      }
      if (!message) return;
      yield message;
    }
  }

  /**
   * Stores the offset of a checkpoint in the topic that handed it over, as
   * `IggyConsumer.commit` does. Fails with 3 for a checkpoint of another
   * consumer and of a shadow topic that is gone.
   */
  async commit(checkpoint: GeoCheckpoint, { signal }: { signal?: AbortSignal } = {}): Promise<void> {
    await this.logOf(checkpoint).consumer.commit(checkpoint.checkpoint, { signal });
  }

  /** Counts a checkpoint in the topic that handed it over, as `IggyConsumer.mark` does. Fails as `commit` does. */
  mark(checkpoint: GeoCheckpoint): void {
    this.logOf(checkpoint).consumer.mark(checkpoint.checkpoint);
  }

  /**
   * Sets the next read position of a partition in the topic of `origin`, as
   * `IggyConsumer.seek` does. Take `origin` from the `GeoReadError` that
   * stopped the partition. Fails with 3 when the consumer reads no topic of it.
   */
  async seek(origin: GeoOrigin, partitionId: number, start: PollingStrategy): Promise<void> {
    const log = this.logs.find((candidate) => nameOf(candidate.origin) === nameOf(origin)
      && candidate.origin.kind === origin.kind);
    if (!log) throw responseError(0, INVALID_COMMAND, `the consumer reads no topic of origin ${nameOf(origin)}`);
    await log.consumer.seek(partitionId, start);
  }

  /**
   * Shuts down the consumer of each topic, as `IggyConsumer.shutdown` does,
   * also of the shadow topics that still join or leave. Each topic shuts down
   * whatever the others return. Rejects with the first `GeoReadError`, that of
   * the topic in this cluster first. A later call ends as the first one does.
   */
  shutdown({ signal }: { signal?: AbortSignal } = {}): Promise<void> {
    if (!this.closing) {
      this.closeSignal = signal;
      this.closing = Promise.resolve().then(() => this.shutdownOnce());
      this.broadcast();
    }
    return this.closing;
  }

  private async shutdownOnce(): Promise<void> {
    clearTimeout(this.timer);
    const logs = this.logs.splice(0);
    if (this.lastHanded?.dropped) logs.push(this.lastHanded);
    this.lastHanded = undefined;
    for (const log of logs) {
      log.dropped = true;
      log.resume?.();
      this.track(this.shutDown(log));
    }
    while (this.work.size > 0) await Promise.all(this.work);
    const failure = this.closeFailures.find(({ origin }) => origin?.kind === 'local') ?? this.closeFailures[0];
    if (failure) throw failure;
  }

  private async search(): Promise<void> {
    try {
      const names = await this.catalog.findNames();
      const shadows = await this.catalog.shadowStreams();
      this.listingFailed = false;
      if (!this.closing) this.follow(names, shadows);
    } catch (error) {
      if (!this.closing && !this.listingFailed) {
        this.listingFailed = true;
        this.report(new GeoReadError(error));
      }
    }
    if (!this.closing) this.timer = setTimeout(() => this.search(), this.discoveryInterval);
  }

  private follow(names: TopicNames, found: ShadowStream[]): void {
    this.rename(names);
    const shadows = found.filter(({ name, origin }) => name === `${SHADOW_STREAM_PREFIX}${origin}_${names.stream}`);
    this.listed = new Map(shadows.map((shadow) => [shadow.id, shadow]));
    for (const [id, refusal] of [...this.refused]) {
      const listed = this.listed.get(id);
      if (listed?.name !== refusal.name || listed.origin !== refusal.origin) this.refused.delete(id);
    }
    const opened = new Set<number>();
    for (const log of [...this.logs]) {
      if (!log.shadow) continue;
      const shadow = this.listed.get(log.shadow.streamId);
      // The rejoin check of the reader knows the stream by the name that it opened, so a renamed stream needs a new
      // reader.
      if (shadow?.origin !== nameOf(log.origin) || shadow.name !== log.stream) {
        this.drop(log);
        continue;
      }
      opened.add(shadow.id);
      // A reader that owns no partition never reads, so only a check finds that its topic is gone while another topic
      // keeps the shadow stream.
      if (!log.checking) void this.check(log, log.shadow, shadow, log.missing !== undefined);
    }
    for (const shadow of shadows) {
      const { id } = shadow;
      if (opened.has(id) || this.joining.has(id) || this.removing.has(id)
        || Date.now() < (this.refused.get(id)?.retryAt ?? 0)) continue;
      this.joining.add(id);
      this.track(this.join(shadow, names.topic));
    }
  }

  /**
   * Keeps the names that a search found. They change when the caller named the
   * stream or the topic by its id. A shadow stream can hold the topic under
   * both names, so each reader of the old name stops, and a later search opens
   * the new one.
   */
  private rename(names: TopicNames): void {
    this.names = names;
    for (const log of [...this.logs]) {
      if (log.origin.kind === 'local') log.stream = names.stream;
      else if (log.topic !== names.topic) this.drop(log);
    }
  }

  /** Opens the consumer of the topic in `shadow` when the stream holds it. */
  private async join(shadow: ShadowStream, topic: string): Promise<void> {
    const { id, name } = shadow;
    const origin: GeoOrigin = { kind: 'shadow', name: shadow.origin };
    try {
      const found = await this.catalog.findTopic(shadow, topic);
      if (!found || this.closing) return;
      const consumer = await this.catalog.openShadow(shadow, topic, found);
      const log = { origin, stream: name, topic, consumer, shadow: { streamId: id, topic: found } };
      // Another stream or topic can have taken the id before the consumer joined.
      let joined: ShadowTopic | undefined;
      try {
        joined = await this.catalog.findTopic(shadow, topic);
      } catch (error) {
        this.retire(log);
        throw error;
      }
      if (!isSame(joined, found) || this.closing || !this.isCurrent(shadow, topic)) {
        this.retire(log);
      } else {
        this.refused.delete(id);
        this.addLog(log);
      }
    } catch (error) {
      if (!this.closing && this.isCurrent(shadow, topic) && !isMissing(error)) this.refuse(origin, shadow, error);
    } finally {
      this.joining.delete(id);
    }
  }

  /**
   * Whether the latest search found `shadow` and `topic`. A search during a join can have found the stream or the topic
   * renamed, or another stream under the id.
   */
  private isCurrent({ id, name, origin }: ShadowStream, topic: string): boolean {
    const listed = this.listed.get(id);
    return listed?.name === name && listed.origin === origin && topic === this.names.topic;
  }

  /** Reports the first refusal of a shadow, and tries it again after a wait that grows with each refusal. */
  private refuse(origin: GeoOrigin, shadow: ShadowStream, error: unknown): void {
    const { id, name } = shadow;
    const previous = this.refused.get(id);
    const attempts = previous?.name === name && previous.origin === shadow.origin ? previous.attempts : 0;
    const wait = this.discoveryInterval * 2 ** Math.min(attempts, MAX_REFUSAL_BACKOFF_SHIFT);
    this.refused.set(id, { name, origin: shadow.origin, attempts: attempts + 1, retryAt: Date.now() + wait });
    if (attempts === 0) this.report(new GeoReadError(error, origin, name));
  }

  /**
   * Drops `log` when its shadow stream no longer holds its topic, or holds
   * another one under its name, which has no group of this consumer. An error
   * other than a missing one counts as holding it. `reports` says that a
   * missing error waited for this check.
   */
  private async check(
    log: GeoLog, { topic }: NonNullable<GeoLog['shadow']>, stream: ShadowStream, reports: boolean
  ): Promise<void> {
    log.checking = true;
    let holds: boolean;
    try {
      holds = isSame(await this.catalog.findTopic(stream, log.topic), topic);
    } catch (error) {
      holds = !isMissing(error);
    }
    log.checking = false;
    if (log.dropped) return;
    if (!holds) {
      this.drop(log);
    } else if (reports && log.missing) {
      const { missing } = log;
      log.missing = undefined;
      this.fail(log, missing);
      this.broadcast();
    }
  }

  private addLog(opened: Pick<GeoLog, 'origin' | 'stream' | 'topic' | 'consumer' | 'shadow'>): void {
    const log: GeoLog = { ...opened, token: {}, dropped: false, checking: false };
    this.logs.push(log);
    void this.hold(log);
  }

  /**
   * Keeps one message of `log` ready for the loop, and waits after it, or after
   * an error that ends the loop, until the loop needs more of the log. Reads
   * that store offsets also wait for the loop before the first message.
   */
  private async hold(log: GeoLog): Promise<void> {
    let waits = this.onRead;
    let signal: AbortSignal | undefined;
    while (!log.dropped) {
      if (waits) {
        const resumed = new Promise<AbortSignal | undefined>((resolve) => { log.resume = resolve; });
        this.broadcast();
        signal = await resumed;
        if (log.dropped) return;
      }
      waits = true;
      let failure: GeoReadError | undefined;
      try {
        if (!await log.consumer.hold({ signal })) return;
        log.missing = undefined;
      } catch (error) {
        if (signal?.aborted && error === signal.reason) continue;
        failure = new GeoReadError(error, log.origin, log.stream);
      }
      if (log.dropped) return;
      // A node that did not apply a new shadow yet answers not found too, so a check after the next search decides
      // whether the shadow is gone.
      if (failure && log.shadow && isMissing(failure.error)) log.missing = failure;
      else if (failure) this.fail(log, failure);
      if (failure && isRetried(failure.error)) waits = false;
    }
  }

  /** Lets a log that waits for the loop read on. One whose reads store offsets waits on until `demand`. */
  private resume(log: GeoLog): void {
    if (this.onRead) return;
    log.resume?.();
    log.resume = undefined;
  }

  /**
   * Lets every log whose reads store offsets read until the loop has a message. True when a log was let to read, so
   * `pause` has a read to end.
   */
  private demand(): boolean {
    if (!this.onRead) return false;
    let resumed = false;
    for (const log of this.logs) {
      if (!log.resume || log.missing) continue;
      const controller = new AbortController();
      log.pause = () => controller.abort();
      log.resume(controller.signal);
      log.resume = undefined;
      resumed = true;
    }
    return resumed;
  }

  /** Ends the reads that `demand` started. */
  private pause(): void {
    for (const log of this.logs) {
      log.pause?.();
      log.pause = undefined;
    }
  }

  /** Counts the message handed over last, and shuts its log down when that was dropped meanwhile. */
  private settleLastHanded(): void {
    const last = this.lastHanded;
    this.lastHanded = undefined;
    last?.consumer.countProcessed();
    if (last?.dropped) this.retire(last);
  }

  /** An error that the reader retries goes to `onError`, any other one ends the loop. */
  private fail(log: GeoLog, failure: GeoReadError): void {
    if (isRetried(failure.error)) this.report(failure);
    else log.failure = failure;
  }

  /** The next message or error of the logs in turn, or undefined when every log came back empty. */
  private take(): GeoConsumerMessage | undefined {
    const count = this.logs.length;
    for (let step = 0; step < count; step++) {
      const index = (this.turn + step) % count;
      const log = this.logs[index];
      if (!log.resume || log.missing) continue;
      const { failure } = log;
      const received = failure ? undefined : log.consumer.takeHeld();
      if (received) {
        this.turn = index + 1;
        this.lastHanded = log;
        const checkpoint: GeoCheckpoint = { origin: log.origin, checkpoint: received.checkpoint };
        this.handed.set(checkpoint, log.token);
        return { origin: log.origin, partitionId: received.partitionId, message: received.message, checkpoint };
      }
      this.resume(log);
      if (failure) {
        this.turn = index + 1;
        log.failure = undefined;
        throw failure;
      }
    }
    return undefined;
  }

  /** Stops reading a shadow whose stream or topic is gone or renamed. */
  private drop(log: GeoLog): void {
    const index = this.logs.indexOf(log);
    this.logs.splice(index, 1);
    if (index < this.turn) this.turn -= 1;
    log.dropped = true;
    log.pause?.();
    log.pause = undefined;
    log.resume?.();
    if (this.lastHanded !== log) this.retire(log);
    else if (log.shadow) this.removing.add(log.shadow.streamId);
  }

  /** Shuts down the consumer of a shadow stream, which is not joined again before this consumer left its group. */
  private retire(log: Pick<GeoLog, 'origin' | 'stream' | 'consumer' | 'shadow'>): void {
    if (log.shadow) this.removing.add(log.shadow.streamId);
    this.track(this.shutDown(log));
  }

  private async shutDown(
    { origin, stream, consumer, shadow }: Pick<GeoLog, 'origin' | 'stream' | 'consumer' | 'shadow'>
  ): Promise<void> {
    try {
      await consumer.shutdown({ signal: this.closeSignal });
    } catch (error) {
      const failure = new GeoReadError(error, origin, stream);
      if (this.closing) this.closeFailures.push(failure);
      else this.report(failure);
    } finally {
      if (shadow) this.removing.delete(shadow.streamId);
    }
  }

  private track(work: Promise<void>): void {
    this.work.add(work);
    void work.finally(() => this.work.delete(work));
  }

  private logOf(checkpoint: GeoCheckpoint): GeoLog {
    const token = this.handed.get(checkpoint);
    // A dropped log still takes the checkpoint of the message that the application works on.
    const log = token && (this.lastHanded?.token === token
      ? this.lastHanded : this.logs.find((candidate) => candidate.token === token));
    if (!log)
      throw responseError(0, INVALID_COMMAND,
        'the checkpoint belongs to another consumer or to a topic that this one no longer reads');
    return log;
  }

  private broadcast(): void {
    this.changed.resolve();
    this.changed = resolvers();
  }

  private report(error: GeoReadError): void {
    // Nobody waits for the search or the read that reports, so a throw would end them, and a
    // rejection of an async callback would go unhandled.
    const failed = (failure: unknown) => debug('the onError of a geo consumer failed', failure);
    try {
      const reported: unknown = this.onError?.(error);
      if (reported instanceof Promise)
        reported.catch(failed);
    } catch (failure) {
      failed(failure);
    }
  }
}

const nameOf = (origin: GeoOrigin): string => origin.kind === 'local' ? 'local' : origin.name;

const isSame = (found: ShadowTopic | undefined, topic: ShadowTopic): boolean =>
  found?.id === topic.id && found.createdAt === topic.createdAt;

const isMissing = (error: unknown): boolean => {
  const cause = error instanceof ReadError ? error.error : error;
  return cause instanceof ResponseError && MISSING_LOG.has(cause.errorCode);
};

const catalogOf = (getClient: ClientProvider, request: GeoConsumerGroupRequest): GeoCatalog => {
  const { name, streamId, topicId, start, options, createGroup } = request;
  const open = openCheckedConsumerGroup(getClient);
  const stream = async () => {
    const found = await getStream(getClient)({ streamId });
    if (!found) throw responseError(0, STREAM_ID_NOT_FOUND, String(streamId));
    return found;
  };
  const topic = async () => {
    const found = await getTopic(getClient)({ streamId, topicId });
    if (!found) throw responseError(0, TOPIC_ID_NOT_FOUND, String(topicId));
    return found;
  };
  const nameOfId = async (id: Id, find: () => Promise<{ name: string }>) =>
    typeof id === 'string' ? id : (await find()).name;
  const findTopic = async (shadow: ShadowStream, topicName: string): Promise<ShadowTopic | undefined> => {
    // Another stream can take the id of a deleted one.
    const holder = await getStream(getClient)({ streamId: shadow.id });
    if (holder?.name !== shadow.name || holder.shadowOrigin !== shadow.origin) return undefined;
    let found: { id: number, createdAt: Date } | null | undefined = holder.topics.find(({ name }) => name === topicName);
    if (!found && holder.topics.length < holder.topicsCount)
      found = await getTopic(getClient)({ streamId: shadow.id, topicId: topicName });
    return found ? { id: found.id, createdAt: found.createdAt.getTime() } : undefined;
  };
  return {
    findLocal: async () => {
      const { name: streamName, shadowOrigin } = await stream();
      const { name: topicName, topicType } = await topic();
      return { stream: streamName, topic: topicName, shadowOrigin, geo: topicType === TopicType.Geo };
    },
    openLocal: () => open({ name, streamId, topicId, start, options, createGroup }),
    findNames: async () => ({ stream: await nameOfId(streamId, stream), topic: await nameOfId(topicId, topic) }),
    shadowStreams: async () => {
      const shadows: ShadowStream[] = [];
      let cursor: PageCursor | undefined;
      do {
        const page = await getStreamsPage(getClient)({ name: SHADOW_STREAM_PREFIX, limit: MAX_PAGE_LIMIT, cursor });
        for (const { id, name, shadowOrigin } of page.items)
          if (shadowOrigin !== null) shadows.push({ id, name, origin: shadowOrigin });
        cursor = page.next ?? undefined;
      } while (cursor);
      return shadows;
    },
    findTopic,
    // An application cannot create the group before the shadow topic appears. The ids let the reader leave its group
    // after the peer renames the stream or the topic.
    openShadow: (shadow, topicName, found) =>
      open({ name, streamId: shadow.id, topicId: found.id, start, options }, async () => {
        const current = await findTopic(shadow, topicName);
        if (!isSame(current, found)) throw responseError(0, TOPIC_ID_NOT_FOUND, `${topicName} of ${shadow.name}`);
      })
  };
};

/**
 * Opens a member of the consumer group `name` on a geo topic and on each of its
 * shadow topics. It creates a missing group, on the topic in this cluster only
 * without `createGroup: false`. Fails with 2 (InvalidConfiguration) for a topic
 * in this cluster that is not a geo topic and for a shadow stream, unless it
 * reads only shadow topics.
 */
export const openGeoConsumerGroup = (getClient: ClientProvider) =>
  async (request: GeoConsumerGroupRequest): Promise<IggyGeoConsumer> => {
    if (typeof request.name !== 'string' || request.name === '')
      throw responseError(0, INVALID_CONFIGURATION, 'a geo consumer joins a group of the same name on each topic');
    // Without the topic in this cluster no reader checks the options before the search for shadow topics.
    // Every reader takes this copy, so a later change of the caller reaches none.
    const copy = { ...request, start: structuredClone(request.start), options: structuredClone(request.options) };
    const { name, streamId, topicId, start, options } = copy;
    // The serializer writes NaN as 0 and drops a fraction, which would name another stream or topic.
    for (const id of [streamId, topicId])
      if (typeof id === 'number' && !(Number.isInteger(id) && id >= 0 && id <= MAX_NUMERIC_ID))
        throw responseError(0, INVALID_COMMAND, `a numeric identifier must be an integer of 0 to ${MAX_NUMERIC_ID}, not ${id}`);
    for (const id of [streamId, topicId, name]) serializeIdentifier(id);
    PartitionReader.validate({ streamId, topicId, consumer: { kind: ConsumerKind.Group, id: name }, start, options });
    return IggyGeoConsumer.open(catalogOf(getClient, copy), copy);
  };
