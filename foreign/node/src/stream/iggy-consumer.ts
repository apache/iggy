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

import { Readable } from 'node:stream';
import type { ClientProvider } from '../client/client.type.js';
import type { Id } from '../wire/identifier.utils.js';
import { ConsumerKind } from '../wire/offset/offset.utils.js';
import { ensureConsumerGroup } from '../wire/consumer-group/ensure-group.virtual.command.js';
import type { Message, PollingStrategy } from '../wire/message/poll.utils.js';
import type { PollOptions } from '../wire/message/poll-options.js';
import type { Checkpoint, PolledBatch } from '../wire/message/checkpoint.js';
import { ResponseError } from '../wire/error.utils.js';
import { PartitionReader, ReadError } from './partition-reader.js';

const CONSUMER_GROUP_NAME_ALREADY_EXISTS = 5004;
const EARLY_CLOSE_CODES = new Set(['ABORT_ERR', 'ERR_STREAM_PREMATURE_CLOSE']);

const isEarlyClose = (error: Error): boolean =>
  EARLY_CLOSE_CODES.has((error as NodeJS.ErrnoException).code ?? '');

/**
 * @internal Picks the error for a stream's `destroy` callback: an application
 * error stays first, a shutdown/close failure replaces Node's early-end error
 * (`ABORT_ERR` or `ERR_STREAM_PREMATURE_CLOSE`), and any existing `cause` on
 * the shutdown failure is preserved.
 */
export const chooseStreamCloseError = (streamError: Error | null, closeFailure: unknown): Error | null => {
  if (closeFailure === undefined) return streamError;
  const failure = closeFailure instanceof Error
    ? closeFailure : new Error('Consumer shutdown failed', { cause: closeFailure });
  if (!streamError) return failure;
  if (!isEarlyClose(streamError)) return streamError;
  return new Error(failure.message, { cause: failure });
};

/** One message that a consumer hands over. */
export type ConsumerMessage = {
  partitionId: number,
  message: Message,
  /** The position after this message, to commit it with `IggyConsumer.commit`. */
  checkpoint: Checkpoint
};

/** Parameters of `client.consumer`: a standalone consumer of the given partitions. */
export type ConsumerRequest = {
  /** The consumer identity whose offsets the consumer reads and stores. */
  name: Id,
  streamId: Id,
  topicId: Id,
  partitions: number[],
  /**
   * Where a partition without a position starts, Next by default. With
   * `CommitPolicy.OnRead` the start applies only to a partition without a
   * stored offset. A partition with one resumes after it.
   */
  start?: PollingStrategy,
  /** The limits of each read and the commit policy. A read waits up to 5 s by default. */
  options?: Partial<PollOptions>,
  /** Gets each read error that the reader retries by itself, while the consumer goes on. */
  onError?: (error: ReadError) => void
};

/** Parameters of `client.consumerGroup`: a member of a consumer group. */
export type ConsumerGroupRequest = Omit<ConsumerRequest, 'partitions'> & {
  /**
   * Creates the group when it is missing, true by default. With false only
   * the join looks for the group, and a missing group fails with 5003
   * (ConsumerGroupNameNotFound) and nothing is created, as the Rust consumer
   * does without auto-creation.
   */
  createGroup?: boolean
};

/**
 * Hands over the messages of a topic one at a time, on a `PartitionReader`.
 * After a loop ends, a later iteration or `consume()` continues with the next
 * unread message of its batch. A seek drops the unread remainder for that
 * partition, as does revocation under Manual or Auto. Use one iterator or
 * handler loop at a time.
 * With `CommitPolicy.Manual` the application commits checkpoints. With
 * `CommitPolicy.OnRead` the server stores the offset of each read and
 * `shutdown()` moves it back to the last message handed over. It does not
 * move the offset of a partition that left the assignment, so the group
 * loses the messages of that partition that the consumer did not hand over.
 * With `CommitPolicy.Auto` a message counts when it is handed over
 * (`after: delivery`), once the iterator is read again or the handler of
 * `consume()` returns with success (`after: processing`), or on `mark()`,
 * and the latest counted position is stored at the interval or event of the
 * policy and on shutdown. A read error that the reader retries by itself goes
 * to `onError` and the consumer goes on. A stop of a partition
 * (`stopsPartition`) ends the iteration with its `ReadError`, and so does a
 * message that does not decode, whose `skip` passes it with `seek`. A
 * `resumable` stop reads again after a `seek` to Next. A lost range (`lost`)
 * ends the iteration with its `ReadError` too. The reader reads on after
 * that range, so a new iteration hands over the messages after it.
 */
export class IggyConsumer implements AsyncIterable<ConsumerMessage> {
  private uncounted?: { checkpoint: Checkpoint, endsBatch: boolean };
  private stopped = false;
  /** The batch retained across loops while the reader still allows delivery. */
  private current?: PolledBatch;
  private index = 0;
  private readonly seekListeners = new Set<(partitionId: number) => void>();

  /** @internal */
  constructor(
    private readonly reader: PartitionReader,
    private readonly after?: string,
    private readonly onError?: (error: ReadError) => void
  ) {
    reader.countsMessages = true;
  }

  /** The partitions that the consumer reads now. */
  partitions(): number[] {
    return this.reader.partitions();
  }

  async *[Symbol.asyncIterator](): AsyncIterator<ConsumerMessage> {
    this.countProcessed();
    while (!this.stopped) {
      const batch = await this.nextBatch();
      if (!batch) return;
      while (this.current === batch && this.holds(batch)) {
        if (this.stopped) return;
        const message = this.hand(batch, this.index++);
        yield message;
        this.countProcessed();
      }
    }
  }

  /**
   * Hands each message to `handler` until the consumer shuts down or a handler
   * fails, which ends the loop with its error and leaves its message uncounted.
   * A message counts only once its handler returns, so a shutdown while the
   * handler runs leaves it uncounted too.
   */
  async consume(handler: (message: ConsumerMessage) => Promise<void> | void): Promise<void> {
    this.countProcessed();
    while (!this.stopped) {
      const batch = await this.nextBatch();
      if (!batch) return;
      while (this.current === batch && this.holds(batch)) {
        if (this.stopped) return;
        const message = this.hand(batch, this.index++);
        // A shutdown while the handler runs must not count its message.
        const handled = this.uncounted;
        this.uncounted = undefined;
        await handler(message);
        if (handled) this.reader.countDelivered(handled.checkpoint, 1, handled.endsBatch);
      }
    }
  }

  /**
   * Stores the offset of a checkpoint that this consumer handed over, as
   * `PartitionReader.commit` does. `signal` ends the read for the owner of a
   * store that the server refuses as not owned.
   */
  commit(checkpoint: Checkpoint, { signal }: { signal?: AbortSignal } = {}): Promise<void> {
    return this.reader.commit(checkpoint, { signal });
  }

  /** Counts a checkpoint under `CommitPolicy.Auto` with `after: marked`. */
  mark(checkpoint: Checkpoint): void {
    this.reader.mark(checkpoint);
  }

  /**
   * Sets the next read position of a partition, as `PartitionReader.seek`
   * does, and drops the rest of the batch of that partition that the consumer
   * hands over.
   */
  async seek(partitionId: number, start: PollingStrategy): Promise<void> {
    await this.reader.seek(partitionId, start);
    if (this.current?.partitionId === partitionId) {
      this.current = undefined;
      this.index = 0;
    }
    for (const listener of this.seekListeners) listener(partitionId);
  }

  /** @internal Current partition generation of the underlying reader. */
  partitionGeneration(partitionId: number): number | undefined {
    return this.reader.partitionGeneration(partitionId);
  }

  /**
   * Stops the consumer: counts the last message under `after: processing`,
   * closes the reader, which stores or rewinds the offsets, and leaves the group.
   * `signal` of the first call ends the reads for the owner of the writes of
   * the close, as `PartitionReader.close` describes. A later call waits for the
   * first one and ends as it does. Its signal does not end the shutdown.
   */
  async shutdown({ signal }: { signal?: AbortSignal } = {}): Promise<void> {
    if (!this.stopped) {
      this.stopped = true;
      this.countProcessed();
    }
    await this.reader.close({ signal });
  }

  /**
   * The messages as an object mode `Readable`, which shuts the consumer down
   * when it is destroyed. It takes the next message only when its own consumer
   * asks, and counts a pushed message only once the application reads it out
   * of the stream. If shutdown fails, the stream emits that error unless it
   * already has a real error of the application.
   */
  toReadable(): Readable {
    let buffered: { checkpoint: Checkpoint, endsBatch: boolean } | undefined;
    let discarding = false;
    let reading = false;
    const confirmBuffered = () => {
      if (discarding) return;
      const item = buffered;
      buffered = undefined;
      if (!item) return;
      this.reader.delivered(item.checkpoint);
      if (this.after === 'delivery') this.reader.countDelivered(item.checkpoint, 1, item.endsBatch);
      else if (this.after === 'processing') this.uncounted = item;
    };
    const nextItem = async (): Promise<{
      batch: PolledBatch, message: ConsumerMessage, checkpoint: Checkpoint, endsBatch: boolean
    } | undefined> => {
      while (!this.stopped) {
        let batch: PolledBatch | undefined;
        if (this.holds(this.current)) {
          batch = this.current;
        } else {
          batch = await this.nextBatch();
          if (!batch) return undefined;
          if (this.current !== batch || !this.holds(batch)) continue;
        }
        const index = this.index++;
        const checkpoint = batch.checkpointAt(index)!;
        const endsBatch = index === batch.messages.length - 1;
        return {
          batch,
          message: { partitionId: batch.partitionId, message: batch.messages[index], checkpoint },
          checkpoint,
          endsBatch
        };
      }
      return undefined;
    };
    const countProcessed = () => this.countProcessed();
    const shutdown = () => this.shutdown();
    const keepsBatch = (batch: PolledBatch) => this.reader.keepsBatch(batch);
    class ConsumerReadable extends Readable {
      override emit(event: string | symbol, ...args: unknown[]): boolean {
        if (discarding && event === 'data') return false;
        if (event === 'data') confirmBuffered();
        return super.emit(event, ...args);
      }
    }
    const readable = new ConsumerReadable({
      objectMode: true,
      highWaterMark: 0,
      read() {
        if (discarding || reading) return;
        reading = true;
        countProcessed();
        const pump = (): void => {
          nextItem().then((item) => {
            if (this.destroyed) {
              reading = false;
              return;
            }
            if (!item) {
              reading = false;
              this.push(null);
              return;
            }
            if (!keepsBatch(item.batch)) {
              pump();
              return;
            }
            reading = false;
            buffered = { checkpoint: item.checkpoint, endsBatch: item.endsBatch };
            this.push(item.message);
          }, (error: unknown) => {
            reading = false;
            if (!this.destroyed) this.destroy(error as Error);
          });
        };
        pump();
      },
      destroy(error, callback) {
        buffered = undefined;
        detachSeek();
        shutdown().then(
          () => callback(error),
          (failure: unknown) => callback(chooseStreamCloseError(error, failure))
        );
      }
    });
    const onSeek = (partitionId: number) => {
      if (readable.destroyed || !buffered || buffered.checkpoint.partitionId !== partitionId) return;
      buffered = undefined;
      discarding = true;
      try {
        // Pop the stale message out of the paused Readable buffer without delivering or confirming it.
        readable.read();
      } finally {
        discarding = false;
      }
      if (readable.readableFlowing === true || readable.listenerCount('readable') > 0)
        readable.read(0);
    };
    this.seekListeners.add(onSeek);
    const detachSeek = () => { this.seekListeners.delete(onSeek); };
    return readable;
  }

  /**
   * @internal Waits until the consumer holds a message, and hands nothing over, so the message does not count. False
   * once the consumer stopped. Rejects with every `ReadError`, and with the reason of `signal` once that aborts.
   */
  async hold({ signal }: { signal?: AbortSignal } = {}): Promise<boolean> {
    return await this.nextBatch({ signal, throwsRetried: true }) !== undefined;
  }

  /** @internal Hands over a message that `hold` left, without a wait. */
  takeHeld(): ConsumerMessage | undefined {
    return !this.stopped && this.holds(this.current) ? this.hand(this.current, this.index++) : undefined;
  }

  /**
   * The batch that holds the next message, undefined once the consumer stopped. An error that the reader retries goes to
   * `onError` unless `throwsRetried`, for a geo consumer that reports it itself.
   */
  private async nextBatch(
    { signal, throwsRetried = false }: { signal?: AbortSignal, throwsRetried?: boolean } = {}
  ): Promise<PolledBatch | undefined> {
    while (true) {
      try {
        if (this.current && this.index < this.current.messages.length) {
          if (this.reader.keepsBatch(this.current)) return this.current;
          await this.reader.waitForOwner(this.current, signal);
          if (this.holds(this.current)) return this.current;
        }
        this.current = undefined;
        const batch = await this.reader.next({ signal });
        this.index = 0;
        this.current = batch;
        return batch;
      } catch (error) {
        if (this.stopped && !(error instanceof ReadError)) return undefined;
        if (throwsRetried || !isRetried(error)) throw error;
        this.onError?.(error);
      }
    }
  }

  private holds(batch: PolledBatch | undefined): batch is PolledBatch {
    return batch !== undefined && this.index < batch.messages.length && this.reader.keepsBatch(batch);
  }

  private hand(batch: PolledBatch, index: number): ConsumerMessage {
    const checkpoint = batch.checkpointAt(index)!;
    const endsBatch = index === batch.messages.length - 1;
    this.reader.delivered(checkpoint);
    if (this.after === 'delivery') this.reader.countDelivered(checkpoint, 1, endsBatch);
    else if (this.after === 'processing') this.uncounted = { checkpoint, endsBatch };
    return { partitionId: batch.partitionId, message: batch.messages[index], checkpoint };
  }

  /** @internal Counts the message handed over last under `after: processing`. */
  countProcessed(): void {
    const uncounted = this.uncounted;
    this.uncounted = undefined;
    if (uncounted) this.reader.countDelivered(uncounted.checkpoint, 1, uncounted.endsBatch);
  }
}

/** @internal Whether the reader retries after the error by itself and lost nothing, so a loop goes on. */
export const isRetried = (error: unknown): error is ReadError =>
  error instanceof ReadError && !error.skip && !error.stopsPartition && !error.lost;

const afterOf = (options?: Partial<PollOptions>): string | undefined =>
  options?.commit?.kind === 'auto' ? options.commit.after : undefined;

/** Opens a standalone consumer of `partitions` under the consumer identity `name`. */
export const openConsumer = (getClient: ClientProvider) =>
  async ({ name, streamId, topicId, partitions, start, options, onError }: ConsumerRequest): Promise<IggyConsumer> =>
    new IggyConsumer(await PartitionReader.open(getClient, {
      streamId, topicId, consumer: { kind: ConsumerKind.Single, id: name }, partitions, start, options
    }), afterOf(options), onError);

/**
 * Opens a member of the consumer group `name`, created when it is missing. `map` passes an index as the second argument
 * of its callback, so the hook stays out of the public function.
 */
export const openConsumerGroup = (getClient: ClientProvider) => {
  const open = openCheckedConsumerGroup(getClient);
  return (request: ConsumerGroupRequest): Promise<IggyConsumer> => open(request);
};

/** @internal As `openConsumerGroup`, with a check that runs before and after each join that follows the first one. */
export const openCheckedConsumerGroup = (getClient: ClientProvider) =>
  async ({
    name, streamId, topicId, start, options, onError, createGroup = true
  }: ConsumerGroupRequest, rejoinCheck?: () => Promise<void>): Promise<IggyConsumer> => {
    if (createGroup) {
      try {
        await ensureConsumerGroup(getClient)(streamId, topicId, String(name));
      } catch (error) {
        // No later step takes this create on, so nobody resolves it.
        await PartitionReader.abandonUnknown(getClient, error);
        // Another member created the group after the lookup.
        if (!(error instanceof ResponseError && error.errorCode === CONSUMER_GROUP_NAME_ALREADY_EXISTS)) throw error;
      }
    }
    return new IggyConsumer(await PartitionReader.openChecked(getClient, {
      streamId, topicId, consumer: { kind: ConsumerKind.Group, id: name }, start, options
    }, rejoinCheck), afterOf(options), onError);
  };
