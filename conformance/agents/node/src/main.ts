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

// The conformance agent of the Node.js SDK. It reads JSON requests from stdin,
// calls the SDK and writes one JSON answer per request to stdout. It never
// judges a result. See conformance/README.md for the protocol.

import { createInterface } from 'node:readline';
import { fields, optional, text } from './args.js';
import { call } from './calls.js';
import { Failure, answerFor, type Answer, type Timed } from './canonical.js';
import {
  Client, SDK_VERSION, type Checkpoint, type ClientConfig, type ConsumerMessage, type IggyConsumer,
  type PartitionReader, type PolledBatch
} from './iggy.js';

declare global {
  interface JSON {
    // Node 21 and later, which no TypeScript lib declares yet.
    parse(text: string, reviver: (key: string, value: unknown, context: { source?: string }) => unknown): unknown;
  }
}

const PROTOCOL_VERSION = 1;

const CAPABILITIES = [
  'reader', 'consumer', 'resolve_operation', 'abandon_operation', 'raw_command',
  'raw_command_replica', 'describe_options', 'metadata_changes', 'connection_info', 'cluster_metadata', 'cluster_scaling',
  'wire_operation_ids', 'client_rack'
];

const NULL_RESULT: Answer = { result: null };

type Request = {
  id: number,
  op: string,
  kind?: string,
  entity?: string,
  method?: string,
  args?: unknown,
  save_as?: string,
  task?: string
};

type Task = { cancel: AbortController, answer: Promise<Timed>, polls: Polled[] };

/** The batch that a `poll_messages` call of a client read. */
export type Polled = { client: Client, batch: PolledBatch };

/** A consumer and its message stream. */
class ConsumerEntity {
  private messages: AsyncIterator<ConsumerMessage>;

  constructor(readonly consumer: IggyConsumer) {
    this.messages = consumer[Symbol.asyncIterator]();
  }

  /**
   * The next message. A read error ends the stream of the SDK, which hands
   * over the later messages in a new stream, so the next call opens one. The
   * stream takes no signal, so only a reset, which closes the consumer, ends
   * a call that waits.
   */
  async next(signal: AbortSignal): Promise<IteratorResult<ConsumerMessage>> {
    signal.throwIfAborted();
    try {
      return await this.messages.next();
    } catch (error) {
      this.messages = this.consumer[Symbol.asyncIterator]();
      throw error;
    }
  }
}

/** Runs the calls of one entity one after another, as a reader takes one caller at a time. */
class Exclusive<T> {
  private last: Promise<unknown> = Promise.resolve();

  constructor(readonly value: T) {}

  run<R>(work: (value: T) => Promise<R>): Promise<R> {
    const result = this.last.then(() => work(this.value));
    this.last = result.catch(() => undefined);
    return result;
  }
}

export class Agent {
  readonly clients = new Map<string, Client>();
  readonly readers = new Map<string, Exclusive<PartitionReader>>();
  readonly consumers = new Map<string, Exclusive<ConsumerEntity>>();
  /**
   * The last `poll_messages` answer of each client that the orchestrator took, whose checkpoints the position methods
   * take. It belongs to the client, so the poll of a closed client never reaches a new client of the same name.
   */
  private readonly polls = new WeakMap<Client, PolledBatch>();
  private readonly tasks = new Map<string, Task>();

  /** Answers a request. A reset aborts `signal`, the scope of every call that runs before it. */
  async handle(request: Request, signal: AbortSignal): Promise<Answer> {
    try {
      return await this.dispatch(request, signal);
    } catch (error) {
      return answerFor(error);
    }
  }

  async keepReader(entity: string, reader: PartitionReader, signal: AbortSignal): Promise<void> {
    await this.keep(this.readers, entity, new Exclusive(reader), () => reader.close(), signal);
  }

  async keepConsumer(entity: string, consumer: IggyConsumer, signal: AbortSignal): Promise<void> {
    await this.keep(this.consumers, entity, new Exclusive(new ConsumerEntity(consumer)), () => consumer.shutdown(), signal);
  }

  /** The checkpoint of message `message` of the last poll of `client`. */
  checkpoint(client: Client, message: number): Checkpoint | undefined {
    return this.polls.get(client)?.checkpointAt(message);
  }

  /** Cancels every task and closes every entity, the readers and consumers before the clients under them. */
  async reset(): Promise<void> {
    for (const task of this.tasks.values()) task.cancel.abort();
    this.tasks.clear();
    await Promise.all([...this.readers.keys(), ...this.consumers.keys()].map((entity) => this.close(entity)));
    await Promise.all([...this.clients.keys()].map((entity) => this.close(entity)));
  }

  private async dispatch(request: Request, signal: AbortSignal): Promise<Answer> {
    switch (request.op) {
      case 'create':
        if (request.kind !== 'client') return { unsupported: `creating a ${request.kind} with create` };
        return this.createClient(text(request.entity), request.args, signal);
      case 'call': {
        const polls: Polled[] = [];
        const answer = await call(
          this, text(request.entity), text(request.method), request.args, signal, polls, request.save_as
        );
        this.keepPolls(polls);
        return answer;
      }
      case 'start': {
        const name = text(request.task);
        // A cancelled read of a consumer would still take the next message,
        // and its close would then commit a message that no caller got.
        if (request.method === 'next' && this.consumers.has(text(request.entity)))
          return { unsupported: 'a background read of a consumer, which the SDK cannot cancel' };
        this.tasks.get(name)?.cancel.abort();
        const cancel = new AbortController();
        const started = performance.now();
        const polls: Polled[] = [];
        const answer = call(
          this, text(request.entity), text(request.method), request.args, AbortSignal.any([signal, cancel.signal]),
          polls
        ).then((answer) => ({ ...answer, elapsed_ms: Math.floor(performance.now() - started) }));
        this.tasks.set(name, { cancel, answer, polls });
        return NULL_RESULT;
      }
      case 'await': {
        const task = this.take(text(request.task));
        if (task === undefined) return { failure: `no task ${request.task}` };
        const answer = await task.answer;
        this.keepPolls(task.polls);
        return answer;
      }
      case 'cancel': {
        const task = this.take(text(request.task));
        if (task === undefined) return { failure: `no task ${request.task}` };
        task.cancel.abort();
        return NULL_RESULT;
      }
      case 'close':
        await this.close(text(request.entity));
        return NULL_RESULT;
      case 'reset':
        await this.reset();
        return NULL_RESULT;
      default:
        return { failure: `unknown op ${request.op}` };
    }
  }

  private async createClient(entity: string, args: unknown, signal: AbortSignal): Promise<Answer> {
    const { transport, address, login, rack } = fields(args, ['transport', 'address', 'login', 'rack']);
    if (transport !== 'tcp') return { unsupported: `the ${String(transport)} transport` };
    const credentials = optional(login, (value) => {
      const { username, password } = fields(value, ['username', 'password']);
      return { username: text(username), password: text(password) };
    });
    const clientRack = optional(rack, text);
    // Without configured credentials the client signs in only when the test
    // signs it in, so a client without login stays signed out.
    const client = new Client({ transport: 'TCP', options: endpoint(text(address)), clientRack } as ClientConfig);
    // The sign-in takes no signal, so the end of its client ends it.
    const abort = () => { void client.destroy(); };
    signal.addEventListener('abort', abort, { once: true });
    try {
      if (credentials !== undefined) await client.session.login(credentials);
    } catch (error) {
      await client.destroy();
      return answerFor(error);
    } finally {
      signal.removeEventListener('abort', abort);
    }
    await this.keep(this.clients, entity, client, () => client.destroy(), signal);
    return NULL_RESULT;
  }

  /**
   * Registers an entity that a call of `signal` made. A reset that aborted the
   * call does not find the entity, so it closes here and does not reach the
   * next test.
   */
  private async keep<T>(
    entities: Map<string, T>, entity: string, made: T, close: () => Promise<unknown>, signal: AbortSignal
  ): Promise<void> {
    if (signal.aborted) {
      await close();
      throw new Failure('a reset ended the call');
    }
    entities.set(entity, made);
  }

  /**
   * Keeps the polls of a call when the orchestrator takes its answer: at once for a call, and at the await for a
   * started call. A cancel takes the task away, so a cancelled poll keeps nothing.
   */
  private keepPolls(polls: readonly Polled[]): void {
    for (const { client, batch } of polls) this.polls.set(client, batch);
  }

  private take(name: string): Task | undefined {
    const task = this.tasks.get(name);
    this.tasks.delete(name);
    return task;
  }

  private async close(entity: string): Promise<void> {
    const consumer = this.consumers.get(entity);
    const reader = this.readers.get(entity);
    const client = this.clients.get(entity);
    this.consumers.delete(entity);
    this.readers.delete(entity);
    this.clients.delete(entity);
    try {
      await consumer?.value.consumer.shutdown();
      await reader?.value.close();
      await client?.destroy();
    } catch (error) {
      console.error(`cannot close ${entity}:`, error);
    }
  }
}

/** `host:port`, with an IPv6 host in brackets. */
const endpoint = (address: string): { host: string, port: number } => {
  const match = /^(?:\[([^\]]+)\]|([^:]+)):([0-9]+)$/.exec(address);
  if (match === null) throw new Failure(`an address is host:port: ${address}`);
  return { host: match[1] ?? match[2], port: Number(match[3]) };
};

/** Reads a line, with an integer beyond 2^53 as an exact bigint. */
const parseLine = (line: string): unknown => JSON.parse(line, (_key, value, context) =>
  typeof value === 'number' && !Number.isSafeInteger(value) && /^-?[0-9]+$/.test(context.source ?? '')
    ? BigInt(context.source!) : value);

/** The answer of a call, or undefined once a reset aborts its scope, so that call never answers. */
const unlessAborted = (answer: Promise<Answer>, signal: AbortSignal): Promise<Answer | undefined> =>
  new Promise((resolve) => {
    const abort = () => resolve(undefined);
    signal.addEventListener('abort', abort, { once: true });
    void answer.then((value) => {
      signal.removeEventListener('abort', abort);
      resolve(signal.aborted ? undefined : value);
    });
  });

/** Writes a line, with each bigint as decimal text, the form of every u64 on the protocol. */
const writeLine = (line: object): void => {
  process.stdout.write(`${JSON.stringify(line, (_key, value) =>
    typeof value === 'bigint' ? value.toString() : value)}\n`);
};

// A stray rejection inside the SDK must not end the agent, and with it every
// test that follows.
process.on('unhandledRejection', (reason) => console.error('unhandled rejection:', reason));

writeLine({
  hello: {
    sdk: 'node', sdk_version: SDK_VERSION, protocol: PROTOCOL_VERSION, transports: ['tcp'], capabilities: CAPABILITIES
  }
});

const agent = new Agent();
let scope = new AbortController();
const answering = new Set<Promise<void>>();
for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
  if (line.trim() === '') continue;
  let request: Request;
  try {
    request = parseLine(line) as Request;
  } catch (error) {
    console.error(`cannot read the request ${line}:`, error);
    continue;
  }
  // A reset cancels every call in flight before it runs, as agent rule 5 asks.
  if (request.op === 'reset') {
    scope.abort();
    scope = new AbortController();
  }
  // Each request runs on its own, so a long call never delays a reset or a
  // cancellation behind it.
  const { signal } = scope;
  const answered = unlessAborted(agent.handle(request, signal), signal).then((answer) => {
    if (answer !== undefined) writeLine({ id: request.id, ...answer });
  });
  answering.add(answered);
  void answered.finally(() => answering.delete(answered));
}
scope.abort();
await agent.reset();
await Promise.all(answering);
process.exit(0);
