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

import { AsyncLocalStorage } from 'node:async_hooks';
import { EventEmitter } from 'node:events';
import type { RawClient, ClientConfig, ClientConfigOrString, ClientEventMap, ClientProvider } from './client.type.js';
import { CommandResponseStream, getRawClient } from './client.socket.js';
import { CommandAPI } from '../wire/command-set.js';
import { normalizeClientConfig } from './client.config.js';

const destroyingRawClients = new WeakMap<RawClient, Promise<void>>();
const shutdownLookup = new AsyncLocalStorage<ProviderState>();

/** Destroys a raw client once and waits for its sockets to close, also when `destroy()` throws. */
const destroyRawClient = (client: RawClient): Promise<void> => {
  let pending = destroyingRawClients.get(client);
  if (!pending) {
    pending = (async () => {
      try {
        await client.destroy();
      } finally {
        await client.ended;
      }
    })();
    destroyingRawClients.set(client, pending);
  }
  return pending;
};

const LIFECYCLE_EVENTS = ['connecting', 'connected', 'connectionError'] as const;
type LifecycleEvent = (typeof LIFECYCLE_EVENTS)[number];
type Forwarder = (value?: unknown) => void;

const toError = (value: unknown): Error =>
  value instanceof Error ? value : new Error(
    value === undefined ? 'Connection error' : `Connection error: ${String(value)}`,
    { cause: value }
  );

const listenersOf = (client: RawClient, event: LifecycleEvent): unknown[] | undefined =>
  (client as { listeners?: (name: string) => unknown[] }).listeners?.(event);

/** The provider that calls resolve through, the replacements that it returned, and whether `destroy()` has started. */
type ProviderState = {
  provider: ClientProvider,
  readonly replacements: Set<RawClient>,
  readonly closedReplacements: WeakSet<RawClient>,
  readonly closedEnded: WeakSet<Promise<void>>,
  /** Holds the public listeners of the lifecycle events, fed by the client and its replacements. */
  readonly lifecycle: EventEmitter,
  /** Shared per-event forwarders so distinct wrappers over one stream subscribe only once. */
  readonly forwarders: Record<LifecycleEvent, Forwarder>,
  /** Calls that wait for a provider, which `destroy()` rejects. */
  readonly waiting: Set<(error: Error) => void>,
  destroyed: boolean
};

/**
 * Forwards the lifecycle events of a replacement client to the public listeners, and keeps the client
 * for `destroy()`, because the provider may not return it again. A closed replacement is released.
 */
const trackReplacement = (state: ProviderState, client: RawClient, own: CommandResponseStream): void => {
  if (client === own || state.replacements.has(client) || state.closedReplacements.has(client)) return;
  if (client.ended && state.closedEnded.has(client.ended)) return;
  state.replacements.add(client);
  const forwarders = LIFECYCLE_EVENTS.flatMap((event) => {
    const forward = state.forwarders[event];
    // Wrappers that delegate to `own` or an already-tracked stream already carry this forwarder.
    if (listenersOf(client, event)?.includes(forward)) return [];
    client.on(event, forward);
    return [[event, forward] as const];
  });
  const release = () => {
    for (const [event, forward] of forwarders) client.off?.(event, forward);
    state.replacements.delete(client);
    state.closedReplacements.add(client);
    if (client.ended) state.closedEnded.add(client.ended);
  };
  void client.ended?.then(release, release);
};

/**
 * Resolves a client for a request. A call made after `destroy()` fails without invoking the provider, and a
 * call that is waiting for the provider when `destroy()` starts fails at once. A client that the provider
 * returns late is disposed of before it can dial.
 */
const provideLive = async (state: ProviderState, provider: ClientProvider, own: CommandResponseStream): Promise<RawClient> => {
  if (state.destroyed) throw new Error('client destroyed');
  const pending = provider();
  let client: RawClient;
  try {
    client = await new Promise<RawClient>((resolve, reject) => {
      state.waiting.add(reject);
      pending.then(resolve, reject).finally(() => state.waiting.delete(reject));
    });
  } catch (error) {
    void pending.then((late) => late === own || state.replacements.has(late) || !state.destroyed ? undefined : destroyRawClient(late))
      .catch(() => undefined);
    throw error;
  }
  if (!state.destroyed) {
    trackReplacement(state, client, own);
    return client;
  }
  if (client !== own) await destroyRawClient(client).catch(() => undefined);
  throw new Error('client destroyed');
};

/** Wraps each provider of a client in the destroy fence, and unwraps a fenced provider that is assigned back. */
const providerFence = (state: ProviderState, own: CommandResponseStream) => {
  const fenced = new WeakMap<ClientProvider, ClientProvider>();
  const original = new WeakMap<ClientProvider, ClientProvider>();
  return {
    fence: (provider: ClientProvider): ClientProvider => {
      let wrapper = fenced.get(provider);
      if (!wrapper) {
        wrapper = () => shutdownLookup.getStore() === state
          ? provider()
          : provideLive(state, provider, own);
        fenced.set(provider, wrapper);
        original.set(wrapper, provider);
      }
      return wrapper;
    },
    unfence: (provider: ClientProvider): ClientProvider => original.get(provider) ?? provider
  };
};

/** Every facade call shares one session and its independently multiplexed replica links. */
export class Client extends CommandAPI {
  readonly _config: ClientConfig;
  private readonly events: CommandResponseStream;
  /** Holds the public `end` listeners, which run once every client that `destroy()` closes has closed. */
  private readonly ends = new EventEmitter();
  private readonly eventListeners = new WeakMap<object, object>();
  private readonly providerState: ProviderState;
  private destroyPromise?: Promise<void>;

  constructor(config: ClientConfigOrString) {
    const normalized = normalizeClientConfig(config);
    const client = new CommandResponseStream(normalized);
    const lifecycle = new EventEmitter();
    const forwarders: Record<LifecycleEvent, Forwarder> = {
      connecting: () => { lifecycle.emit('connecting'); },
      connected: () => { lifecycle.emit('connected'); },
      connectionError: (value?: unknown) => { lifecycle.emit('connectionError', toError(value)); },
    };
    const state: ProviderState = {
      provider: async () => client,
      replacements: new Set(),
      closedReplacements: new WeakSet(),
      closedEnded: new WeakSet(),
      lifecycle,
      forwarders,
      waiting: new Set(),
      destroyed: false
    };
    const { fence, unfence } = providerFence(state, client);
    // Delegate through state so typed command APIs created by CommandAPI follow later provider swaps.
    super(() => provideLive(state, state.provider, client));
    this._config = normalized;
    this.events = client;
    this.providerState = state;
    for (const event of LIFECYCLE_EVENTS) client.on(event, forwarders[event]);
    // A provider assigned later is fenced the same way.
    Object.defineProperty(this, 'clientProvider', {
      configurable: true,
      get: () => fence(state.provider),
      set: (provider: ClientProvider) => { state.provider = unfence(provider); },
    });
  }

  /** Registers a listener for a connection lifecycle event. */
  on<E extends keyof ClientEventMap>(event: E, listener: (this: this, ...args: ClientEventMap[E]) => void): this {
    const [emitter, name] = this.route(event);
    emitter.on(name, this.bindListener(listener));
    return this;
  }

  /** Registers a listener for the next occurrence only. */
  once<E extends keyof ClientEventMap>(event: E, listener: (this: this, ...args: ClientEventMap[E]) => void): this {
    const [emitter, name] = this.route(event);
    emitter.once(name, this.bindListener(listener));
    return this;
  }

  /** Removes a listener registered with `on` or `once`. */
  off<E extends keyof ClientEventMap>(event: E, listener: (...args: ClientEventMap[E]) => void): this {
    const bound = this.eventListeners.get(listener);
    const [emitter, name] = this.route(event);
    if (bound) emitter.off(name, bound as typeof listener);
    return this;
  }

  /** Alias for `off`. */
  removeListener<E extends keyof ClientEventMap>(event: E, listener: (...args: ClientEventMap[E]) => void): this {
    return this.off(event, listener);
  }

  /** Cancels calls immediately and resolves after the final `end` event. */
  destroy(): Promise<void> {
    if (this.destroyPromise) return this.destroyPromise;
    this.providerState.destroyed = true;
    const closed = new Error('client destroyed');
    for (const reject of this.providerState.waiting) reject(closed);
    this.providerState.waiting.clear();
    let settle!: { resolve: () => void, reject: (error: unknown) => void };
    // Assigned before cleanup starts, so a listener that calls `destroy()` again shares this shutdown.
    this.destroyPromise = new Promise<void>((resolve, reject) => { settle = { resolve, reject }; });
    void this.shutdown().then(settle.resolve, settle.reject);
    return this.destroyPromise;
  }

  private async shutdown(): Promise<void> {
    const clients = new Set<RawClient>([this.events, ...this.providerState.replacements]);
    // Wait for every client even when one fails, so that `end` never precedes a socket closure.
    const results = await Promise.allSettled([
      ...Array.from(clients, (client) => destroyRawClient(client)),
      this.destroyProvidedClient(clients)
    ]);
    const failed = results.find((result): result is PromiseRejectedResult => result.status === 'rejected');
    await new Promise<void>((resolve, reject) => {
      // Listener exceptions follow EventEmitter semantics, outside a promise chain.
      process.nextTick(() => {
        try {
          this.ends.emit('end');
        } finally {
          if (failed) reject(failed.reason);
          else resolve();
        }
      });
    });
  }

  private route(event: keyof ClientEventMap): [EventEmitter, string] {
    if (event === 'end') return [this.ends, event];
    return [this.providerState.lifecycle, event === 'error' ? 'connectionError' : event];
  }

  /** Closes a replacement that no call has received yet. */
  private async destroyProvidedClient(known: ReadonlySet<RawClient>): Promise<void> {
    const client = await shutdownLookup.run(this.providerState, () => this.providerState.provider());
    if (!known.has(client)) await destroyRawClient(client);
  }

  private bindListener<E extends keyof ClientEventMap>(listener: (this: this, ...args: ClientEventMap[E]) => void) {
    let bound = this.eventListeners.get(listener);
    if (!bound) {
      bound = listener.bind(this);
      this.eventListeners.set(listener, bound);
    }
    return bound as typeof listener;
  }
}

export class SingleClient extends Client {}

/**
 * Simple Iggy client wrapper around an existing RawClient.
 * Useful when you already have a RawClient instance.
 */
export class SimpleClient extends CommandAPI {
  /**
   * Creates a new simple client from an existing RawClient.
   *
   * @param client - Existing RawClient instance
   */
  constructor(client: RawClient) {
    super(() => Promise.resolve(client));
  }

  /**
   * Destroys the underlying client connection.
   */
  async destroy() {
    await destroyRawClient(await this.clientProvider());
  }
}

/**
 * Creates a SimpleClient with the given configuration.
 * Convenience function for quickly creating a client.
 *
 * @param config - Client configuration or connection string
 * @returns SimpleClient instance
 */
export const getClient = async (config: ClientConfigOrString) => {
  const client = getRawClient(config);
  return new SimpleClient(client);
};
