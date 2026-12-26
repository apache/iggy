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

import { EventEmitter } from 'node:events';
import type { RawClient, ClientConfig, ClientConfigOrString, ClientEventMap, ClientProvider } from './client.type.js';
import { CommandResponseStream, getRawClient } from './client.socket.js';
import { CommandAPI } from '../wire/command-set.js';
import { normalizeClientConfig } from './client.config.js';

/** Destroys a raw client and waits for its sockets to close, also when `destroy()` throws. */
const destroyRawClient = async (client: RawClient): Promise<void> => {
  try {
    await client.destroy();
  } finally {
    await client.ended;
  }
};

/** The provider that calls resolve through, the replacements that it returned, and whether `destroy()` has started. */
type ProviderState = { provider: ClientProvider, readonly replacements: Set<RawClient>, destroyed: boolean };

/**
 * Forwards the lifecycle events of a replacement client to the listeners on `own`, and keeps the client
 * for `destroy()`, because the provider may not return it again.
 */
const trackReplacement = (replacements: Set<RawClient>, client: RawClient, own: CommandResponseStream): void => {
  if (client === own || replacements.has(client)) return;
  replacements.add(client);
  const forget = () => replacements.delete(client);
  void client.ended?.then(forget, forget);
  for (const event of ['connecting', 'connected', 'connectionError'])
    client.on(event, (...args) => { own.emit(event, ...args); });
};

/**
 * Resolves a client for a request, unless `destroy()` started while the provider call was pending.
 * Such a late client is disposed of before it can dial, and the request fails.
 */
const provideLive = async (state: ProviderState, own: CommandResponseStream): Promise<RawClient> => {
  const client = await state.provider();
  if (!state.destroyed) {
    trackReplacement(state.replacements, client, own);
    return client;
  }
  if (client !== own) await destroyRawClient(client).catch(() => undefined);
  throw new Error('client destroyed');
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
    const state: ProviderState = { provider: async () => client, replacements: new Set(), destroyed: false };
    const provide = () => provideLive(state, client);
    super(provide);
    this._config = normalized;
    this.events = client;
    this.providerState = state;
    // A provider assigned later is fenced the same way.
    Object.defineProperty(this, 'clientProvider', {
      configurable: true,
      get: () => provide,
      set: (provider: ClientProvider) => { state.provider = provider; },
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
    return [this.events, event === 'error' ? 'connectionError' : event];
  }

  /** Closes a replacement that no call has received yet. */
  private async destroyProvidedClient(known: ReadonlySet<RawClient>): Promise<void> {
    const client = await this.providerState.provider();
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
