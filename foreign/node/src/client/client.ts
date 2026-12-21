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
import type { RawClient, ClientConfig, ClientConfigOrString, ClientEventMap } from './client.type.js';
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

/** Every facade call shares one session and its independently multiplexed replica links. */
export class Client extends CommandAPI {
  readonly _config: ClientConfig;
  private readonly events: CommandResponseStream;
  /** Holds the public `end` listeners, which run once every client that `destroy()` closes has closed. */
  private readonly ends = new EventEmitter();
  private readonly eventListeners = new WeakMap<object, object>();
  private destroyPromise?: Promise<void>;

  constructor(config: ClientConfigOrString) {
    const normalized = normalizeClientConfig(config);
    const client = new CommandResponseStream(normalized);
    super(async () => client);
    this._config = normalized;
    this.events = client;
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
    let settle!: { resolve: () => void, reject: (error: unknown) => void };
    // Assigned before cleanup starts, so a listener that calls `destroy()` again shares this shutdown.
    this.destroyPromise = new Promise<void>((resolve, reject) => { settle = { resolve, reject }; });
    void this.shutdown().then(settle.resolve, settle.reject);
    return this.destroyPromise;
  }

  private async shutdown(): Promise<void> {
    // Wait for both clients even when one fails, so that `end` never precedes a socket closure.
    const results = await Promise.allSettled([destroyRawClient(this.events), this.destroyProvidedClient()]);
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

  private async destroyProvidedClient(): Promise<void> {
    const client = await this.clientProvider();
    if (client !== this.events) await destroyRawClient(client);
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
