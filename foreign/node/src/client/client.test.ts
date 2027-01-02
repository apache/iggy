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
import { spawnSync } from 'node:child_process';
import { EventEmitter, once } from 'node:events';
import { createServer, Socket, type AddressInfo, type Server } from 'node:net';
import { setImmediate as nextTick, setTimeout as sleep } from 'node:timers/promises';
import { describe, it } from 'node:test';
import { Client, SimpleClient, SingleClient } from './client.js';
import { CommandResponseStream, getRawClient, NotConnectedError } from './client.socket.js';
import type { ClientConfig, RawClient } from './client.type.js';
import { ResponseFrameDecoder } from './client.frame.js';
import { ResponseError } from '../wire/error.utils.js';
import { COMMAND_CODE } from '../wire/command.code.js';
import { Command, HEADER_SIZE, REPLY_OFFSET, REQUEST_OFFSET } from '../wire/vsr/header.js';

const startServer = async (reply = true) => {
  const peers = new Set<Socket>();
  let received!: () => void;
  const requestReceived = new Promise<void>((resolve) => { received = resolve; });
  const server = createServer((socket) => {
    peers.add(socket);
    socket.on('error', () => undefined);
    socket.on('close', () => peers.delete(socket));
    const decoder = new ResponseFrameDecoder(64 * 1024 * 1024);
    socket.on('data', (data) => {
      for (const frame of decoder.push(Buffer.isBuffer(data) ? data : Buffer.from(data))) {
        received();
        if (!reply) continue;
        const response = Buffer.alloc(HEADER_SIZE);
        response.writeUInt32LE(response.length, REPLY_OFFSET.size);
        response[REPLY_OFFSET.command] = Command.Reply;
        response[REPLY_OFFSET.operation] = frame[REQUEST_OFFSET.operation];
        response.writeBigUInt64LE(frame.readBigUInt64LE(REQUEST_OFFSET.request), REPLY_OFFSET.request);
        socket.write(response);
      }
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {
    server, peers, requestReceived,
    close: async () => {
      for (const peer of peers) peer.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  };
};

const LIFECYCLE = ['connecting', 'connected', 'connectionError'];

const clientConfig = (server: Server): ClientConfig => ({
  transport: 'TCP',
  options: { host: '127.0.0.1', port: (server.address() as AddressInfo).port },
  credentials: { username: 'iggy', password: 'iggy' },
  reconnect: { enabled: false, interval: 0, maxRetries: 0 },
  heartbeatInterval: 0
});

/** Ends a child process that hangs. The start alone can take more than 10 s on a loaded machine. */
const SCRIPT_LIMIT_MS = 60_000;

/** Runs `script` as a module in a child process. The script exits with 0 when its assertions hold. */
const assertScriptExits = (script: string): void => {
  const result = spawnSync(process.execPath,
    ['--import', '@swc-node/register/esm-register', '--input-type=module', '--eval', script],
    { encoding: 'utf8', timeout: SCRIPT_LIMIT_MS });
  assert.equal(result.status, 0, result.stderr || String(result.error));
};

const record = (client: Client): string[] => {
  const events: string[] = [];
  for (const event of ['connecting', 'connected', 'error', 'end'] as const)
    client.on(event, () => events.push(event));
  return events;
};

describe('Raw command codes', () => {
  for (const code of [NaN, 1.9]) {
    it(`rejects ${code} on both raw request paths before dispatch`, async () => {
      const server = await startServer();
      const client = new Client(clientConfig(server.server));
      try {
        await client.system.ping();
        const error = { name: 'RangeError', message: /command must be an integer/ };
        await assert.rejects(client.sendBinaryRequest(code, Buffer.alloc(0)), error);
        await assert.rejects(client.sendBinaryRequestToReplica(code, Buffer.alloc(0), 1), error);
      } finally {
        await client.destroy();
        await server.close();
      }
    });
  }
});

describe('Client lifecycle events', () => {
  for (const ClientClass of [Client, SingleClient]) {
    it(`${ClientClass.name} reports the first dial lazily with typed chainable listeners`, async () => {
      const server = await startServer();
      const client = new ClientClass(clientConfig(server.server));
      const events = record(client);
      const noop = () => undefined;
      try {
        assert.equal(client.on('connected', noop), client);
        assert.equal(client.once('connected', noop), client);
        assert.equal(client.off('connected', noop), client);
        assert.equal(client.removeListener('connected', noop), client);
        assert.equal('_pool' in client, false);
        assert.deepEqual(events, []);
        const ping = client.system.ping();
        assert.deepEqual(events, []);
        await ping;
        assert.deepEqual(events, ['connecting', 'connected']);
        await client.destroy();
        assert.deepEqual(events, ['connecting', 'connected', 'end']);
      } finally {
        await client.destroy();
        await server.close();
      }
    });
  }

  it('emits end once after socket closure, including repeated destroy calls', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const events = record(client);
    try {
      await client.system.ping();
      const socket = client['events'].getReadStream() as Socket;
      let closed = false;
      socket.once('close', () => { closed = true; });
      client.on('end', () => assert.ok(closed));
      const ended = client.destroy();
      assert.equal(client.destroy(), ended);
      await ended;
      await client.destroy();
      await nextTick();
      assert.deepEqual(events, ['connecting', 'connected', 'end']);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('cancels an in-flight request immediately before waiting for socket closure', async () => {
    const server = await startServer(false);
    const client = new Client(clientConfig(server.server));
    const events = record(client);
    try {
      const ping = client.system.ping();
      const rejected = assert.rejects(ping,
        (error: unknown) => error instanceof ResponseError && error.errorCode === 58);
      await server.requestReceived;
      const socket = client['events'].getReadStream() as Socket;
      const ended = client.destroy();
      assert.ok(socket.destroyed);
      await rejected;
      await ended;
      assert.deepEqual(events, ['connecting', 'connected', 'end']);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('completes facade destruction after the raw client already emitted end', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const raw = await client.clientProvider();
    try {
      await client.system.ping();
      const ended = new Promise<void>((resolve) => raw.once('end', () => resolve()));
      raw.destroy();
      await ended;
      let finished = false;
      const destroyed = client.destroy();
      void destroyed.then(() => { finished = true; });
      await nextTick();
      assert.ok(finished, 'facade must observe the completed raw shutdown');
      assert.equal(client.destroy(), destroyed);
    } finally {
      raw.destroy();
      await server.close();
    }
  });

  it('waits for a socket that was already closing when destroy was called', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    try {
      await client.system.ping();
      const socket = client['events'].getReadStream() as Socket;
      let closed = false;
      socket.once('close', () => { closed = true; });
      client.once('end', () => assert.ok(closed));
      socket.destroy();
      await client.destroy();
      assert.ok(closed);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('destroys the live raw client returned by a replacement provider', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const original = await client.clientProvider();
    const replacement = new CommandResponseStream(clientConfig(server.server));
    try {
      await client.system.ping();
      client.clientProvider = async () => replacement;
      await client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0));
      const sockets = [original.getReadStream(), replacement.getReadStream()] as Socket[];
      let closed = 0;
      for (const socket of sockets) socket.once('close', () => { closed += 1; });
      const originalEnd = new Promise<void>((resolve) => original.once('end', () => resolve()));
      original.destroy();
      await originalEnd;
      const destroyed = client.destroy();
      assert.equal(client.destroy(), destroyed);
      await destroyed;
      assert.ok(sockets.every((socket) => socket.destroyed));
      assert.equal(closed, 2);
    } finally {
      original.destroy();
      replacement.destroy();
      await server.close();
    }
  });

  it('emits end only after a replacement provider client has closed too', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const original = await client.clientProvider();
    const replacement = new CommandResponseStream(clientConfig(server.server));
    try {
      await client.system.ping();
      client.clientProvider = async () => replacement;
      await client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0));
      const socket = replacement.getReadStream() as Socket;
      const destroyReplacement = replacement.destroy.bind(replacement);
      replacement.destroy = () => { setTimeout(destroyReplacement, 25); };
      let replacementClosedAtEnd: boolean | undefined;
      client.on('end', () => { replacementClosedAtEnd = socket.destroyed; });
      await client.destroy();
      assert.equal(replacementClosedAtEnd, true);
    } finally {
      original.destroy();
      replacement.destroy();
      await server.close();
    }
  });

  it('emits end after the raw client has closed even when the provider rejects', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const raw = await client.clientProvider();
    const failure = new Error('provider failed');
    const order: string[] = [];
    try {
      await client.system.ping();
      raw.once('end', () => order.push('raw end'));
      client.on('end', () => order.push('public end'));
      client.clientProvider = async () => { throw failure; };
      await assert.rejects(client.destroy(), (error) => error === failure);
      assert.deepEqual(order, ['raw end', 'public end']);
    } finally {
      raw.destroy();
      await server.close();
    }
  });

  it('rejects destruction only after both clients have closed when a raw reset listener throws', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const raw = await client.clientProvider();
    const failure = new Error('reset listener failed');
    const order: string[] = [];
    try {
      await client.system.ping();
      const socket = raw.getReadStream() as Socket;
      socket.once('close', () => order.push('close'));
      client.on('end', () => order.push('public end'));
      raw.once('session', () => { throw failure; });
      await assert.rejects(client.destroy(), (error) => error === failure);
      order.push('rejected');
      assert.deepEqual(order, ['close', 'public end', 'rejected']);
    } finally {
      raw.destroy();
      await server.close();
    }
  });

  it('waits for a replacement client to close when its reset listener throws', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const original = await client.clientProvider();
    const replacement = new CommandResponseStream(config);
    const failure = new Error('replacement reset listener failed');
    const order: string[] = [];
    try {
      await client.system.ping();
      client.clientProvider = async () => replacement;
      await client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0));
      const socket = replacement.getReadStream() as Socket;
      const destroySocket = socket.destroy.bind(socket);
      socket.destroy = (error?: Error) => { setTimeout(() => destroySocket(error), 25); return socket; };
      socket.once('close', () => order.push('close'));
      client.on('end', () => order.push('public end'));
      replacement.once('session', () => { throw failure; });
      await assert.rejects(client.destroy(), (error) => error === failure);
      order.push('rejected');
      assert.deepEqual(order, ['close', 'public end', 'rejected']);
    } finally {
      original.destroy();
      replacement.destroy();
      await server.close();
    }
  });

  it('disposes a client that a pending provider call returns after destroy', async () => {
    const server = await startServer();
    let accepted = 0;
    server.server.on('connection', () => { accepted += 1; });
    const client = new Client(clientConfig(server.server));
    const raw = await client.clientProvider();
    const late = new CommandResponseStream(clientConfig(server.server));
    let release!: () => void;
    const delayed = new Promise<CommandResponseStream>((resolve) => { release = () => resolve(late); });
    let calls = 0;
    client.clientProvider = () => (++calls === 1 ? delayed : Promise.resolve(raw));
    try {
      const request = assert.rejects(client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0)), /client destroyed/);
      await client.destroy();
      await request;
      release();
      await late.ended;
      await client.destroy();
      assert.equal(accepted, 0);
    } finally {
      late.destroy();
      await server.close();
    }
  });

  it('fails a call made after destruction without invoking the provider', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const other = new CommandResponseStream(config);
    let calls = 0;
    try {
      await other.connect();
      await client.destroy();
      client.clientProvider = async () => { calls += 1; return other; };
      await assert.rejects(client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0)), /client destroyed/);
      assert.equal(calls, 0);
      assert.equal((other.getReadStream() as Socket).destroyed, false);
    } finally {
      other.destroy();
      await server.close();
    }
  });

  it('forwards the events of a wrapper around the original stream once', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const wrapper = new Proxy(await client.clientProvider(), {});
    const events = record(client);
    try {
      client.clientProvider = async () => wrapper;
      await client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0));
      await client.destroy();
      assert.deepEqual(events, ['connecting', 'connected', 'end']);
    } finally {
      await server.close();
    }
  });

  it('keeps a saved provider usable after it is replaced and restored', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const replacement = new CommandResponseStream(config);
    try {
      const saved = client.clientProvider;
      client.clientProvider = async () => replacement;
      client.clientProvider = saved;
      await client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0));
      await client.destroy();
    } finally {
      replacement.destroy();
      await server.close();
    }
  });

  it('detaches the forwarders of a replacement that closed and ignores it when it is returned again', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const replacement = new CommandResponseStream(config);
    const listeners = () => LIFECYCLE.map((event) => replacement.listenerCount(event));
    const untracked = listeners();
    try {
      client.clientProvider = async () => replacement;
      await client.connect();
      assert.notDeepEqual(listeners(), untracked);
      replacement.destroy();
      await replacement.ended;
      await nextTick();
      assert.deepEqual(listeners(), untracked);
      await client.clientProvider();
      assert.deepEqual(listeners(), untracked);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('does not report the cancellation of a connect() that disconnect() follows in the same turn', async () => {
    const server = await startServer();
    let accepted = 0;
    server.server.on('connection', () => { accepted += 1; });
    const client = new Client(clientConfig(server.server));
    const events = record(client);
    try {
      const connecting = client.connect();
      client.disconnect();
      await connecting.catch(() => undefined);
      await nextTick();
      assert.deepEqual(events, []);
      assert.equal(accepted, 0);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('routes typed commands through the current provider after switching providers', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const original = client['events'];
    const replacement = new CommandResponseStream(config);
    let originalSends = 0;
    let replacementSends = 0;
    const origSend = original.sendCommand.bind(original);
    const replSend = replacement.sendCommand.bind(replacement);
    original.sendCommand = (...args) => { originalSends += 1; return origSend(...args); };
    replacement.sendCommand = (...args) => { replacementSends += 1; return replSend(...args); };
    try {
      client.clientProvider = async () => replacement;
      await client.connect();
      await client.system.ping();
      assert.equal(originalSends, 0);
      assert.equal(replacementSends, 1);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('allows a provider that delegates to the saved provider to resolve during destroy()', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const events = record(client);
    try {
      const saved = client.clientProvider;
      client.clientProvider = () => saved();
      await client.destroy();
      await assert.rejects(client.system.ping(), /client destroyed/);
      assert.deepEqual(events, ['end']);
    } finally {
      await server.close();
    }
  });

  it('keeps other clients destroyed when a delegating provider calls another client saved provider during destroy()', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const other = new Client(config);
    try {
      const otherSaved = other.clientProvider;
      await other.destroy();
      client.clientProvider = () => otherSaved();
      await assert.rejects(client.destroy(), /client destroyed/);
    } finally {
      await server.close();
    }
  });

  it('forwards lifecycle events once when successive provider calls return distinct Proxy wrappers', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const replacement = new CommandResponseStream(config);
    const events = record(client);
    try {
      client.clientProvider = async () => new Proxy(replacement, {});
      await client.getConnectionInfo();
      await client.connect();
      await client.destroy();
      assert.deepEqual(events, ['connecting', 'connected', 'end']);
    } finally {
      await server.close();
    }
  });

  it('destroys a custom raw client only once when connect() and destroy() start in the same turn', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    let destroys = 0;
    let resolveEnded!: () => void;
    const ended = new Promise<void>((resolve) => { resolveEnded = resolve; });
    const emitter = new EventEmitter();
    const custom: RawClient = {
      sendCommand: async () => ({ status: 0, length: 0, data: Buffer.alloc(0) }),
      isAuthenticated: true,
      authenticate: async () => true,
      connect: async () => undefined,
      destroy: () => {
        destroys += 1;
        resolveEnded();
      },
      ended,
      on: (ev, cb) => { emitter.on(ev, cb); },
      once: (ev, cb) => { emitter.once(ev, cb); },
      off: (ev, cb) => { emitter.off(ev, cb); },
      getReadStream: () => { throw new Error('unused'); },
    };
    let resolveProvider!: (raw: RawClient) => void;
    const pending = new Promise<RawClient>((resolve) => { resolveProvider = resolve; });
    client.clientProvider = () => pending;
    try {
      const connecting = assert.rejects(client.connect(), /client destroyed/);
      const destroying = client.destroy();
      resolveProvider(custom);
      await Promise.all([connecting, destroying]);
      await nextTick();
      assert.equal(destroys, 1);
    } finally {
      await server.close();
    }
  });

  it('wraps non-Error connectionError values as Errors with cause preserved', async () => {
    const client = new Client('iggy://iggy:iggy@127.0.0.1:1');
    const emitter = new EventEmitter();
    let resolveEnded!: () => void;
    const ended = new Promise<void>((resolve) => { resolveEnded = resolve; });
    const custom: RawClient = {
      sendCommand: async () => ({ status: 0, length: 0, data: Buffer.alloc(0) }),
      isAuthenticated: true,
      authenticate: async () => true,
      connect: async () => undefined,
      destroy: () => { resolveEnded(); },
      ended,
      on: (ev, cb) => { emitter.on(ev, cb); },
      once: (ev, cb) => { emitter.once(ev, cb); },
      off: (ev, cb) => { emitter.off(ev, cb); },
      getReadStream: () => { throw new Error('unused'); },
    };
    const seen: Error[] = [];
    client.on('error', (error) => seen.push(error));
    try {
      client.clientProvider = async () => custom;
      await client.connect();
      emitter.emit('connectionError', 'socket dropped');
      emitter.emit('connectionError');
      assert.equal(seen.length, 2);
      assert.ok(seen[0] instanceof Error);
      assert.equal(seen[0].cause, 'socket dropped');
      assert.ok(seen[1] instanceof Error);
      assert.equal(seen[1].cause, undefined);
    } finally {
      await client.destroy();
    }
  });

  it('closes the replacements that calls used when the provider rejects at shutdown', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const replacements = [new CommandResponseStream(config), new CommandResponseStream(config)];
    const failure = new Error('provider failed');
    try {
      for (const replacement of replacements) {
        client.clientProvider = async () => replacement;
        await client.connect();
      }
      const sockets = replacements.map((replacement) => replacement.getReadStream() as Socket);
      let closedAtEnd: boolean | undefined;
      client.on('end', () => { closedAtEnd = sockets.every((socket) => socket.destroyed); });
      client.clientProvider = async () => { throw failure; };
      await assert.rejects(client.destroy(), (error) => error === failure);
      assert.equal(closedAtEnd, true);
    } finally {
      for (const replacement of replacements) replacement.destroy();
      await server.close();
    }
  });

  it('reports the lifecycle events of a replacement client once', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const replacement = new CommandResponseStream(config);
    const events = record(client);
    let connected = 0;
    client.once('connected', () => { connected += 1; });
    try {
      client.clientProvider = async () => replacement;
      await client.connect();
      await client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0));
      assert.equal(connected, 1);
      await client.destroy();
      assert.deepEqual(events, ['connecting', 'connected', 'end']);
    } finally {
      replacement.destroy();
      await server.close();
    }
  });

  it('reports a failed dial of a replacement client', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    await server.close();
    const client = new Client(config);
    const replacement = new CommandResponseStream(config);
    const events = record(client);
    try {
      client.clientProvider = async () => replacement;
      await assert.rejects(client.connect());
      assert.deepEqual(events, ['connecting', 'error']);
    } finally {
      await client.destroy();
    }
  });

  it('shares the first dial with a connect() made from a synchronous lookup', async () => {
    const server = await startServer();
    let accepted = 0;
    server.server.on('connection', () => { accepted += 1; });
    let reentered = false;
    const config = clientConfig(server.server);
    let raw!: CommandResponseStream;
    const client: Client = new Client({ ...config, options: { ...config.options, host: 'bootstrap.example.test', family: 4,
      lookup: (_hostname: string, _options: unknown, callback: (error: null, address: string, family: number) => void) => {
        if (!reentered) {
          reentered = true;
          raw.connect().catch(() => undefined);
        }
        callback(null, '127.0.0.1', 4);
      } } as ClientConfig['options'] });
    try {
      raw = await client.clientProvider() as CommandResponseStream;
      await raw.connect();
      assert.equal(accepted, 1);
      await Promise.race([client.destroy(), sleep(2_000).then(() => assert.fail('destroy hung'))]);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('delivers connected before connect resolves, so disconnect cannot overtake it', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const raw = await client.clientProvider();
    const socketOpenAtEvent: boolean[] = [];
    client.on('connected', () => { socketOpenAtEvent.push(!(raw.getReadStream() as Socket).destroyed); });
    try {
      await client.connect();
      await client.disconnect();
      await nextTick();
      assert.deepEqual(socketOpenAtEvent, [true]);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('announces the dial before a synchronous lookup failure', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    config.options = { host: 'bootstrap.example.test', port: (server.server.address() as AddressInfo).port,
      family: 4, lookup: () => { throw new Error('lookup unavailable'); } };
    const client = new Client(config);
    const events = record(client);
    try {
      await assert.rejects(client.system.ping());
      await nextTick();
      assert.deepEqual(events, ['connecting', 'error']);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('announces the dial and its error when destroy follows an unreadable CA file', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client({ ...config, transport: 'TLS', options: { ...config.options, caFile: '/nonexistent/ca.pem' } });
    const events = record(client);
    const raw = await client.clientProvider() as CommandResponseStream;
    try {
      await assert.rejects(raw.connect(), TypeError);
    } finally {
      await client.destroy();
      await server.close();
    }
    assert.deepEqual(events, ['connecting', 'error', 'end']);
  });

  it('shares a reentrant shutdown and closes the provider when a raw reset listener throws', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    const client = new Client(config);
    const original = await client.clientProvider();
    const replacement = new CommandResponseStream(config);
    const failure = new Error('reset listener failed');
    let reentrant: Promise<void> | undefined;
    let provided = 0;
    try {
      await client.system.ping();
      client.clientProvider = async () => { provided += 1; return replacement; };
      await client.sendBinaryRequest(COMMAND_CODE.Ping, Buffer.alloc(0));
      const socket = replacement.getReadStream() as Socket;
      original.once('session', () => {
        reentrant = client.destroy();
        throw failure;
      });
      const destroyed = client.destroy();
      await assert.rejects(destroyed, (error) => error === failure);
      assert.equal(reentrant, destroyed);
      assert.equal(client.destroy(), destroyed);
      assert.ok(socket.destroyed);
      assert.equal(provided, 2, 'the request and shutdown each obtain the replacement once');
    } finally {
      original.destroy();
      replacement.destroy();
      await server.close();
    }
  });

  it('settles destruction after public end listeners are removed', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const raw = await client.clientProvider();
    try {
      await client.system.ping();
      const closed = once(raw.getReadStream(), 'close');
      assert.ok(raw instanceof CommandResponseStream);
      raw.removeAllListeners('end');
      let finished = false;
      const destroyed = client.destroy();
      void destroyed.then(() => { finished = true; });
      assert.equal(client.destroy(), destroyed);
      await closed;
      await nextTick();
      assert.ok(finished, 'public listeners must not own shutdown completion');
    } finally {
      raw.destroy();
      await server.close();
    }
  });

  for (const failure of ['lookup unavailable', { reason: 'lookup unavailable' }]) {
    it(`reports a non-Error ${typeof failure} lookup failure with its cause`, async () => {
      const server = await startServer();
      const config = clientConfig(server.server);
      config.options = { host: 'bootstrap.example.test', port: (server.server.address() as AddressInfo).port,
        family: 4, lookup: () => { throw failure; } };
      const client = new Client(config);
      const errors: Error[] = [];
      client.on('error', (error) => errors.push(error));
      try {
        await assert.rejects(client.system.ping());
        await nextTick();
        assert.equal(errors.length, 1);
        assert.ok(errors[0] instanceof Error);
        assert.equal(errors[0].cause, failure);
      } finally {
        await client.destroy();
        await server.close();
      }
    });
  }

  it('does not dial a queued request after destruction', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const events = record(client);
    try {
      const ping = client.system.ping();
      const rejected = assert.rejects(ping, { message: 'client destroyed' });
      await client.destroy();
      await rejected;
      await nextTick();
      assert.equal(server.peers.size, 0);
      assert.deepEqual(events, ['end']);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('awaits an asynchronous raw client destroy through SimpleClient', async () => {
    const server = await startServer();
    const raw = new CommandResponseStream(clientConfig(server.server));
    const destroy = raw.destroy.bind(raw);
    let release!: () => void;
    const pending = new Promise<void>((resolve) => { release = resolve; });
    raw.destroy = async () => { await pending; await destroy(); };
    const client = new SimpleClient(raw);
    let finished = false;
    try {
      const ended = client.destroy().then(() => { finished = true; });
      await nextTick();
      assert.equal(finished, false);
      release();
      await ended;
      assert.equal(finished, true);
    } finally {
      release();
      await destroy();
      await server.close();
    }
  });

  it('waits for the close signal of a raw client wrapper whose destroy returns nothing', async () => {
    const server = await startServer();
    const inner = new CommandResponseStream(clientConfig(server.server));
    const destroyInner = inner.destroy.bind(inner);
    const wrapper = Object.create(inner, {
      destroy: { value: () => { setTimeout(destroyInner, 25); } }
    }) as CommandResponseStream;
    try {
      await inner.connect();
      const socket = inner.getReadStream() as Socket;
      await new SimpleClient(wrapper).destroy();
      assert.equal(socket.destroyed, true);
    } finally {
      destroyInner();
      await server.close();
    }
  });

  it('accepts custom raw clients whose synchronous destroy returns a socket', async () => {
    const socket = new Socket();
    const client = new SimpleClient({
      sendCommand: async () => { throw new Error('No command expected'); },
      isAuthenticated: false,
      authenticate: async () => false,
      destroy: () => socket.destroy(),
      on: () => undefined,
      once: () => undefined,
      getReadStream: () => socket
    });
    await client.destroy();
    assert.ok(socket.destroyed);
  });

  it('keeps raw destroy synchronous and reports socket closure through end', async () => {
    const server = await startServer();
    const raw = getRawClient(clientConfig(server.server));
    const client = new SimpleClient(raw);
    try {
      await client.system.ping();
      const socket = raw.getReadStream() as Socket;
      let closed = false;
      socket.once('close', () => { closed = true; });
      const ended = new Promise<void>((resolve) => raw.once('end', () => {
        assert.ok(closed);
        resolve();
      }));
      const result: void = raw.destroy();
      assert.equal(result, undefined);
      assert.ok(socket.destroyed);
      assert.equal(raw.destroy(), undefined);
      await ended;
    } finally {
      await raw.destroy();
      await server.close();
    }
  });

  it('does not turn an end listener exception into an unhandled rejection', () => {
    assertScriptExits(`
        import { CommandResponseStream } from ${JSON.stringify(new URL('./client.socket.ts', import.meta.url).href)};
        process.on('unhandledRejection', () => process.exit(2));
        process.once('uncaughtException', (error, origin) => {
          process.exit(error.message === 'listener failed' && origin === 'uncaughtException' ? 0 : 3);
        });
        const client = new CommandResponseStream('iggy://iggy:iggy@127.0.0.1:1');
        client.on('end', () => { throw new Error('listener failed'); });
        client.destroy();
        setTimeout(() => process.exit(4), 2000);
      `);
  });

  it('announces one connecting phase across retry bursts until a link succeeds', async () => {
    const server = await startServer();
    const config = clientConfig(server.server);
    await server.close();
    config.reconnect = { enabled: true, interval: 1, maxRetries: 2 };
    const client = new CommandResponseStream(config);
    let connecting = 0;
    let failures = 0;
    client.on('connecting', () => { connecting += 1; });
    client.on('connectionError', () => { failures += 1; });
    const failThreeDials = async () => {
      const target = failures + 3;
      await assert.rejects(client.sendCommand(COMMAND_CODE.Ping, Buffer.alloc(0), {
        deadline: Date.now() + 5000
      }), NotConnectedError);
      assert.equal(failures, target, 'bootstrap must use its configured retry budget');
    };
    try {
      await failThreeDials();
      assert.equal(connecting, 1);
      await failThreeDials();
      assert.equal(connecting, 1);
      server.server.listen(config.options.port, '127.0.0.1');
      await once(server.server, 'listening');
      await client.sendCommand(COMMAND_CODE.Ping, Buffer.alloc(0));
      assert.equal(connecting, 1);
      const socket = client.getReadStream() as Socket;
      const closed = once(socket, 'close');
      socket.destroy();
      await closed;
      await client.sendCommand(COMMAND_CODE.Ping, Buffer.alloc(0));
      assert.equal(connecting, 2);
    } finally {
      const ended = once(client, 'end');
      client.destroy();
      await ended;
      await server.close();
    }
  });

  it('keeps listeners across replacement links without reattaching them', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    const calls = { kept: 0, once: 0, removed: 0 };
    const removed = () => { calls.removed += 1; };
    client.on('connected', () => { calls.kept += 1; });
    client.once('connected', () => { calls.once += 1; });
    client.on('connected', removed);
    try {
      await client.system.ping();
      client.off('connected', removed);
      client.once('connected', removed);
      client.removeListener('connected', removed);
      const emitters = [client['events'], client['providerState'].lifecycle, client['ends']];
      const count = (name: string) => emitters.map((emitter) => emitter.listenerCount(name));
      const names = ['connecting', 'connected', 'connectionError', 'end'];
      const counts = Object.fromEntries(names.map((name) => [name, count(name)]));
      for (let replacement = 0; replacement < 3; replacement += 1) {
        const socket = client['events'].getReadStream() as Socket;
        const closed = once(socket, 'close');
        for (const peer of server.peers) peer.destroy();
        await closed;
        await client.system.ping();
      }
      assert.deepEqual(calls, { kept: 4, once: 1, removed: 1 });
      for (const name of names) assert.deepEqual(count(name), counts[name]);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  it('uses the public client as the listener receiver and allows self-removal', async () => {
    const client = new Client('iggy://iggy:iggy@127.0.0.1:1');
    let calls = 0;
    function listener(this: Client) {
      assert.equal(this, client);
      calls += 1;
      this.off('error', listener);
    }
    try {
      client.on('error', listener);
      client['events'].emit('connectionError', new Error('first'));
      client['events'].emit('connectionError', new Error('second'));
      assert.equal(calls, 1);
      client.once('error', listener);
      client['events'].emit('connectionError', new Error('third'));
      client['events'].emit('connectionError', new Error('fourth'));
      assert.equal(calls, 2);
      client.on('error', listener).on('error', listener);
      client.off('error', listener);
      client['events'].emit('connectionError', new Error('fifth'));
      assert.equal(calls, 3, 'off removes only the latest duplicate registration');
      assert.equal(client['providerState'].lifecycle.listenerCount('connectionError'), 0);
    } finally {
      await client.destroy();
    }
  });

  it('keeps connected listener exceptions outside transport retry handling', () => {
    assertScriptExits(`
        import { createServer } from 'node:net';
        import { once } from 'node:events';
        import { CommandResponseStream } from ${JSON.stringify(new URL('./client.socket.ts', import.meta.url).href)};
        const server = createServer();
        server.listen(0, '127.0.0.1');
        await once(server, 'listening');
        const client = new CommandResponseStream({
          transport: 'TCP',
          options: { host: '127.0.0.1', port: server.address().port },
          reconnect: { enabled: false, interval: 0, maxRetries: 0 },
          heartbeatInterval: 0
        });
        let calls = 0;
        process.once('uncaughtException', (error, origin) => {
          const socket = client.getReadStream();
          process.exit(error.message === 'listener failed' && origin === 'uncaughtException'
            && calls === 1 && socket && !socket.destroyed ? 0 : 3);
        });
        process.on('unhandledRejection', () => process.exit(4));
        client.on('connected', () => { calls += 1; throw new Error('listener failed'); });
        client.sendCommand(${COMMAND_CODE.Ping}, Buffer.alloc(0)).catch(() => process.exit(2));
        setTimeout(() => process.exit(5), 2000);
      `);
  });

  for (const event of ['eviction', 'connectionError'] as const) {
    it(`keeps ${event} listener exceptions outside eviction handling`, () => {
      assertScriptExits(`
          import { createServer } from 'node:net';
          import { once } from 'node:events';
          import { CommandResponseStream } from ${JSON.stringify(new URL('./client.socket.ts', import.meta.url).href)};
          import { Command, EVICTION_OFFSET, EvictionReason, HEADER_SIZE, REPLY_OFFSET } from ${JSON.stringify(new URL('../wire/vsr/header.ts', import.meta.url).href)};
          const eviction = Buffer.alloc(HEADER_SIZE);
          eviction.writeUInt32LE(HEADER_SIZE, REPLY_OFFSET.size);
          eviction.writeUInt8(Command.Eviction, REPLY_OFFSET.command);
          eviction.writeUInt8(EvictionReason.SessionError, EVICTION_OFFSET.reason);
          const server = createServer((socket) => {
            socket.on('error', () => {});
            socket.once('data', () => socket.write(eviction));
          });
          server.listen(0, '127.0.0.1');
          await once(server, 'listening');
          const client = new CommandResponseStream({
            transport: 'TCP',
            options: { host: '127.0.0.1', port: server.address().port },
            reconnect: { enabled: false, interval: 0, maxRetries: 0 },
            heartbeatInterval: 0
          });
          let calls = 0;
          process.once('uncaughtException', (error, origin) => {
            process.exit(error.message === 'listener failed' && origin === 'uncaughtException' && calls === 1 ? 0 : 3);
          });
          process.on('unhandledRejection', () => process.exit(4));
          client.on('connectionError', () => {});
          client.on(${JSON.stringify(event)}, () => { calls += 1; throw new Error('listener failed'); });
          client.sendCommand(${COMMAND_CODE.Ping}, Buffer.alloc(0)).catch(() => {});
          setTimeout(() => process.exit(5), 2000);
        `);
    });
  }

  it('supports JavaScript node:events.once and removes its temporary listeners', async () => {
    const server = await startServer();
    const client = new Client(clientConfig(server.server));
    try {
      const connected = once(client as unknown as EventEmitter, 'connected');
      await client.system.ping();
      await connected;
      assert.equal(client['providerState'].lifecycle.listenerCount('connected'), 0);
      assert.equal(client['providerState'].lifecycle.listenerCount('connectionError'), 0);
    } finally {
      await client.destroy();
      await server.close();
    }
  });

  for (const listen of [true, false]) {
    it(`preserves a refused command and tolerates ${listen ? 'a one-shot' : 'no'} error listener`, async () => {
      const server = await startServer();
      const config = clientConfig(server.server);
      await server.close();
      config.reconnect = { enabled: true, interval: 1, maxRetries: 2 };
      const client = new Client(config);
      const errors: Error[] = [];
      const dials: string[] = [];
      client.on('connecting', () => dials.push('connecting'));
      if (listen) client.once('error', (error) => errors.push(error));
      try {
        await assert.rejects(client.session.login({ username: 'iggy', password: 'iggy' }), (error: unknown) => {
          assert.ok(error instanceof NotConnectedError);
          assert.equal((error.cause as NodeJS.ErrnoException).code, 'ECONNREFUSED');
          return true;
        });
        assert.equal(dials.length, 1);
        assert.equal(errors.length, listen ? 1 : 0);
      } finally {
        await client.destroy();
      }
    });
  }
});
