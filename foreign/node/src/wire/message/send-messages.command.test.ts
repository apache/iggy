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

import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { uuidv7, uuidv4 } from "uuidv7";
import type { CommandResponse, RawClient } from "../../client/client.type.js";
import {
  SEND_MESSAGES,
  sendMessages,
  type SendMessages,
  type SendMessagesConfirmation,
} from "./send-messages.command.js";
import { HeaderValue, HeaderKeyFactory, serializeHeaders } from "./header.utils.js";
import { BATCH_HEADER_SIZE, FRAME_HEADER_SIZE, deserializeFrameHeader } from "./iggy-header.utils.js";
import { Partitioning, PartitionKind } from "./partitioning.utils.js";
import { serializePartitionRoute } from '../partition/partition-route.js';
import { COMMAND_CODE } from "../command.code.js";
import { DeserializeError, responseError } from "../error.utils.js";

const SUCCESS = 0;

const CONFIRMATION_SIZE = 20;

const confirmation = (partitionId: number): SendMessagesConfirmation => ({
  streamId: 1,
  topicId: 2,
  partitionId,
  baseOffset: 42n,
});

const serializeConfirmations = (
  confirmations: SendMessagesConfirmation[],
): Buffer => {
  const b = Buffer.allocUnsafe(4 + confirmations.length * CONFIRMATION_SIZE);
  b.writeUInt32LE(confirmations.length, 0);
  confirmations.forEach((c, index) => {
    const at = 4 + index * CONFIRMATION_SIZE;
    b.writeUInt32LE(c.streamId, at);
    b.writeUInt32LE(c.topicId, at + 4);
    b.writeUInt32LE(c.partitionId, at + 8);
    b.writeBigUInt64LE(c.baseOffset, at + 12);
  });
  return b;
};

const response = (data: Buffer) => ({
  status: SUCCESS,
  length: data.length,
  data,
});

describe("SendMessages", () => {
  describe("serialize", () => {
    const t1 = {
      streamId: 911,
      topicId: 213,
      messages: [
        { payload: "a" },
        { id: 0, payload: "b" },
        { id: 123, payload: "X" },
        { id: 0n, payload: "c" },
        { id: 1236234534554n, payload: "X" },
        { id: uuidv4(), payload: "d" },
        { id: uuidv7(), payload: "e" },
      ],
    };

    it("serialize SendMessages into a buffer", () => {
      // metadata length prefix (4) + metadata (18) + batch header (256) +
      // 7 frames of 48-byte header + 1-byte payload (343)
      assert.deepEqual(SEND_MESSAGES.serialize(t1).length, 621);
    });

    it("serialize all kinds of messageId", () => {
      assert.doesNotThrow(() => SEND_MESSAGES.serialize(t1));
    });

    it("does not throw on number message id", () => {
      const t = { ...t1, messages: [{ id: 42, payload: "m" }] };
      assert.doesNotThrow(() => SEND_MESSAGES.serialize(t));
    });

    it("does not throw on bigint message id", () => {
      const t = { ...t1, messages: [{ id: 123n, payload: "m" }] };
      assert.doesNotThrow(() => SEND_MESSAGES.serialize(t));
    });

    it("does not throw on uuid message id", () => {
      const t = { ...t1, messages: [{ id: uuidv4(), payload: "uuid" }] };
      assert.doesNotThrow(() => SEND_MESSAGES.serialize(t));
    });

    it("throw on invalid string message id", () => {
      const t = { ...t1, messages: [{ id: "foo", payload: "m" }] };
      assert.throws(() => SEND_MESSAGES.serialize(t));
    });

    it("throw on invalid number message id", () => {
      const t = { ...t1, messages: [{ id: -12, payload: "n" }] };
      assert.throws(() => SEND_MESSAGES.serialize(t));
    });

    it("throw on invalid bigint message id", () => {
      const t = { ...t1, messages: [{ id: -12n, payload: "bn" }] };
      assert.throws(() => SEND_MESSAGES.serialize(t));
    });

    it("serialize message with headers", () => {
      const t: SendMessages = {
        streamId: 911,
        topicId: 213,
        messages: [
          {
            payload: "m",
            headers: [
              {
                key: HeaderKeyFactory.String("p"),
                value: HeaderValue.Bool(true),
              },
            ],
          },
          {
            payload: "q",
            headers: [
              {
                key: HeaderKeyFactory.String("v-aze"),
                value: HeaderValue.Uint8(128),
              },
            ],
          },
          {
            payload: "x",
            headers: [
              {
                key: HeaderKeyFactory.String("q"),
                value: HeaderValue.Double(1 / 3),
              },
            ],
          },
          {
            payload: "s",
            headers: [
              {
                key: HeaderKeyFactory.String("x"),
                value: HeaderValue.Uint32(123),
              },
            ],
          },
          {
            payload: "r",
            headers: [
              {
                key: HeaderKeyFactory.String("y"),
                value: HeaderValue.Uint64(42n),
              },
            ],
          },
          {
            payload: "g",
            headers: [
              {
                key: HeaderKeyFactory.String("y"),
                value: HeaderValue.Float(42.3),
              },
            ],
          },
          {
            payload: "c",
            headers: [
              {
                key: HeaderKeyFactory.String("ID"),
                value: HeaderValue.String(uuidv7()),
              },
            ],
          },
          {
            payload: "l",
            headers: [
              {
                key: HeaderKeyFactory.String("val"),
                value: HeaderValue.Raw(Buffer.from(uuidv4())),
              },
            ],
          },
        ],
      };
      assert.doesNotThrow(() => SEND_MESSAGES.serialize(t));
    });

    it("serialize a message with an empty payload and no user headers", () => {
      for (const payload of ["", Buffer.alloc(0)]) {
        const t = { ...t1, messages: [{ id: 1, payload }] };
        const b = SEND_MESSAGES.serialize(t);
        const frameStart = 4 + b.readUInt32LE(0) + BATCH_HEADER_SIZE;
        const frame = deserializeFrameHeader(b, frameStart);
        assert.equal(frame.id, 1n);
        assert.equal(frame.payloadLength, 0);
        assert.equal(frame.userHeadersLength, 0);
        assert.equal(b.length, frameStart + FRAME_HEADER_SIZE);
      }
    });

    it("serialize a message with an empty payload and user headers", () => {
      const headers = [
        {
          key: HeaderKeyFactory.String("tombstone"),
          value: HeaderValue.Bool(true),
        },
      ];
      const t = { ...t1, messages: [{ id: 1, payload: "", headers }] };
      const b = SEND_MESSAGES.serialize(t);
      const frameStart = 4 + b.readUInt32LE(0) + BATCH_HEADER_SIZE;
      const frame = deserializeFrameHeader(b, frameStart);
      const userHeaders = serializeHeaders(headers);
      assert.equal(frame.payloadLength, 0);
      assert.equal(frame.userHeadersLength, userHeaders.length);
      assert.deepEqual(b.subarray(frameStart + FRAME_HEADER_SIZE), userHeaders);
    });
  });

  describe('deserialize', () => {

    it('reads one confirmation', () => {
      const confirmations = [confirmation(3)];
      const r = response(serializeConfirmations(confirmations));
      assert.deepEqual(SEND_MESSAGES.deserialize(r), { confirmations });
    });

    it('reads every confirmation of a multi-partition send', () => {
      const confirmations = [confirmation(0), confirmation(1), confirmation(2)];
      const r = response(serializeConfirmations(confirmations));
      assert.deepEqual(SEND_MESSAGES.deserialize(r), { confirmations });
    });

    it('reads the wire layout of a confirmation', () => {
      const r = response(Buffer.from([
        0x01, 0x00, 0x00, 0x00, // count
        0x01, 0x00, 0x00, 0x00, // streamId
        0x02, 0x00, 0x00, 0x00, // topicId
        0x03, 0x00, 0x00, 0x00, // partitionId
        0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // baseOffset
      ]));
      assert.deepEqual(SEND_MESSAGES.deserialize(r), {
        confirmations: [
          { streamId: 1, topicId: 2, partitionId: 3, baseOffset: 4n }
        ]
      });
    });

    it('reads a committed send that reports no offsets as an empty list', () => {
      const r = response(serializeConfirmations([]));
      assert.deepEqual(SEND_MESSAGES.deserialize(r), { confirmations: [] });
    });

    it('reads the bodiless legacy server reply as an empty list', () => {
      const r = response(Buffer.alloc(0));
      assert.deepEqual(SEND_MESSAGES.deserialize(r), { confirmations: [] });
    });

    it('throws on a truncated body', () => {
      const data = serializeConfirmations([confirmation(0), confirmation(1)]);
      for (let i = 1; i < data.length; i += 1)
        assert.throws(
          () => SEND_MESSAGES.deserialize(response(data.subarray(0, i))),
          DeserializeError,
          `expected error for truncation at byte ${i}`
        );
    });

    it('throws on trailing bytes', () => {
      const data = Buffer.concat([
        serializeConfirmations([confirmation(1)]),
        Buffer.from([0xFF])
      ]);
      assert.throws(
        () => SEND_MESSAGES.deserialize(response(data)),
        DeserializeError
      );
    });

    it('throws on a count no body could hold', () => {
      const data = Buffer.alloc(4);
      data.writeUInt32LE(0xFFFF_FFFF, 0);
      assert.throws(
        () => SEND_MESSAGES.deserialize(response(data)),
        DeserializeError
      );
    });

  });
});

const routeBody = (partitionsCount: number): Buffer => {
  const body = Buffer.alloc(25);
  body.writeUInt32LE(partitionsCount, 20);
  return body;
};

const sendClient = (partitionsCount: number, refuseFirstSend = false) => {
  const sent: { code: number, payload: Buffer }[] = [];
  const events = new EventEmitter();
  const client = {
    on: events.on.bind(events),
    emit: events.emit.bind(events),
    sendCommand: async (code: number, payload: Buffer): Promise<CommandResponse> => {
      sent.push({ code, payload });
      if (code === COMMAND_CODE.SendMessages && refuseFirstSend) {
        refuseFirstSend = false;
        throw responseError(code, 87);
      }
      return response(code === COMMAND_CODE.GetPartitionRoute ? routeBody(partitionsCount) : Buffer.alloc(0));
    }
  } as unknown as RawClient;
  return { client, sent };
};

const sentPartitions = (sent: { code: number, payload: Buffer }[]) =>
  sent.filter(({ code }) => code === COMMAND_CODE.SendMessages).map(({ payload }) => {
    assert.equal(payload[16], PartitionKind.PartitionId);
    return payload.readUInt32LE(18);
  });

const countOf = (sent: { code: number }[], code: number) =>
  sent.filter((entry) => entry.code === code).length;

const request = { streamId: 1, topicId: 2, messages: [{ payload: "m" }] };

describe("SendMessages partition resolution", () => {
  it("resolves Balanced sends round-robin from one route read", async () => {
    const { client, sent } = sendClient(3);
    const send = sendMessages(async () => client);
    for (let index = 0; index < 4; index += 1) await send(request);
    assert.deepEqual(sentPartitions(sent), [0, 1, 2, 0]);
    assert.equal(countOf(sent, COMMAND_CODE.GetPartitionRoute), 1);
  });

  it("waits for a route to become ready within the original send deadline", async () => {
    const { client } = sendClient(2);
    const sendCommand = client.sendCommand;
    let reads = 0;
    const deadlines: number[] = [];
    client.sendCommand = async (code, payload, options) => {
      deadlines.push(options!.deadline!);
      if (code === COMMAND_CODE.GetPartitionRoute && ++reads === 1)
        throw responseError(code, 58);
      return sendCommand(code, payload, options);
    };
    await sendMessages(async () => client)(request);
    assert.equal(reads, 2);
    assert.equal(new Set(deadlines).size, 1);
  });

  it("uses refreshed route counts for later balanced sends", async () => {
    const { client, sent } = sendClient(2);
    const send = sendMessages(async () => client);
    await send(request);
    (client as unknown as EventEmitter).emit("partitionRoute", {
      topic: serializePartitionRoute(1, 2, 0).subarray(0, -4).toString('hex'), count: 3, metadataOp: 1n
    });
    await send(request);
    await send(request);
    assert.deepEqual(sentPartitions(sent), [0, 1, 2]);
    assert.equal(countOf(sent, COMMAND_CODE.GetPartitionRoute), 1);
  });

  it("hashes MessageKey sends with XXH32 seed 0 like the Rust SDK", async () => {
    const { client, sent } = sendClient(4);
    const send = sendMessages(async () => client);
    await send({ ...request, partition: Partitioning.MessageKey("abc") });
    for (let key = 0; key < 64; key += 1)
      await send({ ...request, partition: Partitioning.MessageKey(`key-${key}`) });
    const [first, ...rest] = sentPartitions(sent);
    assert.equal(first, 0x32D153FF % 4); // XXH32("abc", 0)
    assert.ok(rest.every((partition) => partition >= 0 && partition < 4));
  });

  it("reads the partition count again and retries after a history-unavailable send refusal", async () => {
    const { client, sent } = sendClient(2, true);
    const send = sendMessages(async () => client);
    await send(request);
    assert.equal(countOf(sent, COMMAND_CODE.GetPartitionRoute), 2);
  });

  it("shares the replacement count when concurrent sends both hit the old incarnation", async () => {
    const { client, sent } = sendClient(4);
    const send = sendMessages(async () => client);
    const keyed = { ...request, partition: Partitioning.MessageKey("abc") };
    const submit = client.sendCommand;
    let lookups = 0;
    let attempts = 0;
    client.partitionCount = async () => ++lookups === 1 ? 4 : 8;
    client.sendCommand = async (code, payload, options) => {
      const result = await submit(code, payload, options);
      if (++attempts <= 2) throw responseError(code, 87);
      return result;
    };
    await Promise.all([send(keyed), send(keyed)]);
    assert.deepEqual(sentPartitions(sent), [3, 3, 7, 7]);
    assert.equal(lookups, 2);
  });

  it("ignores an old background count that arrives after a history refusal forced a fresh lookup",
    { timeout: 2_000 }, async (context) => {
      const { client, sent } = sendClient(4);
      const send = sendMessages(async () => client);
      const keyed = { ...request, partition: Partitioning.MessageKey("abc") };
      let now = Date.now();
      context.mock.method(Date, "now", () => now);
      let release!: () => void;
      let reads = 0;
      client.partitionCount = async () => {
        if (++reads === 1) return 4;
        if (reads === 2) return new Promise<number>((resolve) => { release = () => resolve(4); });
        return 8;
      };
      await send(keyed);
      const submit = client.sendCommand;
      client.sendCommand = async (code, payload, options) => {
        client.sendCommand = submit;
        await submit(code, payload, options);
        throw responseError(code, 87);
      };
      now += 30_000;
      await send(keyed);
      release();
      await new Promise(setImmediate);
      await send(keyed);
      assert.deepEqual(sentPartitions(sent), [3, 3, 7, 7]);
      assert.equal(reads, 3);
    });

  it("reads the partition count again after the client changes topics", async () => {
    const { client, sent } = sendClient(2);
    const send = sendMessages(async () => client);
    await send(request);
    (client as unknown as EventEmitter).emit("topicDiscoveryReset");
    await send(request);
    assert.equal(countOf(sent, COMMAND_CODE.GetPartitionRoute), 2);
    assert.deepEqual(sentPartitions(sent), [0, 1], "the round-robin position survives");
  });

  it("keeps the partition count that it read while the rack lookup of a balanced send waits", async () => {
    const { client, sent } = sendClient(3);
    const send = sendMessages(async () => client);
    await send(request);
    client.balancedPartitions = async () => {
      (client as unknown as EventEmitter).emit("topicDiscoveryReset");
      return [];
    };
    await send(request);
    assert.deepEqual(sentPartitions(sent), [0, 1]);
  });

  it("does not share an interrupted partition count lookup with the next session", async () => {
    const { client, sent } = sendClient(2);
    const send = sendMessages(async () => client);
    let rejectLookup!: (error: Error) => void;
    const lookup = new Promise<number>((_, reject) => { rejectLookup = reject; });
    let reads = 0;
    client.partitionCount = async () => ++reads === 1 ? lookup : 2;
    const previous = assert.rejects(send(request), { errorCode: 40 });
    await Promise.resolve();
    (client as unknown as EventEmitter).emit("session", { state: "disconnected", signedIn: true });
    const next = send(request);
    rejectLookup(responseError(COMMAND_CODE.GetPartitionRoute, 40));
    await Promise.all([previous, next]);
    assert.deepEqual(sentPartitions(sent), [0]);
    assert.equal(reads, 2);
  });

  it("starts a separate count lookup for a send during explicit sign-in before the reset event", async () => {
    const { client, sent } = sendClient(2);
    const send = sendMessages(async () => client);
    let lineage = 1;
    Object.defineProperty(client, "lineage", { get: () => lineage });
    const lookups: number[] = [];
    let refuse!: () => void;
    client.partitionCount = async (_stream, _topic, options) => {
      lookups.push(options.lineage!);
      if (options.lineage === 1) return new Promise<number>((_, reject) => {
        refuse = () => reject(responseError(COMMAND_CODE.GetPartitionRoute, 40));
      });
      return 4;
    };
    const previous = assert.rejects(send(request), { errorCode: 40 });
    await Promise.resolve();
    lineage += 1;
    const current = send({ ...request, partition: Partitioning.MessageKey("abc") });
    await Promise.resolve();
    refuse();
    await Promise.all([previous, current]);
    assert.deepEqual(lookups, [1, 2]);
    assert.deepEqual(sentPartitions(sent), [3]);
  });

  it("lets a later sender retry a shared lookup that exhausted the first sender's deadline", async (context) => {
    const { client, sent } = sendClient(2);
    const send = sendMessages(async () => client);
    let now = Date.now();
    context.mock.method(Date, "now", () => now);
    const deadlines: number[] = [];
    let expire!: () => void;
    client.partitionCount = async (_stream, _topic, options) => {
      deadlines.push(options.deadline!);
      if (deadlines.length === 1) return new Promise<number>((_, reject) => {
        expire = () => reject(responseError(COMMAND_CODE.GetPartitionRoute, 58));
      });
      return 4;
    };
    const first = assert.rejects(send(request), { errorCode: 58 });
    await Promise.resolve();
    now += 29_999;
    const second = send(request);
    await Promise.resolve();
    assert.equal(deadlines.length, 1);
    expire();
    await Promise.all([first, second]);
    assert.equal(deadlines[1] - deadlines[0], 29_999);
    assert.deepEqual(sentPartitions(sent), [0]);
  });

  it("continues sending with the held count while one refresh stalls or fails", async (context) => {
    const { client, sent } = sendClient(2);
    const send = sendMessages(async () => client);
    const keyed = { ...request, partition: Partitioning.MessageKey("abc") };
    let now = Date.now();
    context.mock.method(Date, "now", () => now);
    let fail!: () => void;
    let reads = 0;
    client.partitionCount = async () => {
      if (++reads === 1) return 4;
      if (reads === 2) return new Promise<number>((_, reject) => {
        fail = () => reject(new Error("route unavailable"));
      });
      return 8;
    };
    await send(keyed);
    now += 30_000;
    const pending = Promise.all([send(keyed), send(request)]);
    await new Promise(setImmediate);
    const sentBeforeFailure = sentPartitions(sent);
    fail();
    await pending;
    assert.deepEqual(sentBeforeFailure, [3, 3, 0]);
    assert.equal(reads, 2);
    await new Promise(setImmediate);
    // A failed background refresh backs off instead of triggering another lookup on every immediate send.
    await send(keyed);
    assert.equal(reads, 2);
    now += 100;
    await send(keyed);
    await new Promise(setImmediate);
    await send(keyed);
    assert.deepEqual(sentPartitions(sent), [3, 3, 0, 3, 3, 7]);
    assert.equal(reads, 3);
  });

  it("shares the Balanced cursor across cache entries replaced by a session change", async () => {
    const { client, sent } = sendClient(4);
    const send = sendMessages(async () => client);
    let releaseLookup!: () => void;
    let calls = 0;
    client.partitionCount = async () => {
      calls += 1;
      if (calls === 1) {
        await new Promise<void>((resolve) => { releaseLookup = resolve; });
      }
      return 4;
    };
    const first = send(request);
    await new Promise(setImmediate);
    // Session change replaces the topic cache entry while first send's lookup is in flight.
    (client as unknown as EventEmitter).emit("session", { state: "lost", signedIn: true });
    releaseLookup();
    await first;
    await send(request);
    assert.deepEqual(sentPartitions(sent), [0, 1]);
  });

  it("recomputes once when a fresh route lookup reports a different partition count", async () => {
    const { PartitionCountChangedError } = await import("../../client/client.operation.js");
    const { client, sent } = sendClient(4);
    const baseSend = client.sendCommand.bind(client);
    let changedOnce = true;
    client.sendCommand = async (code, payload, options) => {
      if (code === COMMAND_CODE.SendMessages && changedOnce && options?.expectedPartitionCount === 4) {
        changedOnce = false;
        throw new PartitionCountChangedError(8);
      }
      return baseSend(code, payload, options);
    };
    const send = sendMessages(async () => client);
    await send({ ...request, partition: Partitioning.MessageKey("abc") });
    // Key "abc" maps to 3 with 4 partitions and 7 with 8 partitions.
    assert.deepEqual(sentPartitions(sent), [7]);
  });

  it("recomputes a balanced send over the partitions that the client prefers at the new count", async () => {
    const { PartitionCountChangedError } = await import("../../client/client.operation.js");
    const { client, sent } = sendClient(4);
    const baseSend = client.sendCommand.bind(client);
    let changedOnce = true;
    client.sendCommand = async (code, payload, options) => {
      if (code === COMMAND_CODE.SendMessages && changedOnce && options?.expectedPartitionCount === 4) {
        changedOnce = false;
        throw new PartitionCountChangedError(8);
      }
      return baseSend(code, payload, options);
    };
    const counts: number[] = [];
    client.balancedPartitions = async (_stream, _topic, count) => {
      counts.push(count);
      return count === 4 ? [1, 3] : [5, 7];
    };
    await sendMessages(async () => client)(request);
    assert.deepEqual(counts, [4, 8]);
    assert.deepEqual(sentPartitions(sent), [5]);
  });

  it("reads the partition count again after a session reset and after the 30 s TTL expires", async (context) => {
    const { client, sent } = sendClient(2);
    const send = sendMessages(async () => client);
    await send(request);
    assert.equal(countOf(sent, COMMAND_CODE.GetPartitionRoute), 1);

    (client as unknown as EventEmitter).emit("session", { state: "disconnected", signedIn: true });
    await send(request);
    assert.equal(countOf(sent, COMMAND_CODE.GetPartitionRoute), 2);

    // Advance wall clock past the 30 s TTL and issue two concurrent sends: one shared refresh runs.
    const realNow = Date.now;
    let now = realNow();
    context.mock.method(Date, "now", () => now);
    await send(request);
    now += 31_000;
    await Promise.all([send(request), send(request)]);
    assert.equal(countOf(sent, COMMAND_CODE.GetPartitionRoute), 3);
    assert.deepEqual(sentPartitions(sent), [0, 1, 0, 1, 0], "the round-robin position survives TTL refresh");
  });

  it("holds the raw client across the route read and the send", async () => {
    const { client, sent } = sendClient(2);
    let held = false;
    client.hold = () => {
      held = true;
      return () => { held = false; };
    };
    const sendCommand = client.sendCommand;
    client.sendCommand = (code, payload) => {
      assert.equal(held, true);
      return sendCommand(code, payload);
    };
    await sendMessages(async () => client)(request);
    assert.equal(countOf(sent, COMMAND_CODE.GetPartitionRoute), 1);
    assert.equal(held, false);
  });
});
