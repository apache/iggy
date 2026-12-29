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
import { u128LEBufToBigint, u128ToBuf } from "../number.utils.js";
import { HeaderKeyFactory, HeaderValue } from "./header.utils.js";
import { Partitioning } from "./partitioning.utils.js";
import { deserializeBatchMessages, deserializeMessages } from "./poll.utils.js";
import {
  isValidMessageId,
  serializeMessageId,
  resolveMessageId,
  mintMessageId,
  encodeMessagesBatch,
  serializeSendMessages,
  serializeSendMessagesWithHeadroom,
} from "./message.utils.js";

const MESSAGE_ID_SIZE = 16;
const MAX_U128 = (1n << 128n) - 1n;
const NIL_UUID = "00000000-0000-0000-0000-000000000000";
const isZero = (b: Buffer) => b.every((byte) => byte === 0);

describe("isValidMessageId", () => {
  it("accepts undefined, string, number, and bigint", () => {
    assert.ok(isValidMessageId(undefined));
    assert.ok(isValidMessageId("id"));
    assert.ok(isValidMessageId(7));
    assert.ok(isValidMessageId(7n));
  });

  it("rejects other types", () => {
    assert.ok(!isValidMessageId(null));
    assert.ok(!isValidMessageId({}));
  });
});

describe("serializeMessageId", () => {
  it("serializes undefined to a zero u128", () => {
    assert.deepEqual(serializeMessageId(), Buffer.alloc(MESSAGE_ID_SIZE, 0));
  });

  it("serializes a number as little-endian u128", () => {
    assert.deepEqual(serializeMessageId(7), u128ToBuf(7n));
  });

  it("serializes a bigint as little-endian u128", () => {
    assert.deepEqual(serializeMessageId(8n), u128ToBuf(8n));
  });

  it("serializes a UUID string to the same bytes as its numeric value", () => {
    const uuid = "00000000-0000-0000-0000-000000000007";
    assert.deepEqual(serializeMessageId(uuid), u128ToBuf(7n));
  });

  it("accepts the largest u128", () => {
    assert.deepEqual(serializeMessageId(MAX_U128), u128ToBuf(MAX_U128));
  });

  it("rejects a numeric id at or above 2^128", () => {
    assert.throws(() => serializeMessageId(1n << 128n), /2\^128/);
  });

  it("rejects a negative numeric id", () => {
    assert.throws(() => serializeMessageId(-1n), />= 0/);
  });

  it("rejects an unparsable string", () => {
    assert.throws(() => serializeMessageId("not-a-uuid"), /invalid message id/);
  });

  it("rejects an invalid type", () => {
    assert.throws(() => serializeMessageId({}), /invalid message id/);
  });
});

describe("resolveMessageId", () => {
  it("mints a non-zero id for undefined, 0, and 0n", () => {
    for (const id of [undefined, 0, 0n]) {
      const b = resolveMessageId(id);
      assert.equal(b.length, MESSAGE_ID_SIZE);
      assert.ok(!isZero(b));
    }
  });

  it("mints for the all-zero nil UUID string", () => {
    assert.ok(!isZero(resolveMessageId(NIL_UUID)));
  });

  it("passes a provided non-zero id through unchanged", () => {
    assert.deepEqual(resolveMessageId(7n), serializeMessageId(7n));
  });
});

describe("mintMessageId", () => {
  it("returns a non-zero 16-byte buffer", () => {
    const b = mintMessageId();
    assert.equal(b.length, MESSAGE_ID_SIZE);
    assert.ok(!isZero(b));
  });

  it("produces unique, non-zero ids across pool refills", () => {
    const seen = new Set<string>();
    for (let i = 0; i < 10_000; i++) {
      const hex = mintMessageId().toString("hex");
      assert.notEqual(hex, "0".repeat(MESSAGE_ID_SIZE * 2));
      seen.add(hex);
    }
    assert.equal(seen.size, 10_000);
  });

  it("returns owned bytes that survive a later refill", () => {
    const first = mintMessageId().toString("hex");
    const held = mintMessageId();
    const snapshot = held.toString("hex");
    for (let i = 0; i < 10_000; i++) mintMessageId();
    assert.equal(held.toString("hex"), snapshot);
    assert.notEqual(snapshot, first);
  });
});

describe("single-pass batch encoding and decoding wire compatibility", () => {
  it("produces identical wire bytes between serializeSendMessages and headroom encoding across edge cases", () => {
    const payload = Buffer.from("mutable-payload");
    const messages = [
      { id: 1n, payload, originTimestamp: 1_700_000_001_500n },
      {
        id: (1n << 80n) + 42n,
        payload: "utf8-string-payload",
        headers: [{ key: HeaderKeyFactory.String("k"), value: HeaderValue.String("v") }],
        originTimestamp: 1_700_000_000_250n,
      },
      {
        id: "01234567-89ab-cdef-0123-456789abcdef",
        payload: Buffer.alloc(0),
        originTimestamp: 1_700_000_000_250n,
      },
    ];
    const plain = serializeSendMessages(1, 2, messages, Partitioning.PartitionId(3));
    const withHeadroom = serializeSendMessagesWithHeadroom(1, 2, messages, Partitioning.PartitionId(3));
    assert.deepEqual(withHeadroom, plain);

    // Mutating caller payload after encoding must not affect the encoded frame.
    const snapshot = Buffer.from(withHeadroom);
    payload.fill(0xff);
    assert.deepEqual(withHeadroom, snapshot);
  });

  it("decodes single-pass messages identically to deserializeBatchMessages", () => {
    const encoded = encodeMessagesBatch([
      {
        id: u128ToBuf(7n),
        payload: Buffer.from("alpha"),
        userHeaders: Buffer.alloc(0),
        originTimestamp: 1_700_000_000_123n,
      },
      {
        id: u128ToBuf((1n << 96n) | 0xdeadbeefn),
        payload: Buffer.from("beta"),
        userHeaders: Buffer.alloc(0),
        originTimestamp: 1_700_000_005_999n,
      },
    ]);
    const raw = deserializeBatchMessages(encoded);
    const decoded = deserializeMessages(encoded, 0, 2);
    assert.equal(decoded.length, raw.length);
    for (let i = 0; i < raw.length; i += 1) {
      assert.equal(decoded[i].headers.checksum, raw[i].checksum);
      assert.equal(decoded[i].headers.id, raw[i].id);
      assert.equal(decoded[i].headers.offset, raw[i].offset);
      assert.equal(decoded[i].headers.timestamp.getTime(), Number(raw[i].timestamp / 1000n));
      assert.equal(decoded[i].headers.originTimestamp.getTime(), Number(raw[i].originTimestamp / 1000n));
      assert.deepEqual(decoded[i].payload, raw[i].payload);
      assert.deepEqual(decoded[i].userHeaders, []);
    }
    // Check fast 16-byte u128LEBufToBigint preserves input and handles high-bit values.
    const high = (1n << 127n) + 99n;
    const highBuf = u128ToBuf(high);
    const copy = Buffer.from(highBuf);
    assert.equal(u128LEBufToBigint(highBuf), high);
    assert.deepEqual(highBuf, copy);
  });
});
