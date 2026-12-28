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
import { deserializeTokens, deserializeCreateToken, deserializeToken } from "./token.utils.js";
import { DeserializeError } from "../error.utils.js";

// Real server wire shape: [nameLength: u8][name][expiry: 8-byte LE, always present, 0 = never-expiring].
// See core/binary_protocol/.../get_personal_access_tokens.rs and core/server/src/responses.rs:1195-1209.
const tokenRecord = (name: string, expiry: bigint = 0n): Buffer => {
  const nameBuf = Buffer.from(name, "utf-8");
  const head = Buffer.from([nameBuf.length]);
  const expiryBuf = Buffer.alloc(8);
  expiryBuf.writeBigUInt64LE(expiry);
  return Buffer.concat([head, nameBuf, expiryBuf]);
};

describe("deserializeTokens", () => {
  it("reads all tokens in a 3-token buffer, including the one after the 2nd", () => {
    const t1 = tokenRecord("ci-a", 123n);
    const t2 = tokenRecord("ci-b");
    const t3 = tokenRecord("x");
    const buffer = Buffer.concat([t1, t2, t3]);

    const tokens = deserializeTokens(buffer);

    assert.deepEqual(
      tokens.map((t) => t.name),
      ["ci-a", "ci-b", "x"],
    );
    assert.notEqual(tokens[0].expiry, null);
    assert.equal(tokens[1].expiry, null);
    assert.equal(tokens[2].expiry, null);
  });

  it("reads all tokens cleanly regardless of record length ordering", () => {
    const t1 = tokenRecord("short");
    const t2 = tokenRecord("second");
    const t3 = tokenRecord("a-much-longer-token-name-here");
    const t4 = tokenRecord("last");
    const buffer = Buffer.concat([t1, t2, t3, t4]);

    const tokens = deserializeTokens(buffer);

    assert.deepEqual(
      tokens.map((t) => t.name),
      ["short", "second", "a-much-longer-token-name-here", "last"],
    );
    assert.ok(tokens.every((t) => t.expiry === null));
  });

  it("decodes a single token with no trailing data", () => {
    const buffer = tokenRecord("solo");

    const tokens = deserializeTokens(buffer);

    assert.deepEqual(tokens, [{ name: "solo", expiry: null }]);
  });

  it("decodes a non-zero expiry into the correct point in time", () => {
    const expiryMicros = 1700000000000000n;
    const buffer = tokenRecord("with-expiry", expiryMicros);

    const tokens = deserializeTokens(buffer);

    assert.equal(tokens[0].expiry?.getTime(), Number(expiryMicros / 1000n));
  });

  it("throws on a buffer truncated before the expiry field", () => {
    const partial = Buffer.concat([Buffer.from([4]), Buffer.from("iggy")]);

    assert.throws(() => deserializeTokens(partial), DeserializeError);
  });

  it("rejects a record cut at every length short of the whole", () => {
    const whole = tokenRecord("iggy", 1700000000000000n);

    for (let length = 1; length < whole.length; length++)
      assert.throws(
        () => deserializeTokens(whole.subarray(0, length)),
        DeserializeError,
        `expected a DeserializeError at length ${length}`
      );

    assert.deepEqual(deserializeTokens(whole).length, 1);
  });

  it("reports the bytes the name needs, not the bytes present", () => {
    const partial = Buffer.concat([Buffer.from([4]), Buffer.from("ig")]);

    try {
      deserializeTokens(partial);
      assert.fail("expected a DeserializeError");
    } catch (error) {
      assert.ok(error instanceof DeserializeError);
      const cause = error.cause as Record<string, unknown>;
      assert.equal(cause.position, 0);
      assert.equal(cause.buffer_size, partial.length);
      // 1 prefix + 4 name + 8 expiry, the whole record the prefix declares.
      assert.equal(cause.lookup, 13);
    }
  });
});

describe("deserializeCreateToken", () => {
  const createRecord = (token: string): Buffer =>
    Buffer.concat([Buffer.from([token.length]), Buffer.from(token, "utf-8")]);

  it("reads the token the server issued", () => {
    const record = createRecord("s3cr3t-value");

    const { bytesRead, data } = deserializeCreateToken(record);

    assert.equal(data.token, "s3cr3t-value");
    assert.equal(bytesRead, record.length);
  });

  it("rejects a truncated token instead of returning a short one", () => {
    const whole = createRecord("s3cr3t-value");

    // Before the guard every one of these returned a clamped token and no error,
    // so the caller stored a secret the server never issued.
    for (let length = 1; length < whole.length; length++)
      assert.throws(
        () => deserializeCreateToken(whole.subarray(0, length)),
        DeserializeError,
        `expected a DeserializeError at length ${length}`
      );
  });

  it("rejects an empty buffer", () => {
    assert.throws(() => deserializeCreateToken(Buffer.alloc(0)), DeserializeError);
  });

  it("reads a token at a non-zero position", () => {
    const record = Buffer.concat([Buffer.alloc(5), createRecord("abc")]);

    const { bytesRead, data } = deserializeCreateToken(record, 5);

    assert.equal(data.token, "abc");
    assert.equal(bytesRead, 4);
  });
});

describe("deserializeToken", () => {
  // `deserializeTokens` only calls this with a byte left to read, so the entry
  // guard is reachable only by calling the record decoder directly.
  it("rejects a position at or past the end of the buffer", () => {
    const record = tokenRecord("iggy");

    assert.throws(() => deserializeToken(Buffer.alloc(0)), DeserializeError);
    assert.throws(() => deserializeToken(record, record.length), DeserializeError);
  });
});
