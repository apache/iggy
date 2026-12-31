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

import { randomBytes } from 'node:crypto';
import { inspect } from 'node:util';
import { u128ToBuf } from '../number.utils.js';

const IV = new Uint32Array([
  0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
  0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19
]);
const PERMUTATION = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8];
const CHUNK_START = 1;
const CHUNK_END = 2;
const ROOT = 8;
const DERIVE_KEY_CONTEXT = 32;
const DERIVE_KEY_MATERIAL = 64;

const rotateRight = (value: number, bits: number) => (value >>> bits) | (value << (32 - bits));

function blake3SingleBlock(input: Buffer, key: Uint32Array, mode: number): Uint32Array {
  const block = Buffer.alloc(64);
  input.copy(block);
  const words = Uint32Array.from({ length: 16 }, (_, index) => block.readUInt32LE(index * 4));
  const state = new Uint32Array([...key, ...IV.subarray(0, 4), 0, 0, input.length,
    CHUNK_START | CHUNK_END | ROOT | mode]);
  let order = Array.from({ length: 16 }, (_, index) => index);
  const mix = (a: number, b: number, c: number, d: number, index: number) => {
    state[a] += state[b] + words[order[index]];
    state[d] = rotateRight(state[d] ^ state[a], 16);
    state[c] += state[d];
    state[b] = rotateRight(state[b] ^ state[c], 12);
    state[a] += state[b] + words[order[index + 1]];
    state[d] = rotateRight(state[d] ^ state[a], 8);
    state[c] += state[d];
    state[b] = rotateRight(state[b] ^ state[c], 7);
  };
  for (let round = 0; round < 7; round++) {
    mix(0, 4, 8, 12, 0);
    mix(1, 5, 9, 13, 2);
    mix(2, 6, 10, 14, 4);
    mix(3, 7, 11, 15, 6);
    mix(0, 5, 10, 15, 8);
    mix(1, 6, 11, 12, 10);
    mix(2, 7, 8, 13, 12);
    mix(3, 4, 9, 14, 14);
    order = PERMUTATION.map(index => order[index]);
  }
  const digest = Uint32Array.from({ length: 8 }, (_, index) => state[index] ^ state[index + 8]);
  words.fill(0);
  state.fill(0);
  block.fill(0);
  return digest;
}

const contextKey = blake3SingleBlock(Buffer.from('apache.iggy join grant v1'), IV, DERIVE_KEY_CONTEXT);

export class JoinGrantSecret {
  readonly #bytes = randomBytes(32);

  exposeHex(): string {
    return this.#bytes.toString('hex');
  }

  exposeBytes(): Buffer {
    return Buffer.from(this.#bytes);
  }

  toString(): string {
    return 'JoinGrantSecret(<redacted>)';
  }

  [inspect.custom](): string {
    return this.toString();
  }
}

export const generateJoinGrantSecret = (): JoinGrantSecret => new JoinGrantSecret();

/** Save the ID as `id.toString()` and restore it with `BigInt(saved)` to retry without losing precision. */
export const generateClusterRequestId = (): bigint => {
  let id: bigint;
  do {
    const bytes = randomBytes(16);
    id = bytes.readBigUInt64LE(0) | (bytes.readBigUInt64LE(8) << 64n);
  } while (id === 0n);
  return id;
};

export const deriveJoinGrantVerifier = (clusterId: bigint, secret: Uint8Array | JoinGrantSecret): Buffer => {
  if (secret instanceof JoinGrantSecret) secret = secret.exposeBytes();
  if (!(secret instanceof Uint8Array) || secret.length !== 32)
    throw new RangeError('A join grant secret must contain exactly 32 bytes');
  const material = Buffer.concat([u128ToBuf(clusterId), secret]);
  const digest = blake3SingleBlock(material, contextKey, DERIVE_KEY_MATERIAL);
  material.fill(0);
  const verifier = Buffer.alloc(32);
  digest.forEach((value, index) => verifier.writeUInt32LE(value, 4 * index));
  return verifier;
};
