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

import { randomFillSync } from 'node:crypto';
import { xxh3 } from '@node-rs/xxhash';
import { u128ToBuf } from '../number.utils.js';
import { serializeHeaders, type Headers } from './header.utils.js';
import { serializeIdentifier, type Id } from '../identifier.utils.js';
import { serializePartitioning, type Partitioning } from './partitioning.utils.js';
import { parse as parseUUID } from '../uuid.utils.js';
import { HEADER_SIZE } from '../vsr/header.js';
import { acquireSendBuffer, markHeaderHeadroom } from '../vsr/index.js';
import {
  BATCH_HEADER_SIZE,
  FRAME_HEADER_SIZE,
  acquireBatchHashScratch,
} from './iggy-header.utils.js';

/** Mask selecting the low 64 bits of a u128, for little-endian half-writes. */
const U64_MASK = 0xFFFF_FFFF_FFFF_FFFFn;

/** Size of the frame checksum field prefixing the frame header. */
const FRAME_CHECKSUM_SIZE = 8;

/** Size of the message ID in bytes (u128) */
const MESSAGE_ID_SIZE = 16;

/** Exclusive upper bound for a numeric message ID: it must be < 2^128 */
const MESSAGE_ID_UPPER_BOUND = 1n << BigInt((MESSAGE_ID_SIZE * 8));

/** Largest representable frame timestamp delta (u32, microseconds) */
const MAX_TIMESTAMP_DELTA = 0xFFFF_FFFFn;

/** Valid types for message ID: numeric, bigint, or UUID string */
export type MessageIdKind = number | bigint | string;

/**
 * Message creation parameters.
 */
export type CreateMessage = {
  /** Optional message ID (auto-generated if not provided) */
  id?: MessageIdKind,
  /** Optional user-defined headers */
  headers?: Headers,
  /** Message payload as string or Buffer */
  payload: string | Buffer,
  /** Optional origin timestamp in microseconds (defaults to send time) */
  originTimestamp?: bigint
};

/**
 * A message prepared for batch encoding.
 */
export type MessageToEncode = {
  /** Message ID as a 16-byte little-endian buffer */
  id: Buffer,
  /** Message payload */
  payload: Buffer,
  /** Serialized user headers */
  userHeaders: Buffer,
  /** Origin timestamp in microseconds */
  originTimestamp: bigint
};

/**
 * Type guard to check if a value is a valid message ID.
 *
 * @param x - Value to check
 * @returns True if the value is a valid MessageIdKind
 */
export const isValidMessageId = (x?: unknown): x is MessageIdKind =>
  x === undefined ||
  'string' === typeof x ||
  'bigint' === typeof x ||
  'number' === typeof x;

/**
 * Serializes a message ID to a 16-byte little-endian buffer.
 * Supports undefined (zero), numeric, bigint, and UUID string formats.
 *
 * @param id - Message ID to serialize
 * @returns 16-byte buffer containing the serialized ID
 * @throws Error if the ID format is invalid
 */
export const serializeMessageId = (id?: unknown) => {

  if(!isValidMessageId(id))
    throw new Error(`invalid message id: '${id}' (use uuid string | number | bigint >= 0)`)

  if(id === undefined)
    return Buffer.alloc(MESSAGE_ID_SIZE, 0); // 0u128

  if ('bigint' === typeof id || 'number' === typeof id) {
    if (id < 0)
      throw new Error(`invalid message id: '${id}' (numeric id must be >= 0)`)

    const idValue = 'number' === typeof id ? BigInt(id) : id;
    if (idValue >= MESSAGE_ID_UPPER_BOUND)
      throw new Error(`invalid message id: '${id}' (numeric id must be < 2^${MESSAGE_ID_SIZE * 8})`)
    return u128ToBuf(idValue);
  }

  try {
    const uuid = parseUUID(id);
    return u128ToBuf(BigInt(`0x${uuid.toHex()}`));
  } catch (err) {
    throw new Error(
      `invalid message id: '${id}' (use uuid string | number | bigint >= 0)`,
      { cause: err }
    )
  }

}

/** Number of ids drawn from the pool per CSPRNG refill */
const ID_POOL_COUNT = 4096;

/** Pooled random bytes and a cursor into them, filled lazily on first mint */
const idPool = Buffer.allocUnsafe(ID_POOL_COUNT * MESSAGE_ID_SIZE);
const idPoolView = new DataView(idPool.buffer, idPool.byteOffset, idPool.byteLength);
let idPoolCursor = idPool.length; // past the end -> refill on first use

/**
 * Mints a random 16-byte message ID from the pool, refilling when drained.
 *
 * @returns 16-byte buffer of random bytes owned by the caller
 */
export const mintMessageId = (): Buffer => {
  if (idPoolCursor + MESSAGE_ID_SIZE > idPool.length) {
    randomFillSync(idPool);
    idPoolCursor = 0;
  }
  const id = Buffer.allocUnsafe(MESSAGE_ID_SIZE);
  idPool.copy(id, 0, idPoolCursor, idPoolCursor + MESSAGE_ID_SIZE);
  idPoolCursor += MESSAGE_ID_SIZE;
  return id;
};

/**
 * Resolves a message ID to a 16-byte little-endian buffer, minting a random
 * one when the ID is absent or zero.
 *
 * @param id - Optional message ID
 * @returns 16-byte little-endian buffer containing a non-zero ID
 */
export const resolveMessageId = (id?: MessageIdKind): Buffer => {
  // An absent or zero id mints a random one.
  if (id === undefined || id === 0 || id === 0n)
    return mintMessageId();
  const bId = serializeMessageId(id);
  // A string id can still be the all-zero nil UUID; mint in that case too.
  return 'string' === typeof id && bId.every((byte) => byte === 0)
    ? mintMessageId()
    : bId;
};

/** Copies 16 random ID bytes from the pool directly into `view` at `offset` with zero allocation. */
const writeMintedMessageId = (view: DataView, offset: number): void => {
  if (idPoolCursor + MESSAGE_ID_SIZE > idPool.length) {
    randomFillSync(idPool);
    idPoolCursor = 0;
  }
  const src = idPoolCursor;
  view.setUint32(offset, idPoolView.getUint32(src, true), true);
  view.setUint32(offset + 4, idPoolView.getUint32(src + 4, true), true);
  view.setUint32(offset + 8, idPoolView.getUint32(src + 8, true), true);
  view.setUint32(offset + 12, idPoolView.getUint32(src + 12, true), true);
  idPoolCursor = src + MESSAGE_ID_SIZE;
};

/** Writes a resolved message ID directly into `view`/`target` at `offset` without per-message Buffer allocation. */
const writeResolvedMessageId = (target: Buffer, view: DataView, offset: number, id?: unknown): void => {
  if (id === undefined || id === 0 || id === 0n) {
    writeMintedMessageId(view, offset);
    return;
  }
  if (!isValidMessageId(id))
    throw new Error(`invalid message id: '${id}' (use uuid string | number | bigint >= 0)`);
  if (typeof id === 'bigint' || typeof id === 'number') {
    if (id < 0)
      throw new Error(`invalid message id: '${id}' (numeric id must be >= 0)`);
    const idValue = typeof id === 'number' ? BigInt(id) : id;
    if (idValue >= MESSAGE_ID_UPPER_BOUND)
      throw new Error(`invalid message id: '${id}' (numeric id must be < 2^${MESSAGE_ID_SIZE * 8})`);
    view.setBigUint64(offset, idValue & U64_MASK, true);
    view.setBigUint64(offset + 8, idValue >> 64n, true);
    return;
  }
  resolveMessageId(id).copy(target, offset);
};

/** Writes the 256-byte batch header into `buf` at `batchStart`, computing `batchChecksum` from `scratch`. */
const writeBatchHeader = (
  buf: Buffer,
  view: DataView,
  batchStart: number,
  originTimestamp: bigint,
  batchLength: bigint,
  messageCount: number,
  scratchBuf: Buffer,
  scratchView: DataView,
): void => {
  scratchView.setBigUint64(0, 0n, true);
  scratchView.setBigUint64(8, 0n, true);
  scratchView.setBigUint64(16, 0n, true);
  scratchView.setBigUint64(24, originTimestamp, true);
  scratchView.setBigUint64(32, batchLength, true);
  scratchView.setUint32(40, messageCount, true);
  const checksum = xxh3.xxh64(scratchBuf.subarray(0, 44 + messageCount * 8));

  view.setBigUint64(batchStart, 0n, true);
  view.setBigUint64(batchStart + 8, 0n, true);
  view.setBigUint64(batchStart + 16, 0n, true);
  view.setBigUint64(batchStart + 24, originTimestamp, true);
  view.setBigUint64(batchStart + 32, batchLength, true);
  view.setBigUint64(batchStart + 40, checksum, true);
  view.setUint32(batchStart + 48, messageCount, true);
  buf.fill(0, batchStart + 52, batchStart + BATCH_HEADER_SIZE);
};

/**
 * Encodes messages into the canonical batch format.
 * Format: [batch header][frames], one frame per message.
 *
 * @param messages - Messages to encode
 * @returns Serialized batch buffer
 * @throws Error if the batch is empty
 */
export const encodeMessagesBatch = (messages: MessageToEncode[]): Buffer => {
  const count = messages.length;
  if (count === 0)
    throw new Error('cannot encode an empty message batch');

  let originTimestamp = messages[0].originTimestamp;
  let framesLength = 0;
  for (let i = 0; i < count; i += 1) {
    const message = messages[i];
    if (message.id.length !== MESSAGE_ID_SIZE)
      throw new Error(
        `invalid message id length: ${message.id.length}, expected ${MESSAGE_ID_SIZE}`
      );
    if (message.originTimestamp < originTimestamp)
      originTimestamp = message.originTimestamp;
    framesLength += FRAME_HEADER_SIZE + message.payload.length + message.userHeaders.length;
  }

  const totalLength = BATCH_HEADER_SIZE + framesLength;
  const buf = Buffer.allocUnsafe(totalLength);
  const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  const { buf: scratchBuf, view: scratchView } = acquireBatchHashScratch(44 + count * 8);
  let pos = BATCH_HEADER_SIZE;

  for (let i = 0; i < count; i += 1) {
    const { id, payload, userHeaders, originTimestamp: msgTs } = messages[i];
    const timestampDelta = msgTs - originTimestamp;
    if (timestampDelta > MAX_TIMESTAMP_DELTA)
      throw new Error(
        `message timestamp delta ${timestampDelta} exceeds u32 range`
      );
    const payloadLen = payload.length;
    const headersLen = userHeaders.length;
    const frameEnd = pos + FRAME_HEADER_SIZE + payloadLen + headersLen;

    id.copy(buf, pos + 8);
    view.setUint32(pos + 24, i, true);
    view.setUint32(pos + 28, Number(timestampDelta), true);
    view.setUint32(pos + 32, headersLen, true);
    view.setUint32(pos + 36, payloadLen, true);
    view.setUint32(pos + 40, 0, true);
    view.setUint32(pos + 44, 0, true);
    if (payloadLen > 0) payload.copy(buf, pos + FRAME_HEADER_SIZE);
    if (headersLen > 0) userHeaders.copy(buf, pos + FRAME_HEADER_SIZE + payloadLen);

    const checksum = xxh3.xxh64(buf.subarray(pos + FRAME_CHECKSUM_SIZE, frameEnd));
    view.setBigUint64(pos, checksum, true);
    scratchView.setBigUint64(44 + i * 8, checksum, true);
    pos = frameEnd;
  }

  writeBatchHeader(buf, view, 0, originTimestamp, BigInt(totalLength), count, scratchBuf, scratchView);
  return buf;
};

const encodeSendMessagesPayload = (
  streamId: Id,
  topicId: Id,
  messages: CreateMessage[],
  partitioning: Partitioning | undefined,
  reserveHeadroom: boolean,
): Buffer => {
  const count = messages.length;
  if (count === 0)
    throw new Error('cannot send an empty message batch');

  const streamIdentifier = serializeIdentifier(streamId);
  const topicIdentifier = serializeIdentifier(topicId);
  const bPartitioning = serializePartitioning(partitioning);
  const metadataLen = streamIdentifier.length + topicIdentifier.length + bPartitioning.length + 4;
  const prefixLen = 4 + metadataLen;

  const sendTimestamp = BigInt(Date.now()) * 1000n;
  let originTimestamp = sendTimestamp;
  let hasCustomTimestamp = false;
  let framesLength = 0;
  let payloads: Buffer[] | undefined;
  let encodedHeaders: (Buffer | undefined)[] | undefined;

  for (let i = 0; i < count; i += 1) {
    const msg = messages[i];
    if (msg.originTimestamp !== undefined) {
      if (!hasCustomTimestamp) {
        hasCustomTimestamp = true;
        if (i === 0 || msg.originTimestamp < originTimestamp)
          originTimestamp = msg.originTimestamp;
      } else if (msg.originTimestamp < originTimestamp) {
        originTimestamp = msg.originTimestamp;
      }
    } else if (hasCustomTimestamp && sendTimestamp < originTimestamp) {
      originTimestamp = sendTimestamp;
    }

    let payloadLen: number;
    if (typeof msg.payload === 'string') {
      const converted = Buffer.from(msg.payload);
      if (!payloads) payloads = new Array<Buffer>(count);
      payloads[i] = converted;
      payloadLen = converted.length;
    } else {
      payloadLen = msg.payload.length;
    }

    let headersLen = 0;
    if (msg.headers !== undefined && msg.headers.length > 0) {
      const serialized = serializeHeaders(msg.headers);
      if (!encodedHeaders) encodedHeaders = new Array<Buffer | undefined>(count);
      encodedHeaders[i] = serialized;
      headersLen = serialized.length;
    }

    framesLength += FRAME_HEADER_SIZE + payloadLen + headersLen;
  }

  const batchLength = BATCH_HEADER_SIZE + framesLength;
  const bodyLength = prefixLen + batchLength;
  const startOffset = reserveHeadroom ? HEADER_SIZE : 0;
  const totalSize = startOffset + bodyLength;
  const full = reserveHeadroom ? acquireSendBuffer(totalSize) : Buffer.allocUnsafe(totalSize);
  const view = new DataView(full.buffer, full.byteOffset, totalSize);

  let pos = startOffset;
  view.setUint32(pos, metadataLen, true);
  pos += 4;
  streamIdentifier.copy(full, pos);
  pos += streamIdentifier.length;
  topicIdentifier.copy(full, pos);
  pos += topicIdentifier.length;
  bPartitioning.copy(full, pos);
  pos += bPartitioning.length;
  view.setUint32(pos, count, true);
  pos += 4;

  const batchStart = pos;
  pos += BATCH_HEADER_SIZE;
  const { buf: scratchBuf, view: scratchView } = acquireBatchHashScratch(44 + count * 8);

  for (let i = 0; i < count; i += 1) {
    const msg = messages[i];
    let deltaNum = 0;
    if (hasCustomTimestamp) {
      const ts = msg.originTimestamp ?? sendTimestamp;
      const timestampDelta = ts - originTimestamp;
      if (timestampDelta > MAX_TIMESTAMP_DELTA)
        throw new Error(
          `message timestamp delta ${timestampDelta} exceeds u32 range`
        );
      deltaNum = Number(timestampDelta);
    }

    const payload = payloads?.[i] ?? (msg.payload as Buffer);
    const userHeaders = encodedHeaders?.[i];
    const payloadLen = payload.length;
    const headersLen = userHeaders ? userHeaders.length : 0;
    const frameEnd = pos + FRAME_HEADER_SIZE + payloadLen + headersLen;

    writeResolvedMessageId(full, view, pos + 8, msg.id);
    view.setUint32(pos + 24, i, true);
    view.setUint32(pos + 28, deltaNum, true);
    view.setUint32(pos + 32, headersLen, true);
    view.setUint32(pos + 36, payloadLen, true);
    view.setUint32(pos + 40, 0, true);
    view.setUint32(pos + 44, 0, true);
    if (payloadLen > 0) payload.copy(full, pos + FRAME_HEADER_SIZE);
    if (headersLen > 0) userHeaders!.copy(full, pos + FRAME_HEADER_SIZE + payloadLen);

    const checksum = xxh3.xxh64(full.subarray(pos + FRAME_CHECKSUM_SIZE, frameEnd));
    view.setBigUint64(pos, checksum, true);
    scratchView.setBigUint64(44 + i * 8, checksum, true);
    pos = frameEnd;
  }

  writeBatchHeader(full, view, batchStart, originTimestamp, BigInt(batchLength), count, scratchBuf, scratchView);
  return reserveHeadroom
    ? markHeaderHeadroom(full.subarray(HEADER_SIZE, HEADER_SIZE + bodyLength), full)
    : full;
};

/**
 * Serializes a send messages command payload.
 * Format: [metadata length][stream id][topic id][partitioning]
 * [messages count][batch].
 *
 * @param streamId - Stream identifier
 * @param topicId - Topic identifier
 * @param messages - Array of messages to send
 * @param partitioning - Optional partitioning strategy
 * @returns Serialized command payload
 * @throws Error if the message array is empty
 */
export const serializeSendMessages = (
  streamId: Id,
  topicId: Id,
  messages: CreateMessage[],
  partitioning?: Partitioning,
) => encodeSendMessagesPayload(streamId, topicId, messages, partitioning, false);

/**
 * @internal Serializes a send messages command payload with reserved VSR header
 * headroom so `VsrSession.encode` can prepend the header without copying.
 */
export const serializeSendMessagesWithHeadroom = (
  streamId: Id,
  topicId: Id,
  messages: CreateMessage[],
  partitioning?: Partitioning,
) => encodeSendMessagesPayload(streamId, topicId, messages, partitioning, true);
