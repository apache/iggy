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

import { deserializePartitionContext, PARTITION_CONTEXT_SIZE, type PartitionContext } from "../vsr/header.js";
import { type Id } from "../identifier.utils.js";
import { writeUInt32LE } from "../number.utils.js";
import { type ValueOf, reverseRecord } from "../../type.utils.js";
import { toDate } from "../serialize.utils.js";
import { DeserializeError } from "../error.utils.js";
import { serializeGetOffset, type Consumer } from "../offset/offset.utils.js";
import { deserializeHeaders, type ParsedHeaderEntry } from "./header.utils.js";
import { Transform, type TransformCallback } from "node:stream";
import {
  BATCH_HEADER_SIZE,
  FRAME_HEADER_SIZE,
  deserializeBatchHeader,
  deserializeFrameHeader,
  type IggyMessageHeader,
} from "./iggy-header.utils.js";

/**
 * Enumeration of message polling strategies.
 */
export const PollingStrategyKind = {
  /** Poll from a specific offset */
  Offset: 1,
  /** Poll from a specific timestamp */
  Timestamp: 2,
  /** Poll from the first message */
  First: 3,
  /** Poll from the last message */
  Last: 4,
  /** Poll the next unconsumed message */
  Next: 5,
} as const;

/** Type alias for the PollingStrategyKind object */
export type PollingStrategyKind = typeof PollingStrategyKind;
/** String literal type of polling strategy names */
export type PollingStrategyKindId = keyof PollingStrategyKind;
/** Numeric values of polling strategies */
export type PollingStrategyKindValue = ValueOf<PollingStrategyKind>;

/** Polling from a specific offset */
export type OffsetPollingStrategy = {
  kind: PollingStrategyKind["Offset"];
  /** Offset to start polling from */
  value: bigint;
};

/** Polling from a specific timestamp */
export type TimestampPollingStrategy = {
  kind: PollingStrategyKind["Timestamp"];
  /** Timestamp in microseconds */
  value: bigint;
};

/** Polling from the first message */
export type FirstPollingStrategy = {
  kind: PollingStrategyKind["First"];
  value: 0n;
};

/** Polling from the last message */
export type LastPollingStrategy = {
  kind: PollingStrategyKind["Last"];
  value: 0n;
};

/** Polling the next unconsumed message */
export type NextPollingStrategy = {
  kind: PollingStrategyKind["Next"];
  value: 0n;
};

/** Union of all polling strategy types */
export type PollingStrategy =
  | OffsetPollingStrategy
  | TimestampPollingStrategy
  | FirstPollingStrategy
  | LastPollingStrategy
  | NextPollingStrategy;

/** Next polling strategy constant */
const Next: NextPollingStrategy = {
  kind: PollingStrategyKind.Next,
  value: 0n,
};

/** First polling strategy constant */
const First: FirstPollingStrategy = {
  kind: PollingStrategyKind.First,
  value: 0n,
};

/** Last polling strategy constant */
const Last: LastPollingStrategy = {
  kind: PollingStrategyKind.Last,
  value: 0n,
};

/**
 * Creates an offset polling strategy.
 *
 * @param n - Offset to start from
 * @returns Offset polling strategy
 */
const Offset = (n: bigint): OffsetPollingStrategy => ({
  kind: PollingStrategyKind.Offset,
  value: n,
});

/**
 * Creates a timestamp polling strategy.
 *
 * @param n - Timestamp in microseconds
 * @returns Timestamp polling strategy
 */
const Timestamp = (n: bigint): TimestampPollingStrategy => ({
  kind: PollingStrategyKind.Timestamp,
  value: n,
});

/**
 * Factory object for creating polling strategies.
 */
export const PollingStrategy = {
  Next,
  First,
  Last,
  Offset,
  Timestamp,
};

/**
 * Serializes a poll messages command payload.
 *
 * @param streamId - Stream identifier
 * @param topicId - Topic identifier
 * @param consumer - Consumer configuration
 * @param partitionId - Partition ID (null for all partitions)
 * @param pollingStrategy - Strategy for selecting messages
 * @param count - Maximum number of messages to poll
 * @param autocommit - Whether to auto-commit offset after polling
 * @returns Serialized command payload
 */
export const serializePollMessages = (
  streamId: Id,
  topicId: Id,
  consumer: Consumer,
  partitionId: number | null,
  pollingStrategy: PollingStrategy, // default to OffsetPollingStrategy
  count = 10,
  autocommit = false,
) => {
  const b = Buffer.allocUnsafe(14);
  b.writeUInt8(pollingStrategy.kind, 0);
  b.writeBigUInt64LE(pollingStrategy.value, 1);
  writeUInt32LE(b, count, 9, 'count');
  b.writeUInt8(!!autocommit ? 1 : 0, 13);

  return Buffer.concat([
    serializeGetOffset(streamId, topicId, consumer, partitionId),
    b,
  ]);
};

/**
 * Enumeration of message states.
 */
export const MessageState = {
  /** Message is available for consumption */
  Available: 1,
  /** Message is temporarily unavailable */
  Unavailable: 10,
  /** Message processing failed */
  Poisoned: 20,
  /** Message is scheduled for deletion */
  MarkedForDeletion: 30,
};

/** Type alias for the MessageState object */
type MessageState = typeof MessageState;
/** String literal type of message state names */
type MessageStateId = keyof MessageState;
/** Numeric values of message states */
type MessageStateValue = ValueOf<MessageState>;
/** Reverse mapping from numeric value to state name */
const ReverseMessageState = reverseRecord(MessageState);

/**
 * Maps a numeric message state to its string identifier.
 *
 * @param k - Numeric state value
 * @returns State identifier string
 * @throws Error if the state is unknown
 */
export const mapMessageState = (k: number): MessageStateId => {
  if (!ReverseMessageState[k as MessageStateValue])
    throw new Error(`unknown message state: ${k}`);
  return ReverseMessageState[k as MessageStateValue];
};

/**
 * A polled message with headers, payload, and user headers.
 */
export type Message = {
  /** Iggy message header metadata */
  headers: IggyMessageHeader;
  /** Message payload data */
  payload: Buffer;
  /** User-defined headers */
  userHeaders: ParsedHeaderEntry[];
};

/**
 * Response from a poll messages command.
 */
export type PollMessagesResponse = {
  /** Partition incarnation, owner generation and metadata op the reply carries */
  context: PartitionContext;
  /** Partition the messages came from */
  partitionId: number;
  /** Current offset in the partition */
  currentOffset: bigint;
  /** Number of messages returned */
  count: number;
  /** Array of polled messages */
  messages: Message[];
};

/**
 * A message frame decoded from a batch record, with absolute values
 * resolved against the record header.
 */
export type BatchMessage = {
  /** Frame checksum, passed through unverified */
  checksum: bigint;
  /** Unique message identifier */
  id: bigint;
  /** Absolute message offset within the partition */
  offset: bigint;
  /** Server timestamp of the record in microseconds */
  timestamp: bigint;
  /** Message origin timestamp in microseconds */
  originTimestamp: bigint;
  /** Message payload data */
  payload: Buffer;
  /** Raw user header bytes */
  userHeaders: Buffer;
  /** The frame as received: its header, payload and user headers */
  frame: Buffer;
};

/**
 * Deserializes batch records into message frames with absolute values.
 * Each record is [batch header][frames], walked by the record's batch
 * length. Records may be server-sliced, so the first frame of a record
 * can carry a non-zero offset delta.
 *
 * @param b - Buffer containing serialized batch records
 * @param pos - Starting position in the buffer
 * @returns Array of decoded message frames
 * @throws DeserializeError if a record or frame is malformed, with the
 * remaining bytes from where decoding stopped as its `record`
 */
export const deserializeBatchMessages = (
  b: Buffer,
  pos = 0,
): BatchMessage[] => {
  const messages: BatchMessage[] = [];
  const len = b.length;
  while (pos < len) {
    const malformed = (message: string) => new DeserializeError(message, { record: b.subarray(pos) });
    if (pos + BATCH_HEADER_SIZE > len)
      throw malformed("truncated batch header in poll response");
    const batch = deserializeBatchHeader(b, pos);
    const recordEnd = pos + Number(batch.batchLength);
    if (Number(batch.batchLength) < BATCH_HEADER_SIZE || recordEnd > len)
      throw malformed(`invalid batch length ${batch.batchLength} in poll response`);
    pos += BATCH_HEADER_SIZE;
    while (pos < recordEnd) {
      if (pos + FRAME_HEADER_SIZE > recordEnd)
        throw malformed("truncated message frame in poll response");
      const frame = deserializeFrameHeader(b, pos);
      if (frame.reserved !== 0n)
        throw malformed(`non-zero reserved field ${frame.reserved} in message frame`);
      const payloadEnd = pos + FRAME_HEADER_SIZE + frame.payloadLength;
      const frameEnd = payloadEnd + frame.userHeadersLength;
      if (frameEnd > recordEnd)
        throw malformed("truncated message frame in poll response");
      messages.push({
        checksum: frame.checksum,
        id: frame.id,
        offset: batch.baseOffset + BigInt(frame.offsetDelta),
        timestamp: batch.baseTimestamp,
        originTimestamp:
          batch.originTimestamp + BigInt(frame.timestampDelta),
        payload: b.subarray(pos + FRAME_HEADER_SIZE, payloadEnd),
        userHeaders: b.subarray(payloadEnd, frameEnd),
        frame: b.subarray(pos, frameEnd),
      });
      pos = frameEnd;
    }
  }
  return messages;
};

/**
 * Deserializes an array of messages from a buffer of batch records in a single
 * pass without allocating intermediate `BatchMessage`, `BatchHeader`, or
 * `FrameHeader` objects.
 *
 * @param b - Buffer containing serialized batch records
 * @param pos - Starting position in the buffer
 * @returns Array of deserialized messages
 * @throws DeserializeError if a record or frame is malformed, or the user
 * headers of a message do not decode, then with the offset and the frame of
 * that message as its `offset` and `record`
 */
export const deserializeMessages = (b: Buffer, pos = 0, expectedCount?: number): Message[] => {
  const len = b.length;
  const maxPossible = len > pos ? Math.floor((len - pos) / FRAME_HEADER_SIZE) : 0;
  const preallocated = expectedCount !== undefined && expectedCount > 0
    ? Math.min(expectedCount, maxPossible) : 0;
  const messages: Message[] = preallocated > 0 ? new Array<Message>(preallocated) : [];
  let outIndex = 0;
  const dv = new DataView(b.buffer, b.byteOffset, len);
  while (pos < len) {
    if (pos + BATCH_HEADER_SIZE > len)
      throw new DeserializeError("truncated batch header in poll response", { record: b.subarray(pos) });
    const baseOffset = dv.getBigUint64(pos + 8, true);
    const baseTimestamp = dv.getBigUint64(pos + 16, true);
    const originTimestamp = dv.getBigUint64(pos + 24, true);
    const batchLengthBig = dv.getBigUint64(pos + 32, true);
    const batchLength = Number(batchLengthBig);
    const recordEnd = pos + batchLength;
    if (batchLength < BATCH_HEADER_SIZE || recordEnd > len)
      throw new DeserializeError(`invalid batch length ${batchLengthBig} in poll response`, {
        record: b.subarray(pos),
      });
    const baseTimestampMs = Number(baseTimestamp / 1000n);
    const originBaseMs = Number(originTimestamp / 1000n);
    const originRemUs = Number(originTimestamp % 1000n);
    const fastOrigin = originBaseMs <= 9_007_199_250_000_000;
    pos += BATCH_HEADER_SIZE;
    while (pos < recordEnd) {
      if (pos + FRAME_HEADER_SIZE > recordEnd)
        throw new DeserializeError("truncated message frame in poll response", { record: b.subarray(pos) });
      const checksum = dv.getBigUint64(pos, true);
      const idLo = dv.getBigUint64(pos + 8, true);
      const idHi = dv.getBigUint64(pos + 16, true);
      const id = idHi === 0n ? idLo : (idLo | (idHi << 64n));
      const offsetDelta = dv.getUint32(pos + 24, true);
      const timestampDelta = dv.getUint32(pos + 28, true);
      const userHeadersLength = dv.getUint32(pos + 32, true);
      const payloadLength = dv.getUint32(pos + 36, true);
      if ((dv.getUint32(pos + 40, true) | dv.getUint32(pos + 44, true)) !== 0) {
        const reserved = dv.getBigUint64(pos + 40, true);
        throw new DeserializeError(`non-zero reserved field ${reserved} in message frame`, {
          record: b.subarray(pos),
        });
      }
      const payloadStart = pos + FRAME_HEADER_SIZE;
      const payloadEnd = payloadStart + payloadLength;
      const frameEnd = payloadEnd + userHeadersLength;
      if (frameEnd > recordEnd)
        throw new DeserializeError("truncated message frame in poll response", { record: b.subarray(pos) });
      const offset = baseOffset + BigInt(offsetDelta);
      let userHeaders: ParsedHeaderEntry[];
      if (userHeadersLength === 0) {
        userHeaders = [];
      } else {
        try {
          userHeaders = deserializeHeaders(b.subarray(payloadEnd, frameEnd));
        } catch (cause) {
          throw new DeserializeError(
            `user headers of the message at offset ${offset} do not decode`,
            { cause, offset, record: b.subarray(pos, frameEnd) },
          );
        }
      }
      const message: Message = {
        headers: {
          checksum,
          id,
          offset,
          timestamp: new Date(baseTimestampMs),
          originTimestamp: fastOrigin
            ? new Date(timestampDelta === 0 ? originBaseMs : originBaseMs + Math.floor((originRemUs + timestampDelta) / 1000))
            : toDate(originTimestamp + BigInt(timestampDelta)),
          userHeadersLength,
          payloadLength,
          reserved: 0n,
        },
        payload: b.subarray(payloadStart, payloadEnd),
        userHeaders,
      };
      if (outIndex < preallocated) messages[outIndex] = message;
      else messages.push(message);
      outIndex += 1;
      pos = frameEnd;
    }
  }
  if (outIndex < preallocated) messages.length = outIndex;
  return messages;
};

/** The partition, current offset, count and context before the records of a poll response. */
const POLL_RESPONSE_HEADER_SIZE = 4 + 8 + 4 + PARTITION_CONTEXT_SIZE;

/**
 * Deserializes a poll messages response from a buffer.
 *
 * @param r - Response buffer
 * @param pos - Starting position
 * @returns Parsed PollMessagesResponse
 */
export const deserializePollMessages = (r: Buffer, pos = 0) => {
  if (r.length < pos + POLL_RESPONSE_HEADER_SIZE)
    throw new DeserializeError("truncated poll response header", { record: r.subarray(pos) });
  const partitionId = r.readUInt32LE(pos);
  const currentOffset = r.readBigUInt64LE(pos + 4);
  const count = r.readUInt32LE(pos + 12);
  const context = deserializePartitionContext(r, pos + 16);
  const records = r.subarray(pos + POLL_RESPONSE_HEADER_SIZE);
  let messages: Message[];
  try {
    messages = deserializeMessages(records, 0, count);
    if (messages.length !== count)
      throw new DeserializeError("poll response count does not match its messages", { record: records });
  } catch (error) {
    if (error instanceof DeserializeError) {
      error.context = context;
      error.count = count;
    }
    throw error;
  }

  return {
    partitionId,
    context,
    currentOffset,
    count,
    messages,
  };
};

/**
 * Creates a Transform stream for deserializing poll messages responses.
 *
 * @returns Transform stream that outputs PollMessagesResponse objects
 */
export const deserializePollMessagesTransform = () =>
  new Transform({
    objectMode: true,
    transform(chunk: Buffer, encoding: BufferEncoding, cb: TransformCallback) {
      try {
        return cb(null, deserializePollMessages(chunk));
      } catch (err: unknown) {
        cb(
          new Error("deserializePollMessage::transform error", { cause: err }),
          null,
        );
      }
    },
  });
