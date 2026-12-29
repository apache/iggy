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

import { translateCommandCode } from './command.code.js';
import { translateErrorCode } from './error.code.js';
import type { PartitionContext } from './vsr/header.js';

export class ResponseError extends Error {
  readonly commandCode: number;
  readonly errorCode: number;
  fromServer = false;
  committed = false;

  constructor(commandCode: number, errorCode: number, detail?: string) {
    super(
      `command: { code: ${commandCode}, name: ${translateCommandCode(commandCode)} } ` +
      `error: {code: ${errorCode}, message: ${translateErrorCode(errorCode)} }` +
      (detail ? ` ${detail}` : '')
    );
    this.name = 'ResponseError';
    this.commandCode = commandCode;
    this.errorCode = errorCode;
    Object.setPrototypeOf(this, ResponseError.prototype);
  }
}

export const responseError = (cmdCode: number, errCode: number, detail?: string) =>
  new ResponseError(cmdCode, errCode, detail);

export type DeserializeErrorOptions = {
  cause?: unknown,
  /** The offset of a record that does not decode, when its frame decoded and a later step failed. */
  offset?: bigint,
  /**
   * The received bytes that do not decode: the frame of the record whose
   * offset is known, otherwise the remaining bytes from where decoding stopped.
   */
  record?: Buffer
};

export class DeserializeError extends Error {
  readonly offset?: bigint;
  readonly record?: Buffer;
  /**
   * For the records of a poll reply that do not decode: the context of that
   * reply, the partition history and owner that served them.
   */
  context?: PartitionContext;
  /** @internal Message count declared in the poll response header before record decode failed. */
  count?: number;

  constructor(message: string, options?: DeserializeErrorOptions) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = "DeserializeError";
    this.offset = options?.offset;
    this.record = options?.record;
    Object.setPrototypeOf(this, DeserializeError.prototype);
  }
}

export const deserializeError = (
  name: string,
  position: number,
  buffer_size: number,
  lookup?: number,
  read?: Record<string, unknown>
) => {
  throw new DeserializeError(
    `cannot deserialize ${name}: buffer too small`,
    { cause: { position, buffer_size, lookup, read } }
  );
}
