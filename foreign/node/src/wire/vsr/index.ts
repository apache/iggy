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

import { createRequire } from 'node:module';
import { randomFillSync } from 'node:crypto';
import type { CommandResponse } from '../../client/client.type.js';
import { COMMAND_CODE } from '../command.code.js';
import { responseError } from '../error.utils.js';
import { HEADER_SIZE, REQUEST_OFFSET, encodeRequestHeader, type PartitionContext } from './header.js';
import { Operation, operationForCode } from './operation.js';
import {
  deserializeLoginRegister,
  IGGY_PROTOCOL_VERSION_MIN,
  ROUTES_BY_EPOCH,
  serializeBindSession,
  serializeLoginRegister,
  serializeLoginRegisterWithPat,
  SESSION_IDENTITY_BYTES,
  type LoginRegisterResponse
} from './register.js';
import { decodeResponse } from './reply.js';
import { ConsensusSession } from './session.js';

const packageMetadata = createRequire(import.meta.url)(
  '../../../package.json'
) as { version: string };
const SDK_VERSION = packageMetadata.version;
const MAX_U32 = 0xFFFF_FFFF;
const SESSION_IDENTITY_OFFSET = { clientLow: 0, clientHigh: 8, session: 16, metadataWatermark: 24 };
/** `IggyError::Unauthenticated`, matching the Rust SDK's unbound-session error. */
const UNAUTHENTICATED = 40;

export class VsrSession {
  private state: ConsensusSession;
  private protocol = IGGY_PROTOCOL_VERSION_MIN;

  constructor(clientId?: bigint) {
    this.state = new ConsensusSession(clientId);
  }

  reset(): void {
    this.state.reset();
    this.protocol = IGGY_PROTOCOL_VERSION_MIN;
  }

  bind(session: bigint): void {
    this.state.bind(session);
  }

  get protocolVersion(): number {
    return this.protocol;
  }

  setProtocolVersion(version: number): void {
    this.protocol = version >>> 0;
  }

  get usesStaticRoutes(): boolean {
    return (this.protocol & ROUTES_BY_EPOCH) === 0;
  }

  get hasActivity(): boolean {
    return this.state.hasActivity;
  }

  get sessionId(): bigint | null {
    return this.state.session;
  }

  get clientId(): bigint {
    return this.state.clientId;
  }

  get bindSecret(): Buffer {
    return this.state.bindSecret;
  }

  bindPayload(identity: Buffer, protocolVersion = this.protocol): Buffer {
    return serializeBindSession(identity, SDK_VERSION, this.state.bindSecret, protocolVersion);
  }

  resumePayload(metadataWatermark: bigint, protocolVersion = this.protocol): Buffer | undefined {
    if (this.state.session === null)
      return undefined;
    const identity = Buffer.alloc(SESSION_IDENTITY_BYTES);
    identity.writeBigUInt64LE(BigInt.asUintN(64, this.state.clientId), SESSION_IDENTITY_OFFSET.clientLow);
    identity.writeBigUInt64LE(this.state.clientId >> 64n, SESSION_IDENTITY_OFFSET.clientHigh);
    identity.writeBigUInt64LE(this.state.session, SESSION_IDENTITY_OFFSET.session);
    identity.writeBigUInt64LE(metadataWatermark, SESSION_IDENTITY_OFFSET.metadataWatermark);
    return this.bindPayload(identity, protocolVersion);
  }

  encode(command: number, payload: Buffer, context?: PartitionContext): Buffer {
    const operation = registerCommand(command)
      ? Operation.Register
      : operationForCode(command);
    const size = HEADER_SIZE + payload.length;
    if (size > MAX_U32)
      throw new RangeError('VSR request exceeds the u32 frame-size limit');

    let request: bigint;
    let session: bigint;

    if (operation === Operation.Register) {
      request = this.state.beginRegister();
      session = 0n;
    } else if (operation === Operation.NonReplicated) {
      request = this.state.nextRequestId(false);
      session = this.state.session ?? 0n;
    } else {
      if (this.state.session === null)
        throw responseError(command, UNAUTHENTICATED);
      // Partition ops consume an id too: dedup needs each send to carry a
      // distinct number, and the metadata watermark tolerates the gaps.
      request = this.state.nextRequestId();
      session = this.state.session;
    }

    const header = encodeRequestHeader({
      size,
      context,
      client: this.state.clientId,
      request,
      operation,
      session,
      nonReplicatedCode:
        operation === Operation.NonReplicated ? command : undefined,
    });
    if (operation === Operation.Register) {
      this.state.registerRequestIdentifier.copy(header, REQUEST_OFFSET.requestChecksum);
    } else if (operation !== Operation.NonReplicated && operation < Operation.SendMessages) {
      do {
        randomFillSync(header, REQUEST_OFFSET.requestChecksum, 16);
      } while (header.subarray(REQUEST_OFFSET.requestChecksum, REQUEST_OFFSET.requestChecksum + 16)
        .every(byte => byte === 0));
    }
    return payload.length === 0 ? header : Buffer.concat([header, payload]);
  }
}

export const decodeVsrResponse = (
  frame: Buffer,
  commandCode = 0
): CommandResponse => {
  const data = decodeResponse(frame, commandCode);
  return { status: 0, length: data.length, data };
};

export const readRegisteredResponse = (response: CommandResponse): LoginRegisterResponse =>
  deserializeLoginRegister(response.data);

export const readRegisteredSession = (response: CommandResponse): bigint =>
  deserializeLoginRegister(response.data).session;

export const prepareVsrCommand = (
  command: number,
  payload: Buffer,
  bindSecret: Buffer,
  protocolVersion = IGGY_PROTOCOL_VERSION_MIN
): { command: number, payload: Buffer } => {
  if (command === COMMAND_CODE.LoginUser) {
    const username = readWireName(payload, 0);
    const password = readWireName(payload, username.next);
    return {
      command: COMMAND_CODE.LoginRegister,
      payload: serializeLoginRegister(
        username.value, password.value, SDK_VERSION, bindSecret, protocolVersion
      ),
    };
  }
  if (command === COMMAND_CODE.LoginWithAccessToken) {
    const token = readWireName(payload, 0);
    return {
      command: COMMAND_CODE.LoginRegisterWithAccessToken,
      payload: serializeLoginRegisterWithPat(token.value, SDK_VERSION, bindSecret, protocolVersion),
    };
  }
  return { command, payload };
};

const registerCommand = (command: number): boolean =>
  command === COMMAND_CODE.LoginRegister ||
  command === COMMAND_CODE.LoginRegisterWithAccessToken;

export const readWireName = (
  payload: Buffer,
  offset: number
): { value: string, next: number } => {
  if (payload.length <= offset)
    throw new Error('wire name length is missing');
  const length = payload.readUInt8(offset);
  const next = offset + 1 + length;
  if (length === 0 || payload.length < next)
    throw new Error('wire name is incomplete');
  return { value: payload.subarray(offset + 1, next).toString('utf8'), next };
};

export { HEADER_SIZE } from './header.js';
export { VsrEvictionError } from './reply.js';
