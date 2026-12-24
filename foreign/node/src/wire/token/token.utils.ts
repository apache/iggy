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

import { toDate } from '../serialize.utils.js';
import { deserializeError } from '../error.utils.js';

/**
 * Response from creating an access token.
 */
export type CreateTokenResponse = {
  /** The generated access token string */
  token: string
};

/**
 * Result of deserializing a token creation response.
 */
type TokenDeserialized = {
  /** Number of bytes consumed */
  bytesRead: number,
  /** Deserialized token response */
  data: CreateTokenResponse
};

/**
 * Access token information.
 */
export type Token = {
  /** Token name */
  name: string,
  /** Token expiry timestamp (null if no expiry) */
  expiry: Date | null
}

/**
 * Result of deserializing a token.
 */
type TokenSerialized = {
  /** Number of bytes consumed */
  bytesRead: number,
  /** Deserialized token data */
  data: Token
}

/** The length prefix each token and token name carries. */
const TOKEN_LENGTH_PREFIX_SIZE = 1;
/** The expiry a token record carries after its name. */
const TOKEN_EXPIRY_SIZE = 8;

/**
 * Deserializes a token creation response from a buffer.
 *
 * @param p - Buffer containing serialized token response
 * @param pos - Starting position in the buffer
 * @returns Object with bytes read and token string
 * @throws DeserializeError if the buffer ends inside the prefix or the token
 */
export const deserializeCreateToken = (p: Buffer, pos = 0): TokenDeserialized => {
  const remaining = p.length - pos;
  if (remaining < TOKEN_LENGTH_PREFIX_SIZE)
    deserializeError('token', pos, p.length, TOKEN_LENGTH_PREFIX_SIZE);

  const len = p.readUInt8(pos);
  const bytesRead = TOKEN_LENGTH_PREFIX_SIZE + len;
  // `subarray` clamps instead of throwing, so without this the caller receives a
  // shorter token than the server issued and no error saying so.
  if (remaining < bytesRead)
    deserializeError('token', pos, p.length, bytesRead, { tokenLength: len });

  const token = p.subarray(pos + TOKEN_LENGTH_PREFIX_SIZE, pos + bytesRead).toString();
  return { bytesRead, data: { token } };
}

/**
 * Deserializes a token from a buffer.
 *
 * @param p - Buffer containing serialized token data
 * @param pos - Starting position in the buffer
 * @returns Object with bytes read and deserialized token data
 * @throws DeserializeError if the buffer ends inside the name or the expiry
 */
export const deserializeToken = (p: Buffer, pos = 0): TokenSerialized => {
  const remaining = p.length - pos;
  if (remaining < TOKEN_LENGTH_PREFIX_SIZE)
    deserializeError('token', pos, p.length, TOKEN_LENGTH_PREFIX_SIZE);

  const nameLength = p.readUInt8(pos);
  const bytesRead = TOKEN_LENGTH_PREFIX_SIZE + nameLength + TOKEN_EXPIRY_SIZE;
  // A reply cut inside the name reports the name, not the expiry the read below
  // would otherwise name on a record it never reached.
  if (remaining < bytesRead)
    deserializeError('token', pos, p.length, bytesRead, { nameLength });

  const name = p.subarray(pos + TOKEN_LENGTH_PREFIX_SIZE, pos + TOKEN_LENGTH_PREFIX_SIZE + nameLength).toString();
  const expiryRaw = p.readBigUInt64LE(pos + TOKEN_LENGTH_PREFIX_SIZE + nameLength);
  const expiry = expiryRaw === 0n ? null : toDate(expiryRaw);
  return {
    bytesRead,
    data: {
      name,
      expiry
    }
  };
}

/**
 * Deserializes multiple tokens from a buffer.
 *
 * @param p - Buffer containing serialized tokens data
 * @param pos - Starting position in the buffer
 * @returns Array of deserialized tokens
 */
export const deserializeTokens = (p: Buffer, pos = 0): Token[] => {
  const tokens = [];
  const len = p.length;
  while (pos < len) {
    const { bytesRead, data } = deserializeToken(p, pos);
    tokens.push(data);
    pos += bytesRead;
  }
  return tokens;
};
