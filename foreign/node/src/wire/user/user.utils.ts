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
import { deserializePermissions, type UserPermissions } from './permissions.utils.js';
import { deserializePrefixedOptions, type ParsedOptions } from '../options.utils.js';
import { deserializeError } from '../error.utils.js';

/**
 * Basic user information without permissions.
 */
export type BaseUser = {
  /** User ID */
  id: number,
  /** User creation timestamp */
  createdAt: Date,
  /** User status (Active/Inactive) */
  status: string,
  /** Username */
  userName: string,
  /** Options the client explicitly sent at create */
  options: ParsedOptions,
  /** Options the server filled */
  derivedOptions: ParsedOptions
};

/**
 * Result of deserializing a base user.
 */
type BaseUserDeserialized = {
  /** Number of bytes consumed */
  bytesRead: number,
  /** Deserialized user data */
  data: BaseUser
};

/** User with permissions information */
export type User = BaseUser & { permissions: UserPermissions | null };

/**
 * User status enumeration.
 */
export enum UserStatus {
  /** Active user */
  Active = 1,
  /** Inactive user */
  Inactive = 2,
};

/**
 * Converts a numeric status code to a status string.
 *
 * @param t - Numeric status code
 * @returns Status string ('Active', 'Inactive', or unknown)
 */
const statusString = (t: number): string => {
  switch (t.toString()) {
    case '1': return 'Active';
    case '2': return 'Inactive';
    default: return `unknown_status_${t}`;
    // default: throw new Error(`unknown_status_${t}`);
  }
}

/** id (u32), created_at (u64), status (u8), name length (u8). */
const USER_FIXED_SIZE = 14;
/** The flag saying whether a user record carries permissions. */
const PERMISSIONS_FLAG_SIZE = 1;
/** The `u32_le` length prefix the permissions block carries. */
const PERMISSIONS_LENGTH_PREFIX_SIZE = 4;

/**
 * Deserializes a base user from a buffer.
 *
 * @param p - Buffer containing serialized user data
 * @param pos - Starting position in the buffer
 * @returns Object with bytes read and deserialized user data
 * @throws Error if the buffer is empty (user does not exist)
 * @throws DeserializeError if the reply ends inside the fixed part or the name
 */
export const deserializeBaseUser = (p: Buffer, pos = 0): BaseUserDeserialized => {
  if (p.length === 0)
    throw new Error('User does not exist');

  const remaining = p.length - pos;
  if (remaining < USER_FIXED_SIZE)
    deserializeError('user', pos, p.length, USER_FIXED_SIZE);

  const id = p.readUInt32LE(pos);
  const createdAt = toDate(p.readBigUInt64LE(pos + 4))
  const status = statusString(p.readUInt8(pos + 12));
  const userNameLength = p.readUInt8(pos + 13);
  // Without this a reply cut inside the name reports the options block, naming a
  // field the reply never reached.
  const named = USER_FIXED_SIZE + userNameLength;
  if (remaining < named)
    deserializeError('user', pos, p.length, named, { userNameLength });

  const userName = p.subarray(pos + USER_FIXED_SIZE, pos + named).toString();
  const explicit = deserializePrefixedOptions(p, pos + named);
  const derived = deserializePrefixedOptions(p, pos + named + explicit.bytesRead);

  return {
    bytesRead: named + explicit.bytesRead + derived.bytesRead,
    data: {
      id,
      createdAt,
      status,
      userName,
      options: explicit.options,
      derivedOptions: derived.options,
    }
  }
};

/**
 * Deserializes a user with permissions from a buffer.
 *
 * @param p - Buffer containing serialized user data
 * @param pos - Starting position in the buffer
 * @returns Deserialized user with permissions
 * @throws DeserializeError if the reply ends inside the permissions flag or block
 */
export const deserializeUser = (p: Buffer, pos = 0): User => {
  const { bytesRead, data } = deserializeBaseUser(p, pos);
  pos += bytesRead;
  if (p.length - pos < PERMISSIONS_FLAG_SIZE)
    deserializeError('user permissions flag', pos, p.length, PERMISSIONS_FLAG_SIZE);

  const hasPerm = 1 === p.readUInt8(pos);

  let permissions = null;
  if (hasPerm) {
    pos += PERMISSIONS_FLAG_SIZE;
    if (p.length - pos < PERMISSIONS_LENGTH_PREFIX_SIZE)
      deserializeError('user permissions', pos, p.length, PERMISSIONS_LENGTH_PREFIX_SIZE);

    const permLength = p.readUInt32LE(pos);
    const block = PERMISSIONS_LENGTH_PREFIX_SIZE + permLength;
    // `subarray` clamps a short block, and `deserializePermissions` reads whatever
    // it is handed, so a truncated reply would decode as a smaller permission set.
    if (p.length - pos < block)
      deserializeError('user permissions', pos, p.length, block, { permLength });

    const permBuffer = p.subarray(pos + PERMISSIONS_LENGTH_PREFIX_SIZE, pos + block);
    permissions = deserializePermissions(permBuffer, 0);
  }

  return { ...data, permissions };
};
