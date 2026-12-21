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

import { wrapCommand } from '../command.utils.js';
import { COMMAND_CODE } from '../command.code.js';
import { deserializeVoidResponse } from '../../client/client.utils.js';
import { uint32ToBuf, boolToBuf } from '../number.utils.js';
import { serializeIdentifier, type Id } from '../identifier.utils.js';
import { serializePermissions, type UserPermissions } from './permissions.utils.js';


/**
 * Parameters for the update permissions command.
 */
export type UpdatePermissions = {
  /** User identifier (ID or username) */
  userId: Id,
  /** New permissions to set. Without them the user has no permissions. */
  permissions?: UserPermissions
};

/**
 * Update permissions command definition.
 * Updates a user's permissions.
 */
export const UPDATE_PERMISSIONS = {
  code: COMMAND_CODE.UpdatePermissions,

  serialize: ({ userId, permissions }: UpdatePermissions) => {
    const bUserId = serializeIdentifier(userId);
    if (permissions === undefined)
      return Buffer.concat([bUserId, boolToBuf(false)]);
    // Only an absent field removes every permission, so a wrong value fails here.
    if (typeof permissions !== 'object' || permissions === null)
      throw new TypeError(`permissions must be an object, got ${String(permissions)}`);

    const bPermissions = serializePermissions(permissions);

    return Buffer.concat([
      bUserId,
      boolToBuf(true),
      uint32ToBuf(bPermissions.length),
      bPermissions
    ]);
  },

  deserialize: deserializeVoidResponse
};


/**
 * Executable update permissions command function.
 */
export const updatePermissions = wrapCommand<UpdatePermissions, boolean>(UPDATE_PERMISSIONS);
