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

import type { Id } from '../identifier.utils.js';
import type { ClientProvider } from '../../client/index.js';
import { COMMAND_CODE } from '../command.code.js';
import { responseError } from '../error.utils.js';
import { createGroup } from './create-group.command.js';
import { getGroup } from './get-group.command.js';
import { joinGroup } from './join-group.command.js';

/** A group that the caller names does not exist, as the Rust SDK reports it. */
const CONSUMER_GROUP_NAME_NOT_FOUND = 5003;

/**
 * Creates a virtual command that ensures a consumer group exists.
 * If the group does not exist, it will be created.
 *
 * @param c - Client provider function
 * @returns Function that ensures a consumer group exists by name
 */
export const ensureConsumerGroup = (c: ClientProvider) =>
  async function ensureConsumerGroup(
    streamId: Id,
    topicId: Id,
    groupName: string
  ) {
    const group = await getGroup(c)({ streamId, topicId, groupId: groupName });
    if (!group)
      return await createGroup(c)({ streamId, topicId, name: groupName });
    return group;
  }

/**
 * Creates a virtual command that checks that a consumer group exists, and
 * creates nothing. A missing group fails with 5003
 * (ConsumerGroupNameNotFound), as in the Rust SDK.
 *
 * @param c - Client provider function
 * @returns Function that returns the consumer group of the name
 */
export const requireConsumerGroup = (c: ClientProvider) =>
  async function requireConsumerGroup(
    streamId: Id,
    topicId: Id,
    groupName: string
  ) {
    const group = await getGroup(c)({ streamId, topicId, groupId: groupName });
    if (!group)
      throw responseError(COMMAND_CODE.GetGroup, CONSUMER_GROUP_NAME_NOT_FOUND,
        `consumer group ${groupName} does not exist`);
    return group;
  };

/**
 * Creates a virtual command that ensures a consumer group exists and joins it.
 * If the group does not exist, it will be created, then the client joins the group.
 *
 * @param c - Client provider function
 * @returns Function that ensures a consumer group exists and joins it
 */
export const ensureConsumerGroupAndJoin = (c: ClientProvider) =>
  async function ensureConsumerGroupAndJoin(
    streamId: Id,
    topicId: Id,
    groupName: string
  ) {
    const group = await ensureConsumerGroup(c)(streamId, topicId, groupName);
    await joinGroup(c)({ streamId, topicId, groupId: group.id });
    return group;
  };

