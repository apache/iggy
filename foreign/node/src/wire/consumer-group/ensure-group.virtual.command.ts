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
import type { ClientProvider, CommandResponse } from '../../client/index.js';
import { wrapCommand } from '../command.utils.js';
import { ResponseError } from '../error.utils.js';
import { createGroup } from './create-group.command.js';
import { GET_GROUP, type GetGroup } from './get-group.command.js';
import { deserializeConsumerGroup, type ConsumerGroup } from './group.utils.js';
import { joinGroup } from './join-group.command.js';

const CONSUMER_GROUP_NAME_ALREADY_EXISTS = 5004;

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
  ): Promise<ConsumerGroup> {
    const group = await findGroup(c)({ streamId, topicId, groupId: groupName });
    if (group) return group;
    try {
      return await createGroup(c)({ streamId, topicId, name: groupName });
    } catch (error) {
      if (!(error instanceof ResponseError) || error.errorCode !== CONSUMER_GROUP_NAME_ALREADY_EXISTS) throw error;
      const created = await findGroup(c)({ streamId, topicId, groupId: groupName }).catch(() => null);
      if (!created) throw error;
      return created;
    }
  }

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

/** Looks a consumer group up for a check that needs only the group, so it decodes no member. */
const findGroup = wrapCommand<GetGroup, ConsumerGroup | null>({
  ...GET_GROUP,
  deserialize: (r: CommandResponse) => r.status === 0 && r.length === 0 ? null : deserializeConsumerGroup(r.data).data
});
