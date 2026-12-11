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

import { serializeIdentifier, type Id } from '../identifier.utils.js';
import { deserializeError } from '../error.utils.js';

/** Stream, topic, and consumer-group identifiers. */
export type TargetGroup = {
  streamId: Id,
  topicId: Id,
  groupId: Id,
};

/**
 * Consumer group information.
 */
export type ConsumerGroup = {
  /** Consumer group ID */
  id: number,
  /** Consumer group name */
  name: string,
  /** Number of members in the group */
  membersCount: number,
  /** Number of partitions assigned to the group */
  partitionsCount: number,
};

/**
 * A member of a consumer group.
 */
export type ConsumerGroupMember = {
  /** Member ID */
  id: number,
  /** Number of partitions assigned to the member */
  partitionsCount: number,
  /** IDs of the partitions assigned to the member */
  partitions: number[],
};

/**
 * A consumer group with its members, as the creation and a read of one group
 * return it.
 */
export type ConsumerGroupDetails = ConsumerGroup & {
  /** The members of the group, by id */
  members: ConsumerGroupMember[]
};

/**
 * Result of deserializing a consumer group.
 */
type ConsumerGroupDeserialized = {
  /** Number of bytes consumed */
  bytesRead: number,
  /** Deserialized consumer group data */
  data: ConsumerGroup
};

/**
 * Serializes stream, topic, and group identifiers for targeting a consumer group.
 *
 * @param streamId - Stream identifier (ID or name)
 * @param topicId - Topic identifier (ID or name)
 * @param groupId - Consumer group identifier (ID or name)
 * @returns Buffer containing serialized identifiers
 */
export const serializeTargetGroup = (streamId: Id, topicId: Id, groupId: Id) => {
  return Buffer.concat([
    serializeIdentifier(streamId),
    serializeIdentifier(topicId),
    serializeIdentifier(groupId)
  ]);
};


/** Fixed header size: id (u32) + partitionsCount (u32) + membersCount (u32) + nameLength (u8). */
const CONSUMER_GROUP_MIN_SIZE = 13;
/** Fixed size of a member: id (u32) + partitionsCount (u32). */
const CONSUMER_GROUP_MEMBER_MIN_SIZE = 8;

/**
 * Deserializes a consumer group from a buffer.
 *
 * @param r - Buffer containing serialized consumer group data
 * @param pos - Starting position in the buffer
 * @returns Object with bytes read and deserialized consumer group data
 * @throws DeserializeError if the buffer ends inside the group
 */
export const deserializeConsumerGroup = (r: Buffer, pos = 0): ConsumerGroupDeserialized => {
  if (r.length - pos < CONSUMER_GROUP_MIN_SIZE)
    deserializeError('consumer group', pos, r.length, CONSUMER_GROUP_MIN_SIZE);

  const id = r.readUInt32LE(pos);
  const partitionsCount = r.readUInt32LE(pos + 4);
  const membersCount = r.readUInt32LE(pos + 8);
  const nameLength = r.readUInt8(pos + 12);
  const bytesRead = CONSUMER_GROUP_MIN_SIZE + nameLength;
  if (r.length - pos < bytesRead)
    deserializeError('consumer group', pos, r.length, bytesRead, { nameLength });

  const name = r.subarray(pos + CONSUMER_GROUP_MIN_SIZE, pos + bytesRead).toString();

  return {
    bytesRead,
    data: {
      id,
      name,
      partitionsCount,
      membersCount,
    }
  }
};

/**
 * Deserializes a consumer group and the members that follow it, as many as its
 * member count.
 *
 * @param r - Buffer containing a serialized consumer group and its members
 * @param pos - Starting position in the buffer
 * @returns Object with bytes read and the consumer group with its members
 * @throws DeserializeError if the buffer ends inside the group or a member
 */
export const deserializeConsumerGroupDetails = (
  r: Buffer, pos = 0
): { bytesRead: number, data: ConsumerGroupDetails } => {
  const group = deserializeConsumerGroup(r, pos);
  let bytesRead = group.bytesRead;
  const members: ConsumerGroupMember[] = [];
  for (let index = 0; index < group.data.membersCount; index += 1) {
    const member = deserializeMember(r, pos + bytesRead);
    bytesRead += member.bytesRead;
    members.push(member.data);
  }
  members.sort((left, right) => left.id - right.id);
  return { bytesRead, data: { ...group.data, members } };
};

const deserializeMember = (r: Buffer, pos: number): { bytesRead: number, data: ConsumerGroupMember } => {
  if (r.length - pos < CONSUMER_GROUP_MEMBER_MIN_SIZE)
    deserializeError('consumer group member', pos, r.length, CONSUMER_GROUP_MEMBER_MIN_SIZE);

  const id = r.readUInt32LE(pos);
  const partitionsCount = r.readUInt32LE(pos + 4);
  const bytesRead = CONSUMER_GROUP_MEMBER_MIN_SIZE + 4 * partitionsCount;
  if (r.length - pos < bytesRead)
    deserializeError('consumer group member', pos, r.length, bytesRead, { partitionsCount });

  const partitions = Array.from(
    { length: partitionsCount },
    (_, index) => r.readUInt32LE(pos + CONSUMER_GROUP_MEMBER_MIN_SIZE + 4 * index)
  );
  return { bytesRead, data: { id, partitionsCount, partitions } };
};
