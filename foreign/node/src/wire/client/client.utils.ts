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

import { deserializeError } from '../error.utils.js';

export type Client = {
  clientId: number,
  /** The signed-in user, null for a client that has not signed in */
  userId: number | null,
  transport: string,
  address: string,
  consumerGroupCount: number
};

/** A consumer group that a client is a member of. */
export type ConsumerGroupInfo = {
  streamId: number,
  topicId: number,
  groupId: number
};

/** A client with the consumer groups that it is a member of, as `getMe` and `getClient` return it. */
export type ClientDetails = Client & {
  /** In group id order */
  consumerGroups: ConsumerGroupInfo[]
};

type ClientDeserialized = {
  bytesRead: number,
  data: Client
}

type ClientDetailsDeserialized = {
  bytesRead: number,
  data: ClientDetails
}

const transportString = (t: number): string => {
  switch (t.toString()) {
    case '1': return 'tcp';
    case '2': return 'quic';
    case '4': return 'ws';
    case '5': return 'ipc';
    default: return `unknown_transport_${t}`;
    // default: throw new Error(`unknown_transport_${t}`);
  }
}

// client_id (u32), user_id (u32), transport (u8), address length (u32)
const CLIENT_HEADER_SIZE = 13;
const CONSUMER_GROUP_COUNT_SIZE = 4;
const CLIENT_MIN_SIZE = CLIENT_HEADER_SIZE + CONSUMER_GROUP_COUNT_SIZE;
// stream_id (u32), topic_id (u32), group_id (u32)
const CONSUMER_GROUP_INFO_SIZE = 12;
/** The user id on the wire of a client that has not signed in. */
const NO_USER_ID = 0xffff_ffff;

export const deserializeClient = (r: Buffer, pos = 0): ClientDeserialized => {
  if (r.length === 0)
    throw new Error('Client does not exist');

  const remaining = r.length - pos;
  if (remaining < CLIENT_MIN_SIZE)
    deserializeError('client', pos, r.length, CLIENT_MIN_SIZE);

  const addressLength = r.readUInt32LE(pos + 9);
  const bytesRead = CLIENT_MIN_SIZE + addressLength;
  if (remaining < bytesRead)
    deserializeError('client', pos, r.length, bytesRead, { addressLength });

  const addressEnd = pos + bytesRead - CONSUMER_GROUP_COUNT_SIZE;
  const userId = r.readUInt32LE(pos + 4);
  return {
    bytesRead,
    data: {
      clientId: r.readUInt32LE(pos),
      userId: userId === NO_USER_ID ? null : userId,
      transport: transportString(r.readUInt8(pos + 8)), // { 1: tcp, 2: quic, 4: ws, 5: ipc }
      address: r.subarray(pos + CLIENT_HEADER_SIZE, addressEnd).toString(),
      consumerGroupCount: r.readUInt32LE(addressEnd)
    }
  }
};

/** Reads a client and the consumer groups that follow it, as many as its consumer group count. */
export const deserializeClientDetails = (r: Buffer, pos = 0): ClientDetailsDeserialized => {
  const client = deserializeClient(r, pos);
  const groupsCount = client.data.consumerGroupCount;
  const bytesRead = client.bytesRead + groupsCount * CONSUMER_GROUP_INFO_SIZE;
  if (r.length - pos < bytesRead)
    deserializeError('client', pos, r.length, bytesRead, { consumerGroupCount: groupsCount });

  const groupsStart = pos + client.bytesRead;
  const consumerGroups = Array.from({ length: groupsCount }, (_, index) => {
    const groupStart = groupsStart + index * CONSUMER_GROUP_INFO_SIZE;
    return {
      streamId: r.readUInt32LE(groupStart),
      topicId: r.readUInt32LE(groupStart + 4),
      groupId: r.readUInt32LE(groupStart + 8)
    };
  });
  // Group id order, as the Rust SDK sorts them in `ClientInfoDetails::from` (core/common/src/wire_conversions.rs).
  consumerGroups.sort((left, right) => left.groupId - right.groupId);
  return { bytesRead, data: { ...client.data, consumerGroups } };
};
