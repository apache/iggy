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
  userId: number,
  transport: string,
  address: string,
  consumerGroupCount: number
};

type ClientDeserialized = {
  bytesRead: number,
  data: Client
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
  return {
    bytesRead,
    data: {
      clientId: r.readUInt32LE(pos),
      userId: r.readUInt32LE(pos + 4),
      transport: transportString(r.readUInt8(pos + 8)), // { 1: tcp, 2: quic, 4: ws, 5: ipc }
      address: r.subarray(pos + CLIENT_HEADER_SIZE, addressEnd).toString(),
      consumerGroupCount: r.readUInt32LE(addressEnd)
    }
  }
};
