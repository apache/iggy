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

import { DeserializeError } from '../error.utils.js';
import { serializeIdentifier, type Id } from '../identifier.utils.js';
import { writeUInt32LE } from '../number.utils.js';
import type { PartitionContext } from '../vsr/header.js';

export const PARTITION_ROUTE_SIZE = 25;
export const PARTITION_EPOCH_ROUTE_SIZE = 33;
const ROUTE_OFFSET = { incarnation: 0, metadataOp: 8, view: 16, partitionsCount: 20, primaryReplica: 24 };
const EPOCH_ROUTE_OFFSET = {
  incarnation: 0,
  configurationEpoch: 8,
  metadataOp: 16,
  view: 24,
  partitionsCount: 28,
  primaryReplica: 32
};

export type PartitionRoute = {
  context: PartitionContext,
  configurationEpoch: bigint,
  view: number,
  partitionsCount: number,
  primaryReplica: number
};

export const compareEpochView = (
  leftEpoch: bigint,
  leftView: number,
  rightEpoch: bigint,
  rightView: number
): number => {
  if (leftEpoch !== rightEpoch)
    return leftEpoch < rightEpoch ? -1 : 1;
  if (leftView !== rightView)
    return leftView < rightView ? -1 : 1;
  return 0;
};

export const deserializePartitionRoute = (data: Buffer): PartitionRoute => {
  if (data.length !== PARTITION_ROUTE_SIZE)
    throw new DeserializeError(`partition route must contain exactly ${PARTITION_ROUTE_SIZE} bytes`);
  return {
    context: {
      incarnation: data.readBigUInt64LE(ROUTE_OFFSET.incarnation),
      ownerGeneration: 0n,
      metadataOp: data.readBigUInt64LE(ROUTE_OFFSET.metadataOp)
    },
    configurationEpoch: 0n,
    view: data.readUInt32LE(ROUTE_OFFSET.view),
    partitionsCount: data.readUInt32LE(ROUTE_OFFSET.partitionsCount),
    primaryReplica: data.readUInt8(ROUTE_OFFSET.primaryReplica)
  };
};

export const deserializePartitionEpochRoute = (data: Buffer): PartitionRoute => {
  if (data.length !== PARTITION_EPOCH_ROUTE_SIZE)
    throw new DeserializeError(
      `partition epoch route must contain exactly ${PARTITION_EPOCH_ROUTE_SIZE} bytes`
    );
  return {
    context: {
      incarnation: data.readBigUInt64LE(EPOCH_ROUTE_OFFSET.incarnation),
      ownerGeneration: 0n,
      metadataOp: data.readBigUInt64LE(EPOCH_ROUTE_OFFSET.metadataOp)
    },
    configurationEpoch: data.readBigUInt64LE(EPOCH_ROUTE_OFFSET.configurationEpoch),
    view: data.readUInt32LE(EPOCH_ROUTE_OFFSET.view),
    partitionsCount: data.readUInt32LE(EPOCH_ROUTE_OFFSET.partitionsCount),
    primaryReplica: data.readUInt8(EPOCH_ROUTE_OFFSET.primaryReplica)
  };
};

export const serializePartitionRoute = (streamId: Id, topicId: Id, partitionId: number): Buffer => {
  const partition = Buffer.alloc(4);
  writeUInt32LE(partition, partitionId, 0, 'partitionId');
  return Buffer.concat([serializeIdentifier(streamId), serializeIdentifier(topicId), partition]);
};
