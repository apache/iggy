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

import { isUtf8 } from 'node:buffer';
import { DeserializeError } from '../error.utils.js';
import { deserializePage } from '../page.utils.js';
import { IGGY_PROTOCOL_VERSION, PLACEMENT_STATUS_PROTOCOL, RELEASE_ACTIVATION_PROTOCOL, ROUTES_BY_EPOCH } from '../vsr/register.js';

const OPERATION_KIND = {
  1: 'admission', 8: 'partition_move', 9: 'evacuation', 10: 'redistribution', 11: 'replacement',
  12: 'maintenance', 16: 'metadata_membership', 18: 'release_activation'
} as const;
const OPERATION_STATE = {
  1: 'pending', 2: 'bound', 3: 'cancelled', 4: 'expired', 8: 'in_progress', 9: 'completed', 10: 'abandoned'
} as const;
const BLOCKER = {
  0: 'none', 1: 'awaiting_joiner', 2: 'expired', 8: 'no_eligible_destination', 9: 'failure_budget',
  10: 'group_busy', 11: 'awaiting_metadata_membership', 12: 'awaiting_moves', 13: 'storage_unknown',
  14: 'history_full', 15: 'primary_duties', 16: 'unavailable_voter', 17: 'rack_loss',
  18: 'unique_repair_source', 19: 'store_duty', 20: 'configuration_epoch_exhausted'
} as const;
const MOVE_PHASE = {
  1: 'planned', 2: 'staging', 3: 'cut_committed', 4: 'confirmed', 5: 'completed', 6: 'abandoned'
} as const;
const PLACEMENT_PHASE = {
  1: 'awaiting_metadata_membership', 2: 'moving', 3: 'completed', 4: 'cancelled', 5: 'maintaining'
} as const;
const CHOICES = ['cancel', 'wait', 'add_node', 'restore_node'] as const;
const NO_ANSWER_AGE = 0xffff_ffff_ffff_ffffn;
const NO_NODE = 255;

class ClusterReader {
  constructor(private readonly data: Buffer, private position = 0) {}

  mutation() {
    const mutation = {
      operationId: this.u64(), revision: this.u64(), nodeId: this.node(), existing: this.flag()
    };
    if (this.position !== this.data.length) throw new DeserializeError('unexpected bytes after cluster mutation');
    return mutation;
  }

  members() {
    return {
      clusterId: this.u128(), revision: this.u64(), observation: this.observation(),
      activeOperation: this.u64() || null, members: this.page(reader => reader.member())
    };
  }

  operation(version: number) {
    const protocol = version & ~ROUTES_BY_EPOCH;
    const extended = protocol >= PLACEMENT_STATUS_PROTOCOL;
    const operationId = this.u64();
    const requestId = this.u128();
    if (requestId === 0n) throw new DeserializeError('cluster operation has no request id');
    const kind = this.tag(OPERATION_KIND);
    const state = this.tag(OPERATION_STATE);
    const revision = this.u64();
    const nodeId = this.node();
    const createdAt = this.u64();
    const expiresAt = this.u64();
    const updatedOp = this.u64();
    const boundIncarnation = this.u128();
    const blocker = this.tag(BLOCKER);
    if (!extended && (kind !== 'admission' || !['pending', 'bound', 'cancelled', 'expired'].includes(state) ||
        !['none', 'awaiting_joiner', 'expired'].includes(blocker)))
      throw new DeserializeError('cluster status is unavailable on the negotiated protocol');
    const activating = kind === 'release_activation';
    if (activating && protocol < RELEASE_ACTIVATION_PROTOCOL)
      throw new DeserializeError('release activation requires protocol 0.12.5');
    return {
      operationId, requestId, kind, state, revision, nodeId, createdAt, expiresAt, updatedOp, boundIncarnation,
      blocker, observation: this.observation(),
      placement: extended && this.flag() ? this.placement() : null,
      metadata: extended && this.flag() ? this.metadata() : null,
      activation: activating ? this.activation() : null,
      groups: this.page(reader => reader.group(extended, activating))
    };
  }

  private member() {
    const nodeId = this.node();
    const endpoint = {
      name: this.name(), ip: this.name(), tcp: this.u16(), quic: this.u16(),
      http: this.u16(), websocket: this.u16(), replica: this.u16()
    };
    const rack = this.name(true) || null;
    const intent = this.tag({ 1: 'voter', 2: 'learner' });
    const committedRole = this.tag({ 0: 'none', 1: 'voter', 2: 'learner' });
    const storageIncarnation = this.u128();
    const reachability = this.tag({ 0: 'unknown', 1: 'reachable', 2: 'unreachable' });
    const ready = this.flag();
    const age = this.u64();
    return {
      nodeId, endpoint, rack, intent, committedRole, storageIncarnation,
      observation: { reachability, ready, answerAge: age === NO_ANSWER_AGE ? null : age }
    };
  }

  private observation() {
    return {
      metadataView: this.u32(), configurationEpoch: this.u64(), observer: this.node(),
      observerRole: this.tag({ 0: 'unknown', 1: 'primary', 2: 'backup', 3: 'learner' }), servedAt: this.u64()
    };
  }

  private placement() {
    const progress = {
      phase: this.tag(PLACEMENT_PHASE), operationRevision: this.u64(), subjectNodes: this.nodes(),
      awaitingVoters: this.nodes(), groupsRemaining: this.u64(), movesInFlight: this.u32(),
      movesStarted: this.u64(), movesCompleted: this.u64(), movesAbandoned: this.u64(), lastProgressOp: this.u64()
    };
    const hasGroup = this.flag();
    const group = this.u64();
    const blockedNode = this.optionalNode();
    const flags = this.u8();
    if (flags >> CHOICES.length) throw new DeserializeError('unknown cluster operation choices');
    return {
      ...progress, blockedGroup: hasGroup ? group : null, blockedNode,
      choices: CHOICES.filter((_, bit) => (flags & (1 << bit)) !== 0),
      cancellable: this.flag(), stop: this.stop()
    };
  }

  private stop() {
    const kind = this.tag({ 0: 'none', 1: 'removed', 2: 'assessed' });
    const nodeId = this.optionalNode();
    const safe = this.flag();
    const incarnation = this.u128();
    const primaries = this.u32();
    const decidedOp = this.u64();
    if (kind === 'none') return null;
    if (nodeId === null) throw new DeserializeError('cluster stop decision has no node');
    if (kind === 'removed') return { kind, nodeId, incarnation, decidedOp };
    return { kind, nodeId, safe, primaries, revision: decidedOp };
  }

  private metadata() {
    return {
      phase: this.tag(MOVE_PHASE), targetEpoch: this.u64(), sourceVoters: this.nodes(), targetVoters: this.nodes(),
      primaryNode: this.node(), stagedNodes: this.nodes(), cutOp: this.u64(), confirmOp: this.u64()
    };
  }

  private activation() {
    const status = {
      sourceLevel: this.u32(), targetLevel: this.u32(), groupsTotal: this.u64(), groupsCrossed: this.u64(),
      usedEntries: this.u64(), reservedEntries: this.u64(), remainingEntries: this.u64(),
      usedBytes: this.u64(), reservedBytes: this.u64(), remainingBytes: this.u64()
    };
    const blocker = this.flag() ? {
      reason: this.tag({ 1: 'readiness', 2: 'durable_crossing' }), namespace: this.u64(), incarnation: this.u64(),
      configurationEpoch: this.u64(), nodeId: this.node(), storageIncarnation: this.u128()
    } : null;
    if (status.sourceLevel === 0 || status.targetLevel <= status.sourceLevel || status.groupsTotal === 0n ||
        status.groupsCrossed > status.groupsTotal || blocker?.storageIncarnation === 0n ||
        (blocker && status.groupsTotal === status.groupsCrossed))
      throw new DeserializeError('invalid release activation status');
    return { ...status, blocker };
  }

  private group(extended: boolean, activating: boolean) {
    const progress = {
      namespace: this.u64(), createdRevision: this.u64(), view: this.u32(), commit: this.u64(), age: this.u64(),
      stale: this.flag(), movement: extended ? this.movement() : null
    };
    const activation = activating ? { barrierOp: this.u64(), crossed: this.flag() } : null;
    if (activation?.crossed && activation.barrierOp === 0n)
      throw new DeserializeError('crossed activation group has no barrier');
    return { ...progress, activation };
  }

  private movement() {
    const phase = this.tag({ 0: 'none', ...MOVE_PHASE });
    const movement = {
      operationId: this.u64(), targetEpoch: this.u64(), targetNodes: this.nodes(), primaryNode: this.optionalNode(),
      cutOp: this.u64(), confirmOp: this.u64(), witnessesNeeded: this.u8(), witnessesPresent: this.nodes(),
      missingNodes: this.nodes(), releasedNodes: this.nodes(), storeBlocker: this.storeBlocker()
    };
    return phase === 'none' ? null : { phase, ...movement };
  }

  private storeBlocker() {
    const node = this.optionalNode();
    const kind = this.tag({ 0: 'none', 1: 'unverified_root', 2: 'unreadable_segment' });
    const startOffset = this.u64();
    if ((kind === 'none') !== (node === null) || (kind !== 'unreadable_segment' && startOffset !== 0n))
      throw new DeserializeError('invalid partition store blocker');
    if (node === null || kind === 'none') return null;
    return { node, reason: kind === 'unverified_root' ? kind : { unreadableSegment: { startOffset } } };
  }

  private page<T>(read: (reader: ClusterReader) => T) {
    return deserializePage(this.data.subarray(this.position), (buffer, position) => {
      const reader = new ClusterReader(buffer, position);
      const data = read(reader);
      return { bytesRead: reader.position - position, data };
    });
  }

  private name(optional = false) {
    const length = this.u8();
    const bytes = this.data.subarray(this.take(length), this.position);
    if ((!length && !optional) || !isUtf8(bytes)) throw new DeserializeError('invalid cluster member name');
    return bytes.toString();
  }

  private tag<const T extends string>(values: Record<number, T>): T {
    const value = this.u8();
    if (!Object.hasOwn(values, value)) throw new DeserializeError(`unknown cluster discriminant ${value}`);
    return values[value];
  }

  private flag() {
    const value = this.u8();
    if (value > 1) throw new DeserializeError('invalid cluster flag');
    return value !== 0;
  }

  private nodes() {
    const mask = this.u32();
    const nodes: number[] = [];
    for (let node = 0; node < 32; node++)
      if (mask & (1 << node)) nodes.push(node);
    return nodes;
  }

  private optionalNode() {
    const value = this.u8();
    if (value === NO_NODE) return null;
    if (value >= 32) throw new DeserializeError('cluster node id exceeds 31');
    return value;
  }

  private node() {
    const value = this.optionalNode();
    if (value === null) throw new DeserializeError('missing cluster node id');
    return value;
  }

  private take(length: number) {
    const start = this.position;
    this.position += length;
    if (this.position > this.data.length) throw new DeserializeError('truncated cluster response');
    return start;
  }

  private u8() { return this.data.readUInt8(this.take(1)); }
  private u16() { return this.data.readUInt16LE(this.take(2)); }
  private u32() { return this.data.readUInt32LE(this.take(4)); }
  private u64() { return this.data.readBigUInt64LE(this.take(8)); }
  private u128() { return this.u64() | (this.u64() << 64n); }
}

export const deserializeClusterMembers = (data: Buffer) => new ClusterReader(data).members();
export const deserializeClusterOperation = (data: Buffer, version = IGGY_PROTOCOL_VERSION) =>
  new ClusterReader(data).operation(version);
export const deserializeClusterMutation = (data: Buffer) => new ClusterReader(data).mutation();

export type ClusterMembers = ReturnType<typeof deserializeClusterMembers>;
export type ClusterMember = ClusterMembers['members']['items'][number];
export type ClusterNodeEndpoint = ClusterMember['endpoint'];
export type ClusterOperation = ReturnType<typeof deserializeClusterOperation>;
export type ClusterMutation = ReturnType<typeof deserializeClusterMutation>;
