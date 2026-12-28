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

import { DeserializeError } from '../wire/error.utils.js';

/**
 * How long the racks and the in-sync replicas stay cached. A balanced send
 * also counts a cached primary older than this as unknown.
 */
export const RACKS_TTL_MS = 30_000;
/**
 * How long a failed lookup waits before the next one, shorter than
 * RACKS_TTL_MS so a transient failure does not keep the reads on the
 * primaries for the whole cache interval.
 */
export const RACKS_RETRY_MS = 1_000;
/**
 * How long a fetch or a send waits for the rack lookups that it owns before
 * it goes on with the last known racks, so a silent metadata primary delays
 * it by at most this.
 */
export const RACKS_REFRESH_BUDGET_MS = 500;
/** How long a node that failed a read, or a partition that its replica refused, reads from the primary. */
export const REPLICA_READ_PAUSE_MS = 30_000;
/** A send learns the primary of its partition, so the preferred set follows the routes soon. */
const BALANCED_PARTITIONS_TTL_MS = 1_000;
const MAX_CACHED_TOPICS = 4096;

type BalancedSet = { count: number, due: number, partitions: number[] };

type TopicRacks = {
  inSync: Map<number, number[]>,
  inSyncDue?: number,
  paused: Map<number, number>,
  balanced?: BalancedSet,
  /** The clock when the nodes that read the partitions of the topic last moved. */
  moved: number
};

/**
 * What a client with a rack knows about the racks of a cluster: the rack of
 * each node, the in-sync replicas of each partition it reads, and the nodes
 * and partitions that read from their primary for a while. Mirrors
 * `core/sdk/src/driver/racks.rs`. Topics are keyed by the identifiers as the
 * caller encoded them.
 */
export class RackCache {
  private nodes = new Map<number, string>();
  private nodesDue?: number;
  private readonly topics = new Map<string, TopicRacks>();
  private readonly pausedNodes = new Map<number, number>();
  /**
   * Counts the moves of the destinations, so that a move of the racks of the
   * nodes and one of a topic never give a topic a generation that it had
   * before, also after an eviction of the topic.
   */
  private clock = 0;
  /** The clock when the racks of the nodes last changed. */
  private nodesMoved = 0;

  /**
   * Whether the racks of the nodes need a lookup, which the caller then owes.
   * The claim lasts RACKS_TTL_MS, so concurrent callers do not all ask.
   */
  claimNodes(now: number): boolean {
    if (this.nodesDue !== undefined && now < this.nodesDue) return false;
    this.nodesDue = now + RACKS_TTL_MS;
    return true;
  }

  setNodes(nodes: Map<number, string>): void {
    if (!sameEntries(this.nodes, nodes, (left, right) => left === right)) this.nodesMoved = ++this.clock;
    this.nodes = nodes;
    for (const topic of this.topics.values()) topic.balanced = undefined;
  }

  /** Keeps the racks of the nodes after a failed lookup, and asks again after RACKS_RETRY_MS. */
  retryNodes(now: number): void {
    this.nodesDue = now + RACKS_RETRY_MS;
  }

  /** Hands the lookup of the racks of the nodes to the next caller, for a caller that cancelled it. */
  releaseNodes(): void {
    this.nodesDue = undefined;
  }

  hasRack(rack: string): boolean {
    for (const nodeRack of this.nodes.values())
      if (nodeRack === rack) return true;
    return false;
  }

  /** Whether the in-sync replicas of `topic` need a lookup, as `claimNodes`. */
  claimTopic(topic: string, now: number): boolean {
    const racks = this.topic(topic);
    if (racks.inSyncDue !== undefined && now < racks.inSyncDue) return false;
    racks.inSyncDue = now + RACKS_TTL_MS;
    return true;
  }

  setTopic(topic: string, inSync: Map<number, number[]>): void {
    const racks = this.topic(topic);
    if (!sameEntries(racks.inSync, inSync, (left, right) =>
      left.length === right.length && left.every((node, index) => node === right[index])))
      racks.moved = ++this.clock;
    racks.inSync = inSync;
  }

  /**
   * A generation of the nodes that read the partitions of `topic`, which
   * moves with the racks of the nodes, the in-sync replicas of the topic and
   * `moveDestinations`.
   */
  destinations(topic: string): number {
    return Math.max(this.nodesMoved, this.topics.get(topic)?.moved ?? 0);
  }

  /** Moves the destinations of `topic`, whose partitions read on other nodes than a reader may have grouped them by. */
  moveDestinations(topic: string): void {
    this.topic(topic).moved = ++this.clock;
  }

  /** Keeps the in-sync replicas of `topic` after a failed lookup, as `retryNodes`. */
  retryTopic(topic: string, now: number): void {
    this.topic(topic).inSyncDue = now + RACKS_RETRY_MS;
  }

  /** Hands the in-sync lookup of `topic` to the next caller, as `releaseNodes`. */
  releaseTopic(topic: string): void {
    const racks = this.topics.get(topic);
    if (racks) racks.inSyncDue = undefined;
  }

  /**
   * The node that reads each of `partitions`, whose primaries are `primaries`:
   * the primary when it is in `rack`, else an in-sync replica in the rack
   * that is not paused, else the primary. The partitions of one primary
   * spread over the replicas in the rack by partition id.
   */
  readNodes(rack: string, topic: string, partitions: number[], primaries: number[], now: number): number[] {
    const racks = this.topics.get(topic);
    return partitions.map((partition, index) => this.readNode(rack, racks, partition, primaries[index], now));
  }

  pauseNode(node: number, now: number): void {
    for (const [paused, until] of this.pausedNodes)
      if (now >= until) this.pausedNodes.delete(paused);
    this.pausedNodes.set(node, now + REPLICA_READ_PAUSE_MS);
  }

  pausePartitions(topic: string, partitions: number[], now: number): void {
    const racks = this.topic(topic);
    for (const [paused, until] of racks.paused)
      if (now >= until) racks.paused.delete(paused);
    for (const partition of partitions) racks.paused.set(partition, now + REPLICA_READ_PAUSE_MS);
  }

  /**
   * The partitions of a topic of `count` that a balanced send prefers, as
   * `preferredPartitions` picks them from the primaries that `primaryOf`
   * names. Recomputed at most every second once every primary is known.
   */
  balancedPartitions(rack: string, topic: string, count: number, now: number,
    primaryOf: (partition: number) => number | undefined): number[] {
    const cached = this.topics.get(topic)?.balanced;
    if (cached && cached.count === count && now < cached.due) return cached.partitions;
    const { partitions, everyPrimaryKnown } = preferredPartitions(count, (partition) => {
      const primary = primaryOf(partition);
      return primary === undefined ? undefined : this.nodes.get(primary) === rack;
    });
    // While the sends still learn primaries, each one changes the choice.
    if (everyPrimaryKnown)
      this.topic(topic).balanced = { count, due: now + BALANCED_PARTITIONS_TTL_MS, partitions };
    return partitions;
  }

  private readNode(rack: string, racks: TopicRacks | undefined, partition: number, primary: number,
    now: number): number {
    if (!racks || this.nodes.get(primary) === rack || now < (racks.paused.get(partition) ?? 0)) return primary;
    const local = (racks.inSync.get(partition) ?? []).filter((node) => node !== primary &&
      this.nodes.get(node) === rack && !(now < (this.pausedNodes.get(node) ?? 0)));
    return local.length === 0 ? primary : local[partition % local.length];
  }

  private topic(topic: string): TopicRacks {
    let racks = this.topics.get(topic);
    if (racks) return racks;
    if (this.topics.size >= MAX_CACHED_TOPICS) this.topics.delete(this.topics.keys().next().value!);
    // A topic that comes back after an eviction lost its in-sync replicas.
    racks = { inSync: new Map(), paused: new Map(), moved: ++this.clock };
    this.topics.set(topic, racks);
    return racks;
  }
}

/**
 * The partitions below `count` that a balanced send prefers, and whether
 * every primary was known: those that `inRack` places in the rack, and those
 * whose primary is not known yet, so that a send learns it. None when no
 * known primary is in the rack, so the sends spread over every partition.
 */
export const preferredPartitions = (count: number, inRack: (partition: number) => boolean | undefined):
  { partitions: number[], everyPrimaryKnown: boolean } => {
  const preferred: number[] = [];
  let local = false;
  let everyPrimaryKnown = true;
  for (let partition = 0; partition < count; partition++) {
    const placed = inRack(partition);
    if (placed === false) continue;
    if (placed) local = true;
    else everyPrimaryKnown = false;
    preferred.push(partition);
  }
  return { partitions: local ? preferred : [], everyPrimaryKnown };
};

const sameEntries = <V>(left: Map<number, V>, right: Map<number, V>, same: (left: V, right: V) => boolean): boolean => {
  if (left.size !== right.size) return false;
  for (const [key, value] of left) {
    const other = right.get(key);
    if (other === undefined || !same(value, other)) return false;
  }
  return true;
};

/** A GetNodeRacks reply: `[count:u8]`, then count of `[node_id:u8][rack_len:u8][rack]`, node ids ascending. */
export const deserializeNodeRacks = (data: Buffer): Map<number, string> => {
  if (data.length === 0) throw new DeserializeError('node racks reply is missing its count');
  const nodes = new Map<number, string>();
  let position = 1;
  let previous = -1;
  for (let index = 0; index < data[0]; index++) {
    if (position + 2 > data.length) throw new DeserializeError('node racks reply is truncated');
    const node = data[position];
    const length = data[position + 1];
    position += 2;
    if (position + length > data.length || node <= previous)
      throw new DeserializeError('node racks reply is truncated or out of order');
    nodes.set(node, data.toString('utf8', position, position + length));
    previous = node;
    position += length;
  }
  if (position !== data.length) throw new DeserializeError('node racks reply holds bytes after its last node');
  return nodes;
};
