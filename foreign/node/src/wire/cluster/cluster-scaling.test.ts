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

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, it } from 'node:test';
import { inspect } from 'node:util';
import { SimpleClient } from '../../client/client.js';
import type { RawClient } from '../../client/client.type.js';
import { COMMAND_CODE } from '../command.code.js';
import { DeserializeError, ResponseError } from '../error.utils.js';
import { deserializePartitionEpochRoute, deserializePartitionRoute } from '../partition/partition-route.js';
import { Operation, operationForCode } from '../vsr/operation.js';
import { negotiatedProtocolVersion } from '../vsr/register.js';
import { GET_CLUSTER_MEMBERS, GET_CLUSTER_OPERATION } from './cluster-scaling.command.js';
import { deserializeClusterMembers, deserializeClusterOperation } from './cluster-scaling.js';
import { mapClusterNodeStatus } from './cluster.type.js';
import { deriveJoinGrantVerifier, generateJoinGrantSecret, generateClusterRequestId } from './join-grant.js';

const fixture = JSON.parse(readFileSync(
  new URL('../../../../../core/common/fixtures/cluster_scaling.json', import.meta.url), 'utf8'));
const { members, mutations, operations, protocol, routes, join_grant: grant } = fixture;
const bytes = (hex: string) => Buffer.from(hex, 'hex');
const requestId = 0xfedcba98765432100123456789abcdefn;
const expectedRevision = (1n << 53n) + 1n;
const high = 1n << 63n;
const common = { requestId, expectedRevision };

describe('cluster scaling', () => {
  it('distinguishes missing observations from invalid status codes', () => {
    assert.equal(mapClusterNodeStatus(5), 'Unknown');
    assert.throws(() => mapClusterNodeStatus(6), /Invalid ClusterNodeStatus/);
  });

  it('derives the join grant verifier from both 128-bit cluster ids', () => {
    for (const { cluster_id_hex, verifier_hex } of grant.cases) {
      const verifier = deriveJoinGrantVerifier(BigInt('0x' + cluster_id_hex), bytes(grant.secret_hex));
      assert.equal(verifier.toString('hex'), verifier_hex);
    }
    assert.throws(() => deriveJoinGrantVerifier(7n, Buffer.alloc(31)), RangeError);
    assert.throws(() => deriveJoinGrantVerifier(1n << 128n, Buffer.alloc(32)), RangeError);
    const generated = generateJoinGrantSecret();
    const raw = generated.exposeBytes();
    assert.equal(raw.length, 32);
    assert.equal(generated.exposeHex(), raw.toString('hex'));
    assert.equal(inspect(generated), 'JoinGrantSecret(<redacted>)');
    assert.equal(String(generated), 'JoinGrantSecret(<redacted>)');
    assert.equal(JSON.stringify(generated), '{}');
    assert.deepEqual(deriveJoinGrantVerifier(7n, generated), deriveJoinGrantVerifier(7n, raw));
    raw.fill(0);
    assert.notDeepEqual(generated.exposeBytes(), raw);
    assert.ok(generateClusterRequestId() > 0n);
  });

  it('negotiates the route layout and uses non-replicated reads', () => {
    assert.equal(negotiatedProtocolVersion(protocol.min), protocol.min);
    assert.equal(negotiatedProtocolVersion(protocol.placement), protocol.placement | protocol.routes_by_epoch_bit);
    assert.equal(negotiatedProtocolVersion(protocol.activation + 1), protocol.activation | protocol.routes_by_epoch_bit);
    assert.equal(deserializePartitionRoute(bytes(routes.legacy_105_hex)).context.metadataOp, high);
    assert.deepEqual(deserializePartitionEpochRoute(bytes(routes.epoch_110_hex)), {
      context: { incarnation: expectedRevision, ownerGeneration: 0n, metadataOp: high },
      configurationEpoch: (1n << 64n) - 1n, view: 0, partitionsCount: 16, primaryReplica: 31
    });
    for (const code of [110, 700, 701, protocol.commands.attest_migration, protocol.commands.import_partition]) assert.equal(operationForCode(code), Operation.NonReplicated);
    assert.equal(operationForCode(702), 152);
  });

  it('preserves member observations, disk identities, paging and all selectors', () => {
    assert.deepEqual(GET_CLUSTER_MEMBERS.serialize(), bytes(members.request_hex));
    const page = deserializeClusterMembers(bytes(members.response_hex));
    assert.equal(page.clusterId, requestId);
    assert.equal(page.revision, expectedRevision);
    assert.equal(page.activeOperation, expectedRevision + 1n);
    assert.equal(page.observation.configurationEpoch, high);
    assert.equal(page.members.next?.toString(), members.http_json.members.next);
    assert.deepEqual(page.members.items.map(member => member.nodeId), [0, 31]);
    assert.equal(page.members.items[1].storageIncarnation, (1n << 128n) - 2n);
    assert.equal(page.members.items[1].observation.answerAge, null);
    assert.equal(page.members.items[0].observation.answerAge, 0n);
    assert.deepEqual(GET_CLUSTER_OPERATION.serialize(), bytes(operations.selectors.active_hex));
    assert.deepEqual(GET_CLUSTER_OPERATION.serialize({ selector: { operation: expectedRevision } }),
      bytes(operations.selectors.operation_hex));
    assert.deepEqual(GET_CLUSTER_OPERATION.serialize({ selector: { request: requestId } }),
      bytes(operations.selectors.request_hex));
  });

  it('distinguishes removal from stop assessment and handles the negotiated tails', () => {
    const read = (key: string, version: number) => deserializeClusterOperation(bytes(operations[key]), version);
    const admission = read('admission_0_12_3_hex', protocol.min);
    assert.equal(admission.requestId, requestId);
    assert.deepEqual(read('admission_0_12_5_hex', protocol.activation), admission);
    const evacuation = read('evacuation_removed_0_12_4_hex', protocol.placement);
    assert.deepEqual(read('evacuation_removed_0_12_5_hex', protocol.activation), evacuation);
    assert.deepEqual(evacuation.placement?.stop, {
      kind: 'removed', nodeId: 2, incarnation: requestId, decidedOp: high + 5n
    });
    const maintenance = read('maintenance_assessed_0_12_4_hex', protocol.placement);
    assert.deepEqual(maintenance.placement?.stop, {
      kind: 'assessed', nodeId: 1, safe: true, primaries: 0, revision: expectedRevision + 12n
    });
    assert.deepEqual(maintenance.placement?.choices, ['cancel']);
    const metadata = read('metadata_transition_0_12_4_hex', protocol.placement);
    assert.deepEqual(metadata.metadata?.targetVoters, [0, 1, 2, 31]);
    const activation = read('activation_nonempty_0_12_5_hex', protocol.activation | protocol.routes_by_epoch_bit);
    assert.equal(activation.activation?.blocker?.storageIncarnation, requestId);
    assert.deepEqual(activation.groups.items.map(group => group.activation), [
      { barrierOp: 101n, crossed: true }, { barrierOp: 0n, crossed: false }
    ]);
    assert.throws(() => read('evacuation_removed_0_12_4_hex', protocol.min), DeserializeError);
    assert.throws(() => read('activation_nonempty_0_12_5_hex', protocol.placement), DeserializeError);
    const encoded = bytes(operations.activation_nonempty_0_12_5_hex);
    for (let length = 0; length < encoded.length; length++)
      assert.throws(() => deserializeClusterOperation(encoded.subarray(0, length)), DeserializeError);
    assert.throws(() => deserializeClusterOperation(Buffer.concat([encoded, Buffer.alloc(1)])), DeserializeError);
  });

  it('refuses migration status, which the server never sends to a 0.12.5 session', () => {
    const negotiated = negotiatedProtocolVersion(protocol.migration);
    assert.equal(negotiated, protocol.activation | protocol.routes_by_epoch_bit);
    const migrations = Object.keys(operations).filter(key => key.startsWith('migration_') && key.endsWith('_hex'));
    assert.equal(migrations.length, 11);
    for (const key of migrations)
      for (const version of [negotiated, protocol.migration | protocol.routes_by_epoch_bit])
        assert.throws(() => deserializeClusterOperation(bytes(operations[key]), version), DeserializeError, key);
  });

  it('returns a tagged reason for both kinds of partition store blocker', () => {
    const encoded = bytes(operations.activation_nonempty_0_12_5_hex);
    const movement = 266;
    const blocker = movement + 1 + 8 + 8 + 4 + 1 + 8 + 8 + 1 + 4 + 4 + 4;
    encoded[movement] = 2;
    encoded[blocker] = 3;
    const reason = () => deserializeClusterOperation(encoded, protocol.activation)
      .groups.items[0].movement?.storeBlocker?.reason;
    encoded[blocker + 1] = 1;
    assert.deepEqual(reason(), { kind: 'unverified_root' });
    encoded[blocker + 1] = 2;
    encoded.writeBigUInt64LE(high, blocker + 2);
    assert.deepEqual(reason(), { kind: 'unreadable_segment', startOffset: high });
  });

  it('writes all ten actions through the public SDK with ordered voters and lossless ids', async () => {
    const requests: string[] = [];
    const client = new SimpleClient({
      sendCommand: async (code: number, payload: Buffer) => {
        assert.equal(code, COMMAND_CODE.ManageCluster);
        requests.push(payload.toString('hex'));
        const data = bytes(mutations.response_hex);
        return { status: 0, length: data.length, data };
      }
    } as RawClient);
    const api = client.cluster;
    const result = await api.admitClusterNode({
      ...common, requestedSlot: 31, endpoint: {
        name: 'joiner-31', ip: '10.0.0.31', tcp: 8090, quic: 8080, http: 3000, websocket: 8092, replica: 8091
      }, rack: 'rack-z', grantVerifier: bytes(grant.cases[1].verifier_hex), expiresAt: 1_700_000_060_000_000n
    });
    assert.deepEqual(result, { operationId: (1n << 64n) - 1n, revision: high, nodeId: 31, existing: true });
    await api.cancelClusterOperation({ ...common, operationId: high });
    await api.moveClusterPartition({
      ...common, streamId: 3, topicId: 4, partitionId: 5, targetNodes: [31, 1, 2], primaryNode: 31
    });
    await api.evacuateClusterNode({ ...common, nodeId: 2 });
    await api.redistributeClusterNodes({ ...common, nodeIds: [3, 31] });
    await api.redistributeClusterNodes({ ...common, nodeIds: Array.from({ length: 32 }, (_, slot) => slot) });
    await api.replaceClusterNode({ ...common, nodeId: 2, spareNodeId: 31 });
    await api.maintainClusterNode({ ...common, nodeId: 1 });
    await api.promoteMetadataVoters({ ...common, nodes: [31, 4], primaryNode: 31 });
    await api.removeMetadataVoter({ ...common, node: 2, primaryNode: 0 });
    await api.activateRelease({ ...common, sourceLevel: 1, targetLevel: 2 });
    await assert.rejects(api.maintainClusterNode({ ...common, requestId: 0n, nodeId: 0 }), ResponseError);
    await assert.rejects(api.evacuateClusterNode({ ...common, nodeId: 32 }), ResponseError);
    const invalid = (error: unknown) => error instanceof ResponseError && error.errorCode === 3;
    for (const misplaced of [{ request: requestId }, { operation: expectedRevision }]) {
      await assert.rejects(api.getClusterOperation({ ...misplaced, limit: 1 }), invalid);
      assert.throws(() => GET_CLUSTER_OPERATION.serialize({ ...misplaced, selector: 'active' }), invalid);
    }
    for (const value of [-1n, 1n << 64n]) {
      await assert.rejects(api.evacuateClusterNode({ ...common, expectedRevision: value, nodeId: 0 }), invalid);
      await assert.rejects(api.cancelClusterOperation({ ...common, operationId: value }), invalid);
      assert.throws(() => GET_CLUSTER_OPERATION.serialize({ selector: { operation: value } }), invalid);
    }
    assert.deepEqual(requests, [
      mutations.admit_hex, mutations.cancel_hex, mutations.move_partition_hex, mutations.evacuate_hex,
      mutations.redistribute_hex, mutations.redistribute_all_slots_hex, mutations.replace_hex, mutations.maintain_hex, mutations.promote_voters_hex,
      mutations.remove_voter_hex, mutations.activate_release_hex
    ]);
  });
});
