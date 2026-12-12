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
import { setTimeout as sleep } from 'node:timers/promises';
import { After, Given, Then, When } from '@cucumber/cucumber';
import {
  Client, generateClusterRequestId, type ClusterMember, type ClusterMutation, type MaintainClusterNode
} from '../index.js';
import { OPERATION_TIMEOUT_MS } from '../client/client.operation.js';
import { getLeaderAddress, getRootCredentials } from './env.js';
import type { TestWorld } from './world.js';

const clusterStartupOptions = { timeout: OPERATION_TIMEOUT_MS + 5_000 };

interface ClusterWorld extends TestWorld {
  revision: bigint,
  members: ClusterMember[],
  maintenance: MaintainClusterNode,
  mutation: ClusterMutation
}

Given('I am authenticated on the cluster leader', clusterStartupOptions, async function (this: ClusterWorld) {
  const [host, port] = getLeaderAddress();
  const credentials = getRootCredentials();
  this.client = new Client({ transport: 'TCP', options: { host, port }, credentials });
  assert.equal((await this.client.session.login(credentials)).userId, 0);
});

When('I read cluster members one at a time', clusterStartupOptions, async function (this: ClusterWorld) {
  const deadline = Date.now() + OPERATION_TIMEOUT_MS;
  for (;;) {
    const first = await this.client.cluster.getClusterMembersPage({ limit: 1 });
    assert.equal(first.members.items.length, 1);
    assert.ok(first.members.next);
    const second = await this.client.cluster.getClusterMembersPage({ limit: 1, cursor: first.members.next });
    assert.equal(second.members.items.length, 1);
    assert.equal(second.members.next, undefined);
    this.members = [...first.members.items, ...second.members.items];
    if (first.revision === second.revision && this.members.every(member => member.storageIncarnation !== 0n)) {
      this.revision = second.revision;
      return;
    }
    assert.ok(Date.now() < deadline, 'Both disks must be bound at one membership revision');
    await sleep(100);
  }
});

Then('I should see voters 0 and 1 in order with bound storage', function (this: ClusterWorld) {
  assert.deepEqual(this.members.map(member => member.nodeId), [0, 1]);
  for (const member of this.members) {
    assert.equal(member.intent, 'voter');
    assert.equal(member.committedRole, 'voter');
    assert.notEqual(member.storageIncarnation, 0n);
  }
});

When('I request maintenance for node 1 at the observed revision', async function (this: ClusterWorld) {
  this.maintenance = { requestId: generateClusterRequestId(), expectedRevision: this.revision, nodeId: 1 };
  this.mutation = await this.client.cluster.maintainClusterNode(this.maintenance);
  assert.equal(this.mutation.existing, false);
});

Then('replaying the request should return the same operation', async function (this: ClusterWorld) {
  const replay = await this.client.cluster.maintainClusterNode(this.maintenance);
  assert.deepEqual(replay, { ...this.mutation, existing: true });
});

Then('the active operation should show maintenance on node 1', async function (this: ClusterWorld) {
  const active = await this.client.cluster.getClusterOperation();
  assert.equal(active.operationId, this.mutation.operationId);
  assert.equal(active.requestId, this.maintenance.requestId);
  assert.equal(active.kind, 'maintenance');
  assert.equal(active.nodeId, 1);
  assert.equal(active.state, 'in_progress');
  assert.equal(active.placement?.phase, 'maintaining');
  assert.equal(active.placement?.cancellable, true);
});

When('I cancel the maintenance operation', async function (this: ClusterWorld) {
  const result = await this.client.cluster.cancelClusterAdmission({
    requestId: generateClusterRequestId(), expectedRevision: this.mutation.revision, operationId: this.mutation.operationId
  });
  assert.equal(result.operationId, this.mutation.operationId);
});

Then('the operation should be cancelled', async function (this: ClusterWorld) {
  const operation = await this.client.cluster.getClusterOperation({ selector: { operation: this.mutation.operationId } });
  assert.equal(operation.state, 'cancelled');
  assert.equal(operation.placement?.phase, 'cancelled');
  assert.equal(operation.placement?.cancellable, false);
});

After({ tags: '@cluster-scaling' }, async function (this: ClusterWorld) {
  await this.client?.destroy();
});
