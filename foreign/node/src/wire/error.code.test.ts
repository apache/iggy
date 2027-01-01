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
import { it } from 'node:test';
import { translateErrorCode } from './error.code.js';

it('translates the partitions capacity error', () => {
  assert.equal(translateErrorCode(2022), 'Partitions limit reached, raise [metadata] partitions_max');
});

it('translates the fixed-topic resize error', () => {
  assert.equal(translateErrorCode(2023), 'Partition resizing is disabled for this fixed topic');
});

it('reports an unknown outcome for an aged-out request', () => {
  assert.equal(
    translateErrorCode(85),
    'Request is below the deduplication window; outcome unknown, resending may duplicate the write'
  );
});

it('translates the partition history refusal', () => {
  assert.equal(translateErrorCode(87), 'The partition history is no longer available; this request cannot execute again');
});

it('translates the lifecycle refusal', () => {
  assert.equal(translateErrorCode(88), 'A committed lifecycle operation prevents this mutation. Retry as a new request.');
});

it('translates the deferred poll capacity refusal', () => {
  assert.equal(translateErrorCode(90), 'Deferred poll capacity exceeded; retry after backoff on the same replica');
});

it('translates the tiered read failure', () => {
  assert.equal(translateErrorCode(96), 'Tiered data cannot be read from the object store; a retry does not help');
});

it('translates the reply size refusal', () => {
  assert.equal(translateErrorCode(97), 'The reply is larger than the reply size limit');
});

it('translates the shadow stream write refusal', () => {
  assert.equal(
    translateErrorCode(1021),
    "The stream is a shadow of another cluster's stream and takes no writes"
  );
});

it('translates the free-space reserve refusal', () => {
  assert.equal(translateErrorCode(4109), 'Free space on the data disk would fall below [node] free_space_reserve with this batch; retry after backoff on the same replica');
});

it('translates the consumer-offset capacity error', () => {
  assert.equal(translateErrorCode(3024), 'Consumer offset limit reached for partition. Raise [partition] consumer_offsets_max for local offsets. Geo and shadow partitions hold at most 4096 positions per consumer kind');
});

it('translates a partition history change', () => {
  assert.equal(translateErrorCode(3014), 'Partition history changed after the request was resolved');
});

it('translates the message payload read error', () => {
  assert.equal(translateErrorCode(4021), 'Cannot read message payload');
});

it('translates the consumer-group error range', () => {
  assert.equal(
    translateErrorCode(5000),
    'Consumer group with ID: {0} for topic with ID: {1} was not found.'
  );
  assert.equal(translateErrorCode(5001), 'error');
  assert.equal(translateErrorCode(5002), 'Invalid consumer group ID');
  assert.equal(
    translateErrorCode(5003),
    'Consumer group with name: {0} for topic with ID: {1} was not found.'
  );
  assert.equal(
    translateErrorCode(5004),
    'Consumer group with name: {0} for topic with ID: {1} already exists.'
  );
  assert.equal(translateErrorCode(5005), 'Invalid consumer group name');
  assert.equal(
    translateErrorCode(5006),
    'Consumer group member with client ID: {0} for group with ID: {1} for topic with ID: {2} was not found.'
  );
  assert.equal(
    translateErrorCode(5007),
    'Failed to create consumer group info file for ID: {0} for topic with ID: {1} for stream with ID: {2}.'
  );
  assert.equal(
    translateErrorCode(5008),
    'Failed to delete consumer group info file for ID: {0} for topic with ID: {1} for stream with ID: {2}.'
  );
  assert.equal(
    translateErrorCode(5009),
    'Consumer group member with client ID: {0} does not own partition: {1} at the current generation (rebalance in progress).'
  );
  assert.equal(translateErrorCode(5010), 'Too many consumer groups');
  assert.equal(translateErrorCode(5011), 'error');
});

it('translates the resource option refusals', () => {
  assert.equal(translateErrorCode(4103), 'Option cannot be updated after creation: {0}');
  assert.equal(translateErrorCode(4104), 'Option cannot be reset: {0}');
  assert.equal(translateErrorCode(4105), 'Option is read-only: {0}');
  assert.equal(translateErrorCode(4106), 'Stream encryption key requires a server encryption key');
  assert.equal(translateErrorCode(4107), 'Unsupported critical option: {0}');
  assert.equal(translateErrorCode(4108), 'Cannot modify root user');
});

it('translates the local lane and read recovery codes', () => {
  assert.equal(translateErrorCode(14007), 'Lane blocked by operation {0} with an unknown outcome');
  assert.equal(translateErrorCode(14009), 'Lane of partition {0} blocked by operation {1} with an unknown outcome');
  assert.equal(translateErrorCode(14010), 'Read {0} has unknown progress and requires explicit abandonment');
});

it('translates the cluster membership error range', () => {
  assert.equal(translateErrorCode(15000), 'Cluster membership changed since the revision the request expected');
  assert.equal(translateErrorCode(15001), 'Cluster request identity was used with other parameters');
  assert.equal(translateErrorCode(15002), 'Another cluster operation is in progress');
  assert.equal(translateErrorCode(15003), 'Cluster operation not found');
  assert.equal(
    translateErrorCode(15004),
    'Cluster node slot or replica endpoint is held by a roster node, a pending admission or a bound node'
  );
  assert.equal(translateErrorCode(15005), 'Cluster operation history is full');
  assert.equal(translateErrorCode(15006), 'Joining a cluster requires replica authentication');
  assert.equal(translateErrorCode(15007), 'Cluster admission refused');
  assert.equal(translateErrorCode(15008), 'Cluster admission expiry is outside the allowed TTL window');
  assert.equal(
    translateErrorCode(15047),
    'Metadata voter change needs a live quorum and primary among its target voters'
  );
  assert.equal(
    translateErrorCode(15048),
    'Cluster operation already committed its cut and continues to its target'
  );
  assert.equal(
    translateErrorCode(15049),
    'Cluster node disk was removed from the metadata group and stays fenced'
  );
});

it('reports why release activation or cancellation was refused', () => {
  assert.equal(translateErrorCode(15053), 'This operation requires authenticated replica links');
  assert.equal(translateErrorCode(15054), 'This operation requires a different active cluster level');
  assert.equal(translateErrorCode(15055), 'Release activation cancellation closed when dispatch was authorized');
  assert.equal(translateErrorCode(15056), 'No node claims the store root required for release activation');
});

it('explains migration refusals', () => {
  assert.equal(translateErrorCode(15057), 'This cluster completed a migration. Connect to the destination cluster');
  assert.equal(translateErrorCode(15058), 'This cluster is closed for import');
  assert.equal(translateErrorCode(15059), "Migration cannot preserve this cluster's idempotent producer state");
  assert.equal(translateErrorCode(15060), 'Migration attestation does not match the requested operation or challenge');
  assert.equal(translateErrorCode(15061), 'Export requires supported streams and persisted three-copy topics with at most 1000 partitions and no message expiry or size limit');
  assert.equal(translateErrorCode(15062), 'Import requires an empty destination with no previous migration');
  assert.equal(translateErrorCode(15063), 'Migration receipt or manifest differs from the frozen inventory');
  assert.equal(translateErrorCode(15064), 'Import signature does not verify the prepared destination and grant evidence');
});

it('explains the refusal while an origin recovery is pending', () => {
  assert.equal(translateErrorCode(15065), 'The geo topics of a lost cluster wait for their origin recovery');
});
