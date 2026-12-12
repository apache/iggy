<?php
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

declare(strict_types=1);

require_once __DIR__ . '/SharedFeatureParser.php';
require_once __DIR__ . '/TestEnvironment.php';

use Iggy\Client;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

final class ClusterScalingFeatureTest extends TestCase
{
    public static function scenarioCases(): array
    {
        return SharedFeatureParser::load(__DIR__ . '/../../scenarios/cluster_scaling.feature');
    }

    #[DataProvider('scenarioCases')]
    #[Group('cluster-scaling')]
    public function testClusterScalingScenario(string $scenarioName, array $steps): void
    {
        self::assertNotEmpty($scenarioName);
        foreach ($steps as $step) {
            switch ($step) {
                case 'I am authenticated on the cluster leader':
                    $address = getenv('IGGY_TCP_ADDRESS_LEADER');
                    self::assertNotEmpty($address);
                    $client = new Client($address);
                    $client->connect();
                    $client->loginUser(TestEnvironment::rootUsername(), TestEnvironment::rootPassword());
                    break;
                case 'I read cluster members one at a time':
                    $deadline = hrtime(true) + 15_000_000_000;
                    do {
                        $first = $client->getClusterMembersPage(limit: 1);
                        self::assertNotNull($first->members->next);
                        $last = $client->getClusterMembersPage(limit: 1, cursor: $first->members->next);
                        $members = [...$first->members->items, ...$last->members->items];
                        if ($first->revision === $last->revision && !in_array(str_repeat('0', 32), array_map(static fn ($member) => $member->storage_incarnation, $members), true)) {
                            break;
                        }
                        usleep(100_000);
                    } while (hrtime(true) < $deadline);
                    self::assertSame($first->revision, $last->revision);
                    self::assertSame($first->cluster_id, $last->cluster_id);
                    self::assertNull($last->members->next);
                    break;
                case 'I should see voters 0 and 1 in order with bound storage':
                    self::assertCount(2, $members);
                    foreach ($members as $slot => $member) {
                        self::assertSame($slot, $member->node_id);
                        self::assertSame('voter', $member->committed_role);
                        self::assertNotSame(str_repeat('0', 32), $member->storage_incarnation);
                    }
                    break;
                case 'I request maintenance for node 1 at the observed revision':
                    $requestId = Client::generateClusterRequestId();
                    $receipt = $client->maintainClusterNode($requestId, $first->revision, 1);
                    self::assertFalse($receipt->existing);
                    break;
                case 'replaying the request should return the same operation':
                    $replay = $client->maintainClusterNode($requestId, $first->revision, 1);
                    self::assertTrue($replay->existing);
                    self::assertSame($receipt->operation_id, $replay->operation_id);
                    self::assertSame($receipt->revision, $replay->revision);
                    break;
                case 'the active operation should show maintenance on node 1':
                    $active = $client->getClusterOperation('active');
                    self::assertSame($receipt->operation_id, $active->operation_id);
                    self::assertSame('maintenance', $active->kind);
                    self::assertSame('in_progress', $active->state);
                    self::assertSame(1, $active->node_id);
                    break;
                case 'I cancel the maintenance operation':
                    $client->cancelClusterOperation(Client::generateClusterRequestId(), $receipt->revision, $receipt->operation_id);
                    break;
                case 'the operation should be cancelled':
                    $operation = $client->getClusterOperation(['operation' => $receipt->operation_id]);
                    self::assertSame('cancelled', $operation->state);
                    break;
                default:
                    self::fail("Unknown step $step");
            }
        }
    }
}
