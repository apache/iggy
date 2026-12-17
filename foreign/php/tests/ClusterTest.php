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

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestDox;
use PHPUnit\Framework\TestCase;

final class ClusterTest extends TestCase
{
    private const GET_STATS_CODE = 10;

    public static function transports(): array
    {
        return [
            'tcp' => ['tcp'],
            'quic' => ['quic'],
            'http' => ['http'],
            'websocket' => ['websocket'],
        ];
    }

    public function testJoinGrantMatchesBothClusterIdWidths(): void
    {
        $json = file_get_contents(__DIR__ . '/../../../core/common/fixtures/cluster_scaling.json');
        self::assertIsString($json);
        $fixture = json_decode($json, true, flags: JSON_THROW_ON_ERROR | JSON_BIGINT_AS_STRING)['join_grant'];
        foreach ($fixture['cases'] as $case) {
            self::assertSame(
                $case['verifier_hex'],
                \Iggy\Client::deriveJoinGrantVerifier($case['cluster_id_hex'], $fixture['secret_hex']),
            );
        }
        $secret = \Iggy\Client::generateJoinGrantSecret();
        self::assertSame('JoinGrantSecret(<redacted>)', (string) $secret);
        self::assertMatchesRegularExpression('/\A[0-9a-f]{64}\z/', $secret->exposeHex());
        self::assertStringNotContainsString($secret->exposeHex(), print_r($secret, true));
        $id = \Iggy\Client::generateClusterRequestId();
        self::assertSame(
            \Iggy\Client::deriveJoinGrantVerifier($id, $secret->exposeHex()),
            \Iggy\Client::deriveJoinGrantVerifier($id, $secret),
        );
        self::assertMatchesRegularExpression('/\A[0-9a-f]{32}\z/', \Iggy\Client::generateClusterRequestId());
    }

    public function testClusterSelectorsRejectOverflowAndUnknownSlots(): void
    {
        $client = new_client();
        assert_throws(fn () => $client->getClusterOperation(['operation' => '18446744073709551616']), 'selector.operation');
        assert_throws(fn () => $client->getClusterOperation(['operation' => '1', 'request' => 'invalid']), 'selector');
        assert_throws(fn () => $client->maintainClusterNode(\Iggy\Client::generateClusterRequestId(), '1', 32), 'node_id');
        assert_throws(fn () => $client->promoteMetadataVoters(\Iggy\Client::generateClusterRequestId(), '1', [3 => 1], 0), 'nodes');
        assert_throws(fn () => $client->maintainClusterNode('bad', 1, 0), 'request_id');
        assert_throws(fn () => \Iggy\Client::deriveJoinGrantVerifier('bad', str_repeat('0', 64)), 'cluster_id');
        $endpoint = ['name' => 'joined', 'ip' => '127.0.0.1', 'replica' => 8091];
        assert_throws(fn () => $client->admitClusterNode(\Iggy\Client::generateClusterRequestId(), 1, $endpoint, 'bad', 1), 'grant_verifier');
        $endpoint['replica'] = 65536;
        assert_throws(fn () => $client->admitClusterNode(\Iggy\Client::generateClusterRequestId(), 1, $endpoint, str_repeat('0', 64), 1), 'endpoint.replica');
    }

    #[DataProvider('transports')]
    #[TestDox('A client reports its protocol and the address of its server on $transport')]
    public function testGivenConnectedClientWhenReadingItsConnectionShouldReturnTheServerAddress(string $transport): void
    {
        $client = new_transport_client($transport);
        [$node] = $client->getClusterMetadata()->nodes;

        $connection = $client->getConnectionInfo();

        assert_same($transport === 'websocket' ? 'ws' : $transport, $connection->protocol);
        // The address is host:port, or the URL of the API over HTTP.
        assert_same($node->endpoints->$transport, parse_url($connection->server_address, PHP_URL_PORT));
    }

    #[DataProvider('transports')]
    #[TestDox('The cluster metadata of a single node names it as the healthy leader on $transport')]
    public function testGivenSingleNodeWhenReadingClusterMetadataShouldNameItAsTheLeader(string $transport): void
    {
        $cluster = new_transport_client($transport)->getClusterMetadata();

        assert_count(1, $cluster->nodes);
        [$node] = $cluster->nodes;
        assert_same([0, 'leader', 'healthy'], [$node->replica_id, $node->role, $node->status]);
        self::assertNotContains('', [$cluster->name, $node->name, $node->ip]);
    }

    #[DataProvider('transports')]
    #[TestDox('The cluster identity names the cluster and its uid on $transport')]
    public function testGivenSingleNodeWhenReadingClusterIdentityShouldNameTheClusterAndItsUid(string $transport): void
    {
        $client = new_transport_client($transport);

        $identity = $client->getClusterIdentity();

        assert_same($client->getClusterMetadata()->name, $identity->name);
        // The test server sets no `[geo] origin`.
        assert_null($identity->geo_origin);
        self::assertMatchesRegularExpression('/\A[0-9a-f]{32}\z/', (string) $identity->cluster_uid);
    }

    #[TestDox('The replica id of a node names it in sendBinaryRequestToReplica()')]
    public function testGivenNodeOfTheClusterWhenSendingToItsReplicaIdShouldReachIt(): void
    {
        $client = new_client();
        [$node] = $client->getClusterMetadata()->nodes;

        $response = $client->sendBinaryRequestToReplica(self::GET_STATS_CODE, '', $node->replica_id);

        self::assertNotSame('', $response);
    }
}
