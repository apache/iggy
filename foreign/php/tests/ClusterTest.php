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
