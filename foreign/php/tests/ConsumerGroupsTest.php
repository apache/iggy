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

use Iggy\Client as IggyClient;
use Iggy\ConsumerGroupMember;
use Iggy\Exception\IggyException;
use Iggy\Exception\NotFoundException;
use Iggy\GeoSources;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestDox;
use PHPUnit\Framework\TestCase;

final class ConsumerGroupsTest extends TestCase
{
    private const TOPIC = 'groups-topic';
    private const PARTITION_COUNT = 2;
    private const INVALID_CONFIGURATION = 2;
    private const ASSIGNMENT_WAIT_SECONDS = 10.0;

    private array $createdStreams = [];

    public static function transports(): array
    {
        return [
            'tcp' => ['tcp'],
            'quic' => ['quic'],
            'http' => ['http'],
            'websocket' => ['websocket'],
        ];
    }

    protected function tearDown(): void
    {
        if ($this->createdStreams !== []) {
            $client = new_client();
            foreach ($this->createdStreams as $stream) {
                cleanup_stream($client, $stream);
            }
        }

        parent::tearDown();
    }

    #[DataProvider('transports')]
    #[TestDox('A created consumer group reads back by id and by name until its delete on $transport')]
    public function testGivenCreatedGroupWhenReadingShouldReturnItUntilItsDelete(string $transport): void
    {
        $client = new_transport_client($transport);
        $streamId = $this->createStream($client);
        $name = unique_name('group');

        $created = $client->createConsumerGroup($streamId, self::TOPIC, $name);

        assert_same(
            [$name, self::PARTITION_COUNT, 0, []],
            [$created->name, $created->partitions_count, $created->members_count, $created->members],
        );
        self::assertEquals($created, $client->getConsumerGroup($streamId, self::TOPIC, $created->id));
        self::assertEquals($created, $client->getConsumerGroup($streamId, self::TOPIC, $name));
        $repeated = assert_throws(static fn () => $client->createConsumerGroup($streamId, self::TOPIC, $name), 'already exists');
        assert_instance_of(IggyException::class, $repeated);

        $client->deleteConsumerGroup($streamId, self::TOPIC, $name);

        assert_null($client->getConsumerGroup($streamId, self::TOPIC, $created->id));
        assert_null($client->getConsumerGroup($streamId, self::TOPIC, $name));
        assert_instance_of(
            NotFoundException::class,
            assert_throws(static fn () => $client->deleteConsumerGroup($streamId, self::TOPIC, $created->id)),
        );
    }

    #[TestDox('A geo consumer group refuses a topic that is not a geo topic and creates no group on it')]
    public function testGivenOrdinaryTopicWhenBuildingGeoConsumerGroupShouldRefuseIt(): void
    {
        $client = new_client();
        $streamId = $this->createStream($client);
        $name = unique_name('group');

        foreach ([null, GeoSources::Both, GeoSources::LocalOnly] as $sources) {
            $refused = assert_throws(static fn () => $client->geoConsumerGroup($name, $streamId, self::TOPIC, $sources));

            assert_instance_of(IggyException::class, $refused);
            assert_same(self::INVALID_CONFIGURATION, $refused->getCode());
        }
        assert_null($client->getConsumerGroup($streamId, self::TOPIC, $name));
    }

    #[TestDox('A geo consumer group refuses a discovery interval of zero')]
    public function testGivenZeroDiscoveryIntervalWhenBuildingGeoConsumerGroupShouldRefuseIt(): void
    {
        $client = new_client();

        assert_throws(
            static fn () => $client->geoConsumerGroup('billing', 'orders', 'payments', discovery_interval_micros: 0),
            'discovery_interval_micros',
        );
    }

    #[TestDox('HTTP refuses a group name of digits, which the server would read as the id of another group')]
    public function testGivenDigitNameWhenDeletingOverHttpShouldRefuseItAndKeepBothGroups(): void
    {
        $client = new_client();
        $streamId = $this->createStream($client);
        $first = $client->createConsumerGroup($streamId, self::TOPIC, unique_name('group'));
        $digits = $client->createConsumerGroup($streamId, self::TOPIC, (string) $first->id);

        $error = assert_throws(
            static fn () => new_transport_client('http')->deleteConsumerGroup($streamId, self::TOPIC, $digits->name),
            'as an id',
        );

        assert_same([IggyException::class, 0], [$error::class, $error->getCode()]);
        assert_same($first->name, $client->getConsumerGroup($streamId, self::TOPIC, $first->id)?->name);
        $client->deleteConsumerGroup($streamId, self::TOPIC, $digits->name);
        assert_null($client->getConsumerGroup($streamId, self::TOPIC, $digits->id));
        assert_same($first->name, $client->getConsumerGroup($streamId, self::TOPIC, $first->id)?->name);
    }

    #[TestDox('A consumer group lists its member with the partitions that the member reads')]
    public function testGivenMemberWhenReadingGroupShouldListItsPartitions(): void
    {
        $client = new_client();
        $streamId = $this->createStream($client);
        $group = $client->createConsumerGroup($streamId, self::TOPIC, unique_name('group'));
        $member = $client->consumerGroup($group->name, $streamId, self::TOPIC, create_consumer_group_if_not_exists: false);

        // The assignment can reach the member after the join.
        $members = read_until(
            static fn (): array => array_map(
                static fn (ConsumerGroupMember $member): array => [$member->partitions_count, $member->partitions],
                $client->getConsumerGroup($streamId, self::TOPIC, $group->id)->members,
            ),
            [[self::PARTITION_COUNT, [0, 1]]],
            self::ASSIGNMENT_WAIT_SECONDS,
        );
        $joined = $client->getConsumerGroup($streamId, self::TOPIC, $group->id);
        $member->shutdown();

        assert_same([[self::PARTITION_COUNT, [0, 1]]], $members);
        assert_same(1, $joined->members_count);
        assert_same(0, $client->getConsumerGroup($streamId, self::TOPIC, $group->id)->members_count);
    }

    private function createStream(IggyClient $client): int
    {
        $stream = $client->createStream(unique_name('groups-stream'));
        $this->createdStreams[] = $stream->id;
        $client->createTopic($stream->id, self::TOPIC, self::PARTITION_COUNT);

        return $stream->id;
    }
}
