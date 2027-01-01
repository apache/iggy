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

use Iggy\AutoCommit;
use Iggy\Client as IggyClient;
use Iggy\CommitAfter;
use Iggy\CommitPolicy;
use Iggy\ConsumerGroupMember;
use Iggy\Exception\IggyException;
use Iggy\Exception\NotFoundException;
use Iggy\GeoSources;
use Iggy\PollingStrategy;
use Iggy\PollOptions;
use Iggy\SendMessage;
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

    public function testGivenGeoIteratorProbeWhenSeekingOrClosingShouldNotDeliverStaleMessages(): void
    {
        $server = $this->startGeoServer();
        if ($server === null) {
            $this->markTestSkipped('no geo-capable iggy-server binary is available for this test');
        }
        try {
            $stream = unique_name('geo-iterator-stream');
            $topic = 'events';
            $admin = $this->createGeoTopic($server['address'], $stream, $topic);
            $admin->sendMessages($stream, $topic, 0, [new SendMessage('first'), new SendMessage('second'), new SendMessage('third')]);
            $group = unique_name('geo-iterator-group');
            $geo = $admin->geoConsumerGroup(
                $group,
                $stream,
                $topic,
                GeoSources::LocalOnly,
                polling_strategy: PollingStrategy::first(),
                poll_options: new PollOptions(commit: CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Processing))),
            );
            $iterator = $geo->iterMessages(micros(5));
            assert_true($iterator->valid());
            $first = $iterator->current();
            assert_same('first', $first->message->payload());
            $iterator->next();
            assert_true($iterator->valid());
            $geo->seek($first->origin, 0, PollingStrategy::offset(2));
            $iterator->rewind();
            assert_same('third', $iterator->current()?->message->payload());
            $iterator->next();
            $geo->seek($first->origin, 0, PollingStrategy::first());
            assert_true($iterator->valid());
            $iterator->next();
            assert_same('second', $iterator->current()?->message->payload());
            $iterator->next();
            assert_true($iterator->valid());
            $geo->shutdown();
            assert_null($iterator->current());
        } finally {
            $this->stopGeoServer($server);
        }
    }

    #[TestDox('Geo consumer shutdown() finishes after the time limit ends a failed read')]
    public function testGivenGeoConsumerWhenTimeLimitEndsAFailedReadThenShutdownShouldFinish(): void
    {
        $geoServer = $this->startGeoServer();
        if ($geoServer === null) {
            $this->markTestSkipped('no geo-capable iggy-server binary is available for this test');
        }

        $address = $geoServer['address'];
        $streamName = unique_name('geo-fatal-stream');
        $topicName = 'events';

        try {
            $admin = $this->createGeoTopic($address, $streamName, $topicName);

            $script = <<<'PHP'
<?php
declare(strict_types=1);

use Iggy\Client;

[, $address, $stream, $topic] = $argv;

$client = new Client($address);
$client->connect();
$client->loginUser('iggy', 'iggy');
$geo = $client->geoConsumerGroup(
    'geo-fatal-group',
    $stream,
    $topic,
    discovery_interval_micros: 100_000,
    polling_retry_interval_micros: 1_000,
);
$iterator = $geo->iterMessages(10_000_000);

register_shutdown_function(static function () use ($geo): void {
    echo "SHUTDOWN_START\n";
    flush();
    try {
        $geo->shutdown();
        echo "GEO_SHUTDOWN=OK\n";
    } catch (Throwable $error) {
        echo 'GEO_SHUTDOWN=ERR:' . $error::class . ':' . $error->getMessage() . "\n";
    }
});

set_time_limit(10);
echo "WAITING\n";
flush();

try {
    foreach ($iterator as $received) {
        echo 'GOT=' . $received->message->payload() . "\n";
    }
} catch (Throwable $error) {
    echo 'LOOP_THREW=' . $error::class . "\n";
}
PHP;

            $triggered = false;
            $waitingSince = null;
            $result = run_php_child(
                $script,
                [$address, $streamName, $topicName],
                6.0,
                [],
                static function (string $stdout, int $pid) use ($admin, $streamName, $topicName, &$triggered, &$waitingSince): void {
                    if ($triggered || !str_contains($stdout, 'WAITING')) {
                        return;
                    }
                    $waitingSince ??= microtime(true);
                    if (microtime(true) - $waitingSince < 0.15) {
                        return;
                    }
                    $triggered = true;
                    exec(sprintf('kill -PROF %d 2>/dev/null', $pid));
                    $admin->deleteTopic($streamName, $topicName);
                },
            );

            assert_true(!$result['timed_out'], "geo consumer child hung:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}");
            assert_true($triggered, "geo consumer child did not reach waiting state:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}");
            assert_true(
                str_contains($result['stderr'], 'Maximum execution time'),
                "expected time limit fatal error in stderr, got:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}",
            );
            assert_true(
                str_contains($result['stdout'], 'GEO_SHUTDOWN=OK'),
                "expected geo shutdown() to complete cleanly, got:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}",
            );
        } finally {
            $this->stopGeoServer($geoServer);
        }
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

    private function createGeoTopic(string $address, string $streamName, string $topicName): IggyClient
    {
        $admin = new IggyClient($address);
        $admin->connect();
        $admin->loginUser('iggy', 'iggy');
        $admin->createStream($streamName);
        $created = false;
        for ($attempt = 0; $attempt < 50; $attempt++) {
            try {
                $admin->createTopic($streamName, $topicName, 1, topic_type: 'geo');
                $created = true;
                break;
            } catch (Throwable) {
                usleep(100_000);
            }
        }
        assert_true($created, 'expected geo topic creation to succeed on the geo server');
        return $admin;
    }

    /**
     * Starts a disposable geo-enabled iggy-server on a free loopback port.
     *
     * @return ?array{process: resource, address: string, dir: string, pipes: array<int, resource>}
     */
    private function startGeoServer(): ?array
    {
        $repoRoot = dirname(__DIR__, 3);
        $candidates = [
            $repoRoot . '/target/debug/iggy-server',
            $repoRoot . '/target/release/iggy-server',
        ];
        $binary = null;
        foreach ($candidates as $candidate) {
            if (is_executable($candidate)) {
                $binary = $candidate;
                break;
            }
        }
        if ($binary === null) {
            return null;
        }

        $tcpPort = $this->reserveLoopbackPort();
        $httpPort = $this->reserveLoopbackPort();
        $dir = sys_get_temp_dir() . '/iggy-php-geo-' . bin2hex(random_bytes(4));
        mkdir($dir . '/data', 0o777, true);
        mkdir($dir . '/store', 0o777, true);

        $inherited = array_filter(getenv(), static fn (string $key): bool => !str_starts_with($key, 'IGGY_'), ARRAY_FILTER_USE_KEY);
        $env = array_merge($inherited, [
            'MIMALLOC_ALLOW_THP' => '0',
            'IGGY_PATH' => $dir . '/data',
            'IGGY_TCP_ADDRESS' => "127.0.0.1:{$tcpPort}",
            'IGGY_HTTP_ADDRESS' => "127.0.0.1:{$httpPort}",
            'IGGY_QUIC_ENABLED' => 'false',
            'IGGY_WEBSOCKET_ENABLED' => 'false',
            'IGGY_GEO_ORIGIN' => 'dc-a',
            'IGGY_TIERED_STORAGE_BACKEND' => 'fs',
            'IGGY_TIERED_STORAGE_PATH' => $dir . '/store',
            'IGGY_ROOT_USERNAME' => 'iggy',
            'IGGY_ROOT_PASSWORD' => 'iggy',
            'IGGY_ENCRYPTION_ENABLED' => 'false',
        ]);

        $descriptors = [
            0 => ['file', '/dev/null', 'r'],
            1 => ['file', $dir . '/server.log', 'a'],
            2 => ['file', $dir . '/server.log', 'a'],
        ];
        $process = proc_open([$binary], $descriptors, $pipes, $repoRoot, $env);
        if (!is_resource($process)) {
            $this->removeDir($dir);
            self::fail('failed to start the geo server');
        }

        $server = [
            'process' => $process,
            'address' => "127.0.0.1:{$tcpPort}",
            'dir' => $dir,
            'pipes' => $pipes,
        ];
        try {
            wait_for_server('127.0.0.1', $tcpPort, 20);
        } catch (Throwable $error) {
            $this->stopGeoServer($server);
            throw $error;
        }

        return $server;
    }

    /** @param array{process: resource, address: string, dir: string, pipes: array<int, resource>} $server */
    private function stopGeoServer(array $server): void
    {
        proc_terminate($server['process']);
        $deadline = microtime(true) + 5.0;
        while (proc_get_status($server['process'])['running'] && microtime(true) < $deadline) {
            usleep(20_000);
        }
        if (proc_get_status($server['process'])['running']) {
            proc_terminate($server['process'], 9);
        }
        proc_close($server['process']);
        $this->removeDir($server['dir']);
    }

    private function reserveLoopbackPort(): int
    {
        $socket = stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
        assert_true($socket !== false, "failed to reserve loopback port: {$errstr}");
        $name = stream_socket_get_name($socket, false);
        fclose($socket);
        $port = (int) substr((string) $name, strrpos((string) $name, ':') + 1);
        assert_true($port > 0, 'reserved port must be positive');

        return $port;
    }

    private function removeDir(string $dir): void
    {
        if (!is_dir($dir)) {
            return;
        }
        $iterator = new RecursiveIteratorIterator(
            new RecursiveDirectoryIterator($dir, FilesystemIterator::SKIP_DOTS),
            RecursiveIteratorIterator::CHILD_FIRST,
        );
        foreach ($iterator as $item) {
            if ($item->isDir()) {
                @rmdir($item->getPathname());
            } else {
                @unlink($item->getPathname());
            }
        }
        @rmdir($dir);
    }
}
