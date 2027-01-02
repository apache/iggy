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
use Iggy\CommitEvery;
use Iggy\CommitPolicy;
use Iggy\Exception\IggyException;
use Iggy\Exception\NotFoundException;
use Iggy\Exception\PendingOperationException;
use Iggy\Partition;
use Iggy\PolledMessages;
use Iggy\PollingStrategy;
use Iggy\PollOptions;
use Iggy\ReceiveMessage;
use Iggy\SendMessage;
use Iggy\SendMessagesResponse;
use PHPUnit\Framework\Attributes\TestDox;
use PHPUnit\Framework\TestCase;

final class IggySdkTest extends TestCase
{
    private const GET_ME_CODE = 20;
    private const CONSUMER_ID = 1;
    private const INVALID_COMMAND_CODE = 3;
    private const TRANSIENT_NOT_COMMITTED_CODE = 57;
    private const TRANSIENT_NOT_ACCEPTED_CODE = 58;
    private const HISTORY_UNAVAILABLE_CODE = 87;
    private const PARTITION_LANE_BLOCKED_CODE = 14009;
    private const FETCH_PROGRESS_UNCERTAIN_CODE = 14010;
    private const EMPTY_READ_TIMEOUT_MICROS = 100_000;
    private const DEADLINE_SECONDS = 10;
    private const UNCOUNTED_WAIT_SECONDS = 0.5;
    private const CONSUMER_BUSY = 'cannot run while consumeMessages() runs';

    #[TestDox('A connected client can ping the server')]
    public function testPing(): void
    {
        new_client()->ping();
        assert_true(true, 'ping completed without throwing');
    }

    #[TestDox('A client can ping the server before it signs in')]
    public function testPingBeforeSignIn(): void
    {
        $client = new IggyClient(server_address());
        $client->connect();
        $client->ping();
        assert_true(true, 'ping completed without throwing');
    }

    #[TestDox('The TCP constructor returns an IggyClient instance')]
    public function testClientNotNull(): void
    {
        assert_true(new_client() instanceof IggyClient);
    }

    #[TestDox('The TCP constructor treats an empty address as the default server address')]
    public function testEmptyClientAddressUsesDefault(): void
    {
        if (!in_array(server_host(), ['127.0.0.1', 'localhost'], true)) {
            $this->markTestSkipped('empty address defaults to localhost, but this run uses a remote test server');
        }

        $client = new IggyClient('');
        $client->connect();
        $client->loginUser(env_or_default('IGGY_ROOT_USERNAME', 'iggy'), env_or_default('IGGY_ROOT_PASSWORD', 'iggy'));
        $client->ping();

        assert_true($client instanceof IggyClient);
    }

    #[TestDox('A client created from a connection string can connect and ping')]
    public function testClientFromConnectionString(): void
    {
        $client = new_connection_string_client();
        $client->ping();

        assert_true($client instanceof IggyClient);
    }

    #[TestDox('Examples authenticate using literal environment credentials')]
    public function testExamplesAuthenticateWithLiteralEnvironmentCredentials(): void
    {
        require_once __DIR__ . '/../../../examples/php/src/common.php';

        $admin = new_client();
        $username = unique_name('php-example-user');
        $password = 'example % @:+= password';
        $userId = $admin->createUser($username, $password)->id;
        $keys = ['IGGY_CONNECTION_STRING', 'IGGY_HOST', 'IGGY_PORT', 'IGGY_USERNAME', 'IGGY_PASSWORD'];
        $previous = array_combine($keys, array_map('getenv', $keys));

        try {
            putenv('IGGY_CONNECTION_STRING');
            putenv('IGGY_HOST=' . server_host());
            putenv('IGGY_PORT=' . server_port());
            putenv('IGGY_USERNAME=' . $username);
            putenv('IGGY_PASSWORD=' . $password);

            $client = iggy_client();
            $identity = $client->sendBinaryRequest(self::GET_ME_CODE, '');
            assert_same($userId, unpack('VclientId/VuserId', $identity)['userId']);

            putenv('IGGY_PASSWORD=incorrect-password');
            assert_instance_of(
                \Iggy\Exception\AuthenticationException::class,
                assert_throws(static fn () => iggy_client()),
            );
        } finally {
            foreach ($previous as $key => $value) {
                putenv($value === false ? $key : $key . '=' . $value);
            }
            $admin->deleteUser($userId);
        }
    }

    #[TestDox('Connection strings construct clients for every transport before connecting')]
    public function testConnectionStringsConstructEveryTransport(): void
    {
        foreach ([
            'iggy+tcp://iggy:iggy@127.0.0.1:8090',
            'iggy+quic://iggy:iggy@127.0.0.1:8080',
            'iggy+http://iggy:iggy@127.0.0.1:3000',
            'iggy+ws://iggy:iggy@127.0.0.1:8092',
        ] as $connectionString) {
            assert_instance_of(IggyClient::class, IggyClient::fromConnectionString($connectionString));
        }
    }

    #[TestDox('A stream can be created and fetched by name')]
    public function testCreateAndGetStream(): void
    {
        $client = new_client();
        $streamName = unique_name('test-stream');

        try {
            $created = $client->createStream($streamName);
            $stream = $client->getStream($streamName);

            assert_not_null($stream);
            assert_same($streamName, $stream->name);
            assert_true($stream->id >= 0, 'expected non-negative stream id');
            self::assertEquals($stream, $created);

            $client->deleteStream($streamName);
            assert_null($client->getStream($streamName));
        } finally {
            cleanup_stream($client, $streamName);
        }
    }

    #[TestDox('A newly created stream reports no topics')]
    public function testNewStreamHasNoTopics(): void
    {
        $client = new_client();
        $streamName = unique_name('test-stream');

        try {
            $client->createStream($streamName);
            $stream = $client->getStream($streamName);

            assert_not_null($stream);
            assert_same($streamName, $stream->name);
            assert_true($stream->id >= 0, 'expected non-negative stream id');
            assert_same(0, $stream->topics_count);
        } finally {
            cleanup_stream($client, $streamName);
        }
    }

    #[TestDox('A topic can be created and fetched by name')]
    public function testCreateAndGetTopic(): void
    {
        $client = new_client();
        $streamName = unique_name('test-stream');
        $topicName = unique_name('test-topic');

        try {
            $client->createStream($streamName);
            $created = $client->createTopic($streamName, $topicName, 2, null, null, null, null);
            $topic = $client->getTopic($streamName, $topicName);

            assert_not_null($topic);
            assert_same($topicName, $topic->name);
            assert_true($topic->id >= 0, 'expected non-negative topic id');
            assert_same(2, $topic->partitions_count);
            assert_same([0, 1], array_map(static fn (Partition $partition): int => $partition->id, $topic->partitions));
            self::assertGreaterThan(0, $topic->created_at);
            foreach ($topic->partitions as $partition) {
                assert_same(0, $partition->messages_count, "partition {$partition->id}");
                assert_same($topic->created_at, $partition->created_at, "partition {$partition->id}");
            }
            assert_same(
                [$topic->id, $topic->name, $topic->created_at, $topic->partitions_count, $topic->options, $topic->derived_options],
                [$created->id, $created->name, $created->created_at, $created->partitions_count, $created->options, $created->derived_options],
            );
            [$listed] = $client->getStream($streamName)->topics;
            assert_same(
                [$topic->id, $topic->name, $topic->created_at, $topic->partitions_count, $topic->options, $topic->derived_options],
                [$listed->id, $listed->name, $listed->created_at, $listed->partitions_count, $listed->options, $listed->derived_options],
            );
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Streams and topics can be fetched with numeric PHP identifiers')]
    public function testNumericIdentifiers(): void
    {
        $client = new_client();
        $streamName = unique_name('numeric-stream');
        $topicName = unique_name('numeric-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $streamByName = $client->getStream($streamName);
            assert_not_null($streamByName);

            $streamById = $client->getStream($streamByName->id);
            assert_not_null($streamById);
            assert_same($streamName, $streamById->name);

            $topicByName = $client->getTopic($streamByName->id, $topicName);
            assert_not_null($topicByName);

            $topicById = $client->getTopic($streamByName->id, $topicByName->id);
            assert_not_null($topicById);
            assert_same($topicName, $topicById->name);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Digit-only PHP string identifiers are fetched by name')]
    public function testDigitOnlyStringIdentifiersAreNamed(): void
    {
        $client = new_client();
        $streamName = (string) random_int(2_000_000_000, 4_294_967_295);
        $topicName = (string) random_int(2_000_000_000, 4_294_967_295);

        try {
            create_stream_and_topic($client, $streamName, $topicName);

            $stream = $client->getStream($streamName);
            assert_not_null($stream);
            assert_same($streamName, $stream->name);

            $topic = $client->getTopic($streamName, $topicName);
            assert_not_null($topic);
            assert_same($topicName, $topic->name);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A topic created through the helper can be fetched')]
    public function testListTopicsViaGetTopic(): void
    {
        $client = new_client();
        $streamName = unique_name('test-stream');
        $topicName = unique_name('test-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $topic = $client->getTopic($streamName, $topicName);

            assert_not_null($topic);
            assert_same($topicName, $topic->name);
            assert_true($topic->id >= 0, 'expected non-negative topic id');
            assert_same(1, $topic->partitions_count);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Binary payloads round-trip through sendMessages and pollMessages')]
    public function testSendAndPollBinaryMessages(): void
    {
        $client = new_client();
        $streamName = unique_name('msg-stream');
        $topicName = unique_name('msg-topic');
        $partitionId = 0;
        $messages = array_map(
            static fn (int $i): string => random_bytes(16) . pack('C*', 0, $i, 255),
            range(1, 3),
        );

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $polled = $client->pollMessages(
                $streamName,
                $topicName,
                $partitionId,
                self::CONSUMER_ID,
                PollingStrategy::first(),
                new PollOptions(count: 10, commit: CommitPolicy::onRead()),
            )->messages;
            assert_count(count($messages), $polled);
            assert_same($messages, collect_payloads($polled));
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('sendMessages reports one commit confirmation per written partition')]
    public function testSendMessagesReportsCommitConfirmation(): void
    {
        $client = new_client();
        $streamName = unique_name('confirm-stream');
        $topicName = unique_name('confirm-topic');
        $partitionId = 0;

        try {
            create_stream_and_topic($client, $streamName, $topicName);

            $response = $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('confirm-first')]);
            assert_instance_of(SendMessagesResponse::class, $response);
            assert_count(1, $response->confirmations, 'a single-partition send commits in exactly one partition');
            assert_same($partitionId, $response->confirmations[0]->partition_id);

            // Offsets are per partition and start at 0, so the second send of
            // the same size must be confirmed one message later.
            $second = $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('confirm-second')]);
            assert_same(
                $response->confirmations[0]->base_offset + 1,
                $second->confirmations[0]->base_offset,
                'the confirmed offset must advance by the committed message count'
            );
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Received messages expose payload and metadata')]
    public function testMessageProperties(): void
    {
        $client = new_client();
        $streamName = unique_name('msg-stream');
        $topicName = unique_name('msg-topic');
        $partitionId = 0;
        $payload = unique_name('Property test');

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage($payload)]);

            $polled = $client->pollMessages(
                $streamName,
                $topicName,
                $partitionId,
                self::CONSUMER_ID,
                PollingStrategy::last(),
                new PollOptions(count: 1, commit: CommitPolicy::onRead()),
            )->messages;
            assert_count(1, $polled);

            $message = $polled[0];
            assert_same($payload, $message->payload());
            assert_true($message->offset() >= 0, 'expected non-negative offset');
            assert_true($message->id() !== '', 'expected message id');
            assert_true($message->timestamp() > 0, 'expected positive timestamp');
            assert_true(ctype_digit($message->checksum()), 'expected numeric checksum');
            assert_true($message->length() > 0, 'expected positive length');
            assert_same($partitionId, $message->partitionId());
            assert_same($partitionId, $message->checkpoint()->partition_id);
            assert_same($message->offset(), $message->checkpoint()->offset);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Polling strategies return the expected payloads and next advances stored offsets')]
    public function testPollingStrategies(): void
    {
        $client = new_client();
        $streamName = unique_name('poll-stream');
        $topicName = unique_name('poll-topic');
        $partitionId = 0;
        $messages = array_map(
            static fn (int $i): string => "Polling test {$i} - {$streamName}",
            range(0, 4),
        );

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $one = new PollOptions(count: 1);
            $firstMessages = $client->pollMessages($streamName, $topicName, $partitionId, self::CONSUMER_ID, PollingStrategy::first(), $one)->messages;
            assert_count(1, $firstMessages);
            assert_same([$messages[0]], collect_payloads($firstMessages));

            $lastMessages = $client->pollMessages($streamName, $topicName, $partitionId, self::CONSUMER_ID, PollingStrategy::last(), $one)->messages;
            assert_count(1, $lastMessages);
            assert_same([$messages[4]], collect_payloads($lastMessages));

            $offset = $firstMessages[0]->offset() + 2;
            $offsetMessages = $client->pollMessages(
                $streamName,
                $topicName,
                $partitionId,
                self::CONSUMER_ID,
                PollingStrategy::offset($offset),
                new PollOptions(count: 2),
            )->messages;
            assert_count(2, $offsetMessages);
            assert_same([$messages[2], $messages[3]], collect_payloads($offsetMessages));
            assert_same([$offset, $offset + 1], collect_offsets($offsetMessages));

            $storing = new PollOptions(count: 2, commit: CommitPolicy::onRead());
            $nextFirstBatch = $client->pollMessages($streamName, $topicName, $partitionId, self::CONSUMER_ID, PollingStrategy::next(), $storing)->messages;
            assert_count(2, $nextFirstBatch);
            assert_same([$messages[0], $messages[1]], collect_payloads($nextFirstBatch));

            $nextSecondBatch = $client->pollMessages($streamName, $topicName, $partitionId, self::CONSUMER_ID, PollingStrategy::next(), $storing)->messages;
            assert_count(2, $nextSecondBatch);
            assert_same([$messages[2], $messages[3]], collect_payloads($nextSecondBatch));

            $nextThirdBatch = $client->pollMessages($streamName, $topicName, $partitionId, self::CONSUMER_ID, PollingStrategy::next(), $storing)->messages;
            assert_count(1, $nextThirdBatch);
            assert_same([$messages[4]], collect_payloads($nextThirdBatch));
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A continuation reads after its batch, only in its partition and partition history')]
    public function testPollContinuesAfterTheBatch(): void
    {
        $client = new_client();
        $streamName = unique_name('continuation-stream');
        $topicName = unique_name('continuation-topic');
        $partitionId = 0;
        $messages = ['continuation-first', 'continuation-second'];
        $one = new PollOptions(count: 1);

        try {
            create_stream_and_topic($client, $streamName, $topicName, 2);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $first = $client->pollMessages($streamName, $topicName, $partitionId, self::CONSUMER_ID, PollingStrategy::first(), $one);
            assert_instance_of(PolledMessages::class, $first);
            assert_same($partitionId, $first->partition_id);
            assert_same(1, $first->count);
            assert_same(count($messages) - 1, $first->current_offset);
            assert_same($first->messages[0]->offset(), $first->checkpoint()->offset);
            assert_null($first->checkpointAt(1));

            $continued = $client->pollMessages($streamName, $topicName, $partitionId, self::CONSUMER_ID, $first->continuation(), $one);
            assert_same([$messages[1]], collect_payloads($continued->messages));

            $otherPartition = assert_throws(
                static fn () => $client->pollMessages($streamName, $topicName, $partitionId + 1, self::CONSUMER_ID, $first->continuation(), $one),
            );
            assert_same(self::INVALID_COMMAND_CODE, $otherPartition->getCode());

            $client->deleteTopic($streamName, $topicName);
            $client->createTopic($streamName, $topicName, 2, null, null, null, null);
            $recreated = assert_throws(
                static fn () => $client->pollMessages($streamName, $topicName, $partitionId, self::CONSUMER_ID, $first->continuation(), $one),
                'partition history is no longer available',
            );
            assert_same(self::HISTORY_UNAVAILABLE_CODE, $recreated->getCode());
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('An on read reader close moves the offset back to its last delivered message')]
    public function testOnReadReaderCloseMovesTheOffsetBackAndASecondSessionResumes(): void
    {
        $client = new_client();
        $streamName = unique_name('on-read-close-stream');
        $topicName = unique_name('on-read-close-topic');
        $onRead = new PollOptions(count: 4, commit: CommitPolicy::onRead());

        try {
            create_stream_and_topic($client, $streamName, $topicName, 1);
            $client->sendMessages(
                $streamName,
                $topicName,
                0,
                array_map(static fn (int $index): SendMessage => new SendMessage("on-read-{$index}"), range(0, 9)),
            );

            $reader = $client->reader($streamName, $topicName, self::CONSUMER_ID, [0], PollingStrategy::offset(0), $onRead);
            $batch = $reader->next(micros(self::DEADLINE_SECONDS));
            assert_not_null($batch);
            assert_same([0, 1, 2, 3], collect_offsets($batch->messages));
            $reader->close();
            assert_same(3, $client->getConsumerOffset($streamName, $topicName, self::CONSUMER_ID, 0)?->stored_offset);

            $secondSession = new_client();
            $resumed = $secondSession->reader($streamName, $topicName, self::CONSUMER_ID, [0], null, $onRead);
            $next = $resumed->next(micros(self::DEADLINE_SECONDS));
            assert_not_null($next);
            assert_same([4, 5, 6, 7], collect_offsets($next->messages));
            $resumed->close();
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A poll started in the background returns the message that arrives while it is parked')]
    public function testPendingPollReturnsTheBatchOfAParkedPollWhenAMessageArrives(): void
    {
        $client = new_client();
        $streamName = unique_name('pending-stream');
        $topicName = unique_name('pending-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName, 1);
            // A parked poll holds its connection, so it runs on a client of its own.
            $poller = new_client();
            $poll = $poller->startPollMessages(
                $streamName,
                $topicName,
                0,
                self::CONSUMER_ID,
                PollingStrategy::offset(0),
                new PollOptions(max_wait_micros: micros(self::DEADLINE_SECONDS)),
            );

            assert_null($poll->wait(self::EMPTY_READ_TIMEOUT_MICROS));
            $client->sendMessages($streamName, $topicName, 0, [new SendMessage('wake-up')]);
            $batch = $poll->wait(micros(self::DEADLINE_SECONDS));
            assert_instance_of(PolledMessages::class, $batch);
            assert_same(['wake-up'], collect_payloads($batch->messages));
            assert_throws(static fn () => $poll->wait(self::EMPTY_READ_TIMEOUT_MICROS), 'the poll already ended');
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A cancelled parked poll that commits on read stores no offset')]
    public function testCancelledPendingPollThatCommitsOnReadStoresNoOffset(): void
    {
        $client = new_client();
        $streamName = unique_name('cancel-stream');
        $topicName = unique_name('cancel-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName, 1);
            $client->sendMessages($streamName, $topicName, 0, [new SendMessage('unseen')]);
            $poll = $client->startPollMessages(
                $streamName,
                $topicName,
                0,
                self::CONSUMER_ID,
                PollingStrategy::next(),
                new PollOptions(max_wait_micros: micros(1), min_count: 2, commit: CommitPolicy::onRead()),
            );

            assert_null($poll->wait(self::EMPTY_READ_TIMEOUT_MICROS));
            $poll->cancel();
            $poll->cancel();
            assert_throws(static fn () => $poll->wait(self::EMPTY_READ_TIMEOUT_MICROS), 'the poll already ended');

            // Past the max wait, after which an uncancelled poll would have stored its offset.
            sleep(2);
            assert_null($client->getConsumerOffset($streamName, $topicName, self::CONSUMER_ID, 0));
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Cancelling a finished background poll keeps its batch or uncertain error for one later wait()')]
    public function testCancelledFinishedPendingPollPreservesBatchAndUncertainErrorForWait(): void
    {
        $client = new_client();
        $streamName = unique_name('cancel-finished-stream');
        $topicName = unique_name('cancel-finished-topic');
        $uncertainStream = unique_name('cancel-uncertain-stream');
        $uncertainTopic = unique_name('cancel-uncertain-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName, 1);
            $client->sendMessages(
                $streamName,
                $topicName,
                0,
                [new SendMessage('finished-before-cancel'), new SendMessage('second-message')],
            );
            $poller = new_client();
            $poll = $poller->startPollMessages(
                $streamName,
                $topicName,
                0,
                self::CONSUMER_ID,
                PollingStrategy::next(),
                new PollOptions(count: 1, commit: CommitPolicy::onRead()),
            );

            $stored = read_until(
                static fn (): ?int => $client->getConsumerOffset($streamName, $topicName, self::CONSUMER_ID, 0)?->stored_offset,
                0,
                5.0,
            );
            assert_same(0, $stored, 'expected committing background poll to finish and store offset 0');

            $poll->cancel();
            $poll->cancel();
            $batch = $poll->wait(micros(self::DEADLINE_SECONDS));
            assert_instance_of(PolledMessages::class, $batch);
            assert_same(['finished-before-cancel'], collect_payloads($batch->messages));
            assert_throws(static fn () => $poll->wait(self::EMPTY_READ_TIMEOUT_MICROS), 'the poll already ended');

            // A committing poll whose disconnect already produced FetchProgressUncertain keeps
            // that error (with its operation_id) across cancel() so the caller can abandon it.
            create_stream_and_topic($client, $uncertainStream, $uncertainTopic, 1);
            $owner = new_client();
            $owner->pollMessages($uncertainStream, $uncertainTopic, 0, self::CONSUMER_ID, PollingStrategy::next());
            $lostPoll = $owner->startPollMessages(
                $uncertainStream,
                $uncertainTopic,
                0,
                self::CONSUMER_ID,
                PollingStrategy::next(),
                new PollOptions(max_wait_micros: micros(self::DEADLINE_SECONDS), commit: CommitPolicy::onRead()),
            );
            assert_null($lostPoll->wait(self::EMPTY_READ_TIMEOUT_MICROS));
            $owner->disconnect();
            $lostPoll->cancel();
            $lost = assert_throws(static fn () => $lostPoll->wait(micros(self::DEADLINE_SECONDS)));
            assert_instance_of(PendingOperationException::class, $lost, $lost->getMessage());
            assert_same(self::FETCH_PROGRESS_UNCERTAIN_CODE, $lost->getCode());
            assert_same('fetch_progress_uncertain', $lost->kind);
            assert_true($lost->operation_id !== '', 'expected non-empty operation_id to abandon');
            $owner->abandonOperation($lost->operation_id);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
            cleanup_stream_with_topics($client, $uncertainStream, [$uncertainTopic]);
        }
    }

    #[TestDox('A committing poll cut off by a disconnect blocks its partition until its operation is abandoned')]
    public function testCommittingPollLostToADisconnectBlocksItsPartitionUntilAbandoned(): void
    {
        $client = new_client();
        $streamName = unique_name('lost-stream');
        $topicName = unique_name('lost-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName, 1);
            // A parked poll holds its connection, so it runs on a client of its own.
            $owner = new_client();
            // A fetch that is still in the client at the disconnect fails with Unauthenticated. The
            // route lookup of a new partition can retry for longer than the wait below, so a plain
            // poll routes the partition first.
            $owner->pollMessages($streamName, $topicName, 0, self::CONSUMER_ID, PollingStrategy::next());
            $poll = $owner->startPollMessages(
                $streamName,
                $topicName,
                0,
                self::CONSUMER_ID,
                PollingStrategy::next(),
                new PollOptions(max_wait_micros: micros(self::DEADLINE_SECONDS), commit: CommitPolicy::onRead()),
            );
            assert_null($poll->wait(self::EMPTY_READ_TIMEOUT_MICROS));

            $owner->disconnect();
            $lost = assert_throws(static fn () => $poll->wait(micros(self::DEADLINE_SECONDS)));
            assert_instance_of(PendingOperationException::class, $lost, $lost->getMessage());
            assert_same(self::FETCH_PROGRESS_UNCERTAIN_CODE, $lost->getCode());
            assert_same('fetch_progress_uncertain', $lost->kind);

            $owner->connect();
            $owner->loginUser(env_or_default('IGGY_ROOT_USERNAME', 'iggy'), env_or_default('IGGY_ROOT_PASSWORD', 'iggy'));
            $pollNext = static fn (): PolledMessages => $owner->pollMessages(
                $streamName,
                $topicName,
                0,
                self::CONSUMER_ID,
                PollingStrategy::next(),
                new PollOptions(count: 1, commit: CommitPolicy::onRead()),
            );
            $blocked = assert_throws($pollNext);
            assert_instance_of(PendingOperationException::class, $blocked, $blocked->getMessage());
            assert_same(self::PARTITION_LANE_BLOCKED_CODE, $blocked->getCode());
            assert_same('lane_blocked', $blocked->kind);
            assert_same(0, $blocked->partition_id);
            assert_same($lost->operation_id, $blocked->operation_id);

            $owner->abandonOperation($lost->operation_id);
            $client->sendMessages($streamName, $topicName, 0, [new SendMessage('after')]);
            assert_same(['after'], collect_payloads($pollNext()->messages));
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Creating the same stream twice raises an error')]
    public function testDuplicateStreamCreation(): void
    {
        $client = new_client();
        $streamName = unique_name('duplicate-test');

        try {
            $client->createStream($streamName);
            assert_throws(static fn () => $client->createStream($streamName), 'already exists');
        } finally {
            cleanup_stream($client, $streamName);
        }
    }

    #[TestDox('Fetching a missing stream returns null')]
    public function testGetNonexistentStream(): void
    {
        $stream = new_client()->getStream(unique_name('nonexistent'));

        assert_null($stream);
    }

    #[TestDox('Creating a topic in a missing stream raises an error')]
    public function testCreateTopicInNonexistentStream(): void
    {
        $client = new_client();

        assert_throws(
            static fn () => $client->createTopic(unique_name('nonexistent'), 'test-topic', 1, null, null, null, null),
        );
    }

    #[TestDox('Consumer group metadata exposes name, stream, topic, partition, and empty offsets')]
    public function testConsumerGroupMeta(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-consumer');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $consumer = $client->consumerGroup(
                $consumerName,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                poll_options: new PollOptions(max_wait_micros: micros(1), commit: CommitPolicy::auto(new AutoCommit(micros(5), after: CommitAfter::Delivery))),
            );

            assert_same($consumerName, $consumer->name());
            assert_same($streamName, $consumer->stream());
            assert_same($topicName, $consumer->topic());
            assert_same(0, $consumer->partitionId());
            assert_null($consumer->getLastConsumedOffset($partitionId));
            assert_null($consumer->getLastStoredOffset($partitionId));
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Consumers read a stream and a topic by numeric id and by a name of digits only')]
    public function testConsumersTakeNumericIdsAndDigitOnlyNames(): void
    {
        $client = new_client();
        $streamName = (string) random_int(2_000_000_000, 4_294_967_295);
        $topicName = (string) random_int(2_000_000_000, 4_294_967_295);
        $partitionId = 0;

        try {
            $stream = $client->createStream($streamName);
            $topic = $client->createTopic($streamName, $topicName, 1);
            $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('by identifier')]);

            foreach ([[$stream->id, $topic->id], [$streamName, $topicName]] as [$streamId, $topicId]) {
                foreach ([
                    $client->consumer(unique_name('consumer'), $streamId, $topicId, [$partitionId], PollingStrategy::first()),
                    $client->consumerGroup(unique_name('group'), $streamId, $topicId, PollingStrategy::first()),
                ] as $consumer) {
                    $payloads = [];
                    $consumer->consumeMessages(
                        static function (ReceiveMessage $message) use (&$payloads): void {
                            $payloads[] = $message->payload();
                        },
                        1,
                        micros(self::DEADLINE_SECONDS),
                    );
                    $consumer->shutdown();

                    assert_same(['by identifier'], $payloads);
                    assert_same([(string) $streamId, (string) $topicId], [$consumer->stream(), $consumer->topic()]);
                }
            }
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Consumer group rejects zero duration options before initialization')]
    public function testConsumerGroupRejectsZeroDurationOptions(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-consumer');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName);

            assert_throws(
                static fn () => new AutoCommit(0),
                'interval_micros',
            );

            assert_throws(
                static fn () => new AutoCommit(0, CommitEvery::batch()),
                'interval_micros',
            );

            assert_throws(
                static fn () => $client->consumerGroup(
                    $consumerName,
                    $streamName,
                    $topicName,
                    PollingStrategy::next(),
                    polling_retry_interval_micros: 0,
                ),
                'polling_retry_interval_micros',
            );

            assert_throws(
                static fn () => $client->consumerGroup(
                    $consumerName,
                    $streamName,
                    $topicName,
                    PollingStrategy::next(),
                    init_retries: 0,
                    init_retry_interval_micros: 0,
                ),
                'init_retry_interval_micros',
            );
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Consumer offsets require an explicit partition before any message is polled')]
    public function testConsumerOffsetCurrentPartitionRequiresPriorPoll(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-consumer');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $consumer = $client->consumerGroup($consumerName, $streamName, $topicName, PollingStrategy::next());

            assert_throws(static fn () => $consumer->storeOffset(0, null), 'partition_id');
            assert_throws(static fn () => $consumer->deleteOffset(null), 'partition_id');
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A consumer group callback receives messages in order')]
    public function testConsumeMessages(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-consumer');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;
        $messages = array_map(
            static fn (int $i): string => "Consumer group test {$i} - {$streamName}",
            range(0, 4),
        );

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $consumer = $client->consumerGroup(
                $consumerName,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                new PollOptions(
                    count: 10,
                    max_wait_micros: micros(1),
                    commit: CommitPolicy::auto(new AutoCommit(micros(5), after: CommitAfter::Delivery)),
                ),
            );
            $received = [];
            $count = $consumer->consumeMessages(
                static function (ReceiveMessage $message) use (&$received): void {
                    $received[] = $message->payload();
                },
                count($messages),
            );

            assert_same(count($messages), $count);
            assert_same($messages, $received);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A consumer group iterator yields messages in order')]
    public function testIterMessages(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-iterator');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;
        $messages = array_map(
            static fn (int $i): string => "Consumer iterator test {$i} - {$streamName}",
            range(0, 4),
        );

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $consumer = $client->consumerGroup(
                $consumerName,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                poll_options: new PollOptions(max_wait_micros: micros(1), commit: CommitPolicy::auto(new AutoCommit(micros(5), after: CommitAfter::Delivery))),
            );
            $iterator = $consumer->iterMessages();
            $received = [];
            $keys = [];

            assert_instance_of(Iterator::class, $iterator);

            foreach ($iterator as $key => $message) {
                $keys[] = $key;
                $received[] = $message->payload();

                if (count($received) === count($messages)) {
                    break;
                }
            }

            assert_same(range(0, count($messages) - 1), $keys);
            assert_same($messages, $received);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A new foreach over a message iterator reads on after the message it yielded last')]
    public function testIteratorResumesAfterTheLastYieldedMessage(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-resume');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;
        $messages = ['resume-first', 'resume-second'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $consumer = $client->consumerGroup($consumerName, $streamName, $topicName, PollingStrategy::next());
            $iterator = $consumer->iterMessages();
            $received = [];
            foreach ($iterator as $key => $message) {
                $received[$key] = $message->payload();
                break;
            }
            foreach ($iterator as $key => $message) {
                $received[$key] = $message->payload();
                break;
            }

            assert_same($messages, $received);
            $consumer->shutdown();
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('LimitIterator does not skip unread messages across consecutive batches')]
    public function testLimitIteratorDoesNotSkipMessagesAcrossBatches(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-limit-iter');
        $streamName = unique_name('consumer-limit-stream');
        $topicName = unique_name('consumer-limit-topic');
        $partitionId = 0;
        $messages = ['limit-0', 'limit-1', 'limit-2', 'limit-3', 'limit-4', 'limit-5'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $consumer = $client->consumerGroup(
                $consumerName,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                new PollOptions(
                    max_wait_micros: micros(1),
                    commit: CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Processing)),
                ),
            );
            $iterator = $consumer->iterMessages();
            $received = [];
            foreach (new LimitIterator($iterator, 0, 2) as $message) {
                $received[] = $message->payload();
            }
            foreach (new LimitIterator($iterator, 0, 2) as $message) {
                $received[] = $message->payload();
            }
            unset($iterator, $consumer);
            assert_same(array_slice($messages, 0, 4), $received);
            assert_same(3, $client->getConsumerOffset($streamName, $topicName, $consumerName, $partitionId, true)?->stored_offset);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Calling next() or valid() before the first foreach does not skip the first message')]
    public function testNextOrValidBeforeFirstForeachDoesNotSkipFirstMessage(): void
    {
        $client = new_client();
        $streamName = unique_name('consumer-next-before-stream');
        $topicName = unique_name('consumer-next-before-topic');
        $partitionId = 0;
        $messages = ['first-0', 'first-1', 'first-2'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $groupNext = unique_name('group-next-before');
            $consumer = $client->consumerGroup(
                $groupNext,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                new PollOptions(
                    max_wait_micros: micros(1),
                    commit: CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Processing)),
                ),
            );
            $iterator = $consumer->iterMessages();
            $iterator->next();
            $seenAfterNext = [];
            foreach ($iterator as $message) {
                $seenAfterNext[] = $message->payload();
                break;
            }
            $consumer->shutdown();
            assert_same(['first-0'], $seenAfterNext);
            assert_same(0, $client->getConsumerOffset($streamName, $topicName, $groupNext, $partitionId, true)?->stored_offset);

            $groupValid = unique_name('group-valid-before');
            $consumer2 = $client->consumerGroup($groupValid, $streamName, $topicName, PollingStrategy::first());
            $iterator2 = $consumer2->iterMessages();
            assert_true($iterator2->valid(), 'valid() must lazily read the first message');
            $seenAfterValid = [];
            foreach ($iterator2 as $message) {
                $seenAfterValid[] = $message->payload();
                break;
            }
            $consumer2->shutdown();
            assert_same(['first-0'], $seenAfterValid);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    public function testIteratorAdvancesPastProbedMessagesWithoutCallingCurrent(): void
    {
        $client = new_client();
        $stream = unique_name('skip-stream');
        $topic = unique_name('skip-topic');
        $group = unique_name('skip-group');
        try {
            create_stream_and_topic($client, $stream, $topic);
            $client->sendMessages($stream, $topic, 0, [new SendMessage('first'), new SendMessage('second'), new SendMessage('third')]);
            $consumer = $client->consumerGroup($group, $stream, $topic, PollingStrategy::first(),
                new PollOptions(commit: CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Processing))));
            $iterator = $consumer->iterMessages(micros(2));
            $limited = new LimitIterator($iterator, 1, 1);
            assert_same(['second'], collect_payloads(iterator_to_array($limited, false)));
            assert_same(2, $iterator->key());

            $calls = 0;
            iterator_apply($iterator, static function () use (&$calls): bool {
                return ++$calls < 2;
            });
            assert_same(1, $calls);
            assert_same(3, $iterator->key());

            $client->sendMessages($stream, $topic, 0, [new SendMessage('fourth')]);
            assert_same(1, iterator_count($iterator));
            assert_same(4, $iterator->key());
            unset($limited, $iterator, $consumer);
            assert_same(3, $client->getConsumerOffset($stream, $topic, $group, 0, true)?->stored_offset);
        } finally {
            cleanup_stream_with_topics($client, $stream, [$topic]);
        }
    }

    public function testIteratorProbeDoesNotDeliverOrCommitAnUnseenMessage(): void
    {
        $client = new_client();
        $stream = unique_name('probe-stream');
        $topic = unique_name('probe-topic');
        try {
            create_stream_and_topic($client, $stream, $topic);
            $client->sendMessages($stream, $topic, 0, [new SendMessage('first'), new SendMessage('second')]);
            foreach ([
                CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Processing)),
                CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Delivery)),
                CommitPolicy::onRead(),
            ] as $policy) {
                $group = unique_name('probe-group');
                $consumer = $client->consumerGroup($group, $stream, $topic, PollingStrategy::first(), new PollOptions(commit: $policy));
                $iterator = $consumer->iterMessages(micros(5));
                assert_true($iterator->valid());
                assert_null($consumer->getLastConsumedOffset(0));
                $consumer->shutdown();
                assert_null($iterator->current());
                assert_null($client->getConsumerOffset($stream, $topic, $group, 0, true)?->stored_offset);
            }
        } finally {
            cleanup_stream_with_topics($client, $stream, [$topic]);
        }
    }

    public function testIdleIteratorStopsRequestingCommittingReadsUntilTheNextWait(): void
    {
        $client = new_client();
        $stream = unique_name('idle-stream');
        $topic = unique_name('idle-topic');
        $group = unique_name('idle-group');
        try {
            create_stream_and_topic($client, $stream, $topic);
            $consumer = $client->consumerGroup($group, $stream, $topic, PollingStrategy::first(),
                new PollOptions(max_wait_micros: 50_000, commit: CommitPolicy::onRead()));
            $iterator = $consumer->iterMessages(self::EMPTY_READ_TIMEOUT_MICROS);
            assert_same(false, $iterator->valid());
            usleep(250_000);
            $client->sendMessages($stream, $topic, 0, [new SendMessage('after-timeout')]);
            $stored = static fn (): ?int => $client->getConsumerOffset($stream, $topic, $group, 0, true)?->stored_offset;
            assert_null(read_until($stored, 0, self::UNCOUNTED_WAIT_SECONDS));
            assert_same('after-timeout', $consumer->iterMessages(micros(5))->current()?->payload());
            $consumer->shutdown();
            assert_same(0, $stored());
        } finally {
            cleanup_stream_with_topics($client, $stream, [$topic]);
        }
    }

    public function testIteratorProbeTracksSeekAndSharedProgress(): void
    {
        $client = new_client();
        $stream = unique_name('seek-stream');
        $topic = unique_name('seek-topic');
        try {
            create_stream_and_topic($client, $stream, $topic);
            $client->sendMessages($stream, $topic, 0, [new SendMessage('first'), new SendMessage('second'), new SendMessage('third')]);
            $group = unique_name('seek-group');
            $consumer = $client->consumerGroup($group, $stream, $topic, PollingStrategy::first(),
                new PollOptions(commit: CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Processing))));
            $first = $consumer->iterMessages(micros(5));
            $other = $consumer->iterMessages(micros(5));
            assert_true($first->valid());
            $consumer->seek(0, PollingStrategy::offset(1));
            $first->rewind();
            assert_same('second', $first->current()?->payload());
            assert_same('third', $other->current()?->payload());
            $first->next();
            unset($first, $other, $consumer);
            assert_same(1, $client->getConsumerOffset($stream, $topic, $group, 0, true)?->stored_offset);
        } finally {
            cleanup_stream_with_topics($client, $stream, [$topic]);
        }
    }

    #[TestDox('A message iterator whose read threw holds no message from before the failure')]
    public function testIteratorHoldsNoMessageAfterAFailedRead(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-failed-read');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('failed-read')]);

            $consumer = $client->consumerGroup($consumerName, $streamName, $topicName, PollingStrategy::first());
            $iterator = $consumer->iterMessages();
            $iterator->rewind();
            assert_same('failed-read', $iterator->current()?->payload());
            $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('callback-trigger')]);
            $heldAfterFailure = 'not called';
            // The run holds the consumer, so a lazy read of the iterator in its callback throws.
            $consumer->consumeMessages(
                static function (ReceiveMessage $message) use ($iterator, &$heldAfterFailure): void {
                    $iterator->next();
                    assert_throws(static fn () => $iterator->valid(), 'iterMessages() ' . self::CONSUMER_BUSY);
                    assert_same(false, $iterator->valid());
                    $heldAfterFailure = $iterator->current()?->payload();
                },
                1,
            );

            assert_null($heldAfterFailure);
            $consumer->shutdown();
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('An SDK call in a shutdown function still works after the time limit ends a failed read')]
    public function testPingWorksInShutdownFunctionAfterTimeLimitEndsAFailedRead(): void
    {
        $client = new_client();
        $streamName = unique_name('fatal-runtime-stream');
        $topicName = unique_name('fatal-runtime-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $script = <<<'PHP'
<?php
declare(strict_types=1);

use Iggy\Client;
use Iggy\PollOptions;
use Iggy\PollingStrategy;

[, $address, $username, $password, $stream, $topic] = $argv;

$client = new Client($address);
$client->connect();
$client->loginUser($username, $password);
$consumer = $client->consumer(
    'fatal-runtime',
    $stream,
    $topic,
    [0],
    PollingStrategy::first(),
    new PollOptions(max_wait_micros: 100_000),
    polling_retry_interval_micros: 1_000,
);
$iterator = $consumer->iterMessages(10_000_000);

register_shutdown_function(static function () use ($client): void {
    try {
        $client->ping();
        echo "AFTER_FATAL_PING=OK\n";
    } catch (Throwable $error) {
        echo 'AFTER_FATAL_PING=ERR:' . $error::class . ':' . $error->getMessage() . "\n";
    }
});

set_time_limit(10);
echo "WAITING\n";
flush();

try {
    foreach ($iterator as $message) {
        echo 'GOT=' . $message->payload() . "\n";
    }
    echo "LOOP_RETURNED\n";
} catch (Throwable $error) {
    echo 'LOOP_THREW=' . $error::class . "\n";
}
PHP;

            $triggered = false;
            $waitingSince = null;
            $result = run_php_child(
                $script,
                [
                    server_address(),
                    env_or_default('IGGY_ROOT_USERNAME', 'iggy'),
                    env_or_default('IGGY_ROOT_PASSWORD', 'iggy'),
                    $streamName,
                    $topicName,
                ],
                15.0,
                [],
                static function (string $stdout, int $pid) use ($client, $streamName, $topicName, &$triggered, &$waitingSince): void {
                    if ($triggered || !str_contains($stdout, 'WAITING')) {
                        return;
                    }
                    $waitingSince ??= microtime(true);
                    if (microtime(true) - $waitingSince < 0.15) {
                        return;
                    }
                    $triggered = true;
                    exec(sprintf('kill -PROF %d 2>/dev/null', $pid));
                    $client->deleteTopic($streamName, $topicName);
                },
            );

            assert_true(!$result['timed_out'], "child timed out:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}");
            assert_true($triggered, "child did not reach waiting state:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}");
            assert_true(
                str_contains($result['stderr'], 'Maximum execution time'),
                "expected time limit fatal error in stderr, got:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}",
            );
            assert_true(
                str_contains($result['stdout'], 'AFTER_FATAL_PING=OK'),
                "expected ping() to succeed after fatal error, got:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}",
            );
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A consumer commits the checkpoint of a message after it consumed later messages')]
    public function testConsumerCommitsTheDeliveredCheckpoint(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-position');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;
        $messages = ['position-first', 'position-second'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $consumer = $client->consumerGroup(
                $consumerName,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                polling_retry_interval_micros: micros(1),
            );
            $received = [];
            $consumer->consumeMessages(
                static function (ReceiveMessage $message) use (&$received): void {
                    $received[] = $message;
                },
                count($messages),
            );
            assert_count(count($messages), $received);

            $first = $received[0];
            $checkpoint = $first->checkpoint();
            assert_same($first->partitionId(), $checkpoint->partition_id);
            assert_same($first->offset(), $checkpoint->offset);
            $consumer->commit($checkpoint);

            assert_same($first->offset(), $consumer->getLastStoredOffset($first->partitionId()));
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('Consumer group consumeMessages requires a finite limit')]
    public function testConsumeMessagesRequiresLimit(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-consumer');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $consumer = $client->consumerGroup($consumerName, $streamName, $topicName, PollingStrategy::next());

            assert_throws(static fn () => $consumer->consumeMessages(static fn (ReceiveMessage $message): null => null, null));
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A consumer reads again from a sought offset and delivers nothing after shutdown')]
    public function testConsumerSeeksAndShutsDown(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-seek');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;
        $messages = ['seek-first', 'seek-second', 'seek-third'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $consumer = $client->consumerGroup($consumerName, $streamName, $topicName, PollingStrategy::next());
            $received = [];
            $collect = static function (ReceiveMessage $message) use (&$received): void {
                $received[] = $message->payload();
            };
            assert_same(count($messages), $consumer->consumeMessages($collect, count($messages)));

            $consumer->seek($partitionId, PollingStrategy::offset(1));
            assert_same(2, $consumer->consumeMessages($collect, 2));
            assert_same([...$messages, $messages[1], $messages[2]], $received);

            $consumer->shutdown();
            $consumer->shutdown();
            assert_same(0, $consumer->consumeMessages($collect, 1));
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A consumer destroyed without shutdown() stores its counted offsets and leaves its group without counting an uncounted message')]
    public function testConsumerDestroyedWithoutShutdownStoresCountedOffsetsAndLeavesGroup(): void
    {
        $client = new_client();
        $streamName = unique_name('consumer-drop-stream');
        $topicName = unique_name('consumer-drop-topic');
        $groupProcessed = unique_name('consumer-drop-group');
        $groupFailed = unique_name('consumer-drop-failed');
        $partitionId = 0;

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $messages = array_map(
                static fn (int $index): SendMessage => new SendMessage("drop-{$index}"),
                range(0, 9),
            );
            $client->sendMessages($streamName, $topicName, $partitionId, $messages);

            $consumer = $client->consumerGroup(
                $groupProcessed,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                new PollOptions(
                    max_wait_micros: micros(1),
                    commit: CommitPolicy::auto(new AutoCommit(every: CommitEvery::messages(5))),
                ),
            );
            $seen = [];
            $consumer->consumeMessages(
                static function (ReceiveMessage $message) use (&$seen): void {
                    $seen[] = $message->offset();
                },
                5,
                micros(self::DEADLINE_SECONDS),
            );
            assert_same([0, 1, 2, 3, 4], $seen);
            unset($consumer);

            assert_same(
                4,
                $client->getConsumerOffset($streamName, $topicName, $groupProcessed, $partitionId, true)?->stored_offset,
            );
            assert_same(0, $client->getConsumerGroup($streamName, $topicName, $groupProcessed)?->members_count);

            // Xdebug in develop mode keeps the local variables of each frame that an exception leaves. The consumer is
            // in a property of $failed, so unset() still drops its last reference.
            $failed = new stdClass();
            $failed->consumer = $client->consumerGroup(
                $groupFailed,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                new PollOptions(
                    max_wait_micros: micros(1),
                    commit: CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Processing)),
                ),
            );
            try {
                $failed->consumer->consumeMessages(
                    static function (ReceiveMessage $message): void {
                        if ($message->offset() === 2) {
                            throw new RuntimeException('stop on offset 2');
                        }
                    },
                    5,
                    micros(self::DEADLINE_SECONDS),
                );
                self::fail('Expected the callback to throw on offset 2');
            } catch (RuntimeException $error) {
                assert_same('stop on offset 2', $error->getMessage());
            }
            $reference = WeakReference::create($failed->consumer);
            unset($failed->consumer);
            assert_null($reference->get(), 'The failed consumer must be destroyed before checking its offset');

            assert_same(
                1,
                $client->getConsumerOffset($streamName, $topicName, $groupFailed, $partitionId, true)?->stored_offset,
            );
            assert_same(0, $client->getConsumerGroup($streamName, $topicName, $groupFailed)?->members_count);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('consumeMessages() counts a message after its callback returns and takes no message past its limit')]
    public function testConsumeMessagesCountsAfterTheCallbackAndStopsAtItsLimit(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-count');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;
        $messages = ['count-first', 'count-second', 'count-third'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $consumer = $client->consumerGroup(
                $consumerName,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                poll_options: new PollOptions(max_wait_micros: micros(1), commit: CommitPolicy::auto(new AutoCommit(every: CommitEvery::message()))),
            );
            $stored = static fn (): ?int => $consumer->getLastStoredOffset($partitionId);
            $received = [];
            $storedInCallback = [];
            $collect = static function (ReceiveMessage $message) use ($stored, &$received, &$storedInCallback): void {
                $received[] = $message->payload();
                // The wait gives a count at delivery the time to store this offset before the callback returns.
                $storedInCallback[$message->offset()] = read_until($stored, $message->offset(), self::UNCOUNTED_WAIT_SECONDS);
            };

            assert_same(2, $consumer->consumeMessages($collect, 2));
            assert_same(array_slice($messages, 0, 2), $received);
            foreach ($storedInCallback as $offset => $storedOffset) {
                assert_true($storedOffset !== $offset, "message {$offset} must count only after its callback returns");
            }
            assert_same(1, $consumer->getLastConsumedOffset($partitionId), 'the run must take no message past its limit');
            assert_same(1, read_until($stored, 1, self::DEADLINE_SECONDS), 'the last message must count after its callback');

            assert_same(1, $consumer->consumeMessages($collect, 1));
            assert_same($messages, $received);
            $consumer->shutdown();
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('An exception of a consumeMessages() callback ends the run, is thrown, and leaves its message uncounted')]
    public function testConsumeMessagesThrowsTheCallbackExceptionAndLeavesItsMessageUncounted(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-throw');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;
        $messages = ['throw-first', 'throw-second'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $consumer = $client->consumerGroup(
                $consumerName,
                $streamName,
                $topicName,
                PollingStrategy::next(),
                poll_options: new PollOptions(max_wait_micros: micros(1), commit: CommitPolicy::auto(new AutoCommit(every: CommitEvery::message()))),
            );
            $failure = new RuntimeException('callback failed');
            $thrown = assert_throws(
                static fn () => $consumer->consumeMessages(
                    static function (ReceiveMessage $message) use ($failure): void {
                        throw $failure;
                    },
                    count($messages),
                ),
            );

            assert_same($failure, $thrown);
            assert_same(0, $consumer->getLastConsumedOffset($partitionId), 'the exception must end the run at its message');
            assert_null(
                read_until(static fn (): ?int => $consumer->getLastStoredOffset($partitionId), 0, self::UNCOUNTED_WAIT_SECONDS),
                'the message of the exception must not count',
            );

            $received = [];
            $collect = static function (ReceiveMessage $message) use (&$received): void {
                $received[] = $message->payload();
            };
            assert_same(1, $consumer->consumeMessages($collect, 1));
            assert_same([$messages[1]], $received);
            $consumer->shutdown();
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    public function testChildCleanupAfterOutputCallbackThrows(): void
    {
        $child = start_php_child('<?php sleep(30);');
        $failure = new RuntimeException('output callback failed');
        $error = assert_throws(static fn () => finish_php_child($child, 2.0, static fn () => throw $failure));

        assert_same($failure, $error);
        assert_true(!is_resource($child['process']));
        assert_true(!is_resource($child['stdout']));
        assert_true(!is_resource($child['stderr']));
        assert_true(!file_exists($child['script']));
    }

    #[TestDox('Consumer shutdown() succeeds in a shutdown function after a PHP fatal error in the consumeMessages() callback')]
    public function testConsumerShutdownSucceedsAfterFatalErrorInConsumeMessagesCallback(): void
    {
        $client = new_client();
        $consumerName = unique_name('fatal-callback-group');
        $streamName = unique_name('fatal-callback-stream');
        $topicName = unique_name('fatal-callback-topic');

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                0,
                [new SendMessage('m0'), new SendMessage('m1'), new SendMessage('m2')],
            );

            $script = <<<'PHP'
<?php
declare(strict_types=1);

use Iggy\AutoCommit;
use Iggy\Client;
use Iggy\CommitAfter;
use Iggy\CommitPolicy;
use Iggy\PollOptions;
use Iggy\PollingStrategy;
use Iggy\ReceiveMessage;

[, $address, $username, $password, $stream, $topic, $group] = $argv;

$client = new Client($address);
$client->connect();
$client->loginUser($username, $password);
$consumer = $client->consumerGroup(
    $group,
    $stream,
    $topic,
    PollingStrategy::next(),
    poll_options: new PollOptions(
        max_wait_micros: 100_000,
        commit: CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Processing)),
    ),
);

register_shutdown_function(static function () use ($consumer): void {
    try {
        $consumer->shutdown();
        echo "SHUTDOWN=OK\n";
    } catch (Throwable $error) {
        echo 'SHUTDOWN=ERR:' . $error::class . ':' . $error->getMessage() . "\n";
    }
});

$consumer->consumeMessages(
    static function (ReceiveMessage $message): void {
        if ($message->offset() === 2) {
            set_time_limit(1);
            while (true) {
            }
        }
    },
    3,
    5_000_000,
);
PHP;

            $result = run_php_child(
                $script,
                [
                    server_address(),
                    env_or_default('IGGY_ROOT_USERNAME', 'iggy'),
                    env_or_default('IGGY_ROOT_PASSWORD', 'iggy'),
                    $streamName,
                    $topicName,
                    $consumerName,
                ],
                15.0,
            );

            assert_true(!$result['timed_out'], "child timed out:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}");
            assert_true(
                str_contains($result['stderr'], 'Maximum execution time'),
                "expected a time limit fatal error in stderr, got:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}",
            );
            assert_true(
                str_contains($result['stdout'], 'SHUTDOWN=OK'),
                "expected shutdown() to succeed after fatal error in callback, got:\nstdout: {$result['stdout']}\nstderr: {$result['stderr']}",
            );
            assert_same(0, $client->getConsumerGroup($streamName, $topicName, $consumerName)?->members_count);
            assert_same(1, $client->getConsumerOffset($streamName, $topicName, $consumerName, 0, true)?->stored_offset);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A consumeMessages() callback can commit, and its calls that need the consumer alone throw')]
    public function testConsumeMessagesCallbackCommitsButCannotSeek(): void
    {
        $client = new_client();
        $consumerName = unique_name('consumer-group-callback');
        $streamName = unique_name('consumer-group-stream');
        $topicName = unique_name('consumer-group-topic');
        $partitionId = 0;
        $payload = 'callback-calls';

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage($payload)]);

            $consumer = $client->consumerGroup($consumerName, $streamName, $topicName, PollingStrategy::next());
            $storedInCallback = null;
            $consumer->consumeMessages(
                static function (ReceiveMessage $message) use ($consumer, $partitionId, &$storedInCallback): void {
                    $consumer->commit($message->checkpoint());
                    $storedInCallback = $consumer->getLastStoredOffset($partitionId);

                    assert_throws(
                        static fn () => $consumer->seek($partitionId, PollingStrategy::first()),
                        'seek() ' . self::CONSUMER_BUSY,
                    );
                    assert_throws(static fn () => $consumer->shutdown(), 'shutdown() ' . self::CONSUMER_BUSY);
                    assert_throws(
                        static fn () => $consumer->consumeMessages(static fn (ReceiveMessage $message): null => null, 1),
                        'consumeMessages() ' . self::CONSUMER_BUSY,
                    );
                    assert_throws(
                        static fn () => iterator_to_array($consumer->iterMessages()),
                        'iterMessages() ' . self::CONSUMER_BUSY,
                    );
                },
                1,
            );
            assert_same(0, $storedInCallback);

            $consumer->seek($partitionId, PollingStrategy::offset(0));
            $received = [];
            $consumer->consumeMessages(
                static function (ReceiveMessage $message) use (&$received): void {
                    $received[] = $message->payload();
                },
                1,
            );
            assert_same([$payload], $received);
            $consumer->shutdown();
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A reader delivers a batch, commits its checkpoint, seeks and closes')]
    public function testReaderReadsCommitsSeeksAndCloses(): void
    {
        $client = new_client();
        $readerName = unique_name('reader');
        $streamName = unique_name('reader-stream');
        $topicName = unique_name('reader-topic');
        $partitionId = 0;
        $messages = ['reader-first', 'reader-second', 'reader-third'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $reader = $client->reader($streamName, $topicName, $readerName, [$partitionId], PollingStrategy::first());
            assert_same([$partitionId], $reader->partitions());

            $batch = $reader->next();
            assert_same($partitionId, $batch->partition_id);
            assert_same($messages, collect_payloads($batch->messages));

            $reader->commit($batch->checkpoint());
            $afterCommit = $client->pollMessages($streamName, $topicName, $partitionId, $readerName, PollingStrategy::next());
            assert_same(0, $afterCommit->count, 'the commit must store the offset of the last message');

            $reader->seek($partitionId, PollingStrategy::offset(1));
            assert_same(array_slice($messages, 1), collect_payloads($reader->next()->messages));

            $reader->close();
            $reader->close();
            assert_throws(static fn () => $reader->next(), 'the reader is closed');
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('PartitionReader::close() ends within its 10 second budget when the server stops answering')]
    public function testReaderCloseEndsWithinBudgetWhenServerStopsAnswering(): void
    {
        $admin = new_client();
        $streamName = unique_name('close-budget-stream');
        $topicName = unique_name('close-budget-topic');
        $groupName = unique_name('close-budget-group');
        $freezeFile = tempnam(sys_get_temp_dir(), 'iggy-proxy-freeze-');
        assert_true($freezeFile !== false, 'failed to create freeze control file');
        @unlink($freezeFile);

        $proxyScript = <<<'PHP'
<?php
declare(strict_types=1);

[, $target, $freezeFile] = $argv;
$server = stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
if ($server === false) {
    fwrite(STDERR, "listen failed: {$errstr}\n");
    exit(1);
}
stream_set_blocking($server, false);
$bound = stream_socket_get_name($server, false);
echo "PROXY_ADDR={$bound}\n";
flush();

$pairs = [];
while (true) {
    $accepted = @stream_socket_accept($server, 0);
    if (is_resource($accepted)) {
        $upstream = @stream_socket_client("tcp://{$target}", $errno, $errstr, 5.0);
        if (is_resource($upstream)) {
            stream_set_blocking($accepted, false);
            stream_set_blocking($upstream, false);
            $pairs[] = [[$accepted, $upstream, ''], [$upstream, $accepted, '']];
        } else {
            fclose($accepted);
        }
    }
    $frozen = file_exists($freezeFile);
    $read = [$server];
    $write = [];
    if (!$frozen) {
        foreach ($pairs as $pair) {
            foreach ($pair as [$from, $to, $pending]) {
                if ($pending === '') {
                    $read[] = $from;
                } else {
                    $write[] = $to;
                }
            }
        }
    }
    $except = null;
    if (@stream_select($read, $write, $except, 0, 20_000) === false || $frozen) {
        continue;
    }
    foreach ($pairs as $index => $pair) {
        foreach ($pair as $direction => [$from, $to, $pending]) {
            if (in_array($to, $write, true)) {
                $written = @fwrite($to, $pending);
                if ($written !== false) {
                    $pairs[$index][$direction][2] = substr($pending, $written);
                    continue;
                }
            } elseif (in_array($from, $read, true)) {
                $data = @fread($from, 65536);
                if ($data !== false && ($data !== '' || !feof($from))) {
                    $pairs[$index][$direction][2] = $data;
                    continue;
                }
            } else {
                continue;
            }
            fclose($from);
            fclose($to);
            unset($pairs[$index]);
            break;
        }
    }
}
PHP;

        $proxy = start_php_child($proxyScript, [server_address(), $freezeFile]);
        try {
            $proxyAddress = null;
            $proxyStdout = '';
            $deadline = microtime(true) + 5.0;
            while (microtime(true) < $deadline) {
                $chunk = stream_get_contents($proxy['stdout']);
                if ($chunk !== false && $chunk !== '') {
                    $proxyStdout .= $chunk;
                    if (preg_match('/PROXY_ADDR=([^\s]+)/', $proxyStdout, $matches) === 1) {
                        $proxyAddress = $matches[1];
                        break;
                    }
                }
                usleep(10_000);
            }
            assert_not_null($proxyAddress, "proxy did not report listen address: {$proxyStdout}");

            create_stream_and_topic($admin, $streamName, $topicName, 2);
            foreach ([0, 1] as $partitionId) {
                $admin->sendMessages(
                    $streamName,
                    $topicName,
                    $partitionId,
                    array_map(
                        static fn (int $index): SendMessage => new SendMessage("p{$partitionId}-m{$index}"),
                        range(0, 199),
                    ),
                );
            }
            $admin->createConsumerGroup($streamName, $topicName, $groupName);

            $client = new IggyClient($proxyAddress);
            $client->connect();
            $client->loginUser(
                env_or_default('IGGY_ROOT_USERNAME', 'iggy'),
                env_or_default('IGGY_ROOT_PASSWORD', 'iggy'),
            );
            $reader = $client->groupReader(
                $streamName,
                $topicName,
                $groupName,
                PollingStrategy::first(),
                new PollOptions(
                    count: 4,
                    commit: CommitPolicy::auto(new AutoCommit(600_000_000, after: CommitAfter::Delivery)),
                ),
            );

            $seenPartitions = [];
            while (count($seenPartitions) < 2) {
                $batch = $reader->next(micros(self::DEADLINE_SECONDS));
                assert_not_null($batch);
                $seenPartitions[$batch->partition_id] = true;
            }

            touch($freezeFile);
            $started = microtime(true);
            $error = assert_throws(static fn () => $reader->close());
            $elapsed = microtime(true) - $started;

            // The reader abandons the store, so no operation ID is left to resolve.
            assert_instance_of(IggyException::class, $error);
            assert_same(self::TRANSIENT_NOT_COMMITTED_CODE, $error->getCode());
            assert_true(
                $elapsed >= 9.5 && $elapsed <= 13.0,
                sprintf('close() took %.2fs with a 10 s budget (%s)', $elapsed, $error->getMessage()),
            );
        } finally {
            proc_terminate($proxy['process'], 9);
            finish_php_child($proxy, 2.0);
            @unlink($freezeFile);
            cleanup_stream_with_topics($admin, $streamName, [$topicName]);
        }
    }

    #[TestDox('deleteConsumerPosition() deletes the offset that a reader committed for the partition')]
    public function testDeleteConsumerPositionDeletesTheCommittedOffset(): void
    {
        $client = new_client();
        $readerName = unique_name('reader');
        $streamName = unique_name('reader-stream');
        $topicName = unique_name('reader-topic');
        $partitionId = 0;
        $messages = ['delete-first', 'delete-second'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );
            $reader = $client->reader($streamName, $topicName, $readerName, [$partitionId], PollingStrategy::first());
            $checkpoint = $reader->next(micros(self::DEADLINE_SECONDS))->checkpoint();
            $reader->commit($checkpoint);
            $reader->close();

            $client->deleteConsumerPosition($streamName, $topicName, $readerName, $checkpoint);

            $afterDelete = $client->pollMessages($streamName, $topicName, $partitionId, $readerName, PollingStrategy::next());
            assert_same($messages, collect_payloads($afterDelete->messages));
            $missing = assert_throws(
                static fn () => $client->deleteConsumerPosition($streamName, $topicName, $readerName, $checkpoint),
            );
            assert_instance_of(NotFoundException::class, $missing);
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A standalone consumer reads its partitions and stores each counted position on shutdown')]
    public function testStandaloneConsumerReadsItsPartitionsAndStoresOnShutdown(): void
    {
        $client = new_client();
        $consumerName = unique_name('standalone-consumer');
        $streamName = unique_name('standalone-stream');
        $topicName = unique_name('standalone-topic');
        $partitions = [0, 1];

        try {
            create_stream_and_topic($client, $streamName, $topicName, count($partitions));
            foreach ($partitions as $partitionId) {
                $client->sendMessages(
                    $streamName,
                    $topicName,
                    $partitionId,
                    [new SendMessage("standalone {$partitionId} 0"), new SendMessage("standalone {$partitionId} 1")],
                );
            }
            $consumer = $client->consumer(
                $consumerName,
                $streamName,
                $topicName,
                $partitions,
                PollingStrategy::first(),
                new PollOptions(
                    max_wait_micros: micros(1),
                    commit: CommitPolicy::auto(new AutoCommit(every: CommitEvery::message(), after: CommitAfter::Delivery)),
                ),
            );
            $received = [];
            $count = $consumer->consumeMessages(
                static function (ReceiveMessage $message) use (&$received): void {
                    $received[] = $message->payload();
                },
                4,
                micros(self::DEADLINE_SECONDS),
            );
            $consumer->shutdown();
            sort($received);

            assert_same(4, $count);
            assert_same(['standalone 0 0', 'standalone 0 1', 'standalone 1 0', 'standalone 1 1'], $received);
            foreach ($partitions as $partitionId) {
                assert_same(1, $client->getConsumerOffset($streamName, $topicName, $consumerName, $partitionId)?->stored_offset);
            }
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('The client stores, reads and deletes consumer offsets by partition and by checkpoint')]
    public function testClientStoresReadsAndDeletesConsumerOffsets(): void
    {
        $client = new_client();
        $consumerName = unique_name('offset-consumer');
        $streamName = unique_name('offset-stream');
        $topicName = unique_name('offset-topic');
        $partitionId = 0;

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                [new SendMessage('offset 0'), new SendMessage('offset 1'), new SendMessage('offset 2')],
            );
            $polled = $client->pollMessages($streamName, $topicName, $partitionId, $consumerName, PollingStrategy::first());
            $offset = static fn (): ?int => $client->getConsumerOffset($streamName, $topicName, $consumerName, $partitionId)?->stored_offset;

            assert_null($offset());
            $client->storeConsumerOffset($streamName, $topicName, $consumerName, $partitionId, 1);
            $info = $client->getConsumerOffset($streamName, $topicName, $consumerName, $partitionId);
            assert_same([$partitionId, 2, 1], [$info->partition_id, $info->current_offset, $info->stored_offset]);
            $client->storeConsumerPosition($streamName, $topicName, $consumerName, $polled->checkpoint());
            assert_same(2, $offset());
            $client->deleteConsumerOffset($streamName, $topicName, $consumerName, $partitionId);
            assert_null($offset());
            assert_instance_of(
                NotFoundException::class,
                assert_throws(static fn () => $client->deleteConsumerOffset($streamName, $topicName, $consumerName, $partitionId)),
            );
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('pollMessages() reads as a consumer group member and stores the group offset on read')]
    public function testPollMessagesReadsAsAConsumerGroupMember(): void
    {
        $client = new_client();
        $groupName = unique_name('poll-group');
        $streamName = unique_name('poll-group-stream');
        $topicName = unique_name('poll-group-topic');
        $partitionId = 0;

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('group 0'), new SendMessage('group 1')]);
            // The member joins the group, so this client may poll as the group.
            $member = $client->consumerGroup($groupName, $streamName, $topicName, PollingStrategy::first());
            // The assignment can reach the member after the join, and a poll before it throws.
            $poll = static function () use ($client, $streamName, $topicName, $partitionId, $groupName): int {
                try {
                    return $client->pollMessages(
                        $streamName,
                        $topicName,
                        $partitionId,
                        $groupName,
                        PollingStrategy::first(),
                        new PollOptions(count: 10, commit: CommitPolicy::onRead()),
                        true,
                    )->count;
                } catch (Throwable) {
                    return -1;
                }
            };
            $polled = read_until($poll, 2, self::DEADLINE_SECONDS);

            assert_same(2, $polled);
            assert_same(1, $client->getConsumerOffset($streamName, $topicName, $groupName, $partitionId, true)?->stored_offset);
            $member->shutdown();
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('An idle timeout returns control from consumeMessages() and iterMessages() on an idle topic')]
    public function testIdleTimeoutReturnsControlOnAnIdleTopic(): void
    {
        $client = new_client();
        $consumerName = unique_name('idle-consumer');
        $streamName = unique_name('idle-stream');
        $topicName = unique_name('idle-topic');
        $partitionId = 0;

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $consumer = $client->consumerGroup(
                $consumerName,
                $streamName,
                $topicName,
                PollingStrategy::first(),
                new PollOptions(max_wait_micros: micros(1)),
            );
            $collect = static function (ReceiveMessage $message): void {
            };

            assert_same(0, $consumer->consumeMessages($collect, 1, self::EMPTY_READ_TIMEOUT_MICROS));
            // Long enough for a message sent later to arrive before the second loop gives up.
            $iterator = $consumer->iterMessages(micros(2));
            assert_same([], iterator_to_array($iterator, false));

            $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('after idle')]);
            $received = [];
            foreach ($iterator as $message) {
                $received[] = $message->payload();
                break;
            }
            assert_same(['after idle'], $received);
            $consumer->shutdown();
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('A reader returns null at the timeout of next() and delivers a later batch on the next call')]
    public function testReaderNextReturnsNullAtItsTimeout(): void
    {
        $client = new_client();
        $readerName = unique_name('reader');
        $streamName = unique_name('reader-stream');
        $topicName = unique_name('reader-topic');
        $partitionId = 0;

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $reader = $client->reader($streamName, $topicName, $readerName, [$partitionId], PollingStrategy::first());
            try {
                assert_null($reader->next(self::EMPTY_READ_TIMEOUT_MICROS), 'an empty partition must time out');
                assert_null($reader->next(0), 'a zero timeout must not wait');
                assert_throws(static fn () => $reader->next(-1), "'timeout_micros' must be non-negative");

                $client->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('after-timeout')]);
                // A bound instead of no limit: a lost batch fails the test instead of hanging it.
                $batch = $reader->next(micros(self::DEADLINE_SECONDS));
                assert_not_null($batch, 'the batch sent after the timeouts must arrive');
                assert_same(['after-timeout'], collect_payloads($batch->messages));
            } finally {
                $reader->close();
            }
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }

    #[TestDox('PartitionReader::seek() over HTTP with CommitPolicy::onRead() ends at the 10 second write deadline')]
    public function testReaderSeekOverHttpWithOnReadEndsAtWriteDeadline(): void
    {
        $admin = new_client();
        $httpClient = new_transport_client('http');
        $readerName = unique_name('http-seek-deadline');
        $streamName = unique_name('http-seek-stream');
        $topicName = unique_name('http-seek-topic');
        $partitionId = 0;

        try {
            create_stream_and_topic($admin, $streamName, $topicName);
            $admin->sendMessages($streamName, $topicName, $partitionId, [new SendMessage('m0')]);
            $reader = $httpClient->reader(
                $streamName,
                $topicName,
                $readerName,
                [$partitionId],
                PollingStrategy::offset(0),
                new PollOptions(count: 1, max_wait_micros: micros(15), commit: CommitPolicy::onRead()),
            );
            try {
                assert_not_null($reader->next(micros(5)), 'first message must arrive before the idle poll');
                assert_null($reader->next(micros(1)), 'empty partition must return null at next() timeout');

                $started = microtime(true);
                $error = assert_throws(static fn () => $reader->seek($partitionId, PollingStrategy::offset(1)));
                $elapsed = microtime(true) - $started;

                assert_same(IggyException::class, $error::class);
                assert_same(self::TRANSIENT_NOT_ACCEPTED_CODE, $error->getCode());
                assert_true(
                    $elapsed >= 9.5 && $elapsed <= 12.0,
                    sprintf('seek() waited %.2fs instead of ending at the 10 s deadline', $elapsed),
                );
            } finally {
                $reader->close();
            }
        } finally {
            cleanup_stream_with_topics($admin, $streamName, [$topicName]);
        }
    }

    #[TestDox('A group reader joins an existing consumer group and reads its assigned partition')]
    public function testGroupReaderReadsTheAssignedPartition(): void
    {
        $client = new_client();
        $groupName = unique_name('reader-group');
        $streamName = unique_name('reader-stream');
        $topicName = unique_name('reader-topic');
        $partitionId = 0;
        $messages = ['group-reader-first', 'group-reader-second'];

        try {
            create_stream_and_topic($client, $streamName, $topicName);
            $client->sendMessages(
                $streamName,
                $topicName,
                $partitionId,
                array_map(static fn (string $payload): SendMessage => new SendMessage($payload), $messages),
            );

            $missing = assert_throws(static fn () => $client->groupReader($streamName, $topicName, $groupName));
            assert_instance_of(NotFoundException::class, $missing);

            $client->createConsumerGroup($streamName, $topicName, $groupName);

            $reader = $client->groupReader($streamName, $topicName, $groupName, PollingStrategy::first());
            try {
                assert_same($messages, collect_payloads($reader->next()->messages));
                assert_same([$partitionId], $reader->partitions());
            } finally {
                $reader->close();
            }
        } finally {
            cleanup_stream_with_topics($client, $streamName, [$topicName]);
        }
    }
}
